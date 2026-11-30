package main

import (
	"context"
	"crypto/tls"
	"database/sql"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	_ "github.com/golang-migrate/migrate/v4/database/postgres"
	_ "github.com/golang-migrate/migrate/v4/source/file"
	_ "github.com/jackc/pgx/v5/stdlib"
	"github.com/nats-io/nats.go"

	"github.com/agentium-lab/Janus/core"
	"github.com/agentium-lab/Janus/server/internal/artifact"
	"github.com/agentium-lab/Janus/server/internal/auth"
	"github.com/agentium-lab/Janus/server/internal/bootstrap"
	"github.com/agentium-lab/Janus/server/internal/config"
	natsdriver "github.com/agentium-lab/Janus/server/internal/driver/nats"
	pgqueue "github.com/agentium-lab/Janus/server/internal/driver/pgqueue"
	pgdriver "github.com/agentium-lab/Janus/server/internal/driver/postgres"
	redisdriver "github.com/agentium-lab/Janus/server/internal/driver/redis"
	"github.com/agentium-lab/Janus/server/internal/gateway/a2a"
	"github.com/agentium-lab/Janus/server/internal/gateway/acp"
	"github.com/agentium-lab/Janus/server/internal/gateway/mcp"
	grpcserver "github.com/agentium-lab/Janus/server/internal/grpc"
	"github.com/agentium-lab/Janus/server/internal/handler"
	"github.com/agentium-lab/Janus/server/internal/heartbeat"
	"github.com/agentium-lab/Janus/server/internal/lease"
	"github.com/agentium-lab/Janus/server/internal/llm"
	_ "github.com/agentium-lab/Janus/server/internal/metrics"
	"github.com/agentium-lab/Janus/server/internal/observability"
	"github.com/agentium-lab/Janus/server/internal/outbox"
	"github.com/agentium-lab/Janus/server/internal/tracing"
	"github.com/prometheus/client_golang/prometheus/promhttp"

	"github.com/agentium-lab/Janus/server/internal/expiry"
	"github.com/agentium-lab/Janus/server/internal/recovery"
	"github.com/agentium-lab/Janus/server/internal/retry"
	"github.com/agentium-lab/Janus/server/internal/service"
	"github.com/agentium-lab/Janus/server/internal/service/intent"
	"github.com/agentium-lab/Janus/server/internal/service/routing"
)

func main() {
	processStart := time.Now()
	cfg := config.Load()

	// Wire the global tracer provider BEFORE any component starts, so the
	// otel.Tracer spans in services/handlers export for real when
	// tracing.enabled is set (they were silently no-op before).
	flushTraces, err := tracing.Init(cfg.Tracing.Enabled, cfg.Tracing.OTLPEndpoint, cfg.Tracing.ServiceName)
	if err != nil {
		log.Printf("tracing init failed (continuing without traces): %v", err)
	} else {
		defer func() {
			shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			_ = flushTraces(shutdownCtx)
		}()
	}

	switch cfg.Queue.Driver {
	case "nats", "pg":
	default:
		log.Fatalf("queue.driver: unknown value %q (want %q or %q) — refusing to start with an unconfigured queue",
			cfg.Queue.Driver, "nats", "pg")
	}
	if cfg.Outbox.RetentionDays < 0 {
		log.Fatalf("outbox.retention_days: %d is negative — use 0 to keep every row forever, or a positive day count >= 35 when Janus Enterprise is deployed (its fleet-meter billing reads a 30-day window from this table)",
			cfg.Outbox.RetentionDays)
	}

	if cfg.Migration.Auto {
		runMigration(cfg)
	}

	pool := mustOpenPool(cfg)
	defer pool.Close()

	var natsDrv *natsdriver.Driver
	if cfg.Queue.Driver == "nats" {
		var derr error
		natsDrv, derr = natsdriver.NewDriver(natsdriver.Config{URL: cfg.NATS.URL})
		if derr != nil {
			log.Fatalf("nats: %v", derr)
		}
		defer natsDrv.Close()
	}

	var queueDrv core.QueueEventDriver
	switch cfg.Queue.Driver {
	case "pg":
		queueDrv = pgqueue.NewDriver(pool)
		log.Println("queue driver: postgres (single-dependency mode; NATS disabled)")
	default:
		queueDrv = natsDrv
	}
	subscribeEvents := func(ctx context.Context, ch chan<- core.JanusEvent) (*nats.Subscription, error) {
		if q, ok := queueDrv.(*pgqueue.Driver); ok {
			if _, serr := q.SubscribeEvents(ctx, ch); serr != nil {
				return nil, serr
			}
			return nil, nil
		}
		return natsDrv.SubscribeEvents(ctx, ch)
	}

	switch cfg.Budget.RateLimitFailureMode {
	case "", service.ThrottleFailOpen:
		// default
	case service.ThrottleFailClosed:
		// strict mode
	default:
		log.Fatalf("budget.rate_limit_failure_mode: unknown value %q (want %q or %q) — refusing to start with a silently-wrong throttle policy",
			cfg.Budget.RateLimitFailureMode, service.ThrottleFailOpen, service.ThrottleFailClosed)
	}

	// Redis is an optional accelerator (rate limiting, heartbeat presence
	// marks) — PG is the source of truth for everything it does, and every
	// consumer already degrades when it is absent. Degrading at startup in
	// EVERY queue mode keeps the dependency semantics uniform: a Redis
	// outage must never stop the data plane.
	redisDrv, rerr := redisdriver.NewDriver(redisdriver.Config{
		Addr:      cfg.Redis.Addr,
		Password:  cfg.Redis.Password,
		DB:        cfg.Redis.DB,
		EnableTLS: cfg.Redis.EnableTLS,
	})
	if rerr != nil {
		log.Printf("WARNING: redis unavailable (%v); continuing without rate-limiter/heartbeat-marks (pg remains authoritative)", rerr)
		redisDrv = nil // nil-safe: AgentService/Sweeper/RateLimiter guard below
	} else {
		defer redisDrv.Close()
	}

	tenantRepo := pgdriver.NewTenantRepository(pool)
	bootResult, berr := bootstrap.Run(context.Background(), bootstrap.Options{
		TenantLister: tenantRepo,
		QueueEnsurer: queueDrv,
	})
	if berr != nil {
		// A total listing failure is usually transient on a co-starting
		// replica (migrations still applying on another instance). Retrying
		// the whole bootstrap once after a short delay keeps B alive instead
		// of fataling before its HTTP listener even binds.
		log.Printf("bootstrap: %v (retrying in 5s)", berr)
		time.Sleep(5 * time.Second)
		bootResult, berr = bootstrap.Run(context.Background(), bootstrap.Options{
			TenantLister: tenantRepo,
			QueueEnsurer: queueDrv,
		})
		if berr != nil {
			log.Fatalf("bootstrap: %v", berr)
		}
	}
	// Tenants that failed EnsureTenant (e.g. broker down at boot) keep
	// retrying in the background; without this their mailboxes stayed
	// permanently unusable on this instance.
	bootstrapTotal := len(bootResult.FailedTenants) + bootResult.TenantsEnsured
	var bootstrapDone <-chan struct{}
	var bootstrapProgress *bootstrap.RetryProgress
	if len(bootResult.FailedTenants) > 0 {
		bootstrapProgress = &bootstrap.RetryProgress{}
		bootstrapDone = bootstrap.RetryLoopProgress(context.Background(), bootstrap.Options{
			TenantLister: tenantRepo,
			QueueEnsurer: queueDrv,
		}, bootResult.FailedTenants, 15*time.Second, bootstrapProgress)
	}

	agentRepo := pgdriver.NewAgentRepository(pool)
	taskRepo := pgdriver.NewTaskRepository(pool)
	mailboxRepo := pgdriver.NewMailboxRepository(pool)
	attemptRepo := pgdriver.NewTaskAttemptRepository(pool)
	budgetRepo := pgdriver.NewBudgetRepository(pool)
	budgetUsageRepo := pgdriver.NewBudgetUsageRepo(pool)
	policyRuleRepo := pgdriver.NewPolicyRuleRepository(pool)
	eventRepo := pgdriver.NewEventRepo(pool)
	outboxRepo := pgdriver.NewOutboxRepo(pool)
	lookupRepo := pgdriver.NewAgentLookupRepo(pool)

	approvalRepo := pgdriver.NewApprovalRepo(pool)
	apiKeyRepo := pgdriver.NewAPIKeyRepo(pool)

	tenantSvc := service.NewTenantService(tenantRepo)
	// A nil *redisdriver.Driver stored in an interface is NOT nil (Go typed
	// nil); downstream `if driver == nil` guards would never fire. Inject
	// explicit nil interfaces so PG-only mode truly runs without Redis.
	var agentHb service.HeartbeatDriver
	var budgetRL service.RateLimiter
	if redisDrv != nil {
		agentHb = redisDrv
		budgetRL = redisDrv
	} else {
		// A nil limiter would SKIP every RPM/TPM check forever (even in
		// fail-open mode, redis never re-attaches after a startup
		// failure). Inject the reconnecting limiter in BOTH modes: it
		// reports unavailable (fail-closed rejects, fail-open degrades)
		// and promotes a live driver once Redis is reachable.
		budgetRL = service.NewReconnectingLimiter(redisdriver.Config{
			Addr:      cfg.Redis.Addr,
			Password:  cfg.Redis.Password,
			DB:        cfg.Redis.DB,
			EnableTLS: cfg.Redis.EnableTLS,
		}, nil)
	}
	agentSvc := service.NewAgentService(agentRepo, mailboxRepo, agentHb, queueDrv)
	policySvc := service.NewPolicyService(policyRuleRepo).WithAgentRepo(agentRepo)
	budgetSvc := service.NewBudgetServiceWithUsage(budgetRepo, budgetUsageRepo).WithRateLimiter(budgetRL).WithThrottleFailureMode(cfg.Budget.RateLimitFailureMode)

	var llmClient *llm.Client
	if cfg.LLM.Enabled && cfg.LLM.APIKey != "" {
		llmClient = llm.NewClient(cfg.LLM.BaseURL, cfg.LLM.APIKey, cfg.LLM.Model, cfg.LLM.MaxTokens, cfg.LLM.TimeoutSeconds)
		log.Println("LLM intent resolution enabled")
	} else if cfg.LLM.Enabled {
		log.Println("warning: LLM enabled but API key not set; keyword fallback only")
	}

	intentResolver := intent.NewResolver(&intentAgentLookup{repo: agentRepo})
	if llmClient != nil {
		intentResolver = intentResolver.WithLLM(llmClient)
	}

	contextRefSvc := service.NewContextRefService(pgdriver.NewContextRefRepo(pool))
	router := routing.NewRouter(lookupRepo, policyCheckerAdapter{svc: policySvc}, budgetCheckerAdapter{svc: budgetSvc})
	taskSvc := service.NewTaskService(taskRepo, queueDrv, pool, outboxRepo).WithPolicy(policySvc).WithRouter(router).WithIntentResolver(&intentAdapter{r: intentResolver}).WithAgentExistence(agentExistenceAdapter{agentRepo}).WithContextRefService(contextRefSvc).WithAttemptRepo(attemptRepo)
	mailboxSvc := service.NewMailboxService(mailboxRepo, queueDrv)
	// Drift-heal bound: PG-committed configs the broker never applied
	// (e.g. written by a lockless older replica during rolling upgrade)
	// converge within one reconcile pass of this interval.
	reconcileEvery, err := time.ParseDuration(cfg.Mailbox.ReconcileInterval)
	if err != nil || reconcileEvery <= 0 {
		reconcileEvery = 60 * time.Second
	}
	mailboxSvc.StartReconcileRetryLoop(context.Background(), 15*time.Second, reconcileEvery)
	// Replay durable PG mailbox configs onto the broker at startup: the
	// in-memory pending map does not survive restarts.
	go mailboxSvc.ReconcileAllConsumers(context.Background())
	dispatchSvc := service.NewDispatchService(taskRepo, attemptRepo, mailboxRepo, queueDrv, policySvc, budgetSvc).WithFinalAdmission(router)
	pgLifecycle := service.NewPGLifecycle(pool)
	taskSvc = taskSvc.WithLifecycle(pgLifecycle)
	dispatchSvc = dispatchSvc.WithTxPath(pgLifecycle, outboxRepo, service.PGBudgetLedger(budgetUsageRepo))
	eventSvc := service.NewEventService(eventRepo)
	approvalSvc := service.NewApprovalService(approvalRepo, taskSvc, queueDrv)
	approvalSvc.WithTxPath(pgLifecycle, outboxRepo)
	taskSvc.WithApproval(approvalSvc)

	tenantH := handler.NewTenantHandler(tenantSvc)
	agentH := handler.NewAgentHandler(agentSvc)
	taskH := handler.NewTaskHandler(taskSvc)
	mailboxH := handler.NewMailboxHandler(mailboxSvc)
	dispatchH := handler.NewDispatchHandler(&dispatchAdapter{svc: dispatchSvc})
	auditH := handler.NewAuditHandler(&auditAdapter{svc: eventSvc})
	approvalH := handler.NewApprovalHandler(approvalSvc)
	apiKeyH := handler.NewAPIKeyHandler(service.NewAPIKeyService(apiKeyRepo))
	policyH := handler.NewPolicyRuleHandler(service.NewPolicyRuleService(policyRuleRepo))
	budgetH := handler.NewBudgetHandler(service.NewBudgetSpecService(budgetRepo))
	contextRefH := handler.NewContextRefHandler(contextRefSvc)
	acpGw := acp.NewGateway(agentSvc, taskSvc, taskSvc)
	mcpGw := mcp.NewGateway(taskSvc, taskSvc, contextRefSvc).WithEventPublisher(outbox.NewOutboxEventRecorder(outboxRepo))

	dlqSvc := handler.NewDLQServiceAdapter(taskRepo, queueDrv).WithOutbox(outboxRepo, pool).WithReplayGate(taskSvc.ReplayGate())
	dlqH := handler.NewDLQHandler(dlqSvc)
	catalogH := handler.NewCatalogHandler(agentRepo)

	rawEventCh := make(chan core.JanusEvent, 256)
	eventSub, serr := subscribeEvents(context.Background(), rawEventCh)
	if serr != nil {
		log.Fatalf("subscribe events: %v", serr)
	}
	defer func() {
		// Drain the NATS subscription then close rawEventCh so the fan-out
		// goroutine below exits and closes its downstream channels. Without
		// this, the subscription + goroutine outlive HTTP shutdown.
		if eventSub != nil {
			_ = eventSub.Unsubscribe()
		}
		close(rawEventCh)
	}()

	broadcastCh := make(chan core.JanusEvent, 256)
	// Event routing with delivery classes (ninth review: no silent loss):
	//   terminal events    -> blocking hand-off to broadcast (bounded wait);
	//                          a lost terminal hangs SSE clients
	//   audit projection   -> blocking hand-off (backpressure to NATS);
	//                          audit records must not be dropped
	//   non-terminal (progress etc.) -> droppable under backpressure
	go func() {
		for evt := range rawEventCh {
			terminal := isTerminalJanusEvent(evt)
			if terminal {
				select {
				case broadcastCh <- evt:
				case <-time.After(5 * time.Second):
					log.Printf("event router: broadcast hand-off timed out for terminal event %s %s", evt.EventID, evt.EventType)
				}
			} else {
				select {
				case broadcastCh <- evt:
				default:
				}
			}
		}
		close(broadcastCh)
	}()

	broadcaster := handler.NewFanoutBroadcaster(broadcastCh)
	wsH := handler.NewWebSocketHandler(broadcaster)
	sseH := handler.NewSSEHandler(broadcaster).WithStatusChecker(taskSvc)
	progressH := handler.NewProgressHandler(taskSvc, broadcaster) // FanoutBroadcaster implements EventPublisher via its inbound channel
	a2aGw := a2a.NewGatewayWithStatus(agentSvc, taskSvc, taskSvc).WithTaskStreamer(sseH).
		WithEventSubscriber(broadcaster).WithTaskLister(pgTaskLister{repo: taskRepo})

	outboxInterval, err := time.ParseDuration(cfg.Outbox.WorkerInterval)
	if err != nil || outboxInterval <= 0 {
		outboxInterval = 500 * time.Millisecond
	}
	leaseDuration, err := time.ParseDuration(cfg.Outbox.LeaseDuration)
	if err != nil || leaseDuration <= 0 {
		leaseDuration = 60 * time.Second
	}
	outboxPub := outbox.NewPublisher(outboxRepo, queueDrv).WithBatchSize(cfg.Outbox.BatchSize)
	host, _ := os.Hostname()
	outboxRepo.SetWorker(fmt.Sprintf("%s-%d", host, os.Getpid()), leaseDuration)
	outboxRepo.SetMaxRetries(cfg.Outbox.MaxAttempts)
	go outboxPub.Start(context.Background(), outboxInterval)
	defer outboxPub.Stop()

	// ADR-0006: audit projection reads from the outbox table (persistent
	// source) — crashes resume without loss; the memory channel path is gone.
	auditProjector := outbox.NewAuditProjector(outboxRepo, eventSvc)
	auditH.WithReplayer(auditProjector).WithOutboxRetryReviver(outboxRepo)
	go auditProjector.WithInterval(outboxInterval).WithBatchSize(cfg.Outbox.BatchSize).Start(context.Background())
	defer auditProjector.Stop()

	// Optional retention janitor (outbox.retention_days > 0): deletes fully
	// delivered and projected rows older than the window. Disabled by
	// default; Enterprise deployments must keep the window >= 35 days (the
	// fleet-meter billing rebuild reads 30 days from this table).
	if cfg.Outbox.RetentionDays > 0 {
		retentionJanitor := outbox.NewRetentionJanitor(outboxRepo, cfg.Outbox.RetentionDays)
		go retentionJanitor.Start(context.Background())
		defer retentionJanitor.Stop()
	}

	// Dead/quarantined entries are NOT auto-revived: a poison message would
	// retry forever at a fixed cadence. Recovery is manual via
	// POST /v1/tenants/{tenant}/outbox/retry-dead (e.g. after a rolling upgrade adds the
	// handler for a quarantined kind); visibility via janus_outbox_dead_total
	// and janus_outbox_quarantined_total.

	retrySched := retry.NewScheduler(pool, queueDrv).WithOutbox()
	go retrySched.Start(context.Background(), 1*time.Second)
	defer retrySched.Stop()

	scannerInterval, err := time.ParseDuration(cfg.Heartbeat.SweeperInterval)
	if err != nil || scannerInterval <= 0 {
		scannerInterval = 30 * time.Second
	}
	// Agents get the TTL plus a grace window before the sweeper acts: the
	// TTL is when presence goes stale, the grace absorbs clock jitter.
	hbTTL, err := time.ParseDuration(cfg.Heartbeat.TTL)
	if err != nil || hbTTL <= 0 {
		hbTTL = 60 * time.Second
	}

	// The sweeper reads PG only (liveness source of truth); the redis
	// presence scanner parameter is retained for signature compatibility.
	hbSweeper := heartbeat.NewSweeper(nil, agentRepo, scannerInterval).
		WithStaleThreshold(hbTTL + 30*time.Second)
	go hbSweeper.Start(context.Background())
	defer hbSweeper.Stop()

	expiryScanner := expiry.NewScanner(taskRepo, scannerInterval)
	go expiryScanner.Start(context.Background())
	defer expiryScanner.Stop()

	leaseScanner := lease.NewScanner(pool, scannerInterval)
	go leaseScanner.Start(context.Background())
	defer leaseScanner.Stop()

	recoveryScanner := recovery.NewTaskScanner(pool, queueDrv, 5*time.Minute)
	go recoveryScanner.Start(context.Background())
	defer recoveryScanner.Stop()

	pgDB, err := sql.Open("pgx", cfg.Postgres.DSN())
	if err != nil {
		log.Fatalf("auth db open: %v", err)
	}
	defer pgDB.Close()
	validator := auth.NewAPIKeyValidator(pgDB)

	var sharedTLSCfg *tls.Config
	var gwClientTLS *tls.Config
	if cfg.TLS.Enabled {
		if cfg.TLS.CertFile == "" || cfg.TLS.KeyFile == "" {
			log.Fatalf("tls: TLS enabled but cert_file and/or key_file not set; refusing to serve plaintext")
		}
		var err error
		sharedTLSCfg, err = buildTLSConfig(cfg.TLS)
		if err != nil {
			log.Fatalf("tls: %v", err)
		}
		// The gateway is a gRPC CLIENT of the local server: it needs its own
		// config (RootCAs/ServerName/client keypair), never the server-side
		// one — passing sharedTLSCfg here would silently skip verification.
		gwClientTLS, err = buildGatewayClientTLS(cfg.TLS)
		if err != nil {
			log.Fatalf("tls: gateway client: %v", err)
		}
	}
	grpcOpts := []grpcserver.Option{}
	if sharedTLSCfg != nil {
		grpcOpts = append(grpcOpts, grpcserver.WithTLS(sharedTLSCfg))
		log.Printf("gRPC TLS enabled (mTLS=%t)", cfg.TLS.ClientCAFile != "")
	} else {
		log.Println("WARNING: gRPC serving plaintext; set JANUS_TLS_ENABLED=true with cert/key to enable TLS")
	}
	grpcSrv := grpcserver.NewServer(cfg.GRPCPort, validator, agentSvc, taskSvc, dispatchSvc, eventSvc, mailboxSvc, dlqSvc, grpcOpts...)
	go func() {
		if err := grpcSrv.Start(); err != nil {
			log.Fatalf("grpc: %v", err)
		}
	}()
	defer grpcSrv.Stop()

	grpcAddr := fmt.Sprintf("localhost:%d", cfg.GRPCPort)
	gwMux, err := grpcserver.RegisterGateway(context.Background(), grpcAddr, gwClientTLS)
	if err != nil {
		log.Fatalf("grpc-gateway: %v", err)
	}

	// Artifact store (minimal local mode): nil handler + empty dir keeps the
	// routes mounted but disabled (503) so the API surface is uniform.
	var artifactH *handler.ArtifactHandler
	if cfg.Artifact.Dir != "" {
		artifactH = handler.NewArtifactHandler(
			artifact.NewLocalArtifactStore(cfg.Artifact.Dir), cfg.Artifact.Dir,
			cfg.Artifact.MaxSizeMB, cfg.Artifact.TenantQuotaMB)
		log.Printf("artifact store enabled: dir=%s max_size_mb=%d tenant_quota_mb=%d",
			cfg.Artifact.Dir, cfg.Artifact.MaxSizeMB, cfg.Artifact.TenantQuotaMB)
	} else {
		artifactH = handler.NewArtifactHandler(nil, "", cfg.Artifact.MaxSizeMB, cfg.Artifact.TenantQuotaMB)
	}

	mux := newRouter(tenantH, agentH, taskH, mailboxH, dispatchH, auditH, approvalH, contextRefH, artifactH, wsH, sseH, progressH, a2aGw, acpGw, mcpGw, dlqH, catalogH, apiKeyH, policyH, budgetH)

	// Orchestration probes and the Prometheus scrape stay unauthenticated:
	// health checkers and scrapers cannot present API keys, and blocking them
	// makes every authenticated deployment fail its own readiness gate.
	public := http.NewServeMux()
	if cfg.Metrics.Enabled {
		metricsPath := cfg.Metrics.Path
		if metricsPath == "" {
			metricsPath = "/metrics"
		}
		public.Handle(metricsPath, promhttp.Handler())
	}
	public.Handle("/.well-known/agent.json", a2a.AgentCardHandler())
	public.Handle("/.well-known/agent-card.json", a2a.AgentCardV1Handler())
	public.Handle("/healthz", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		json.NewEncoder(w).Encode(map[string]string{"status": "ok"})
	}))
	readyChecker := observability.NewReadyChecker()
	readyChecker.Add("postgres", func(ctx context.Context) error { return pool.Ping(ctx) })
	readyChecker.Add("bootstrap", func(ctx context.Context) error {
		if bootstrapDone == nil {
			return nil // no failed tenants
		}
		// ZERO-tenant availability (e.g. JetStream permission or capacity
		// denial for every stream) means this instance can serve nothing —
		// after a grace window it FAILS readiness so orchestration can act;
		// the instance is useless either way. PARTIAL failures stay
		// degraded forever: the instance still serves healthy tenants, and
		// fleet-wide escalation for one bad tenant would 503 every pod.
		// Dynamic zero-availability: judge by the LIVE pending count, not
		// the startup snapshot — partial recovery must not read as zero.
		pendingNow := bootstrapProgress.Pending()
		zeroAvailable := pendingNow >= bootstrapTotal && bootstrapTotal > 0
		if zeroAvailable && time.Since(processStart) > 5*time.Minute {
			select {
			case <-bootstrapDone:
				return nil
			default:
				return fmt.Errorf("bootstrap: 0/%d tenants available after 5m", bootstrapTotal)
			}
		}
		select {
		case <-bootstrapDone:
			return nil
		default:
			return observability.Degraded(fmt.Errorf("tenant bootstrap retry in progress (%d/%d tenant(s) pending)", len(bootResult.FailedTenants), bootstrapTotal))
		}
	})
	if natsDrv != nil {
		readyChecker.Add("nats", func(ctx context.Context) error {
			done := make(chan error, 1)
			go func() { done <- natsDrv.Conn().FlushTimeout(2 * time.Second) }()
			select {
			case err := <-done:
				return err
			case <-ctx.Done():
				return ctx.Err()
			}
		})
	}
	if redisDrv != nil {
		// Readiness mirrors the dependency semantics: redis loss degrades
		// (rate limits, presence marks) but never fails the probe — a 503 here
		// would make Kubernetes remove every serving pod while the data plane
		// was still fully functional.
		readyChecker.Add("redis", func(ctx context.Context) error {
			if err := redisDrv.Ready(ctx); err != nil {
				return observability.Degraded(err)
			}
			return nil
		})
	}
	public.Handle("/readyz", readyChecker.Handler())

	protected := http.NewServeMux()
	protected.Handle("/", mux)
	protected.Handle("/grpc/", http.StripPrefix("/grpc", gwMux))

	addr := fmt.Sprintf("%s:%d", cfg.HTTPHost, cfg.HTTPPort)
	var core http.Handler = protected
	if cfg.Auth.Enabled {
		guarded := auth.AgentIdentityMiddleware(core)
		core = observability.RequestLatencyMiddleware(extractTenantFromPath)(auth.Middleware(validator)(auth.ScopeGuard(auth.TenantGuard(extractTenantFromPath)(guarded))))
		log.Println("api key authentication enabled")
	} else if !isLoopbackAddr(addr) {
		log.Fatalf("authentication disabled but binding non-loopback %s — refusing to start; set JANUS_AUTH_ENABLED=true, or bind a loopback address via JANUS_HTTP_HOST=localhost for local development", addr)
	} else {
		log.Println("WARNING: authentication disabled — dev mode (loopback only)")
	}
	public.Handle("/", core)

	handler := observability.CORSMiddleware(cfg.CORS.AllowedOrigins)(public)
	if cfg.TLS.Enabled && cfg.TLS.CertFile != "" && cfg.TLS.KeyFile != "" {
		handler = observability.HSTSMiddleware(handler)
	}

	log.Printf("janus-api listening HTTP=%s gRPC=%s", addr, grpcAddr)

	srv := &http.Server{
		Addr:              addr,
		Handler:           handler,
		ReadHeaderTimeout: 10 * time.Second,
		ReadTimeout:       30 * time.Second,
		WriteTimeout:      90 * time.Second,
		IdleTimeout:       120 * time.Second,
	}
	go func() {
		if sharedTLSCfg != nil {
			srv.TLSConfig = sharedTLSCfg
			log.Printf("janus-api starting with TLS (mTLS=%t)", cfg.TLS.ClientCAFile != "")
			if err := srv.ListenAndServeTLS(cfg.TLS.CertFile, cfg.TLS.KeyFile); err != nil && err != http.ErrServerClosed {
				log.Fatalf("https: %v", err)
			}
		} else {
			if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
				log.Fatalf("http: %v", err)
			}
		}
	}()

	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	<-quit
	log.Println("shutting down...")

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := srv.Shutdown(shutdownCtx); err != nil {
		log.Printf("http shutdown: %v", err)
	}
	log.Println("shutdown complete")
}
