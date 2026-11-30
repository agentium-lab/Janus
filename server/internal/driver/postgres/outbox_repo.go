package postgres

import (
	"context"
	"encoding/json"
	"time"

	"github.com/agentium-lab/Janus/server/internal/metrics"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

type OutboxRepo struct {
	pool          *pgxpool.Pool
	workerID      string
	leaseDuration time.Duration

	maxRetries int
}

func NewOutboxRepo(pool *pgxpool.Pool) *OutboxRepo {
	return &OutboxRepo{pool: pool}
}

// SetWorker identifies this repo instance's outbox worker for lease tracking.
// Call once at startup with a stable, unique-per-process id.
// SetMaxRetries overrides how many attempts an entry gets before 'dead'.
func (r *OutboxRepo) SetMaxRetries(n int) {
	if n > 0 {
		r.maxRetries = n
	}
}

func (r *OutboxRepo) retryLimit() int {
	if r.maxRetries > 0 {
		return r.maxRetries
	}
	return maxOutboxRetries
}

func (r *OutboxRepo) SetWorker(workerID string, leaseDuration time.Duration) {
	r.workerID = workerID
	if leaseDuration > 0 {
		r.leaseDuration = leaseDuration
	}
}

type OutboxEntry struct {
	ID        string
	TenantID  string
	Kind      string
	Payload   json.RawMessage
	Status    string
	Attempts  int
	CreatedAt time.Time
}

func (r *OutboxRepo) Insert(ctx context.Context, tx pgx.Tx, id, tenantID, kind string, payload json.RawMessage) error {
	_, err := tx.Exec(ctx,
		`INSERT INTO outbox_events (id, tenant_id, kind, payload) VALUES ($1, $2, $3, $4)`,
		id, tenantID, kind, payload,
	)
	return err
}

func (r *OutboxRepo) InsertDirect(ctx context.Context, id, tenantID, kind string, payload json.RawMessage) error {
	_, err := r.pool.Exec(ctx,
		`INSERT INTO outbox_events (id, tenant_id, kind, payload) VALUES ($1, $2, $3, $4)`,
		id, tenantID, kind, payload,
	)
	return err
}

// InsertDirectWithDedupe is like InsertDirect but sets a stable dedupe_key so the
// same delivery cannot be enqueued twice. If dedupeKey already exists for this
// tenant, the insert is a no-op (returns nil).
func (r *OutboxRepo) InsertDirectWithDedupe(ctx context.Context, id, tenantID, kind, dedupeKey string, payload json.RawMessage) error {
	_, err := r.pool.Exec(ctx,
		`INSERT INTO outbox_events (id, tenant_id, kind, payload, dedupe_key)
		 VALUES ($1, $2, $3, $4, $5)
		 ON CONFLICT (tenant_id, dedupe_key) WHERE dedupe_key IS NOT NULL DO NOTHING`,
		id, tenantID, kind, payload, nilIfEmpty(dedupeKey),
	)
	return err
}

// InsertWithDedupe is the transactional variant of InsertDirectWithDedupe.
func (r *OutboxRepo) InsertWithDedupe(ctx context.Context, tx pgx.Tx, id, tenantID, kind, dedupeKey string, payload json.RawMessage) error {
	_, err := tx.Exec(ctx,
		`INSERT INTO outbox_events (id, tenant_id, kind, payload, dedupe_key)
		 VALUES ($1, $2, $3, $4, $5)
		 ON CONFLICT (tenant_id, dedupe_key) WHERE dedupe_key IS NOT NULL DO NOTHING`,
		id, tenantID, kind, payload, nilIfEmpty(dedupeKey),
	)
	return err
}

// defaultOutboxLeaseDuration is how long a 'publishing' row is held by a worker
// before another worker may reclaim it. Override via SetLeaseDuration.
const defaultOutboxLeaseDuration = 60 * time.Second

// FetchPending claims up to limit pending/retry rows (and reclaims any
// 'publishing' rows whose lease has expired). Each claimed row is atomically
// moved to 'publishing' with attempts+1, locked_by, locked_at and
// lease_expires_at set, so a crashed worker's rows eventually become reclaimable.
// CountPending reports the total backlog size (pending + reclaimable
// publishing) across all tenants — the gauge on the queue-backlog alert.
// FetchPending's row count cannot serve: it is capped by the batch limit.
func (r *OutboxRepo) CountPending(ctx context.Context) (int64, error) {
	var n int64
	err := r.pool.QueryRow(ctx,
		`SELECT count(*) FROM outbox_events WHERE status IN ('pending','publishing')`).Scan(&n)
	return n, err
}

func (r *OutboxRepo) FetchPending(ctx context.Context, limit int) ([]OutboxEntry, error) {
	lease := defaultOutboxLeaseDuration
	if r.leaseDuration > 0 {
		lease = r.leaseDuration
	}
	workerID := r.workerID

	tx, err := r.pool.Begin(ctx)
	if err != nil {
		return nil, err
	}
	// Deferred rollback is a no-op once Commit succeeds (pgx returns
	// ErrTxCommitRollback'd / the conn is already closed). It guarantees that
	// any early return between Begin and Commit — including the rows.Err()
	// path below — releases the transaction.
	defer func() { _ = tx.Rollback(ctx) }()

	rows, err := tx.Query(ctx,
		`SELECT id, tenant_id, kind, payload, status, attempts, created_at
		 FROM outbox_events
		 WHERE (status IN ('pending', 'retry')
		          AND (next_attempt_at IS NULL OR next_attempt_at <= now()))
		    OR (status = 'publishing' AND lease_expires_at IS NOT NULL AND lease_expires_at <= now())
		 ORDER BY created_at ASC
		 LIMIT $1 FOR UPDATE SKIP LOCKED`, limit,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var entries []OutboxEntry
	for rows.Next() {
		var e OutboxEntry
		if err := rows.Scan(&e.ID, &e.TenantID, &e.Kind, &e.Payload, &e.Status, &e.Attempts, &e.CreatedAt); err != nil {
			return nil, err
		}
		entries = append(entries, e)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}

	for _, e := range entries {
		// Only increment attempts when transitioning into 'publishing' from a
		// non-publishing state. Reclaiming an expired 'publishing' row does NOT
		// bump attempts again (the original claim already counted it).
		attemptInc := ""
		if e.Status != "publishing" {
			attemptInc = ", attempts = attempts + 1"
		}
		_, err := tx.Exec(ctx,
			`UPDATE outbox_events
			    SET status = 'publishing'`+attemptInc+`,
			        locked_by = $2, locked_at = now(), lease_expires_at = now() + $3
			  WHERE id = $1`,
			e.ID, workerID, lease,
		)
		if err != nil {
			return nil, err
		}
	}

	if err := tx.Commit(ctx); err != nil {
		return nil, err
	}
	return entries, nil
}

// MarkPublished marks a row as published and clears the worker lease fields.
// NOTE: attempts is NOT incremented here — FetchPending already counted the
// delivery attempt when it moved the row to 'publishing'. (Previously this
// double-incremented attempts.)
func (r *OutboxRepo) MarkPublished(ctx context.Context, id string) error {
	_, err := r.pool.Exec(ctx,
		`UPDATE outbox_events
		    SET status = 'published', published_at = now(),
		        locked_by = NULL, locked_at = NULL, lease_expires_at = NULL
		  WHERE id = $1`,
		id,
	)
	return err
}

const maxOutboxRetries = 5 // default; override via SetMaxRetries / outbox.max_attempts

func (r *OutboxRepo) MarkFailed(ctx context.Context, id string) error {
	return r.MarkFailedWithReason(ctx, id, "")
}

func (r *OutboxRepo) MarkFailedWithReason(ctx context.Context, id string, lastErr string) error {
	// Detect dead transition via RETURNING to increment the metric only
	// when an entry actually enters dead status (not on every retry failure).
	var becameDead bool
	err := r.pool.QueryRow(ctx,
		`UPDATE outbox_events
		 SET status = CASE WHEN attempts >= $2 THEN 'dead' ELSE 'retry' END,
		     next_attempt_at = now() + interval '5 seconds' * (attempts + 1),
		     last_error = $3
		 WHERE id = $1 AND status NOT IN ('dead', 'published')
		 RETURNING (status = 'dead')`,
		id, r.retryLimit(), lastErr).Scan(&becameDead)
	if err != nil {
		return err
	}
	if becameDead {
		metrics.OutboxDead.Inc()
	}
	return nil
}

// MarkProjected marks an outbox entry as projected (audit table write done).
func (r *OutboxRepo) MarkProjected(ctx context.Context, id string) error {
	return r.markProjected(ctx, r.pool, id)
}

// MarkProjectedOn is the executor-scoped variant used while the audit
// tick lock is held (see Executor).
func (r *OutboxRepo) MarkProjectedOn(ctx context.Context, exec Executor, id string) error {
	return r.markProjected(ctx, exec, id)
}

func (r *OutboxRepo) markProjected(ctx context.Context, ex Executor, id string) error {
	_, err := ex.Exec(ctx,
		`UPDATE outbox_events SET projected_at = now() WHERE id = $1`, id)
	return err
}

// FetchByRange returns outbox entries for a tenant within a time window.
func (r *OutboxRepo) FetchByRange(ctx context.Context, tenantID string, from, to time.Time, limit int) ([]OutboxEntry, error) {
	rows, err := r.pool.Query(ctx,
		`SELECT id, tenant_id, kind, payload, status, attempts, created_at
		 FROM outbox_events
		 WHERE tenant_id = $1 AND created_at >= $2 AND created_at <= $3
		 ORDER BY created_at ASC LIMIT $4`,
		tenantID, from, to, limit,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return scanOutboxEntries(rows)
}

// RetryDead resets the tenant's dead AND quarantined entries back to
// pending. It is the manual recovery path (admin endpoint / rolling-upgrade
// completion): dead entries exhausted their retries and quarantined entries
// carried a kind the running publisher did not understand — after an upgrade
// that adds the kind, replaying here recovers them without message loss.
// Tenant-scoped so one tenant's recovery can never replay another's messages.
func (r *OutboxRepo) RetryDead(ctx context.Context, tenantID string, limit int) (int64, error) {
	tag, err := r.pool.Exec(ctx,
		`UPDATE outbox_events
		 SET status = 'pending', attempts = 0, next_attempt_at = NULL, last_error = NULL
		 WHERE tenant_id = $2 AND status IN ('dead', 'quarantine') AND id IN (
		     SELECT id FROM outbox_events
		     WHERE tenant_id = $2 AND status IN ('dead', 'quarantine')
		     ORDER BY created_at ASC LIMIT $1
		 )`, limit, tenantID)
	if err != nil {
		return 0, err
	}
	n := tag.RowsAffected()
	if n > 0 {
		metrics.OutboxDeadRetried.Add(float64(n))
	}
	return n, nil
}

// MarkQuarantined parks an entry whose kind this publisher version cannot
// handle. Unlike MarkPublished (which would silently drop the message) or
// MarkFailed (which would retry forever), quarantine preserves the row for
// a version that understands the kind, surfaced via the outbox_quarantined
// metric.
func (r *OutboxRepo) MarkQuarantined(ctx context.Context, id, reason string) error {
	_, err := r.pool.Exec(ctx,
		`UPDATE outbox_events
		 SET status = 'quarantine', last_error = $2
		 WHERE id = $1 AND status NOT IN ('published')`,
		id, reason)
	return err
}

// FetchUnprojected returns event_publish entries that have not yet been
// projected to the audit table. Independent of the status field (which
// tracks NATS publish progress) — the audit projector owns this cursor.
func (r *OutboxRepo) FetchUnprojected(ctx context.Context, limit int) ([]OutboxEntry, error) {
	return r.fetchUnprojected(ctx, r.pool, limit)
}

// FetchUnprojectedOn reads unprojected entries through the supplied
// executor — the pooled connection holding the audit tick lock — so the
// projector's fetch does not borrow a second connection while the lock
// pins one (self-starvation on small pools).
func (r *OutboxRepo) FetchUnprojectedOn(ctx context.Context, exec Executor, limit int) ([]OutboxEntry, error) {
	return r.fetchUnprojected(ctx, exec, limit)
}

func (r *OutboxRepo) fetchUnprojected(ctx context.Context, ex Executor, limit int) ([]OutboxEntry, error) {
	rows, err := ex.Query(ctx,
		`SELECT id, tenant_id, kind, payload, status, attempts, created_at
		 FROM outbox_events
		 WHERE kind = 'event_publish' AND projected_at IS NULL
		 ORDER BY created_at ASC LIMIT $1`, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return scanOutboxEntries(rows)
}

// AcquireTickLock takes a non-blocking session advisory lock on a dedicated
// pooled connection. Singleton-style workers (audit projector) use it so N
// replicas do not each re-fetch and re-process the same rows; the loser
// simply skips the tick. The returned release function also releases the
// connection.
//
// The returned Executor IS that dedicated connection: DB work done while
// the tick lock is held MUST run through it — a pool-scoped query here
// would borrow a second connection and self-starve a small pool. It is
// non-nil exactly when ok is true.
func (r *OutboxRepo) AcquireTickLock(ctx context.Context, key string) (exec Executor, release func(), ok bool, err error) {
	conn, err := r.pool.Acquire(ctx)
	if err != nil {
		return nil, nil, false, err
	}
	// Dual-lock transition (see MailboxRepository.AcquireMailboxLock): the
	// legacy hashtext key is taken alongside the FNV key so pre-FNV
	// replicas still lose the tick race instead of double-projecting.
	lockKey := advisoryLockKey64(key)
	var locked, legacyLocked bool
	if err := conn.QueryRow(ctx,
		`SELECT pg_try_advisory_lock($1), pg_try_advisory_lock(hashtext($2))`, lockKey, key,
	).Scan(&locked, &legacyLocked); err != nil {
		conn.Release()
		return nil, nil, false, err
	}
	if !locked || !legacyLocked {
		if locked {
			_, _ = conn.Exec(context.Background(), `SELECT pg_advisory_unlock($1)`, lockKey)
		}
		if legacyLocked {
			_, _ = conn.Exec(context.Background(), `SELECT pg_advisory_unlock(hashtext($1))`, key)
		}
		conn.Release()
		return nil, nil, false, nil
	}
	return conn, func() {
		_, _ = conn.Exec(context.Background(),
			`SELECT pg_advisory_unlock(hashtext($1)), pg_advisory_unlock($2)`, key, lockKey)
		conn.Release()
	}, true, nil
}

func scanOutboxEntries(rows pgx.Rows) ([]OutboxEntry, error) {
	var entries []OutboxEntry
	for rows.Next() {
		var e OutboxEntry
		if err := rows.Scan(&e.ID, &e.TenantID, &e.Kind, &e.Payload, &e.Status, &e.Attempts, &e.CreatedAt); err != nil {
			return nil, err
		}
		entries = append(entries, e)
	}
	return entries, rows.Err()
}

// DeletePublishedBefore deletes at most limit fully delivered (status
// 'published') and fully projected (projected_at set) rows older than
// olderThan. Rows in flight and dead letters are never touched: pending
// rows still owe a delivery, dead rows await operator replay or discard.
func (r *OutboxRepo) DeletePublishedBefore(ctx context.Context, olderThan time.Time, limit int) (int64, error) {
	tag, err := r.pool.Exec(ctx,
		`DELETE FROM outbox_events
		 WHERE id IN (
			SELECT id FROM outbox_events
			WHERE status = 'published' AND projected_at IS NOT NULL AND created_at < $1
			LIMIT $2
		 )`,
		olderThan, limit)
	if err != nil {
		return 0, err
	}
	return tag.RowsAffected(), nil
}
