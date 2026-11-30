package auth

import (
	"context"
	"database/sql"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	_ "github.com/jackc/pgx/v5/stdlib"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func testDSN() string {
	host := os.Getenv("JANUS_PG_HOST")
	if host == "" {
		host = "/tmp"
	}
	port := os.Getenv("JANUS_PG_PORT")
	if port == "" {
		port = "5432"
	}
	user := os.Getenv("JANUS_PG_USER")
	if user == "" {
		user = "silv"
	}
	dbname := os.Getenv("JANUS_PG_DBNAME")
	if dbname == "" {
		dbname = "janus_test"
	}
	return fmt.Sprintf("host=%s port=%s user=%s dbname=%s sslmode=disable", host, port, user, dbname)
}

func setupTestDB(t *testing.T) (*sql.DB, func()) {
	t.Helper()
	dsn := testDSN()
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	if err := db.Ping(); err != nil {
		t.Skipf("pg not available: %v", err)
	}

	// The validator queries the canonical api_keys table, so a reachable
	// database without the schema applied cannot exercise these tests.
	var hasAPIKeys bool
	if err := db.QueryRowContext(context.Background(),
		`SELECT EXISTS (SELECT 1 FROM information_schema.tables
			WHERE table_schema = 'public' AND table_name = 'api_keys')`,
	).Scan(&hasAPIKeys); err != nil {
		t.Skipf("pg schema probe failed: %v", err)
	}
	if !hasAPIKeys {
		t.Skipf("pg reachable but api_keys is absent (schema not applied): %s", dsn)
	}

	cleanup := func() {
		db.Close()
	}

	return db, cleanup
}

// TestValidate_Integration_TouchesLastUsedThrottled proves the usage marker
// semantics against a real api_keys table: the first validation persists it,
// a validation within the touch interval does NOT rewrite it, and once the
// throttle window expires the next validation updates it again.
func TestValidate_Integration_TouchesLastUsedThrottled(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping integration test")
	}

	db, cleanup := setupTestDB(t)
	defer cleanup()

	validator := NewAPIKeyValidator(db)
	ctx := context.Background()

	raw, prefix, keyHash, err := GenerateKey()
	require.NoError(t, err)

	_, err = db.ExecContext(ctx,
		"INSERT INTO api_keys (tenant_id, key_hash, name, prefix) VALUES ($1, $2, $3, $4)",
		"test-tenant", keyHash, "touch-key", prefix,
	)
	require.NoError(t, err)

	var keyID string
	require.NoError(t, db.QueryRowContext(ctx,
		"SELECT id FROM api_keys WHERE prefix = $1", prefix).Scan(&keyID))

	lastUsed := func() string {
		var ts *string
		require.NoError(t, db.QueryRowContext(ctx,
			"SELECT to_char(last_used_at, 'YYYY-MM-DD HH24:MI:SS') FROM api_keys WHERE id = $1", keyID).Scan(&ts))
		if ts == nil {
			return ""
		}
		return *ts
	}

	_, err = validator.Validate(ctx, raw)
	require.NoError(t, err)
	first := lastUsed()
	if first == "" {
		t.Fatal("first validation must persist last_used_at")
	}

	// Backdate the marker, then validate again within the touch interval:
	// the throttled path must leave the backdated value alone.
	_, err = db.ExecContext(ctx, "UPDATE api_keys SET last_used_at = '2020-01-01 00:00:00+08' WHERE id = $1", keyID)
	require.NoError(t, err)
	_, err = validator.Validate(ctx, raw)
	require.NoError(t, err)
	if got := lastUsed(); got != "2020-01-01 00:00:00" {
		t.Fatalf("validation within the touch interval rewrote last_used_at: %q (want the backdated value)", got)
	}

	// Expire the throttle window: the next validation must refresh it.
	validator.mu.Lock()
	validator.lastTouch[keyID] = time.Now().Add(-2 * lastUsedTouchInterval)
	validator.mu.Unlock()
	_, err = validator.Validate(ctx, raw)
	require.NoError(t, err)
	if got := lastUsed(); strings.HasPrefix(got, "2020-01-01") {
		t.Fatalf("expired throttle must refresh last_used_at, got %q", got)
	}
}

func TestValidate_Integration(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping integration test")
	}

	db, cleanup := setupTestDB(t)
	defer cleanup()

	validator := NewAPIKeyValidator(db)
	ctx := context.Background()

	raw, prefix, keyHash, err := GenerateKey()
	require.NoError(t, err)

	_, err = db.ExecContext(ctx,
		"INSERT INTO api_keys (tenant_id, key_hash, name, prefix) VALUES ($1, $2, $3, $4)",
		"test-tenant", keyHash, "test-key", prefix,
	)
	require.NoError(t, err)

	gotTenant, err := validator.Validate(ctx, raw)
	assert.NoError(t, err)
	assert.Equal(t, "test-tenant", gotTenant)

	_, err = validator.Validate(ctx, "janus_invalidkey123456789012345678")
	assert.Error(t, err)
}

func TestMiddleware_Integration(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping integration test")
	}

	db, cleanup := setupTestDB(t)
	defer cleanup()

	validator := NewAPIKeyValidator(db)
	ctx := context.Background()

	raw, prefix, keyHash, err := GenerateKey()
	require.NoError(t, err)

	_, err = db.ExecContext(ctx,
		"INSERT INTO api_keys (tenant_id, key_hash, name, prefix) VALUES ($1, $2, $3, $4)",
		"acme", keyHash, "test-key", prefix,
	)
	require.NoError(t, err)

	var capturedTenant string
	inner := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		capturedTenant = TenantFromContext(r.Context())
		w.WriteHeader(http.StatusOK)
	})

	handler := Middleware(validator)(inner)

	r := httptest.NewRequest(http.MethodGet, "/v1/tenants", nil)
	r.Header.Set("X-API-Key", raw)
	w := httptest.NewRecorder()
	handler.ServeHTTP(w, r)

	assert.Equal(t, http.StatusOK, w.Code)
	assert.Equal(t, "acme", capturedTenant)
}
