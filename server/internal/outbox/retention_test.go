package outbox

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/agentium-lab/Janus/server/internal/driver/postgres"
)

type fakeRetentionRepo struct {
	mu         sync.Mutex
	deleted    int64
	deletedNow []time.Time
	err        error
}

func (f *fakeRetentionRepo) DeletePublishedBefore(ctx context.Context, olderThan time.Time, limit int) (int64, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.err != nil {
		return 0, f.err
	}
	remaining := len(f.deletedNow)
	if remaining == 0 {
		return 0, nil
	}
	n := limit
	if n > remaining {
		n = remaining
	}
	f.deleted += int64(n)
	f.deletedNow = f.deletedNow[n:]
	return int64(n), nil
}

func TestRetentionJanitor_BatchesUntilShort(t *testing.T) {
	repo := &fakeRetentionRepo{deletedNow: []time.Time{time.Now(), time.Now(), time.Now(), time.Now()}}
	j := NewRetentionJanitor(repo, 35).WithInterval(time.Hour).WithBatchSize(3)
	j.runOnce(context.Background())
	if repo.deleted != 4 {
		t.Fatalf("deleted %d, want 4 (batches of 3 until a short batch)", repo.deleted)
	}
}

func TestRetentionJanitor_DeleteErrorStopsRun(t *testing.T) {
	repo := &fakeRetentionRepo{err: context.DeadlineExceeded, deletedNow: []time.Time{time.Now(), time.Now()}}
	j := NewRetentionJanitor(repo, 35).WithInterval(time.Hour).WithBatchSize(3)
	j.runOnce(context.Background())
	if repo.deleted != 0 {
		t.Fatalf("a failed batch must stop the run: deleted %d", repo.deleted)
	}
}

func TestRetentionJanitor_CancelledContextNoop(t *testing.T) {
	repo := &fakeRetentionRepo{deletedNow: []time.Time{time.Now()}}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	j := NewRetentionJanitor(repo, 35)
	j.runOnce(ctx)
	if repo.deleted != 0 {
		t.Fatalf("cancelled context must be a noop: deleted %d", repo.deleted)
	}
}

// Live-PG: only rows satisfying ALL three conditions (published, projected,
// older than the window) are deleted; in-flight rows, dead letters and
// recent rows survive. Requires PostgreSQL; skips when unreachable.
func TestRetentionDelete_SelectiveAgainstRealSchema(t *testing.T) {
	pool := openOutboxTestDB(t)
	repo := postgres.NewOutboxRepo(pool)
	ctx := context.Background()

	seed := func(id, status string, projected bool, ageDays int) {
		var proj any
		if projected {
			proj = time.Now()
		}
		_, err := pool.Exec(ctx,
			`INSERT INTO outbox_events (id, tenant_id, kind, payload, status, projected_at, created_at)
			 VALUES ($1, 'acme', 'event_publish', '{}'::jsonb, $2, $3, now() - make_interval(days => $4))`,
			id, status, proj, ageDays)
		if err != nil {
			t.Fatalf("seed %s: %v", id, err)
		}
	}
	seed("old-published-projected", "published", true, 40)
	seed("old-published-unprojected", "published", false, 40)
	seed("old-pending", "pending", false, 40)
	seed("old-retry", "retry", false, 40)
	seed("old-dead", "dead", true, 40)
	seed("recent-published-projected", "published", true, 1)

	deleted, err := repo.DeletePublishedBefore(ctx, time.Now().AddDate(0, 0, -35), 100)
	if err != nil {
		t.Fatalf("delete: %v", err)
	}
	if deleted != 1 {
		t.Fatalf("deleted %d rows, want exactly 1 (the old published+projected row)", deleted)
	}
	var kept int
	if err := pool.QueryRow(ctx,
		`SELECT count(*) FROM outbox_events WHERE id IN
		 ('old-published-unprojected','old-pending','old-retry','old-dead','recent-published-projected')`).Scan(&kept); err != nil {
		t.Fatal(err)
	}
	if kept != 5 {
		t.Fatalf("%d of the 5 protected rows survived, want 5", kept)
	}
}
