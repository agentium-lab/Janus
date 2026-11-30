package outbox

import (
	"context"
	"log"
	"sync"
	"time"
)

// RetentionRepo is the deletion surface the janitor needs.
type RetentionRepo interface {
	// DeletePublishedBefore deletes at most limit outbox rows that are fully
	// delivered (status 'published'), fully projected (projected_at set) and
	// older than olderThan, returning how many were deleted. Rows in flight
	// (pending/publishing/retry) and dead letters are never touched.
	DeletePublishedBefore(ctx context.Context, olderThan time.Time, limit int) (int64, error)
}

// RetentionJanitor periodically deletes published outbox rows past the
// configured retention window. The outbox is also Janus Enterprise's
// billing ledger (its fleet-meter rebuild reads a 30-day window at boot),
// so the window MUST stay above 30 days — the config validation refuses
// negative values and the recommended production value is 35.
//
// Deletion runs in bounded batches: one huge DELETE on a large table takes
// locks and bloats the table; the batch loop spreads the work over ticks.
type RetentionJanitor struct {
	repo          RetentionRepo
	retentionDays int
	interval      time.Duration
	batchSize     int
	done          chan struct{}
	once          sync.Once
}

func NewRetentionJanitor(repo RetentionRepo, retentionDays int) *RetentionJanitor {
	return &RetentionJanitor{
		repo:          repo,
		retentionDays: retentionDays,
		interval:      time.Hour,
		batchSize:     5000,
		done:          make(chan struct{}),
	}
}

func (j *RetentionJanitor) WithInterval(d time.Duration) *RetentionJanitor {
	if d > 0 {
		j.interval = d
	}
	return j
}

func (j *RetentionJanitor) WithBatchSize(n int) *RetentionJanitor {
	if n > 0 {
		j.batchSize = n
	}
	return j
}

func (j *RetentionJanitor) Stop() {
	j.once.Do(func() { close(j.done) })
}

func (j *RetentionJanitor) Start(ctx context.Context) {
	ticker := time.NewTicker(j.interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-j.done:
			return
		case <-ticker.C:
			j.runOnce(ctx)
		}
	}
}

// runOnce deletes expired rows in bounded batches until a batch comes back
// short (nothing left within the window) or the context is cancelled. The
// context cancellation between batches matters: a shutdown must not keep
// deleting after the process was asked to stop.
func (j *RetentionJanitor) runOnce(ctx context.Context) {
	cutoff := time.Now().AddDate(0, 0, -j.retentionDays)
	total := int64(0)
	for {
		if ctx.Err() != nil {
			return
		}
		n, err := j.repo.DeletePublishedBefore(ctx, cutoff, j.batchSize)
		if err != nil {
			log.Printf("outbox retention: batch delete: %v", err)
			return
		}
		total += n
		if n < int64(j.batchSize) {
			break
		}
	}
	if total > 0 {
		log.Printf("outbox retention: deleted %d published rows older than %d days", total, j.retentionDays)
	}
}
