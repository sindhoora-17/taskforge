package repository

import (
	"context"
	"errors"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/sindhoora-17/taskforge/internal/job"
)

func TestConcurrentIdempotentSubmissions(t *testing.T) {
	dsn := os.Getenv("TASKFORGE_TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("set TASKFORGE_TEST_DATABASE_URL")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	key := uuid.NewString()
	defer func() {
		cleanup, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_, _ = pool.Exec(cleanup, "DELETE FROM jobs WHERE idempotency_key = $1", key)
	}()
	repo := NewPostgresJobRepository(pool)
	newJob := func(payload string) job.Job {
		now := time.Now().UTC()
		return job.Job{ID: uuid.NewString(), Type: "slow_task", Payload: []byte(payload),
			Status: job.StatusQueued, MaxAttempts: 3, TimeoutSeconds: 30, CreatedAt: now, UpdatedAt: now}
	}
	type result struct {
		id string
		replayed bool
		err error
	}
	const n = 16
	results := make(chan result, n)
	start := make(chan struct{})
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			stored, replayed, err := repo.CreateIdempotent(ctx, newJob(`{"a":1,"b":2}`), key)
			results <- result{stored.ID, replayed, err}
		}()
	}
	close(start)
	wg.Wait()
	close(results)
	var id string
	created := 0
	for r := range results {
		if r.err != nil { t.Fatal(r.err) }
		if id == "" { id = r.id }
		if r.id != id { t.Fatal("multiple jobs created") }
		if !r.replayed { created++ }
	}
	if created != 1 { t.Fatalf("expected one creation, got %d", created) }
	var count int
	if err := pool.QueryRow(ctx, "SELECT COUNT(*) FROM job_outbox WHERE job_id = $1", id).Scan(&count); err != nil || count != 1 {
		t.Fatalf("outbox count: %d, %v", count, err)
	}
	stored, replayed, err := repo.CreateIdempotent(ctx, newJob(`{"b":2,"a":1}`), key)
	if err != nil || !replayed || stored.ID != id { t.Fatalf("equivalent JSON replay: %v %v", replayed, err) }
	_, _, err = repo.CreateIdempotent(ctx, newJob(`{"a":3}`), key)
	if !errors.Is(err, ErrIdempotencyConflict) { t.Fatalf("expected conflict, got %v", err) }
}
