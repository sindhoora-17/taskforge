package repository

import (
	"context"
	"errors"
	"os"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/sindhoora-17/taskforge/internal/job"
)

func TestExecutionFencing(t *testing.T) {
	dsn := os.Getenv("TASKFORGE_TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("set TASKFORGE_TEST_DATABASE_URL to run PostgreSQL integration tests")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	repo := NewPostgresJobRepository(pool)
	id := uuid.NewString()
	now := time.Now().UTC()
	if err := repo.Create(ctx, job.Job{
		ID: id, Type: "slow_task", Payload: []byte("{}"), Status: job.StatusQueued,
		MaxAttempts: 2, TimeoutSeconds: 30, CreatedAt: now, UpdatedAt: now,
	}); err != nil {
		t.Fatal(err)
	}
	defer func() {
		cleanup, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		_, _ = pool.Exec(cleanup, "DELETE FROM job_outbox WHERE job_id = $1", id)
		_, _ = pool.Exec(cleanup, "DELETE FROM jobs WHERE id = $1", id)
	}()
	claim := func(status job.Status, attempts int, want bool) {
		t.Helper()
		got, err := repo.ClaimForExecution(ctx, id, status, attempts, "message-1")
		if err != nil || got != want {
			t.Fatalf("claim %s/%d = %v, %v; want %v", status, attempts, got, err, want)
		}
	}
	claim(job.StatusQueued, 0, true)
	due := now.Add(time.Hour)
	if err := repo.MarkRetrying(ctx, id, 1, "temporary", due); err != nil {
		t.Fatal(err)
	}
	var count int
	if err := pool.QueryRow(ctx, "SELECT COUNT(*) FROM job_outbox WHERE job_id = $1 AND event_type = 'retry' AND execution_attempt = 1 AND next_attempt_at = $2", id, due).Scan(&count); err != nil || count != 1 {
		t.Fatalf("missing durable retry event: %d, %v", count, err)
	}
	claim(job.StatusRetrying, 1, false)
	if _, err := pool.Exec(ctx, "UPDATE jobs SET next_attempt_at = NOW() - INTERVAL '1 second' WHERE id = $1", id); err != nil {
		t.Fatal(err)
	}
	claim(job.StatusRetrying, 1, true)
	for _, err := range []error{
		repo.UpdateStatus(ctx, id, job.StatusCompleted, 1),
		repo.MarkRetrying(ctx, id, 1, "stale", due),
		repo.MarkFailed(ctx, id, 1, "stale", "stale-message"),
	} {
		if !errors.Is(err, ErrExecutionLost) {
			t.Fatalf("expected stale attempt rejection, got %v", err)
		}
	}
	claim(job.StatusRunning, 2, false)
	if err := repo.MarkFailed(ctx, id, 2, "final error", "message-2"); err != nil {
		t.Fatal(err)
	}
	if err := pool.QueryRow(ctx, "SELECT COUNT(*) FROM job_outbox WHERE job_id = $1 AND event_type = 'dead_letter' AND execution_attempt = 2 AND original_message_id = 'message-2' AND execution_error = 'final error'", id).Scan(&count); err != nil || count != 1 {
		t.Fatalf("missing durable failure event: %d, %v", count, err)
	}
	stored, err := repo.GetByID(ctx, id)
	if err != nil || stored.Status != job.StatusFailed || stored.Attempts != 2 {
		t.Fatalf("unexpected final state: %+v, %v", stored, err)
	}
}
