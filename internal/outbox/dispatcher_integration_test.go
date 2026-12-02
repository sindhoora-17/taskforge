package outbox

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/sindhoora-17/taskforge/internal/job"
	"github.com/sindhoora-17/taskforge/internal/repository"
)

type outagePublisher struct {
	fail bool
	events []job.OutboxEvent
}

func (p *outagePublisher) PublishEvent(_ context.Context, event job.OutboxEvent) error {
	if p.fail {
		return errors.New("simulated Redis outage")
	}
	p.events = append(p.events, event)
	return nil
}

func TestDispatcherRecoversDurableEvents(t *testing.T) {
	dsn := os.Getenv("TASKFORGE_TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("set TASKFORGE_TEST_DATABASE_URL")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	admin, err := pgxpool.New(ctx, dsn)
	if err != nil { t.Fatal(err) }
	defer admin.Close()
	schema := "outbox_test_" + strings.ReplaceAll(uuid.NewString(), "-", "")
	if _, err := admin.Exec(ctx, "CREATE SCHEMA "+schema); err != nil { t.Fatal(err) }
	defer admin.Exec(context.Background(), "DROP SCHEMA "+schema+" CASCADE")
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil { t.Fatal(err) }
	cfg.ConnConfig.RuntimeParams["search_path"] = schema
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil { t.Fatal(err) }
	defer pool.Close()
	files, err := filepath.Glob("../../migrations/*.up.sql")
	if err != nil || len(files) == 0 { t.Fatalf("migrations: %v", err) }
	for _, file := range files {
		sql, err := os.ReadFile(file)
		if err != nil { t.Fatal(err) }
		if _, err := pool.Exec(ctx, string(sql)); err != nil { t.Fatalf("%s: %v", file, err) }
	}
	repo := repository.NewPostgresJobRepository(pool)
	id := uuid.NewString()
	now := time.Now().UTC()
	if err := repo.Create(ctx, job.Job{ID: id, Type: "slow_task", Payload: []byte("{}"),
		Status: job.StatusQueued, MaxAttempts: 2, TimeoutSeconds: 30, CreatedAt: now, UpdatedAt: now}); err != nil { t.Fatal(err) }
	pub := &outagePublisher{}
	d := NewDispatcher(pool, pub, time.Second)
	if ok, err := d.dispatchNext(ctx); !ok || err != nil { t.Fatalf("initial delivery: %v %v", ok, err) }
	claim := func(status job.Status, attempt int) {
		t.Helper()
		if ok, err := repo.ClaimForExecution(ctx, id, status, attempt, "original"); !ok || err != nil { t.Fatalf("claim: %v %v", ok, err) }
	}
	claim(job.StatusQueued, 0)
	if err := repo.MarkRetrying(ctx, id, 1, "temporary", now.Add(-time.Second)); err != nil { t.Fatal(err) }
	pub.fail = true
	if ok, err := d.dispatchNext(ctx); ok || err == nil { t.Fatal("expected publication failure") }
	var pending int
	if err := pool.QueryRow(ctx, "SELECT COUNT(*) FROM job_outbox WHERE published_at IS NULL AND event_type = 'retry' AND publish_attempts = 1").Scan(&pending); err != nil || pending != 1 { t.Fatalf("retry intent lost: %d %v", pending, err) }
	if _, err := pool.Exec(ctx, "UPDATE job_outbox SET next_attempt_at = NOW() WHERE published_at IS NULL"); err != nil { t.Fatal(err) }
	pub.fail = false
	if ok, err := d.dispatchNext(ctx); !ok || err != nil { t.Fatalf("retry delivery: %v %v", ok, err) }
	claim(job.StatusRetrying, 1)
	if err := repo.MarkFailed(ctx, id, 2, "final", "original"); err != nil { t.Fatal(err) }
	pub.fail = true
	if ok, err := d.dispatchNext(ctx); ok || err == nil { t.Fatal("expected dead-letter publication failure") }
	if _, err := pool.Exec(ctx, "UPDATE job_outbox SET next_attempt_at = NOW() WHERE published_at IS NULL"); err != nil { t.Fatal(err) }
	pub.fail = false
	if ok, err := d.dispatchNext(ctx); !ok || err != nil { t.Fatalf("dead-letter delivery: %v %v", ok, err) }
	if len(pub.events) != 3 || pub.events[1].Type != "retry" || pub.events[2].Type != "dead_letter" || pub.events[2].Error != "final" { t.Fatalf("unexpected deliveries: %+v", pub.events) }
}
