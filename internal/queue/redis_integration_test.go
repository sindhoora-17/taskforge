package queue

import (
	"context"
	"errors"
	"os"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/sindhoora-17/taskforge/internal/job"
)

func TestRefreshPendingPreservesOwnership(t *testing.T) {
	address := os.Getenv("TASKFORGE_TEST_REDIS_ADDR")
	if address == "" {
		t.Skip("set TASKFORGE_TEST_REDIS_ADDR to run Redis integration tests")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	q := NewRedisQueue(address)
	defer q.Close()
	q.stream = "taskforge:test:" + uuid.NewString()
	t.Cleanup(func() {
		cleanupCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		// Use a separate connection because q is closed when this test returns.
		cleanup := NewRedisQueue(address)
		defer cleanup.Close()
		cleanup.client.Del(cleanupCtx, q.stream)
	})
	if err := q.CreateConsumerGroup(ctx); err != nil {
		t.Fatal(err)
	}
	id, err := q.Enqueue(ctx, job.Job{
		ID: uuid.NewString(), Type: "slow_task", Payload: []byte("{}"),
		MaxAttempts: 3, TimeoutSeconds: 30,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := q.Read(ctx, "worker-a"); err != nil {
		t.Fatal(err)
	}
	if err := q.RefreshPending(ctx, "worker-a", id); err != nil {
		t.Fatal(err)
	}
	messages, _, err := q.ClaimStale(ctx, "worker-b", 0, "0-0", 1)
	if err != nil || len(messages) != 1 || messages[0].ID != id {
		t.Fatalf("expected ownership transfer, got %v, %v", messages, err)
	}
	if err := q.RefreshPending(ctx, "worker-a", id); !errors.Is(err, ErrPendingOwnershipLost) {
		t.Fatalf("expected stale owner rejection, got %v", err)
	}
	if err := q.RefreshPending(ctx, "worker-b", id); err != nil {
		t.Fatalf("new owner should retain ownership: %v", err)
	}
	if err := q.Acknowledge(ctx, id); err != nil {
		t.Fatal(err)
	}
	if err := q.RefreshPending(ctx, "worker-b", id); !errors.Is(err, ErrPendingOwnershipLost) {
		t.Fatalf("expected acknowledged message rejection, got %v", err)
	}
}
