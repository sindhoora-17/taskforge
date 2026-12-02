package queue

import (
	"context"
	"errors"
	"os"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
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
	if err := q.Acknowledge(ctx, id, "worker-a"); !errors.Is(err, ErrPendingOwnershipLost) {
		t.Fatalf("stale acknowledgement must fail: %v", err)
	}
	if err := q.Acknowledge(ctx, id, "worker-b"); err != nil {
		t.Fatal(err)
	}
	if err := q.RefreshPending(ctx, "worker-b", id); !errors.Is(err, ErrPendingOwnershipLost) {
		t.Fatalf("expected acknowledged message rejection, got %v", err)
	}
}

func TestPublishEventIsIdempotent(t *testing.T) {
	address := os.Getenv("TASKFORGE_TEST_REDIS_ADDR")
	if address == "" {
		t.Skip("set TASKFORGE_TEST_REDIS_ADDR")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	q := NewRedisQueue(address)
	defer q.Close()
	q.stream = "taskforge:test:" + uuid.NewString()
	q.deadLetterStream = q.stream + ":dead"
	defer q.client.Del(context.Background(), q.stream, q.deadLetterStream, q.stream+":published-events")
	j := job.Job{ID: uuid.NewString(), Type: "slow_task", Payload: []byte("{}"), MaxAttempts: 3, TimeoutSeconds: 30, UpdatedAt: time.Now()}
	for _, event := range []job.OutboxEvent{
		{ID: 1, Type: "enqueue", Job: j},
		{ID: 2, Type: "retry", Attempt: 1, Job: j},
		{ID: 3, Type: "dead_letter", Attempt: 3, Error: "failed", OriginalMessageID: "1-0", Job: j},
	} {
		for i := 0; i < 2; i++ {
			if err := q.PublishEvent(ctx, event); err != nil { t.Fatal(err) }
		}
	}
	for stream, want := range map[string]int64{q.stream: 2, q.deadLetterStream: 1} {
		got, err := q.client.XLen(ctx, stream).Result()
		if err != nil || got != want { t.Fatalf("stream %s: got %d, %v; want %d", stream, got, err, want) }
	}
}

func TestMalformedMessageQuarantine(t *testing.T) {
	address := os.Getenv("TASKFORGE_TEST_REDIS_ADDR")
	if address == "" { t.Skip("set TASKFORGE_TEST_REDIS_ADDR") }
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	q := NewRedisQueue(address)
	defer q.Close()
	q.stream = "taskforge:test:" + uuid.NewString()
	defer q.client.Del(context.Background(), q.stream, q.stream+":quarantine")
	if err := q.CreateConsumerGroup(ctx); err != nil { t.Fatal(err) }
	badID, err := q.client.XAdd(ctx, &redis.XAddArgs{Stream: q.stream, Values: map[string]any{"payload":"secret"}}).Result()
	if err != nil { t.Fatal(err) }
	if _, err := q.Read(ctx, "consumer-a"); !errors.Is(err, ErrNoMessage) { t.Fatalf("expected quarantined message: %v", err) }
	entries, err := q.client.XRange(ctx, q.stream+":quarantine", "-", "+").Result()
	if err != nil || len(entries) != 1 || entries[0].Values["original_message_id"] != badID { t.Fatalf("quarantine: %v %v", entries, err) }
	if _, exists := entries[0].Values["payload"]; exists { t.Fatal("raw payload leaked") }
	pending, err := q.client.XPending(ctx, q.stream, q.group).Result()
	if err != nil || pending.Count != 0 { t.Fatalf("pending: %v %v", pending, err) }
	id, err := q.Enqueue(ctx, job.Job{ID: uuid.NewString(), Type: "slow_task", Payload: []byte("{}"), MaxAttempts: 3, TimeoutSeconds: 30})
	if err != nil { t.Fatal(err) }
	msg, err := q.Read(ctx, "consumer-a")
	if err != nil || msg.ID != id || msg.Consumer != "consumer-a" { t.Fatalf("valid message: %v %v", msg, err) }
}
