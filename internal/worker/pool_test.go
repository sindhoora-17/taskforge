package worker

import (
	"context"
	"testing"
	"time"

	"github.com/sindhoora-17/taskforge/internal/queue"
)

type heartbeatPoolQueue struct {
	messages chan queue.Message
	calls chan heartbeatTestCall
}

func (q *heartbeatPoolQueue) Read(ctx context.Context, _ string) (queue.Message, error) {
	select {
	case msg := <-q.messages:
		return msg, nil
	case <-ctx.Done():
		return queue.Message{}, ctx.Err()
	}
}

func (q *heartbeatPoolQueue) RefreshPending(ctx context.Context, consumer, id string) error {
	select {
	case q.calls <- heartbeatTestCall{consumerName: consumer, messageID: id}:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func TestPoolRefreshesActiveMessage(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	q := &heartbeatPoolQueue{
		messages: make(chan queue.Message, 1),
		calls: make(chan heartbeatTestCall, 1),
	}
	q.messages <- queue.Message{ID: "message-1", JobID: "job-1"}
	processor := &heartbeatTestProcessor{started: make(chan struct{}), release: make(chan struct{})}
	pool := NewPool(q, processor, "worker", 1)
	pool.heartbeatInterval = 10 * time.Millisecond
	done := make(chan struct{})
	go func() {
		defer close(done)
		pool.Run(ctx)
	}()
	select {
	case call := <-q.calls:
		if call.consumerName != "worker-1" || call.messageID != "message-1" {
			t.Fatalf("unexpected heartbeat: %+v", call)
		}
	case <-ctx.Done():
		t.Fatal("normal worker did not refresh pending message")
	}
	close(processor.release)
	cancel()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("worker pool did not stop")
	}
}

func TestPoolDrainsAcceptedExecution(t *testing.T) {
	intake, stopIntake := context.WithCancel(context.Background())
	defer stopIntake()
	execution, stopExecution := context.WithCancel(context.Background())
	defer stopExecution()
	q := &heartbeatPoolQueue{
		messages: make(chan queue.Message, 2),
		calls: make(chan heartbeatTestCall, 10),
	}
	q.messages <- queue.Message{ID: "active", JobID: "job-1"}
	q.messages <- queue.Message{ID: "next", JobID: "job-2"}
	processor := &heartbeatTestProcessor{started: make(chan struct{}), release: make(chan struct{})}
	pool := NewPool(q, processor, "worker", 1)
	pool.heartbeatInterval = 10*time.Millisecond
	done := make(chan struct{})
	go func() { defer close(done); pool.RunWithDrain(intake, execution) }()
	select {
	case <-processor.started:
	case <-time.After(time.Second): t.Fatal("execution did not start")
	}
	stopIntake()
	select {
	case <-q.calls:
	case <-done: t.Fatal("execution stopped before drain")
	case <-time.After(time.Second): t.Fatal("heartbeat stopped during drain")
	}
	close(processor.release)
	select {
	case <-done:
	case <-time.After(time.Second): t.Fatal("drain did not finish")
	}
	if len(q.messages) != 1 { t.Fatal("worker consumed new work after shutdown") }
}
