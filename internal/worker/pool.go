package worker

import (
	"context"
	"errors"
	"fmt"
	"log"
	"sync"
	"time"

	"github.com/sindhoora-17/taskforge/internal/queue"
)

type QueueReader interface {
	PendingMessageRefresher
	Read(
		ctx context.Context,
		consumerName string,
	) (queue.Message, error)
}

type MessageProcessor interface {
	Process(ctx context.Context, message queue.Message) error
}

type Pool struct {
	queue             QueueReader
	processor         MessageProcessor
	consumerPrefix    string
	concurrency       int
	heartbeatInterval time.Duration
	idleMax time.Duration
}

func NewPool(
	queue QueueReader,
	processor MessageProcessor,
	consumerPrefix string,
	concurrency int,
) *Pool {
	return &Pool{
		queue:             queue,
		processor:         processor,
		consumerPrefix:    consumerPrefix,
		concurrency:       concurrency,
		heartbeatInterval: 5 * time.Second,
	}
}

// SetIdleBackoff enables nonblocking queue reads with bounded idle polling.
func (p *Pool) SetIdleBackoff(maxDelay time.Duration) { p.idleMax=maxDelay }

func (p *Pool) Run(ctx context.Context) {
	p.RunWithDrain(ctx, ctx)
}

// RunWithDrain stops intake on intakeCtx cancellation but allows accepted work
// to complete until executionCtx is canceled.
func (p *Pool) RunWithDrain(intakeCtx, executionCtx context.Context) {
	var waitGroup sync.WaitGroup

	for workerNumber := 1; workerNumber <= p.concurrency; workerNumber++ {
		waitGroup.Add(1)

		consumerName := fmt.Sprintf(
			"%s-%d",
			p.consumerPrefix,
			workerNumber,
		)

		go func() {
			defer waitGroup.Done()
			p.runConsumer(intakeCtx, executionCtx, consumerName)
		}()
	}

	waitGroup.Wait()
}

func (p *Pool) runConsumer(
	ctx context.Context,
	executionCtx context.Context,
	consumerName string,
) {
	log.Printf("Consumer %s started", consumerName)
	defer log.Printf("Consumer %s stopped", consumerName)

	consecutiveReadFailures := 0
	idleDelay := time.Second

	for {
		if ctx.Err() != nil {
			return
		}

		message, err := p.queue.Read(ctx, consumerName)

		if errors.Is(err, queue.ErrNoMessage) {
			consecutiveReadFailures = 0
			if p.idleMax>0 {
				timer:=time.NewTimer(idleDelay)
				select {case <-ctx.Done():timer.Stop();return;case <-timer.C:}
				idleDelay=min(p.idleMax,idleDelay*2)
			}
			continue
		}

		if err != nil {
			if ctx.Err() != nil {
				return
			}

			consecutiveReadFailures++

			retryDelay := calculateDependencyBackoff(
				consecutiveReadFailures,
			)

			log.Printf(
				"Consumer %s failed to read message: %v; retrying in %s",
				consumerName,
				err,
				retryDelay,
			)

			timer := time.NewTimer(retryDelay)

			select {
			case <-ctx.Done():
				timer.Stop()

				return

			case <-timer.C:
			}

			continue
		}

		consecutiveReadFailures = 0
		idleDelay=time.Second

		log.Printf(
			"Consumer %s received job %s (%s)",
			consumerName,
			message.JobID,
			message.Type,
		)

		if err := processWithHeartbeat(executionCtx, p.queue, p.processor, consumerName, message, p.heartbeatInterval); err != nil {
			log.Printf(
				"Consumer %s failed job %s: %v",
				consumerName,
				message.JobID,
				err,
			)

			continue
		}

		log.Printf(
			"Consumer %s processed job %s",
			consumerName,
			message.JobID,
		)
	}
}
