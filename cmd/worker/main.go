package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"os/signal"
	"strconv"
	"sync"
	"syscall"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/joho/godotenv"
	"github.com/sindhoora-17/taskforge/internal/executor"
	"github.com/sindhoora-17/taskforge/internal/queue"
	"github.com/sindhoora-17/taskforge/internal/repository"
	"github.com/sindhoora-17/taskforge/internal/worker"
	"github.com/sindhoora-17/taskforge/internal/telemetry"
)

func main() {
	if err := godotenv.Load(); err != nil {
		log.Println(".env file not found; using system environment variables")
	}

	ctx, stop := signal.NotifyContext(
		context.Background(),
		os.Interrupt,
		syscall.SIGTERM,
	)
	defer stop()

	databaseURL := os.Getenv("DATABASE_URL")
	if databaseURL == "" {
		log.Fatal("DATABASE_URL is required")
	}

	demo := os.Getenv("TASKFORGE_DEMO") == "true"
	dbConfig, err := pgxpool.ParseConfig(databaseURL)
	if err != nil { log.Fatal("invalid database configuration") }
	if demo { dbConfig.MaxConns=3; dbConfig.MinConns=0; dbConfig.MaxConnIdleTime=30*time.Second }
	pool, err := pgxpool.NewWithConfig(ctx, dbConfig)
	if err != nil {
		log.Fatalf("failed to create database pool: %v", err)
	}
	defer pool.Close()

	if err := pool.Ping(ctx); err != nil {
		log.Fatalf("failed to connect to PostgreSQL: %v", err)
	}

	redisAddress := os.Getenv("REDIS_ADDR")
	if redisAddress == "" {
		log.Fatal("REDIS_ADDR is required")
	}

	redisQueue, err := queue.OpenRedisQueue(redisAddress,demo)
	if err != nil { log.Fatal(err) }

	defer func() {
		if err := redisQueue.Close(); err != nil {
			log.Printf("failed to close Redis connection: %v", err)
		}
	}()

	if err := redisQueue.Ping(ctx); err != nil {
		log.Fatalf("failed to connect to Redis: %v", err)
	}

	if err := redisQueue.CreateConsumerGroup(ctx); err != nil {
		log.Fatalf("failed to create Redis consumer group: %v", err)
	}

	hostname, err := os.Hostname()
	if err != nil {
		log.Fatalf("failed to determine hostname: %v", err)
	}

	consumerName := fmt.Sprintf("%s-%d-%s", hostname, os.Getpid(), uuid.NewString())
	workerConcurrency := 4

	if configuredConcurrency := os.Getenv("WORKER_CONCURRENCY"); configuredConcurrency != "" {
		parsedConcurrency, err := strconv.Atoi(configuredConcurrency)
		if err != nil || parsedConcurrency < 1 {
			log.Fatal("WORKER_CONCURRENCY must be a positive integer")
		}

		workerConcurrency = parsedConcurrency
	}

	if demo { workerConcurrency=1 }
	telemetry.Default.SetGauge("taskforge_worker_capacity", int64(workerConcurrency+1))
	stopMetrics, err := telemetry.Start(os.Getenv("TASKFORGE_METRICS_ADDR"), telemetry.Default)
	if err != nil { log.Fatal(err) }
	defer stopMetrics()

	jobRepository := repository.NewPostgresJobRepository(pool)
	registryDone := startRegistry(ctx, jobRepository, consumerName, workerConcurrency+1)
	defer registryDone()
	jobExecutor := executor.New("output")

	messageProcessor := worker.NewProcessor(
		jobRepository,
		redisQueue,
		jobExecutor,
	)
	workerPool := worker.NewPool(
		redisQueue,
		messageProcessor,
		consumerName,
		workerConcurrency,
	)

	if demo { workerPool.SetIdleBackoff(30*time.Second) }
	recoveryInterval:=5*time.Second
	if demo { recoveryInterval=60*time.Second }
	retryScheduler := worker.NewRetryScheduler(
		redisQueue,
		250*time.Millisecond,
		100,
	)

	messageRecovery := worker.NewRecovery(
		redisQueue,
		messageProcessor,
		consumerName+"-recovery",
		15*time.Second,
		recoveryInterval,
		100,
	)

	log.Printf(
		"Worker process %s started with concurrency %d",
		consumerName,
		workerConcurrency,
	)

	executionCtx, cancelExecution := context.WithCancel(context.Background())
	defer cancelExecution()
	var waitGroup sync.WaitGroup

	waitGroup.Add(2)
	if !demo { waitGroup.Add(1) }

	go func() {
		defer waitGroup.Done()
		messageRecovery.RunWithDrain(ctx, executionCtx)
	}()

	if !demo { go func() {
		defer waitGroup.Done()
		retryScheduler.Run(ctx)
	}() }

	go func() {
		defer waitGroup.Done()
		workerPool.RunWithDrain(ctx, executionCtx)
	}()
	done := make(chan struct{})
	go func() { waitGroup.Wait(); close(done) }()
	select {
	case <-done:
	case <-ctx.Done():
		log.Print("Worker intake stopped; draining active jobs")
		select {
		case <-done:
		case <-time.After(25*time.Second):
			log.Print("Worker drain deadline expired; canceling active executions")
			cancelExecution()
			select {
			case <-done:
			case <-time.After(5*time.Second):
				log.Print("Worker cancellation deadline expired; leaving pending messages recoverable")
				os.Exit(1)
			}
		}
	}

	log.Printf("Worker process %s stopped", consumerName)
}
