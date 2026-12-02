package main

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/joho/godotenv"
	"github.com/sindhoora-17/taskforge/internal/job"
	"github.com/sindhoora-17/taskforge/internal/outbox"
	taskqueue "github.com/sindhoora-17/taskforge/internal/queue"
	"github.com/sindhoora-17/taskforge/internal/repository"
	"github.com/sindhoora-17/taskforge/internal/telemetry"
)

type jobRepository interface {
	CreateIdempotent(ctx context.Context, newJob job.Job, key string) (job.Job, bool, error)
	GetByID(ctx context.Context, jobID string) (job.Job, error)
	GetMetrics(ctx context.Context) (job.Metrics, error)
}

type api struct {
	jobs jobRepository
	demo bool
}

func main() {
	if err := godotenv.Load(); err != nil {
		log.Println(".env file not found; using system environment variables")
	}

	databaseURL := os.Getenv("DATABASE_URL")
	if databaseURL == "" {
		log.Fatal("DATABASE_URL is required")
	}

	security, err := loadSecurityConfig()
	if err != nil { log.Fatal(err) }

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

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

	log.Println("Connected to PostgreSQL")
	redisAddress := os.Getenv("REDIS_ADDR")
	if redisAddress == "" {
		log.Fatal("REDIS_ADDR is required")
	}

	redisQueue, err := taskqueue.OpenRedisQueue(redisAddress,demo)
	if err != nil { log.Fatal(err) }

	defer func() {
		if err := redisQueue.Close(); err != nil {
			log.Printf("failed to close Redis connection: %v", err)
		}
	}()

	probeCtx, cancelProbe := context.WithTimeout(ctx, 2*time.Second)
	if err := redisQueue.Ping(probeCtx); err != nil {
		log.Printf("Redis unavailable at startup; accepting durable submissions: %v", err)
	} else {
		log.Println("Connected to Redis")
	}
	cancelProbe()

	jobRepository := repository.NewPostgresJobRepository(pool)
	if demo { jobRepository.EnableDemoBudget() }

	handler := &api{
		jobs: jobRepository,
		demo: demo,
	}

	dispatchInterval := 250*time.Millisecond
	if demo { dispatchInterval=5*time.Second }
	outboxDispatcher := outbox.NewDispatcher(
		pool,
		redisQueue,
		dispatchInterval,
	)

	dispatcherCtx, cancelDispatcher := context.WithCancel(context.Background())
	defer cancelDispatcher()
	dispatcherDone := make(chan struct{})
	go func() {
		defer close(dispatcherDone)
		outboxDispatcher.Run(dispatcherCtx)
	}()
	health := &healthChecks{db: pool, redis: redisQueue}
	stopMetrics, err := telemetry.Start(os.Getenv("TASKFORGE_METRICS_ADDR"), http.HandlerFunc(handler.prometheusHandler))
	if err != nil { log.Fatal(err) }
	defer stopMetrics()

	mux := http.NewServeMux()

	mux.HandleFunc("GET /health", health.status)
	mux.HandleFunc("GET /health/live", health.live)
	mux.HandleFunc("GET /health/ready", health.ready)
	history := historyAPI{repo: jobRepository}
	operations := operationsAPI{repo: jobRepository}
	mux.HandleFunc("GET /workers", operations.workers)
	mux.HandleFunc("GET /dead-letter", operations.deadLetters)
	if !demo { mux.HandleFunc("POST /jobs/{id}/redrive", operations.redrive) } else {
		mux.HandleFunc("POST /jobs/{id}/redrive",func(w http.ResponseWriter,r *http.Request){writeJSON(w,403,map[string]string{"error":"redrive is disabled in the public demo"})})
	}
	mux.HandleFunc("GET /jobs", history.jobs)
	mux.HandleFunc("GET /jobs/{id}/events", history.events)
	mux.HandleFunc("POST /jobs", handler.createJobHandler)
	mux.HandleFunc("GET /jobs/{id}", handler.getJobHandler)
	mux.HandleFunc("GET /metrics", handler.metricsHandler)

	server := &http.Server{
		Addr:              listenAddress(),
		Handler:           telemetry.Default.HTTP(secureAPI(mux, security)),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout: 10 * time.Second,
		WriteTimeout: 15 * time.Second,
		IdleTimeout: 60 * time.Second,
		MaxHeaderBytes: 16 * 1024,
	}

	log.Println("TaskForge API is running on http://localhost:8080")

	serveErr := make(chan error, 1)
	go func() { serveErr <- server.ListenAndServe() }()
	select {
	case <-ctx.Done():
	case err := <-serveErr:
		if !errors.Is(err, http.ErrServerClosed) { log.Printf("HTTP server failed: %v", err) }
	}
	health.draining.Store(true)
	shutdownCtx, cancelShutdown := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancelShutdown()
	if err := server.Shutdown(shutdownCtx); err != nil {
		log.Printf("HTTP drain expired: %v", err)
		_ = server.Close()
	}
	cancelDispatcher()
	select {
	case <-dispatcherDone:
	case <-time.After(5*time.Second):
		log.Print("dispatcher shutdown deadline expired")
	}
	log.Print("API stopped")
}

func (a *api) metricsHandler(
	w http.ResponseWriter,
	r *http.Request,
) {
	metrics, err := a.jobs.GetMetrics(r.Context())
	if err != nil {
		log.Printf("failed to retrieve metrics: %v", err)

		writeJSON(
			w,
			http.StatusInternalServerError,
			map[string]string{
				"error": "failed to retrieve metrics",
			},
		)
		return
	}

	writeJSON(w, http.StatusOK, metrics)
}

func (a *api) createJobHandler(w http.ResponseWriter, r *http.Request) {
	defer r.Body.Close()

	r.Body = http.MaxBytesReader(w, r.Body, 32<<10)

	var request job.CreateRequest

	decoder := json.NewDecoder(r.Body)
	decoder.DisallowUnknownFields()

	if err := decoder.Decode(&request); err != nil {
		var tooLarge *http.MaxBytesError
		if errors.As(err, &tooLarge) {
			writeJSON(w, http.StatusRequestEntityTooLarge, map[string]string{"error": "request exceeds 32 KiB"})
			return
		}
		writeJSON(w, http.StatusBadRequest, map[string]string{
			"error": "request body must contain valid JSON",
		})
		return
	}

	if err := decoder.Decode(new(any)); err != io.EOF {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "request must contain exactly one JSON object"})
		return
	}

	key := r.Header.Get("Idempotency-Key")
	if values := r.Header.Values("Idempotency-Key"); len(values) > 0 {
		valid := len(values) == 1 && len(key) >= 1 && len(key) <= 128
		for _, ch := range key {
			if ch < 33 || ch > 126 || ch == ',' { valid = false }
		}
		if !valid {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid Idempotency-Key"})
			return
		}
	}

	request.Type = strings.TrimSpace(request.Type)

	if request.Type == "" {
		writeJSON(w, http.StatusBadRequest, map[string]string{
			"error": "job type is required",
		})
		return
	}

	if len(request.Payload) == 0 || string(request.Payload) == "null" {
		writeJSON(w, http.StatusBadRequest, map[string]string{
			"error": "job payload is required",
		})
		return
	}

	if request.MaxAttempts == 0 {
		request.MaxAttempts = 3
	}

	if request.MaxAttempts < 1 || request.MaxAttempts > 10 {
		writeJSON(w, http.StatusBadRequest, map[string]string{
			"error": "max_attempts must be between 1 and 10",
		})
		return
	}

	if request.TimeoutSeconds == 0 {
		request.TimeoutSeconds = 30
	}

	if request.TimeoutSeconds < 1 || request.TimeoutSeconds > 3600 {
		writeJSON(w, http.StatusBadRequest, map[string]string{
			"error": "timeout_seconds must be between 1 and 3600",
		})
		return
	}

	if err := validatePayload(request.Type, request.Payload); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}

	if a.demo {
		if _,err:=uuid.Parse(key); err!=nil {writeJSON(w,400,map[string]string{"error":"public demo requires a UUID idempotency key"});return}
		if err:=validateDemoRequest(&request);err!=nil{writeJSON(w,400,map[string]string{"error":err.Error()});return}
	}
	now := time.Now().UTC()

	newJob := job.Job{
		ID:             uuid.NewString(),
		Type:           request.Type,
		Payload:        request.Payload,
		Status:         job.StatusQueued,
		Attempts:       0,
		MaxAttempts:    request.MaxAttempts,
		TimeoutSeconds: request.TimeoutSeconds,
		CreatedAt:      now,
		UpdatedAt:      now,
	}

	storedJob, replayed, err := a.jobs.CreateIdempotent(r.Context(), newJob, key)
	if errors.Is(err, repository.ErrDemoBudget) {
		writeJSON(w,429,map[string]string{"error":"public demo submission budget exhausted"});return
	}
	if errors.Is(err, repository.ErrIdempotencyConflict) {
		writeJSON(w, http.StatusConflict, map[string]string{"error": "idempotency key already used for a different request"})
		return
	}
	if err != nil {
		log.Printf("failed to store job: %v", err)

		writeJSON(w, http.StatusInternalServerError, map[string]string{
			"error": "failed to create job",
		})
		return
	}

	w.Header().Set("Location", "/jobs/"+storedJob.ID)
	if replayed {
		w.Header().Set("Idempotency-Replayed", "true")
		writeJSON(w, http.StatusOK, storedJob)
		return
	}
	log.Printf("Created job %s with a pending outbox event", storedJob.ID)
	writeJSON(w, http.StatusAccepted, storedJob)
}

func (a *api) getJobHandler(w http.ResponseWriter, r *http.Request) {
	jobID := r.PathValue("id")

	if _, err := uuid.Parse(jobID); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{
			"error": "invalid job id",
		})
		return
	}

	storedJob, err := a.jobs.GetByID(r.Context(), jobID)

	if errors.Is(err, repository.ErrJobNotFound) {
		writeJSON(w, http.StatusNotFound, map[string]string{
			"error": "job not found",
		})
		return
	}

	if err != nil {
		log.Printf("failed to retrieve job: %v", err)

		writeJSON(w, http.StatusInternalServerError, map[string]string{
			"error": "failed to retrieve job",
		})
		return
	}

	writeJSON(w, http.StatusOK, storedJob)
}

func writeJSON(w http.ResponseWriter, status int, data any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)

	if err := json.NewEncoder(w).Encode(data); err != nil {
		log.Printf("failed to encode response: %v", err)
	}
}
