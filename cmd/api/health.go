package main

import (
	"context"
	"net/http"
	"sync"
	"sync/atomic"
	"time"
)

type dependencyPinger interface {
	Ping(context.Context) error
}

type healthChecks struct {
	db dependencyPinger
	redis dependencyPinger
	draining atomic.Bool
}

func (h *healthChecks) live(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{"status": "alive", "service": "taskforge-api"})
}

// Readiness measures whether the API can accept durable submissions.
// Redis is not required for acceptance because PostgreSQL owns the outbox.
func (h *healthChecks) ready(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
	defer cancel()
	if h.draining.Load() || h.db.Ping(ctx) != nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"status": "not_ready"})
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"status": "ready"})
}

// Dependency health distinguishes degraded delivery from inability to accept jobs.
func (h *healthChecks) status(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
	defer cancel()
	var dbErr, redisErr error
	var wg sync.WaitGroup
	wg.Add(2)
	go func() { defer wg.Done(); dbErr = h.db.Ping(ctx) }()
	go func() { defer wg.Done(); redisErr = h.redis.Ping(ctx) }()
	wg.Wait()
	status, code := "healthy", http.StatusOK
	db, redis := "up", "up"
	if redisErr != nil {
		redis = "down"
		status = "degraded"
	}
	if dbErr != nil {
		db = "down"
		status, code = "unavailable", http.StatusServiceUnavailable
	}
	if h.draining.Load() {
		status, code = "draining", http.StatusServiceUnavailable
	}
	writeJSON(w, code, map[string]string{
		"status": status, "service": "taskforge-api",
		"postgres": db, "redis": redis,
	})
}
