package main

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

type healthPinger struct { err error }

func (p healthPinger) Ping(context.Context) error { return p.err }

func TestHealthChecks(t *testing.T) {
	down := errors.New("dependency unavailable")
	for _, tc := range []struct {
		name string
		db, redis error
		draining bool
		readyCode, statusCode int
		status string
	}{
		{"healthy", nil, nil, false, 200, 200, "healthy"},
		{"redis outage", nil, down, false, 200, 200, "degraded"},
		{"database outage", down, nil, false, 503, 503, "unavailable"},
		{"draining", nil, nil, true, 503, 503, "draining"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := &healthChecks{db: healthPinger{tc.db}, redis: healthPinger{tc.redis}}
			h.draining.Store(tc.draining)
			req := httptest.NewRequest(http.MethodGet, "/health", nil)
			for _, check := range []struct {
				handler http.HandlerFunc
				code int
				body string
			}{
				{h.live, 200, "alive"},
				{h.ready, tc.readyCode, ""},
				{h.status, tc.statusCode, tc.status},
			} {
				w := httptest.NewRecorder()
				check.handler(w, req)
				if w.Code != check.code || !strings.Contains(w.Body.String(), check.body) {
					t.Fatalf("health response: %d %s", w.Code, w.Body.String())
				}
			}
		})
	}
}
