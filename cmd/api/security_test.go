package main

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/sindhoora-17/taskforge/internal/job"
)

func TestSecurityMiddleware(t *testing.T) {
	key := strings.Repeat("a", 64)
	cfg := securityConfig{key: key, origin: "https://example.test", readLimit: 2, writeLimit: 1}
	h := secureAPI(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}), cfg)
	send := func(method, path, token, origin string) *httptest.ResponseRecorder {
		t.Helper()
		r := httptest.NewRequest(method, path, nil)
		if token != "" { r.Header.Set("Authorization", "Bearer "+token) }
		if origin != "" { r.Header.Set("Origin", origin) }
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		return w
	}
	if w := send("GET", "/health/live", "", ""); w.Code != 200 { t.Fatal(w.Code) }
	if w := send("GET", "/jobs/1", "", ""); w.Code != 401 { t.Fatal(w.Code) }
	if w := send("GET", "/metrics", "wrong", ""); w.Code != 401 { t.Fatal(w.Code) }
	if w := send("GET", "/metrics", key, "https://wrong.test"); w.Code != 403 { t.Fatal(w.Code) }
	if w := send("GET", "/metrics", key, cfg.origin); w.Code != 200 ||
		w.Header().Get("Access-Control-Allow-Origin") != cfg.origin ||
		w.Header().Get("Cache-Control") != "no-store" { t.Fatal(w.Code, w.Header()) }
	if w := send("POST", "/jobs", key, ""); w.Code != 200 { t.Fatal(w.Code) }
	if w := send("POST", "/jobs", key, ""); w.Code != 429 || w.Header().Get("Retry-After") == "" { t.Fatal(w.Code) }
	if w := send("GET", "/metrics", key, ""); w.Code != 200 { t.Fatal(w.Code) }
	if w := send("GET", "/metrics", key, ""); w.Code != 429 { t.Fatal(w.Code) }

	r := httptest.NewRequest("OPTIONS", "/jobs", nil)
	r.Header.Set("Origin", cfg.origin)
	r.Header.Set("Access-Control-Request-Method", "POST")
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	if w.Code != 204 || !strings.Contains(w.Header().Get("Access-Control-Allow-Headers"), "Authorization") { t.Fatal(w.Code, w.Header()) }
}

func TestTokenBucketRefill(t *testing.T) {
	b := newBucket(2)
	now := b.last
	if !b.allow(now) || !b.allow(now) || b.allow(now) { t.Fatal("unexpected initial capacity") }
	if b.allow(now.Add(29*time.Second)) || !b.allow(now.Add(30*time.Second)) { t.Fatal("unexpected refill") }
}

func TestSecurityConfigFailsClosed(t *testing.T) {
	t.Setenv("TASKFORGE_API_KEY", "")
	if _, err := loadSecurityConfig(); err == nil { t.Fatal("missing key accepted") }
	t.Setenv("TASKFORGE_API_KEY", strings.Repeat("x", 64))
	t.Setenv("TASKFORGE_ALLOWED_ORIGIN", "*")
	if _, err := loadSecurityConfig(); err == nil { t.Fatal("wildcard origin accepted") }
	t.Setenv("TASKFORGE_ALLOWED_ORIGIN", "https://example.test")
	t.Setenv("TASKFORGE_READ_LIMIT", "0")
	if _, err := loadSecurityConfig(); err == nil { t.Fatal("invalid limit accepted") }
	t.Setenv("TASKFORGE_READ_LIMIT", "120")
	t.Setenv("TASKFORGE_WRITE_LIMIT", "10")
	if _, err := loadSecurityConfig(); err != nil { t.Fatal(err) }
}

func TestJobPayloadSafeguards(t *testing.T) {
	repo := &fakeJobRepository{jobs: make(map[string]job.Job)}
	h := &api{jobs: repo}
	for _, body := range []string{
		`{"type":"unknown","payload":{}}`,
		`{"type":"generate_report","payload":{"report_name":""}}`,
		`{"type":"slow_task","payload":{"duration_ms":120001}}`,
		`{"type":"flaky_task","payload":{"failures_before_success":-1}}`,
		`{"type":"slow_task","payload":{"duration_ms":100,"unknown":true}}`,
		`{"type":"slow_task","payload":[]}`,
	} {
		w := httptest.NewRecorder()
		h.createJobHandler(w, httptest.NewRequest("POST", "/jobs", strings.NewReader(body)))
		if w.Code != 400 { t.Fatalf("accepted invalid body: %s (%d)", body, w.Code) }
	}
	w := httptest.NewRecorder()
	body := `{"type":"generate_report","payload":{"report_name":"`+strings.Repeat("x", 40000)+`"}}`
	h.createJobHandler(w, httptest.NewRequest("POST", "/jobs", strings.NewReader(body)))
	if w.Code != 413 || len(repo.jobs) != 0 { t.Fatal(w.Code, len(repo.jobs)) }
}
