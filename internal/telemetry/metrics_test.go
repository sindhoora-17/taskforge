package telemetry

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestConcurrentMetrics(t *testing.T) {
	r := New()
	var wg sync.WaitGroup
	for i := 0; i < 100; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			r.Inc("test_requests_total")
			r.AddGauge("test_active",1)
			r.Observe("test_duration_seconds",10*time.Millisecond)
			r.AddGauge("test_active",-1)
		}()
	}
	wg.Wait()
	w := httptest.NewRecorder()
	r.ServeHTTP(w,httptest.NewRequest("GET","/metrics",nil))
	for _, want := range []string{
		"test_requests_total 100", "test_active 0",
		"test_duration_seconds_count 100",
		"test_duration_seconds_bucket{le=\"0.005\"} 0",
		"test_duration_seconds_bucket{le=\"0.01\"} 100",
		"test_duration_seconds_bucket{le=\"+Inf\"} 100",
	} {
		if !strings.Contains(w.Body.String(),want) { t.Fatalf("missing %s: %s",want,w.Body.String()) }
	}
}

func TestHTTPInstrumentation(t *testing.T) {
	r := New()
	h := r.HTTP(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusBadRequest)
	}))
	w := httptest.NewRecorder()
	h.ServeHTTP(w,httptest.NewRequest("GET","/jobs",nil))
	if w.Code != 400 { t.Fatal(w.Code) }
	var output strings.Builder
	r.Write(&output)
	for _, want := range []string{"taskforge_http_requests_total 1","taskforge_http_errors_total 1","taskforge_http_inflight 0","taskforge_http_request_duration_seconds_count 1"} {
		if !strings.Contains(output.String(),want) { t.Fatal(output.String()) }
	}
}
