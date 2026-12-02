package telemetry

import (
	"fmt"
	"io"
	"net/http"
	"sort"
	"strings"
	"sync"
	"time"
)

// Registry exposes a small, fixed-cardinality Prometheus text format registry.
// Labels are chosen by application code, never by job IDs or user payloads.
type Registry struct {
	mu sync.Mutex
	counters map[string]uint64
	gauges map[string]int64
	histograms map[string]*histogram
}

type histogram struct {
	count uint64
	sum float64
	buckets [10]uint64
}

var bounds = [...]float64{0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 5, 120}
var Default = New()

func New() *Registry {
	return &Registry{counters: make(map[string]uint64), gauges: make(map[string]int64), histograms: make(map[string]*histogram)}
}

func (r *Registry) Inc(name string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.counters[name]++
}

func (r *Registry) AddGauge(name string, delta int64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.gauges[name] += delta
}

func (r *Registry) SetGauge(name string, value int64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.gauges[name] = value
}

func (r *Registry) Observe(name string, elapsed time.Duration) {
	r.mu.Lock()
	defer r.mu.Unlock()
	h := r.histograms[name]
	if h == nil { h = &histogram{}; r.histograms[name] = h }
	v := elapsed.Seconds()
	h.count++
	h.sum += v
	for i, bound := range bounds {
		if v <= bound { h.buckets[i]++ }
	}
}

func (r *Registry) Write(w io.Writer) {
	r.mu.Lock()
	defer r.mu.Unlock()
	var lines []string
	for name, value := range r.counters {
		lines = append(lines, fmt.Sprintf("# TYPE %s counter\n%s %d\n", name, name, value))
	}
	for name, value := range r.gauges {
		lines = append(lines, fmt.Sprintf("# TYPE %s gauge\n%s %d\n", name, name, value))
	}
	for name, h := range r.histograms {
		var b strings.Builder
		fmt.Fprintf(&b, "# TYPE %s histogram\n", name)
		for i, bound := range bounds {
			fmt.Fprintf(&b, "%s_bucket{le=%q} %d\n", name, fmt.Sprint(bound), h.buckets[i])
		}
		fmt.Fprintf(&b, "%s_bucket{le=\"+Inf\"} %d\n%s_sum %g\n%s_count %d\n", name, h.count, name, h.sum, name, h.count)
		lines = append(lines, b.String())
	}
	sort.Strings(lines)
	for _, line := range lines { fmt.Fprint(w, line) }
}

func (r *Registry) ServeHTTP(w http.ResponseWriter, req *http.Request) {
	if req.Method != http.MethodGet {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
	r.Write(w)
}

func (r *Registry) Gauge(name string) int64 {
 r.mu.Lock(); defer r.mu.Unlock(); return r.gauges[name]
}
