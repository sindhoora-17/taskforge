package main

import (
	"crypto/sha256"
	"crypto/subtle"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"
)

type securityConfig struct {
	key string
	origin string
	readLimit int
	writeLimit int
}

func loadSecurityConfig() (securityConfig, error) {
	c := securityConfig{key: os.Getenv("TASKFORGE_API_KEY"), origin: os.Getenv("TASKFORGE_ALLOWED_ORIGIN"), readLimit: 120, writeLimit: 10}
	if len(c.key) < 32 || strings.TrimSpace(c.key) != c.key {
		return c, fmt.Errorf("TASKFORGE_API_KEY must contain at least 32 characters without surrounding whitespace")
	}
	if c.origin != "" {
		u, err := url.Parse(c.origin)
		if err != nil || u.Host == "" || (u.Scheme != "https" && u.Scheme != "http") ||
			u.User != nil || u.Path != "" || u.RawQuery != "" || u.Fragment != "" {
			return c, fmt.Errorf("TASKFORGE_ALLOWED_ORIGIN must be an exact HTTP(S) origin")
		}
	}
	for name, target := range map[string]*int{"TASKFORGE_READ_LIMIT": &c.readLimit, "TASKFORGE_WRITE_LIMIT": &c.writeLimit} {
		if value := os.Getenv(name); value != "" {
			n, err := strconv.Atoi(value)
			if err != nil || n < 1 || n > 10000 {
				return c, fmt.Errorf("%s must be between 1 and 10000", name)
			}
			*target = n
		}
	}
	return c, nil
}

// A fixed-size token bucket shared by all requests to this API instance.
// No per-IP map or trust in client-supplied proxy headers is needed.
type tokenBucket struct {
	mu sync.Mutex
	capacity float64
	tokens float64
	last time.Time
}

func newBucket(limit int) *tokenBucket {
	return &tokenBucket{capacity: float64(limit), tokens: float64(limit), last: time.Now()}
}

func (b *tokenBucket) allow(now time.Time) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	if elapsed := now.Sub(b.last).Seconds(); elapsed > 0 {
		b.tokens = min(b.capacity, b.tokens+elapsed*b.capacity/60)
		b.last = now
	}
	if b.tokens < 1 {
		return false
	}
	b.tokens--
	return true
}

func secureAPI(next http.Handler, c securityConfig) http.Handler {
	expected := sha256.Sum256([]byte(c.key))
	reads, writes := newBucket(c.readLimit), newBucket(c.writeLimit)
	probes := newBucket(120)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Content-Type-Options", "nosniff")
		w.Header().Set("X-Frame-Options", "DENY")
		w.Header().Set("Referrer-Policy", "no-referrer")
		w.Header().Set("Cache-Control", "no-store")
		w.Header().Set("Content-Security-Policy", "default-src 'none'; frame-ancestors 'none'")
		w.Header().Add("Vary", "Origin")
		if origin := r.Header.Get("Origin"); origin != "" {
			if c.origin == "" || origin != c.origin {
				writeJSON(w, http.StatusForbidden, map[string]string{"error": "origin not allowed"})
				return
			}
			w.Header().Set("Access-Control-Allow-Origin", c.origin)
			w.Header().Set("Access-Control-Expose-Headers", "Location, Idempotency-Replayed, Retry-After")
			if r.Method == http.MethodOptions {
				method := r.Header.Get("Access-Control-Request-Method")
				if method != http.MethodGet && method != http.MethodPost {
					writeJSON(w, http.StatusForbidden, map[string]string{"error": "method not allowed"})
					return
				}
				w.Header().Set("Access-Control-Allow-Methods", "GET, POST, OPTIONS")
				w.Header().Set("Access-Control-Allow-Headers", "Authorization, Content-Type, Idempotency-Key")
				w.WriteHeader(http.StatusNoContent)
				return
			}
		}
		if r.Method == http.MethodGet && (r.URL.Path == "/health/live" || r.URL.Path == "/health/ready") {
			if !probes.allow(time.Now()) {
				w.Header().Set("Retry-After", "1")
				writeJSON(w, http.StatusTooManyRequests, map[string]string{"error": "probe rate limit exceeded"})
				return
			}
			next.ServeHTTP(w, r)
			return
		}
		auth := r.Header.Get("Authorization")
		token, ok := strings.CutPrefix(auth, "Bearer ")
		actual := sha256.Sum256([]byte(token))
		if !ok || len(r.Header.Values("Authorization")) != 1 ||
			subtle.ConstantTimeCompare(expected[:], actual[:]) != 1 {
			w.Header().Set("WWW-Authenticate", "Bearer")
			writeJSON(w, http.StatusUnauthorized, map[string]string{"error": "authentication required"})
			return
		}
		bucket := reads
		if r.Method == http.MethodPost {
			bucket = writes
		}
		if !bucket.allow(time.Now()) {
			w.Header().Set("Retry-After", strconv.Itoa(max(1, (60+int(bucket.capacity)-1)/int(bucket.capacity))))
			writeJSON(w, http.StatusTooManyRequests, map[string]string{"error": "rate limit exceeded"})
			return
		}
		next.ServeHTTP(w, r)
	})
}
