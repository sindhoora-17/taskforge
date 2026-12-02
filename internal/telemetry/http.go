package telemetry

import (
	"context"
	"fmt"
	"log"
	"net"
	"net/http"
	"time"
)

type statusWriter struct {
	http.ResponseWriter
	status int
}
func (w *statusWriter) WriteHeader(code int) {
	if w.status != 0 { return }
	w.status = code
	w.ResponseWriter.WriteHeader(code)
}
func (w *statusWriter) Write(p []byte) (int,error) {
	if w.status == 0 { w.WriteHeader(http.StatusOK) }
	return w.ResponseWriter.Write(p)
}
func (r *Registry) HTTP(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		start := time.Now()
		sw := &statusWriter{ResponseWriter:w}
		r.AddGauge("taskforge_http_inflight",1)
		defer func(){
			r.AddGauge("taskforge_http_inflight",-1)
			r.Inc("taskforge_http_requests_total")
			if sw.status >= 400 { r.Inc("taskforge_http_errors_total") }
			r.Observe("taskforge_http_request_duration_seconds",time.Since(start))
		}()
		next.ServeHTTP(sw,req)
	})
}

// Start binds before returning, making configuration failures visible.
func Start(address string, handler http.Handler) (func(),error) {
	if address == "" { return func(){},nil }
	listener,err := net.Listen("tcp",address)
	if err != nil { return nil,fmt.Errorf("listen metrics: %w",err) }
	mux := http.NewServeMux()
	mux.Handle("GET /metrics",handler)
	server := &http.Server{Handler:mux,ReadHeaderTimeout:3*time.Second,ReadTimeout:5*time.Second,WriteTimeout:5*time.Second,IdleTimeout:15*time.Second}
	go func(){ if err := server.Serve(listener); err != nil && err != http.ErrServerClosed { log.Printf("metrics server: %v",err) } }()
	return func(){
		ctx,cancel := context.WithTimeout(context.Background(),3*time.Second)
		defer cancel()
		if err := server.Shutdown(ctx); err != nil { _ = server.Close() }
	},nil
}
