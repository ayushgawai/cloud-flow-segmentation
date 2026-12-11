package service

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"sort"
	"sync"
	"sync/atomic"
	"time"
)

type Metrics struct {
	Dropped atomic.Uint64
	mu      sync.Mutex
	lag     map[int32]int64
}

func (m *Metrics) SetLag(partition int32, lag int64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.lag == nil {
		m.lag = make(map[int32]int64)
	}
	m.lag[partition] = max(0, lag)
}

func (m *Metrics) Forget(partition int32) {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.lag, partition)
}

func (m *Metrics) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "text/plain; version=0.0.4")
	fmt.Fprintf(w, "# TYPE flow_dropped_records_total counter\nflow_dropped_records_total %d\n", m.Dropped.Load())
	m.mu.Lock()
	defer m.mu.Unlock()
	fmt.Fprintln(w, "# TYPE flow_ingestion_lag_records gauge")
	keys := make([]int32, 0, len(m.lag))
	for p := range m.lag {
		keys = append(keys, p)
	}
	sort.Slice(keys, func(i, j int) bool { return keys[i] < keys[j] })
	for _, p := range keys {
		fmt.Fprintf(w, "flow_ingestion_lag_records{partition=\"%d\"} %d\n", p, m.lag[p])
	}
}

func Env(key, fallback string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}
	return fallback
}

func Mux(metrics *Metrics, ready func(context.Context) error) *http.ServeMux {
	mux := http.NewServeMux()
	mux.Handle("GET /metrics", metrics)
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
		defer cancel()
		if err := ready(ctx); err != nil {
			http.Error(w, "dependency unavailable", http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusOK)
	})
	return mux
}

func Serve(ctx context.Context, handler http.Handler) error {
	server := &http.Server{Addr: Env("HTTP_ADDR", ":8080"), Handler: handler,
		ReadHeaderTimeout: 3*time.Second, ReadTimeout: 10*time.Second, WriteTimeout: 16*time.Second,
		IdleTimeout: 60*time.Second, MaxHeaderBytes: 16 << 10}
	done := make(chan error, 1)
	go func() { done <- server.ListenAndServe() }()
	select {
	case err := <-done:
		return err
	case <-ctx.Done():
		drain, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err := server.Shutdown(drain); err != nil {
			return err
		}
		if err := <-done; !errors.Is(err, http.ErrServerClosed) {
			return err
		}
		return nil
	}
}
