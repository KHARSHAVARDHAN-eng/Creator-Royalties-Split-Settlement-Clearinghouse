package httpserver

import (
	"context"
	"encoding/json"
	"math"
	"net/http"
	"sync"
	"time"
)

// DependencyChecker verifies live connectivity to an external dependency.
type DependencyChecker interface {
	Ping(ctx context.Context) error
}

// DependencyStatus represents the probe result for a single dependency.
type DependencyStatus struct {
	Status    string  `json:"status"`
	LatencyMS float64 `json:"latency_ms"`
	Error     string  `json:"error,omitempty"`
}

// HealthResponse is returned by GET /healthz.
type HealthResponse struct {
	Status    string                      `json:"status"`
	Service   string                      `json:"service"`
	Timestamp time.Time                   `json:"timestamp"`
	Checks    map[string]DependencyStatus `json:"checks"`
}

func (s *Server) handleHealthz(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), s.healthTimeout)
	defer cancel()

	checks := make(map[string]DependencyStatus, 2)
	var mu sync.Mutex
	var wg sync.WaitGroup

	probe := func(name string, checker DependencyChecker) {
		defer wg.Done()
		start := time.Now()
		var err error
		if checker == nil {
			err = context.DeadlineExceeded
		} else {
			err = checker.Ping(ctx)
		}
		latencyMS := math.Round(float64(time.Since(start).Microseconds())/10.0) / 100.0

		res := DependencyStatus{
			Status:    "ok",
			LatencyMS: latencyMS,
		}
		if err != nil {
			res.Status = "error"
			res.Error = err.Error()
		}

		mu.Lock()
		checks[name] = res
		mu.Unlock()
	}

	wg.Add(2)
	go probe("postgres", s.postgres)
	go probe("redis", s.redis)
	wg.Wait()

	healthy := checks["postgres"].Status == "ok" && checks["redis"].Status == "ok"

	resp := HealthResponse{
		Status:    "ok",
		Service:   s.serviceName,
		Timestamp: time.Now().UTC(),
		Checks:    checks,
	}

	statusCode := http.StatusOK
	if !healthy {
		resp.Status = "degraded"
		statusCode = http.StatusServiceUnavailable
	}

	writeJSON(w, statusCode, resp)
}

func writeJSON(w http.ResponseWriter, statusCode int, payload any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(statusCode)
	_ = json.NewEncoder(w).Encode(payload)
}
