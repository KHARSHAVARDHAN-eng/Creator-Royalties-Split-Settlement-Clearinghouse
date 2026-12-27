package httpserver

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

type stubChecker struct {
	err   error
	delay time.Duration
}

func (s stubChecker) Ping(ctx context.Context) error {
	if s.delay > 0 {
		select {
		case <-time.After(s.delay):
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return s.err
}

func testLogger() *slog.Logger {
	return slog.New(slog.NewJSONHandler(io.Discard, nil))
}

func TestHealthzAllHealthy(t *testing.T) {
	srv := New(Options{
		ServiceName:   "royalties-clearinghouse",
		HealthTimeout: 500 * time.Millisecond,
		Logger:        testLogger(),
		Postgres:      stubChecker{},
		Redis:         stubChecker{},
	})

	req := httptest.NewRequest(http.MethodGet, "/healthz", nil)
	req.Header.Set("X-Request-Id", "req-test-123")
	rec := httptest.NewRecorder()

	srv.Handler().ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want %d; body=%s", rec.Code, http.StatusOK, rec.Body.String())
	}
	if got := rec.Header().Get("X-Request-Id"); got != "req-test-123" {
		t.Errorf("X-Request-Id = %q, want req-test-123", got)
	}
	if ct := rec.Header().Get("Content-Type"); ct != "application/json; charset=utf-8" {
		t.Errorf("Content-Type = %q, want application/json; charset=utf-8", ct)
	}

	var resp HealthResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("unmarshal response: %v", err)
	}
	if resp.Status != "ok" {
		t.Errorf("resp.Status = %q, want ok", resp.Status)
	}
	if resp.Service != "royalties-clearinghouse" {
		t.Errorf("resp.Service = %q, want royalties-clearinghouse", resp.Service)
	}
	if resp.Checks["postgres"].Status != "ok" || resp.Checks["redis"].Status != "ok" {
		t.Errorf("unexpected checks: %+v", resp.Checks)
	}
}

func TestHealthzDegradedDependencies(t *testing.T) {
	tests := []struct {
		name      string
		pg        DependencyChecker
		redis     DependencyChecker
		wantPG    string
		wantRedis string
	}{
		{
			name:      "postgres down",
			pg:        stubChecker{err: errors.New("connection refused")},
			redis:     stubChecker{},
			wantPG:    "error",
			wantRedis: "ok",
		},
		{
			name:      "redis down",
			pg:        stubChecker{},
			redis:     stubChecker{err: errors.New("i/o timeout")},
			wantPG:    "ok",
			wantRedis: "error",
		},
		{
			name:      "both down",
			pg:        stubChecker{err: errors.New("db down")},
			redis:     stubChecker{err: errors.New("redis down")},
			wantPG:    "error",
			wantRedis: "error",
		},
		{
			name:      "postgres timeout",
			pg:        stubChecker{delay: 250 * time.Millisecond},
			redis:     stubChecker{},
			wantPG:    "error",
			wantRedis: "ok",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			srv := New(Options{
				ServiceName:   "royalties-clearinghouse",
				HealthTimeout: 50 * time.Millisecond,
				Logger:        testLogger(),
				Postgres:      tc.pg,
				Redis:         tc.redis,
			})

			req := httptest.NewRequest(http.MethodGet, "/healthz", nil)
			rec := httptest.NewRecorder()
			srv.Handler().ServeHTTP(rec, req)

			if rec.Code != http.StatusServiceUnavailable {
				t.Fatalf("status = %d, want %d; body=%s", rec.Code, http.StatusServiceUnavailable, rec.Body.String())
			}
			if rec.Header().Get("X-Request-Id") == "" {
				t.Errorf("expected generated X-Request-Id header")
			}

			var resp HealthResponse
			if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
				t.Fatalf("unmarshal response: %v", err)
			}
			if resp.Status != "degraded" {
				t.Errorf("resp.Status = %q, want degraded", resp.Status)
			}
			if resp.Checks["postgres"].Status != tc.wantPG {
				t.Errorf("postgres status = %q, want %q", resp.Checks["postgres"].Status, tc.wantPG)
			}
			if resp.Checks["redis"].Status != tc.wantRedis {
				t.Errorf("redis status = %q, want %q", resp.Checks["redis"].Status, tc.wantRedis)
			}
		})
	}
}

func TestHealthzMethodNotAllowed(t *testing.T) {
	srv := New(Options{
		Logger:   testLogger(),
		Postgres: stubChecker{},
		Redis:    stubChecker{},
	})

	req := httptest.NewRequest(http.MethodPost, "/healthz", nil)
	rec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, req)

	if rec.Code != http.StatusMethodNotAllowed {
		t.Fatalf("status = %d, want %d", rec.Code, http.StatusMethodNotAllowed)
	}
}
