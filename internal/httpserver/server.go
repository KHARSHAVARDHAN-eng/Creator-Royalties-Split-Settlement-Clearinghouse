package httpserver

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"log/slog"
	"net/http"
	"runtime/debug"
	"strings"
	"time"

	"github.com/KHARSHAVARDHAN-eng/Creator-Royalties-Split-Settlement-Clearinghouse/internal/observability"
)

type ctxKey string

const requestIDKey ctxKey = "request_id"

// Options configures the HTTP server router, health probes, and domain services.
type Options struct {
	ServiceName   string
	HealthTimeout time.Duration
	Logger        *slog.Logger
	Postgres      DependencyChecker
	Redis         DependencyChecker
	Ingester      EventIngester
	Reverser      EventReverser
	Querier       LedgerQuerier
	Payouts        PayoutManager
	Settler        PayoutSettler
	Outbox         OutboxManager
	Reconciliation ReconciliationManager
	Metrics        *observability.Metrics
	APIKeys        []string
	RateLimitRPS   float64
	RateLimitBurst int
	Clock          func() time.Time
}

// Server wraps the REST API router and middleware stack.
type Server struct {
	mux            *http.ServeMux
	handler        http.Handler
	logger         *slog.Logger
	serviceName    string
	healthTimeout  time.Duration
	postgres       DependencyChecker
	redis          DependencyChecker
	ingester       EventIngester
	reverser       EventReverser
	querier        LedgerQuerier
	payouts        PayoutManager
	settler        PayoutSettler
	outbox         OutboxManager
	reconciliation ReconciliationManager
	metrics        *observability.Metrics
	apiKeys        [][]byte
	limiter        *rateLimiter
}

// New constructs a configured HTTP Server with registered routes and middleware.
func New(opts Options) *Server {
	if opts.Logger == nil {
		opts.Logger = slog.Default()
	}
	if opts.ServiceName == "" {
		opts.ServiceName = "royalties-clearinghouse"
	}
	if opts.HealthTimeout <= 0 {
		opts.HealthTimeout = 2 * time.Second
	}
	if opts.Metrics == nil {
		opts.Metrics = observability.NewMetrics()
	}

	var keyBytes [][]byte
	for _, k := range opts.APIKeys {
		trimmed := strings.TrimSpace(k)
		if trimmed != "" {
			keyBytes = append(keyBytes, []byte(trimmed))
		}
	}

	s := &Server{
		mux:            http.NewServeMux(),
		logger:         opts.Logger,
		serviceName:    opts.ServiceName,
		healthTimeout:  opts.HealthTimeout,
		postgres:       opts.Postgres,
		redis:          opts.Redis,
		ingester:       opts.Ingester,
		reverser:       opts.Reverser,
		querier:        opts.Querier,
		payouts:        opts.Payouts,
		settler:        opts.Settler,
		outbox:         opts.Outbox,
		reconciliation: opts.Reconciliation,
		metrics:        opts.Metrics,
		apiKeys:        keyBytes,
		limiter:        newRateLimiter(opts.RateLimitRPS, opts.RateLimitBurst, opts.Clock),
	}

	s.registerRoutes()
	s.handler = s.recoveryMiddleware(
		s.requestIDMiddleware(
			s.loggingMiddleware(
				s.apiKeyAuthMiddleware(
					s.rateLimitMiddleware(s.mux),
				),
			),
		),
	)
	return s
}

// Handler returns the root http.Handler with middleware attached.
func (s *Server) Handler() http.Handler {
	return s.handler
}

func (s *Server) registerRoutes() {
	s.mux.HandleFunc("GET /healthz", s.handleHealthz)
	s.mux.HandleFunc("GET /metrics", s.handleMetrics)
	s.mux.HandleFunc("POST /v1/events/ingest", s.handleIngestEvent)
	s.mux.HandleFunc("POST /v1/events/reverse", s.handleReverseEvent)
	s.mux.HandleFunc("GET /v1/accounts", s.handleListAccounts)
	s.mux.HandleFunc("GET /v1/accounts/{account_id}/balance", s.handleGetAccountBalance)
	s.mux.HandleFunc("GET /v1/accounts/{account_id}/statement", s.handleGetAccountStatement)
	s.mux.HandleFunc("GET /v1/journal-entries", s.handleListJournalEntries)
	s.mux.HandleFunc("GET /v1/journal-entries/{entry_id}", s.handleGetJournalEntry)
	s.mux.HandleFunc("POST /v1/payouts/batches", s.handleCreatePayoutBatch)
	s.mux.HandleFunc("GET /v1/payouts/batches", s.handleListPayoutBatches)
	s.mux.HandleFunc("GET /v1/payouts/batches/{batch_id}", s.handleGetPayoutBatch)
	s.mux.HandleFunc("POST /v1/payouts/batches/{batch_id}/settle", s.handleSettlePayoutBatch)
	s.mux.HandleFunc("GET /v1/outbox", s.handleListOutboxEvents)
	s.mux.HandleFunc("POST /v1/outbox/{outbox_id}/requeue", s.handleRequeueOutboxEvent)
	s.mux.HandleFunc("POST /v1/reconciliation/runs", s.handleRunReconciliation)
	s.mux.HandleFunc("GET /v1/reconciliation/runs", s.handleListReconciliationRuns)
	s.mux.HandleFunc("GET /v1/reconciliation/runs/{run_id}", s.handleGetReconciliationRun)
	s.mux.HandleFunc("GET /v1/reconciliation/alerts", s.handleListReconciliationAlerts)
}

func (s *Server) requestIDMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		reqID := r.Header.Get("X-Request-Id")
		if reqID == "" {
			reqID = generateRequestID()
		}
		w.Header().Set("X-Request-Id", reqID)
		ctx := context.WithValue(r.Context(), requestIDKey, reqID)
		next.ServeHTTP(w, r.WithContext(ctx))
	})
}

func (s *Server) loggingMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		rw := &statusRecorder{ResponseWriter: w, statusCode: http.StatusOK}
		next.ServeHTTP(rw, r)

		dur := time.Since(start)
		route := r.Pattern
		if route == "" {
			route = r.URL.Path
		}
		s.metrics.RecordHTTPRequest(r.Method, route, rw.statusCode, dur)

		reqID, _ := r.Context().Value(requestIDKey).(string)
		s.logger.Info("http_request",
			slog.String("request_id", reqID),
			slog.String("method", r.Method),
			slog.String("route", route),
			slog.String("path", r.URL.Path),
			slog.Int("status", rw.statusCode),
			slog.Float64("duration_ms", float64(dur.Microseconds())/1000.0),
		)
	})
}

func (s *Server) recoveryMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer func() {
			if rec := recover(); rec != nil {
				s.logger.Error("http_panic_recovered",
					slog.Any("panic", rec),
					slog.String("path", r.URL.Path),
					slog.String("stack", string(debug.Stack())),
				)
				writeJSON(w, http.StatusInternalServerError, map[string]string{
					"error": "internal server error",
				})
			}
		}()
		next.ServeHTTP(w, r)
	})
}

type statusRecorder struct {
	http.ResponseWriter
	statusCode int
}

func (r *statusRecorder) WriteHeader(code int) {
	r.statusCode = code
	r.ResponseWriter.WriteHeader(code)
}

func generateRequestID() string {
	var b [12]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "req-fallback"
	}
	return hex.EncodeToString(b[:])
}
