package httpserver_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/KHARSHAVARDHAN-eng/Creator-Royalties-Split-Settlement-Clearinghouse/internal/config"
	"github.com/KHARSHAVARDHAN-eng/Creator-Royalties-Split-Settlement-Clearinghouse/internal/db"
	"github.com/KHARSHAVARDHAN-eng/Creator-Royalties-Split-Settlement-Clearinghouse/internal/httpserver"
	"github.com/KHARSHAVARDHAN-eng/Creator-Royalties-Split-Settlement-Clearinghouse/internal/ledger"
	"github.com/KHARSHAVARDHAN-eng/Creator-Royalties-Split-Settlement-Clearinghouse/internal/observability"
	"github.com/KHARSHAVARDHAN-eng/Creator-Royalties-Split-Settlement-Clearinghouse/internal/outbox"
	"github.com/KHARSHAVARDHAN-eng/Creator-Royalties-Split-Settlement-Clearinghouse/internal/payout"
	"github.com/KHARSHAVARDHAN-eng/Creator-Royalties-Split-Settlement-Clearinghouse/internal/reconciliation"
	"github.com/KHARSHAVARDHAN-eng/Creator-Royalties-Split-Settlement-Clearinghouse/migrations"
	"github.com/jackc/pgx/v5/pgxpool"
)

type hardeningReverser struct {
	fn func(ctx context.Context, req ledger.ReverseRequest) (ledger.ReverseResult, error)
}

func (h hardeningReverser) Reverse(ctx context.Context, req ledger.ReverseRequest) (ledger.ReverseResult, error) {
	return h.fn(ctx, req)
}

type hardeningRecon struct {
	runFn func(ctx context.Context, req reconciliation.RunRequest) (reconciliation.RunReport, error)
}

func (h hardeningRecon) Run(ctx context.Context, req reconciliation.RunRequest) (reconciliation.RunReport, error) {
	return h.runFn(ctx, req)
}
func (h hardeningRecon) GetRun(context.Context, string, string) (reconciliation.RunReport, error) {
	return reconciliation.RunReport{}, nil
}
func (h hardeningRecon) ListRuns(context.Context, reconciliation.ListRunsFilter) (reconciliation.ListRunsResponse, error) {
	return reconciliation.ListRunsResponse{}, nil
}
func (h hardeningRecon) ListAlerts(context.Context, string, int, int) (reconciliation.ListAlertsResponse, error) {
	return reconciliation.ListAlertsResponse{}, nil
}

func TestAPIKeyAuthMiddleware(t *testing.T) {
	validBody := `{
		"tenant_id": "11111111-1111-4111-8111-111111111111",
		"external_event_id": "auth-evt-1",
		"split_rule_code": "default_royalty_split",
		"gross_amount_minor": 1000,
		"currency": "USD"
	}`

	t.Run("disabled by default when APIKeys is empty", func(t *testing.T) {
		srv := httpserver.New(httpserver.Options{
			Logger:   discardLogger(),
			Postgres: okHealthChecker{},
			Redis:    okHealthChecker{},
			Ingester: stubIngester{fn: func(_ context.Context, req ledger.IngestRequest) (ledger.IngestResult, error) {
				return ledger.IngestResult{
					HTTPStatus: http.StatusCreated,
					Response:   ledger.IngestResponse{EventID: "e1", JournalEntryID: "j1", GrossAmountMinor: req.GrossAmountMinor, Currency: req.Currency},
				}, nil
			}},
		})

		recMetrics := httptest.NewRecorder()
		srv.Handler().ServeHTTP(recMetrics, httptest.NewRequest(http.MethodGet, "/metrics", nil))
		if recMetrics.Code != http.StatusOK {
			t.Fatalf("GET /metrics without APIKeys = %d, want 200", recMetrics.Code)
		}

		req := httptest.NewRequest(http.MethodPost, "/v1/events/ingest", strings.NewReader(validBody))
		req.Header.Set("Idempotency-Key", "auth-off-1")
		rec := httptest.NewRecorder()
		srv.Handler().ServeHTTP(rec, req)
		if rec.Code != http.StatusCreated {
			t.Fatalf("POST /v1/events/ingest without APIKeys = %d, want 201", rec.Code)
		}
	})

	t.Run("enforced when APIKeys is configured", func(t *testing.T) {
		ingestCalls := 0
		srv := httpserver.New(httpserver.Options{
			Logger:   discardLogger(),
			Postgres: okHealthChecker{},
			Redis:    okHealthChecker{},
			APIKeys:  []string{"test-key-alpha", "test-key-beta"},
			Ingester: stubIngester{fn: func(_ context.Context, req ledger.IngestRequest) (ledger.IngestResult, error) {
				ingestCalls++
				return ledger.IngestResult{
					HTTPStatus: http.StatusCreated,
					Response:   ledger.IngestResponse{EventID: "e1", JournalEntryID: "j1", GrossAmountMinor: req.GrossAmountMinor, Currency: req.Currency},
				}, nil
			}},
		})

		// /healthz stays exempt for probes.
		recHealth := httptest.NewRecorder()
		srv.Handler().ServeHTTP(recHealth, httptest.NewRequest(http.MethodGet, "/healthz", nil))
		if recHealth.Code != http.StatusOK {
			t.Fatalf("GET /healthz without key = %d, want 200", recHealth.Code)
		}

		// Missing key on /metrics -> 401.
		recNoKeyMetrics := httptest.NewRecorder()
		srv.Handler().ServeHTTP(recNoKeyMetrics, httptest.NewRequest(http.MethodGet, "/metrics", nil))
		if recNoKeyMetrics.Code != http.StatusUnauthorized {
			t.Fatalf("GET /metrics without key = %d, want 401", recNoKeyMetrics.Code)
		}
		if recNoKeyMetrics.Header().Get("WWW-Authenticate") != "Bearer" {
			t.Errorf("WWW-Authenticate = %q, want Bearer", recNoKeyMetrics.Header().Get("WWW-Authenticate"))
		}
		var errEnv httpserver.ErrorResponse
		if err := json.Unmarshal(recNoKeyMetrics.Body.Bytes(), &errEnv); err != nil || errEnv.Error.Code != "unauthorized" {
			t.Errorf("unexpected 401 envelope: %s", recNoKeyMetrics.Body.String())
		}

		// Missing / wrong credentials on POST /v1/events/ingest -> 401 and handler not invoked.
		for _, tc := range []struct {
			name   string
			header string
			val    string
		}{
			{"missing", "", ""},
			{"wrong x-api-key", "X-API-Key", "wrong-key"},
			{"wrong bearer", "Authorization", "Bearer wrong-key"},
			{"non-bearer auth scheme", "Authorization", "Basic dGVzdDp0ZXN0"},
		} {
			req := httptest.NewRequest(http.MethodPost, "/v1/events/ingest", strings.NewReader(validBody))
			req.Header.Set("Idempotency-Key", "auth-fail")
			if tc.header != "" {
				req.Header.Set(tc.header, tc.val)
			}
			rec := httptest.NewRecorder()
			srv.Handler().ServeHTTP(rec, req)
			if rec.Code != http.StatusUnauthorized {
				t.Errorf("%s status = %d, want 401", tc.name, rec.Code)
			}
		}
		if ingestCalls != 0 {
			t.Fatalf("ingester called %d times on unauthorized requests, want 0", ingestCalls)
		}

		// Valid X-API-Key -> 201.
		req1 := httptest.NewRequest(http.MethodPost, "/v1/events/ingest", strings.NewReader(validBody))
		req1.Header.Set("Idempotency-Key", "auth-ok-1")
		req1.Header.Set("X-API-Key", "test-key-alpha")
		rec1 := httptest.NewRecorder()
		srv.Handler().ServeHTTP(rec1, req1)
		if rec1.Code != http.StatusCreated {
			t.Fatalf("valid X-API-Key status = %d, want 201; body=%s", rec1.Code, rec1.Body.String())
		}

		// Valid Authorization: Bearer -> 201.
		req2 := httptest.NewRequest(http.MethodPost, "/v1/events/ingest", strings.NewReader(validBody))
		req2.Header.Set("Idempotency-Key", "auth-ok-2")
		req2.Header.Set("Authorization", "Bearer test-key-beta")
		rec2 := httptest.NewRecorder()
		srv.Handler().ServeHTTP(rec2, req2)
		if rec2.Code != http.StatusCreated {
			t.Fatalf("valid Bearer status = %d, want 201; body=%s", rec2.Code, rec2.Body.String())
		}

		// Case-insensitive Bearer on /metrics -> 200.
		reqM := httptest.NewRequest(http.MethodGet, "/metrics", nil)
		reqM.Header.Set("Authorization", "bearer test-key-alpha")
		recM := httptest.NewRecorder()
		srv.Handler().ServeHTTP(recM, reqM)
		if recM.Code != http.StatusOK {
			t.Fatalf("GET /metrics with valid Bearer = %d, want 200", recM.Code)
		}
	})
}

func TestRateLimitMiddlewarePerIPAndPerKey(t *testing.T) {
	t.Run("per-IP limiting returns 429 with Retry-After, refills over time, isolates IPs, and ignores spoofed headers", func(t *testing.T) {
		var mu sync.Mutex
		now := time.Date(2026, 12, 28, 12, 0, 0, 0, time.UTC)
		clock := func() time.Time {
			mu.Lock()
			defer mu.Unlock()
			return now
		}

		srv := httpserver.New(httpserver.Options{
			Logger:         discardLogger(),
			Postgres:       okHealthChecker{},
			Redis:          okHealthChecker{},
			RateLimitRPS:   2,
			RateLimitBurst: 2,
			Clock:          clock,
		})

		doMetrics := func(remoteAddr, xff, spoofKey string) *httptest.ResponseRecorder {
			req := httptest.NewRequest(http.MethodGet, "/metrics", nil)
			req.RemoteAddr = remoteAddr
			if xff != "" {
				req.Header.Set("X-Forwarded-For", xff)
			}
			if spoofKey != "" {
				req.Header.Set("X-API-Key", spoofKey)
			}
			rec := httptest.NewRecorder()
			srv.Handler().ServeHTTP(rec, req)
			return rec
		}

		// Burst of 2 succeeds.
		r1 := doMetrics("203.0.113.10:40001", "", "")
		if r1.Code != http.StatusOK || r1.Header().Get("X-RateLimit-Limit") != "2" || r1.Header().Get("X-RateLimit-Remaining") != "1" {
			t.Fatalf("req1 status=%d limit=%q rem=%q", r1.Code, r1.Header().Get("X-RateLimit-Limit"), r1.Header().Get("X-RateLimit-Remaining"))
		}
		r2 := doMetrics("203.0.113.10:40002", "", "")
		if r2.Code != http.StatusOK || r2.Header().Get("X-RateLimit-Remaining") != "0" {
			t.Fatalf("req2 status=%d rem=%q", r2.Code, r2.Header().Get("X-RateLimit-Remaining"))
		}

		// 3rd request from same IP -> 429 with Retry-After >= 1.
		r3 := doMetrics("203.0.113.10:40003", "", "")
		if r3.Code != http.StatusTooManyRequests {
			t.Fatalf("req3 status=%d, want 429", r3.Code)
		}
		retrySec, err := strconv.Atoi(r3.Header().Get("Retry-After"))
		if err != nil || retrySec < 1 {
			t.Fatalf("Retry-After = %q, want integer >= 1", r3.Header().Get("Retry-After"))
		}
		var errEnv httpserver.ErrorResponse
		if err := json.Unmarshal(r3.Body.Bytes(), &errEnv); err != nil || errEnv.Error.Code != "rate_limit_exceeded" {
			t.Errorf("unexpected 429 body: %s", r3.Body.String())
		}

		// Spoofing an unauthenticated X-API-Key header from the same IP must NOT bypass per-IP limiting.
		rSpoof := doMetrics("203.0.113.10:40004", "", "spoofed-bypass-key")
		if rSpoof.Code != http.StatusTooManyRequests {
			t.Fatalf("spoofed header req status=%d, want 429", rSpoof.Code)
		}

		// /healthz stays exempt even when IP bucket is exhausted.
		hReq := httptest.NewRequest(http.MethodGet, "/healthz", nil)
		hReq.RemoteAddr = "203.0.113.10:40005"
		hRec := httptest.NewRecorder()
		srv.Handler().ServeHTTP(hRec, hReq)
		if hRec.Code != http.StatusOK {
			t.Fatalf("/healthz under exhausted IP status=%d, want 200", hRec.Code)
		}

		// Different client IP via X-Forwarded-For gets its own bucket.
		rOtherIP := doMetrics("10.0.0.1:50000", "198.51.100.7, 10.0.0.1", "")
		if rOtherIP.Code != http.StatusOK {
			t.Fatalf("other IP status=%d, want 200", rOtherIP.Code)
		}

		// Advancing clock by 600ms refills 1.2 tokens at 2 RPS -> original IP allowed again.
		mu.Lock()
		now = now.Add(600 * time.Millisecond)
		mu.Unlock()

		rRecovered := doMetrics("203.0.113.10:40006", "", "")
		if rRecovered.Code != http.StatusOK {
			t.Fatalf("recovered req status=%d, want 200", rRecovered.Code)
		}
	})

	t.Run("per-key buckets isolate distinct validated API keys sharing the same IP", func(t *testing.T) {
		now := time.Date(2026, 12, 28, 12, 0, 0, 0, time.UTC)
		srv := httpserver.New(httpserver.Options{
			Logger:         discardLogger(),
			Postgres:       okHealthChecker{},
			Redis:          okHealthChecker{},
			APIKeys:        []string{"client-key-1", "client-key-2"},
			RateLimitRPS:   1,
			RateLimitBurst: 1,
			Clock:          func() time.Time { return now },
		})

		callWithKey := func(key string) *httptest.ResponseRecorder {
			req := httptest.NewRequest(http.MethodGet, "/metrics", nil)
			req.RemoteAddr = "192.0.2.5:9000"
			req.Header.Set("X-API-Key", key)
			rec := httptest.NewRecorder()
			srv.Handler().ServeHTTP(rec, req)
			return rec
		}

		if rec := callWithKey("client-key-1"); rec.Code != http.StatusOK {
			t.Fatalf("key1 #1 = %d, want 200", rec.Code)
		}
		if rec := callWithKey("client-key-1"); rec.Code != http.StatusTooManyRequests || rec.Header().Get("Retry-After") != "1" {
			t.Fatalf("key1 #2 = %d retry=%q, want 429 retry=1", rec.Code, rec.Header().Get("Retry-After"))
		}
		// Distinct API key from the exact same IP still has its full bucket!
		if rec := callWithKey("client-key-2"); rec.Code != http.StatusOK {
			t.Fatalf("key2 #1 (same IP) = %d, want 200", rec.Code)
		}
		if rec := callWithKey("client-key-2"); rec.Code != http.StatusTooManyRequests {
			t.Fatalf("key2 #2 = %d, want 429", rec.Code)
		}
	})
}

func TestOversizedBody413AndPanicRecovery500(t *testing.T) {
	t.Run("bodies over 1 MiB return 413 payload_too_large across all JSON POST routes", func(t *testing.T) {
		srv := httpserver.New(httpserver.Options{
			Logger:   discardLogger(),
			Postgres: okHealthChecker{},
			Redis:    okHealthChecker{},
			Ingester: stubIngester{fn: func(context.Context, ledger.IngestRequest) (ledger.IngestResult, error) {
				t.Error("ingester should not be invoked on >1 MiB body")
				return ledger.IngestResult{}, nil
			}},
			Reverser: hardeningReverser{fn: func(context.Context, ledger.ReverseRequest) (ledger.ReverseResult, error) {
				t.Error("reverser should not be invoked on >1 MiB body")
				return ledger.ReverseResult{}, nil
			}},
			Payouts: stubPayoutManager{
				createFn: func(context.Context, payout.CreateBatchRequest) (payout.CreateBatchResult, error) {
					t.Error("payout CreateBatch should not be invoked on >1 MiB body")
					return payout.CreateBatchResult{}, nil
				},
			},
			Reconciliation: hardeningRecon{runFn: func(context.Context, reconciliation.RunRequest) (reconciliation.RunReport, error) {
				t.Error("reconciliation Run should not be invoked on >1 MiB body")
				return reconciliation.RunReport{}, nil
			}},
		})

		oversized := `{"pad":"` + strings.Repeat("a", (1<<20)+1024) + `"}`
		routes := []struct {
			path    string
			idemKey string
		}{
			{"/v1/events/ingest", "big-ing"},
			{"/v1/events/reverse", "big-rev"},
			{"/v1/payouts/batches", "big-pb"},
			{"/v1/reconciliation/runs", ""},
		}

		for _, rt := range routes {
			req := httptest.NewRequest(http.MethodPost, rt.path, strings.NewReader(oversized))
			req.Header.Set("Content-Type", "application/json")
			if rt.idemKey != "" {
				req.Header.Set("Idempotency-Key", rt.idemKey)
			}
			rec := httptest.NewRecorder()
			srv.Handler().ServeHTTP(rec, req)

			if rec.Code != http.StatusRequestEntityTooLarge {
				t.Errorf("POST %s >1MiB status = %d, want 413; body=%s", rt.path, rec.Code, rec.Body.String())
				continue
			}
			var errEnv httpserver.ErrorResponse
			if err := json.Unmarshal(rec.Body.Bytes(), &errEnv); err != nil || errEnv.Error.Code != "payload_too_large" {
				t.Errorf("POST %s >1MiB body = %s, want payload_too_large", rt.path, rec.Body.String())
			}
		}
	})

	t.Run("panic recovery returns 500 JSON, logs structured event, and preserves server availability", func(t *testing.T) {
		var logBuf bytes.Buffer
		logger := observability.NewLogger(slog.LevelInfo, "royalties-clearinghouse", "test", &logBuf)

		srv := httpserver.New(httpserver.Options{
			Logger:   logger,
			Postgres: okHealthChecker{},
			Redis:    okHealthChecker{},
			Ingester: stubIngester{fn: func(_ context.Context, req ledger.IngestRequest) (ledger.IngestResult, error) {
				if req.ExternalEventID == "trigger-panic" {
					panic("simulated unexpected nil dereference")
				}
				return ledger.IngestResult{
					HTTPStatus: http.StatusCreated,
					Response:   ledger.IngestResponse{EventID: "ok-e1", JournalEntryID: "ok-j1", GrossAmountMinor: req.GrossAmountMinor, Currency: req.Currency},
				}, nil
			}},
		})

		panicBody := `{
			"tenant_id": "11111111-1111-4111-8111-111111111111",
			"external_event_id": "trigger-panic",
			"split_rule_code": "default_royalty_split",
			"gross_amount_minor": 100,
			"currency": "USD"
		}`
		reqPanic := httptest.NewRequest(http.MethodPost, "/v1/events/ingest", strings.NewReader(panicBody))
		reqPanic.Header.Set("Idempotency-Key", "panic-idem-1")
		recPanic := httptest.NewRecorder()
		srv.Handler().ServeHTTP(recPanic, reqPanic)

		if recPanic.Code != http.StatusInternalServerError {
			t.Fatalf("panic status = %d, want 500; body=%s", recPanic.Code, recPanic.Body.String())
		}
		var bodyObj map[string]string
		if err := json.Unmarshal(recPanic.Body.Bytes(), &bodyObj); err != nil || bodyObj["error"] != "internal server error" {
			t.Fatalf("unexpected 500 body: %s", recPanic.Body.String())
		}
		if !strings.Contains(logBuf.String(), "http_panic_recovered") {
			t.Errorf("expected http_panic_recovered log line, got:\n%s", logBuf.String())
		}
		for _, line := range strings.Split(strings.TrimSpace(logBuf.String()), "\n") {
			var obj map[string]any
			if err := json.Unmarshal([]byte(line), &obj); err != nil {
				t.Errorf("non-JSON log line after panic: %q (%v)", line, err)
			}
		}

		// Subsequent healthy requests must continue succeeding cleanly.
		recHealth := httptest.NewRecorder()
		srv.Handler().ServeHTTP(recHealth, httptest.NewRequest(http.MethodGet, "/healthz", nil))
		if recHealth.Code != http.StatusOK {
			t.Fatalf("post-panic /healthz = %d, want 200", recHealth.Code)
		}
	})
}

type tenantTableState struct {
	Events           int
	JournalEntries   int
	Postings         int
	PayoutBatches    int
	PayoutBatchItems int
	OutboxEvents     int
	IdempotencyKeys  int
	Accounts         map[string][4]int64 // balance, debit, credit, version
}

func captureTenantState(t *testing.T, pool *pgxpool.Pool, tenantID string) tenantTableState {
	t.Helper()
	ctx := context.Background()
	st := tenantTableState{Accounts: make(map[string][4]int64)}
	queries := []struct {
		sql  string
		dest *int
	}{
		{`SELECT COUNT(*) FROM events WHERE tenant_id = $1`, &st.Events},
		{`SELECT COUNT(*) FROM journal_entries WHERE tenant_id = $1`, &st.JournalEntries},
		{`SELECT COUNT(*) FROM postings WHERE tenant_id = $1`, &st.Postings},
		{`SELECT COUNT(*) FROM payout_batches WHERE tenant_id = $1`, &st.PayoutBatches},
		{`SELECT COUNT(*) FROM payout_batch_items WHERE tenant_id = $1`, &st.PayoutBatchItems},
		{`SELECT COUNT(*) FROM outbox_events WHERE tenant_id = $1`, &st.OutboxEvents},
		{`SELECT COUNT(*) FROM idempotency_keys WHERE tenant_id = $1`, &st.IdempotencyKeys},
	}
	for _, q := range queries {
		if err := pool.QueryRow(ctx, q.sql, tenantID).Scan(q.dest); err != nil {
			t.Fatalf("count query %q: %v", q.sql, err)
		}
	}
	rows, err := pool.Query(ctx, `
		SELECT id, balance_minor, posted_debit_minor, posted_credit_minor, version
		FROM accounts
		WHERE tenant_id = $1
	`, tenantID)
	if err != nil {
		t.Fatalf("query accounts state: %v", err)
	}
	defer rows.Close()
	for rows.Next() {
		var id string
		var vals [4]int64
		if err := rows.Scan(&id, &vals[0], &vals[1], &vals[2], &vals[3]); err != nil {
			t.Fatalf("scan account state: %v", err)
		}
		st.Accounts[id] = vals
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("iterate account state: %v", err)
	}
	return st
}

func assertTenantStateEqual(t *testing.T, label string, before, after tenantTableState) {
	t.Helper()
	if before.Events != after.Events ||
		before.JournalEntries != after.JournalEntries ||
		before.Postings != after.Postings ||
		before.PayoutBatches != after.PayoutBatches ||
		before.PayoutBatchItems != after.PayoutBatchItems ||
		before.OutboxEvents != after.OutboxEvents ||
		before.IdempotencyKeys != after.IdempotencyKeys {
		t.Fatalf("%s table row counts mutated!\n before=%+v\n after=%+v", label, before, after)
	}
	if len(before.Accounts) != len(after.Accounts) {
		t.Fatalf("%s account count changed: %d -> %d", label, len(before.Accounts), len(after.Accounts))
	}
	for id, b := range before.Accounts {
		if a := after.Accounts[id]; a != b {
			t.Fatalf("%s account %s mutated: before=%v after=%v", label, id, b, a)
		}
	}
}

type seededTenantResources struct {
	TenantID           string
	ClearingID         string
	SettlementID       string
	SuspenseID         string
	CreatorID          string
	ProducerID         string
	SplitRuleID        string
	EventID            string
	PendingBatchID     string
	DeadLetterOutboxID string
}

func setupHardeningLiveServer(t *testing.T) (*pgxpool.Pool, *httpserver.Server) {
	t.Helper()
	if testing.Short() {
		t.Skip("skipping live hardening integration test in -short mode")
	}

	cfg, err := config.Load()
	if err != nil {
		t.Fatalf("config.Load: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	pool, err := db.NewPostgresPool(ctx, cfg)
	if err != nil {
		t.Fatalf("NewPostgresPool: %v", err)
	}
	t.Cleanup(pool.Close)

	rdb, err := db.NewRedisClient(ctx, cfg)
	if err != nil {
		t.Fatalf("NewRedisClient: %v", err)
	}
	t.Cleanup(func() { _ = rdb.Close() })

	migrator := db.NewMigrator(pool, migrations.FS)
	if _, err := migrator.Up(ctx); err != nil {
		t.Fatalf("migrator.Up: %v", err)
	}

	streamKey := fmt.Sprintf("test:hardening:stream:%d", time.Now().UnixNano())
	t.Cleanup(func() { _ = rdb.Del(context.Background(), streamKey).Err() })

	outboxDisp := outbox.NewDispatcher(pool, outbox.NewRedisStreamPublisher(rdb, streamKey), outbox.DispatcherConfig{
		WorkerID: "hardening-outbox",
		Logger:   discardLogger(),
	})
	payoutSvc := payout.NewService(pool)
	payoutWorker := payout.NewWorker(pool, payout.NewSimulatedProvider(), payout.WorkerConfig{
		WorkerID: "hardening-payout",
		Logger:   discardLogger(),
	})
	reconRunner := reconciliation.NewRunner(pool, reconciliation.NewLedgerMirrorReportProvider(pool), reconciliation.RunnerConfig{
		Logger: discardLogger(),
	})

	srv := httpserver.New(httpserver.Options{
		ServiceName:    "royalties-clearinghouse",
		Logger:         discardLogger(),
		Postgres:       db.NewPostgresHealthChecker(pool),
		Redis:          db.NewRedisHealthChecker(rdb),
		Ingester:       ledger.NewIngestService(pool),
		Reverser:       ledger.NewReversalService(pool),
		Querier:        ledger.NewQueryService(pool),
		Payouts:        payoutSvc,
		Settler:        payoutWorker,
		Outbox:         outboxDisp,
		Reconciliation: reconRunner,
	})
	return pool, srv
}

func seedTenantResources(t *testing.T, pool *pgxpool.Pool, srv *httpserver.Server, label string) seededTenantResources {
	t.Helper()
	ctx := context.Background()
	var r seededTenantResources

	slug := fmt.Sprintf("hardening-%s-%d", label, time.Now().UnixNano())
	if err := pool.QueryRow(ctx, `
		INSERT INTO tenants (slug, name, default_currency, status)
		VALUES ($1, $2, 'USD', 'active')
		RETURNING id
	`, slug, "Hardening "+label).Scan(&r.TenantID); err != nil {
		t.Fatalf("create tenant %s: %v", label, err)
	}

	mkAcct := func(code, name, acctType, role string, allowNeg bool) string {
		var id string
		if err := pool.QueryRow(ctx, `
			INSERT INTO accounts (tenant_id, code, name, account_type, role, currency, allow_negative)
			VALUES ($1, $2, $3, $4, $5, 'USD', $6)
			RETURNING id
		`, r.TenantID, code, name, acctType, role, allowNeg).Scan(&id); err != nil {
			t.Fatalf("create account %s: %v", code, err)
		}
		return id
	}
	r.ClearingID = mkAcct("clearing:royalty_inflow", "Clearing", "asset", "clearing", true)
	r.SettlementID = mkAcct("settlement:payout_outflow", "Settlement", "asset", "settlement", true)
	r.SuspenseID = mkAcct("suspense:rounding", "Suspense", "liability", "suspense_rounding", true)
	r.CreatorID = mkAcct("payable:creator:maya", "Creator", "liability", "creator", false)
	r.ProducerID = mkAcct("payable:producer:kai", "Producer", "liability", "producer", false)

	if err := pool.QueryRow(ctx, `
		INSERT INTO split_rules (tenant_id, code, name, version, currency, source_account_id, suspense_account_id, allocations, is_active)
		VALUES (
			$1, 'two_party', '70/30', 1, 'USD', $2, $3,
			jsonb_build_array(
				jsonb_build_object('account_id', $4::text, 'role', 'creator',  'bps', 7000, 'priority', 1),
				jsonb_build_object('account_id', $5::text, 'role', 'producer', 'bps', 3000, 'priority', 2)
			),
			TRUE
		)
		RETURNING id
	`, r.TenantID, r.ClearingID, r.SuspenseID, r.CreatorID, r.ProducerID).Scan(&r.SplitRuleID); err != nil {
		t.Fatalf("create split rule: %v", err)
	}

	// Ingest 1000 cents (creator 700, producer 300).
	ingReq := httptest.NewRequest(http.MethodPost, "/v1/events/ingest", strings.NewReader(fmt.Sprintf(`{
		"tenant_id": %q, "external_event_id": "seed-evt-%s", "split_rule_id": %q,
		"gross_amount_minor": 1000, "currency": "USD"
	}`, r.TenantID, label, r.SplitRuleID)))
	ingReq.Header.Set("Idempotency-Key", "seed-ing-"+label)
	ingRec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(ingRec, ingReq)
	if ingRec.Code != http.StatusCreated {
		t.Fatalf("seed ingest %s status=%d body=%s", label, ingRec.Code, ingRec.Body.String())
	}
	var ingResp ledger.IngestResponse
	if err := json.Unmarshal(ingRec.Body.Bytes(), &ingResp); err != nil {
		t.Fatalf("decode seed ingest: %v", err)
	}
	r.EventID = ingResp.EventID

	// Create a pending payout batch for 200 cents from producer (leaving creator=700, producer unreserved=100).
	pbReq := httptest.NewRequest(http.MethodPost, "/v1/payouts/batches", strings.NewReader(fmt.Sprintf(`{
		"tenant_id": %q, "batch_reference": "seed-batch-%s", "currency": "USD",
		"items": [{"account_id": %q, "amount_minor": 200}]
	}`, r.TenantID, label, r.ProducerID)))
	pbReq.Header.Set("Idempotency-Key", "seed-pb-"+label)
	pbRec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(pbRec, pbReq)
	if pbRec.Code != http.StatusCreated {
		t.Fatalf("seed payout batch %s status=%d body=%s", label, pbRec.Code, pbRec.Body.String())
	}
	var pbResp payout.BatchView
	if err := json.Unmarshal(pbRec.Body.Bytes(), &pbResp); err != nil {
		t.Fatalf("decode seed payout batch: %v", err)
	}
	r.PendingBatchID = pbResp.ID

	// Insert a dead_letter outbox event owned by this tenant.
	if err := pool.QueryRow(ctx, `
		INSERT INTO outbox_events (
			tenant_id, aggregate_type, aggregate_id, event_type, payload,
			status, attempts, max_attempts, last_error
		)
		VALUES ($1, 'journal_entry', gen_random_uuid(), 'royalty_split.posted', '{"seed":true}'::jsonb,
		        'dead_letter', 5, 5, 'simulated permanent error')
		RETURNING id
	`, r.TenantID).Scan(&r.DeadLetterOutboxID); err != nil {
		t.Fatalf("insert dead_letter outbox: %v", err)
	}

	return r
}

func TestCrossTenantWriteIsolationZeroWrites(t *testing.T) {
	pool, srv := setupHardeningLiveServer(t)
	ctx := context.Background()

	tenantA := seedTenantResources(t, pool, srv, "iso-a")
	tenantB := seedTenantResources(t, pool, srv, "iso-b")

	beforeA := captureTenantState(t, pool, tenantA.TenantID)
	beforeB := captureTenantState(t, pool, tenantB.TenantID)

	attacks := []struct {
		name    string
		method  string
		path    string
		idemKey string
		body    string
	}{
		{
			name:    "ingest using Tenant B split_rule_id",
			method:  http.MethodPost,
			path:    "/v1/events/ingest",
			idemKey: "xtenant-ing-1",
			body: fmt.Sprintf(`{
				"tenant_id": %q, "external_event_id": "xtenant-evt-1",
				"split_rule_id": %q, "gross_amount_minor": 500, "currency": "USD"
			}`, tenantA.TenantID, tenantB.SplitRuleID),
		},
		{
			name:    "reverse using Tenant B original_event_id",
			method:  http.MethodPost,
			path:    "/v1/events/reverse",
			idemKey: "xtenant-rev-1",
			body: fmt.Sprintf(`{
				"tenant_id": %q, "original_event_id": %q,
				"external_event_id": "xtenant-rev-evt-1", "reversal_type": "refund"
			}`, tenantA.TenantID, tenantB.EventID),
		},
		{
			name:    "create payout batch with explicit item referencing Tenant B account_id",
			method:  http.MethodPost,
			path:    "/v1/payouts/batches",
			idemKey: "xtenant-pb-item-1",
			body: fmt.Sprintf(`{
				"tenant_id": %q, "batch_reference": "xtenant-pb-item-ref", "currency": "USD",
				"items": [{"account_id": %q, "amount_minor": 100}]
			}`, tenantA.TenantID, tenantB.CreatorID),
		},
		{
			name:    "create payout batch with account_ids referencing Tenant B account_id",
			method:  http.MethodPost,
			path:    "/v1/payouts/batches",
			idemKey: "xtenant-pb-sweep-1",
			body: fmt.Sprintf(`{
				"tenant_id": %q, "batch_reference": "xtenant-pb-sweep-ref", "currency": "USD",
				"account_ids": [%q]
			}`, tenantA.TenantID, tenantB.CreatorID),
		},
		{
			name:    "create payout batch with mixed Tenant A + Tenant B account_ids",
			method:  http.MethodPost,
			path:    "/v1/payouts/batches",
			idemKey: "xtenant-pb-mixed-1",
			body: fmt.Sprintf(`{
				"tenant_id": %q, "batch_reference": "xtenant-pb-mixed-ref", "currency": "USD",
				"account_ids": [%q, %q]
			}`, tenantA.TenantID, tenantA.CreatorID, tenantB.CreatorID),
		},
		{
			name:   "settle Tenant B payout batch as Tenant A",
			method: http.MethodPost,
			path:   fmt.Sprintf("/v1/payouts/batches/%s/settle?tenant_id=%s", tenantB.PendingBatchID, tenantA.TenantID),
		},
		{
			name:   "requeue Tenant B dead_letter outbox event as Tenant A",
			method: http.MethodPost,
			path:   fmt.Sprintf("/v1/outbox/%s/requeue?tenant_id=%s", tenantB.DeadLetterOutboxID, tenantA.TenantID),
		},
	}

	for _, atk := range attacks {
		t.Run(atk.name, func(t *testing.T) {
			var bodyReader *strings.Reader
			if atk.body != "" {
				bodyReader = strings.NewReader(atk.body)
			} else {
				bodyReader = strings.NewReader("")
			}
			req := httptest.NewRequest(atk.method, atk.path, bodyReader)
			if atk.body != "" {
				req.Header.Set("Content-Type", "application/json")
			}
			if atk.idemKey != "" {
				req.Header.Set("Idempotency-Key", atk.idemKey)
			}
			rec := httptest.NewRecorder()
			srv.Handler().ServeHTTP(rec, req)

			if rec.Code != http.StatusNotFound {
				t.Errorf("%s: status = %d, want 404; body=%s", atk.name, rec.Code, rec.Body.String())
			}
		})
	}

	// Verify ZERO writes occurred in either Tenant A or Tenant B!
	assertTenantStateEqual(t, "Tenant A", beforeA, captureTenantState(t, pool, tenantA.TenantID))
	assertTenantStateEqual(t, "Tenant B", beforeB, captureTenantState(t, pool, tenantB.TenantID))

	// Explicitly verify Tenant B's pending batch and dead_letter outbox row were untouched.
	var batchStatus string
	var batchAttempts int
	if err := pool.QueryRow(ctx, `SELECT status, attempts FROM payout_batches WHERE id = $1`, tenantB.PendingBatchID).Scan(&batchStatus, &batchAttempts); err != nil {
		t.Fatalf("query Tenant B batch: %v", err)
	}
	if batchStatus != "pending" || batchAttempts != 0 {
		t.Fatalf("Tenant B batch mutated: status=%q attempts=%d, want pending/0", batchStatus, batchAttempts)
	}

	var outboxStatus string
	var outboxAttempts int
	if err := pool.QueryRow(ctx, `SELECT status, attempts FROM outbox_events WHERE id = $1`, tenantB.DeadLetterOutboxID).Scan(&outboxStatus, &outboxAttempts); err != nil {
		t.Fatalf("query Tenant B outbox: %v", err)
	}
	if outboxStatus != "dead_letter" || outboxAttempts != 5 {
		t.Fatalf("Tenant B outbox mutated: status=%q attempts=%d, want dead_letter/5", outboxStatus, outboxAttempts)
	}
}

func TestSuspendedTenantRejectionZeroWrites(t *testing.T) {
	pool, srv := setupHardeningLiveServer(t)
	ctx := context.Background()

	res := seedTenantResources(t, pool, srv, "suspended")

	if _, err := pool.Exec(ctx, `UPDATE tenants SET status = 'suspended' WHERE id = $1`, res.TenantID); err != nil {
		t.Fatalf("suspend tenant: %v", err)
	}

	before := captureTenantState(t, pool, res.TenantID)

	calls := []struct {
		name    string
		path    string
		idemKey string
		body    string
	}{
		{
			name:    "ingest rejected for suspended tenant",
			path:    "/v1/events/ingest",
			idemKey: "susp-ing-1",
			body: fmt.Sprintf(`{
				"tenant_id": %q, "external_event_id": "susp-evt-1",
				"split_rule_code": "two_party", "gross_amount_minor": 500, "currency": "USD"
			}`, res.TenantID),
		},
		{
			name:    "reverse rejected for suspended tenant",
			path:    "/v1/events/reverse",
			idemKey: "susp-rev-1",
			body: fmt.Sprintf(`{
				"tenant_id": %q, "original_event_id": %q,
				"external_event_id": "susp-rev-evt-1", "reversal_type": "refund"
			}`, res.TenantID, res.EventID),
		},
		{
			name:    "create payout batch rejected for suspended tenant",
			path:    "/v1/payouts/batches",
			idemKey: "susp-pb-1",
			body: fmt.Sprintf(`{
				"tenant_id": %q, "batch_reference": "susp-pb-ref", "currency": "USD",
				"items": [{"account_id": %q, "amount_minor": 100}]
			}`, res.TenantID, res.CreatorID),
		},
	}

	for _, tc := range calls {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodPost, tc.path, strings.NewReader(tc.body))
			req.Header.Set("Content-Type", "application/json")
			req.Header.Set("Idempotency-Key", tc.idemKey)
			rec := httptest.NewRecorder()
			srv.Handler().ServeHTTP(rec, req)

			if rec.Code != http.StatusUnprocessableEntity {
				t.Errorf("%s: status = %d, want 422; body=%s", tc.name, rec.Code, rec.Body.String())
				return
			}
			var errEnv httpserver.ErrorResponse
			if err := json.Unmarshal(rec.Body.Bytes(), &errEnv); err != nil || errEnv.Error.Code != "business_rule_violation" {
				t.Errorf("%s: code = %q, want business_rule_violation; body=%s", tc.name, errEnv.Error.Code, rec.Body.String())
			}
		})
	}

	assertTenantStateEqual(t, "Suspended Tenant", before, captureTenantState(t, pool, res.TenantID))
}
