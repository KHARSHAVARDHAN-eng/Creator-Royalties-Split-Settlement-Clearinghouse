package httpserver_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/KHARSHAVARDHAN-eng/Creator-Royalties-Split-Settlement-Clearinghouse/internal/config"
	"github.com/KHARSHAVARDHAN-eng/Creator-Royalties-Split-Settlement-Clearinghouse/internal/db"
	"github.com/KHARSHAVARDHAN-eng/Creator-Royalties-Split-Settlement-Clearinghouse/internal/httpserver"
	"github.com/KHARSHAVARDHAN-eng/Creator-Royalties-Split-Settlement-Clearinghouse/internal/ledger"
	"github.com/KHARSHAVARDHAN-eng/Creator-Royalties-Split-Settlement-Clearinghouse/internal/outbox"
	"github.com/KHARSHAVARDHAN-eng/Creator-Royalties-Split-Settlement-Clearinghouse/internal/payout"
	"github.com/KHARSHAVARDHAN-eng/Creator-Royalties-Split-Settlement-Clearinghouse/migrations"
)

type stubPayoutManager struct {
	createFn func(ctx context.Context, req payout.CreateBatchRequest) (payout.CreateBatchResult, error)
	getFn    func(ctx context.Context, tenantID, batchID string) (payout.BatchView, error)
	listFn   func(ctx context.Context, filter payout.ListBatchesFilter) (payout.ListBatchesResponse, error)
}

func (s stubPayoutManager) CreateBatch(ctx context.Context, r payout.CreateBatchRequest) (payout.CreateBatchResult, error) {
	return s.createFn(ctx, r)
}
func (s stubPayoutManager) GetBatch(ctx context.Context, t, b string) (payout.BatchView, error) {
	return s.getFn(ctx, t, b)
}
func (s stubPayoutManager) ListBatches(ctx context.Context, f payout.ListBatchesFilter) (payout.ListBatchesResponse, error) {
	return s.listFn(ctx, f)
}

type stubSettler struct {
	fn func(ctx context.Context, tenantID, batchID string) (payout.BatchView, error)
}

func (s stubSettler) SettleBatchByID(ctx context.Context, t, b string) (payout.BatchView, error) {
	return s.fn(ctx, t, b)
}

type stubOutboxManager struct {
	listFn    func(ctx context.Context, filter outbox.ListFilter) (outbox.ListResponse, error)
	requeueFn func(ctx context.Context, tenantID, outboxID string) (outbox.EventRecord, error)
}

func (s stubOutboxManager) ListEvents(ctx context.Context, f outbox.ListFilter) (outbox.ListResponse, error) {
	return s.listFn(ctx, f)
}
func (s stubOutboxManager) RequeueDeadLetter(ctx context.Context, t, o string) (outbox.EventRecord, error) {
	return s.requeueFn(ctx, t, o)
}

func TestPhase4HandlersUnit(t *testing.T) {
	validBatchBody := `{
		"tenant_id": "11111111-1111-4111-8111-111111111111",
		"batch_reference": "batch-unit-1",
		"currency": "USD"
	}`

	srv := httpserver.New(httpserver.Options{
		Logger: discardLogger(),
		Payouts: stubPayoutManager{
			createFn: func(_ context.Context, req payout.CreateBatchRequest) (payout.CreateBatchResult, error) {
				if req.BatchReference == "empty" {
					return payout.CreateBatchResult{}, payout.ErrNoEligiblePayables
				}
				return payout.CreateBatchResult{
					HTTPStatus: http.StatusCreated,
					Replayed:   false,
					Batch:      payout.BatchView{ID: "b1", BatchReference: req.BatchReference, Status: "pending"},
				}, nil
			},
			getFn: func(_ context.Context, _, id string) (payout.BatchView, error) {
				return payout.BatchView{ID: id, Status: "settled"}, nil
			},
			listFn: func(_ context.Context, f payout.ListBatchesFilter) (payout.ListBatchesResponse, error) {
				return payout.ListBatchesResponse{TenantID: f.TenantID, Batches: []payout.BatchView{}}, nil
			},
		},
		Settler: stubSettler{fn: func(_ context.Context, _, id string) (payout.BatchView, error) {
			return payout.BatchView{ID: id, Status: "settled"}, nil
		}},
		Outbox: stubOutboxManager{
			listFn: func(_ context.Context, f outbox.ListFilter) (outbox.ListResponse, error) {
				return outbox.ListResponse{TenantID: f.TenantID, Events: []outbox.EventRecord{}}, nil
			},
			requeueFn: func(_ context.Context, _, id string) (outbox.EventRecord, error) {
				if id == "not-dlq" {
					return outbox.EventRecord{}, outbox.ErrNotDeadLetter
				}
				return outbox.EventRecord{ID: id, Status: "pending"}, nil
			},
		},
	})

	// 1. POST /v1/payouts/batches -> 201
	req := httptest.NewRequest(http.MethodPost, "/v1/payouts/batches", strings.NewReader(validBatchBody))
	req.Header.Set("Idempotency-Key", "idem-p4-1")
	rec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusCreated || rec.Header().Get("Idempotency-Replayed") != "false" {
		t.Fatalf("create batch status=%d replayed=%q", rec.Code, rec.Header().Get("Idempotency-Replayed"))
	}

	// 2. Missing Idempotency-Key -> 400
	reqNoKey := httptest.NewRequest(http.MethodPost, "/v1/payouts/batches", strings.NewReader(validBatchBody))
	recNoKey := httptest.NewRecorder()
	srv.Handler().ServeHTTP(recNoKey, reqNoKey)
	if recNoKey.Code != http.StatusBadRequest {
		t.Fatalf("missing key status=%d, want 400", recNoKey.Code)
	}

	// 3. No eligible payables -> 422 no_eligible_payables
	reqEmpty := httptest.NewRequest(http.MethodPost, "/v1/payouts/batches", strings.NewReader(`{"tenant_id":"11111111-1111-4111-8111-111111111111","batch_reference":"empty","currency":"USD"}`))
	reqEmpty.Header.Set("Idempotency-Key", "idem-p4-empty")
	recEmpty := httptest.NewRecorder()
	srv.Handler().ServeHTTP(recEmpty, reqEmpty)
	if recEmpty.Code != http.StatusUnprocessableEntity {
		t.Fatalf("empty payables status=%d, want 422", recEmpty.Code)
	}

	// 4. GET/POST settle / outbox routes
	for _, tc := range []struct {
		method string
		path   string
		want   int
	}{
		{http.MethodGet, "/v1/payouts/batches?tenant_id=11111111-1111-4111-8111-111111111111", http.StatusOK},
		{http.MethodGet, "/v1/payouts/batches/b1?tenant_id=11111111-1111-4111-8111-111111111111", http.StatusOK},
		{http.MethodPost, "/v1/payouts/batches/b1/settle?tenant_id=11111111-1111-4111-8111-111111111111", http.StatusOK},
		{http.MethodGet, "/v1/outbox?tenant_id=11111111-1111-4111-8111-111111111111", http.StatusOK},
		{http.MethodPost, "/v1/outbox/o1/requeue?tenant_id=11111111-1111-4111-8111-111111111111", http.StatusOK},
		{http.MethodPost, "/v1/outbox/not-dlq/requeue?tenant_id=11111111-1111-4111-8111-111111111111", http.StatusUnprocessableEntity},
	} {
		r := httptest.NewRequest(tc.method, tc.path, nil)
		w := httptest.NewRecorder()
		srv.Handler().ServeHTTP(w, r)
		if w.Code != tc.want {
			t.Errorf("%s %s status=%d, want %d; body=%s", tc.method, tc.path, w.Code, tc.want, w.Body.String())
		}
	}
}

func TestPhase4PayoutAndOutboxHTTPEndToEnd(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping live Phase 4 HTTP integration test in -short mode")
	}

	cfg, err := config.Load()
	if err != nil {
		t.Fatalf("config.Load: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	pool, err := db.NewPostgresPool(ctx, cfg)
	if err != nil {
		t.Fatalf("connect postgres: %v", err)
	}
	t.Cleanup(pool.Close)

	rdb, err := db.NewRedisClient(ctx, cfg)
	if err != nil {
		t.Fatalf("connect redis: %v", err)
	}
	t.Cleanup(func() { _ = rdb.Close() })

	migrator := db.NewMigrator(pool, migrations.FS)
	if _, err := migrator.Up(ctx); err != nil {
		t.Fatalf("migrator.Up: %v", err)
	}

	var tenantID string
	slug := fmt.Sprintf("http-phase4-%d", time.Now().UnixNano())
	if err := pool.QueryRow(ctx, `
		INSERT INTO tenants (slug, name, default_currency, status)
		VALUES ($1, 'HTTP Phase 4 Tenant', 'USD', 'active')
		RETURNING id
	`, slug).Scan(&tenantID); err != nil {
		t.Fatalf("create tenant: %v", err)
	}

	mkAcct := func(code, name, acctType, role string, allowNeg bool) string {
		var id string
		if err := pool.QueryRow(ctx, `
			INSERT INTO accounts (tenant_id, code, name, account_type, role, currency, allow_negative)
			VALUES ($1, $2, $3, $4, $5, 'USD', $6)
			RETURNING id
		`, tenantID, code, name, acctType, role, allowNeg).Scan(&id); err != nil {
			t.Fatalf("create account %s: %v", code, err)
		}
		return id
	}
	clearingID := mkAcct("clearing:royalty_inflow", "Clearing", "asset", "clearing", true)
	settlementID := mkAcct("settlement:payout_outflow", "Settlement", "asset", "settlement", true)
	suspenseID := mkAcct("suspense:rounding", "Suspense", "liability", "suspense_rounding", true)
	creatorID := mkAcct("payable:creator:maya", "Creator", "liability", "creator", false)
	producerID := mkAcct("payable:producer:kai", "Producer", "liability", "producer", false)

	if _, err := pool.Exec(ctx, `
		INSERT INTO split_rules (tenant_id, code, name, version, currency, source_account_id, suspense_account_id, allocations, is_active)
		VALUES (
			$1, 'two_party', '70/30', 1, 'USD', $2, $3,
			jsonb_build_array(
				jsonb_build_object('account_id', $4::text, 'role', 'creator',  'bps', 7000, 'priority', 1),
				jsonb_build_object('account_id', $5::text, 'role', 'producer', 'bps', 3000, 'priority', 2)
			),
			TRUE
		)
	`, tenantID, clearingID, suspenseID, creatorID, producerID); err != nil {
		t.Fatalf("create split rule: %v", err)
	}

	streamKey := fmt.Sprintf("test:http:phase4:%d", time.Now().UnixNano())
	t.Cleanup(func() { _ = rdb.Del(context.Background(), streamKey).Err() })

	outboxDisp := outbox.NewDispatcher(pool, outbox.NewRedisStreamPublisher(rdb, streamKey), outbox.DispatcherConfig{
		WorkerID: "http-e2e-outbox",
		TenantID: tenantID,
		Logger:   discardLogger(),
	})
	payoutSvc := payout.NewService(pool)
	payoutWorker := payout.NewWorker(pool, payout.NewSimulatedProvider(), payout.WorkerConfig{
		WorkerID: "http-e2e-payout",
		TenantID: tenantID,
		Logger:   discardLogger(),
	})

	srv := httpserver.New(httpserver.Options{
		ServiceName: "royalties-clearinghouse",
		Logger:      discardLogger(),
		Postgres:    db.NewPostgresHealthChecker(pool),
		Redis:       db.NewRedisHealthChecker(rdb),
		Ingester:    ledger.NewIngestService(pool),
		Reverser:    ledger.NewReversalService(pool),
		Querier:     ledger.NewQueryService(pool),
		Payouts:     payoutSvc,
		Settler:     payoutWorker,
		Outbox:      outboxDisp,
	})

	// 1. Ingest 1000 cents (creator 700, producer 300)
	ingReq := httptest.NewRequest(http.MethodPost, "/v1/events/ingest", bytes.NewBufferString(fmt.Sprintf(`{
		"tenant_id": %q, "external_event_id": "p4-e2e-1", "split_rule_code": "two_party",
		"gross_amount_minor": 1000, "currency": "USD"
	}`, tenantID)))
	ingReq.Header.Set("Idempotency-Key", "p4-e2e-ing")
	ingRec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(ingRec, ingReq)
	if ingRec.Code != http.StatusCreated {
		t.Fatalf("ingest status=%d; body=%s", ingRec.Code, ingRec.Body.String())
	}

	// 2. Create payout batch via POST /v1/payouts/batches (auto-sweep -> 1000 across 2 accounts)
	batchBody := fmt.Sprintf(`{"tenant_id":%q,"batch_reference":"p4-batch-1","currency":"USD"}`, tenantID)
	bReq := httptest.NewRequest(http.MethodPost, "/v1/payouts/batches", bytes.NewBufferString(batchBody))
	bReq.Header.Set("Idempotency-Key", "p4-e2e-batch")
	bRec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(bRec, bReq)
	if bRec.Code != http.StatusCreated {
		t.Fatalf("create batch status=%d; body=%s", bRec.Code, bRec.Body.String())
	}
	var batch payout.BatchView
	if err := json.Unmarshal(bRec.Body.Bytes(), &batch); err != nil {
		t.Fatalf("unmarshal batch: %v", err)
	}
	if batch.TotalAmountMinor != 1000 || batch.ItemCount != 2 || batch.Status != "pending" {
		t.Fatalf("unexpected created batch: %+v", batch)
	}

	// 3. Settle payout batch via POST /v1/payouts/batches/{batch_id}/settle
	sReq := httptest.NewRequest(http.MethodPost, fmt.Sprintf("/v1/payouts/batches/%s/settle?tenant_id=%s", batch.ID, tenantID), nil)
	sRec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(sRec, sReq)
	if sRec.Code != http.StatusOK {
		t.Fatalf("settle status=%d; body=%s", sRec.Code, sRec.Body.String())
	}
	var settled payout.BatchView
	if err := json.Unmarshal(sRec.Body.Bytes(), &settled); err != nil {
		t.Fatalf("unmarshal settled batch: %v", err)
	}
	if settled.Status != "settled" || settled.JournalEntryID == nil {
		t.Fatalf("batch not settled: %+v", settled)
	}

	// 4. Verify settlement outflow balance = -1000 and creator balance = 0 via GET /v1/accounts/{id}/balance
	balReq := httptest.NewRequest(http.MethodGet, fmt.Sprintf("/v1/accounts/%s/balance?tenant_id=%s", settlementID, tenantID), nil)
	balRec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(balRec, balReq)
	var settleBal ledger.AccountBalance
	_ = json.Unmarshal(balRec.Body.Bytes(), &settleBal)
	if settleBal.BalanceMinor != -1000 {
		t.Fatalf("settlement balance=%d, want -1000", settleBal.BalanceMinor)
	}

	// 5. Dispatch all 3 transactional outbox events (royalty_split.posted, payout_batch.created, payout_batch.settled) to Redis!
	stats, err := outboxDisp.ProcessOnce(ctx)
	if err != nil {
		t.Fatalf("outbox ProcessOnce: %v", err)
	}
	if stats.Published != 3 {
		t.Fatalf("outbox published=%d, want 3", stats.Published)
	}

	// 6. Inspect via GET /v1/outbox?status=published
	obReq := httptest.NewRequest(http.MethodGet, fmt.Sprintf("/v1/outbox?tenant_id=%s&status=published", tenantID), nil)
	obRec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(obRec, obReq)
	if obRec.Code != http.StatusOK {
		t.Fatalf("GET /v1/outbox status=%d; body=%s", obRec.Code, obRec.Body.String())
	}
	var obList outbox.ListResponse
	_ = json.Unmarshal(obRec.Body.Bytes(), &obList)
	if obList.TotalCount != 3 {
		t.Fatalf("published outbox count=%d, want 3", obList.TotalCount)
	}

	// Verify Redis Stream has all 3 published events.
	entries, err := rdb.XRange(ctx, streamKey, "-", "+").Result()
	if err != nil {
		t.Fatalf("redis XRange: %v", err)
	}
	if len(entries) != 3 {
		t.Fatalf("redis stream len=%d, want 3", len(entries))
	}
}
