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
	"github.com/KHARSHAVARDHAN-eng/Creator-Royalties-Split-Settlement-Clearinghouse/migrations"
)

type stubReverser struct {
	fn func(ctx context.Context, req ledger.ReverseRequest) (ledger.ReverseResult, error)
}

func (s stubReverser) Reverse(ctx context.Context, req ledger.ReverseRequest) (ledger.ReverseResult, error) {
	return s.fn(ctx, req)
}

type stubQuerier struct {
	listAccountsFn        func(ctx context.Context, filter ledger.AccountsListFilter) (ledger.AccountsListResponse, error)
	getAccountBalanceFn   func(ctx context.Context, tenantID, accountID string) (ledger.AccountBalance, error)
	getAccountStatementFn func(ctx context.Context, filter ledger.StatementFilter) (ledger.AccountStatementResponse, error)
	listJournalEntriesFn  func(ctx context.Context, filter ledger.JournalEntriesFilter) (ledger.JournalEntriesListResponse, error)
	getJournalEntryFn     func(ctx context.Context, tenantID, entryID string) (ledger.JournalEntryView, error)
}

func (s stubQuerier) ListAccounts(ctx context.Context, f ledger.AccountsListFilter) (ledger.AccountsListResponse, error) {
	return s.listAccountsFn(ctx, f)
}
func (s stubQuerier) GetAccountBalance(ctx context.Context, t, a string) (ledger.AccountBalance, error) {
	return s.getAccountBalanceFn(ctx, t, a)
}
func (s stubQuerier) GetAccountStatement(ctx context.Context, f ledger.StatementFilter) (ledger.AccountStatementResponse, error) {
	return s.getAccountStatementFn(ctx, f)
}
func (s stubQuerier) ListJournalEntries(ctx context.Context, f ledger.JournalEntriesFilter) (ledger.JournalEntriesListResponse, error) {
	return s.listJournalEntriesFn(ctx, f)
}
func (s stubQuerier) GetJournalEntry(ctx context.Context, t, e string) (ledger.JournalEntryView, error) {
	return s.getJournalEntryFn(ctx, t, e)
}

func TestReverseAndQueryHandlersUnit(t *testing.T) {
	validReverseBody := `{
		"tenant_id": "11111111-1111-4111-8111-111111111111",
		"original_event_id": "22222222-2222-4222-8222-222222222222",
		"external_event_id": "ref-001",
		"reversal_type": "refund",
		"amount_minor": 50
	}`

	t.Run("POST /v1/events/reverse returns 201 and idempotency headers", func(t *testing.T) {
		srv := httpserver.New(httpserver.Options{
			Logger: discardLogger(),
			Reverser: stubReverser{fn: func(_ context.Context, req ledger.ReverseRequest) (ledger.ReverseResult, error) {
				return ledger.ReverseResult{
					HTTPStatus: http.StatusCreated,
					Replayed:   false,
					Response: ledger.ReverseResponse{
						ReversalEventID:     "rev-1",
						ReversedAmountMinor: 50,
						IdempotencyKey:      req.IdempotencyKey,
					},
				}, nil
			}},
		})

		req := httptest.NewRequest(http.MethodPost, "/v1/events/reverse", strings.NewReader(validReverseBody))
		req.Header.Set("Idempotency-Key", "idem-rev-1")
		rec := httptest.NewRecorder()
		srv.Handler().ServeHTTP(rec, req)

		if rec.Code != http.StatusCreated {
			t.Fatalf("status=%d, want 201; body=%s", rec.Code, rec.Body.String())
		}
		if rec.Header().Get("Idempotency-Replayed") != "false" {
			t.Errorf("Idempotency-Replayed=%q, want false", rec.Header().Get("Idempotency-Replayed"))
		}
	})

	t.Run("POST /v1/events/reverse maps domain errors cleanly", func(t *testing.T) {
		cases := []struct {
			err        error
			wantStatus int
			wantCode   string
		}{
			{ledger.ErrAlreadyReversed, http.StatusUnprocessableEntity, "already_reversed"},
			{ledger.ErrReversalExceedsRemaining, http.StatusUnprocessableEntity, "reversal_exceeds_remaining"},
			{ledger.ErrIdempotencyConflict, http.StatusConflict, "idempotency_conflict"},
			{ledger.ErrNotFound, http.StatusNotFound, "not_found"},
		}
		for _, tc := range cases {
			srv := httpserver.New(httpserver.Options{
				Logger: discardLogger(),
				Reverser: stubReverser{fn: func(context.Context, ledger.ReverseRequest) (ledger.ReverseResult, error) {
					return ledger.ReverseResult{}, tc.err
				}},
			})
			req := httptest.NewRequest(http.MethodPost, "/v1/events/reverse", strings.NewReader(validReverseBody))
			req.Header.Set("Idempotency-Key", "idem-rev-err")
			rec := httptest.NewRecorder()
			srv.Handler().ServeHTTP(rec, req)

			if rec.Code != tc.wantStatus {
				t.Fatalf("status=%d, want %d", rec.Code, tc.wantStatus)
			}
			var er httpserver.ErrorResponse
			if err := json.Unmarshal(rec.Body.Bytes(), &er); err != nil {
				t.Fatalf("unmarshal error: %v", err)
			}
			if er.Error.Code != tc.wantCode {
				t.Errorf("code=%q, want %q", er.Error.Code, tc.wantCode)
			}
		}
	})

	t.Run("POST /v1/events/reverse missing Idempotency-Key returns 400 and nil reverser returns 503", func(t *testing.T) {
		srv := httpserver.New(httpserver.Options{
			Logger: discardLogger(),
			Reverser: stubReverser{fn: func(context.Context, ledger.ReverseRequest) (ledger.ReverseResult, error) {
				t.Fatal("should not be called")
				return ledger.ReverseResult{}, nil
			}},
		})
		req := httptest.NewRequest(http.MethodPost, "/v1/events/reverse", strings.NewReader(validReverseBody))
		rec := httptest.NewRecorder()
		srv.Handler().ServeHTTP(rec, req)
		if rec.Code != http.StatusBadRequest {
			t.Fatalf("missing key status=%d, want 400", rec.Code)
		}

		srvNil := httpserver.New(httpserver.Options{Logger: discardLogger()})
		req2 := httptest.NewRequest(http.MethodPost, "/v1/events/reverse", strings.NewReader(validReverseBody))
		req2.Header.Set("Idempotency-Key", "idem-1")
		rec2 := httptest.NewRecorder()
		srvNil.Handler().ServeHTTP(rec2, req2)
		if rec2.Code != http.StatusServiceUnavailable {
			t.Fatalf("nil reverser status=%d, want 503", rec2.Code)
		}
	})

	t.Run("query handlers validate query params and route path values", func(t *testing.T) {
		var gotAcctID, gotEntryID string
		srv := httpserver.New(httpserver.Options{
			Logger: discardLogger(),
			Querier: stubQuerier{
				listAccountsFn: func(_ context.Context, f ledger.AccountsListFilter) (ledger.AccountsListResponse, error) {
					return ledger.AccountsListResponse{TenantID: f.TenantID, Count: 0, Accounts: []ledger.AccountBalance{}}, nil
				},
				getAccountBalanceFn: func(_ context.Context, tenantID, accountID string) (ledger.AccountBalance, error) {
					gotAcctID = accountID
					return ledger.AccountBalance{ID: accountID, TenantID: tenantID, BalanceMinor: 42}, nil
				},
				getAccountStatementFn: func(_ context.Context, f ledger.StatementFilter) (ledger.AccountStatementResponse, error) {
					return ledger.AccountStatementResponse{TotalCount: 0, Limit: f.Limit, Offset: f.Offset, Entries: []ledger.StatementLine{}}, nil
				},
				listJournalEntriesFn: func(_ context.Context, f ledger.JournalEntriesFilter) (ledger.JournalEntriesListResponse, error) {
					return ledger.JournalEntriesListResponse{TenantID: f.TenantID, Entries: []ledger.JournalEntryView{}}, nil
				},
				getJournalEntryFn: func(_ context.Context, tenantID, entryID string) (ledger.JournalEntryView, error) {
					gotEntryID = entryID
					return ledger.JournalEntryView{ID: entryID, TenantID: tenantID}, nil
				},
			},
		})

		tid := "11111111-1111-4111-8111-111111111111"
		aid := "22222222-2222-4222-8222-222222222205"
		eid := "33333333-3333-4333-8333-333333333305"

		for _, path := range []string{
			"/v1/accounts?tenant_id=" + tid,
			"/v1/accounts/" + aid + "/balance?tenant_id=" + tid,
			"/v1/accounts/" + aid + "/statement?tenant_id=" + tid + "&limit=10&offset=0&from=2026-01-01T00:00:00Z",
			"/v1/journal-entries?tenant_id=" + tid + "&limit=10",
			"/v1/journal-entries/" + eid + "?tenant_id=" + tid,
		} {
			req := httptest.NewRequest(http.MethodGet, path, nil)
			rec := httptest.NewRecorder()
			srv.Handler().ServeHTTP(rec, req)
			if rec.Code != http.StatusOK {
				t.Errorf("GET %s status=%d, want 200; body=%s", path, rec.Code, rec.Body.String())
			}
		}
		if gotAcctID != aid || gotEntryID != eid {
			t.Errorf("path params captured=(%s, %s), want (%s, %s)", gotAcctID, gotEntryID, aid, eid)
		}

		// Invalid timestamp & integer query parameters must return 400.
		for _, badPath := range []string{
			"/v1/accounts/" + aid + "/statement?tenant_id=" + tid + "&from=not-a-date",
			"/v1/accounts/" + aid + "/statement?tenant_id=" + tid + "&limit=abc",
			"/v1/journal-entries?tenant_id=" + tid + "&offset=xyz",
		} {
			req := httptest.NewRequest(http.MethodGet, badPath, nil)
			rec := httptest.NewRecorder()
			srv.Handler().ServeHTTP(rec, req)
			if rec.Code != http.StatusBadRequest {
				t.Errorf("GET %s status=%d, want 400", badPath, rec.Code)
			}
		}
	})
}

func TestPhase3ReversalAndQueriesHTTPEndToEnd(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping live Phase 3 HTTP integration test in -short mode")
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

	migrator := db.NewMigrator(pool, migrations.FS)
	if _, err := migrator.Up(ctx); err != nil {
		t.Fatalf("migrator.Up: %v", err)
	}

	var tenantID string
	slug := fmt.Sprintf("http-phase3-%d", time.Now().UnixNano())
	if err := pool.QueryRow(ctx, `
		INSERT INTO tenants (slug, name, default_currency, status)
		VALUES ($1, 'HTTP Phase 3 Tenant', 'USD', 'active')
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
	chargebackID := mkAcct("clearing:chargeback", "Chargeback", "asset", "chargeback", true)
	suspenseID := mkAcct("suspense:rounding", "Suspense", "liability", "suspense_rounding", true)
	creatorID := mkAcct("payable:creator:maya", "Creator", "liability", "creator", false)
	producerID := mkAcct("payable:producer:kai", "Producer", "liability", "producer", false)

	if _, err := pool.Exec(ctx, `
		INSERT INTO split_rules (tenant_id, code, name, version, currency, source_account_id, suspense_account_id, allocations, is_active)
		VALUES (
			$1, 'two_party', 'Creator 70 / Producer 30', 1, 'USD', $2, $3,
			jsonb_build_array(
				jsonb_build_object('account_id', $4::text, 'role', 'creator',  'bps', 7000, 'priority', 1),
				jsonb_build_object('account_id', $5::text, 'role', 'producer', 'bps', 3000, 'priority', 2)
			),
			TRUE
		)
	`, tenantID, clearingID, suspenseID, creatorID, producerID); err != nil {
		t.Fatalf("create split rule: %v", err)
	}

	srv := httpserver.New(httpserver.Options{
		ServiceName: "royalties-clearinghouse",
		Logger:      discardLogger(),
		Postgres:    db.NewPostgresHealthChecker(pool),
		Redis:       okHealthChecker{},
		Ingester:    ledger.NewIngestService(pool),
		Reverser:    ledger.NewReversalService(pool),
		Querier:     ledger.NewQueryService(pool),
	})

	// 1. Ingest 1000 cents -> creator 700, producer 300.
	ingBody := fmt.Sprintf(`{
		"tenant_id": %q,
		"external_event_id": "p3-http-evt-1",
		"split_rule_code": "two_party",
		"gross_amount_minor": 1000,
		"currency": "USD"
	}`, tenantID)
	reqIng := httptest.NewRequest(http.MethodPost, "/v1/events/ingest", bytes.NewBufferString(ingBody))
	reqIng.Header.Set("Idempotency-Key", "p3-http-ing-1")
	recIng := httptest.NewRecorder()
	srv.Handler().ServeHTTP(recIng, reqIng)
	if recIng.Code != http.StatusCreated {
		t.Fatalf("ingest status=%d, want 201; body=%s", recIng.Code, recIng.Body.String())
	}
	var ingResp ledger.IngestResponse
	if err := json.Unmarshal(recIng.Body.Bytes(), &ingResp); err != nil {
		t.Fatalf("unmarshal ingest response: %v", err)
	}

	// 2. Partial refund 400 cents -> creator -280 (bal 420), producer -120 (bal 180), chargeback -400.
	revBody := fmt.Sprintf(`{
		"tenant_id": %q,
		"original_event_id": %q,
		"external_event_id": "p3-http-ref-1",
		"reversal_type": "refund",
		"amount_minor": 400,
		"reason": "Partial HTTP refund"
	}`, tenantID, ingResp.EventID)
	reqRev := httptest.NewRequest(http.MethodPost, "/v1/events/reverse", bytes.NewBufferString(revBody))
	reqRev.Header.Set("Idempotency-Key", "p3-http-rev-1")
	recRev := httptest.NewRecorder()
	srv.Handler().ServeHTTP(recRev, reqRev)
	if recRev.Code != http.StatusCreated || recRev.Header().Get("Idempotency-Replayed") != "false" {
		t.Fatalf("reverse status=%d replayed=%q; body=%s", recRev.Code, recRev.Header().Get("Idempotency-Replayed"), recRev.Body.String())
	}
	var revResp ledger.ReverseResponse
	if err := json.Unmarshal(recRev.Body.Bytes(), &revResp); err != nil {
		t.Fatalf("unmarshal reverse response: %v", err)
	}

	// 3. Replay partial refund -> 201 + Idempotency-Replayed: true.
	reqRevReplay := httptest.NewRequest(http.MethodPost, "/v1/events/reverse", bytes.NewBufferString(revBody))
	reqRevReplay.Header.Set("Idempotency-Key", "p3-http-rev-1")
	recRevReplay := httptest.NewRecorder()
	srv.Handler().ServeHTTP(recRevReplay, reqRevReplay)
	if recRevReplay.Code != http.StatusCreated || recRevReplay.Header().Get("Idempotency-Replayed") != "true" {
		t.Fatalf("replay status=%d replayed=%q", recRevReplay.Code, recRevReplay.Header().Get("Idempotency-Replayed"))
	}

	// 4. Query creator balance via GET /v1/accounts/{account_id}/balance
	reqBal := httptest.NewRequest(http.MethodGet, fmt.Sprintf("/v1/accounts/%s/balance?tenant_id=%s", creatorID, tenantID), nil)
	recBal := httptest.NewRecorder()
	srv.Handler().ServeHTTP(recBal, reqBal)
	if recBal.Code != http.StatusOK {
		t.Fatalf("balance status=%d; body=%s", recBal.Code, recBal.Body.String())
	}
	var balResp ledger.AccountBalance
	if err := json.Unmarshal(recBal.Body.Bytes(), &balResp); err != nil {
		t.Fatalf("unmarshal balance: %v", err)
	}
	if balResp.BalanceMinor != 420 || balResp.PostedCreditMinor != 700 || balResp.PostedDebitMinor != 280 {
		t.Errorf("creator balance = %+v, want bal=420 credit=700 debit=280", balResp)
	}

	// 5. Query chargeback balance via GET /v1/accounts/{chargeback_id}/balance
	reqCB := httptest.NewRequest(http.MethodGet, fmt.Sprintf("/v1/accounts/%s/balance?tenant_id=%s", chargebackID, tenantID), nil)
	recCB := httptest.NewRecorder()
	srv.Handler().ServeHTTP(recCB, reqCB)
	var cbResp ledger.AccountBalance
	if err := json.Unmarshal(recCB.Body.Bytes(), &cbResp); err != nil {
		t.Fatalf("unmarshal chargeback balance: %v", err)
	}
	if cbResp.BalanceMinor != -400 {
		t.Errorf("chargeback balance = %d, want -400", cbResp.BalanceMinor)
	}

	// 6. Query creator statement via GET /v1/accounts/{account_id}/statement
	reqStmt := httptest.NewRequest(http.MethodGet, fmt.Sprintf("/v1/accounts/%s/statement?tenant_id=%s", creatorID, tenantID), nil)
	recStmt := httptest.NewRecorder()
	srv.Handler().ServeHTTP(recStmt, reqStmt)
	if recStmt.Code != http.StatusOK {
		t.Fatalf("statement status=%d; body=%s", recStmt.Code, recStmt.Body.String())
	}
	var stmtResp ledger.AccountStatementResponse
	if err := json.Unmarshal(recStmt.Body.Bytes(), &stmtResp); err != nil {
		t.Fatalf("unmarshal statement: %v", err)
	}
	if stmtResp.TotalCount != 2 || stmtResp.PeriodCreditMinor != 700 || stmtResp.PeriodDebitMinor != 280 {
		t.Errorf("statement = %+v, want total=2 credit=700 debit=280", stmtResp)
	}

	// 7. Query journal entries list + single contra entry via GET /v1/journal-entries/{entry_id}
	reqJE := httptest.NewRequest(http.MethodGet, fmt.Sprintf("/v1/journal-entries/%s?tenant_id=%s", revResp.JournalEntryID, tenantID), nil)
	recJE := httptest.NewRecorder()
	srv.Handler().ServeHTTP(recJE, reqJE)
	if recJE.Code != http.StatusOK {
		t.Fatalf("get journal entry status=%d; body=%s", recJE.Code, recJE.Body.String())
	}
	var jeResp ledger.JournalEntryView
	if err := json.Unmarshal(recJE.Body.Bytes(), &jeResp); err != nil {
		t.Fatalf("unmarshal journal entry: %v", err)
	}
	if jeResp.EntryType != ledger.EntryTypeReversalRefund || len(jeResp.Postings) != 3 {
		t.Errorf("contra journal entry = %+v, want reversal_refund with 3 postings", jeResp)
	}
}
