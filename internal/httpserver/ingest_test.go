package httpserver_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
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

type stubIngester struct {
	fn func(ctx context.Context, req ledger.IngestRequest) (ledger.IngestResult, error)
}

func (s stubIngester) Ingest(ctx context.Context, req ledger.IngestRequest) (ledger.IngestResult, error) {
	return s.fn(ctx, req)
}

type okHealthChecker struct{}

func (okHealthChecker) Ping(context.Context) error { return nil }

func discardLogger() *slog.Logger {
	return slog.New(slog.NewJSONHandler(io.Discard, nil))
}

func TestIngestHandlerUnit(t *testing.T) {
	validBody := `{
		"tenant_id": "11111111-1111-4111-8111-111111111111",
		"external_event_id": "dsp-001",
		"split_rule_code": "default_royalty_split",
		"gross_amount_minor": 1000,
		"currency": "USD"
	}`

	t.Run("201 created sets Idempotency-Key and Idempotency-Replayed=false", func(t *testing.T) {
		var captured ledger.IngestRequest
		srv := httpserver.New(httpserver.Options{
			Logger:   discardLogger(),
			Postgres: okHealthChecker{},
			Redis:    okHealthChecker{},
			Ingester: stubIngester{fn: func(_ context.Context, req ledger.IngestRequest) (ledger.IngestResult, error) {
				captured = req
				return ledger.IngestResult{
					HTTPStatus: http.StatusCreated,
					Replayed:   false,
					Response: ledger.IngestResponse{
						EventID:          "evt-1",
						JournalEntryID:   "je-1",
						IdempotencyKey:   req.IdempotencyKey,
						GrossAmountMinor: req.GrossAmountMinor,
						Currency:         req.Currency,
					},
				}, nil
			}},
		})

		req := httptest.NewRequest(http.MethodPost, "/v1/events/ingest", strings.NewReader(validBody))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Idempotency-Key", "idem-unit-1")
		rec := httptest.NewRecorder()

		srv.Handler().ServeHTTP(rec, req)

		if rec.Code != http.StatusCreated {
			t.Fatalf("status = %d, want 201; body=%s", rec.Code, rec.Body.String())
		}
		if captured.IdempotencyKey != "idem-unit-1" {
			t.Errorf("captured IdempotencyKey = %q, want idem-unit-1", captured.IdempotencyKey)
		}
		if got := rec.Header().Get("Idempotency-Key"); got != "idem-unit-1" {
			t.Errorf("Idempotency-Key header = %q, want idem-unit-1", got)
		}
		if got := rec.Header().Get("Idempotency-Replayed"); got != "false" {
			t.Errorf("Idempotency-Replayed header = %q, want false", got)
		}
	})

	t.Run("idempotent replay sets Idempotency-Replayed=true", func(t *testing.T) {
		srv := httpserver.New(httpserver.Options{
			Logger:   discardLogger(),
			Postgres: okHealthChecker{},
			Redis:    okHealthChecker{},
			Ingester: stubIngester{fn: func(_ context.Context, req ledger.IngestRequest) (ledger.IngestResult, error) {
				return ledger.IngestResult{
					HTTPStatus: http.StatusCreated,
					Replayed:   true,
					Response: ledger.IngestResponse{
						EventID:        "evt-1",
						JournalEntryID: "je-1",
						IdempotencyKey: req.IdempotencyKey,
					},
				}, nil
			}},
		})

		req := httptest.NewRequest(http.MethodPost, "/v1/events/ingest", strings.NewReader(validBody))
		req.Header.Set("Idempotency-Key", "idem-unit-replay")
		rec := httptest.NewRecorder()
		srv.Handler().ServeHTTP(rec, req)

		if rec.Code != http.StatusCreated {
			t.Fatalf("status = %d, want 201", rec.Code)
		}
		if got := rec.Header().Get("Idempotency-Replayed"); got != "true" {
			t.Errorf("Idempotency-Replayed = %q, want true", got)
		}
	})

	t.Run("missing Idempotency-Key header returns 400", func(t *testing.T) {
		srv := httpserver.New(httpserver.Options{
			Logger:   discardLogger(),
			Ingester: stubIngester{fn: func(context.Context, ledger.IngestRequest) (ledger.IngestResult, error) { t.Fatal("should not invoke ingester"); return ledger.IngestResult{}, nil }},
		})

		req := httptest.NewRequest(http.MethodPost, "/v1/events/ingest", strings.NewReader(validBody))
		rec := httptest.NewRecorder()
		srv.Handler().ServeHTTP(rec, req)

		if rec.Code != http.StatusBadRequest {
			t.Fatalf("status = %d, want 400; body=%s", rec.Code, rec.Body.String())
		}
	})

	t.Run("unknown JSON fields and trailing tokens return 400", func(t *testing.T) {
		srv := httpserver.New(httpserver.Options{
			Logger:   discardLogger(),
			Ingester: stubIngester{fn: func(context.Context, ledger.IngestRequest) (ledger.IngestResult, error) { t.Fatal("should not invoke ingester"); return ledger.IngestResult{}, nil }},
		})

		for _, body := range []string{
			`{"tenant_id":"11111111-1111-4111-8111-111111111111","unknown_field":123}`,
			`{"tenant_id":"11111111-1111-4111-8111-111111111111"}{"extra":true}`,
			`{bad json`,
		} {
			req := httptest.NewRequest(http.MethodPost, "/v1/events/ingest", strings.NewReader(body))
			req.Header.Set("Idempotency-Key", "idem-bad-json")
			rec := httptest.NewRecorder()
			srv.Handler().ServeHTTP(rec, req)
			if rec.Code != http.StatusBadRequest {
				t.Errorf("body=%q status=%d, want 400", body, rec.Code)
			}
		}
	})

	t.Run("domain error status mapping", func(t *testing.T) {
		cases := []struct {
			name       string
			err        error
			wantStatus int
			wantCode   string
		}{
			{"invalid request", fmt.Errorf("%w: bad currency", ledger.ErrInvalidRequest), http.StatusBadRequest, "invalid_request"},
			{"not found", fmt.Errorf("%w: missing rule", ledger.ErrNotFound), http.StatusNotFound, "not_found"},
			{"idempotency conflict", fmt.Errorf("%w: hash mismatch", ledger.ErrIdempotencyConflict), http.StatusConflict, "idempotency_conflict"},
			{"idempotency in progress", fmt.Errorf("%w: busy", ledger.ErrIdempotencyInProgress), http.StatusConflict, "idempotency_in_progress"},
			{"duplicate external event", fmt.Errorf("%w: dup", ledger.ErrDuplicateExternalEvent), http.StatusConflict, "duplicate_external_event"},
			{"insufficient balance", fmt.Errorf("%w: negative", ledger.ErrInsufficientBalance), http.StatusUnprocessableEntity, "insufficient_balance"},
			{"business rule", fmt.Errorf("%w: inactive", ledger.ErrBusinessRule), http.StatusUnprocessableEntity, "business_rule_violation"},
			{"internal error", errors.New("connection reset"), http.StatusInternalServerError, "internal_error"},
		}

		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				srv := httpserver.New(httpserver.Options{
					Logger: discardLogger(),
					Ingester: stubIngester{fn: func(context.Context, ledger.IngestRequest) (ledger.IngestResult, error) {
						return ledger.IngestResult{}, tc.err
					}},
				})

				req := httptest.NewRequest(http.MethodPost, "/v1/events/ingest", strings.NewReader(validBody))
				req.Header.Set("Idempotency-Key", "idem-err")
				rec := httptest.NewRecorder()
				srv.Handler().ServeHTTP(rec, req)

				if rec.Code != tc.wantStatus {
					t.Fatalf("status = %d, want %d; body=%s", rec.Code, tc.wantStatus, rec.Body.String())
				}
				var errResp httpserver.ErrorResponse
				if err := json.Unmarshal(rec.Body.Bytes(), &errResp); err != nil {
					t.Fatalf("unmarshal error response: %v", err)
				}
				if errResp.Error.Code != tc.wantCode {
					t.Errorf("error.code = %q, want %q", errResp.Error.Code, tc.wantCode)
				}
			})
		}
	})

	t.Run("GET /v1/events/ingest returns 405 Method Not Allowed", func(t *testing.T) {
		srv := httpserver.New(httpserver.Options{Logger: discardLogger()})
		req := httptest.NewRequest(http.MethodGet, "/v1/events/ingest", nil)
		rec := httptest.NewRecorder()
		srv.Handler().ServeHTTP(rec, req)
		if rec.Code != http.StatusMethodNotAllowed {
			t.Fatalf("status = %d, want 405", rec.Code)
		}
	})

	t.Run("nil ingester returns 503", func(t *testing.T) {
		srv := httpserver.New(httpserver.Options{Logger: discardLogger()})
		req := httptest.NewRequest(http.MethodPost, "/v1/events/ingest", strings.NewReader(validBody))
		req.Header.Set("Idempotency-Key", "idem-nil")
		rec := httptest.NewRecorder()
		srv.Handler().ServeHTTP(rec, req)
		if rec.Code != http.StatusServiceUnavailable {
			t.Fatalf("status = %d, want 503", rec.Code)
		}
	})
}

func TestIngestHTTPEndToEndIntegration(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping live HTTP integration test in -short mode")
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

	// Create isolated tenant + chart of accounts + 9999 bps split rule for HTTP end-to-end verification.
	var tenantID, clearingID, suspenseID, creatorID, producerID, labelID string
	slug := fmt.Sprintf("http-e2e-%d", time.Now().UnixNano())
	if err := pool.QueryRow(ctx, `
		INSERT INTO tenants (slug, name, default_currency, status)
		VALUES ($1, 'HTTP E2E Tenant', 'USD', 'active')
		RETURNING id
	`, slug).Scan(&tenantID); err != nil {
		t.Fatalf("create test tenant: %v", err)
	}

	insertAcct := func(code, name, acctType, role string, allowNeg bool) string {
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
	clearingID = insertAcct("clearing:in", "Clearing", "asset", "clearing", true)
	suspenseID = insertAcct("suspense:round", "Suspense", "liability", "suspense_rounding", true)
	creatorID = insertAcct("payable:creator", "Creator", "liability", "creator", false)
	producerID = insertAcct("payable:producer", "Producer", "liability", "producer", false)
	labelID = insertAcct("payable:label", "Label", "liability", "label", false)

	if _, err := pool.Exec(ctx, `
		INSERT INTO split_rules (tenant_id, code, name, version, currency, source_account_id, suspense_account_id, allocations, is_active)
		VALUES (
			$1, 'three_way', 'Three-Way 9999 bps Split', 1, 'USD', $2, $3,
			jsonb_build_array(
				jsonb_build_object('account_id', $4::text, 'role', 'creator',  'bps', 3334, 'priority', 1),
				jsonb_build_object('account_id', $5::text, 'role', 'producer', 'bps', 3333, 'priority', 2),
				jsonb_build_object('account_id', $6::text, 'role', 'label',    'bps', 3332, 'priority', 3)
			),
			TRUE
		)
	`, tenantID, clearingID, suspenseID, creatorID, producerID, labelID); err != nil {
		t.Fatalf("create split rule: %v", err)
	}

	srv := httpserver.New(httpserver.Options{
		ServiceName: "royalties-clearinghouse",
		Logger:      discardLogger(),
		Postgres:    db.NewPostgresHealthChecker(pool),
		Redis:       okHealthChecker{},
		Ingester:    ledger.NewIngestService(pool),
	})

	// 1. First ingestion: 101 cents -> 34 / 33 / 33 + suspense 1
	body1 := fmt.Sprintf(`{
		"tenant_id": %q,
		"external_event_id": "http-evt-101",
		"split_rule_code": "three_way",
		"gross_amount_minor": 101,
		"currency": "USD",
		"occurred_at": "2026-12-28T00:00:00Z",
		"payload": {"track": "midnight", "dsp": "spotify"}
	}`, tenantID)

	req1 := httptest.NewRequest(http.MethodPost, "/v1/events/ingest", bytes.NewBufferString(body1))
	req1.Header.Set("Content-Type", "application/json")
	req1.Header.Set("Idempotency-Key", "http-idem-101")
	rec1 := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec1, req1)

	if rec1.Code != http.StatusCreated {
		t.Fatalf("first ingest status = %d, want 201; body=%s", rec1.Code, rec1.Body.String())
	}
	if rec1.Header().Get("Idempotency-Replayed") != "false" {
		t.Errorf("Idempotency-Replayed = %q, want false", rec1.Header().Get("Idempotency-Replayed"))
	}

	var resp1 ledger.IngestResponse
	if err := json.Unmarshal(rec1.Body.Bytes(), &resp1); err != nil {
		t.Fatalf("unmarshal resp1: %v", err)
	}
	if resp1.AllocatedMinor != 100 || resp1.RoundingSuspenseMinor != 1 {
		t.Fatalf("allocated=%d suspense=%d, want 100 and 1", resp1.AllocatedMinor, resp1.RoundingSuspenseMinor)
	}

	// 2. Idempotent replay with reordered JSON payload keys -> identical response, Replayed=true
	bodyReplay := fmt.Sprintf(`{
		"tenant_id": %q,
		"external_event_id": "http-evt-101",
		"split_rule_code": "three_way",
		"gross_amount_minor": 101,
		"currency": "USD",
		"occurred_at": "2026-12-28T05:30:00+05:30",
		"payload": {"dsp": "spotify", "track": "midnight"}
	}`, tenantID)

	req2 := httptest.NewRequest(http.MethodPost, "/v1/events/ingest", bytes.NewBufferString(bodyReplay))
	req2.Header.Set("Content-Type", "application/json")
	req2.Header.Set("Idempotency-Key", "http-idem-101")
	rec2 := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec2, req2)

	if rec2.Code != http.StatusCreated {
		t.Fatalf("replay status = %d, want 201; body=%s", rec2.Code, rec2.Body.String())
	}
	if rec2.Header().Get("Idempotency-Replayed") != "true" {
		t.Errorf("Idempotency-Replayed = %q, want true", rec2.Header().Get("Idempotency-Replayed"))
	}

	var resp2 ledger.IngestResponse
	if err := json.Unmarshal(rec2.Body.Bytes(), &resp2); err != nil {
		t.Fatalf("unmarshal resp2: %v", err)
	}
	if resp2.EventID != resp1.EventID || resp2.JournalEntryID != resp1.JournalEntryID {
		t.Fatalf("replay IDs mismatch: got (%s, %s), want (%s, %s)", resp2.EventID, resp2.JournalEntryID, resp1.EventID, resp1.JournalEntryID)
	}

	// 3. Reusing Idempotency-Key with mismatched gross_amount_minor -> 409 Conflict + zero writes
	bodyConflict := fmt.Sprintf(`{
		"tenant_id": %q,
		"external_event_id": "http-evt-101",
		"split_rule_code": "three_way",
		"gross_amount_minor": 999,
		"currency": "USD",
		"occurred_at": "2026-12-28T00:00:00Z",
		"payload": {"dsp": "spotify", "track": "midnight"}
	}`, tenantID)

	req3 := httptest.NewRequest(http.MethodPost, "/v1/events/ingest", bytes.NewBufferString(bodyConflict))
	req3.Header.Set("Content-Type", "application/json")
	req3.Header.Set("Idempotency-Key", "http-idem-101")
	rec3 := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec3, req3)

	if rec3.Code != http.StatusConflict {
		t.Fatalf("conflict status = %d, want 409; body=%s", rec3.Code, rec3.Body.String())
	}

	var eventCount int
	if err := pool.QueryRow(ctx, `SELECT COUNT(*) FROM events WHERE tenant_id = $1`, tenantID).Scan(&eventCount); err != nil {
		t.Fatalf("count events: %v", err)
	}
	if eventCount != 1 {
		t.Fatalf("event count = %d, want 1 (zero writes on replay and 409 conflict)", eventCount)
	}
}
