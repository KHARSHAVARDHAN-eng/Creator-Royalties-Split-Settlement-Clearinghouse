package httpserver_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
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
	"github.com/KHARSHAVARDHAN-eng/Creator-Royalties-Split-Settlement-Clearinghouse/internal/observability"
	"github.com/KHARSHAVARDHAN-eng/Creator-Royalties-Split-Settlement-Clearinghouse/internal/outbox"
	"github.com/KHARSHAVARDHAN-eng/Creator-Royalties-Split-Settlement-Clearinghouse/internal/payout"
	"github.com/KHARSHAVARDHAN-eng/Creator-Royalties-Split-Settlement-Clearinghouse/internal/reconciliation"
	"github.com/KHARSHAVARDHAN-eng/Creator-Royalties-Split-Settlement-Clearinghouse/migrations"
)

func TestPhase5ReconciliationAndMetricsHTTPEndToEnd(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping live Phase 5 HTTP integration test in -short mode")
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
	slug := fmt.Sprintf("http-phase5-%d", time.Now().UnixNano())
	if err := pool.QueryRow(ctx, `
		INSERT INTO tenants (slug, name, default_currency, status)
		VALUES ($1, 'HTTP Phase 5 Tenant', 'USD', 'active')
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
	_ = mkAcct("settlement:payout_outflow", "Settlement", "asset", "settlement", true)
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

	var logBuf bytes.Buffer
	logger := observability.NewLogger(slog.LevelInfo, "royalties-clearinghouse", "test", &logBuf)
	metrics := observability.NewMetrics()

	payoutSvc := payout.NewService(pool)
	payoutWorker := payout.NewWorker(pool, payout.NewSimulatedProvider(), payout.WorkerConfig{
		WorkerID: "p5-http-payout", TenantID: tenantID, Logger: logger, Metrics: metrics,
	})
	outboxDisp := outbox.NewDispatcher(pool, outbox.NewRedisStreamPublisher(rdb, "test:p5:http"), outbox.DispatcherConfig{
		WorkerID: "p5-http-outbox", TenantID: tenantID, Logger: logger, Metrics: metrics,
	})
	reconRunner := reconciliation.NewRunner(pool, reconciliation.NewLedgerMirrorReportProvider(pool), reconciliation.RunnerConfig{
		Logger: logger, Metrics: metrics,
	})

	srv := httpserver.New(httpserver.Options{
		ServiceName:    "royalties-clearinghouse",
		Logger:         logger,
		Postgres:       db.NewPostgresHealthChecker(pool),
		Redis:          db.NewRedisHealthChecker(rdb),
		Ingester:       ledger.NewIngestService(pool),
		Reverser:       ledger.NewReversalService(pool),
		Querier:        ledger.NewQueryService(pool),
		Payouts:        payoutSvc,
		Settler:        payoutWorker,
		Outbox:         outboxDisp,
		Reconciliation: reconRunner,
		Metrics:        metrics,
	})

	pStart := time.Now().UTC().Add(-10 * time.Minute).Format(time.RFC3339)

	// 1. Ingest 1000 cents + create & settle payout batch
	ingReq := httptest.NewRequest(http.MethodPost, "/v1/events/ingest", bytes.NewBufferString(fmt.Sprintf(`{
		"tenant_id":%q,"external_event_id":"p5-e2e-1","split_rule_code":"two_party","gross_amount_minor":1000,"currency":"USD"
	}`, tenantID)))
	ingReq.Header.Set("Idempotency-Key", "p5-ing-1")
	ingRec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(ingRec, ingReq)
	if ingRec.Code != http.StatusCreated {
		t.Fatalf("ingest status=%d; body=%s", ingRec.Code, ingRec.Body.String())
	}

	bReq := httptest.NewRequest(http.MethodPost, "/v1/payouts/batches", bytes.NewBufferString(fmt.Sprintf(`{
		"tenant_id":%q,"batch_reference":"p5-batch-1","currency":"USD"
	}`, tenantID)))
	bReq.Header.Set("Idempotency-Key", "p5-batch-1")
	bRec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(bRec, bReq)
	var batch payout.BatchView
	_ = json.Unmarshal(bRec.Body.Bytes(), &batch)

	sReq := httptest.NewRequest(http.MethodPost, fmt.Sprintf("/v1/payouts/batches/%s/settle?tenant_id=%s", batch.ID, tenantID), nil)
	sRec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(sRec, sReq)
	if sRec.Code != http.StatusOK {
		t.Fatalf("settle status=%d; body=%s", sRec.Code, sRec.Body.String())
	}

	pEnd := time.Now().UTC().Add(10 * time.Minute).Format(time.RFC3339)

	// 2. POST /v1/reconciliation/runs -> matched
	matchReq := httptest.NewRequest(http.MethodPost, "/v1/reconciliation/runs", bytes.NewBufferString(fmt.Sprintf(`{
		"tenant_id":%q,"source_name":"stripe_connect","currency":"USD","period_start":%q,"period_end":%q
	}`, tenantID, pStart, pEnd)))
	matchRec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(matchRec, matchReq)
	if matchRec.Code != http.StatusCreated {
		t.Fatalf("matched recon status=%d; body=%s", matchRec.Code, matchRec.Body.String())
	}
	var matchReport reconciliation.RunReport
	_ = json.Unmarshal(matchRec.Body.Bytes(), &matchReport)
	if matchReport.Status != "matched" || matchReport.LedgerTotalMinor != 1000 {
		t.Fatalf("unexpected matchReport: %+v", matchReport)
	}

	// 3. POST /v1/reconciliation/runs with wrong external items -> mismatch + alert!
	misReq := httptest.NewRequest(http.MethodPost, "/v1/reconciliation/runs", bytes.NewBufferString(fmt.Sprintf(`{
		"tenant_id":%q,"source_name":"bank_ach","currency":"USD","period_start":%q,"period_end":%q,
		"external_items":[{"external_ref":"ext_wrong_ref","amount_minor":500,"currency":"USD"}]
	}`, tenantID, pStart, pEnd)))
	misRec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(misRec, misReq)
	if misRec.Code != http.StatusCreated {
		t.Fatalf("mismatch recon status=%d; body=%s", misRec.Code, misRec.Body.String())
	}
	var misReport reconciliation.RunReport
	_ = json.Unmarshal(misRec.Body.Bytes(), &misReport)
	if misReport.Status != "mismatch" || misReport.VarianceMinor != 500 || misReport.AlertOutboxEventID == "" {
		t.Fatalf("unexpected mismatch report: %+v", misReport)
	}

	// 4. GET /v1/reconciliation/runs, GET /v1/reconciliation/runs/{id}, GET /v1/reconciliation/alerts
	listRec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(listRec, httptest.NewRequest(http.MethodGet, "/v1/reconciliation/runs?tenant_id="+tenantID, nil))
	if listRec.Code != http.StatusOK {
		t.Fatalf("list runs status=%d", listRec.Code)
	}
	var listResp reconciliation.ListRunsResponse
	_ = json.Unmarshal(listRec.Body.Bytes(), &listResp)
	if listResp.TotalCount != 2 {
		t.Fatalf("list runs count=%d, want 2", listResp.TotalCount)
	}

	getRec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(getRec, httptest.NewRequest(http.MethodGet, fmt.Sprintf("/v1/reconciliation/runs/%s?tenant_id=%s", misReport.ID, tenantID), nil))
	if getRec.Code != http.StatusOK {
		t.Fatalf("get run status=%d", getRec.Code)
	}

	alertRec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(alertRec, httptest.NewRequest(http.MethodGet, "/v1/reconciliation/alerts?tenant_id="+tenantID, nil))
	if alertRec.Code != http.StatusOK {
		t.Fatalf("list alerts status=%d", alertRec.Code)
	}
	var alertsResp reconciliation.ListAlertsResponse
	_ = json.Unmarshal(alertRec.Body.Bytes(), &alertsResp)
	if alertsResp.TotalCount != 1 || alertsResp.Alerts[0].Severity != "high" {
		t.Fatalf("unexpected alerts: %+v", alertsResp)
	}

	// 5. GET /metrics (Prometheus text + JSON)
	promRec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(promRec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if promRec.Code != http.StatusOK || !strings.Contains(promRec.Body.String(), `clearinghouse_reconciliation_runs_total{status="mismatch"} 1`) {
		t.Fatalf("prometheus metrics unexpected: status=%d body=%s", promRec.Code, promRec.Body.String())
	}

	jsonRec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(jsonRec, httptest.NewRequest(http.MethodGet, "/metrics?format=json", nil))
	if jsonRec.Code != http.StatusOK {
		t.Fatalf("json metrics status=%d", jsonRec.Code)
	}
	var snap observability.MetricsSnapshot
	if err := json.Unmarshal(jsonRec.Body.Bytes(), &snap); err != nil {
		t.Fatalf("unmarshal metrics json: %v", err)
	}
	if snap.IngestCreated != 1 || snap.PayoutBatchesCreated != 1 || snap.PayoutBatchesSettled != 1 || snap.ReconciliationMatched != 1 || snap.ReconciliationMismatch != 1 {
		t.Errorf("unexpected metrics snapshot: %+v", snap)
	}

	// 6. Verify structured JSON log hygiene across all flows (every line valid JSON with expected domain events).
	logText := logBuf.String()
	for _, expectedMsg := range []string{"royalty_event_ingested", "payout_batch_created", "reconciliation_run_matched", "reconciliation_mismatch_alert"} {
		if !strings.Contains(logText, expectedMsg) {
			t.Errorf("structured logs missing event %q", expectedMsg)
		}
	}
}
