package reconciliation_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/KHARSHAVARDHAN-eng/Creator-Royalties-Split-Settlement-Clearinghouse/internal/config"
	"github.com/KHARSHAVARDHAN-eng/Creator-Royalties-Split-Settlement-Clearinghouse/internal/db"
	"github.com/KHARSHAVARDHAN-eng/Creator-Royalties-Split-Settlement-Clearinghouse/internal/ledger"
	"github.com/KHARSHAVARDHAN-eng/Creator-Royalties-Split-Settlement-Clearinghouse/internal/observability"
	"github.com/KHARSHAVARDHAN-eng/Creator-Royalties-Split-Settlement-Clearinghouse/internal/outbox"
	"github.com/KHARSHAVARDHAN-eng/Creator-Royalties-Split-Settlement-Clearinghouse/internal/payout"
	"github.com/KHARSHAVARDHAN-eng/Creator-Royalties-Split-Settlement-Clearinghouse/internal/reconciliation"
	"github.com/KHARSHAVARDHAN-eng/Creator-Royalties-Split-Settlement-Clearinghouse/migrations"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/redis/go-redis/v9"
)

func TestCompareSettlementsUnit(t *testing.T) {
	ledgerItems := []reconciliation.LedgerSettlementItem{
		{ExternalRef: "ref-1", AccountCode: "payable:creator:maya", AmountMinor: 500, Currency: "USD"},
		{ExternalRef: "ref-2", AccountCode: "payable:producer:kai", AmountMinor: 200, Currency: "USD"},
		{ExternalRef: "ref-3", AccountCode: "payable:label:nova", AmountMinor: 200, Currency: "USD"},
	}

	t.Run("exact match produces zero variance and zero discrepancies", func(t *testing.T) {
		ext := []reconciliation.ExternalSettlementItem{
			{ExternalRef: "ref-3", AmountMinor: 200, Currency: "USD"},
			{ExternalRef: "ref-1", AmountMinor: 500, Currency: "USD"},
			{ExternalRef: "ref-2", AmountMinor: 200, Currency: "USD"},
		}
		res := reconciliation.CompareSettlements("USD", ledgerItems, ext)
		if res.LedgerTotalMinor != 900 || res.ExternalTotalMinor != 900 || res.VarianceMinor != 0 || len(res.Discrepancies) != 0 {
			t.Fatalf("unexpected match result: %+v", res)
		}
		if res.CheckedCount != 3 {
			t.Errorf("CheckedCount=%d, want 3", res.CheckedCount)
		}
	})

	t.Run("detects amount_mismatch, missing_in_external, missing_in_ledger, and currency_mismatch", func(t *testing.T) {
		ext := []reconciliation.ExternalSettlementItem{
			{ExternalRef: "ref-1", AmountMinor: 495, Currency: "USD"}, // amount mismatch (-5 short externally -> variance +5)
			{ExternalRef: "ref-2", AmountMinor: 200, Currency: "EUR"}, // currency mismatch
			// ref-3 missing in external!
			{ExternalRef: "ref-orphan", AmountMinor: 75, Currency: "USD"}, // missing in ledger!
		}
		res := reconciliation.CompareSettlements("USD", ledgerItems, ext)
		if res.LedgerTotalMinor != 900 || res.ExternalTotalMinor != 770 || res.VarianceMinor != 130 {
			t.Fatalf("totals=(%d, %d, var=%d), want (900, 770, 130)", res.LedgerTotalMinor, res.ExternalTotalMinor, res.VarianceMinor)
		}
		types := map[string]int{}
		for _, d := range res.Discrepancies {
			types[d.Type]++
		}
		for _, wantType := range []string{"amount_mismatch", "currency_mismatch", "missing_in_external", "missing_in_ledger"} {
			if types[wantType] != 1 {
				t.Errorf("expected 1 %s discrepancy, got %+v", wantType, types)
			}
		}
	})

	t.Run("detects duplicate_ledger_ref and duplicate_external_ref", func(t *testing.T) {
		dupLedger := []reconciliation.LedgerSettlementItem{
			{ExternalRef: "ref-dup", AccountCode: "payable:creator:maya", AmountMinor: 100, Currency: "USD"},
			{ExternalRef: "ref-dup", AccountCode: "payable:producer:kai", AmountMinor: 150, Currency: "USD"},
		}
		dupExt := []reconciliation.ExternalSettlementItem{
			{ExternalRef: "ref-dup", AmountMinor: 100, Currency: "USD"},
			{ExternalRef: "ref-dup", AmountMinor: 150, Currency: "USD"},
		}
		res := reconciliation.CompareSettlements("USD", dupLedger, dupExt)
		if res.VarianceMinor != 0 {
			t.Fatalf("variance=%d, want 0", res.VarianceMinor)
		}
		types := map[string]int{}
		for _, d := range res.Discrepancies {
			types[d.Type]++
		}
		if types["duplicate_ledger_ref"] != 1 || types["duplicate_external_ref"] != 1 {
			t.Fatalf("expected duplicate_ledger_ref & duplicate_external_ref, got %+v", types)
		}
	})
}

type captureAlertSink struct {
	mu      sync.Mutex
	reports []reconciliation.RunReport
}

func (c *captureAlertSink) NotifyAlert(_ context.Context, report reconciliation.RunReport) error {
	c.mu.Lock()
	c.reports = append(c.reports, report)
	c.mu.Unlock()
	return nil
}

type errReportProvider struct{ err error }

func (e errReportProvider) FetchReport(context.Context, string, string, string, time.Time, time.Time) ([]reconciliation.ExternalSettlementItem, error) {
	return nil, e.err
}

func setupReconDeps(t *testing.T) (*pgxpool.Pool, *redis.Client) {
	t.Helper()
	if testing.Short() {
		t.Skip("skipping live reconciliation integration test in -short mode")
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
	return pool, rdb
}

func TestReconciliationMatchedMismatchAlertsAndProviderFailure(t *testing.T) {
	pool, rdb := setupReconDeps(t)
	ctx := context.Background()

	// Create isolated tenant with accounts, split rule, ingested royalties, and a settled payout batch.
	var tenantID string
	slug := fmt.Sprintf("recon-%d", time.Now().UnixNano())
	if err := pool.QueryRow(ctx, `
		INSERT INTO tenants (slug, name, default_currency, status)
		VALUES ($1, 'Recon Test Tenant', 'USD', 'active')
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

	periodStart := time.Now().UTC().Add(-1 * time.Hour)

	ingestSvc := ledger.NewIngestService(pool)
	if _, err := ingestSvc.Ingest(ctx, ledger.IngestRequest{
		TenantID: tenantID, IdempotencyKey: "rc-ing-1", ExternalEventID: "rc-evt-1",
		SplitRuleCode: "two_party", GrossAmountMinor: 1000, Currency: "USD",
	}); err != nil {
		t.Fatalf("ingest: %v", err)
	}

	payoutSvc := payout.NewService(pool)
	createdBatch, err := payoutSvc.CreateBatch(ctx, payout.CreateBatchRequest{
		TenantID: tenantID, IdempotencyKey: "rc-pb-1", BatchReference: "rc-batch-1", Currency: "USD",
	})
	if err != nil {
		t.Fatalf("CreateBatch: %v", err)
	}

	payoutWorker := payout.NewWorker(pool, payout.NewSimulatedProvider(), payout.WorkerConfig{
		WorkerID: "rc-payout-worker", TenantID: tenantID,
	})
	settledBatch, err := payoutWorker.SettleBatchByID(ctx, tenantID, createdBatch.Batch.ID)
	if err != nil {
		t.Fatalf("SettleBatchByID: %v", err)
	}

	periodEnd := time.Now().UTC().Add(1 * time.Hour)

	var logBuf bytes.Buffer
	logger := observability.NewLogger(slog.LevelInfo, "royalties-clearinghouse", "test", &logBuf)
	metrics := observability.NewMetrics()
	sink := &captureAlertSink{}

	runner := reconciliation.NewRunner(pool, reconciliation.NewLedgerMirrorReportProvider(pool), reconciliation.RunnerConfig{
		Logger:    logger,
		Metrics:   metrics,
		AlertSink: sink,
	})

	// 1. Matched run (via LedgerMirrorReportProvider -> exact match with ledger!).
	matchedRep, err := runner.Run(ctx, reconciliation.RunRequest{
		TenantID:    tenantID,
		SourceName:  "stripe_connect_daily",
		Currency:    "USD",
		PeriodStart: periodStart,
		PeriodEnd:   periodEnd,
	})
	if err != nil {
		t.Fatalf("matched Run failed: %v", err)
	}
	if matchedRep.Status != "matched" || matchedRep.LedgerTotalMinor != 1000 || matchedRep.ExternalTotalMinor != 1000 || matchedRep.VarianceMinor != 0 || matchedRep.MismatchCount != 0 {
		t.Fatalf("unexpected matched report: %+v", matchedRep)
	}
	if matchedRep.AlertOutboxEventID != "" {
		t.Errorf("matched run should not emit alert outbox event, got %s", matchedRep.AlertOutboxEventID)
	}

	// 2. Mismatch run (inline external report: item 0 short by 25 cents, item 1 missing, +1 orphan transfer of 10 cents).
	item0Ref := *settledBatch.Items[0].ExternalPayoutID
	item0Amt := settledBatch.Items[0].AmountMinor
	mismatchRep, err := runner.Run(ctx, reconciliation.RunRequest{
		TenantID:    tenantID,
		SourceName:  "bank_ach_settlement",
		Currency:    "USD",
		PeriodStart: periodStart,
		PeriodEnd:   periodEnd,
		ExternalItems: []reconciliation.ExternalSettlementItem{
			{ExternalRef: item0Ref, AmountMinor: item0Amt - 25, Currency: "USD"},
			{ExternalRef: "ext_orphan_999", AmountMinor: 10, Currency: "USD"},
		},
	})
	if err != nil {
		t.Fatalf("mismatch Run failed: %v", err)
	}
	if mismatchRep.Status != "mismatch" || mismatchRep.MismatchCount != 3 || mismatchRep.AlertOutboxEventID == "" {
		t.Fatalf("unexpected mismatch report: %+v", mismatchRep)
	}
	wantExtTotal := (item0Amt - 25) + 10
	if mismatchRep.ExternalTotalMinor != wantExtTotal || mismatchRep.VarianceMinor != 1000-wantExtTotal {
		t.Errorf("totals=(%d, %d, var=%d)", mismatchRep.LedgerTotalMinor, mismatchRep.ExternalTotalMinor, mismatchRep.VarianceMinor)
	}

	// Verify alert outbox event publishes cleanly to Redis Streams via Phase 4 Outbox Dispatcher!
	streamKey := fmt.Sprintf("test:recon:alerts:%d", time.Now().UnixNano())
	t.Cleanup(func() { _ = rdb.Del(context.Background(), streamKey).Err() })

	disp := outbox.NewDispatcher(pool, outbox.NewRedisStreamPublisher(rdb, streamKey), outbox.DispatcherConfig{
		WorkerID: "rc-outbox-worker", TenantID: tenantID, Metrics: metrics,
	})
	st, err := disp.ProcessOnce(ctx)
	if err != nil || st.Published < 1 {
		t.Fatalf("outbox dispatch error=%v stats=%+v", err, st)
	}
	streamEntries, err := rdb.XRange(ctx, streamKey, "-", "+").Result()
	if err != nil {
		t.Fatalf("XRange: %v", err)
	}
	foundAlertInStream := false
	for _, e := range streamEntries {
		if e.Values["event_type"] == "reconciliation.mismatch_detected" && e.Values["outbox_id"] == mismatchRep.AlertOutboxEventID {
			foundAlertInStream = true
		}
	}
	if !foundAlertInStream {
		t.Fatalf("reconciliation.mismatch_detected alert (%s) not found in Redis Stream", mismatchRep.AlertOutboxEventID)
	}

	// 3. Provider failure persists 'failed' run with sanitized error (no leaked credentials).
	failRunner := reconciliation.NewRunner(pool, errReportProvider{
		err: errors.New("sftp download postgres://admin:TopSecret99@sftp.bank.example/report failed"),
	}, reconciliation.RunnerConfig{
		Logger:    logger,
		Metrics:   metrics,
		AlertSink: sink,
	})
	failRep, runErr := failRunner.Run(ctx, reconciliation.RunRequest{
		TenantID:    tenantID,
		SourceName:  "broken_sftp_bank",
		Currency:    "USD",
		PeriodStart: periodStart,
		PeriodEnd:   periodEnd,
	})
	if runErr == nil {
		t.Fatalf("expected error from failing report provider")
	}
	if failRep.Status != "failed" || failRep.ErrorMessage == nil {
		t.Fatalf("expected failed report, got %+v", failRep)
	}
	if strings.Contains(*failRep.ErrorMessage, "TopSecret99") {
		t.Fatalf("error_message leaked credential: %s", *failRep.ErrorMessage)
	}

	// 4. Verify ListRuns, GetRun, ListAlerts, AlertSink, Metrics, and structured JSON logs!
	runsResp, err := runner.ListRuns(ctx, reconciliation.ListRunsFilter{TenantID: tenantID})
	if err != nil || runsResp.TotalCount != 3 {
		t.Fatalf("ListRuns total=%d err=%v, want 3", runsResp.TotalCount, err)
	}

	fetched, err := runner.GetRun(ctx, tenantID, mismatchRep.ID)
	if err != nil || fetched.MismatchCount != 3 {
		t.Fatalf("GetRun mismatch=%+v err=%v", fetched, err)
	}

	alertsResp, err := runner.ListAlerts(ctx, tenantID, 20, 0)
	if err != nil || alertsResp.TotalCount != 2 {
		t.Fatalf("ListAlerts total=%d err=%v, want 2 (1 mismatch + 1 failed)", alertsResp.TotalCount, err)
	}
	if len(sink.reports) != 2 {
		t.Errorf("AlertSink notified %d times, want 2", len(sink.reports))
	}

	snap := metrics.Snapshot()
	if snap.ReconciliationMatched != 1 || snap.ReconciliationMismatch != 1 || snap.ReconciliationFailed != 1 {
		t.Errorf("metrics snapshot=(matched:%d mismatch:%d failed:%d), want (1,1,1)",
			snap.ReconciliationMatched, snap.ReconciliationMismatch, snap.ReconciliationFailed)
	}

	// Verify structured JSON log hygiene: every line is valid JSON and no credential leaked.
	if strings.Contains(logBuf.String(), "TopSecret99") {
		t.Fatalf("JSON logs leaked credential!")
	}
	for _, line := range strings.Split(strings.TrimSpace(logBuf.String()), "\n") {
		var obj map[string]any
		if err := json.Unmarshal([]byte(line), &obj); err != nil {
			t.Errorf("invalid JSON log line %q: %v", line, err)
		}
	}
}

func TestReconciliationAuditLedgerIntegrityCriticalDrift(t *testing.T) {
	pool, _ := setupReconDeps(t)
	ctx := context.Background()

	var tenantID string
	slug := fmt.Sprintf("recon-drift-%d", time.Now().UnixNano())
	if err := pool.QueryRow(ctx, `
		INSERT INTO tenants (slug, name, default_currency, status)
		VALUES ($1, 'Recon Drift Tenant', 'USD', 'active')
		RETURNING id
	`, slug).Scan(&tenantID); err != nil {
		t.Fatalf("create tenant: %v", err)
	}
	// Mark closed on cleanup so periodic sweeps across active tenants ignore this corrupted fixture.
	t.Cleanup(func() {
		_, _ = pool.Exec(context.Background(), `UPDATE tenants SET status = 'closed' WHERE id = $1`, tenantID)
	})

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

	ingestRes, err := ledger.NewIngestService(pool).Ingest(ctx, ledger.IngestRequest{
		TenantID: tenantID, IdempotencyKey: "drift-ing-1", ExternalEventID: "drift-evt-1",
		SplitRuleCode: "two_party", GrossAmountMinor: 1000, Currency: "USD",
	})
	if err != nil {
		t.Fatalf("seed ingest: %v", err)
	}

	periodStart := time.Now().UTC().Add(-1 * time.Hour)
	periodEnd := time.Now().UTC().Add(1 * time.Hour)
	runner := reconciliation.NewRunner(pool, reconciliation.NewLedgerMirrorReportProvider(pool), reconciliation.RunnerConfig{
		Logger: observability.NewLogger(slog.LevelError, "royalties-clearinghouse", "test", &bytes.Buffer{}),
	})

	// Baseline run must be clean ("matched").
	cleanRep, err := runner.Run(ctx, reconciliation.RunRequest{
		TenantID: tenantID, SourceName: "drift_audit_baseline", Currency: "USD",
		PeriodStart: periodStart, PeriodEnd: periodEnd,
	})
	if err != nil || cleanRep.Status != "matched" || cleanRep.MismatchCount != 0 {
		t.Fatalf("baseline run status=%q mismatches=%d err=%v, want matched/0", cleanRep.Status, cleanRep.MismatchCount, err)
	}

	// Simulate silent out-of-band DB corruption inside a single transaction using
	// SET LOCAL session_replication_role = 'replica' (takes zero table locks; bypasses deferred trigger only for this tx).
	// Injecting an unbalanced +77 credit posting without updating accounts.balance_minor creates
	// both ledger_zero_sum_drift and account_balance_drift.
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin drift injection tx: %v", err)
	}
	if _, err := tx.Exec(ctx, `SET LOCAL session_replication_role = 'replica'`); err != nil {
		_ = tx.Rollback(ctx)
		t.Fatalf("set session_replication_role=replica: %v", err)
	}
	if _, err := tx.Exec(ctx, `
		INSERT INTO postings (tenant_id, journal_entry_id, account_id, direction, amount_minor, currency, memo)
		VALUES ($1, $2, $3, 'credit', 77, 'USD', 'simulated silent DB drift')
	`, tenantID, ingestRes.Response.JournalEntryID, creatorID); err != nil {
		_ = tx.Rollback(ctx)
		t.Fatalf("inject drifted posting: %v", err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatalf("commit drift injection tx: %v", err)
	}

	// Reconciliation runner must detect both critical ledger integrity discrepancies and emit an alert.
	driftRep, err := runner.Run(ctx, reconciliation.RunRequest{
		TenantID: tenantID, SourceName: "drift_audit_check", Currency: "USD",
		PeriodStart: periodStart, PeriodEnd: periodEnd,
	})
	if err != nil {
		t.Fatalf("drift Run failed: %v", err)
	}
	if driftRep.Status != "mismatch" || driftRep.AlertOutboxEventID == "" {
		t.Fatalf("drift run status=%q alertOutbox=%q, want mismatch + non-empty alert outbox ID", driftRep.Status, driftRep.AlertOutboxEventID)
	}

	var sawZeroSum, sawBalanceDrift bool
	for _, d := range driftRep.Discrepancies {
		switch d.Type {
		case "ledger_zero_sum_drift":
			sawZeroSum = true
			if d.Severity != "critical" || d.VarianceMinor != -77 {
				t.Errorf("unexpected ledger_zero_sum_drift: %+v", d)
			}
		case "account_balance_drift":
			sawBalanceDrift = true
			if d.Severity != "critical" || d.AccountID != creatorID || d.VarianceMinor != -77 {
				t.Errorf("unexpected account_balance_drift: %+v", d)
			}
		}
	}
	if !sawZeroSum || !sawBalanceDrift {
		t.Fatalf("missing expected critical drift discrepancies: zeroSum=%v balanceDrift=%v; got=%+v",
			sawZeroSum, sawBalanceDrift, driftRep.Discrepancies)
	}

	// Alert API must classify this run as severity="critical".
	alerts, err := runner.ListAlerts(ctx, tenantID, 10, 0)
	if err != nil || alerts.TotalCount != 1 {
		t.Fatalf("ListAlerts total=%d err=%v, want 1", alerts.TotalCount, err)
	}
	if alerts.Alerts[0].Severity != "critical" {
		t.Errorf("alert severity = %q, want critical", alerts.Alerts[0].Severity)
	}
}
