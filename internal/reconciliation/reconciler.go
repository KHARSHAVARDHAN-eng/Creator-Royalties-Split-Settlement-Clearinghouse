package reconciliation

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/KHARSHAVARDHAN-eng/Creator-Royalties-Split-Settlement-Clearinghouse/internal/ledger"
	"github.com/KHARSHAVARDHAN-eng/Creator-Royalties-Split-Settlement-Clearinghouse/internal/observability"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

const (
	defaultListLimit = 50
	maxListLimit     = 200
)

var (
	uuidPattern     = regexp.MustCompile(`^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$`)
	currencyPattern = regexp.MustCompile(`^[A-Z]{3}$`)
)

// LedgerSettlementItem represents one settled payout line recorded in the internal ledger.
type LedgerSettlementItem struct {
	ExternalRef    string    `json:"external_ref"`
	BatchID        string    `json:"batch_id"`
	BatchReference string    `json:"batch_reference"`
	AccountID      string    `json:"account_id"`
	AccountCode    string    `json:"account_code"`
	JournalEntryID string    `json:"journal_entry_id"`
	AmountMinor    int64     `json:"amount_minor"`
	Currency       string    `json:"currency"`
	SettledAt      time.Time `json:"settled_at"`
}

// ExternalSettlementItem represents one transfer line from an external bank/processor settlement file.
type ExternalSettlementItem struct {
	ExternalRef    string `json:"external_ref"`
	BatchReference string `json:"batch_reference,omitempty"`
	AccountID      string `json:"account_id,omitempty"`
	AmountMinor    int64  `json:"amount_minor"`
	Currency       string `json:"currency"`
}

// Discrepancy captures a single deterministic mismatch found during reconciliation.
type Discrepancy struct {
	Type               string `json:"type"`     // missing_in_external, missing_in_ledger, amount_mismatch, currency_mismatch, duplicate_external_ref, ledger_zero_sum_drift, account_balance_drift
	Severity           string `json:"severity"` // critical, high, medium
	ExternalRef        string `json:"external_ref,omitempty"`
	AccountID          string `json:"account_id,omitempty"`
	AccountCode        string `json:"account_code,omitempty"`
	BatchReference     string `json:"batch_reference,omitempty"`
	LedgerAmountMinor  int64  `json:"ledger_amount_minor"`
	ExternalAmountMinor int64 `json:"external_amount_minor"`
	VarianceMinor      int64  `json:"variance_minor"`
	Message            string `json:"message"`
}

// ComparisonResult holds the pure deterministic diff between ledger and external settlement records.
type ComparisonResult struct {
	LedgerTotalMinor   int64
	ExternalTotalMinor int64
	VarianceMinor      int64
	CheckedCount       int
	Discrepancies      []Discrepancy
}

// CompareSettlements deterministically compares settled ledger payout lines against an external
// settlement report. Pure function with zero side effects.
func CompareSettlements(currency string, ledgerItems []LedgerSettlementItem, externalItems []ExternalSettlementItem) ComparisonResult {
	ledgerByRef := make(map[string]LedgerSettlementItem, len(ledgerItems))
	discrepancies := make([]Discrepancy, 0)
	var ledgerTotal int64
	for _, li := range ledgerItems {
		ref := strings.TrimSpace(li.ExternalRef)
		ledgerTotal += li.AmountMinor
		if prev, dup := ledgerByRef[ref]; dup {
			discrepancies = append(discrepancies, Discrepancy{
				Type:              "duplicate_ledger_ref",
				Severity:          "high",
				ExternalRef:       ref,
				AccountID:         li.AccountID,
				AccountCode:       li.AccountCode,
				BatchReference:    li.BatchReference,
				LedgerAmountMinor: prev.AmountMinor + li.AmountMinor,
				VarianceMinor:     li.AmountMinor,
				Message:           fmt.Sprintf("duplicate ledger external_payout_id reference %q", ref),
			})
			prev.AmountMinor += li.AmountMinor
			ledgerByRef[ref] = prev
			continue
		}
		ledgerByRef[ref] = li
	}

	extByRef := make(map[string]ExternalSettlementItem, len(externalItems))
	var externalTotal int64

	for _, ei := range externalItems {
		ref := strings.TrimSpace(ei.ExternalRef)
		externalTotal += ei.AmountMinor
		if ref == "" {
			discrepancies = append(discrepancies, Discrepancy{
				Type:                "missing_in_ledger",
				Severity:            "high",
				BatchReference:      ei.BatchReference,
				ExternalAmountMinor: ei.AmountMinor,
				VarianceMinor:       -ei.AmountMinor,
				Message:             "external settlement item missing external_ref",
			})
			continue
		}
		if prev, dup := extByRef[ref]; dup {
			discrepancies = append(discrepancies, Discrepancy{
				Type:                "duplicate_external_ref",
				Severity:            "high",
				ExternalRef:         ref,
				BatchReference:      ei.BatchReference,
				ExternalAmountMinor: prev.AmountMinor + ei.AmountMinor,
				VarianceMinor:       -ei.AmountMinor,
				Message:             fmt.Sprintf("duplicate external settlement reference %q", ref),
			})
			prev.AmountMinor += ei.AmountMinor
			extByRef[ref] = prev
			continue
		}
		extByRef[ref] = ei
	}

	// Collect all unique references in deterministic sorted order.
	refSet := make(map[string]struct{}, len(ledgerByRef)+len(extByRef))
	for r := range ledgerByRef {
		refSet[r] = struct{}{}
	}
	for r := range extByRef {
		refSet[r] = struct{}{}
	}
	refs := make([]string, 0, len(refSet))
	for r := range refSet {
		refs = append(refs, r)
	}
	slices.Sort(refs)

	for _, ref := range refs {
		li, inLedger := ledgerByRef[ref]
		ei, inExt := extByRef[ref]

		switch {
		case inLedger && !inExt:
			discrepancies = append(discrepancies, Discrepancy{
				Type:              "missing_in_external",
				Severity:          "high",
				ExternalRef:       ref,
				AccountID:         li.AccountID,
				AccountCode:       li.AccountCode,
				BatchReference:    li.BatchReference,
				LedgerAmountMinor: li.AmountMinor,
				VarianceMinor:     li.AmountMinor,
				Message:           fmt.Sprintf("settled ledger payout %q (%d %s) missing from external settlement report", ref, li.AmountMinor, li.Currency),
			})
		case !inLedger && inExt:
			discrepancies = append(discrepancies, Discrepancy{
				Type:                "missing_in_ledger",
				Severity:            "high",
				ExternalRef:         ref,
				AccountID:           ei.AccountID,
				BatchReference:      ei.BatchReference,
				ExternalAmountMinor: ei.AmountMinor,
				VarianceMinor:       -ei.AmountMinor,
				Message:             fmt.Sprintf("external settlement payout %q (%d %s) not found in internal ledger", ref, ei.AmountMinor, ei.Currency),
			})
		default:
			extCurrency := strings.TrimSpace(ei.Currency)
			if extCurrency != "" && extCurrency != currency {
				discrepancies = append(discrepancies, Discrepancy{
					Type:                "currency_mismatch",
					Severity:            "high",
					ExternalRef:         ref,
					AccountID:           li.AccountID,
					AccountCode:         li.AccountCode,
					BatchReference:      li.BatchReference,
					LedgerAmountMinor:   li.AmountMinor,
					ExternalAmountMinor: ei.AmountMinor,
					VarianceMinor:       li.AmountMinor - ei.AmountMinor,
					Message:             fmt.Sprintf("currency mismatch for %q: ledger=%s external=%s", ref, currency, extCurrency),
				})
			}
			if li.AmountMinor != ei.AmountMinor {
				discrepancies = append(discrepancies, Discrepancy{
					Type:                "amount_mismatch",
					Severity:            "high",
					ExternalRef:         ref,
					AccountID:           li.AccountID,
					AccountCode:         li.AccountCode,
					BatchReference:      li.BatchReference,
					LedgerAmountMinor:   li.AmountMinor,
					ExternalAmountMinor: ei.AmountMinor,
					VarianceMinor:       li.AmountMinor - ei.AmountMinor,
					Message:             fmt.Sprintf("amount mismatch for %q: ledger=%d external=%d variance=%d", ref, li.AmountMinor, ei.AmountMinor, li.AmountMinor-ei.AmountMinor),
				})
			}
		}
	}

	return ComparisonResult{
		LedgerTotalMinor:   ledgerTotal,
		ExternalTotalMinor: externalTotal,
		VarianceMinor:      ledgerTotal - externalTotal,
		CheckedCount:       len(refs),
		Discrepancies:      discrepancies,
	}
}

// ReportProvider fetches external settlement records when not passed inline in an on-demand request.
type ReportProvider interface {
	FetchReport(ctx context.Context, tenantID, sourceName, currency string, periodStart, periodEnd time.Time) ([]ExternalSettlementItem, error)
}

// AlertSink receives notifications whenever a reconciliation run detects a mismatch or fails.
type AlertSink interface {
	NotifyAlert(ctx context.Context, report RunReport) error
}

// LedgerMirrorReportProvider is a local/dev ReportProvider that mirrors settled payout_batch_items
// so periodic runs verify ledger integrity cleanly when no external SFTP/bank connector is configured.
type LedgerMirrorReportProvider struct {
	pool *pgxpool.Pool
}

// NewLedgerMirrorReportProvider constructs a LedgerMirrorReportProvider.
func NewLedgerMirrorReportProvider(pool *pgxpool.Pool) *LedgerMirrorReportProvider {
	return &LedgerMirrorReportProvider{pool: pool}
}

// FetchReport reads settled payout items for the requested window to emulate a matched external report.
func (p *LedgerMirrorReportProvider) FetchReport(
	ctx context.Context,
	tenantID, _ string,
	currency string,
	periodStart, periodEnd time.Time,
) ([]ExternalSettlementItem, error) {
	items, err := loadSettledLedgerItems(ctx, p.pool, tenantID, currency, periodStart, periodEnd)
	if err != nil {
		return nil, err
	}
	out := make([]ExternalSettlementItem, 0, len(items))
	for _, it := range items {
		out = append(out, ExternalSettlementItem{
			ExternalRef:    it.ExternalRef,
			BatchReference: it.BatchReference,
			AccountID:      it.AccountID,
			AmountMinor:    it.AmountMinor,
			Currency:       it.Currency,
		})
	}
	return out, nil
}

// RunRequest triggers an on-demand or periodic reconciliation run.
type RunRequest struct {
	TenantID      string                   `json:"tenant_id"`
	SourceName    string                   `json:"source_name"`
	Currency      string                   `json:"currency"`
	PeriodStart   time.Time                `json:"period_start"`
	PeriodEnd     time.Time                `json:"period_end"`
	ExternalItems []ExternalSettlementItem `json:"external_items,omitempty"`
}

// RunReport represents a persisted reconciliation run and its findings.
type RunReport struct {
	ID                 string        `json:"id"`
	TenantID           string        `json:"tenant_id"`
	SourceName         string        `json:"source_name"`
	Currency           string        `json:"currency"`
	PeriodStart        time.Time     `json:"period_start"`
	PeriodEnd          time.Time     `json:"period_end"`
	Status             string        `json:"status"`
	LedgerTotalMinor   int64         `json:"ledger_total_minor"`
	ExternalTotalMinor int64         `json:"external_total_minor"`
	VarianceMinor      int64         `json:"variance_minor"`
	CheckedCount       int           `json:"checked_count"`
	MismatchCount      int           `json:"mismatch_count"`
	Discrepancies      []Discrepancy `json:"discrepancies"`
	ErrorMessage       *string       `json:"error_message,omitempty"`
	AlertOutboxEventID string        `json:"alert_outbox_event_id,omitempty"`
	StartedAt          time.Time     `json:"started_at"`
	CompletedAt        *time.Time    `json:"completed_at,omitempty"`
	CreatedAt          time.Time     `json:"created_at"`
}

// AlertView represents an actionable reconciliation mismatch or failure alert.
type AlertView struct {
	RunID              string        `json:"run_id"`
	TenantID           string        `json:"tenant_id"`
	SourceName         string        `json:"source_name"`
	Currency           string        `json:"currency"`
	Status             string        `json:"status"`
	Severity           string        `json:"severity"`
	LedgerTotalMinor   int64         `json:"ledger_total_minor"`
	ExternalTotalMinor int64         `json:"external_total_minor"`
	VarianceMinor      int64         `json:"variance_minor"`
	MismatchCount      int           `json:"mismatch_count"`
	Discrepancies      []Discrepancy `json:"discrepancies"`
	ErrorMessage       *string       `json:"error_message,omitempty"`
	PeriodStart        time.Time     `json:"period_start"`
	PeriodEnd          time.Time     `json:"period_end"`
	DetectedAt         time.Time     `json:"detected_at"`
}

// ListRunsFilter scopes GET /v1/reconciliation/runs.
type ListRunsFilter struct {
	TenantID string
	Status   string
	Limit    int
	Offset   int
}

// ListRunsResponse is returned by GET /v1/reconciliation/runs.
type ListRunsResponse struct {
	TenantID   string      `json:"tenant_id"`
	TotalCount int         `json:"total_count"`
	Limit      int         `json:"limit"`
	Offset     int         `json:"offset"`
	HasMore    bool        `json:"has_more"`
	Runs       []RunReport `json:"runs"`
}

// ListAlertsResponse is returned by GET /v1/reconciliation/alerts.
type ListAlertsResponse struct {
	TenantID   string      `json:"tenant_id"`
	TotalCount int         `json:"total_count"`
	Limit      int         `json:"limit"`
	Offset     int         `json:"offset"`
	HasMore    bool        `json:"has_more"`
	Alerts     []AlertView `json:"alerts"`
}

// RunnerConfig configures periodic scheduling, alerting, and observability hooks.
type RunnerConfig struct {
	Interval   time.Duration
	Lookback   time.Duration
	SourceName string
	Logger     *slog.Logger
	Metrics    *observability.Metrics
	AlertSink  AlertSink
	Clock      func() time.Time
}

// Runner executes on-demand and periodic reconciliation against Postgres ledger truth.
type Runner struct {
	pool     *pgxpool.Pool
	provider ReportProvider
	cfg      RunnerConfig
}

// NewRunner constructs a reconciliation Runner.
func NewRunner(pool *pgxpool.Pool, provider ReportProvider, cfg RunnerConfig) *Runner {
	if provider == nil {
		provider = NewLedgerMirrorReportProvider(pool)
	}
	if cfg.Interval <= 0 {
		cfg.Interval = 5 * time.Minute
	}
	if cfg.Lookback <= 0 {
		cfg.Lookback = 24 * time.Hour
	}
	if strings.TrimSpace(cfg.SourceName) == "" {
		cfg.SourceName = "settlement_rail_periodic"
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	if cfg.Clock == nil {
		cfg.Clock = func() time.Time { return time.Now().UTC() }
	}
	return &Runner{
		pool:     pool,
		provider: provider,
		cfg:      cfg,
	}
}

// RunPeriodic executes periodic reconciliation across all active tenants until ctx is canceled.
func (r *Runner) RunPeriodic(ctx context.Context) {
	r.cfg.Logger.Info("reconciliation_runner_started",
		slog.Duration("interval", r.cfg.Interval),
		slog.Duration("lookback", r.cfg.Lookback),
	)
	ticker := time.NewTicker(r.cfg.Interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			r.cfg.Logger.Info("reconciliation_runner_stopped")
			return
		case <-ticker.C:
			if err := r.RunPeriodicCycle(ctx); err != nil && !errors.Is(err, context.Canceled) {
				r.cfg.Logger.Error("reconciliation_periodic_cycle_error",
					slog.String("error", observability.SanitizeError(err)),
				)
			}
		}
	}
}

// RunPeriodicCycle runs reconciliation once for every active tenant's default currency.
func (r *Runner) RunPeriodicCycle(ctx context.Context) error {
	rows, err := r.pool.Query(ctx, `
		SELECT id, default_currency FROM tenants WHERE status = 'active' ORDER BY id ASC
	`)
	if err != nil {
		return fmt.Errorf("list active tenants for reconciliation: %w", err)
	}
	defer rows.Close()

	type tenantTarget struct {
		id       string
		currency string
	}
	var targets []tenantTarget
	for rows.Next() {
		var t tenantTarget
		if err := rows.Scan(&t.id, &t.currency); err != nil {
			return fmt.Errorf("scan tenant target: %w", err)
		}
		targets = append(targets, tenantTarget{
			id:       strings.ToLower(t.id),
			currency: strings.TrimSpace(t.currency),
		})
	}
	if err := rows.Err(); err != nil {
		return fmt.Errorf("iterate tenant targets: %w", err)
	}

	now := r.cfg.Clock().UTC()
	start := now.Add(-r.cfg.Lookback)
	for _, t := range targets {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if _, err := r.Run(ctx, RunRequest{
			TenantID:    t.id,
			SourceName:  r.cfg.SourceName,
			Currency:    t.currency,
			PeriodStart: start,
			PeriodEnd:   now,
		}); err != nil {
			r.cfg.Logger.Error("reconciliation_tenant_run_failed",
				slog.String("tenant_id", t.id),
				slog.String("currency", t.currency),
				slog.String("error", observability.SanitizeError(err)),
			)
		}
	}
	return nil
}

// Run executes a single reconciliation run, persists results to reconciliation_runs,
// emits transactional outbox alerts on mismatch/failure, and records metrics/logs.
func (r *Runner) Run(ctx context.Context, req RunRequest) (RunReport, error) {
	started := time.Now()
	norm, err := validateRunRequest(req)
	if err != nil {
		return RunReport{}, err
	}

	var tenantExists bool
	if err := r.pool.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM tenants WHERE id = $1)`, norm.TenantID).Scan(&tenantExists); err != nil {
		return RunReport{}, fmt.Errorf("check tenant exists: %w", err)
	}
	if !tenantExists {
		return RunReport{}, fmt.Errorf("%w: tenant %s not found", ledger.ErrNotFound, norm.TenantID)
	}

	// 1. Create initial 'running' row in reconciliation_runs.
	var runID string
	var startedAt, createdAt time.Time
	if err := r.pool.QueryRow(ctx, `
		INSERT INTO reconciliation_runs (
			tenant_id, source_name, currency, period_start, period_end, status
		)
		VALUES ($1, $2, $3, $4, $5, 'running')
		RETURNING id, started_at, created_at
	`, norm.TenantID, norm.SourceName, norm.Currency, norm.PeriodStart, norm.PeriodEnd).Scan(&runID, &startedAt, &createdAt); err != nil {
		return RunReport{}, fmt.Errorf("create reconciliation_run: %w", err)
	}

	// 2. Run internal ledger double-entry & materialized balance self-audit.
	auditDiscrepancies, auditedAccounts, err := auditLedgerIntegrity(ctx, r.pool, norm.TenantID, norm.Currency)
	if err != nil {
		report, _ := r.failRun(ctx, runID, norm, startedAt, createdAt, err)
		return report, err
	}

	// 3. Load settled payout ledger items for the window.
	ledgerItems, err := loadSettledLedgerItems(ctx, r.pool, norm.TenantID, norm.Currency, norm.PeriodStart, norm.PeriodEnd)
	if err != nil {
		report, _ := r.failRun(ctx, runID, norm, startedAt, createdAt, err)
		return report, err
	}

	// 4. Resolve external settlement items (inline or via ReportProvider).
	extItems := norm.ExternalItems
	if extItems == nil {
		extItems, err = r.provider.FetchReport(ctx, norm.TenantID, norm.SourceName, norm.Currency, norm.PeriodStart, norm.PeriodEnd)
		if err != nil {
			report, _ := r.failRun(ctx, runID, norm, startedAt, createdAt, fmt.Errorf("fetch external report: %w", err))
			return report, err
		}
	}

	// 5. Compare deterministically and combine with internal audit findings.
	cmp := CompareSettlements(norm.Currency, ledgerItems, extItems)
	allDiscrepancies := make([]Discrepancy, 0, len(auditDiscrepancies)+len(cmp.Discrepancies))
	allDiscrepancies = append(allDiscrepancies, auditDiscrepancies...)
	allDiscrepancies = append(allDiscrepancies, cmp.Discrepancies...)

	status := "matched"
	if len(allDiscrepancies) > 0 || cmp.VarianceMinor != 0 {
		status = "mismatch"
	}

	checkedCount := cmp.CheckedCount + auditedAccounts
	mismatchCount := len(allDiscrepancies)

	discBytes, err := json.Marshal(allDiscrepancies)
	if err != nil {
		return RunReport{}, fmt.Errorf("marshal discrepancies: %w", err)
	}

	// 6. Atomically finalize reconciliation_runs and emit outbox mismatch alert if mismatched.
	completedAt := r.cfg.Clock().UTC()
	tx, err := r.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return RunReport{}, fmt.Errorf("begin finalize reconciliation tx: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	if _, err := tx.Exec(ctx, `
		UPDATE reconciliation_runs
		SET status               = $1,
		    ledger_total_minor   = $2,
		    external_total_minor = $3,
		    variance_minor       = $4,
		    checked_count        = $5,
		    mismatch_count       = $6,
		    discrepancies        = $7::jsonb,
		    completed_at         = $8
		WHERE id = $9
	`, status, cmp.LedgerTotalMinor, cmp.ExternalTotalMinor, cmp.VarianceMinor,
		checkedCount, mismatchCount, string(discBytes), completedAt, runID); err != nil {
		return RunReport{}, fmt.Errorf("finalize reconciliation_run: %w", err)
	}

	var alertOutboxID string
	if status == "mismatch" {
		alertPayload, err := json.Marshal(map[string]any{
			"reconciliation_run_id": runID,
			"tenant_id":             norm.TenantID,
			"source_name":           norm.SourceName,
			"currency":              norm.Currency,
			"period_start":          norm.PeriodStart,
			"period_end":            norm.PeriodEnd,
			"ledger_total_minor":    cmp.LedgerTotalMinor,
			"external_total_minor":  cmp.ExternalTotalMinor,
			"variance_minor":        cmp.VarianceMinor,
			"mismatch_count":        mismatchCount,
			"discrepancies":         allDiscrepancies,
		})
		if err != nil {
			return RunReport{}, fmt.Errorf("marshal reconciliation alert payload: %w", err)
		}
		if err := tx.QueryRow(ctx, `
			INSERT INTO outbox_events (tenant_id, aggregate_type, aggregate_id, event_type, payload)
			VALUES ($1, 'reconciliation_run', $2, 'reconciliation.mismatch_detected', $3::jsonb)
			RETURNING id
		`, norm.TenantID, runID, string(alertPayload)).Scan(&alertOutboxID); err != nil {
			return RunReport{}, fmt.Errorf("insert reconciliation mismatch outbox alert: %w", err)
		}
	}

	if err := tx.Commit(ctx); err != nil {
		return RunReport{}, fmt.Errorf("commit reconciliation_run: %w", err)
	}

	report := RunReport{
		ID:                 runID,
		TenantID:           norm.TenantID,
		SourceName:         norm.SourceName,
		Currency:           norm.Currency,
		PeriodStart:        norm.PeriodStart,
		PeriodEnd:          norm.PeriodEnd,
		Status:             status,
		LedgerTotalMinor:   cmp.LedgerTotalMinor,
		ExternalTotalMinor: cmp.ExternalTotalMinor,
		VarianceMinor:      cmp.VarianceMinor,
		CheckedCount:       checkedCount,
		MismatchCount:      mismatchCount,
		Discrepancies:      allDiscrepancies,
		AlertOutboxEventID: alertOutboxID,
		StartedAt:          startedAt.UTC(),
		CompletedAt:        &completedAt,
		CreatedAt:          createdAt.UTC(),
	}

	r.cfg.Metrics.RecordReconciliationRun(status, mismatchCount, cmp.VarianceMinor)

	if status == "mismatch" {
		r.cfg.Logger.Warn("reconciliation_mismatch_alert",
			slog.String("run_id", report.ID),
			slog.String("tenant_id", report.TenantID),
			slog.String("source_name", report.SourceName),
			slog.String("currency", report.Currency),
			slog.Int64("ledger_total_minor", report.LedgerTotalMinor),
			slog.Int64("external_total_minor", report.ExternalTotalMinor),
			slog.Int64("variance_minor", report.VarianceMinor),
			slog.Int("mismatch_count", report.MismatchCount),
			slog.String("alert_outbox_event_id", report.AlertOutboxEventID),
			slog.Duration("duration", time.Since(started)),
		)
		if r.cfg.AlertSink != nil {
			if sinkErr := r.cfg.AlertSink.NotifyAlert(ctx, report); sinkErr != nil {
				r.cfg.Logger.Error("reconciliation_alert_sink_failed",
					slog.String("run_id", report.ID),
					slog.String("error", observability.SanitizeError(sinkErr)),
				)
			}
		}
	} else {
		r.cfg.Logger.Info("reconciliation_run_matched",
			slog.String("run_id", report.ID),
			slog.String("tenant_id", report.TenantID),
			slog.String("source_name", report.SourceName),
			slog.String("currency", report.Currency),
			slog.Int64("ledger_total_minor", report.LedgerTotalMinor),
			slog.Int("checked_count", report.CheckedCount),
			slog.Duration("duration", time.Since(started)),
		)
	}

	return report, nil
}

func (r *Runner) failRun(
	ctx context.Context,
	runID string,
	req RunRequest,
	startedAt, createdAt time.Time,
	cause error,
) (RunReport, error) {
	safeErr := observability.SanitizeError(cause)
	completedAt := r.cfg.Clock().UTC()

	tx, err := r.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return RunReport{}, err
	}
	defer func() { _ = tx.Rollback(ctx) }()

	if _, err := tx.Exec(ctx, `
		UPDATE reconciliation_runs
		SET status        = 'failed',
		    error_message = $1,
		    completed_at  = $2
		WHERE id = $3
	`, safeErr, completedAt, runID); err != nil {
		return RunReport{}, err
	}

	alertPayload, _ := json.Marshal(map[string]any{
		"reconciliation_run_id": runID,
		"tenant_id":             req.TenantID,
		"source_name":           req.SourceName,
		"currency":              req.Currency,
		"error_message":         safeErr,
	})
	var alertOutboxID string
	_ = tx.QueryRow(ctx, `
		INSERT INTO outbox_events (tenant_id, aggregate_type, aggregate_id, event_type, payload)
		VALUES ($1, 'reconciliation_run', $2, 'reconciliation.run_failed', $3::jsonb)
		RETURNING id
	`, req.TenantID, runID, string(alertPayload)).Scan(&alertOutboxID)

	_ = tx.Commit(ctx)

	report := RunReport{
		ID:                 runID,
		TenantID:           req.TenantID,
		SourceName:         req.SourceName,
		Currency:           req.Currency,
		PeriodStart:        req.PeriodStart,
		PeriodEnd:          req.PeriodEnd,
		Status:             "failed",
		Discrepancies:      []Discrepancy{},
		ErrorMessage:       &safeErr,
		AlertOutboxEventID: alertOutboxID,
		StartedAt:          startedAt.UTC(),
		CompletedAt:        &completedAt,
		CreatedAt:          createdAt.UTC(),
	}

	r.cfg.Metrics.RecordReconciliationRun("failed", 0, 0)
	r.cfg.Logger.Error("reconciliation_run_failed",
		slog.String("run_id", runID),
		slog.String("tenant_id", req.TenantID),
		slog.String("source_name", req.SourceName),
		slog.String("error", safeErr),
	)
	if r.cfg.AlertSink != nil {
		_ = r.cfg.AlertSink.NotifyAlert(ctx, report)
	}
	return report, nil
}

// GetRun retrieves a single tenant-scoped reconciliation run report.
func (r *Runner) GetRun(ctx context.Context, tenantID, runID string) (RunReport, error) {
	normTenant := strings.ToLower(strings.TrimSpace(tenantID))
	normRun := strings.ToLower(strings.TrimSpace(runID))
	if !uuidPattern.MatchString(normTenant) {
		return RunReport{}, fmt.Errorf("%w: tenant_id must be a valid UUID", ledger.ErrInvalidRequest)
	}
	if !uuidPattern.MatchString(normRun) {
		return RunReport{}, fmt.Errorf("%w: run_id must be a valid UUID", ledger.ErrInvalidRequest)
	}

	row := r.pool.QueryRow(ctx, `
		SELECT id, tenant_id, source_name, currency, period_start, period_end,
		       status, ledger_total_minor, external_total_minor, variance_minor,
		       checked_count, mismatch_count, discrepancies, error_message,
		       started_at, completed_at, created_at
		FROM reconciliation_runs
		WHERE tenant_id = $1 AND id = $2
	`, normTenant, normRun)

	rep, err := scanRunReport(row)
	if errors.Is(err, pgx.ErrNoRows) {
		return RunReport{}, fmt.Errorf("%w: reconciliation run %s not found", ledger.ErrNotFound, normRun)
	}
	if err != nil {
		return RunReport{}, fmt.Errorf("get reconciliation run: %w", err)
	}
	return rep, nil
}

// ListRuns returns paginated reconciliation runs for a tenant.
func (r *Runner) ListRuns(ctx context.Context, filter ListRunsFilter) (ListRunsResponse, error) {
	normTenant := strings.ToLower(strings.TrimSpace(filter.TenantID))
	if !uuidPattern.MatchString(normTenant) {
		return ListRunsResponse{}, fmt.Errorf("%w: tenant_id must be a valid UUID", ledger.ErrInvalidRequest)
	}
	status := strings.TrimSpace(filter.Status)
	if status != "" && status != "running" && status != "matched" && status != "mismatch" && status != "failed" {
		return ListRunsResponse{}, fmt.Errorf("%w: invalid reconciliation status %q", ledger.ErrInvalidRequest, status)
	}
	limit, offset, err := normalizeLimitOffset(filter.Limit, filter.Offset)
	if err != nil {
		return ListRunsResponse{}, err
	}

	var exists bool
	if err := r.pool.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM tenants WHERE id = $1)`, normTenant).Scan(&exists); err != nil {
		return ListRunsResponse{}, fmt.Errorf("check tenant: %w", err)
	}
	if !exists {
		return ListRunsResponse{}, fmt.Errorf("%w: tenant %s not found", ledger.ErrNotFound, normTenant)
	}

	var totalCount int
	if err := r.pool.QueryRow(ctx, `
		SELECT COUNT(*) FROM reconciliation_runs
		WHERE tenant_id = $1 AND ($2 = '' OR status = $2)
	`, normTenant, status).Scan(&totalCount); err != nil {
		return ListRunsResponse{}, fmt.Errorf("count reconciliation_runs: %w", err)
	}

	rows, err := r.pool.Query(ctx, `
		SELECT id, tenant_id, source_name, currency, period_start, period_end,
		       status, ledger_total_minor, external_total_minor, variance_minor,
		       checked_count, mismatch_count, discrepancies, error_message,
		       started_at, completed_at, created_at
		FROM reconciliation_runs
		WHERE tenant_id = $1 AND ($2 = '' OR status = $2)
		ORDER BY created_at DESC, id DESC
		LIMIT $3 OFFSET $4
	`, normTenant, status, limit, offset)
	if err != nil {
		return ListRunsResponse{}, fmt.Errorf("list reconciliation_runs: %w", err)
	}
	defer rows.Close()

	runs := make([]RunReport, 0)
	for rows.Next() {
		rep, err := scanRunReport(rows)
		if err != nil {
			return ListRunsResponse{}, err
		}
		runs = append(runs, rep)
	}
	if err := rows.Err(); err != nil {
		return ListRunsResponse{}, fmt.Errorf("iterate reconciliation_runs: %w", err)
	}

	return ListRunsResponse{
		TenantID:   normTenant,
		TotalCount: totalCount,
		Limit:      limit,
		Offset:     offset,
		HasMore:    offset+len(runs) < totalCount,
		Runs:       runs,
	}, nil
}

// ListAlerts returns mismatch and failed reconciliation runs as structured operational alerts.
func (r *Runner) ListAlerts(ctx context.Context, tenantID string, limit, offset int) (ListAlertsResponse, error) {
	normTenant := strings.ToLower(strings.TrimSpace(tenantID))
	if !uuidPattern.MatchString(normTenant) {
		return ListAlertsResponse{}, fmt.Errorf("%w: tenant_id must be a valid UUID", ledger.ErrInvalidRequest)
	}
	lim, off, err := normalizeLimitOffset(limit, offset)
	if err != nil {
		return ListAlertsResponse{}, err
	}

	var exists bool
	if err := r.pool.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM tenants WHERE id = $1)`, normTenant).Scan(&exists); err != nil {
		return ListAlertsResponse{}, fmt.Errorf("check tenant: %w", err)
	}
	if !exists {
		return ListAlertsResponse{}, fmt.Errorf("%w: tenant %s not found", ledger.ErrNotFound, normTenant)
	}

	var totalCount int
	if err := r.pool.QueryRow(ctx, `
		SELECT COUNT(*) FROM reconciliation_runs
		WHERE tenant_id = $1 AND status IN ('mismatch', 'failed')
	`, normTenant).Scan(&totalCount); err != nil {
		return ListAlertsResponse{}, fmt.Errorf("count reconciliation alerts: %w", err)
	}

	rows, err := r.pool.Query(ctx, `
		SELECT id, tenant_id, source_name, currency, period_start, period_end,
		       status, ledger_total_minor, external_total_minor, variance_minor,
		       checked_count, mismatch_count, discrepancies, error_message,
		       started_at, completed_at, created_at
		FROM reconciliation_runs
		WHERE tenant_id = $1 AND status IN ('mismatch', 'failed')
		ORDER BY created_at DESC, id DESC
		LIMIT $2 OFFSET $3
	`, normTenant, lim, off)
	if err != nil {
		return ListAlertsResponse{}, fmt.Errorf("list reconciliation alerts: %w", err)
	}
	defer rows.Close()

	alerts := make([]AlertView, 0)
	for rows.Next() {
		rep, err := scanRunReport(rows)
		if err != nil {
			return ListAlertsResponse{}, err
		}
		detectedAt := rep.CreatedAt
		if rep.CompletedAt != nil {
			detectedAt = *rep.CompletedAt
		}
		alerts = append(alerts, AlertView{
			RunID:              rep.ID,
			TenantID:           rep.TenantID,
			SourceName:         rep.SourceName,
			Currency:           rep.Currency,
			Status:             rep.Status,
			Severity:           computeAlertSeverity(rep),
			LedgerTotalMinor:   rep.LedgerTotalMinor,
			ExternalTotalMinor: rep.ExternalTotalMinor,
			VarianceMinor:      rep.VarianceMinor,
			MismatchCount:      rep.MismatchCount,
			Discrepancies:      rep.Discrepancies,
			ErrorMessage:       rep.ErrorMessage,
			PeriodStart:        rep.PeriodStart,
			PeriodEnd:          rep.PeriodEnd,
			DetectedAt:         detectedAt,
		})
	}
	if err := rows.Err(); err != nil {
		return ListAlertsResponse{}, fmt.Errorf("iterate reconciliation alerts: %w", err)
	}

	return ListAlertsResponse{
		TenantID:   normTenant,
		TotalCount: totalCount,
		Limit:      lim,
		Offset:     off,
		HasMore:    off+len(alerts) < totalCount,
		Alerts:     alerts,
	}, nil
}

func auditLedgerIntegrity(ctx context.Context, pool *pgxpool.Pool, tenantID, currency string) ([]Discrepancy, int, error) {
	discrepancies := make([]Discrepancy, 0)

	var totalDebits, totalCredits int64
	if err := pool.QueryRow(ctx, `
		SELECT
			COALESCE(SUM(CASE WHEN direction = 'debit'  THEN amount_minor ELSE 0 END), 0),
			COALESCE(SUM(CASE WHEN direction = 'credit' THEN amount_minor ELSE 0 END), 0)
		FROM postings
		WHERE tenant_id = $1 AND currency = $2
	`, tenantID, currency).Scan(&totalDebits, &totalCredits); err != nil {
		return nil, 0, fmt.Errorf("audit double-entry zero-sum: %w", err)
	}
	if totalDebits != totalCredits {
		discrepancies = append(discrepancies, Discrepancy{
			Type:              "ledger_zero_sum_drift",
			Severity:          "critical",
			LedgerAmountMinor: totalDebits - totalCredits,
			VarianceMinor:     totalDebits - totalCredits,
			Message:           fmt.Sprintf("internal double-entry drift for %s: debits=%d credits=%d", currency, totalDebits, totalCredits),
		})
	}

	rows, err := pool.Query(ctx, `
		SELECT
			a.id, a.code, a.account_type, a.balance_minor,
			COALESCE(SUM(CASE WHEN p.direction = 'debit'  THEN p.amount_minor ELSE 0 END), 0),
			COALESCE(SUM(CASE WHEN p.direction = 'credit' THEN p.amount_minor ELSE 0 END), 0)
		FROM accounts a
		LEFT JOIN postings p ON p.account_id = a.id
		WHERE a.tenant_id = $1 AND a.currency = $2
		GROUP BY a.id
		ORDER BY a.code ASC
	`, tenantID, currency)
	if err != nil {
		return nil, 0, fmt.Errorf("audit account balances: %w", err)
	}
	defer rows.Close()

	auditedAccounts := 0
	for rows.Next() {
		var id, code, acctType string
		var bal, deb, cred int64
		if err := rows.Scan(&id, &code, &acctType, &bal, &deb, &cred); err != nil {
			return nil, 0, fmt.Errorf("scan account audit row: %w", err)
		}
		auditedAccounts++
		expected := cred - deb
		if acctType == "asset" || acctType == "expense" {
			expected = deb - cred
		}
		if bal != expected {
			discrepancies = append(discrepancies, Discrepancy{
				Type:              "account_balance_drift",
				Severity:          "critical",
				AccountID:         id,
				AccountCode:       code,
				LedgerAmountMinor: bal,
				VarianceMinor:     bal - expected,
				Message:           fmt.Sprintf("materialized balance drift on %s: stored=%d postings_derived=%d", code, bal, expected),
			})
		}
	}
	if err := rows.Err(); err != nil {
		return nil, 0, fmt.Errorf("iterate account audit rows: %w", err)
	}
	return discrepancies, auditedAccounts, nil
}

func loadSettledLedgerItems(
	ctx context.Context,
	pool *pgxpool.Pool,
	tenantID, currency string,
	periodStart, periodEnd time.Time,
) ([]LedgerSettlementItem, error) {
	rows, err := pool.Query(ctx, `
		SELECT
			COALESCE(NULLIF(pbi.external_payout_id, ''), pb.batch_reference || ':' || pbi.account_id::text) AS external_ref,
			pb.id,
			pb.batch_reference,
			pbi.account_id,
			a.code,
			COALESCE(pb.journal_entry_id::text, ''),
			pbi.amount_minor,
			pbi.currency,
			pb.settled_at
		FROM payout_batch_items pbi
		JOIN payout_batches pb ON pb.id = pbi.payout_batch_id
		JOIN accounts a ON a.id = pbi.account_id
		WHERE pb.tenant_id = $1
		  AND pb.currency = $2
		  AND pb.status = 'settled'
		  AND pbi.status = 'settled'
		  AND pb.settled_at >= $3
		  AND pb.settled_at < $4
		ORDER BY external_ref ASC
	`, tenantID, currency, periodStart, periodEnd)
	if err != nil {
		return nil, fmt.Errorf("load settled payout ledger items: %w", err)
	}
	defer rows.Close()

	items := make([]LedgerSettlementItem, 0)
	for rows.Next() {
		var it LedgerSettlementItem
		if err := rows.Scan(
			&it.ExternalRef, &it.BatchID, &it.BatchReference,
			&it.AccountID, &it.AccountCode, &it.JournalEntryID,
			&it.AmountMinor, &it.Currency, &it.SettledAt,
		); err != nil {
			return nil, fmt.Errorf("scan settled ledger item: %w", err)
		}
		it.Currency = strings.TrimSpace(it.Currency)
		it.SettledAt = it.SettledAt.UTC()
		items = append(items, it)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate settled ledger items: %w", err)
	}
	return items, nil
}

func validateRunRequest(req RunRequest) (RunRequest, error) {
	req.TenantID = strings.ToLower(strings.TrimSpace(req.TenantID))
	req.SourceName = strings.TrimSpace(req.SourceName)
	req.Currency = strings.TrimSpace(req.Currency)
	req.PeriodStart = req.PeriodStart.UTC()
	req.PeriodEnd = req.PeriodEnd.UTC()

	if !uuidPattern.MatchString(req.TenantID) {
		return RunRequest{}, fmt.Errorf("%w: tenant_id must be a valid UUID", ledger.ErrInvalidRequest)
	}
	if req.SourceName == "" {
		return RunRequest{}, fmt.Errorf("%w: source_name is required", ledger.ErrInvalidRequest)
	}
	if !currencyPattern.MatchString(req.Currency) {
		return RunRequest{}, fmt.Errorf("%w: currency must be a 3-letter uppercase ISO-4217 code", ledger.ErrInvalidRequest)
	}
	if req.PeriodStart.IsZero() || req.PeriodEnd.IsZero() || !req.PeriodEnd.After(req.PeriodStart) {
		return RunRequest{}, fmt.Errorf("%w: period_end must be strictly after period_start", ledger.ErrInvalidRequest)
	}
	for i, it := range req.ExternalItems {
		if it.AmountMinor <= 0 {
			return RunRequest{}, fmt.Errorf("%w: external_items[%d].amount_minor must be > 0", ledger.ErrInvalidRequest, i)
		}
	}
	return req, nil
}

func computeAlertSeverity(rep RunReport) string {
	if rep.Status == "failed" {
		return "critical"
	}
	for _, d := range rep.Discrepancies {
		if d.Severity == "critical" {
			return "critical"
		}
	}
	if rep.VarianceMinor != 0 {
		return "high"
	}
	return "medium"
}

type rowScanner interface {
	Scan(dest ...any) error
}

func scanRunReport(s rowScanner) (RunReport, error) {
	var rep RunReport
	var discRaw []byte
	if err := s.Scan(
		&rep.ID, &rep.TenantID, &rep.SourceName, &rep.Currency,
		&rep.PeriodStart, &rep.PeriodEnd, &rep.Status,
		&rep.LedgerTotalMinor, &rep.ExternalTotalMinor, &rep.VarianceMinor,
		&rep.CheckedCount, &rep.MismatchCount, &discRaw, &rep.ErrorMessage,
		&rep.StartedAt, &rep.CompletedAt, &rep.CreatedAt,
	); err != nil {
		return RunReport{}, err
	}
	rep.Currency = strings.TrimSpace(rep.Currency)
	rep.PeriodStart = rep.PeriodStart.UTC()
	rep.PeriodEnd = rep.PeriodEnd.UTC()
	rep.StartedAt = rep.StartedAt.UTC()
	rep.CreatedAt = rep.CreatedAt.UTC()
	if rep.CompletedAt != nil {
		t := rep.CompletedAt.UTC()
		rep.CompletedAt = &t
	}
	rep.Discrepancies = []Discrepancy{}
	if len(discRaw) > 0 {
		if err := json.Unmarshal(discRaw, &rep.Discrepancies); err != nil {
			return RunReport{}, fmt.Errorf("decode discrepancies: %w", err)
		}
	}
	return rep, nil
}

func normalizeLimitOffset(limit, offset int) (int, int, error) {
	if limit < 0 || limit > maxListLimit {
		return 0, 0, fmt.Errorf("%w: limit must be between 1 and %d", ledger.ErrInvalidRequest, maxListLimit)
	}
	if limit == 0 {
		limit = defaultListLimit
	}
	if offset < 0 {
		return 0, 0, fmt.Errorf("%w: offset must be >= 0", ledger.ErrInvalidRequest)
	}
	return limit, offset, nil
}
