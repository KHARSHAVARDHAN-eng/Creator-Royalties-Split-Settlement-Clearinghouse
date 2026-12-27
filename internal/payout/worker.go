package payout

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/KHARSHAVARDHAN-eng/Creator-Royalties-Split-Settlement-Clearinghouse/internal/ledger"
	"github.com/KHARSHAVARDHAN-eng/Creator-Royalties-Split-Settlement-Clearinghouse/internal/observability"
	"github.com/KHARSHAVARDHAN-eng/Creator-Royalties-Split-Settlement-Clearinghouse/internal/outbox"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// TransferItem describes one payee transfer sent to an external settlement rail.
type TransferItem struct {
	ItemID      string
	AccountID   string
	AmountMinor int64
	Currency    string
}

// TransferRequest is sent to an external PayoutProvider; BatchID serves as provider idempotency key.
type TransferRequest struct {
	BatchID        string
	BatchReference string
	TenantID       string
	Currency       string
	TotalMinor     int64
	Items          []TransferItem
}

// TransferResult holds provider confirmation IDs returned after executing a payout batch.
type TransferResult struct {
	ProviderBatchID string
	ItemRefs        map[string]string // account_id -> external_payout_id
}

// Provider represents an external payment rail (ACH, Stripe Connect, Wise, etc.).
// Implementations MUST be idempotent on req.BatchID so crash-recovered workers never double-pay.
type Provider interface {
	ExecuteBatch(ctx context.Context, req TransferRequest) (TransferResult, error)
}

// SimulatedProvider is a thread-safe, deterministic, idempotent payment rail simulator
// for local development and integration/crash-recovery testing.
type SimulatedProvider struct {
	mu           sync.Mutex
	executed     map[string]TransferResult
	uniqueExecs  atomic.Int64
	totalCalls   atomic.Int64
}

// NewSimulatedProvider constructs a SimulatedProvider.
func NewSimulatedProvider() *SimulatedProvider {
	return &SimulatedProvider{
		executed: make(map[string]TransferResult),
	}
}

// ExecuteBatch simulates idempotent payout execution keyed by req.BatchID.
func (p *SimulatedProvider) ExecuteBatch(_ context.Context, req TransferRequest) (TransferResult, error) {
	p.totalCalls.Add(1)
	p.mu.Lock()
	defer p.mu.Unlock()

	if cached, ok := p.executed[req.BatchID]; ok {
		return cached, nil
	}

	p.uniqueExecs.Add(1)
	itemRefs := make(map[string]string, len(req.Items))
	for _, it := range req.Items {
		itemRefs[it.AccountID] = fmt.Sprintf("sim_payout_%s_%s", req.BatchID[:8], it.AccountID)
	}
	res := TransferResult{
		ProviderBatchID: fmt.Sprintf("sim_batch_%s", req.BatchID[:8]),
		ItemRefs:        itemRefs,
	}
	p.executed[req.BatchID] = res
	return res, nil
}

// UniqueExecutions returns how many distinct batches actually executed on the simulated rail.
func (p *SimulatedProvider) UniqueExecutions() int64 { return p.uniqueExecs.Load() }

// TotalCalls returns total provider RPC invocations (including idempotent replays).
func (p *SimulatedProvider) TotalCalls() int64 { return p.totalCalls.Load() }

// WorkerConfig configures the payout settlement background worker.
type WorkerConfig struct {
	WorkerID      string
	TenantID      string // optional: empty processes all tenants; set in tests for tenant isolation
	BatchSize     int
	PollInterval  time.Duration
	LeaseDuration time.Duration
	BaseBackoff   time.Duration
	MaxBackoff    time.Duration
	Logger        *slog.Logger
	Metrics       *observability.Metrics
	Clock         func() time.Time
}

// WorkerStats summarizes one ProcessOnce cycle.
type WorkerStats struct {
	Claimed   int
	Settled   int
	Retried   int
	Failed    int
	LeaseLost int
	Errors    int
}

// ClaimedBatch represents a payout batch whose lease is held by a worker.
type ClaimedBatch struct {
	ID                  string
	TenantID            string
	BatchReference      string
	Currency            string
	SettlementAccountID string
	TotalAmountMinor    int64
	IdempotencyKey      string
	Attempt             int
	MaxAttempts         int
	Items               []TransferItem
}

// Worker claims pending/expired payout batches via SKIP LOCKED, executes transfers via Provider
// outside DB transactions, and atomically posts balanced double-entry payout_batch journal entries.
type Worker struct {
	pool     *pgxpool.Pool
	provider Provider
	service  *Service
	cfg      WorkerConfig
}

// NewWorker constructs a configured payout settlement Worker.
func NewWorker(pool *pgxpool.Pool, provider Provider, cfg WorkerConfig) *Worker {
	if strings.TrimSpace(cfg.WorkerID) == "" {
		cfg.WorkerID = "payout-worker-" + randHex(6)
	}
	if cfg.BatchSize <= 0 {
		cfg.BatchSize = 10
	}
	if cfg.PollInterval <= 0 {
		cfg.PollInterval = 1 * time.Second
	}
	if cfg.LeaseDuration <= 0 {
		cfg.LeaseDuration = 30 * time.Second
	}
	if cfg.BaseBackoff <= 0 {
		cfg.BaseBackoff = 1 * time.Second
	}
	if cfg.MaxBackoff <= 0 {
		cfg.MaxBackoff = 60 * time.Second
	}
	if cfg.MaxBackoff < cfg.BaseBackoff {
		cfg.MaxBackoff = cfg.BaseBackoff
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	if cfg.Clock == nil {
		cfg.Clock = func() time.Time { return time.Now().UTC() }
	}

	return &Worker{
		pool:     pool,
		provider: provider,
		service:  NewService(pool),
		cfg:      cfg,
	}
}

// WorkerID returns this worker's fencing identity.
func (w *Worker) WorkerID() string {
	return w.cfg.WorkerID
}

// Run polls and settles payout batches until ctx is canceled.
func (w *Worker) Run(ctx context.Context) {
	w.cfg.Logger.Info("payout_worker_started",
		slog.String("worker_id", w.cfg.WorkerID),
		slog.Duration("poll_interval", w.cfg.PollInterval),
		slog.Duration("lease_duration", w.cfg.LeaseDuration),
	)
	ticker := time.NewTicker(w.cfg.PollInterval)
	defer ticker.Stop()

	for {
		stats, err := w.ProcessOnce(ctx)
		if err != nil && !errors.Is(err, context.Canceled) && !errors.Is(err, context.DeadlineExceeded) {
			w.cfg.Logger.Error("payout_worker_cycle_error",
				slog.String("worker_id", w.cfg.WorkerID),
				slog.String("error", err.Error()),
			)
		} else if stats.Claimed > 0 {
			w.cfg.Logger.Info("payout_worker_cycle",
				slog.String("worker_id", w.cfg.WorkerID),
				slog.Int("claimed", stats.Claimed),
				slog.Int("settled", stats.Settled),
				slog.Int("retried", stats.Retried),
				slog.Int("failed", stats.Failed),
			)
		}

		if stats.Claimed >= w.cfg.BatchSize && ctx.Err() == nil {
			continue
		}

		select {
		case <-ctx.Done():
			w.cfg.Logger.Info("payout_worker_stopped", slog.String("worker_id", w.cfg.WorkerID))
			return
		case <-ticker.C:
		}
	}
}

// ProcessOnce claims up to BatchSize eligible payout batches and settles each one.
func (w *Worker) ProcessOnce(ctx context.Context) (WorkerStats, error) {
	var stats WorkerStats
	if w.provider == nil {
		return stats, fmt.Errorf("payout provider is nil")
	}

	batches, err := w.ClaimBatches(ctx)
	if err != nil {
		return stats, err
	}
	stats.Claimed = len(batches)

	for _, b := range batches {
		w.executeAndFinalize(ctx, b, &stats)
	}
	return stats, nil
}

// SettleBatchByID claims a specific tenant payout batch (honoring active leases and fencing)
// and executes settlement immediately. Safe to call concurrently with background workers.
func (w *Worker) SettleBatchByID(ctx context.Context, tenantID, batchID string) (BatchView, error) {
	normTenant := strings.ToLower(strings.TrimSpace(tenantID))
	normBatch := strings.ToLower(strings.TrimSpace(batchID))
	if !uuidPattern.MatchString(normTenant) {
		return BatchView{}, fmt.Errorf("%w: tenant_id must be a valid UUID", ledger.ErrInvalidRequest)
	}
	if !uuidPattern.MatchString(normBatch) {
		return BatchView{}, fmt.Errorf("%w: batch_id must be a valid UUID", ledger.ErrInvalidRequest)
	}
	if w.provider == nil {
		return BatchView{}, fmt.Errorf("payout provider is nil")
	}

	claimed, alreadySettled, err := w.claimSingleBatch(ctx, normTenant, normBatch)
	if err != nil {
		return BatchView{}, err
	}
	if alreadySettled {
		return w.service.GetBatch(ctx, normTenant, normBatch)
	}

	res, provErr := w.provider.ExecuteBatch(ctx, TransferRequest{
		BatchID:        claimed.ID,
		BatchReference: claimed.BatchReference,
		TenantID:       claimed.TenantID,
		Currency:       claimed.Currency,
		TotalMinor:     claimed.TotalAmountMinor,
		Items:          claimed.Items,
	})
	if provErr != nil {
		_, _ = w.MarkProviderFailure(ctx, claimed, provErr)
		return BatchView{}, fmt.Errorf("payout provider failed: %w", provErr)
	}

	if err := w.CommitSettlement(ctx, claimed, res); err != nil {
		return BatchView{}, err
	}
	w.cfg.Metrics.RecordPayoutSettled(claimed.TotalAmountMinor)
	return w.service.GetBatch(ctx, normTenant, normBatch)
}

func (w *Worker) executeAndFinalize(ctx context.Context, b ClaimedBatch, stats *WorkerStats) {
	res, provErr := w.provider.ExecuteBatch(ctx, TransferRequest{
		BatchID:        b.ID,
		BatchReference: b.BatchReference,
		TenantID:       b.TenantID,
		Currency:       b.Currency,
		TotalMinor:     b.TotalAmountMinor,
		Items:          b.Items,
	})
	if provErr != nil {
		failedPermanently, err := w.MarkProviderFailure(ctx, b, provErr)
		if err != nil {
			if errors.Is(err, ErrBatchLeaseLost) {
				stats.LeaseLost++
				w.cfg.Metrics.RecordPayoutLeaseLost()
			} else {
				stats.Errors++
			}
			return
		}
		if failedPermanently {
			stats.Failed++
			w.cfg.Metrics.RecordPayoutFailed()
			w.cfg.Logger.Warn("payout_batch_failed",
				slog.String("batch_id", b.ID),
				slog.String("tenant_id", b.TenantID),
				slog.String("batch_reference", b.BatchReference),
				slog.Int("attempts", b.Attempt),
				slog.String("error", observability.SanitizeError(provErr)),
			)
		} else {
			stats.Retried++
			w.cfg.Metrics.RecordPayoutRetried()
		}
		return
	}

	if err := w.CommitSettlement(ctx, b, res); err != nil {
		switch {
		case errors.Is(err, ErrBatchLeaseLost):
			stats.LeaseLost++
			w.cfg.Metrics.RecordPayoutLeaseLost()
		case errors.Is(err, ledger.ErrInsufficientBalance):
			stats.Failed++
			w.cfg.Metrics.RecordPayoutFailed()
			w.cfg.Logger.Warn("payout_batch_failed_insufficient_balance",
				slog.String("batch_id", b.ID),
				slog.String("tenant_id", b.TenantID),
				slog.String("error", observability.SanitizeError(err)),
			)
		default:
			stats.Errors++
		}
		return
	}
	stats.Settled++
	w.cfg.Metrics.RecordPayoutSettled(b.TotalAmountMinor)
}

// ClaimBatches atomically claims pending due payout batches and recovers expired leases.
func (w *Worker) ClaimBatches(ctx context.Context) ([]ClaimedBatch, error) {
	now := w.cfg.Clock().UTC()
	leaseCutoff := now.Add(-w.cfg.LeaseDuration)

	tx, err := w.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return nil, fmt.Errorf("begin payout claim tx: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	var tenantParam *string
	if t := strings.ToLower(strings.TrimSpace(w.cfg.TenantID)); t != "" {
		tenantParam = &t
	}

	rows, err := tx.Query(ctx, `
		WITH candidates AS (
			SELECT id
			FROM payout_batches
			WHERE ($5::uuid IS NULL OR tenant_id = $5)
			  AND (
				(status = 'pending' AND next_attempt_at <= $1)
				OR
				(status = 'processing' AND locked_at <= $2)
			  )
			ORDER BY next_attempt_at ASC, created_at ASC
			LIMIT $3
			FOR UPDATE SKIP LOCKED
		)
		UPDATE payout_batches pb
		SET status    = 'processing',
		    locked_by = $4,
		    locked_at = $1,
		    attempts  = pb.attempts + 1
		FROM candidates c
		WHERE pb.id = c.id
		RETURNING pb.id, pb.tenant_id, pb.batch_reference, pb.currency,
		          pb.settlement_account_id, pb.total_amount_minor, pb.idempotency_key,
		          pb.attempts, pb.max_attempts
	`, now, leaseCutoff, w.cfg.BatchSize, w.cfg.WorkerID, tenantParam)
	if err != nil {
		return nil, fmt.Errorf("claim payout batches: %w", err)
	}
	defer rows.Close()

	claimed := make([]ClaimedBatch, 0, w.cfg.BatchSize)
	for rows.Next() {
		var b ClaimedBatch
		if err := rows.Scan(
			&b.ID, &b.TenantID, &b.BatchReference, &b.Currency,
			&b.SettlementAccountID, &b.TotalAmountMinor, &b.IdempotencyKey,
			&b.Attempt, &b.MaxAttempts,
		); err != nil {
			return nil, fmt.Errorf("scan claimed payout batch: %w", err)
		}
		b.ID = strings.ToLower(b.ID)
		b.TenantID = strings.ToLower(b.TenantID)
		b.Currency = strings.TrimSpace(b.Currency)
		b.SettlementAccountID = strings.ToLower(b.SettlementAccountID)
		claimed = append(claimed, b)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate claimed payout batches: %w", err)
	}

	for i := range claimed {
		items, err := loadClaimedItems(ctx, tx, claimed[i].ID)
		if err != nil {
			return nil, err
		}
		claimed[i].Items = items
	}

	if err := tx.Commit(ctx); err != nil {
		return nil, fmt.Errorf("commit payout claim tx: %w", err)
	}
	return claimed, nil
}

func (w *Worker) claimSingleBatch(ctx context.Context, tenantID, batchID string) (ClaimedBatch, bool, error) {
	now := w.cfg.Clock().UTC()
	leaseCutoff := now.Add(-w.cfg.LeaseDuration)

	tx, err := w.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return ClaimedBatch{}, false, fmt.Errorf("begin claim single batch tx: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	var (
		status   string
		lockedAt *time.Time
	)
	err = tx.QueryRow(ctx, `
		SELECT status, locked_at
		FROM payout_batches
		WHERE tenant_id = $1 AND id = $2
		FOR UPDATE
	`, tenantID, batchID).Scan(&status, &lockedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return ClaimedBatch{}, false, fmt.Errorf("%w: payout batch %s not found", ledger.ErrNotFound, batchID)
	}
	if err != nil {
		return ClaimedBatch{}, false, fmt.Errorf("lock single payout batch: %w", err)
	}

	if status == "settled" {
		return ClaimedBatch{}, true, nil
	}
	if status == "failed" {
		return ClaimedBatch{}, false, fmt.Errorf("%w: payout batch %s already failed", ErrBatchNotSettleable, batchID)
	}
	if status == "processing" && lockedAt != nil && lockedAt.After(leaseCutoff) {
		return ClaimedBatch{}, false, fmt.Errorf("%w: payout batch %s is currently locked by another worker", ledger.ErrIdempotencyInProgress, batchID)
	}

	var b ClaimedBatch
	err = tx.QueryRow(ctx, `
		UPDATE payout_batches
		SET status    = 'processing',
		    locked_by = $1,
		    locked_at = $2,
		    attempts  = attempts + 1
		WHERE id = $3
		RETURNING id, tenant_id, batch_reference, currency,
		          settlement_account_id, total_amount_minor, idempotency_key,
		          attempts, max_attempts
	`, w.cfg.WorkerID, now, batchID).Scan(
		&b.ID, &b.TenantID, &b.BatchReference, &b.Currency,
		&b.SettlementAccountID, &b.TotalAmountMinor, &b.IdempotencyKey,
		&b.Attempt, &b.MaxAttempts,
	)
	if err != nil {
		return ClaimedBatch{}, false, fmt.Errorf("update claimed single batch: %w", err)
	}
	b.ID = strings.ToLower(b.ID)
	b.TenantID = strings.ToLower(b.TenantID)
	b.Currency = strings.TrimSpace(b.Currency)
	b.SettlementAccountID = strings.ToLower(b.SettlementAccountID)

	items, err := loadClaimedItems(ctx, tx, b.ID)
	if err != nil {
		return ClaimedBatch{}, false, err
	}
	b.Items = items

	if err := tx.Commit(ctx); err != nil {
		return ClaimedBatch{}, false, fmt.Errorf("commit claim single batch tx: %w", err)
	}
	return b, false, nil
}

// MarkProviderFailure either reschedules the batch with exponential backoff or marks it failed
// (releasing reserved payable balances and emitting a payout_batch.failed outbox event).
func (w *Worker) MarkProviderFailure(ctx context.Context, b ClaimedBatch, cause error) (failedPermanently bool, err error) {
	now := w.cfg.Clock().UTC()
	errText := "unknown payout provider error"
	if cause != nil {
		errText = observability.SanitizeError(cause)
	}

	if b.Attempt >= b.MaxAttempts {
		if err := w.markBatchFailed(ctx, b, errText); err != nil {
			return false, err
		}
		return true, nil
	}

	delay := outbox.ComputeBackoff(b.Attempt, w.cfg.BaseBackoff, w.cfg.MaxBackoff)
	nextAttempt := now.Add(delay)

	tag, execErr := w.pool.Exec(ctx, `
		UPDATE payout_batches
		SET status          = 'pending',
		    last_error      = $1,
		    next_attempt_at = $2,
		    locked_by       = NULL,
		    locked_at       = NULL
		WHERE id = $3 AND status = 'processing' AND locked_by = $4
	`, errText, nextAttempt, b.ID, w.cfg.WorkerID)
	if execErr != nil {
		return false, fmt.Errorf("reschedule payout batch %s: %w", b.ID, execErr)
	}
	if tag.RowsAffected() == 0 {
		return false, fmt.Errorf("%w: batch_id=%s worker=%s", ErrBatchLeaseLost, b.ID, w.cfg.WorkerID)
	}
	return false, nil
}

// CommitSettlement atomically posts the balanced double-entry payout_batch journal entry,
// debits all payable accounts (ordered FOR UPDATE), credits settlement:payout_outflow, marks
// batch + items settled, and appends a payout_batch.settled outbox event.
func (w *Worker) CommitSettlement(ctx context.Context, b ClaimedBatch, res TransferResult) error {
	now := w.cfg.Clock().UTC()

	tx, err := w.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return fmt.Errorf("begin commit settlement tx: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	// 1. Re-lock batch and verify lease fencing.
	var currentStatus string
	var currentLockedBy *string
	err = tx.QueryRow(ctx, `
		SELECT status, locked_by FROM payout_batches WHERE id = $1 FOR UPDATE
	`, b.ID).Scan(&currentStatus, &currentLockedBy)
	if err != nil {
		return fmt.Errorf("re-lock payout batch %s: %w", b.ID, err)
	}
	if currentStatus == "settled" {
		// Already settled idempotently.
		return nil
	}
	if currentStatus != "processing" || currentLockedBy == nil || *currentLockedBy != w.cfg.WorkerID {
		return fmt.Errorf("%w: batch_id=%s worker=%s", ErrBatchLeaseLost, b.ID, w.cfg.WorkerID)
	}

	// 2. Collect and sort all touched accounts (payable debits + settlement credit) ascending.
	touchedIDs := make([]string, 0, len(b.Items)+1)
	seen := make(map[string]struct{}, len(b.Items)+1)
	addTouched := func(id string) {
		norm := strings.ToLower(id)
		if _, ok := seen[norm]; ok {
			return
		}
		seen[norm] = struct{}{}
		touchedIDs = append(touchedIDs, norm)
	}
	addTouched(b.SettlementAccountID)
	for _, it := range b.Items {
		addTouched(it.AccountID)
	}
	slices.Sort(touchedIDs)

	type acctState struct {
		ID                string
		Code              string
		AccountType       string
		Role              string
		Currency          string
		BalanceMinor      int64
		PostedDebitMinor  int64
		PostedCreditMinor int64
		AllowNegative     bool
		IsActive          bool
	}

	rows, err := tx.Query(ctx, `
		SELECT id, code, account_type, role, currency,
		       balance_minor, posted_debit_minor, posted_credit_minor,
		       allow_negative, is_active
		FROM accounts
		WHERE tenant_id = $1 AND id = ANY($2::uuid[])
		ORDER BY id ASC
		FOR UPDATE
	`, b.TenantID, touchedIDs)
	if err != nil {
		return fmt.Errorf("lock settlement accounts: %w", err)
	}

	locked := make([]acctState, 0, len(touchedIDs))
	acctByID := make(map[string]acctState, len(touchedIDs))
	for rows.Next() {
		var a acctState
		if err := rows.Scan(
			&a.ID, &a.Code, &a.AccountType, &a.Role, &a.Currency,
			&a.BalanceMinor, &a.PostedDebitMinor, &a.PostedCreditMinor,
			&a.AllowNegative, &a.IsActive,
		); err != nil {
			rows.Close()
			return fmt.Errorf("scan locked settlement account: %w", err)
		}
		a.ID = strings.ToLower(a.ID)
		a.Currency = strings.TrimSpace(a.Currency)
		locked = append(locked, a)
		acctByID[a.ID] = a
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return fmt.Errorf("iterate locked settlement accounts: %w", err)
	}
	if len(locked) != len(touchedIDs) {
		return fmt.Errorf("%w: expected %d accounts, found %d", ledger.ErrBusinessRule, len(touchedIDs), len(locked))
	}

	// 3. Pre-validate balance invariants before inserting any ledger rows.
	debitDeltas := make(map[string]int64, len(locked))
	creditDeltas := make(map[string]int64, len(locked))
	var sumDebits int64
	for _, it := range b.Items {
		debitDeltas[it.AccountID] += it.AmountMinor
		sumDebits += it.AmountMinor
	}
	creditDeltas[b.SettlementAccountID] += b.TotalAmountMinor
	if sumDebits != b.TotalAmountMinor {
		return fmt.Errorf("payout batch sum mismatch: items=%d != total=%d", sumDebits, b.TotalAmountMinor)
	}

	for _, acct := range locked {
		if !acct.IsActive {
			_ = tx.Rollback(ctx)
			_ = w.markBatchFailed(ctx, b, fmt.Sprintf("account %s (%s) is inactive", acct.ID, acct.Code))
			return fmt.Errorf("%w: account %s is inactive", ledger.ErrBusinessRule, acct.Code)
		}
		newDebit := acct.PostedDebitMinor + debitDeltas[acct.ID]
		newCredit := acct.PostedCreditMinor + creditDeltas[acct.ID]
		var newBal int64
		if acct.AccountType == "asset" || acct.AccountType == "expense" {
			newBal = newDebit - newCredit
		} else {
			newBal = newCredit - newDebit
		}
		if !acct.AllowNegative && newBal < 0 {
			// Roll back ledger tx and permanently fail the batch cleanly (no negative balances!).
			_ = tx.Rollback(ctx)
			reason := fmt.Sprintf("insufficient balance on account %s (%s): balance would become %d", acct.ID, acct.Code, newBal)
			_ = w.markBatchFailed(ctx, b, reason)
			return fmt.Errorf("%w: %s", ledger.ErrInsufficientBalance, reason)
		}
	}

	// 4. Insert payout_settled event.
	eventPayload, err := json.Marshal(map[string]any{
		"payout_batch_id":   b.ID,
		"batch_reference":   b.BatchReference,
		"provider_batch_id": res.ProviderBatchID,
		"item_count":        len(b.Items),
	})
	if err != nil {
		return fmt.Errorf("marshal payout event payload: %w", err)
	}
	extEventID := "payout-batch:" + b.BatchReference
	var eventID string
	if err := tx.QueryRow(ctx, `
		INSERT INTO events (
			tenant_id, external_event_id, event_type,
			gross_amount_minor, currency, status, occurred_at, payload
		)
		VALUES ($1, $2, 'payout_settled', $3, $4, 'posted', $5, $6::jsonb)
		RETURNING id
	`, b.TenantID, extEventID, b.TotalAmountMinor, b.Currency, now, string(eventPayload)).Scan(&eventID); err != nil {
		return fmt.Errorf("insert payout_settled event: %w", err)
	}

	// 5. Insert immutable payout_batch journal entry.
	jeMeta, err := json.Marshal(map[string]any{
		"payout_batch_id":   b.ID,
		"batch_reference":   b.BatchReference,
		"provider_batch_id": res.ProviderBatchID,
		"item_count":        len(b.Items),
	})
	if err != nil {
		return fmt.Errorf("marshal payout journal metadata: %w", err)
	}
	var journalEntryID string
	if err := tx.QueryRow(ctx, `
		INSERT INTO journal_entries (
			tenant_id, event_id, entry_type, currency, description,
			reference_id, idempotency_key, metadata
		)
		VALUES ($1, $2, 'payout_batch', $3, $4, $5, $6, $7::jsonb)
		RETURNING id
	`,
		b.TenantID,
		eventID,
		b.Currency,
		fmt.Sprintf("Payout batch settlement %s", b.BatchReference),
		b.BatchReference,
		b.IdempotencyKey,
		string(jeMeta),
	).Scan(&journalEntryID); err != nil {
		return fmt.Errorf("insert payout_batch journal_entry: %w", err)
	}

	// 6. Insert balanced append-only postings (DEBIT payables, CREDIT settlement outflow).
	postedLines := make([]ledger.PostedLine, 0, len(b.Items)+1)
	for _, it := range b.Items {
		extRef := res.ItemRefs[it.AccountID]
		memo := fmt.Sprintf("payout batch %s", b.BatchReference)
		if extRef != "" {
			memo = fmt.Sprintf("payout batch %s (ref %s)", b.BatchReference, extRef)
		}
		var postingID string
		if err := tx.QueryRow(ctx, `
			INSERT INTO postings (
				journal_entry_id, tenant_id, account_id, direction, amount_minor, currency, memo
			)
			VALUES ($1, $2, $3, 'debit', $4, $5, $6)
			RETURNING id
		`, journalEntryID, b.TenantID, it.AccountID, it.AmountMinor, b.Currency, memo).Scan(&postingID); err != nil {
			return fmt.Errorf("insert debit posting for %s: %w", it.AccountID, err)
		}
		acct := acctByID[it.AccountID]
		postedLines = append(postedLines, ledger.PostedLine{
			ID:          postingID,
			AccountID:   it.AccountID,
			AccountCode: acct.Code,
			Role:        acct.Role,
			Direction:   "debit",
			AmountMinor: it.AmountMinor,
			Currency:    b.Currency,
			Memo:        memo,
		})
	}

	var settlePostingID string
	settleMemo := fmt.Sprintf("payout batch settlement outflow %s", b.BatchReference)
	if err := tx.QueryRow(ctx, `
		INSERT INTO postings (
			journal_entry_id, tenant_id, account_id, direction, amount_minor, currency, memo
		)
		VALUES ($1, $2, $3, 'credit', $4, $5, $6)
		RETURNING id
	`, journalEntryID, b.TenantID, b.SettlementAccountID, b.TotalAmountMinor, b.Currency, settleMemo).Scan(&settlePostingID); err != nil {
		return fmt.Errorf("insert settlement credit posting: %w", err)
	}
	settleAcct := acctByID[b.SettlementAccountID]
	postedLines = append(postedLines, ledger.PostedLine{
		ID:          settlePostingID,
		AccountID:   b.SettlementAccountID,
		AccountCode: settleAcct.Code,
		Role:        settleAcct.Role,
		Direction:   "credit",
		AmountMinor: b.TotalAmountMinor,
		Currency:    b.Currency,
		Memo:        settleMemo,
	})

	// 7. Update locked accounts in ascending order.
	for _, acct := range locked {
		newDebit := acct.PostedDebitMinor + debitDeltas[acct.ID]
		newCredit := acct.PostedCreditMinor + creditDeltas[acct.ID]
		var newBal int64
		if acct.AccountType == "asset" || acct.AccountType == "expense" {
			newBal = newDebit - newCredit
		} else {
			newBal = newCredit - newDebit
		}
		if _, err := tx.Exec(ctx, `
			UPDATE accounts
			SET posted_debit_minor = $1,
			    posted_credit_minor = $2,
			    balance_minor = $3,
			    version = version + 1
			WHERE id = $4
		`, newDebit, newCredit, newBal, acct.ID); err != nil {
			return fmt.Errorf("update account %s balance: %w", acct.ID, err)
		}
	}

	// 8. Mark payout_batch_items & payout_batches as settled.
	for _, it := range b.Items {
		extRef := res.ItemRefs[it.AccountID]
		var extRefPtr *string
		if extRef != "" {
			extRefPtr = &extRef
		}
		if _, err := tx.Exec(ctx, `
			UPDATE payout_batch_items
			SET status = 'settled', external_payout_id = $1
			WHERE id = $2
		`, extRefPtr, it.ItemID); err != nil {
			return fmt.Errorf("mark payout_batch_item %s settled: %w", it.ItemID, err)
		}
	}

	var provBatchPtr *string
	if res.ProviderBatchID != "" {
		provBatchPtr = &res.ProviderBatchID
	}
	if _, err := tx.Exec(ctx, `
		UPDATE payout_batches
		SET status            = 'settled',
		    event_id          = $1,
		    journal_entry_id  = $2,
		    provider_batch_id = $3,
		    settled_at        = $4,
		    locked_by         = NULL,
		    locked_at         = NULL,
		    last_error        = NULL
		WHERE id = $5
	`, eventID, journalEntryID, provBatchPtr, now, b.ID); err != nil {
		return fmt.Errorf("mark payout_batch %s settled: %w", b.ID, err)
	}

	// 9. Emit transactional outbox event ('payout_batch.settled').
	outboxPayload, err := json.Marshal(map[string]any{
		"payout_batch_id":    b.ID,
		"batch_reference":    b.BatchReference,
		"tenant_id":          b.TenantID,
		"event_id":           eventID,
		"journal_entry_id":   journalEntryID,
		"provider_batch_id":  res.ProviderBatchID,
		"total_amount_minor": b.TotalAmountMinor,
		"currency":           b.Currency,
		"postings":           postedLines,
	})
	if err != nil {
		return fmt.Errorf("marshal payout_batch.settled outbox payload: %w", err)
	}
	if _, err := tx.Exec(ctx, `
		INSERT INTO outbox_events (tenant_id, aggregate_type, aggregate_id, event_type, payload)
		VALUES ($1, 'payout_batch', $2, 'payout_batch.settled', $3::jsonb)
	`, b.TenantID, b.ID, string(outboxPayload)); err != nil {
		return fmt.Errorf("insert payout_batch.settled outbox: %w", err)
	}

	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("commit payout settlement tx: %w", err)
	}
	return nil
}

func (w *Worker) markBatchFailed(ctx context.Context, b ClaimedBatch, reason string) error {
	tx, err := w.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return fmt.Errorf("begin markBatchFailed tx: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	tag, err := tx.Exec(ctx, `
		UPDATE payout_batches
		SET status     = 'failed',
		    last_error = $1,
		    locked_by  = NULL,
		    locked_at  = NULL
		WHERE id = $2 AND status = 'processing' AND locked_by = $3
	`, reason, b.ID, w.cfg.WorkerID)
	if err != nil {
		return fmt.Errorf("mark payout_batch %s failed: %w", b.ID, err)
	}
	if tag.RowsAffected() == 0 {
		return fmt.Errorf("%w: batch_id=%s worker=%s", ErrBatchLeaseLost, b.ID, w.cfg.WorkerID)
	}

	if _, err := tx.Exec(ctx, `
		UPDATE payout_batch_items SET status = 'failed' WHERE payout_batch_id = $1
	`, b.ID); err != nil {
		return fmt.Errorf("mark payout_batch_items failed: %w", err)
	}

	outboxPayload, _ := json.Marshal(map[string]any{
		"payout_batch_id":    b.ID,
		"batch_reference":    b.BatchReference,
		"tenant_id":          b.TenantID,
		"total_amount_minor": b.TotalAmountMinor,
		"currency":           b.Currency,
		"error":              reason,
	})
	if _, err := tx.Exec(ctx, `
		INSERT INTO outbox_events (tenant_id, aggregate_type, aggregate_id, event_type, payload)
		VALUES ($1, 'payout_batch', $2, 'payout_batch.failed', $3::jsonb)
	`, b.TenantID, b.ID, string(outboxPayload)); err != nil {
		return fmt.Errorf("insert payout_batch.failed outbox: %w", err)
	}

	return tx.Commit(ctx)
}

func loadClaimedItems(ctx context.Context, tx pgx.Tx, batchID string) ([]TransferItem, error) {
	rows, err := tx.Query(ctx, `
		SELECT id, account_id, amount_minor, currency
		FROM payout_batch_items
		WHERE payout_batch_id = $1
		ORDER BY account_id ASC
	`, batchID)
	if err != nil {
		return nil, fmt.Errorf("load claimed payout items: %w", err)
	}
	defer rows.Close()

	items := make([]TransferItem, 0)
	for rows.Next() {
		var it TransferItem
		if err := rows.Scan(&it.ItemID, &it.AccountID, &it.AmountMinor, &it.Currency); err != nil {
			return nil, fmt.Errorf("scan claimed payout item: %w", err)
		}
		it.AccountID = strings.ToLower(it.AccountID)
		it.Currency = strings.TrimSpace(it.Currency)
		items = append(items, it)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate claimed payout items: %w", err)
	}
	return items, nil
}

func randHex(nBytes int) string {
	b := make([]byte, nBytes)
	if _, err := rand.Read(b); err != nil {
		return "000000"
	}
	return hex.EncodeToString(b)
}
