package ledger

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math/bits"
	"net/http"
	"slices"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

const (
	// ReverseEndpoint is the canonical endpoint identifier persisted in idempotency_keys for reversals.
	ReverseEndpoint = "POST /v1/events/reverse"

	EventTypeRefund             = "refund"
	EventTypeChargeback         = "chargeback"
	EntryTypeReversalRefund     = "reversal_refund"
	EntryTypeReversalChargeback = "reversal_chargeback"
)

var (
	// ErrAlreadyReversed indicates the target event has already been fully reversed (HTTP 422).
	ErrAlreadyReversed = errors.New("event has already been fully reversed")
	// ErrReversalExceedsRemaining indicates the requested reversal amount exceeds remaining reversible funds (HTTP 422).
	ErrReversalExceedsRemaining = errors.New("reversal amount exceeds remaining reversible amount")
)

// ReverseRequest captures a full or partial refund/chargeback reversal command.
// When AmountMinor is nil, the entire remaining reversible amount is reversed.
type ReverseRequest struct {
	TenantID                string          `json:"tenant_id"`
	IdempotencyKey          string          `json:"-"`
	OriginalEventID         string          `json:"original_event_id,omitempty"`
	OriginalExternalEventID string          `json:"original_external_event_id,omitempty"`
	ExternalEventID         string          `json:"external_event_id"`
	ReversalType            string          `json:"reversal_type"` // "refund" or "chargeback"
	AmountMinor             *int64          `json:"amount_minor,omitempty"`
	OccurredAt              *time.Time      `json:"occurred_at,omitempty"`
	Reason                  string          `json:"reason,omitempty"`
	Payload                 json.RawMessage `json:"payload,omitempty"`
}

// ReverseResponse is stored in idempotency_keys.response_body and returned on creation/replay.
type ReverseResponse struct {
	ReversalEventID          string       `json:"reversal_event_id"`
	ExternalEventID          string       `json:"external_event_id"`
	OriginalEventID          string       `json:"original_event_id"`
	OriginalExternalEventID  string       `json:"original_external_event_id"`
	TenantID                 string       `json:"tenant_id"`
	ReversalType             string       `json:"reversal_type"`
	OriginalEventStatus      string       `json:"original_event_status"`
	JournalEntryID           string       `json:"journal_entry_id"`
	ReversedEntryID          string       `json:"reversed_entry_id"`
	OutboxEventID            string       `json:"outbox_event_id"`
	IdempotencyKey           string       `json:"idempotency_key"`
	ReversedAmountMinor      int64        `json:"reversed_amount_minor"`
	CumulativeReversedMinor  int64        `json:"cumulative_reversed_minor"`
	RemainingReversibleMinor int64        `json:"remaining_reversible_minor"`
	Currency                 string       `json:"currency"`
	OccurredAt               time.Time    `json:"occurred_at"`
	PostedAt                 time.Time    `json:"posted_at"`
	Postings                 []PostedLine `json:"postings"`
}

// ReverseResult wraps the HTTP status, replay indicator, and response payload.
type ReverseResult struct {
	HTTPStatus int
	Replayed   bool
	Response   ReverseResponse
}

// ReversibleLine represents one original credited account's remaining reversible balance.
type ReversibleLine struct {
	AccountID      string
	Role           string
	RemainingMinor int64
}

// ReversedShare holds the exact contra-debit computed for one recipient account.
type ReversedShare struct {
	AccountID      string
	Role           string
	RemainingMinor int64
	AmountMinor    int64
}

// ReversalSplitResult holds the deterministic breakdown of a full or partial reversal.
type ReversalSplitResult struct {
	ReversalAmountMinor int64
	TotalRemainingMinor int64
	Shares              []ReversedShare
}

// CalculateReversal deterministically apportions reversalAmountMinor across reversible lines
// using exact 128-bit integer Hamilton largest-remainder rounding against each line's remaining
// reversible balance.
//
// Invariants guaranteed:
//   - Zero floating-point arithmetic; overflow-safe for all int64 values.
//   - If reversalAmountMinor == sum(lines.RemainingMinor), every line is unwound by its exact
//     RemainingMinor (zero rounding drift across arbitrary sequences of partial reversals).
//   - For partial reversals, 0 <= share[i].AmountMinor <= lines[i].RemainingMinor always holds,
//     and sum(shares) == reversalAmountMinor.
//   - Tie-breaking is strictly deterministic by Remainder DESC, AccountID ASC (invariant to input order).
func CalculateReversal(reversalAmountMinor int64, lines []ReversibleLine) (ReversalSplitResult, error) {
	if reversalAmountMinor <= 0 {
		return ReversalSplitResult{}, fmt.Errorf("%w: reversal amount_minor must be > 0, got %d", ErrInvalidRequest, reversalAmountMinor)
	}
	if len(lines) == 0 {
		return ReversalSplitResult{}, fmt.Errorf("%w: no reversible lines available", ErrAlreadyReversed)
	}

	seen := make(map[string]struct{}, len(lines))
	var totalRemaining int64
	for i, line := range lines {
		acctID := strings.ToLower(strings.TrimSpace(line.AccountID))
		if acctID == "" {
			return ReversalSplitResult{}, fmt.Errorf("%w: reversible line[%d] account_id must not be empty", ErrInvalidRequest, i)
		}
		if _, dup := seen[acctID]; dup {
			return ReversalSplitResult{}, fmt.Errorf("%w: duplicate reversible account_id %q", ErrInvalidRequest, acctID)
		}
		seen[acctID] = struct{}{}
		if line.RemainingMinor < 0 {
			return ReversalSplitResult{}, fmt.Errorf("internal invariant violation: negative remaining amount %d for account %s", line.RemainingMinor, acctID)
		}
		totalRemaining += line.RemainingMinor
	}

	if totalRemaining <= 0 {
		return ReversalSplitResult{}, ErrAlreadyReversed
	}
	if reversalAmountMinor > totalRemaining {
		return ReversalSplitResult{}, fmt.Errorf(
			"%w: requested %d minor units, only %d remaining",
			ErrReversalExceedsRemaining, reversalAmountMinor, totalRemaining,
		)
	}

	shares := make([]ReversedShare, len(lines))
	if reversalAmountMinor == totalRemaining {
		for i, line := range lines {
			shares[i] = ReversedShare{
				AccountID:      strings.ToLower(strings.TrimSpace(line.AccountID)),
				Role:           strings.TrimSpace(line.Role),
				RemainingMinor: line.RemainingMinor,
				AmountMinor:    line.RemainingMinor,
			}
		}
		return ReversalSplitResult{
			ReversalAmountMinor: reversalAmountMinor,
			TotalRemainingMinor: totalRemaining,
			Shares:              shares,
		}, nil
	}

	type remEntry struct {
		idx       int
		accountID string
		rem       uint64
	}

	remEntries := make([]remEntry, 0, len(lines))
	var sumFloor int64
	denom := uint64(totalRemaining)

	for i, line := range lines {
		acctID := strings.ToLower(strings.TrimSpace(line.AccountID))
		var q, r uint64
		if line.RemainingMinor > 0 {
			// Safe because reversalAmountMinor < totalRemaining => product < denom * 2^64 => hi < denom.
			hi, lo := bits.Mul64(uint64(reversalAmountMinor), uint64(line.RemainingMinor))
			q, r = bits.Div64(hi, lo, denom)
		}
		sumFloor += int64(q)
		shares[i] = ReversedShare{
			AccountID:      acctID,
			Role:           strings.TrimSpace(line.Role),
			RemainingMinor: line.RemainingMinor,
			AmountMinor:    int64(q),
		}
		remEntries = append(remEntries, remEntry{
			idx:       i,
			accountID: acctID,
			rem:       r,
		})
	}

	bonusUnits := reversalAmountMinor - sumFloor
	if bonusUnits < 0 || bonusUnits >= int64(len(shares)) {
		return ReversalSplitResult{}, fmt.Errorf("internal reversal rounding invariant violated: bonusUnits=%d for %d lines", bonusUnits, len(shares))
	}

	if bonusUnits > 0 {
		slices.SortFunc(remEntries, func(a, b remEntry) int {
			if a.rem != b.rem {
				if a.rem > b.rem {
					return -1
				}
				return 1
			}
			return strings.Compare(a.accountID, b.accountID)
		})

		for k := int64(0); k < bonusUnits; k++ {
			idx := remEntries[k].idx
			shares[idx].AmountMinor++
			if shares[idx].AmountMinor > shares[idx].RemainingMinor {
				return ReversalSplitResult{}, fmt.Errorf("internal reversal invariant violated: share %d exceeds remaining %d", shares[idx].AmountMinor, shares[idx].RemainingMinor)
			}
		}
	}

	var sumShares int64
	for _, s := range shares {
		sumShares += s.AmountMinor
	}
	if sumShares != reversalAmountMinor {
		return ReversalSplitResult{}, fmt.Errorf("reversal conservation violated: sum=%d != requested=%d", sumShares, reversalAmountMinor)
	}

	return ReversalSplitResult{
		ReversalAmountMinor: reversalAmountMinor,
		TotalRemainingMinor: totalRemaining,
		Shares:              shares,
	}, nil
}

type canonicalReverseRequest struct {
	TenantID                string          `json:"tenant_id"`
	OriginalEventID         string          `json:"original_event_id"`
	OriginalExternalEventID string          `json:"original_external_event_id"`
	ExternalEventID         string          `json:"external_event_id"`
	ReversalType            string          `json:"reversal_type"`
	AmountMinor             *int64          `json:"amount_minor"`
	OccurredAt              string          `json:"occurred_at"`
	Reason                  string          `json:"reason"`
	Payload                 json.RawMessage `json:"payload"`
}

// HashReverseRequest computes a deterministic lowercase 64-char SHA-256 hex digest over
// the normalized reversal request fields.
func HashReverseRequest(req ReverseRequest) (string, json.RawMessage, error) {
	canonicalPayload, err := CanonicalizePayload(req.Payload)
	if err != nil {
		return "", nil, err
	}

	occurredAt := ""
	if req.OccurredAt != nil {
		occurredAt = req.OccurredAt.UTC().Format(time.RFC3339Nano)
	}

	canon := canonicalReverseRequest{
		TenantID:                strings.ToLower(strings.TrimSpace(req.TenantID)),
		OriginalEventID:         strings.ToLower(strings.TrimSpace(req.OriginalEventID)),
		OriginalExternalEventID: strings.TrimSpace(req.OriginalExternalEventID),
		ExternalEventID:         strings.TrimSpace(req.ExternalEventID),
		ReversalType:            strings.ToLower(strings.TrimSpace(req.ReversalType)),
		AmountMinor:             req.AmountMinor,
		OccurredAt:              occurredAt,
		Reason:                  strings.TrimSpace(req.Reason),
		Payload:                 canonicalPayload,
	}

	encoded, err := json.Marshal(canon)
	if err != nil {
		return "", nil, fmt.Errorf("marshal canonical reverse request: %w", err)
	}
	sum := sha256.Sum256(encoded)
	return hex.EncodeToString(sum[:]), canonicalPayload, nil
}

// ReversalService executes atomic full/partial contra-entry reversals against PostgreSQL.
type ReversalService struct {
	pool *pgxpool.Pool
}

// NewReversalService constructs a ReversalService backed by a PostgreSQL pool.
func NewReversalService(pool *pgxpool.Pool) *ReversalService {
	return &ReversalService{pool: pool}
}

// Reverse atomically validates, deduplicates, locks the original event (serializing concurrent
// reversals), computes exact contra postings, locks accounts in ascending UUID order, appends
// an immutable contra journal_entry + postings (never mutating original ledger rows), updates
// account balances & original event status, and emits a transactional outbox event.
func (s *ReversalService) Reverse(ctx context.Context, req ReverseRequest) (ReverseResult, error) {
	normalized, err := validateAndNormalizeReverseRequest(req)
	if err != nil {
		return ReverseResult{}, err
	}

	reqHash, canonicalPayload, err := HashReverseRequest(normalized)
	if err != nil {
		return ReverseResult{}, err
	}

	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return ReverseResult{}, fmt.Errorf("begin reverse tx: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	// 1. Verify tenant exists and is active.
	var tenantStatus string
	err = tx.QueryRow(ctx, `SELECT status FROM tenants WHERE id = $1`, normalized.TenantID).Scan(&tenantStatus)
	if errors.Is(err, pgx.ErrNoRows) {
		return ReverseResult{}, fmt.Errorf("%w: tenant %s not found", ErrNotFound, normalized.TenantID)
	}
	if err != nil {
		return ReverseResult{}, fmt.Errorf("lookup tenant: %w", err)
	}
	if tenantStatus != "active" {
		return ReverseResult{}, fmt.Errorf("%w: tenant %s status is %q", ErrBusinessRule, normalized.TenantID, tenantStatus)
	}

	// 2. Atomically claim (tenant_id, idempotency_key) for POST /v1/events/reverse.
	var idemID string
	err = tx.QueryRow(ctx, `
		INSERT INTO idempotency_keys (tenant_id, idempotency_key, endpoint, request_hash, status)
		VALUES ($1, $2, $3, $4, 'in_progress')
		ON CONFLICT (tenant_id, idempotency_key) DO NOTHING
		RETURNING id
	`, normalized.TenantID, normalized.IdempotencyKey, ReverseEndpoint, reqHash).Scan(&idemID)
	if errors.Is(err, pgx.ErrNoRows) {
		return handleExistingReverseIdempotencyKey(ctx, tx, normalized.TenantID, normalized.IdempotencyKey, reqHash)
	}
	if err != nil {
		return ReverseResult{}, fmt.Errorf("claim reversal idempotency key: %w", err)
	}

	// 3. Lock the target original event FOR UPDATE to serialize concurrent reversals of the same event.
	origEvent, err := lockOriginalEvent(ctx, tx, normalized)
	if err != nil {
		return ReverseResult{}, err
	}
	if origEvent.EventType != EventTypeRoyaltyEarned {
		return ReverseResult{}, fmt.Errorf("%w: only %q events can be reversed, got %q", ErrBusinessRule, EventTypeRoyaltyEarned, origEvent.EventType)
	}
	if origEvent.Status == "reversed" {
		return ReverseResult{}, fmt.Errorf("%w: event %s", ErrAlreadyReversed, origEvent.ID)
	}
	if origEvent.Status != "posted" && origEvent.Status != "partially_reversed" {
		return ReverseResult{}, fmt.Errorf("%w: event %s has non-reversible status %q", ErrBusinessRule, origEvent.ID, origEvent.Status)
	}

	// 4. Load the original royalty_split journal entry (never mutated).
	var origJournalEntryID string
	err = tx.QueryRow(ctx, `
		SELECT id
		FROM journal_entries
		WHERE tenant_id = $1 AND event_id = $2 AND entry_type = 'royalty_split'
		ORDER BY created_at ASC
		LIMIT 1
	`, normalized.TenantID, origEvent.ID).Scan(&origJournalEntryID)
	if errors.Is(err, pgx.ErrNoRows) {
		return ReverseResult{}, fmt.Errorf("%w: original royalty_split journal entry not found for event %s", ErrNotFound, origEvent.ID)
	}
	if err != nil {
		return ReverseResult{}, fmt.Errorf("load original journal_entry: %w", err)
	}

	// 5. Load original credit postings and subtract any prior reversal debits against this entry.
	reversibleLines, origDebitAccountID, priorReversedTotal, err := loadReversibleLines(ctx, tx, normalized.TenantID, origJournalEntryID)
	if err != nil {
		return ReverseResult{}, err
	}

	var totalRemaining int64
	for _, line := range reversibleLines {
		totalRemaining += line.RemainingMinor
	}
	if totalRemaining <= 0 {
		return ReverseResult{}, fmt.Errorf("%w: event %s has 0 remaining reversible minor units", ErrAlreadyReversed, origEvent.ID)
	}

	reversalAmount := totalRemaining
	if normalized.AmountMinor != nil {
		reversalAmount = *normalized.AmountMinor
	}

	// 6. Compute exact contra-debit shares (largest-remainder proportional to remaining, zero drift on full unwind).
	revSplit, err := CalculateReversal(reversalAmount, reversibleLines)
	if err != nil {
		return ReverseResult{}, err
	}

	// 7. Resolve contra-credit offset account: prefer tenant's active chargeback clearing account,
	// falling back to the original entry's source clearing account.
	offsetAccountID, err := resolveReversalOffsetAccount(ctx, tx, normalized.TenantID, origEvent.Currency, origDebitAccountID)
	if err != nil {
		return ReverseResult{}, err
	}

	// 8. Construct balanced contra-entry drafts: DEBIT original recipients, CREDIT chargeback/clearing offset.
	drafts := make([]postingDraft, 0, len(revSplit.Shares)+1)
	for _, share := range revSplit.Shares {
		if share.AmountMinor <= 0 {
			continue
		}
		memo := fmt.Sprintf("contra %s debit", normalized.ReversalType)
		if share.Role != "" {
			memo = fmt.Sprintf("contra %s debit (%s)", normalized.ReversalType, share.Role)
		}
		drafts = append(drafts, postingDraft{
			AccountID:   share.AccountID,
			Direction:   "debit",
			AmountMinor: share.AmountMinor,
			Memo:        memo,
		})
	}
	drafts = append(drafts, postingDraft{
		AccountID:   offsetAccountID,
		Direction:   "credit",
		AmountMinor: reversalAmount,
		Memo:        fmt.Sprintf("contra %s clearing offset", normalized.ReversalType),
	})

	if err := verifyDraftsZeroSum(drafts, reversalAmount); err != nil {
		return ReverseResult{}, err
	}

	// 9. Lock all touched accounts in strict ascending UUID order to prevent deadlocks.
	touchedIDs := uniqueSortedAccountIDs(drafts)
	locked, acctByID, err := lockAccountsOrdered(ctx, tx, normalized.TenantID, touchedIDs, origEvent.Currency)
	if err != nil {
		return ReverseResult{}, err
	}

	// 10. Insert reversal event referencing parent_event_id and transition original event status.
	occurredAt := time.Now().UTC()
	if normalized.OccurredAt != nil {
		occurredAt = normalized.OccurredAt.UTC()
	}

	var reversalEventID string
	err = tx.QueryRow(ctx, `
		INSERT INTO events (
			tenant_id, external_event_id, event_type, split_rule_id, parent_event_id,
			gross_amount_minor, currency, status, occurred_at, payload
		)
		VALUES ($1, $2, $3, $4, $5, $6, $7, 'posted', $8, $9::jsonb)
		RETURNING id
	`,
		normalized.TenantID,
		normalized.ExternalEventID,
		normalized.ReversalType,
		origEvent.SplitRuleID,
		origEvent.ID,
		reversalAmount,
		origEvent.Currency,
		occurredAt,
		string(canonicalPayload),
	).Scan(&reversalEventID)
	if err != nil {
		var pgErr *pgconn.PgError
		if errors.As(err, &pgErr) && pgErr.Code == "23505" && pgErr.ConstraintName == "uq_events_tenant_external_id" {
			return ReverseResult{}, fmt.Errorf("%w: %s", ErrDuplicateExternalEvent, normalized.ExternalEventID)
		}
		return ReverseResult{}, fmt.Errorf("insert reversal event: %w", err)
	}

	cumulativeReversed := priorReversedTotal + reversalAmount
	remainingAfter := totalRemaining - reversalAmount
	newOrigStatus := "partially_reversed"
	if remainingAfter == 0 {
		newOrigStatus = "reversed"
	}

	if _, err := tx.Exec(ctx, `
		UPDATE events SET status = $1 WHERE id = $2
	`, newOrigStatus, origEvent.ID); err != nil {
		return ReverseResult{}, fmt.Errorf("update original event status: %w", err)
	}

	// 11. Append immutable contra journal entry linked via reversed_entry_id.
	entryType := EntryTypeReversalRefund
	if normalized.ReversalType == EventTypeChargeback {
		entryType = EntryTypeReversalChargeback
	}
	description := normalized.Reason
	if description == "" {
		description = fmt.Sprintf("Contra %s for event %s", normalized.ReversalType, origEvent.ExternalEventID)
	}
	entryMeta, err := json.Marshal(map[string]any{
		"original_event_id":          origEvent.ID,
		"original_external_event_id": origEvent.ExternalEventID,
		"reversal_type":              normalized.ReversalType,
		"reversed_amount_minor":      reversalAmount,
		"cumulative_reversed_minor":  cumulativeReversed,
		"remaining_reversible_minor": remainingAfter,
	})
	if err != nil {
		return ReverseResult{}, fmt.Errorf("marshal reversal journal metadata: %w", err)
	}

	var contraEntryID string
	var postedAt time.Time
	err = tx.QueryRow(ctx, `
		INSERT INTO journal_entries (
			tenant_id, event_id, entry_type, reversed_entry_id, currency,
			description, reference_id, idempotency_key, metadata
		)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9::jsonb)
		RETURNING id, posted_at
	`,
		normalized.TenantID,
		reversalEventID,
		entryType,
		origJournalEntryID,
		origEvent.Currency,
		description,
		normalized.ExternalEventID,
		normalized.IdempotencyKey,
		string(entryMeta),
	).Scan(&contraEntryID, &postedAt)
	if err != nil {
		return ReverseResult{}, fmt.Errorf("insert contra journal_entry: %w", err)
	}

	// 12. Append immutable contra postings and accumulate debit/credit deltas.
	debitDeltas := make(map[string]int64, len(locked))
	creditDeltas := make(map[string]int64, len(locked))
	postedLines := make([]PostedLine, 0, len(drafts))

	for _, d := range drafts {
		var postingID string
		err = tx.QueryRow(ctx, `
			INSERT INTO postings (
				journal_entry_id, tenant_id, account_id, direction, amount_minor, currency, memo
			)
			VALUES ($1, $2, $3, $4, $5, $6, $7)
			RETURNING id
		`,
			contraEntryID,
			normalized.TenantID,
			d.AccountID,
			d.Direction,
			d.AmountMinor,
			origEvent.Currency,
			d.Memo,
		).Scan(&postingID)
		if err != nil {
			return ReverseResult{}, fmt.Errorf("insert contra posting for account %s: %w", d.AccountID, err)
		}

		if d.Direction == "debit" {
			debitDeltas[d.AccountID] += d.AmountMinor
		} else {
			creditDeltas[d.AccountID] += d.AmountMinor
		}

		acct := acctByID[d.AccountID]
		postedLines = append(postedLines, PostedLine{
			ID:          postingID,
			AccountID:   d.AccountID,
			AccountCode: acct.Code,
			Role:        acct.Role,
			Direction:   d.Direction,
			AmountMinor: d.AmountMinor,
			Currency:    origEvent.Currency,
			Memo:        d.Memo,
		})
	}

	// 13. Update materialized account balances and versions in ascending lock order.
	for _, acct := range locked {
		newDebit := acct.PostedDebitMinor + debitDeltas[acct.ID]
		newCredit := acct.PostedCreditMinor + creditDeltas[acct.ID]

		var newBalance int64
		switch acct.AccountType {
		case "asset", "expense":
			newBalance = newDebit - newCredit
		default: // liability, equity, revenue
			newBalance = newCredit - newDebit
		}

		if !acct.AllowNegative && newBalance < 0 {
			return ReverseResult{}, fmt.Errorf(
				"%w: account %s (%s) balance would become %d",
				ErrInsufficientBalance, acct.ID, acct.Code, newBalance,
			)
		}

		if _, err := tx.Exec(ctx, `
			UPDATE accounts
			SET posted_debit_minor = $1,
			    posted_credit_minor = $2,
			    balance_minor = $3,
			    version = version + 1
			WHERE id = $4
		`, newDebit, newCredit, newBalance, acct.ID); err != nil {
			return ReverseResult{}, fmt.Errorf("update account %s balance: %w", acct.ID, err)
		}
	}

	// 14. Insert transactional outbox event.
	outboxPayload, err := json.Marshal(map[string]any{
		"reversal_event_id":          reversalEventID,
		"external_event_id":          normalized.ExternalEventID,
		"original_event_id":          origEvent.ID,
		"original_external_event_id": origEvent.ExternalEventID,
		"tenant_id":                  normalized.TenantID,
		"reversal_type":              normalized.ReversalType,
		"original_event_status":      newOrigStatus,
		"journal_entry_id":           contraEntryID,
		"reversed_entry_id":          origJournalEntryID,
		"reversed_amount_minor":      reversalAmount,
		"cumulative_reversed_minor":  cumulativeReversed,
		"remaining_reversible_minor": remainingAfter,
		"currency":                   origEvent.Currency,
		"postings":                   postedLines,
	})
	if err != nil {
		return ReverseResult{}, fmt.Errorf("marshal reversal outbox payload: %w", err)
	}

	var outboxID string
	err = tx.QueryRow(ctx, `
		INSERT INTO outbox_events (tenant_id, aggregate_type, aggregate_id, event_type, payload)
		VALUES ($1, 'journal_entry', $2, 'royalty_reversal.posted', $3::jsonb)
		RETURNING id
	`, normalized.TenantID, contraEntryID, string(outboxPayload)).Scan(&outboxID)
	if err != nil {
		return ReverseResult{}, fmt.Errorf("insert reversal outbox_event: %w", err)
	}

	// 15. Persist completed idempotency response and commit (fires deferred zero-sum triggers).
	resp := ReverseResponse{
		ReversalEventID:          reversalEventID,
		ExternalEventID:          normalized.ExternalEventID,
		OriginalEventID:          origEvent.ID,
		OriginalExternalEventID:  origEvent.ExternalEventID,
		TenantID:                 normalized.TenantID,
		ReversalType:             normalized.ReversalType,
		OriginalEventStatus:      newOrigStatus,
		JournalEntryID:           contraEntryID,
		ReversedEntryID:          origJournalEntryID,
		OutboxEventID:            outboxID,
		IdempotencyKey:           normalized.IdempotencyKey,
		ReversedAmountMinor:      reversalAmount,
		CumulativeReversedMinor:  cumulativeReversed,
		RemainingReversibleMinor: remainingAfter,
		Currency:                 origEvent.Currency,
		OccurredAt:               occurredAt,
		PostedAt:                 postedAt.UTC(),
		Postings:                 postedLines,
	}

	respBytes, err := json.Marshal(resp)
	if err != nil {
		return ReverseResult{}, fmt.Errorf("marshal reverse response: %w", err)
	}

	if _, err := tx.Exec(ctx, `
		UPDATE idempotency_keys
		SET status = 'completed',
		    response_status = $1,
		    response_body = $2::jsonb,
		    resource_id = $3
		WHERE id = $4
	`, http.StatusCreated, string(respBytes), reversalEventID, idemID); err != nil {
		return ReverseResult{}, fmt.Errorf("complete reversal idempotency key: %w", err)
	}

	if err := tx.Commit(ctx); err != nil {
		return ReverseResult{}, fmt.Errorf("commit reverse tx: %w", err)
	}

	return ReverseResult{
		HTTPStatus: http.StatusCreated,
		Replayed:   false,
		Response:   resp,
	}, nil
}

type lockedEventRecord struct {
	ID              string
	ExternalEventID string
	EventType       string
	SplitRuleID     *string
	GrossMinor      int64
	Currency        string
	Status          string
}

func validateAndNormalizeReverseRequest(req ReverseRequest) (ReverseRequest, error) {
	req.TenantID = strings.ToLower(strings.TrimSpace(req.TenantID))
	req.IdempotencyKey = strings.TrimSpace(req.IdempotencyKey)
	req.OriginalEventID = strings.ToLower(strings.TrimSpace(req.OriginalEventID))
	req.OriginalExternalEventID = strings.TrimSpace(req.OriginalExternalEventID)
	req.ExternalEventID = strings.TrimSpace(req.ExternalEventID)
	req.ReversalType = strings.ToLower(strings.TrimSpace(req.ReversalType))
	req.Reason = strings.TrimSpace(req.Reason)

	if !uuidPattern.MatchString(req.TenantID) {
		return ReverseRequest{}, fmt.Errorf("%w: tenant_id must be a valid UUID", ErrInvalidRequest)
	}
	if req.IdempotencyKey == "" {
		return ReverseRequest{}, fmt.Errorf("%w: Idempotency-Key header is required", ErrInvalidRequest)
	}
	if len(req.IdempotencyKey) > 255 {
		return ReverseRequest{}, fmt.Errorf("%w: Idempotency-Key must be <= 255 characters", ErrInvalidRequest)
	}
	if req.OriginalEventID == "" && req.OriginalExternalEventID == "" {
		return ReverseRequest{}, fmt.Errorf("%w: either original_event_id or original_external_event_id is required", ErrInvalidRequest)
	}
	if req.OriginalEventID != "" && !uuidPattern.MatchString(req.OriginalEventID) {
		return ReverseRequest{}, fmt.Errorf("%w: original_event_id must be a valid UUID", ErrInvalidRequest)
	}
	if req.ExternalEventID == "" {
		return ReverseRequest{}, fmt.Errorf("%w: external_event_id is required", ErrInvalidRequest)
	}
	if req.ReversalType != EventTypeRefund && req.ReversalType != EventTypeChargeback {
		return ReverseRequest{}, fmt.Errorf("%w: reversal_type must be %q or %q, got %q", ErrInvalidRequest, EventTypeRefund, EventTypeChargeback, req.ReversalType)
	}
	if req.AmountMinor != nil && *req.AmountMinor <= 0 {
		return ReverseRequest{}, fmt.Errorf("%w: amount_minor must be > 0 when specified", ErrInvalidRequest)
	}
	return req, nil
}

func handleExistingReverseIdempotencyKey(
	ctx context.Context,
	tx pgx.Tx,
	tenantID, idempotencyKey, reqHash string,
) (ReverseResult, error) {
	var (
		endpoint       string
		storedHash     string
		status         string
		responseStatus *int
		responseBody   []byte
	)
	err := tx.QueryRow(ctx, `
		SELECT endpoint, request_hash, status, response_status, response_body
		FROM idempotency_keys
		WHERE tenant_id = $1 AND idempotency_key = $2
	`, tenantID, idempotencyKey).Scan(&endpoint, &storedHash, &status, &responseStatus, &responseBody)
	if err != nil {
		return ReverseResult{}, fmt.Errorf("lookup existing reversal idempotency key: %w", err)
	}

	if endpoint != ReverseEndpoint || storedHash != reqHash {
		return ReverseResult{}, fmt.Errorf("%w: key %q does not match original request hash", ErrIdempotencyConflict, idempotencyKey)
	}
	if status == "in_progress" {
		return ReverseResult{}, fmt.Errorf("%w: key %q", ErrIdempotencyInProgress, idempotencyKey)
	}
	if status != "completed" || responseStatus == nil || len(responseBody) == 0 {
		return ReverseResult{}, fmt.Errorf("%w: key %q has non-replayable status %q", ErrIdempotencyConflict, idempotencyKey, status)
	}

	var cached ReverseResponse
	if err := json.Unmarshal(responseBody, &cached); err != nil {
		return ReverseResult{}, fmt.Errorf("unmarshal cached reversal response: %w", err)
	}

	return ReverseResult{
		HTTPStatus: *responseStatus,
		Replayed:   true,
		Response:   cached,
	}, nil
}

func lockOriginalEvent(ctx context.Context, tx pgx.Tx, req ReverseRequest) (lockedEventRecord, error) {
	var rec lockedEventRecord
	var err error

	if req.OriginalEventID != "" {
		err = tx.QueryRow(ctx, `
			SELECT id, external_event_id, event_type, split_rule_id, gross_amount_minor, currency, status
			FROM events
			WHERE tenant_id = $1 AND id = $2
			FOR UPDATE
		`, req.TenantID, req.OriginalEventID).Scan(
			&rec.ID, &rec.ExternalEventID, &rec.EventType, &rec.SplitRuleID,
			&rec.GrossMinor, &rec.Currency, &rec.Status,
		)
		if errors.Is(err, pgx.ErrNoRows) {
			return lockedEventRecord{}, fmt.Errorf("%w: original event %s not found", ErrNotFound, req.OriginalEventID)
		}
		if err != nil {
			return lockedEventRecord{}, fmt.Errorf("lock original event by id: %w", err)
		}
		if req.OriginalExternalEventID != "" && rec.ExternalEventID != req.OriginalExternalEventID {
			return lockedEventRecord{}, fmt.Errorf(
				"%w: original_event_id %s has external_event_id %q, does not match %q",
				ErrInvalidRequest, req.OriginalEventID, rec.ExternalEventID, req.OriginalExternalEventID,
			)
		}
	} else {
		err = tx.QueryRow(ctx, `
			SELECT id, external_event_id, event_type, split_rule_id, gross_amount_minor, currency, status
			FROM events
			WHERE tenant_id = $1 AND external_event_id = $2
			FOR UPDATE
		`, req.TenantID, req.OriginalExternalEventID).Scan(
			&rec.ID, &rec.ExternalEventID, &rec.EventType, &rec.SplitRuleID,
			&rec.GrossMinor, &rec.Currency, &rec.Status,
		)
		if errors.Is(err, pgx.ErrNoRows) {
			return lockedEventRecord{}, fmt.Errorf("%w: original event %q not found", ErrNotFound, req.OriginalExternalEventID)
		}
		if err != nil {
			return lockedEventRecord{}, fmt.Errorf("lock original event by external_event_id: %w", err)
		}
	}

	rec.ID = strings.ToLower(rec.ID)
	rec.Currency = strings.TrimSpace(rec.Currency)
	return rec, nil
}

func loadReversibleLines(
	ctx context.Context,
	tx pgx.Tx,
	tenantID, origJournalEntryID string,
) (lines []ReversibleLine, origDebitAccountID string, priorReversedTotal int64, err error) {
	// Load original postings for this royalty_split entry.
	origRows, err := tx.Query(ctx, `
		SELECT p.account_id, a.role, p.direction, SUM(p.amount_minor)
		FROM postings p
		JOIN accounts a ON a.id = p.account_id
		WHERE p.tenant_id = $1 AND p.journal_entry_id = $2
		GROUP BY p.account_id, a.role, p.direction
		ORDER BY p.account_id ASC
	`, tenantID, origJournalEntryID)
	if err != nil {
		return nil, "", 0, fmt.Errorf("load original postings: %w", err)
	}
	defer origRows.Close()

	type origCredit struct {
		accountID string
		role      string
		amount    int64
	}
	var origCredits []origCredit

	for origRows.Next() {
		var acctID, role, dir string
		var amt int64
		if err := origRows.Scan(&acctID, &role, &dir, &amt); err != nil {
			return nil, "", 0, fmt.Errorf("scan original posting: %w", err)
		}
		acctID = strings.ToLower(acctID)
		if dir == "debit" {
			if origDebitAccountID == "" {
				origDebitAccountID = acctID
			}
		} else {
			origCredits = append(origCredits, origCredit{
				accountID: acctID,
				role:      role,
				amount:    amt,
			})
		}
	}
	if err := origRows.Err(); err != nil {
		return nil, "", 0, fmt.Errorf("iterate original postings: %w", err)
	}

	// Sum any prior contra debits already posted against reversed_entry_id = origJournalEntryID.
	priorRows, err := tx.Query(ctx, `
		SELECT p.account_id, COALESCE(SUM(p.amount_minor), 0)
		FROM postings p
		JOIN journal_entries je ON je.id = p.journal_entry_id
		WHERE je.tenant_id = $1
		  AND je.reversed_entry_id = $2
		  AND p.direction = 'debit'
		GROUP BY p.account_id
	`, tenantID, origJournalEntryID)
	if err != nil {
		return nil, "", 0, fmt.Errorf("load prior reversal debits: %w", err)
	}
	defer priorRows.Close()

	priorByAcct := make(map[string]int64)
	for priorRows.Next() {
		var acctID string
		var deb int64
		if err := priorRows.Scan(&acctID, &deb); err != nil {
			return nil, "", 0, fmt.Errorf("scan prior reversal debit: %w", err)
		}
		acctID = strings.ToLower(acctID)
		priorByAcct[acctID] = deb
		priorReversedTotal += deb
	}
	if err := priorRows.Err(); err != nil {
		return nil, "", 0, fmt.Errorf("iterate prior reversal debits: %w", err)
	}

	lines = make([]ReversibleLine, 0, len(origCredits))
	for _, oc := range origCredits {
		rem := oc.amount - priorByAcct[oc.accountID]
		if rem < 0 {
			return nil, "", 0, fmt.Errorf("ledger inconsistency: account %s reversed (%d) exceeds original credit (%d)", oc.accountID, priorByAcct[oc.accountID], oc.amount)
		}
		lines = append(lines, ReversibleLine{
			AccountID:      oc.accountID,
			Role:           oc.role,
			RemainingMinor: rem,
		})
	}
	return lines, origDebitAccountID, priorReversedTotal, nil
}

func resolveReversalOffsetAccount(
	ctx context.Context,
	tx pgx.Tx,
	tenantID, currency, fallbackClearingAccountID string,
) (string, error) {
	var chargebackAcctID string
	err := tx.QueryRow(ctx, `
		SELECT id
		FROM accounts
		WHERE tenant_id = $1
		  AND currency = $2
		  AND role = 'chargeback'
		  AND is_active = TRUE
		ORDER BY id ASC
		LIMIT 1
	`, tenantID, currency).Scan(&chargebackAcctID)
	if err == nil {
		return strings.ToLower(chargebackAcctID), nil
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return "", fmt.Errorf("resolve chargeback clearing account: %w", err)
	}

	if fallbackClearingAccountID == "" {
		return "", fmt.Errorf("%w: no active chargeback or clearing offset account found for currency %s", ErrBusinessRule, currency)
	}
	return strings.ToLower(fallbackClearingAccountID), nil
}
