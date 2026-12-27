package ledger

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

const (
	// IngestEndpoint is the canonical endpoint identifier persisted in idempotency_keys.
	IngestEndpoint = "POST /v1/events/ingest"

	// EventTypeRoyaltyEarned is the supported Phase 2 royalty ingestion event type.
	EventTypeRoyaltyEarned = "royalty_earned"
)

var (
	// ErrInvalidRequest indicates malformed or out-of-range client input (HTTP 400).
	ErrInvalidRequest = errors.New("invalid request")
	// ErrNotFound indicates a referenced tenant or split rule does not exist (HTTP 404).
	ErrNotFound = errors.New("resource not found")
	// ErrIdempotencyConflict indicates an idempotency key was reused with a different request payload (HTTP 409).
	ErrIdempotencyConflict = errors.New("idempotency key reused with different request payload")
	// ErrIdempotencyInProgress indicates an existing idempotency record is still in progress (HTTP 409).
	ErrIdempotencyInProgress = errors.New("idempotency key is currently in progress")
	// ErrDuplicateExternalEvent indicates external_event_id already exists for the tenant under a different idempotency key (HTTP 409).
	ErrDuplicateExternalEvent = errors.New("external_event_id already exists for tenant")
	// ErrBusinessRule indicates a domain invariant violation such as inactive tenant/account or currency mismatch (HTTP 422).
	ErrBusinessRule = errors.New("business rule violation")
	// ErrInsufficientBalance indicates a debit/credit would make a non-negative account go below zero (HTTP 422).
	ErrInsufficientBalance = errors.New("insufficient account balance")
)

var (
	uuidPattern     = regexp.MustCompile(`^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$`)
	currencyPattern = regexp.MustCompile(`^[A-Z]{3}$`)
)

// IngestRequest captures a client royalty ingestion command.
type IngestRequest struct {
	TenantID         string          `json:"tenant_id"`
	IdempotencyKey   string          `json:"-"`
	ExternalEventID  string          `json:"external_event_id"`
	EventType        string          `json:"event_type"`
	SplitRuleID      string          `json:"split_rule_id,omitempty"`
	SplitRuleCode    string          `json:"split_rule_code,omitempty"`
	GrossAmountMinor int64           `json:"gross_amount_minor"`
	Currency         string          `json:"currency"`
	OccurredAt       *time.Time      `json:"occurred_at,omitempty"`
	Description      string          `json:"description,omitempty"`
	Payload          json.RawMessage `json:"payload,omitempty"`
}

// PostedLine represents a single immutable double-entry posting returned in the API response.
type PostedLine struct {
	ID          string `json:"id"`
	AccountID   string `json:"account_id"`
	AccountCode string `json:"account_code"`
	Role        string `json:"role"`
	Direction   string `json:"direction"`
	AmountMinor int64  `json:"amount_minor"`
	Currency    string `json:"currency"`
	Memo        string `json:"memo,omitempty"`
}

// IngestResponse is the canonical JSON payload stored in idempotency_keys.response_body
// and returned to API callers on creation and idempotent replay.
type IngestResponse struct {
	EventID               string       `json:"event_id"`
	ExternalEventID       string       `json:"external_event_id"`
	TenantID              string       `json:"tenant_id"`
	EventType             string       `json:"event_type"`
	SplitRuleID           string       `json:"split_rule_id"`
	SplitRuleCode         string       `json:"split_rule_code"`
	SplitRuleVersion      int          `json:"split_rule_version"`
	JournalEntryID        string       `json:"journal_entry_id"`
	OutboxEventID         string       `json:"outbox_event_id"`
	IdempotencyKey        string       `json:"idempotency_key"`
	GrossAmountMinor      int64        `json:"gross_amount_minor"`
	AllocatedMinor        int64        `json:"allocated_minor"`
	RoundingSuspenseMinor int64        `json:"rounding_suspense_minor"`
	Currency              string       `json:"currency"`
	OccurredAt            time.Time    `json:"occurred_at"`
	PostedAt              time.Time    `json:"posted_at"`
	Postings              []PostedLine `json:"postings"`
}

// IngestResult wraps the HTTP status code, replay indicator, and response payload.
type IngestResult struct {
	HTTPStatus int
	Replayed   bool
	Response   IngestResponse
}

// IngestService executes atomic royalty split ingestion against PostgreSQL.
type IngestService struct {
	pool *pgxpool.Pool
}

// NewIngestService constructs an IngestService backed by a PostgreSQL pool.
func NewIngestService(pool *pgxpool.Pool) *IngestService {
	return &IngestService{pool: pool}
}

type splitRuleRecord struct {
	ID                string
	Code              string
	Version           int
	Currency          string
	SourceAccountID   string
	SuspenseAccountID string
	Allocations       []SplitAllocation
	IsActive          bool
	EffectiveTo       *time.Time
}

type lockedAccount struct {
	ID                string
	Code              string
	AccountType       string
	Role              string
	Currency          string
	BalanceMinor      int64
	PostedDebitMinor  int64
	PostedCreditMinor int64
	AllowNegative     bool
	Version           int64
	IsActive          bool
}

type postingDraft struct {
	AccountID   string
	Direction   string
	AmountMinor int64
	Memo        string
}

// Ingest atomically validates, deduplicates, splits, locks accounts in ascending ID order,
// posts a balanced double-entry journal entry, updates materialized balances, and enqueues
// a transactional outbox event inside a single ACID PostgreSQL transaction.
func (s *IngestService) Ingest(ctx context.Context, req IngestRequest) (IngestResult, error) {
	normalized, err := validateAndNormalizeRequest(req)
	if err != nil {
		return IngestResult{}, err
	}

	reqHash, canonicalPayload, err := HashIngestRequest(normalized)
	if err != nil {
		return IngestResult{}, err
	}

	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return IngestResult{}, fmt.Errorf("begin ingest tx: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	// 1. Validate tenant exists and is active before touching idempotency_keys.
	var tenantStatus string
	err = tx.QueryRow(ctx, `SELECT status FROM tenants WHERE id = $1`, normalized.TenantID).Scan(&tenantStatus)
	if errors.Is(err, pgx.ErrNoRows) {
		return IngestResult{}, fmt.Errorf("%w: tenant %s not found", ErrNotFound, normalized.TenantID)
	}
	if err != nil {
		return IngestResult{}, fmt.Errorf("lookup tenant: %w", err)
	}
	if tenantStatus != "active" {
		return IngestResult{}, fmt.Errorf("%w: tenant %s status is %q", ErrBusinessRule, normalized.TenantID, tenantStatus)
	}

	// 2. Atomically claim (tenant_id, idempotency_key).
	// Concurrent transactions with the same key automatically block on PostgreSQL's unique
	// index lock until the winner commits (triggering replay/conflict below) or rolls back.
	var idemID string
	err = tx.QueryRow(ctx, `
		INSERT INTO idempotency_keys (tenant_id, idempotency_key, endpoint, request_hash, status)
		VALUES ($1, $2, $3, $4, 'in_progress')
		ON CONFLICT (tenant_id, idempotency_key) DO NOTHING
		RETURNING id
	`, normalized.TenantID, normalized.IdempotencyKey, IngestEndpoint, reqHash).Scan(&idemID)
	if errors.Is(err, pgx.ErrNoRows) {
		return handleExistingIdempotencyKey(ctx, tx, normalized.TenantID, normalized.IdempotencyKey, reqHash)
	}
	if err != nil {
		return IngestResult{}, fmt.Errorf("claim idempotency key: %w", err)
	}

	// 3. Load active split rule.
	rule, err := loadSplitRule(ctx, tx, normalized)
	if err != nil {
		return IngestResult{}, err
	}

	// 4. Compute deterministic largest-remainder + suspense_rounding split.
	split, err := CalculateSplit(normalized.GrossAmountMinor, rule.Allocations)
	if err != nil {
		return IngestResult{}, err
	}

	// 5. Build balanced double-entry posting drafts (skipping zero-amount shares).
	drafts := make([]postingDraft, 0, len(split.Shares)+2)
	drafts = append(drafts, postingDraft{
		AccountID:   rule.SourceAccountID,
		Direction:   "debit",
		AmountMinor: normalized.GrossAmountMinor,
		Memo:        "gross royalty inflow",
	})
	for _, share := range split.Shares {
		if share.AmountMinor <= 0 {
			continue
		}
		memo := fmt.Sprintf("royalty split %d bps", share.BPS)
		if share.Role != "" {
			memo = fmt.Sprintf("royalty split %d bps (%s)", share.BPS, share.Role)
		}
		drafts = append(drafts, postingDraft{
			AccountID:   share.AccountID,
			Direction:   "credit",
			AmountMinor: share.AmountMinor,
			Memo:        memo,
		})
	}
	if split.RoundingSuspenseMinor > 0 {
		drafts = append(drafts, postingDraft{
			AccountID:   rule.SuspenseAccountID,
			Direction:   "credit",
			AmountMinor: split.RoundingSuspenseMinor,
			Memo:        "deterministic rounding suspense",
		})
	}

	if err := verifyDraftsZeroSum(drafts, normalized.GrossAmountMinor); err != nil {
		return IngestResult{}, err
	}

	// 6. Lock all touched accounts in canonical ascending UUID order to prevent deadlocks on hot accounts.
	touchedIDs := uniqueSortedAccountIDs(drafts)
	locked, acctByID, err := lockAccountsOrdered(ctx, tx, normalized.TenantID, touchedIDs, normalized.Currency)
	if err != nil {
		return IngestResult{}, err
	}

	// 7. Insert ingested event row.
	occurredAt := time.Now().UTC()
	if normalized.OccurredAt != nil {
		occurredAt = normalized.OccurredAt.UTC()
	}

	var eventID string
	err = tx.QueryRow(ctx, `
		INSERT INTO events (
			tenant_id, external_event_id, event_type, split_rule_id,
			gross_amount_minor, currency, status, occurred_at, payload
		)
		VALUES ($1, $2, $3, $4, $5, $6, 'posted', $7, $8::jsonb)
		RETURNING id
	`,
		normalized.TenantID,
		normalized.ExternalEventID,
		normalized.EventType,
		rule.ID,
		normalized.GrossAmountMinor,
		normalized.Currency,
		occurredAt,
		string(canonicalPayload),
	).Scan(&eventID)
	if err != nil {
		var pgErr *pgconn.PgError
		if errors.As(err, &pgErr) && pgErr.Code == "23505" && pgErr.ConstraintName == "uq_events_tenant_external_id" {
			return IngestResult{}, fmt.Errorf("%w: %s", ErrDuplicateExternalEvent, normalized.ExternalEventID)
		}
		return IngestResult{}, fmt.Errorf("insert event: %w", err)
	}

	// 8. Insert append-only journal entry.
	description := normalized.Description
	if description == "" {
		description = fmt.Sprintf("Royalty split for event %s", normalized.ExternalEventID)
	}
	entryMeta, err := json.Marshal(map[string]any{
		"split_rule_id":           rule.ID,
		"split_rule_code":         rule.Code,
		"split_rule_version":      rule.Version,
		"total_bps":               split.TotalBPS,
		"allocated_minor":         split.AllocatedMinor,
		"rounding_suspense_minor": split.RoundingSuspenseMinor,
	})
	if err != nil {
		return IngestResult{}, fmt.Errorf("marshal journal metadata: %w", err)
	}

	var journalEntryID string
	var postedAt time.Time
	err = tx.QueryRow(ctx, `
		INSERT INTO journal_entries (
			tenant_id, event_id, entry_type, currency, description,
			reference_id, idempotency_key, metadata
		)
		VALUES ($1, $2, 'royalty_split', $3, $4, $5, $6, $7::jsonb)
		RETURNING id, posted_at
	`,
		normalized.TenantID,
		eventID,
		normalized.Currency,
		description,
		normalized.ExternalEventID,
		normalized.IdempotencyKey,
		string(entryMeta),
	).Scan(&journalEntryID, &postedAt)
	if err != nil {
		return IngestResult{}, fmt.Errorf("insert journal_entry: %w", err)
	}

	// 9. Insert append-only postings and compute per-account debit/credit deltas.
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
			journalEntryID,
			normalized.TenantID,
			d.AccountID,
			d.Direction,
			d.AmountMinor,
			normalized.Currency,
			d.Memo,
		).Scan(&postingID)
		if err != nil {
			return IngestResult{}, fmt.Errorf("insert posting for account %s: %w", d.AccountID, err)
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
			Currency:    normalized.Currency,
			Memo:        d.Memo,
		})
	}

	// 10. Update materialized balances and optimistic version in the same ascending lock order.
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
			return IngestResult{}, fmt.Errorf(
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
			return IngestResult{}, fmt.Errorf("update account %s balance: %w", acct.ID, err)
		}
	}

	// 11. Emit transactional outbox event inside the same ACID transaction.
	outboxPayload, err := json.Marshal(map[string]any{
		"event_id":                eventID,
		"external_event_id":       normalized.ExternalEventID,
		"tenant_id":               normalized.TenantID,
		"journal_entry_id":        journalEntryID,
		"split_rule_id":           rule.ID,
		"split_rule_code":         rule.Code,
		"split_rule_version":      rule.Version,
		"gross_amount_minor":      normalized.GrossAmountMinor,
		"allocated_minor":         split.AllocatedMinor,
		"rounding_suspense_minor": split.RoundingSuspenseMinor,
		"currency":                normalized.Currency,
		"postings":                postedLines,
	})
	if err != nil {
		return IngestResult{}, fmt.Errorf("marshal outbox payload: %w", err)
	}

	var outboxID string
	err = tx.QueryRow(ctx, `
		INSERT INTO outbox_events (tenant_id, aggregate_type, aggregate_id, event_type, payload)
		VALUES ($1, 'journal_entry', $2, 'royalty_split.posted', $3::jsonb)
		RETURNING id
	`, normalized.TenantID, journalEntryID, string(outboxPayload)).Scan(&outboxID)
	if err != nil {
		return IngestResult{}, fmt.Errorf("insert outbox_event: %w", err)
	}

	// 12. Persist finalized idempotency response and commit (triggers deferred zero-sum checks).
	resp := IngestResponse{
		EventID:               eventID,
		ExternalEventID:       normalized.ExternalEventID,
		TenantID:              normalized.TenantID,
		EventType:             normalized.EventType,
		SplitRuleID:           rule.ID,
		SplitRuleCode:         rule.Code,
		SplitRuleVersion:      rule.Version,
		JournalEntryID:        journalEntryID,
		OutboxEventID:         outboxID,
		IdempotencyKey:        normalized.IdempotencyKey,
		GrossAmountMinor:      normalized.GrossAmountMinor,
		AllocatedMinor:        split.AllocatedMinor,
		RoundingSuspenseMinor: split.RoundingSuspenseMinor,
		Currency:              normalized.Currency,
		OccurredAt:            occurredAt,
		PostedAt:              postedAt.UTC(),
		Postings:              postedLines,
	}

	respBytes, err := json.Marshal(resp)
	if err != nil {
		return IngestResult{}, fmt.Errorf("marshal ingest response: %w", err)
	}

	if _, err := tx.Exec(ctx, `
		UPDATE idempotency_keys
		SET status = 'completed',
		    response_status = $1,
		    response_body = $2::jsonb,
		    resource_id = $3
		WHERE id = $4
	`, http.StatusCreated, string(respBytes), eventID, idemID); err != nil {
		return IngestResult{}, fmt.Errorf("complete idempotency key: %w", err)
	}

	if err := tx.Commit(ctx); err != nil {
		return IngestResult{}, fmt.Errorf("commit ingest tx: %w", err)
	}

	return IngestResult{
		HTTPStatus: http.StatusCreated,
		Replayed:   false,
		Response:   resp,
	}, nil
}

func validateAndNormalizeRequest(req IngestRequest) (IngestRequest, error) {
	req.TenantID = strings.ToLower(strings.TrimSpace(req.TenantID))
	req.IdempotencyKey = strings.TrimSpace(req.IdempotencyKey)
	req.ExternalEventID = strings.TrimSpace(req.ExternalEventID)
	req.EventType = strings.TrimSpace(req.EventType)
	req.SplitRuleID = strings.ToLower(strings.TrimSpace(req.SplitRuleID))
	req.SplitRuleCode = strings.TrimSpace(req.SplitRuleCode)
	req.Currency = strings.TrimSpace(req.Currency)
	req.Description = strings.TrimSpace(req.Description)

	if req.EventType == "" {
		req.EventType = EventTypeRoyaltyEarned
	}

	if !uuidPattern.MatchString(req.TenantID) {
		return IngestRequest{}, fmt.Errorf("%w: tenant_id must be a valid UUID", ErrInvalidRequest)
	}
	if req.IdempotencyKey == "" {
		return IngestRequest{}, fmt.Errorf("%w: Idempotency-Key header is required", ErrInvalidRequest)
	}
	if len(req.IdempotencyKey) > 255 {
		return IngestRequest{}, fmt.Errorf("%w: Idempotency-Key must be <= 255 characters", ErrInvalidRequest)
	}
	if req.ExternalEventID == "" {
		return IngestRequest{}, fmt.Errorf("%w: external_event_id is required", ErrInvalidRequest)
	}
	if req.EventType != EventTypeRoyaltyEarned {
		return IngestRequest{}, fmt.Errorf("%w: unsupported event_type %q (expected %q)", ErrInvalidRequest, req.EventType, EventTypeRoyaltyEarned)
	}
	if req.SplitRuleID == "" && req.SplitRuleCode == "" {
		return IngestRequest{}, fmt.Errorf("%w: either split_rule_id or split_rule_code is required", ErrInvalidRequest)
	}
	if req.SplitRuleID != "" && !uuidPattern.MatchString(req.SplitRuleID) {
		return IngestRequest{}, fmt.Errorf("%w: split_rule_id must be a valid UUID", ErrInvalidRequest)
	}
	if req.GrossAmountMinor <= 0 {
		return IngestRequest{}, fmt.Errorf("%w: gross_amount_minor must be > 0", ErrInvalidRequest)
	}
	if !currencyPattern.MatchString(req.Currency) {
		return IngestRequest{}, fmt.Errorf("%w: currency must be a 3-letter uppercase ISO-4217 code", ErrInvalidRequest)
	}

	return req, nil
}

func handleExistingIdempotencyKey(
	ctx context.Context,
	tx pgx.Tx,
	tenantID, idempotencyKey, reqHash string,
) (IngestResult, error) {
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
		return IngestResult{}, fmt.Errorf("lookup existing idempotency key: %w", err)
	}

	if endpoint != IngestEndpoint || storedHash != reqHash {
		return IngestResult{}, fmt.Errorf("%w: key %q does not match original request hash", ErrIdempotencyConflict, idempotencyKey)
	}

	if status == "in_progress" {
		return IngestResult{}, fmt.Errorf("%w: key %q", ErrIdempotencyInProgress, idempotencyKey)
	}
	if status != "completed" || responseStatus == nil || len(responseBody) == 0 {
		return IngestResult{}, fmt.Errorf("%w: key %q has non-replayable status %q", ErrIdempotencyConflict, idempotencyKey, status)
	}

	var cached IngestResponse
	if err := json.Unmarshal(responseBody, &cached); err != nil {
		return IngestResult{}, fmt.Errorf("unmarshal cached idempotency response: %w", err)
	}

	return IngestResult{
		HTTPStatus: *responseStatus,
		Replayed:   true,
		Response:   cached,
	}, nil
}

func loadSplitRule(ctx context.Context, tx pgx.Tx, req IngestRequest) (splitRuleRecord, error) {
	var (
		rec         splitRuleRecord
		allocRaw    []byte
		err         error
	)

	if req.SplitRuleID != "" {
		err = tx.QueryRow(ctx, `
			SELECT id, code, version, currency, source_account_id, suspense_account_id,
			       allocations, is_active, effective_to
			FROM split_rules
			WHERE tenant_id = $1 AND id = $2
		`, req.TenantID, req.SplitRuleID).Scan(
			&rec.ID, &rec.Code, &rec.Version, &rec.Currency,
			&rec.SourceAccountID, &rec.SuspenseAccountID,
			&allocRaw, &rec.IsActive, &rec.EffectiveTo,
		)
		if errors.Is(err, pgx.ErrNoRows) {
			return splitRuleRecord{}, fmt.Errorf("%w: split_rule %s not found", ErrNotFound, req.SplitRuleID)
		}
		if err != nil {
			return splitRuleRecord{}, fmt.Errorf("load split_rule by id: %w", err)
		}
		if req.SplitRuleCode != "" && rec.Code != req.SplitRuleCode {
			return splitRuleRecord{}, fmt.Errorf("%w: split_rule_id %s has code %q, does not match split_rule_code %q", ErrInvalidRequest, req.SplitRuleID, rec.Code, req.SplitRuleCode)
		}
		if !rec.IsActive {
			return splitRuleRecord{}, fmt.Errorf("%w: split_rule %s is inactive", ErrBusinessRule, rec.ID)
		}
		if rec.EffectiveTo != nil && !rec.EffectiveTo.After(time.Now().UTC()) {
			return splitRuleRecord{}, fmt.Errorf("%w: split_rule %s has expired", ErrBusinessRule, rec.ID)
		}
		if rec.Currency != req.Currency {
			return splitRuleRecord{}, fmt.Errorf("%w: split_rule currency %s does not match event currency %s", ErrBusinessRule, rec.Currency, req.Currency)
		}
	} else {
		err = tx.QueryRow(ctx, `
			SELECT id, code, version, currency, source_account_id, suspense_account_id,
			       allocations, is_active, effective_to
			FROM split_rules
			WHERE tenant_id = $1
			  AND code = $2
			  AND currency = $3
			  AND is_active = TRUE
			  AND (effective_to IS NULL OR effective_to > NOW())
			ORDER BY version DESC
			LIMIT 1
		`, req.TenantID, req.SplitRuleCode, req.Currency).Scan(
			&rec.ID, &rec.Code, &rec.Version, &rec.Currency,
			&rec.SourceAccountID, &rec.SuspenseAccountID,
			&allocRaw, &rec.IsActive, &rec.EffectiveTo,
		)
		if errors.Is(err, pgx.ErrNoRows) {
			return splitRuleRecord{}, fmt.Errorf("%w: active split_rule %q (%s) not found", ErrNotFound, req.SplitRuleCode, req.Currency)
		}
		if err != nil {
			return splitRuleRecord{}, fmt.Errorf("load split_rule by code: %w", err)
		}
	}

	if err := json.Unmarshal(allocRaw, &rec.Allocations); err != nil {
		return splitRuleRecord{}, fmt.Errorf("decode split_rule allocations: %w", err)
	}
	rec.SourceAccountID = strings.ToLower(rec.SourceAccountID)
	rec.SuspenseAccountID = strings.ToLower(rec.SuspenseAccountID)
	for i := range rec.Allocations {
		rec.Allocations[i].AccountID = strings.ToLower(strings.TrimSpace(rec.Allocations[i].AccountID))
	}

	return rec, nil
}

func uniqueSortedAccountIDs(drafts []postingDraft) []string {
	seen := make(map[string]struct{}, len(drafts))
	ids := make([]string, 0, len(drafts))
	for _, d := range drafts {
		id := strings.ToLower(d.AccountID)
		if _, ok := seen[id]; ok {
			continue
		}
		seen[id] = struct{}{}
		ids = append(ids, id)
	}
	slices.Sort(ids)
	return ids
}

func lockAccountsOrdered(
	ctx context.Context,
	tx pgx.Tx,
	tenantID string,
	sortedIDs []string,
	currency string,
) ([]lockedAccount, map[string]lockedAccount, error) {
	rows, err := tx.Query(ctx, `
		SELECT id, code, account_type, role, currency,
		       balance_minor, posted_debit_minor, posted_credit_minor,
		       allow_negative, version, is_active
		FROM accounts
		WHERE tenant_id = $1 AND id = ANY($2::uuid[])
		ORDER BY id ASC
		FOR UPDATE
	`, tenantID, sortedIDs)
	if err != nil {
		return nil, nil, fmt.Errorf("lock accounts FOR UPDATE: %w", err)
	}
	defer rows.Close()

	locked := make([]lockedAccount, 0, len(sortedIDs))
	byID := make(map[string]lockedAccount, len(sortedIDs))

	for rows.Next() {
		var a lockedAccount
		if err := rows.Scan(
			&a.ID, &a.Code, &a.AccountType, &a.Role, &a.Currency,
			&a.BalanceMinor, &a.PostedDebitMinor, &a.PostedCreditMinor,
			&a.AllowNegative, &a.Version, &a.IsActive,
		); err != nil {
			return nil, nil, fmt.Errorf("scan locked account: %w", err)
		}
		a.ID = strings.ToLower(a.ID)
		if !a.IsActive {
			return nil, nil, fmt.Errorf("%w: account %s (%s) is inactive", ErrBusinessRule, a.ID, a.Code)
		}
		if a.Currency != currency {
			return nil, nil, fmt.Errorf("%w: account %s currency %s does not match %s", ErrBusinessRule, a.ID, a.Currency, currency)
		}
		locked = append(locked, a)
		byID[a.ID] = a
	}
	if err := rows.Err(); err != nil {
		return nil, nil, fmt.Errorf("iterate locked accounts: %w", err)
	}

	if len(locked) != len(sortedIDs) {
		return nil, nil, fmt.Errorf("%w: expected %d accounts for tenant %s, found %d", ErrBusinessRule, len(sortedIDs), tenantID, len(locked))
	}

	return locked, byID, nil
}

func verifyDraftsZeroSum(drafts []postingDraft, expectedGross int64) error {
	if len(drafts) < 2 {
		return fmt.Errorf("internal invariant violation: expected >= 2 postings, got %d", len(drafts))
	}
	var debits, credits int64
	for _, d := range drafts {
		if d.AmountMinor <= 0 {
			return fmt.Errorf("internal invariant violation: non-positive posting amount %d", d.AmountMinor)
		}
		switch d.Direction {
		case "debit":
			debits += d.AmountMinor
		case "credit":
			credits += d.AmountMinor
		default:
			return fmt.Errorf("internal invariant violation: unknown direction %q", d.Direction)
		}
	}
	if debits != credits || debits != expectedGross {
		return fmt.Errorf("internal zero-sum violation: debits=%d credits=%d gross=%d", debits, credits, expectedGross)
	}
	return nil
}
