package payout

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/KHARSHAVARDHAN-eng/Creator-Royalties-Split-Settlement-Clearinghouse/internal/ledger"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

const (
	// CreateBatchEndpoint is persisted in idempotency_keys for payout batch creation.
	CreateBatchEndpoint = "POST /v1/payouts/batches"

	defaultBatchListLimit = 50
	maxBatchListLimit     = 200
)

var (
	// ErrNoEligiblePayables indicates no payable accounts satisfy the payout criteria (HTTP 422).
	ErrNoEligiblePayables = errors.New("no eligible payable accounts with available balance")
	// ErrDuplicateBatchReference indicates batch_reference already exists for the tenant (HTTP 409).
	ErrDuplicateBatchReference = errors.New("batch_reference already exists for tenant")
	// ErrBatchNotSettleable indicates a payout batch is already settled or failed (HTTP 422).
	ErrBatchNotSettleable = errors.New("payout batch is not in a settleable state")
	// ErrBatchLeaseLost indicates another worker reclaimed or finalized the payout batch lease.
	ErrBatchLeaseLost = errors.New("payout batch lease lost to another worker")
)

var (
	uuidPattern     = regexp.MustCompile(`^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$`)
	currencyPattern = regexp.MustCompile(`^[A-Z]{3}$`)
)

// BatchItemRequest explicitly requests a payout of AmountMinor from AccountID.
type BatchItemRequest struct {
	AccountID   string `json:"account_id"`
	AmountMinor int64  `json:"amount_minor"`
}

// CreateBatchRequest creates a pending payout batch either from explicit Items or by auto-sweeping
// eligible payable accounts (optionally scoped by AccountIDs and MinPayoutMinor).
type CreateBatchRequest struct {
	TenantID       string             `json:"tenant_id"`
	IdempotencyKey string             `json:"-"`
	BatchReference string             `json:"batch_reference"`
	Currency       string             `json:"currency"`
	AccountIDs     []string           `json:"account_ids,omitempty"`
	MinPayoutMinor int64              `json:"min_payout_minor,omitempty"`
	Items          []BatchItemRequest `json:"items,omitempty"`
	Metadata       json.RawMessage    `json:"metadata,omitempty"`
}

// BatchItemView represents one recipient payout line inside a payout batch.
type BatchItemView struct {
	ID               string    `json:"id"`
	AccountID        string    `json:"account_id"`
	AccountCode      string    `json:"account_code"`
	Role             string    `json:"role"`
	AmountMinor      int64     `json:"amount_minor"`
	Currency         string    `json:"currency"`
	Status           string    `json:"status"`
	ExternalPayoutID *string   `json:"external_payout_id,omitempty"`
	CreatedAt        time.Time `json:"created_at"`
	UpdatedAt        time.Time `json:"updated_at"`
}

// BatchView represents a payout batch with its items and settlement linkage.
type BatchView struct {
	ID                  string          `json:"id"`
	TenantID            string          `json:"tenant_id"`
	BatchReference      string          `json:"batch_reference"`
	Currency            string          `json:"currency"`
	SettlementAccountID string          `json:"settlement_account_id"`
	Status              string          `json:"status"`
	TotalAmountMinor    int64           `json:"total_amount_minor"`
	ItemCount           int             `json:"item_count"`
	EventID             *string         `json:"event_id,omitempty"`
	JournalEntryID      *string         `json:"journal_entry_id,omitempty"`
	OutboxEventID       string          `json:"outbox_event_id,omitempty"`
	IdempotencyKey      string          `json:"idempotency_key"`
	ProviderBatchID     *string         `json:"provider_batch_id,omitempty"`
	Attempts            int             `json:"attempts"`
	MaxAttempts         int             `json:"max_attempts"`
	LastError           *string         `json:"last_error,omitempty"`
	SettledAt           *time.Time      `json:"settled_at,omitempty"`
	Metadata            json.RawMessage `json:"metadata"`
	CreatedAt           time.Time       `json:"created_at"`
	UpdatedAt           time.Time       `json:"updated_at"`
	Items               []BatchItemView `json:"items"`
}

// CreateBatchResult wraps the HTTP status, replay flag, and created/replayed batch.
type CreateBatchResult struct {
	HTTPStatus int
	Replayed   bool
	Batch      BatchView
}

// ListBatchesFilter scopes GET /v1/payouts/batches queries.
type ListBatchesFilter struct {
	TenantID string
	Status   string
	Limit    int
	Offset   int
}

// ListBatchesResponse is returned by GET /v1/payouts/batches.
type ListBatchesResponse struct {
	TenantID   string      `json:"tenant_id"`
	TotalCount int         `json:"total_count"`
	Limit      int         `json:"limit"`
	Offset     int         `json:"offset"`
	HasMore    bool        `json:"has_more"`
	Batches    []BatchView `json:"batches"`
}

type canonicalCreateBatchRequest struct {
	TenantID       string             `json:"tenant_id"`
	BatchReference string             `json:"batch_reference"`
	Currency       string             `json:"currency"`
	AccountIDs     []string           `json:"account_ids"`
	MinPayoutMinor int64              `json:"min_payout_minor"`
	Items          []BatchItemRequest `json:"items"`
	Metadata       json.RawMessage    `json:"metadata"`
}

// HashCreateBatchRequest produces a deterministic 64-char SHA-256 hex digest over normalized fields.
func HashCreateBatchRequest(req CreateBatchRequest) (string, json.RawMessage, error) {
	canonMeta, err := ledger.CanonicalizePayload(req.Metadata)
	if err != nil {
		return "", nil, err
	}

	acctIDs := make([]string, len(req.AccountIDs))
	for i, id := range req.AccountIDs {
		acctIDs[i] = strings.ToLower(strings.TrimSpace(id))
	}
	slices.Sort(acctIDs)

	items := make([]BatchItemRequest, len(req.Items))
	for i, it := range req.Items {
		items[i] = BatchItemRequest{
			AccountID:   strings.ToLower(strings.TrimSpace(it.AccountID)),
			AmountMinor: it.AmountMinor,
		}
	}
	slices.SortFunc(items, func(a, b BatchItemRequest) int {
		return strings.Compare(a.AccountID, b.AccountID)
	})

	canon := canonicalCreateBatchRequest{
		TenantID:       strings.ToLower(strings.TrimSpace(req.TenantID)),
		BatchReference: strings.TrimSpace(req.BatchReference),
		Currency:       strings.TrimSpace(req.Currency),
		AccountIDs:     acctIDs,
		MinPayoutMinor: req.MinPayoutMinor,
		Items:          items,
		Metadata:       canonMeta,
	}

	encoded, err := json.Marshal(canon)
	if err != nil {
		return "", nil, fmt.Errorf("marshal canonical create batch request: %w", err)
	}
	sum := sha256.Sum256(encoded)
	return hex.EncodeToString(sum[:]), canonMeta, nil
}

// Service manages idempotent payout batch creation and read queries.
type Service struct {
	pool *pgxpool.Pool
}

// NewService constructs a payout Service backed by a PostgreSQL pool.
func NewService(pool *pgxpool.Pool) *Service {
	return &Service{pool: pool}
}

type payableAccountRow struct {
	ID           string
	Code         string
	Role         string
	AccountType  string
	Currency     string
	BalanceMinor int64
	IsActive     bool
}

// CreateBatch atomically validates, deduplicates, locks payable accounts in ascending UUID order,
// guards against double-reserving pending payouts, creates payout_batches + payout_batch_items,
// and emits a transactional outbox event ('payout_batch.created').
func (s *Service) CreateBatch(ctx context.Context, req CreateBatchRequest) (CreateBatchResult, error) {
	norm, err := validateCreateBatchRequest(req)
	if err != nil {
		return CreateBatchResult{}, err
	}

	reqHash, canonMeta, err := HashCreateBatchRequest(norm)
	if err != nil {
		return CreateBatchResult{}, err
	}

	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return CreateBatchResult{}, fmt.Errorf("begin create payout batch tx: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	// 1. Validate tenant is active.
	var tenantStatus string
	err = tx.QueryRow(ctx, `SELECT status FROM tenants WHERE id = $1`, norm.TenantID).Scan(&tenantStatus)
	if errors.Is(err, pgx.ErrNoRows) {
		return CreateBatchResult{}, fmt.Errorf("%w: tenant %s not found", ledger.ErrNotFound, norm.TenantID)
	}
	if err != nil {
		return CreateBatchResult{}, fmt.Errorf("lookup tenant: %w", err)
	}
	if tenantStatus != "active" {
		return CreateBatchResult{}, fmt.Errorf("%w: tenant %s status is %q", ledger.ErrBusinessRule, norm.TenantID, tenantStatus)
	}

	// 2. Atomically claim (tenant_id, idempotency_key) for POST /v1/payouts/batches.
	var idemID string
	err = tx.QueryRow(ctx, `
		INSERT INTO idempotency_keys (tenant_id, idempotency_key, endpoint, request_hash, status)
		VALUES ($1, $2, $3, $4, 'in_progress')
		ON CONFLICT (tenant_id, idempotency_key) DO NOTHING
		RETURNING id
	`, norm.TenantID, norm.IdempotencyKey, CreateBatchEndpoint, reqHash).Scan(&idemID)
	if errors.Is(err, pgx.ErrNoRows) {
		return handleExistingBatchIdempotencyKey(ctx, tx, norm.TenantID, norm.IdempotencyKey, reqHash)
	}
	if err != nil {
		return CreateBatchResult{}, fmt.Errorf("claim payout batch idempotency key: %w", err)
	}

	// 3. Resolve tenant's active settlement outflow account for currency.
	var settlementAcctID string
	err = tx.QueryRow(ctx, `
		SELECT id
		FROM accounts
		WHERE tenant_id = $1 AND currency = $2 AND role = 'settlement' AND is_active = TRUE
		ORDER BY id ASC
		LIMIT 1
	`, norm.TenantID, norm.Currency).Scan(&settlementAcctID)
	if errors.Is(err, pgx.ErrNoRows) {
		return CreateBatchResult{}, fmt.Errorf("%w: no active settlement account found for tenant %s (%s)", ledger.ErrBusinessRule, norm.TenantID, norm.Currency)
	}
	if err != nil {
		return CreateBatchResult{}, fmt.Errorf("lookup settlement account: %w", err)
	}
	settlementAcctID = strings.ToLower(settlementAcctID)

	// 4. Lock candidate payable accounts in strict ascending UUID order to prevent deadlocks
	// and prevent concurrent double-reservation of the same payable balance.
	lockedPayables, err := lockCandidatePayables(ctx, tx, norm)
	if err != nil {
		return CreateBatchResult{}, err
	}

	lockedIDs := make([]string, len(lockedPayables))
	byID := make(map[string]payableAccountRow, len(lockedPayables))
	for i, a := range lockedPayables {
		lockedIDs[i] = a.ID
		byID[a.ID] = a
	}

	// Compute already-reserved amounts in pending/processing batches for these accounts.
	reservedByAcct, err := loadReservedAmounts(ctx, tx, norm.TenantID, lockedIDs)
	if err != nil {
		return CreateBatchResult{}, err
	}

	// 5. Build planned payout items (explicit vs auto-sweep).
	type plannedItem struct {
		acct   payableAccountRow
		amount int64
	}
	var planned []plannedItem
	var totalMinor int64

	if len(norm.Items) > 0 {
		for _, reqItem := range norm.Items {
			acct, ok := byID[reqItem.AccountID]
			if !ok {
				return CreateBatchResult{}, fmt.Errorf("%w: payable account %s not found for tenant", ledger.ErrNotFound, reqItem.AccountID)
			}
			if !acct.IsActive {
				return CreateBatchResult{}, fmt.Errorf("%w: account %s (%s) is inactive", ledger.ErrBusinessRule, acct.ID, acct.Code)
			}
			if acct.Currency != norm.Currency {
				return CreateBatchResult{}, fmt.Errorf("%w: account %s currency %s != batch currency %s", ledger.ErrBusinessRule, acct.ID, acct.Currency, norm.Currency)
			}
			if !isPayableRole(acct.Role) || acct.AccountType != "liability" {
				return CreateBatchResult{}, fmt.Errorf("%w: account %s (%s) is not a payable liability account", ledger.ErrBusinessRule, acct.ID, acct.Code)
			}

			available := acct.BalanceMinor - reservedByAcct[acct.ID]
			if available < reqItem.AmountMinor {
				return CreateBatchResult{}, fmt.Errorf(
					"%w: account %s (%s) available balance %d < requested payout %d (balance=%d, reserved=%d)",
					ledger.ErrInsufficientBalance, acct.ID, acct.Code, available, reqItem.AmountMinor, acct.BalanceMinor, reservedByAcct[acct.ID],
				)
			}
			planned = append(planned, plannedItem{acct: acct, amount: reqItem.AmountMinor})
			totalMinor += reqItem.AmountMinor
		}
	} else {
		minPayout := norm.MinPayoutMinor
		if minPayout <= 0 {
			minPayout = 1
		}
		// Reject explicit account_ids that do not belong to this tenant instead of silently skipping them.
		for _, reqAcctID := range norm.AccountIDs {
			if _, ok := byID[reqAcctID]; !ok {
				return CreateBatchResult{}, fmt.Errorf("%w: payable account %s not found for tenant", ledger.ErrNotFound, reqAcctID)
			}
		}
		for _, acct := range lockedPayables {
			if !acct.IsActive || acct.Currency != norm.Currency || !isPayableRole(acct.Role) || acct.AccountType != "liability" {
				continue
			}
			available := acct.BalanceMinor - reservedByAcct[acct.ID]
			if available >= minPayout {
				planned = append(planned, plannedItem{acct: acct, amount: available})
				totalMinor += available
			}
		}
	}

	if len(planned) == 0 || totalMinor <= 0 {
		return CreateBatchResult{}, ErrNoEligiblePayables
	}

	// Sort items deterministically by AccountID ASC.
	slices.SortFunc(planned, func(a, b plannedItem) int {
		return strings.Compare(a.acct.ID, b.acct.ID)
	})

	// 6. Insert payout_batches row.
	var batch BatchView
	var metaOut []byte
	err = tx.QueryRow(ctx, `
		INSERT INTO payout_batches (
			tenant_id, batch_reference, currency, settlement_account_id,
			status, total_amount_minor, item_count, idempotency_key, metadata
		)
		VALUES ($1, $2, $3, $4, 'pending', $5, $6, $7, $8::jsonb)
		RETURNING id, tenant_id, batch_reference, currency, settlement_account_id,
		          status, total_amount_minor, item_count, idempotency_key,
		          attempts, max_attempts, metadata, created_at, updated_at
	`,
		norm.TenantID, norm.BatchReference, norm.Currency, settlementAcctID,
		totalMinor, len(planned), norm.IdempotencyKey, string(canonMeta),
	).Scan(
		&batch.ID, &batch.TenantID, &batch.BatchReference, &batch.Currency, &batch.SettlementAccountID,
		&batch.Status, &batch.TotalAmountMinor, &batch.ItemCount, &batch.IdempotencyKey,
		&batch.Attempts, &batch.MaxAttempts, &metaOut, &batch.CreatedAt, &batch.UpdatedAt,
	)
	if err != nil {
		var pgErr *pgconn.PgError
		if errors.As(err, &pgErr) && pgErr.Code == "23505" && pgErr.ConstraintName == "uq_payout_batches_tenant_ref" {
			return CreateBatchResult{}, fmt.Errorf("%w: %s", ErrDuplicateBatchReference, norm.BatchReference)
		}
		return CreateBatchResult{}, fmt.Errorf("insert payout_batch: %w", err)
	}
	batch.Currency = strings.TrimSpace(batch.Currency)
	batch.Metadata = json.RawMessage(metaOut)
	batch.CreatedAt = batch.CreatedAt.UTC()
	batch.UpdatedAt = batch.UpdatedAt.UTC()

	// 7. Insert payout_batch_items rows.
	batch.Items = make([]BatchItemView, 0, len(planned))
	for _, p := range planned {
		var item BatchItemView
		err = tx.QueryRow(ctx, `
			INSERT INTO payout_batch_items (
				payout_batch_id, tenant_id, account_id, amount_minor, currency, status
			)
			VALUES ($1, $2, $3, $4, $5, 'pending')
			RETURNING id, account_id, amount_minor, currency, status, created_at, updated_at
		`, batch.ID, norm.TenantID, p.acct.ID, p.amount, norm.Currency).Scan(
			&item.ID, &item.AccountID, &item.AmountMinor, &item.Currency,
			&item.Status, &item.CreatedAt, &item.UpdatedAt,
		)
		if err != nil {
			return CreateBatchResult{}, fmt.Errorf("insert payout_batch_item for %s: %w", p.acct.ID, err)
		}
		item.AccountCode = p.acct.Code
		item.Role = p.acct.Role
		item.Currency = strings.TrimSpace(item.Currency)
		item.CreatedAt = item.CreatedAt.UTC()
		item.UpdatedAt = item.UpdatedAt.UTC()
		batch.Items = append(batch.Items, item)
	}

	// 8. Emit transactional outbox event ('payout_batch.created').
	outboxPayload, err := json.Marshal(map[string]any{
		"payout_batch_id":       batch.ID,
		"batch_reference":       batch.BatchReference,
		"tenant_id":             batch.TenantID,
		"currency":              batch.Currency,
		"settlement_account_id": batch.SettlementAccountID,
		"total_amount_minor":    batch.TotalAmountMinor,
		"item_count":            batch.ItemCount,
		"items":                 batch.Items,
	})
	if err != nil {
		return CreateBatchResult{}, fmt.Errorf("marshal payout_batch.created outbox payload: %w", err)
	}

	if err := tx.QueryRow(ctx, `
		INSERT INTO outbox_events (tenant_id, aggregate_type, aggregate_id, event_type, payload)
		VALUES ($1, 'payout_batch', $2, 'payout_batch.created', $3::jsonb)
		RETURNING id
	`, norm.TenantID, batch.ID, string(outboxPayload)).Scan(&batch.OutboxEventID); err != nil {
		return CreateBatchResult{}, fmt.Errorf("insert payout_batch.created outbox: %w", err)
	}

	// 9. Persist completed idempotency record and commit.
	respBytes, err := json.Marshal(batch)
	if err != nil {
		return CreateBatchResult{}, fmt.Errorf("marshal payout batch response: %w", err)
	}
	if _, err := tx.Exec(ctx, `
		UPDATE idempotency_keys
		SET status = 'completed',
		    response_status = $1,
		    response_body = $2::jsonb,
		    resource_id = $3
		WHERE id = $4
	`, http.StatusCreated, string(respBytes), batch.ID, idemID); err != nil {
		return CreateBatchResult{}, fmt.Errorf("complete payout batch idempotency key: %w", err)
	}

	if err := tx.Commit(ctx); err != nil {
		return CreateBatchResult{}, fmt.Errorf("commit create payout batch tx: %w", err)
	}

	return CreateBatchResult{
		HTTPStatus: http.StatusCreated,
		Replayed:   false,
		Batch:      batch,
	}, nil
}

// GetBatch retrieves a single tenant-scoped payout batch hydrated with its items.
func (s *Service) GetBatch(ctx context.Context, tenantID, batchID string) (BatchView, error) {
	normTenant := strings.ToLower(strings.TrimSpace(tenantID))
	normBatch := strings.ToLower(strings.TrimSpace(batchID))
	if !uuidPattern.MatchString(normTenant) {
		return BatchView{}, fmt.Errorf("%w: tenant_id must be a valid UUID", ledger.ErrInvalidRequest)
	}
	if !uuidPattern.MatchString(normBatch) {
		return BatchView{}, fmt.Errorf("%w: batch_id must be a valid UUID", ledger.ErrInvalidRequest)
	}

	row := s.pool.QueryRow(ctx, `
		SELECT id, tenant_id, batch_reference, currency, settlement_account_id,
		       status, total_amount_minor, item_count, event_id, journal_entry_id,
		       idempotency_key, provider_batch_id, attempts, max_attempts,
		       last_error, settled_at, metadata, created_at, updated_at
		FROM payout_batches
		WHERE tenant_id = $1 AND id = $2
	`, normTenant, normBatch)

	b, err := scanBatchView(row)
	if errors.Is(err, pgx.ErrNoRows) {
		return BatchView{}, fmt.Errorf("%w: payout batch %s not found", ledger.ErrNotFound, normBatch)
	}
	if err != nil {
		return BatchView{}, fmt.Errorf("get payout batch: %w", err)
	}

	itemsMap, err := loadBatchItems(ctx, s.pool, normTenant, []string{b.ID})
	if err != nil {
		return BatchView{}, err
	}
	b.Items = itemsMap[b.ID]
	return b, nil
}

// ListBatches lists paginated tenant-scoped payout batches hydrated with their items.
func (s *Service) ListBatches(ctx context.Context, filter ListBatchesFilter) (ListBatchesResponse, error) {
	normTenant := strings.ToLower(strings.TrimSpace(filter.TenantID))
	if !uuidPattern.MatchString(normTenant) {
		return ListBatchesResponse{}, fmt.Errorf("%w: tenant_id must be a valid UUID", ledger.ErrInvalidRequest)
	}
	status := strings.TrimSpace(filter.Status)
	if status != "" && status != "pending" && status != "processing" && status != "settled" && status != "failed" {
		return ListBatchesResponse{}, fmt.Errorf("%w: invalid payout batch status %q", ledger.ErrInvalidRequest, status)
	}
	limit := filter.Limit
	if limit < 0 || limit > maxBatchListLimit {
		return ListBatchesResponse{}, fmt.Errorf("%w: limit must be between 1 and %d", ledger.ErrInvalidRequest, maxBatchListLimit)
	}
	if limit == 0 {
		limit = defaultBatchListLimit
	}
	if filter.Offset < 0 {
		return ListBatchesResponse{}, fmt.Errorf("%w: offset must be >= 0", ledger.ErrInvalidRequest)
	}

	var exists bool
	if err := s.pool.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM tenants WHERE id = $1)`, normTenant).Scan(&exists); err != nil {
		return ListBatchesResponse{}, fmt.Errorf("check tenant exists: %w", err)
	}
	if !exists {
		return ListBatchesResponse{}, fmt.Errorf("%w: tenant %s not found", ledger.ErrNotFound, normTenant)
	}

	var totalCount int
	if err := s.pool.QueryRow(ctx, `
		SELECT COUNT(*) FROM payout_batches
		WHERE tenant_id = $1 AND ($2 = '' OR status = $2)
	`, normTenant, status).Scan(&totalCount); err != nil {
		return ListBatchesResponse{}, fmt.Errorf("count payout_batches: %w", err)
	}

	rows, err := s.pool.Query(ctx, `
		SELECT id, tenant_id, batch_reference, currency, settlement_account_id,
		       status, total_amount_minor, item_count, event_id, journal_entry_id,
		       idempotency_key, provider_batch_id, attempts, max_attempts,
		       last_error, settled_at, metadata, created_at, updated_at
		FROM payout_batches
		WHERE tenant_id = $1 AND ($2 = '' OR status = $2)
		ORDER BY created_at DESC, id DESC
		LIMIT $3 OFFSET $4
	`, normTenant, status, limit, filter.Offset)
	if err != nil {
		return ListBatchesResponse{}, fmt.Errorf("list payout_batches: %w", err)
	}
	defer rows.Close()

	batches := make([]BatchView, 0)
	ids := make([]string, 0)
	for rows.Next() {
		b, err := scanBatchView(rows)
		if err != nil {
			return ListBatchesResponse{}, err
		}
		batches = append(batches, b)
		ids = append(ids, b.ID)
	}
	if err := rows.Err(); err != nil {
		return ListBatchesResponse{}, fmt.Errorf("iterate payout_batches: %w", err)
	}

	if len(ids) > 0 {
		itemsMap, err := loadBatchItems(ctx, s.pool, normTenant, ids)
		if err != nil {
			return ListBatchesResponse{}, err
		}
		for i := range batches {
			batches[i].Items = itemsMap[batches[i].ID]
		}
	}

	return ListBatchesResponse{
		TenantID:   normTenant,
		TotalCount: totalCount,
		Limit:      limit,
		Offset:     filter.Offset,
		HasMore:    filter.Offset+len(batches) < totalCount,
		Batches:    batches,
	}, nil
}

func validateCreateBatchRequest(req CreateBatchRequest) (CreateBatchRequest, error) {
	req.TenantID = strings.ToLower(strings.TrimSpace(req.TenantID))
	req.IdempotencyKey = strings.TrimSpace(req.IdempotencyKey)
	req.BatchReference = strings.TrimSpace(req.BatchReference)
	req.Currency = strings.TrimSpace(req.Currency)

	if !uuidPattern.MatchString(req.TenantID) {
		return CreateBatchRequest{}, fmt.Errorf("%w: tenant_id must be a valid UUID", ledger.ErrInvalidRequest)
	}
	if req.IdempotencyKey == "" {
		return CreateBatchRequest{}, fmt.Errorf("%w: Idempotency-Key header is required", ledger.ErrInvalidRequest)
	}
	if len(req.IdempotencyKey) > 255 {
		return CreateBatchRequest{}, fmt.Errorf("%w: Idempotency-Key must be <= 255 characters", ledger.ErrInvalidRequest)
	}
	if req.BatchReference == "" {
		return CreateBatchRequest{}, fmt.Errorf("%w: batch_reference is required", ledger.ErrInvalidRequest)
	}
	if !currencyPattern.MatchString(req.Currency) {
		return CreateBatchRequest{}, fmt.Errorf("%w: currency must be a 3-letter uppercase ISO-4217 code", ledger.ErrInvalidRequest)
	}
	if req.MinPayoutMinor < 0 {
		return CreateBatchRequest{}, fmt.Errorf("%w: min_payout_minor must be >= 0", ledger.ErrInvalidRequest)
	}
	if len(req.Items) > 0 && len(req.AccountIDs) > 0 {
		return CreateBatchRequest{}, fmt.Errorf("%w: specify either items or account_ids (auto-sweep), not both", ledger.ErrInvalidRequest)
	}

	seenAccts := make(map[string]struct{})
	for i, id := range req.AccountIDs {
		normID := strings.ToLower(strings.TrimSpace(id))
		if !uuidPattern.MatchString(normID) {
			return CreateBatchRequest{}, fmt.Errorf("%w: account_ids[%d] must be a valid UUID", ledger.ErrInvalidRequest, i)
		}
		if _, dup := seenAccts[normID]; dup {
			return CreateBatchRequest{}, fmt.Errorf("%w: duplicate account_id %s in account_ids", ledger.ErrInvalidRequest, normID)
		}
		seenAccts[normID] = struct{}{}
		req.AccountIDs[i] = normID
	}

	seenItems := make(map[string]struct{})
	for i, it := range req.Items {
		normID := strings.ToLower(strings.TrimSpace(it.AccountID))
		if !uuidPattern.MatchString(normID) {
			return CreateBatchRequest{}, fmt.Errorf("%w: items[%d].account_id must be a valid UUID", ledger.ErrInvalidRequest, i)
		}
		if it.AmountMinor <= 0 {
			return CreateBatchRequest{}, fmt.Errorf("%w: items[%d].amount_minor must be > 0", ledger.ErrInvalidRequest, i)
		}
		if _, dup := seenItems[normID]; dup {
			return CreateBatchRequest{}, fmt.Errorf("%w: duplicate account_id %s in items", ledger.ErrInvalidRequest, normID)
		}
		seenItems[normID] = struct{}{}
		req.Items[i].AccountID = normID
	}

	return req, nil
}

func handleExistingBatchIdempotencyKey(
	ctx context.Context,
	tx pgx.Tx,
	tenantID, idempotencyKey, reqHash string,
) (CreateBatchResult, error) {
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
		return CreateBatchResult{}, fmt.Errorf("lookup existing payout batch idempotency key: %w", err)
	}

	if endpoint != CreateBatchEndpoint || storedHash != reqHash {
		return CreateBatchResult{}, fmt.Errorf("%w: key %q does not match original request hash", ledger.ErrIdempotencyConflict, idempotencyKey)
	}
	if status == "in_progress" {
		return CreateBatchResult{}, fmt.Errorf("%w: key %q", ledger.ErrIdempotencyInProgress, idempotencyKey)
	}
	if status != "completed" || responseStatus == nil || len(responseBody) == 0 {
		return CreateBatchResult{}, fmt.Errorf("%w: key %q has non-replayable status %q", ledger.ErrIdempotencyConflict, idempotencyKey, status)
	}

	var cached BatchView
	if err := json.Unmarshal(responseBody, &cached); err != nil {
		return CreateBatchResult{}, fmt.Errorf("unmarshal cached payout batch response: %w", err)
	}
	return CreateBatchResult{
		HTTPStatus: *responseStatus,
		Replayed:   true,
		Batch:      cached,
	}, nil
}

func lockCandidatePayables(ctx context.Context, tx pgx.Tx, req CreateBatchRequest) ([]payableAccountRow, error) {
	var (
		rows pgx.Rows
		err  error
	)

	var targetIDs []string
	if len(req.Items) > 0 {
		targetIDs = make([]string, len(req.Items))
		for i, it := range req.Items {
			targetIDs[i] = it.AccountID
		}
		slices.Sort(targetIDs)
	} else if len(req.AccountIDs) > 0 {
		targetIDs = slices.Clone(req.AccountIDs)
		slices.Sort(targetIDs)
	}

	if len(targetIDs) > 0 {
		rows, err = tx.Query(ctx, `
			SELECT id, code, role, account_type, currency, balance_minor, is_active
			FROM accounts
			WHERE tenant_id = $1 AND id = ANY($2::uuid[])
			ORDER BY id ASC
			FOR UPDATE
		`, req.TenantID, targetIDs)
	} else {
		rows, err = tx.Query(ctx, `
			SELECT id, code, role, account_type, currency, balance_minor, is_active
			FROM accounts
			WHERE tenant_id = $1
			  AND currency = $2
			  AND account_type = 'liability'
			  AND role IN ('creator', 'producer', 'label')
			  AND is_active = TRUE
			ORDER BY id ASC
			FOR UPDATE
		`, req.TenantID, req.Currency)
	}
	if err != nil {
		return nil, fmt.Errorf("lock payable accounts: %w", err)
	}
	defer rows.Close()

	out := make([]payableAccountRow, 0)
	for rows.Next() {
		var a payableAccountRow
		if err := rows.Scan(&a.ID, &a.Code, &a.Role, &a.AccountType, &a.Currency, &a.BalanceMinor, &a.IsActive); err != nil {
			return nil, fmt.Errorf("scan payable account: %w", err)
		}
		a.ID = strings.ToLower(a.ID)
		a.Currency = strings.TrimSpace(a.Currency)
		out = append(out, a)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate payable accounts: %w", err)
	}
	return out, nil
}

func loadReservedAmounts(ctx context.Context, tx pgx.Tx, tenantID string, accountIDs []string) (map[string]int64, error) {
	reserved := make(map[string]int64, len(accountIDs))
	if len(accountIDs) == 0 {
		return reserved, nil
	}
	rows, err := tx.Query(ctx, `
		SELECT pbi.account_id, COALESCE(SUM(pbi.amount_minor), 0)
		FROM payout_batch_items pbi
		JOIN payout_batches pb ON pb.id = pbi.payout_batch_id
		WHERE pbi.tenant_id = $1
		  AND pbi.account_id = ANY($2::uuid[])
		  AND pb.status IN ('pending', 'processing')
		  AND pbi.status = 'pending'
		GROUP BY pbi.account_id
	`, tenantID, accountIDs)
	if err != nil {
		return nil, fmt.Errorf("query reserved payout amounts: %w", err)
	}
	defer rows.Close()

	for rows.Next() {
		var acctID string
		var sum int64
		if err := rows.Scan(&acctID, &sum); err != nil {
			return nil, fmt.Errorf("scan reserved payout amount: %w", err)
		}
		reserved[strings.ToLower(acctID)] = sum
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate reserved payout amounts: %w", err)
	}
	return reserved, nil
}

func isPayableRole(role string) bool {
	return role == "creator" || role == "producer" || role == "label"
}

type rowScanner interface {
	Scan(dest ...any) error
}

func scanBatchView(s rowScanner) (BatchView, error) {
	var b BatchView
	var metaRaw []byte
	if err := s.Scan(
		&b.ID, &b.TenantID, &b.BatchReference, &b.Currency, &b.SettlementAccountID,
		&b.Status, &b.TotalAmountMinor, &b.ItemCount, &b.EventID, &b.JournalEntryID,
		&b.IdempotencyKey, &b.ProviderBatchID, &b.Attempts, &b.MaxAttempts,
		&b.LastError, &b.SettledAt, &metaRaw, &b.CreatedAt, &b.UpdatedAt,
	); err != nil {
		return BatchView{}, err
	}
	b.Currency = strings.TrimSpace(b.Currency)
	b.CreatedAt = b.CreatedAt.UTC()
	b.UpdatedAt = b.UpdatedAt.UTC()
	if b.SettledAt != nil {
		t := b.SettledAt.UTC()
		b.SettledAt = &t
	}
	if len(metaRaw) == 0 {
		b.Metadata = json.RawMessage(`{}`)
	} else {
		b.Metadata = json.RawMessage(metaRaw)
	}
	b.Items = []BatchItemView{}
	return b, nil
}

func loadBatchItems(ctx context.Context, pool *pgxpool.Pool, tenantID string, batchIDs []string) (map[string][]BatchItemView, error) {
	rows, err := pool.Query(ctx, `
		SELECT pbi.payout_batch_id, pbi.id, pbi.account_id, a.code, a.role,
		       pbi.amount_minor, pbi.currency, pbi.status, pbi.external_payout_id,
		       pbi.created_at, pbi.updated_at
		FROM payout_batch_items pbi
		JOIN accounts a ON a.id = pbi.account_id
		WHERE pbi.tenant_id = $1 AND pbi.payout_batch_id = ANY($2::uuid[])
		ORDER BY pbi.payout_batch_id ASC, a.code ASC
	`, tenantID, batchIDs)
	if err != nil {
		return nil, fmt.Errorf("load payout_batch_items: %w", err)
	}
	defer rows.Close()

	res := make(map[string][]BatchItemView, len(batchIDs))
	for rows.Next() {
		var batchID string
		var it BatchItemView
		if err := rows.Scan(
			&batchID, &it.ID, &it.AccountID, &it.AccountCode, &it.Role,
			&it.AmountMinor, &it.Currency, &it.Status, &it.ExternalPayoutID,
			&it.CreatedAt, &it.UpdatedAt,
		); err != nil {
			return nil, fmt.Errorf("scan payout_batch_item: %w", err)
		}
		it.Currency = strings.TrimSpace(it.Currency)
		it.CreatedAt = it.CreatedAt.UTC()
		it.UpdatedAt = it.UpdatedAt.UTC()
		res[batchID] = append(res[batchID], it)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate payout_batch_items: %w", err)
	}
	return res, nil
}
