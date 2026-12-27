package ledger

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

const (
	defaultPageLimit = 50
	maxPageLimit     = 200
)

// AccountBalance represents a single account's materialized ledger balance snapshot.
type AccountBalance struct {
	ID                string          `json:"id"`
	TenantID          string          `json:"tenant_id"`
	Code              string          `json:"code"`
	Name              string          `json:"name"`
	AccountType       string          `json:"account_type"`
	Role              string          `json:"role"`
	Currency          string          `json:"currency"`
	BalanceMinor      int64           `json:"balance_minor"`
	PostedDebitMinor  int64           `json:"posted_debit_minor"`
	PostedCreditMinor int64           `json:"posted_credit_minor"`
	AllowNegative     bool            `json:"allow_negative"`
	Version           int64           `json:"version"`
	IsActive          bool            `json:"is_active"`
	Metadata          json.RawMessage `json:"metadata"`
	CreatedAt         time.Time       `json:"created_at"`
	UpdatedAt         time.Time       `json:"updated_at"`
}

// AccountsListFilter scopes account balance listing queries.
type AccountsListFilter struct {
	TenantID string
	Role     string
	Currency string
}

// AccountsListResponse is returned by GET /v1/accounts.
type AccountsListResponse struct {
	TenantID string           `json:"tenant_id"`
	Count    int              `json:"count"`
	Accounts []AccountBalance `json:"accounts"`
}

// StatementFilter scopes account statement queries.
type StatementFilter struct {
	TenantID  string
	AccountID string
	From      *time.Time
	To        *time.Time
	Limit     int
	Offset    int
}

// StatementLine represents one immutable posting entry in an account's ledger statement.
type StatementLine struct {
	PostingID       string    `json:"posting_id"`
	JournalEntryID  string    `json:"journal_entry_id"`
	EntryType       string    `json:"entry_type"`
	ReversedEntryID *string   `json:"reversed_entry_id,omitempty"`
	EventID         *string   `json:"event_id,omitempty"`
	ExternalEventID *string   `json:"external_event_id,omitempty"`
	ReferenceID     *string   `json:"reference_id,omitempty"`
	Direction       string    `json:"direction"`
	AmountMinor     int64     `json:"amount_minor"`
	Currency        string    `json:"currency"`
	Memo            *string   `json:"memo,omitempty"`
	Description     string    `json:"description"`
	PostedAt        time.Time `json:"posted_at"`
	CreatedAt       time.Time `json:"created_at"`
}

// AccountStatementResponse is returned by GET /v1/accounts/{account_id}/statement.
type AccountStatementResponse struct {
	Account           AccountBalance  `json:"account"`
	From              *time.Time      `json:"from,omitempty"`
	To                *time.Time      `json:"to,omitempty"`
	PeriodDebitMinor  int64           `json:"period_debit_minor"`
	PeriodCreditMinor int64           `json:"period_credit_minor"`
	TotalCount        int             `json:"total_count"`
	Limit             int             `json:"limit"`
	Offset            int             `json:"offset"`
	HasMore           bool            `json:"has_more"`
	Entries           []StatementLine `json:"entries"`
}

// JournalEntriesFilter scopes journal entry listing queries.
type JournalEntriesFilter struct {
	TenantID  string
	EventID   string
	EntryType string
	Limit     int
	Offset    int
}

// JournalEntryView represents an immutable journal entry hydrated with its balanced postings.
type JournalEntryView struct {
	ID              string          `json:"id"`
	TenantID        string          `json:"tenant_id"`
	EventID         *string         `json:"event_id,omitempty"`
	ExternalEventID *string         `json:"external_event_id,omitempty"`
	EntryType       string          `json:"entry_type"`
	ReversedEntryID *string         `json:"reversed_entry_id,omitempty"`
	Currency        string          `json:"currency"`
	Description     string          `json:"description"`
	ReferenceID     *string         `json:"reference_id,omitempty"`
	IdempotencyKey  *string         `json:"idempotency_key,omitempty"`
	Metadata        json.RawMessage `json:"metadata"`
	PostedAt        time.Time       `json:"posted_at"`
	CreatedAt       time.Time       `json:"created_at"`
	Postings        []PostedLine    `json:"postings"`
}

// JournalEntriesListResponse is returned by GET /v1/journal-entries.
type JournalEntriesListResponse struct {
	TenantID   string             `json:"tenant_id"`
	TotalCount int                `json:"total_count"`
	Limit      int                `json:"limit"`
	Offset     int                `json:"offset"`
	HasMore    bool               `json:"has_more"`
	Entries    []JournalEntryView `json:"entries"`
}

// QueryService provides read-only balance, statement, and journal-entry queries.
type QueryService struct {
	pool *pgxpool.Pool
}

// NewQueryService constructs a QueryService backed by a PostgreSQL pool.
func NewQueryService(pool *pgxpool.Pool) *QueryService {
	return &QueryService{pool: pool}
}

// ListAccounts returns all accounts and materialized balances for a tenant.
func (q *QueryService) ListAccounts(ctx context.Context, filter AccountsListFilter) (AccountsListResponse, error) {
	tenantID, err := validateUUID("tenant_id", filter.TenantID)
	if err != nil {
		return AccountsListResponse{}, err
	}

	role := strings.TrimSpace(filter.Role)
	currency := strings.TrimSpace(filter.Currency)
	if currency != "" && !currencyPattern.MatchString(currency) {
		return AccountsListResponse{}, fmt.Errorf("%w: currency must be a 3-letter uppercase ISO-4217 code", ErrInvalidRequest)
	}

	if err := q.ensureTenantExists(ctx, tenantID); err != nil {
		return AccountsListResponse{}, err
	}

	rows, err := q.pool.Query(ctx, `
		SELECT id, tenant_id, code, name, account_type, role, currency,
		       balance_minor, posted_debit_minor, posted_credit_minor,
		       allow_negative, version, is_active, metadata, created_at, updated_at
		FROM accounts
		WHERE tenant_id = $1
		  AND ($2 = '' OR role = $2)
		  AND ($3 = '' OR currency = $3)
		ORDER BY code ASC
	`, tenantID, role, currency)
	if err != nil {
		return AccountsListResponse{}, fmt.Errorf("list accounts: %w", err)
	}
	defer rows.Close()

	accounts := make([]AccountBalance, 0)
	for rows.Next() {
		a, err := scanAccountBalance(rows)
		if err != nil {
			return AccountsListResponse{}, err
		}
		accounts = append(accounts, a)
	}
	if err := rows.Err(); err != nil {
		return AccountsListResponse{}, fmt.Errorf("iterate accounts: %w", err)
	}

	return AccountsListResponse{
		TenantID: tenantID,
		Count:    len(accounts),
		Accounts: accounts,
	}, nil
}

// GetAccountBalance returns a single tenant-scoped account's current balance snapshot.
func (q *QueryService) GetAccountBalance(ctx context.Context, tenantID, accountID string) (AccountBalance, error) {
	normTenant, err := validateUUID("tenant_id", tenantID)
	if err != nil {
		return AccountBalance{}, err
	}
	normAcct, err := validateUUID("account_id", accountID)
	if err != nil {
		return AccountBalance{}, err
	}

	row := q.pool.QueryRow(ctx, `
		SELECT id, tenant_id, code, name, account_type, role, currency,
		       balance_minor, posted_debit_minor, posted_credit_minor,
		       allow_negative, version, is_active, metadata, created_at, updated_at
		FROM accounts
		WHERE tenant_id = $1 AND id = $2
	`, normTenant, normAcct)

	acct, err := scanAccountBalance(row)
	if errors.Is(err, pgx.ErrNoRows) {
		return AccountBalance{}, fmt.Errorf("%w: account %s not found for tenant %s", ErrNotFound, normAcct, normTenant)
	}
	if err != nil {
		return AccountBalance{}, fmt.Errorf("get account balance: %w", err)
	}
	return acct, nil
}

// GetAccountStatement returns an account's current balance plus paginated immutable posting lines.
func (q *QueryService) GetAccountStatement(ctx context.Context, filter StatementFilter) (AccountStatementResponse, error) {
	acct, err := q.GetAccountBalance(ctx, filter.TenantID, filter.AccountID)
	if err != nil {
		return AccountStatementResponse{}, err
	}

	limit, offset, err := normalizePagination(filter.Limit, filter.Offset)
	if err != nil {
		return AccountStatementResponse{}, err
	}
	if filter.From != nil && filter.To != nil && filter.To.Before(*filter.From) {
		return AccountStatementResponse{}, fmt.Errorf("%w: 'to' must be >= 'from'", ErrInvalidRequest)
	}

	var fromParam, toParam *time.Time
	if filter.From != nil {
		t := filter.From.UTC()
		fromParam = &t
	}
	if filter.To != nil {
		t := filter.To.UTC()
		toParam = &t
	}

	var totalCount int
	var periodDebits, periodCredits int64
	if err := q.pool.QueryRow(ctx, `
		SELECT
			COUNT(*),
			COALESCE(SUM(CASE WHEN p.direction = 'debit'  THEN p.amount_minor ELSE 0 END), 0),
			COALESCE(SUM(CASE WHEN p.direction = 'credit' THEN p.amount_minor ELSE 0 END), 0)
		FROM postings p
		WHERE p.tenant_id = $1
		  AND p.account_id = $2
		  AND ($3::timestamptz IS NULL OR p.created_at >= $3)
		  AND ($4::timestamptz IS NULL OR p.created_at <= $4)
	`, acct.TenantID, acct.ID, fromParam, toParam).Scan(&totalCount, &periodDebits, &periodCredits); err != nil {
		return AccountStatementResponse{}, fmt.Errorf("aggregate account statement: %w", err)
	}

	rows, err := q.pool.Query(ctx, `
		SELECT
			p.id,
			p.journal_entry_id,
			je.entry_type,
			je.reversed_entry_id,
			je.event_id,
			e.external_event_id,
			je.reference_id,
			p.direction,
			p.amount_minor,
			p.currency,
			p.memo,
			je.description,
			je.posted_at,
			p.created_at
		FROM postings p
		JOIN journal_entries je ON je.id = p.journal_entry_id
		LEFT JOIN events e ON e.id = je.event_id
		WHERE p.tenant_id = $1
		  AND p.account_id = $2
		  AND ($3::timestamptz IS NULL OR p.created_at >= $3)
		  AND ($4::timestamptz IS NULL OR p.created_at <= $4)
		ORDER BY p.created_at DESC, p.id DESC
		LIMIT $5 OFFSET $6
	`, acct.TenantID, acct.ID, fromParam, toParam, limit, offset)
	if err != nil {
		return AccountStatementResponse{}, fmt.Errorf("query account statement: %w", err)
	}
	defer rows.Close()

	entries := make([]StatementLine, 0)
	for rows.Next() {
		var line StatementLine
		if err := rows.Scan(
			&line.PostingID,
			&line.JournalEntryID,
			&line.EntryType,
			&line.ReversedEntryID,
			&line.EventID,
			&line.ExternalEventID,
			&line.ReferenceID,
			&line.Direction,
			&line.AmountMinor,
			&line.Currency,
			&line.Memo,
			&line.Description,
			&line.PostedAt,
			&line.CreatedAt,
		); err != nil {
			return AccountStatementResponse{}, fmt.Errorf("scan statement line: %w", err)
		}
		line.Currency = strings.TrimSpace(line.Currency)
		line.PostedAt = line.PostedAt.UTC()
		line.CreatedAt = line.CreatedAt.UTC()
		entries = append(entries, line)
	}
	if err := rows.Err(); err != nil {
		return AccountStatementResponse{}, fmt.Errorf("iterate statement lines: %w", err)
	}

	return AccountStatementResponse{
		Account:           acct,
		From:              fromParam,
		To:                toParam,
		PeriodDebitMinor:  periodDebits,
		PeriodCreditMinor: periodCredits,
		TotalCount:        totalCount,
		Limit:             limit,
		Offset:            offset,
		HasMore:           offset+len(entries) < totalCount,
		Entries:           entries,
	}, nil
}

// ListJournalEntries returns paginated immutable journal entries hydrated with their postings.
func (q *QueryService) ListJournalEntries(ctx context.Context, filter JournalEntriesFilter) (JournalEntriesListResponse, error) {
	tenantID, err := validateUUID("tenant_id", filter.TenantID)
	if err != nil {
		return JournalEntriesListResponse{}, err
	}

	var eventIDParam *string
	if strings.TrimSpace(filter.EventID) != "" {
		eid, err := validateUUID("event_id", filter.EventID)
		if err != nil {
			return JournalEntriesListResponse{}, err
		}
		eventIDParam = &eid
	}
	entryType := strings.TrimSpace(filter.EntryType)

	limit, offset, err := normalizePagination(filter.Limit, filter.Offset)
	if err != nil {
		return JournalEntriesListResponse{}, err
	}

	if err := q.ensureTenantExists(ctx, tenantID); err != nil {
		return JournalEntriesListResponse{}, err
	}

	var totalCount int
	if err := q.pool.QueryRow(ctx, `
		SELECT COUNT(*)
		FROM journal_entries je
		WHERE je.tenant_id = $1
		  AND ($2::uuid IS NULL OR je.event_id = $2)
		  AND ($3 = '' OR je.entry_type = $3)
	`, tenantID, eventIDParam, entryType).Scan(&totalCount); err != nil {
		return JournalEntriesListResponse{}, fmt.Errorf("count journal_entries: %w", err)
	}

	rows, err := q.pool.Query(ctx, `
		SELECT
			je.id, je.tenant_id, je.event_id, e.external_event_id,
			je.entry_type, je.reversed_entry_id, je.currency,
			je.description, je.reference_id, je.idempotency_key,
			je.metadata, je.posted_at, je.created_at
		FROM journal_entries je
		LEFT JOIN events e ON e.id = je.event_id
		WHERE je.tenant_id = $1
		  AND ($2::uuid IS NULL OR je.event_id = $2)
		  AND ($3 = '' OR je.entry_type = $3)
		ORDER BY je.posted_at DESC, je.id DESC
		LIMIT $4 OFFSET $5
	`, tenantID, eventIDParam, entryType, limit, offset)
	if err != nil {
		return JournalEntriesListResponse{}, fmt.Errorf("list journal_entries: %w", err)
	}
	defer rows.Close()

	entries := make([]JournalEntryView, 0)
	entryIDs := make([]string, 0)
	for rows.Next() {
		je, err := scanJournalEntry(rows)
		if err != nil {
			return JournalEntriesListResponse{}, err
		}
		entries = append(entries, je)
		entryIDs = append(entryIDs, je.ID)
	}
	if err := rows.Err(); err != nil {
		return JournalEntriesListResponse{}, fmt.Errorf("iterate journal_entries: %w", err)
	}

	if len(entryIDs) > 0 {
		postingsMap, err := q.loadPostingsByJournalEntryIDs(ctx, tenantID, entryIDs)
		if err != nil {
			return JournalEntriesListResponse{}, err
		}
		for i := range entries {
			entries[i].Postings = postingsMap[entries[i].ID]
		}
	}

	return JournalEntriesListResponse{
		TenantID:   tenantID,
		TotalCount: totalCount,
		Limit:      limit,
		Offset:     offset,
		HasMore:    offset+len(entries) < totalCount,
		Entries:    entries,
	}, nil
}

// GetJournalEntry returns a single tenant-scoped journal entry hydrated with all postings.
func (q *QueryService) GetJournalEntry(ctx context.Context, tenantID, entryID string) (JournalEntryView, error) {
	normTenant, err := validateUUID("tenant_id", tenantID)
	if err != nil {
		return JournalEntryView{}, err
	}
	normEntry, err := validateUUID("entry_id", entryID)
	if err != nil {
		return JournalEntryView{}, err
	}

	row := q.pool.QueryRow(ctx, `
		SELECT
			je.id, je.tenant_id, je.event_id, e.external_event_id,
			je.entry_type, je.reversed_entry_id, je.currency,
			je.description, je.reference_id, je.idempotency_key,
			je.metadata, je.posted_at, je.created_at
		FROM journal_entries je
		LEFT JOIN events e ON e.id = je.event_id
		WHERE je.tenant_id = $1 AND je.id = $2
	`, normTenant, normEntry)

	je, err := scanJournalEntry(row)
	if errors.Is(err, pgx.ErrNoRows) {
		return JournalEntryView{}, fmt.Errorf("%w: journal entry %s not found for tenant %s", ErrNotFound, normEntry, normTenant)
	}
	if err != nil {
		return JournalEntryView{}, fmt.Errorf("get journal_entry: %w", err)
	}

	postingsMap, err := q.loadPostingsByJournalEntryIDs(ctx, normTenant, []string{je.ID})
	if err != nil {
		return JournalEntryView{}, err
	}
	je.Postings = postingsMap[je.ID]
	return je, nil
}

func (q *QueryService) ensureTenantExists(ctx context.Context, tenantID string) error {
	var exists bool
	if err := q.pool.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM tenants WHERE id = $1)`, tenantID).Scan(&exists); err != nil {
		return fmt.Errorf("check tenant exists: %w", err)
	}
	if !exists {
		return fmt.Errorf("%w: tenant %s not found", ErrNotFound, tenantID)
	}
	return nil
}

func (q *QueryService) loadPostingsByJournalEntryIDs(
	ctx context.Context,
	tenantID string,
	entryIDs []string,
) (map[string][]PostedLine, error) {
	rows, err := q.pool.Query(ctx, `
		SELECT
			p.journal_entry_id,
			p.id,
			p.account_id,
			a.code,
			a.role,
			p.direction,
			p.amount_minor,
			p.currency,
			COALESCE(p.memo, '')
		FROM postings p
		JOIN accounts a ON a.id = p.account_id
		WHERE p.tenant_id = $1 AND p.journal_entry_id = ANY($2::uuid[])
		ORDER BY p.journal_entry_id ASC, p.direction DESC, a.code ASC, p.id ASC
	`, tenantID, entryIDs)
	if err != nil {
		return nil, fmt.Errorf("load postings for journal entries: %w", err)
	}
	defer rows.Close()

	result := make(map[string][]PostedLine, len(entryIDs))
	for rows.Next() {
		var jeID string
		var line PostedLine
		if err := rows.Scan(
			&jeID,
			&line.ID,
			&line.AccountID,
			&line.AccountCode,
			&line.Role,
			&line.Direction,
			&line.AmountMinor,
			&line.Currency,
			&line.Memo,
		); err != nil {
			return nil, fmt.Errorf("scan posting line: %w", err)
		}
		line.Currency = strings.TrimSpace(line.Currency)
		result[jeID] = append(result[jeID], line)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate posting lines: %w", err)
	}
	return result, nil
}

type rowScanner interface {
	Scan(dest ...any) error
}

func scanAccountBalance(s rowScanner) (AccountBalance, error) {
	var a AccountBalance
	var metaRaw []byte
	if err := s.Scan(
		&a.ID, &a.TenantID, &a.Code, &a.Name, &a.AccountType, &a.Role, &a.Currency,
		&a.BalanceMinor, &a.PostedDebitMinor, &a.PostedCreditMinor,
		&a.AllowNegative, &a.Version, &a.IsActive, &metaRaw, &a.CreatedAt, &a.UpdatedAt,
	); err != nil {
		return AccountBalance{}, err
	}
	a.Currency = strings.TrimSpace(a.Currency)
	a.CreatedAt = a.CreatedAt.UTC()
	a.UpdatedAt = a.UpdatedAt.UTC()
	if len(metaRaw) == 0 {
		a.Metadata = json.RawMessage(`{}`)
	} else {
		a.Metadata = json.RawMessage(metaRaw)
	}
	return a, nil
}

func scanJournalEntry(s rowScanner) (JournalEntryView, error) {
	var je JournalEntryView
	var metaRaw []byte
	if err := s.Scan(
		&je.ID, &je.TenantID, &je.EventID, &je.ExternalEventID,
		&je.EntryType, &je.ReversedEntryID, &je.Currency,
		&je.Description, &je.ReferenceID, &je.IdempotencyKey,
		&metaRaw, &je.PostedAt, &je.CreatedAt,
	); err != nil {
		return JournalEntryView{}, err
	}
	je.Currency = strings.TrimSpace(je.Currency)
	je.PostedAt = je.PostedAt.UTC()
	je.CreatedAt = je.CreatedAt.UTC()
	if len(metaRaw) == 0 {
		je.Metadata = json.RawMessage(`{}`)
	} else {
		je.Metadata = json.RawMessage(metaRaw)
	}
	je.Postings = []PostedLine{}
	return je, nil
}

func validateUUID(field, raw string) (string, error) {
	v := strings.ToLower(strings.TrimSpace(raw))
	if !uuidPattern.MatchString(v) {
		return "", fmt.Errorf("%w: %s must be a valid UUID", ErrInvalidRequest, field)
	}
	return v, nil
}

func normalizePagination(limit, offset int) (int, int, error) {
	if limit < 0 || limit > maxPageLimit {
		return 0, 0, fmt.Errorf("%w: limit must be between 1 and %d", ErrInvalidRequest, maxPageLimit)
	}
	if limit == 0 {
		limit = defaultPageLimit
	}
	if offset < 0 {
		return 0, 0, fmt.Errorf("%w: offset must be >= 0", ErrInvalidRequest)
	}
	return limit, offset, nil
}
