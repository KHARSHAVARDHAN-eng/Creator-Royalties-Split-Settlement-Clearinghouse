package httpserver

import (
	"context"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/KHARSHAVARDHAN-eng/Creator-Royalties-Split-Settlement-Clearinghouse/internal/ledger"
)

// LedgerQuerier provides read-only balance, statement, and journal-entry queries.
type LedgerQuerier interface {
	ListAccounts(ctx context.Context, filter ledger.AccountsListFilter) (ledger.AccountsListResponse, error)
	GetAccountBalance(ctx context.Context, tenantID, accountID string) (ledger.AccountBalance, error)
	GetAccountStatement(ctx context.Context, filter ledger.StatementFilter) (ledger.AccountStatementResponse, error)
	ListJournalEntries(ctx context.Context, filter ledger.JournalEntriesFilter) (ledger.JournalEntriesListResponse, error)
	GetJournalEntry(ctx context.Context, tenantID, entryID string) (ledger.JournalEntryView, error)
}

func (s *Server) handleListAccounts(w http.ResponseWriter, r *http.Request) {
	if s.querier == nil {
		writeError(w, http.StatusServiceUnavailable, "service_unavailable", "ledger query service is not configured")
		return
	}

	q := r.URL.Query()
	resp, err := s.querier.ListAccounts(r.Context(), ledger.AccountsListFilter{
		TenantID: q.Get("tenant_id"),
		Role:     q.Get("role"),
		Currency: q.Get("currency"),
	})
	if err != nil {
		s.writeDomainError(w, r, "list_accounts_failed", err)
		return
	}
	writeJSON(w, http.StatusOK, resp)
}

func (s *Server) handleGetAccountBalance(w http.ResponseWriter, r *http.Request) {
	if s.querier == nil {
		writeError(w, http.StatusServiceUnavailable, "service_unavailable", "ledger query service is not configured")
		return
	}

	tenantID := r.URL.Query().Get("tenant_id")
	accountID := r.PathValue("account_id")

	resp, err := s.querier.GetAccountBalance(r.Context(), tenantID, accountID)
	if err != nil {
		s.writeDomainError(w, r, "get_account_balance_failed", err)
		return
	}
	writeJSON(w, http.StatusOK, resp)
}

func (s *Server) handleGetAccountStatement(w http.ResponseWriter, r *http.Request) {
	if s.querier == nil {
		writeError(w, http.StatusServiceUnavailable, "service_unavailable", "ledger query service is not configured")
		return
	}

	q := r.URL.Query()
	fromTime, err := parseOptionalRFC3339("from", q.Get("from"))
	if err != nil {
		writeError(w, http.StatusBadRequest, "invalid_request", err.Error())
		return
	}
	toTime, err := parseOptionalRFC3339("to", q.Get("to"))
	if err != nil {
		writeError(w, http.StatusBadRequest, "invalid_request", err.Error())
		return
	}
	limit, err := parseOptionalInt("limit", q.Get("limit"))
	if err != nil {
		writeError(w, http.StatusBadRequest, "invalid_request", err.Error())
		return
	}
	offset, err := parseOptionalInt("offset", q.Get("offset"))
	if err != nil {
		writeError(w, http.StatusBadRequest, "invalid_request", err.Error())
		return
	}

	resp, err := s.querier.GetAccountStatement(r.Context(), ledger.StatementFilter{
		TenantID:  q.Get("tenant_id"),
		AccountID: r.PathValue("account_id"),
		From:      fromTime,
		To:        toTime,
		Limit:     limit,
		Offset:    offset,
	})
	if err != nil {
		s.writeDomainError(w, r, "get_account_statement_failed", err)
		return
	}
	writeJSON(w, http.StatusOK, resp)
}

func (s *Server) handleListJournalEntries(w http.ResponseWriter, r *http.Request) {
	if s.querier == nil {
		writeError(w, http.StatusServiceUnavailable, "service_unavailable", "ledger query service is not configured")
		return
	}

	q := r.URL.Query()
	limit, err := parseOptionalInt("limit", q.Get("limit"))
	if err != nil {
		writeError(w, http.StatusBadRequest, "invalid_request", err.Error())
		return
	}
	offset, err := parseOptionalInt("offset", q.Get("offset"))
	if err != nil {
		writeError(w, http.StatusBadRequest, "invalid_request", err.Error())
		return
	}

	resp, err := s.querier.ListJournalEntries(r.Context(), ledger.JournalEntriesFilter{
		TenantID:  q.Get("tenant_id"),
		EventID:   q.Get("event_id"),
		EntryType: q.Get("entry_type"),
		Limit:     limit,
		Offset:    offset,
	})
	if err != nil {
		s.writeDomainError(w, r, "list_journal_entries_failed", err)
		return
	}
	writeJSON(w, http.StatusOK, resp)
}

func (s *Server) handleGetJournalEntry(w http.ResponseWriter, r *http.Request) {
	if s.querier == nil {
		writeError(w, http.StatusServiceUnavailable, "service_unavailable", "ledger query service is not configured")
		return
	}

	tenantID := r.URL.Query().Get("tenant_id")
	entryID := r.PathValue("entry_id")

	resp, err := s.querier.GetJournalEntry(r.Context(), tenantID, entryID)
	if err != nil {
		s.writeDomainError(w, r, "get_journal_entry_failed", err)
		return
	}
	writeJSON(w, http.StatusOK, resp)
}

func parseOptionalRFC3339(name, raw string) (*time.Time, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return nil, nil
	}
	t, err := time.Parse(time.RFC3339Nano, trimmed)
	if err != nil {
		return nil, fmt.Errorf("invalid %s timestamp %q (expected RFC3339)", name, raw)
	}
	utc := t.UTC()
	return &utc, nil
}

func parseOptionalInt(name, raw string) (int, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return 0, nil
	}
	v, err := strconv.Atoi(trimmed)
	if err != nil {
		return 0, fmt.Errorf("invalid integer for %s=%q", name, raw)
	}
	return v, nil
}
