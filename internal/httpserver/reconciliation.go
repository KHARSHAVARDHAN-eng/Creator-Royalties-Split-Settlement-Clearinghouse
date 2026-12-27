package httpserver

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"

	"github.com/KHARSHAVARDHAN-eng/Creator-Royalties-Split-Settlement-Clearinghouse/internal/reconciliation"
)

// ReconciliationManager runs on-demand reconciliation and exposes historical runs and alerts.
type ReconciliationManager interface {
	Run(ctx context.Context, req reconciliation.RunRequest) (reconciliation.RunReport, error)
	GetRun(ctx context.Context, tenantID, runID string) (reconciliation.RunReport, error)
	ListRuns(ctx context.Context, filter reconciliation.ListRunsFilter) (reconciliation.ListRunsResponse, error)
	ListAlerts(ctx context.Context, tenantID string, limit, offset int) (reconciliation.ListAlertsResponse, error)
}

func (s *Server) handleRunReconciliation(w http.ResponseWriter, r *http.Request) {
	if s.reconciliation == nil {
		writeError(w, http.StatusServiceUnavailable, "service_unavailable", "reconciliation service is not configured")
		return
	}

	r.Body = http.MaxBytesReader(w, r.Body, maxIngestBodyBytes)
	dec := json.NewDecoder(r.Body)
	dec.DisallowUnknownFields()

	var req reconciliation.RunRequest
	if err := dec.Decode(&req); err != nil {
		var maxBytesErr *http.MaxBytesError
		if errors.As(err, &maxBytesErr) {
			writeError(w, http.StatusRequestEntityTooLarge, "payload_too_large", "request body exceeds 1 MiB limit")
			return
		}
		writeError(w, http.StatusBadRequest, "invalid_json", "malformed JSON request body: "+err.Error())
		return
	}
	var trailing any
	if err := dec.Decode(&trailing); err != io.EOF {
		writeError(w, http.StatusBadRequest, "invalid_json", "request body must contain a single JSON object")
		return
	}

	report, err := s.reconciliation.Run(r.Context(), req)
	if err != nil {
		s.writeDomainError(w, r, "reconciliation_run_failed", err)
		return
	}
	writeJSON(w, http.StatusCreated, report)
}

func (s *Server) handleListReconciliationRuns(w http.ResponseWriter, r *http.Request) {
	if s.reconciliation == nil {
		writeError(w, http.StatusServiceUnavailable, "service_unavailable", "reconciliation service is not configured")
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

	resp, err := s.reconciliation.ListRuns(r.Context(), reconciliation.ListRunsFilter{
		TenantID: q.Get("tenant_id"),
		Status:   q.Get("status"),
		Limit:    limit,
		Offset:   offset,
	})
	if err != nil {
		s.writeDomainError(w, r, "list_reconciliation_runs_failed", err)
		return
	}
	writeJSON(w, http.StatusOK, resp)
}

func (s *Server) handleGetReconciliationRun(w http.ResponseWriter, r *http.Request) {
	if s.reconciliation == nil {
		writeError(w, http.StatusServiceUnavailable, "service_unavailable", "reconciliation service is not configured")
		return
	}

	resp, err := s.reconciliation.GetRun(r.Context(), r.URL.Query().Get("tenant_id"), r.PathValue("run_id"))
	if err != nil {
		s.writeDomainError(w, r, "get_reconciliation_run_failed", err)
		return
	}
	writeJSON(w, http.StatusOK, resp)
}

func (s *Server) handleListReconciliationAlerts(w http.ResponseWriter, r *http.Request) {
	if s.reconciliation == nil {
		writeError(w, http.StatusServiceUnavailable, "service_unavailable", "reconciliation service is not configured")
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

	resp, err := s.reconciliation.ListAlerts(r.Context(), q.Get("tenant_id"), limit, offset)
	if err != nil {
		s.writeDomainError(w, r, "list_reconciliation_alerts_failed", err)
		return
	}
	writeJSON(w, http.StatusOK, resp)
}

func (s *Server) handleMetrics(w http.ResponseWriter, r *http.Request) {
	if strings.EqualFold(r.URL.Query().Get("format"), "json") ||
		strings.Contains(strings.ToLower(r.Header.Get("Accept")), "application/json") {
		writeJSON(w, http.StatusOK, s.metrics.Snapshot())
		return
	}

	w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
	w.WriteHeader(http.StatusOK)
	s.metrics.WritePrometheus(w)
}
