package httpserver

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"strings"

	"github.com/KHARSHAVARDHAN-eng/Creator-Royalties-Split-Settlement-Clearinghouse/internal/ledger"
	"github.com/KHARSHAVARDHAN-eng/Creator-Royalties-Split-Settlement-Clearinghouse/internal/outbox"
	"github.com/KHARSHAVARDHAN-eng/Creator-Royalties-Split-Settlement-Clearinghouse/internal/payout"
)

const maxIngestBodyBytes int64 = 1 << 20 // 1 MiB

// EventIngester executes atomic royalty event ingestion.
type EventIngester interface {
	Ingest(ctx context.Context, req ledger.IngestRequest) (ledger.IngestResult, error)
}

// ErrorResponse is the standard structured error envelope for API errors.
type ErrorResponse struct {
	Error ErrorDetail `json:"error"`
}

// ErrorDetail provides a machine-readable code and human-readable message.
type ErrorDetail struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

func (s *Server) handleIngestEvent(w http.ResponseWriter, r *http.Request) {
	if s.ingester == nil {
		writeError(w, http.StatusServiceUnavailable, "service_unavailable", "event ingestion service is not configured")
		return
	}

	idemKey := strings.TrimSpace(r.Header.Get("Idempotency-Key"))
	if idemKey == "" {
		writeError(w, http.StatusBadRequest, "missing_idempotency_key", "Idempotency-Key header is required")
		return
	}

	r.Body = http.MaxBytesReader(w, r.Body, maxIngestBodyBytes)
	dec := json.NewDecoder(r.Body)
	dec.DisallowUnknownFields()

	var req ledger.IngestRequest
	if err := dec.Decode(&req); err != nil {
		var maxBytesErr *http.MaxBytesError
		if errors.As(err, &maxBytesErr) {
			writeError(w, http.StatusRequestEntityTooLarge, "payload_too_large", "request body exceeds 1 MiB limit")
			return
		}
		writeError(w, http.StatusBadRequest, "invalid_json", "malformed JSON request body: "+err.Error())
		return
	}

	// Reject trailing tokens after the primary JSON object.
	var trailing any
	if err := dec.Decode(&trailing); err != io.EOF {
		writeError(w, http.StatusBadRequest, "invalid_json", "request body must contain a single JSON object")
		return
	}

	req.IdempotencyKey = idemKey

	result, err := s.ingester.Ingest(r.Context(), req)
	if err != nil {
		s.writeDomainError(w, r, "event_ingest_failed", err)
		return
	}

	w.Header().Set("Idempotency-Key", idemKey)
	if result.Replayed {
		w.Header().Set("Idempotency-Replayed", "true")
	} else {
		w.Header().Set("Idempotency-Replayed", "false")
	}

	statusCode := result.HTTPStatus
	if statusCode == 0 {
		statusCode = http.StatusCreated
	}
	writeJSON(w, statusCode, result.Response)
}

func (s *Server) writeDomainError(w http.ResponseWriter, r *http.Request, logEvent string, err error) {
	switch {
	case errors.Is(err, ledger.ErrInvalidRequest):
		writeError(w, http.StatusBadRequest, "invalid_request", err.Error())
	case errors.Is(err, ledger.ErrNotFound):
		writeError(w, http.StatusNotFound, "not_found", err.Error())
	case errors.Is(err, ledger.ErrIdempotencyConflict):
		writeError(w, http.StatusConflict, "idempotency_conflict", err.Error())
	case errors.Is(err, ledger.ErrIdempotencyInProgress):
		writeError(w, http.StatusConflict, "idempotency_in_progress", err.Error())
	case errors.Is(err, ledger.ErrDuplicateExternalEvent):
		writeError(w, http.StatusConflict, "duplicate_external_event", err.Error())
	case errors.Is(err, payout.ErrDuplicateBatchReference):
		writeError(w, http.StatusConflict, "duplicate_batch_reference", err.Error())
	case errors.Is(err, ledger.ErrAlreadyReversed):
		writeError(w, http.StatusUnprocessableEntity, "already_reversed", err.Error())
	case errors.Is(err, ledger.ErrReversalExceedsRemaining):
		writeError(w, http.StatusUnprocessableEntity, "reversal_exceeds_remaining", err.Error())
	case errors.Is(err, payout.ErrNoEligiblePayables):
		writeError(w, http.StatusUnprocessableEntity, "no_eligible_payables", err.Error())
	case errors.Is(err, payout.ErrBatchNotSettleable):
		writeError(w, http.StatusUnprocessableEntity, "batch_not_settleable", err.Error())
	case errors.Is(err, outbox.ErrNotDeadLetter):
		writeError(w, http.StatusUnprocessableEntity, "not_dead_letter", err.Error())
	case errors.Is(err, ledger.ErrInsufficientBalance):
		writeError(w, http.StatusUnprocessableEntity, "insufficient_balance", err.Error())
	case errors.Is(err, ledger.ErrBusinessRule):
		writeError(w, http.StatusUnprocessableEntity, "business_rule_violation", err.Error())
	default:
		reqID, _ := r.Context().Value(requestIDKey).(string)
		s.logger.Error(logEvent,
			slog.String("request_id", reqID),
			slog.String("error", err.Error()),
		)
		writeError(w, http.StatusInternalServerError, "internal_error", "internal server error")
	}
}

func writeError(w http.ResponseWriter, statusCode int, code, message string) {
	writeJSON(w, statusCode, ErrorResponse{
		Error: ErrorDetail{
			Code:    code,
			Message: message,
		},
	})
}
