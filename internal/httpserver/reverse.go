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
)

// EventReverser executes atomic full and partial contra-entry reversals.
type EventReverser interface {
	Reverse(ctx context.Context, req ledger.ReverseRequest) (ledger.ReverseResult, error)
}

func (s *Server) handleReverseEvent(w http.ResponseWriter, r *http.Request) {
	if s.reverser == nil {
		writeError(w, http.StatusServiceUnavailable, "service_unavailable", "event reversal service is not configured")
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

	var req ledger.ReverseRequest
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

	req.IdempotencyKey = idemKey

	result, err := s.reverser.Reverse(r.Context(), req)
	if err != nil {
		if errors.Is(err, ledger.ErrIdempotencyConflict) || errors.Is(err, ledger.ErrDuplicateExternalEvent) || errors.Is(err, ledger.ErrIdempotencyInProgress) {
			s.metrics.RecordReversal("conflict", 0)
		} else {
			s.metrics.RecordReversal("error", 0)
		}
		s.writeDomainError(w, r, "event_reverse_failed", err)
		return
	}

	reqID, _ := r.Context().Value(requestIDKey).(string)
	if result.Replayed {
		s.metrics.RecordReversal("replayed", 0)
	} else {
		s.metrics.RecordReversal("created", result.Response.ReversedAmountMinor)
	}
	s.logger.Info("royalty_event_reversed",
		slog.String("request_id", reqID),
		slog.String("tenant_id", result.Response.TenantID),
		slog.String("reversal_event_id", result.Response.ReversalEventID),
		slog.String("original_event_id", result.Response.OriginalEventID),
		slog.String("journal_entry_id", result.Response.JournalEntryID),
		slog.String("reversal_type", result.Response.ReversalType),
		slog.Int64("reversed_amount_minor", result.Response.ReversedAmountMinor),
		slog.String("original_event_status", result.Response.OriginalEventStatus),
		slog.Bool("replayed", result.Replayed),
	)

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
