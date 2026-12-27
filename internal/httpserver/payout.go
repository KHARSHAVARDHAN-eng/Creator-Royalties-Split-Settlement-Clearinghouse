package httpserver

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"strings"

	"github.com/KHARSHAVARDHAN-eng/Creator-Royalties-Split-Settlement-Clearinghouse/internal/outbox"
	"github.com/KHARSHAVARDHAN-eng/Creator-Royalties-Split-Settlement-Clearinghouse/internal/payout"
)

// PayoutManager handles idempotent payout batch creation and queries.
type PayoutManager interface {
	CreateBatch(ctx context.Context, req payout.CreateBatchRequest) (payout.CreateBatchResult, error)
	GetBatch(ctx context.Context, tenantID, batchID string) (payout.BatchView, error)
	ListBatches(ctx context.Context, filter payout.ListBatchesFilter) (payout.ListBatchesResponse, error)
}

// PayoutSettler triggers crash-safe settlement of a payout batch.
type PayoutSettler interface {
	SettleBatchByID(ctx context.Context, tenantID, batchID string) (payout.BatchView, error)
}

// OutboxManager provides operational inspection and dead-letter requeueing of outbox events.
type OutboxManager interface {
	ListEvents(ctx context.Context, filter outbox.ListFilter) (outbox.ListResponse, error)
	RequeueDeadLetter(ctx context.Context, tenantID, outboxID string) (outbox.EventRecord, error)
}

func (s *Server) handleCreatePayoutBatch(w http.ResponseWriter, r *http.Request) {
	if s.payouts == nil {
		writeError(w, http.StatusServiceUnavailable, "service_unavailable", "payout service is not configured")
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

	var req payout.CreateBatchRequest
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

	res, err := s.payouts.CreateBatch(r.Context(), req)
	if err != nil {
		s.writeDomainError(w, r, "create_payout_batch_failed", err)
		return
	}

	reqID, _ := r.Context().Value(requestIDKey).(string)
	if !res.Replayed {
		s.metrics.RecordPayoutBatchCreated()
	}
	s.logger.Info("payout_batch_created",
		slog.String("request_id", reqID),
		slog.String("tenant_id", res.Batch.TenantID),
		slog.String("batch_id", res.Batch.ID),
		slog.String("batch_reference", res.Batch.BatchReference),
		slog.Int64("total_amount_minor", res.Batch.TotalAmountMinor),
		slog.Int("item_count", res.Batch.ItemCount),
		slog.Bool("replayed", res.Replayed),
	)

	w.Header().Set("Idempotency-Key", idemKey)
	if res.Replayed {
		w.Header().Set("Idempotency-Replayed", "true")
	} else {
		w.Header().Set("Idempotency-Replayed", "false")
	}

	statusCode := res.HTTPStatus
	if statusCode == 0 {
		statusCode = http.StatusCreated
	}
	writeJSON(w, statusCode, res.Batch)
}

func (s *Server) handleListPayoutBatches(w http.ResponseWriter, r *http.Request) {
	if s.payouts == nil {
		writeError(w, http.StatusServiceUnavailable, "service_unavailable", "payout service is not configured")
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

	resp, err := s.payouts.ListBatches(r.Context(), payout.ListBatchesFilter{
		TenantID: q.Get("tenant_id"),
		Status:   q.Get("status"),
		Limit:    limit,
		Offset:   offset,
	})
	if err != nil {
		s.writeDomainError(w, r, "list_payout_batches_failed", err)
		return
	}
	writeJSON(w, http.StatusOK, resp)
}

func (s *Server) handleGetPayoutBatch(w http.ResponseWriter, r *http.Request) {
	if s.payouts == nil {
		writeError(w, http.StatusServiceUnavailable, "service_unavailable", "payout service is not configured")
		return
	}

	resp, err := s.payouts.GetBatch(r.Context(), r.URL.Query().Get("tenant_id"), r.PathValue("batch_id"))
	if err != nil {
		s.writeDomainError(w, r, "get_payout_batch_failed", err)
		return
	}
	writeJSON(w, http.StatusOK, resp)
}

func (s *Server) handleSettlePayoutBatch(w http.ResponseWriter, r *http.Request) {
	if s.settler == nil {
		writeError(w, http.StatusServiceUnavailable, "service_unavailable", "payout settlement worker is not configured")
		return
	}

	resp, err := s.settler.SettleBatchByID(r.Context(), r.URL.Query().Get("tenant_id"), r.PathValue("batch_id"))
	if err != nil {
		s.writeDomainError(w, r, "settle_payout_batch_failed", err)
		return
	}
	writeJSON(w, http.StatusOK, resp)
}

func (s *Server) handleListOutboxEvents(w http.ResponseWriter, r *http.Request) {
	if s.outbox == nil {
		writeError(w, http.StatusServiceUnavailable, "service_unavailable", "outbox service is not configured")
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

	resp, err := s.outbox.ListEvents(r.Context(), outbox.ListFilter{
		TenantID: q.Get("tenant_id"),
		Status:   q.Get("status"),
		Limit:    limit,
		Offset:   offset,
	})
	if err != nil {
		s.writeDomainError(w, r, "list_outbox_events_failed", err)
		return
	}
	writeJSON(w, http.StatusOK, resp)
}

func (s *Server) handleRequeueOutboxEvent(w http.ResponseWriter, r *http.Request) {
	if s.outbox == nil {
		writeError(w, http.StatusServiceUnavailable, "service_unavailable", "outbox service is not configured")
		return
	}

	resp, err := s.outbox.RequeueDeadLetter(r.Context(), r.URL.Query().Get("tenant_id"), r.PathValue("outbox_id"))
	if err != nil {
		s.writeDomainError(w, r, "requeue_outbox_event_failed", err)
		return
	}
	writeJSON(w, http.StatusOK, resp)
}
