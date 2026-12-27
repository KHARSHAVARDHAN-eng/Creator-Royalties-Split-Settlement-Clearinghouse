package ledger

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"strings"
	"time"
)

// canonicalIngestRequest defines the deterministic representation hashed for idempotency verification.
// Server-generated defaults (such as current timestamps when occurred_at is omitted) are excluded
// so identical client retries always produce the exact same SHA-256 digest.
type canonicalIngestRequest struct {
	TenantID         string          `json:"tenant_id"`
	ExternalEventID  string          `json:"external_event_id"`
	EventType        string          `json:"event_type"`
	SplitRuleID      string          `json:"split_rule_id"`
	SplitRuleCode    string          `json:"split_rule_code"`
	GrossAmountMinor int64           `json:"gross_amount_minor"`
	Currency         string          `json:"currency"`
	OccurredAt       string          `json:"occurred_at"`
	Description      string          `json:"description"`
	Payload          json.RawMessage `json:"payload"`
}

// CanonicalizePayload validates raw JSON payload bytes and serializes them deterministically
// (sorted object keys, no extraneous whitespace, preserving exact integer precision).
// Empty or JSON null payloads normalize to "{}".
func CanonicalizePayload(raw json.RawMessage) (json.RawMessage, error) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return json.RawMessage(`{}`), nil
	}

	dec := json.NewDecoder(bytes.NewReader(trimmed))
	dec.UseNumber()

	var val any
	if err := dec.Decode(&val); err != nil {
		return nil, fmt.Errorf("%w: invalid payload JSON: %v", ErrInvalidRequest, err)
	}
	// Ensure no trailing garbage tokens after the JSON value.
	var extra any
	if err := dec.Decode(&extra); err != io.EOF {
		return nil, fmt.Errorf("%w: payload must contain a single JSON value", ErrInvalidRequest)
	}

	if val == nil {
		return json.RawMessage(`{}`), nil
	}
	if _, ok := val.(map[string]any); !ok {
		return nil, fmt.Errorf("%w: payload must be a JSON object", ErrInvalidRequest)
	}

	canonical, err := json.Marshal(val)
	if err != nil {
		return nil, fmt.Errorf("marshal canonical payload: %w", err)
	}
	return json.RawMessage(canonical), nil
}

// HashIngestRequest computes a lowercase 64-character SHA-256 hex digest over the normalized
// ingestion request fields. Semantically identical requests with different JSON key order,
// formatting, or timezone offset for the same instant produce identical hashes.
func HashIngestRequest(req IngestRequest) (string, json.RawMessage, error) {
	canonicalPayload, err := CanonicalizePayload(req.Payload)
	if err != nil {
		return "", nil, err
	}

	eventType := strings.TrimSpace(req.EventType)
	if eventType == "" {
		eventType = EventTypeRoyaltyEarned
	}

	occurredAt := ""
	if req.OccurredAt != nil {
		occurredAt = req.OccurredAt.UTC().Format(time.RFC3339Nano)
	}

	canon := canonicalIngestRequest{
		TenantID:         strings.TrimSpace(req.TenantID),
		ExternalEventID:  strings.TrimSpace(req.ExternalEventID),
		EventType:        eventType,
		SplitRuleID:      strings.TrimSpace(req.SplitRuleID),
		SplitRuleCode:    strings.TrimSpace(req.SplitRuleCode),
		GrossAmountMinor: req.GrossAmountMinor,
		Currency:         strings.TrimSpace(req.Currency),
		OccurredAt:       occurredAt,
		Description:      strings.TrimSpace(req.Description),
		Payload:          canonicalPayload,
	}

	encoded, err := json.Marshal(canon)
	if err != nil {
		return "", nil, fmt.Errorf("marshal canonical request: %w", err)
	}

	sum := sha256.Sum256(encoded)
	return hex.EncodeToString(sum[:]), canonicalPayload, nil
}
