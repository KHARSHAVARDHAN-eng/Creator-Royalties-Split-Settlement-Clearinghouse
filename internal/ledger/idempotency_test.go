package ledger

import (
	"encoding/json"
	"testing"
	"time"
)

func TestHashIngestRequestDeterminism(t *testing.T) {
	tsUTC := time.Date(2026, 12, 28, 0, 0, 0, 0, time.UTC)
	tsIST := tsUTC.In(time.FixedZone("IST", 5*3600+30*60))

	base := IngestRequest{
		TenantID:         "11111111-1111-4111-8111-111111111111",
		ExternalEventID:  "dsp-evt-1",
		EventType:        "", // defaults to royalty_earned
		SplitRuleCode:    "default_royalty_split",
		GrossAmountMinor: 1000,
		Currency:         "USD",
		OccurredAt:       &tsUTC,
		Description:      "Q4 streaming royalties",
		Payload:          json.RawMessage(`{ "dsp": "spotify", "streams": 123456789012345, "nested": {"b": 2, "a": 1} }`),
	}

	equivalent := IngestRequest{
		TenantID:         " 11111111-1111-4111-8111-111111111111 ",
		ExternalEventID:  "dsp-evt-1",
		EventType:        "royalty_earned",
		SplitRuleCode:    "default_royalty_split",
		GrossAmountMinor: 1000,
		Currency:         "USD",
		OccurredAt:       &tsIST,
		Description:      "Q4 streaming royalties",
		Payload:          json.RawMessage(`{"nested":{"a":1,"b":2},"streams":123456789012345,"dsp":"spotify"}`),
	}

	h1, p1, err := HashIngestRequest(base)
	if err != nil {
		t.Fatalf("HashIngestRequest(base) error: %v", err)
	}
	h2, p2, err := HashIngestRequest(equivalent)
	if err != nil {
		t.Fatalf("HashIngestRequest(equivalent) error: %v", err)
	}

	if len(h1) != 64 {
		t.Fatalf("hash length = %d, want 64", len(h1))
	}
	if h1 != h2 {
		t.Errorf("equivalent requests produced different hashes:\n h1=%s\n h2=%s", h1, h2)
	}
	if string(p1) != string(p2) {
		t.Errorf("canonical payloads differ:\n p1=%s\n p2=%s", p1, p2)
	}

	// Changing any single field must change the hash.
	mutated := base
	mutated.GrossAmountMinor = 1001
	h3, _, err := HashIngestRequest(mutated)
	if err != nil {
		t.Fatalf("HashIngestRequest(mutated) error: %v", err)
	}
	if h3 == h1 {
		t.Errorf("mutating gross_amount_minor produced identical hash %s", h3)
	}

	mutatedPayload := base
	mutatedPayload.Payload = json.RawMessage(`{"dsp":"apple_music","streams":123456789012345,"nested":{"a":1,"b":2}}`)
	h4, _, err := HashIngestRequest(mutatedPayload)
	if err != nil {
		t.Fatalf("HashIngestRequest(mutatedPayload) error: %v", err)
	}
	if h4 == h1 {
		t.Errorf("mutating payload produced identical hash %s", h4)
	}
}

func TestCanonicalizePayloadValidation(t *testing.T) {
	// Empty and null normalize to {}
	for _, raw := range []json.RawMessage{nil, json.RawMessage(``), json.RawMessage(`   `), json.RawMessage(`null`)} {
		got, err := CanonicalizePayload(raw)
		if err != nil {
			t.Fatalf("CanonicalizePayload(%q) unexpected error: %v", raw, err)
		}
		if string(got) != `{}` {
			t.Errorf("CanonicalizePayload(%q) = %s, want {}", raw, got)
		}
	}

	// Non-object or malformed JSON must be rejected
	for _, raw := range []json.RawMessage{
		json.RawMessage(`[1,2,3]`),
		json.RawMessage(`"hello"`),
		json.RawMessage(`{"a":1} {"b":2}`),
		json.RawMessage(`{invalid`),
	} {
		if _, err := CanonicalizePayload(raw); err == nil {
			t.Errorf("CanonicalizePayload(%q) succeeded, want error", raw)
		}
	}
}
