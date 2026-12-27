package ledger

import (
	"encoding/json"
	"testing"
	"time"
)

func BenchmarkCalculateSplit4Party(b *testing.B) {
	allocs := []SplitAllocation{
		{AccountID: "22222222-2222-4222-8222-222222222205", Role: "creator", BPS: 5000, Priority: 1},
		{AccountID: "22222222-2222-4222-8222-222222222206", Role: "producer", BPS: 2000, Priority: 2},
		{AccountID: "22222222-2222-4222-8222-222222222207", Role: "label", BPS: 2000, Priority: 3},
		{AccountID: "22222222-2222-4222-8222-222222222208", Role: "platform", BPS: 1000, Priority: 4},
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := CalculateSplit(int64(101+i%1000), allocs); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkCalculateSplitSuspense9999(b *testing.B) {
	allocs := []SplitAllocation{
		{AccountID: "22222222-2222-4222-8222-222222222205", Role: "creator", BPS: 3334, Priority: 1},
		{AccountID: "22222222-2222-4222-8222-222222222206", Role: "producer", BPS: 3333, Priority: 2},
		{AccountID: "22222222-2222-4222-8222-222222222207", Role: "label", BPS: 3332, Priority: 3},
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := CalculateSplit(int64(101+i%1000), allocs); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkCalculateReversalPartial(b *testing.B) {
	lines := []ReversibleLine{
		{AccountID: "22222222-2222-4222-8222-222222222205", Role: "creator", RemainingMinor: 5100},
		{AccountID: "22222222-2222-4222-8222-222222222206", Role: "producer", RemainingMinor: 2000},
		{AccountID: "22222222-2222-4222-8222-222222222207", Role: "label", RemainingMinor: 2000},
		{AccountID: "22222222-2222-4222-8222-222222222208", Role: "platform", RemainingMinor: 1000},
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := CalculateReversal(int64(50+i%5000), lines); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkHashIngestRequest(b *testing.B) {
	ts := time.Date(2026, 12, 28, 0, 0, 0, 0, time.UTC)
	req := IngestRequest{
		TenantID:         "11111111-1111-4111-8111-111111111111",
		ExternalEventID:  "dsp-spotify-bench-001",
		SplitRuleCode:    "default_royalty_split",
		GrossAmountMinor: 1001,
		Currency:         "USD",
		OccurredAt:       &ts,
		Payload:          json.RawMessage(`{"dsp":"spotify","track_id":"trk_991","territory":"US","streams":1420}`),
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, _, err := HashIngestRequest(req); err != nil {
			b.Fatal(err)
		}
	}
}
