package ledger

import (
	"encoding/json"
	"errors"
	"math"
	"slices"
	"testing"
	"time"
)

func TestCalculateReversalFullAndPartial(t *testing.T) {
	lines := []ReversibleLine{
		{AccountID: "acct-creator", Role: "creator", RemainingMinor: 51},
		{AccountID: "acct-producer", Role: "producer", RemainingMinor: 20},
		{AccountID: "acct-label", Role: "label", RemainingMinor: 20},
		{AccountID: "acct-platform", Role: "platform", RemainingMinor: 10},
	}

	t.Run("full reversal returns exact remaining balances", func(t *testing.T) {
		res, err := CalculateReversal(101, lines)
		if err != nil {
			t.Fatalf("CalculateReversal(101) error: %v", err)
		}
		want := map[string]int64{
			"acct-creator":  51,
			"acct-producer": 20,
			"acct-label":    20,
			"acct-platform": 10,
		}
		for _, s := range res.Shares {
			if s.AmountMinor != want[s.AccountID] {
				t.Errorf("%s = %d, want %d", s.AccountID, s.AmountMinor, want[s.AccountID])
			}
		}
	})

	t.Run("sequential partial reversals unwind every account to exact zero without rounding drift", func(t *testing.T) {
		// Reversal sequence summing to 101: 33 + 17 + 25 + 26 = 101
		steps := []int64{33, 17, 25, 26}
		remaining := slices.Clone(lines)
		cumulative := map[string]int64{}

		for _, amt := range steps {
			res, err := CalculateReversal(amt, remaining)
			if err != nil {
				t.Fatalf("CalculateReversal(%d) error: %v", amt, err)
			}
			var stepSum int64
			for i, s := range res.Shares {
				if s.AmountMinor < 0 || s.AmountMinor > remaining[i].RemainingMinor {
					t.Fatalf("share %s=%d out of bounds [0, %d]", s.AccountID, s.AmountMinor, remaining[i].RemainingMinor)
				}
				stepSum += s.AmountMinor
				remaining[i].RemainingMinor -= s.AmountMinor
				cumulative[s.AccountID] += s.AmountMinor
			}
			if stepSum != amt {
				t.Fatalf("step sum = %d, want %d", stepSum, amt)
			}
		}

		for _, orig := range lines {
			if cumulative[orig.AccountID] != orig.RemainingMinor {
				t.Errorf("cumulative reversed for %s = %d, want exact original %d", orig.AccountID, cumulative[orig.AccountID], orig.RemainingMinor)
			}
		}
		for _, r := range remaining {
			if r.RemainingMinor != 0 {
				t.Errorf("leftover remaining for %s = %d, want 0", r.AccountID, r.RemainingMinor)
			}
		}
	})

	t.Run("partial reversal including suspense_rounding unwinds cleanly to zero", func(t *testing.T) {
		withSuspense := []ReversibleLine{
			{AccountID: "acct-1", Role: "creator", RemainingMinor: 33},
			{AccountID: "acct-2", Role: "producer", RemainingMinor: 33},
			{AccountID: "acct-3", Role: "label", RemainingMinor: 33},
			{AccountID: "acct-susp", Role: "suspense_rounding", RemainingMinor: 1},
		}
		r1, err := CalculateReversal(50, withSuspense)
		if err != nil {
			t.Fatalf("step 1 error: %v", err)
		}
		next := make([]ReversibleLine, len(withSuspense))
		for i, s := range r1.Shares {
			next[i] = ReversibleLine{
				AccountID:      s.AccountID,
				Role:           s.Role,
				RemainingMinor: s.RemainingMinor - s.AmountMinor,
			}
		}
		r2, err := CalculateReversal(50, next)
		if err != nil {
			t.Fatalf("step 2 error: %v", err)
		}
		for i := range withSuspense {
			total := r1.Shares[i].AmountMinor + r2.Shares[i].AmountMinor
			if total != withSuspense[i].RemainingMinor {
				t.Errorf("%s total reversed=%d, want %d", withSuspense[i].AccountID, total, withSuspense[i].RemainingMinor)
			}
		}
	})

	t.Run("permutation invariance and large int64 overflow safety", func(t *testing.T) {
		bigLines := []ReversibleLine{
			{AccountID: "acct-a", RemainingMinor: math.MaxInt64 / 4},
			{AccountID: "acct-b", RemainingMinor: math.MaxInt64 / 4},
			{AccountID: "acct-c", RemainingMinor: math.MaxInt64/4 - 1},
		}
		revLines := slices.Clone(bigLines)
		slices.Reverse(revLines)

		amt := int64(math.MaxInt64 / 3)
		r1, err := CalculateReversal(amt, bigLines)
		if err != nil {
			t.Fatalf("forward big reversal error: %v", err)
		}
		r2, err := CalculateReversal(amt, revLines)
		if err != nil {
			t.Fatalf("reversed big reversal error: %v", err)
		}

		m1 := map[string]int64{}
		var sum int64
		for _, s := range r1.Shares {
			m1[s.AccountID] = s.AmountMinor
			sum += s.AmountMinor
		}
		if sum != amt {
			t.Fatalf("big sum=%d, want %d", sum, amt)
		}
		for _, s := range r2.Shares {
			if m1[s.AccountID] != s.AmountMinor {
				t.Fatalf("permutation mismatch on %s: %d vs %d", s.AccountID, m1[s.AccountID], s.AmountMinor)
			}
		}
	})

	t.Run("boundary and validation errors", func(t *testing.T) {
		if _, err := CalculateReversal(0, lines); !errors.Is(err, ErrInvalidRequest) {
			t.Errorf("zero amount err=%v, want ErrInvalidRequest", err)
		}
		if _, err := CalculateReversal(-5, lines); !errors.Is(err, ErrInvalidRequest) {
			t.Errorf("negative amount err=%v, want ErrInvalidRequest", err)
		}
		if _, err := CalculateReversal(102, lines); !errors.Is(err, ErrReversalExceedsRemaining) {
			t.Errorf("exceeds remaining err=%v, want ErrReversalExceedsRemaining", err)
		}
		if _, err := CalculateReversal(1, []ReversibleLine{{AccountID: "a", RemainingMinor: 0}}); !errors.Is(err, ErrAlreadyReversed) {
			t.Errorf("zero remaining err=%v, want ErrAlreadyReversed", err)
		}
		if _, err := CalculateReversal(1, nil); !errors.Is(err, ErrAlreadyReversed) {
			t.Errorf("empty lines err=%v, want ErrAlreadyReversed", err)
		}
	})
}

func TestHashReverseRequestDeterminism(t *testing.T) {
	tsUTC := time.Date(2026, 12, 28, 1, 0, 0, 0, time.UTC)
	tsIST := tsUTC.In(time.FixedZone("IST", 5*3600+30*60))
	amt := int64(50)

	r1 := ReverseRequest{
		TenantID:        "11111111-1111-4111-8111-111111111111",
		OriginalEventID: "AAAAAAAA-AAAA-4AAA-8AAA-AAAAAAAAAAAA",
		ExternalEventID: "ref-1",
		ReversalType:    "REFUND",
		AmountMinor:     &amt,
		OccurredAt:      &tsUTC,
		Reason:          "partial refund",
		Payload:         json.RawMessage(`{"z": 1, "a": 2}`),
	}
	r2 := ReverseRequest{
		TenantID:        "11111111-1111-4111-8111-111111111111",
		OriginalEventID: "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa",
		ExternalEventID: "ref-1",
		ReversalType:    "refund",
		AmountMinor:     &amt,
		OccurredAt:      &tsIST,
		Reason:          "partial refund",
		Payload:         json.RawMessage(`{"a":2,"z":1}`),
	}

	h1, _, err := HashReverseRequest(r1)
	if err != nil {
		t.Fatalf("HashReverseRequest(r1): %v", err)
	}
	h2, _, err := HashReverseRequest(r2)
	if err != nil {
		t.Fatalf("HashReverseRequest(r2): %v", err)
	}
	if len(h1) != 64 || h1 != h2 {
		t.Fatalf("hashes mismatch: h1=%s h2=%s", h1, h2)
	}

	// Nil AmountMinor (full reversal) must hash differently from explicit AmountMinor.
	r3 := r2
	r3.AmountMinor = nil
	h3, _, err := HashReverseRequest(r3)
	if err != nil {
		t.Fatalf("HashReverseRequest(r3): %v", err)
	}
	if h3 == h1 {
		t.Errorf("nil vs non-nil amount_minor produced identical hash %s", h3)
	}
}
