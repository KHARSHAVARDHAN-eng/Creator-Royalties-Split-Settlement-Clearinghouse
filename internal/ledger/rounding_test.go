package ledger

import (
	"math"
	"slices"
	"testing"
)

func TestCalculateSplitExact(t *testing.T) {
	allocs := []SplitAllocation{
		{AccountID: "acct-creator", Role: "creator", BPS: 5000, Priority: 1},
		{AccountID: "acct-producer", Role: "producer", BPS: 2000, Priority: 2},
		{AccountID: "acct-label", Role: "label", BPS: 2000, Priority: 3},
		{AccountID: "acct-platform", Role: "platform", BPS: 1000, Priority: 4},
	}

	res, err := CalculateSplit(1000, allocs)
	if err != nil {
		t.Fatalf("CalculateSplit error: %v", err)
	}
	if res.RoundingSuspenseMinor != 0 {
		t.Errorf("RoundingSuspenseMinor = %d, want 0", res.RoundingSuspenseMinor)
	}
	if res.AllocatedMinor != 1000 {
		t.Errorf("AllocatedMinor = %d, want 1000", res.AllocatedMinor)
	}

	want := map[string]int64{
		"acct-creator":  500,
		"acct-producer": 200,
		"acct-label":    200,
		"acct-platform": 100,
	}
	for _, s := range res.Shares {
		if s.AmountMinor != want[s.AccountID] {
			t.Errorf("%s AmountMinor = %d, want %d", s.AccountID, s.AmountMinor, want[s.AccountID])
		}
		if s.BonusMinor != 0 {
			t.Errorf("%s BonusMinor = %d, want 0", s.AccountID, s.BonusMinor)
		}
	}
}

func TestCalculateSplitLargestRemainderAndPriorityTieBreak(t *testing.T) {
	allocs := []SplitAllocation{
		{AccountID: "acct-creator", Role: "creator", BPS: 5000, Priority: 1},
		{AccountID: "acct-producer", Role: "producer", BPS: 2000, Priority: 2},
		{AccountID: "acct-label", Role: "label", BPS: 2000, Priority: 3},
		{AccountID: "acct-platform", Role: "platform", BPS: 1000, Priority: 4},
	}

	t.Run("101 cents awards single remainder to creator (r=5000)", func(t *testing.T) {
		res, err := CalculateSplit(101, allocs)
		if err != nil {
			t.Fatalf("CalculateSplit error: %v", err)
		}
		want := map[string]int64{
			"acct-creator":  51,
			"acct-producer": 20,
			"acct-label":    20,
			"acct-platform": 10,
		}
		assertSharesMatch(t, res, 101, 0, want)
	})

	t.Run("3 cents awards 2 bonus units to producer and label (r=6000 > r=5000)", func(t *testing.T) {
		// Exact: 1.50, 0.60, 0.60, 0.30 -> floors: 1, 0, 0, 0 -> bonus to producer & label
		res, err := CalculateSplit(3, allocs)
		if err != nil {
			t.Fatalf("CalculateSplit error: %v", err)
		}
		want := map[string]int64{
			"acct-creator":  1,
			"acct-producer": 1,
			"acct-label":    1,
			"acct-platform": 0,
		}
		assertSharesMatch(t, res, 3, 0, want)
	})

	t.Run("2 cents tie-breaks producer vs label (both r=4000) using priority ASC", func(t *testing.T) {
		// Exact: 1.00, 0.40, 0.40, 0.20 -> floors: 1, 0, 0, 0 -> producer (prio 2) beats label (prio 3)
		res, err := CalculateSplit(2, allocs)
		if err != nil {
			t.Fatalf("CalculateSplit error: %v", err)
		}
		want := map[string]int64{
			"acct-creator":  1,
			"acct-producer": 1,
			"acct-label":    0,
			"acct-platform": 0,
		}
		assertSharesMatch(t, res, 2, 0, want)
	})

	t.Run("1 cent awards single minor unit to creator", func(t *testing.T) {
		res, err := CalculateSplit(1, allocs)
		if err != nil {
			t.Fatalf("CalculateSplit error: %v", err)
		}
		want := map[string]int64{
			"acct-creator":  1,
			"acct-producer": 0,
			"acct-label":    0,
			"acct-platform": 0,
		}
		assertSharesMatch(t, res, 1, 0, want)
	})

	t.Run("equal remainder and equal priority tie-breaks by account_id ASC", func(t *testing.T) {
		tied := []SplitAllocation{
			{AccountID: "acct-z", BPS: 5000, Priority: 0},
			{AccountID: "acct-a", BPS: 5000, Priority: 0},
		}
		res, err := CalculateSplit(1, tied)
		if err != nil {
			t.Fatalf("CalculateSplit error: %v", err)
		}
		want := map[string]int64{
			"acct-a": 1,
			"acct-z": 0,
		}
		assertSharesMatch(t, res, 1, 0, want)
	})
}

func TestCalculateSplitSuspenseRounding(t *testing.T) {
	t.Run("3-way equal 3333/3333/3333 (9999 bps) routes 1 residual cent to suspense_rounding", func(t *testing.T) {
		allocs := []SplitAllocation{
			{AccountID: "acct-1", Role: "creator", BPS: 3333, Priority: 1},
			{AccountID: "acct-2", Role: "producer", BPS: 3333, Priority: 2},
			{AccountID: "acct-3", Role: "label", BPS: 3333, Priority: 3},
		}
		res, err := CalculateSplit(100, allocs)
		if err != nil {
			t.Fatalf("CalculateSplit error: %v", err)
		}
		want := map[string]int64{
			"acct-1": 33,
			"acct-2": 33,
			"acct-3": 33,
		}
		assertSharesMatch(t, res, 99, 1, want)
	})

	t.Run("3334/3333/3332 (9999 bps) on 101 cents exercises BOTH largest-remainder and suspense_rounding", func(t *testing.T) {
		// Exact: 33.6734, 33.6633, 33.6532; target = floor(101*9999/10000) = 100; suspense = 1
		// Bonus +1 goes to acct-1 (r=6734) -> 34, 33, 33 + suspense 1 = 101.
		allocs := []SplitAllocation{
			{AccountID: "acct-1", Role: "creator", BPS: 3334, Priority: 1},
			{AccountID: "acct-2", Role: "producer", BPS: 3333, Priority: 2},
			{AccountID: "acct-3", Role: "label", BPS: 3332, Priority: 3},
		}
		res, err := CalculateSplit(101, allocs)
		if err != nil {
			t.Fatalf("CalculateSplit error: %v", err)
		}
		want := map[string]int64{
			"acct-1": 34,
			"acct-2": 33,
			"acct-3": 33,
		}
		assertSharesMatch(t, res, 100, 1, want)
	})

	t.Run("1 cent on 9999 bps routes entire 1 cent to suspense_rounding", func(t *testing.T) {
		allocs := []SplitAllocation{
			{AccountID: "acct-1", BPS: 3333},
			{AccountID: "acct-2", BPS: 3333},
			{AccountID: "acct-3", BPS: 3333},
		}
		res, err := CalculateSplit(1, allocs)
		if err != nil {
			t.Fatalf("CalculateSplit error: %v", err)
		}
		want := map[string]int64{
			"acct-1": 0,
			"acct-2": 0,
			"acct-3": 0,
		}
		assertSharesMatch(t, res, 0, 1, want)
	})
}

func TestCalculateSplitPermutationInvarianceAndOverflowSafety(t *testing.T) {
	forward := []SplitAllocation{
		{AccountID: "acct-a", BPS: 3334, Priority: 1},
		{AccountID: "acct-b", BPS: 3333, Priority: 2},
		{AccountID: "acct-c", BPS: 3332, Priority: 3},
	}
	reversed := slices.Clone(forward)
	slices.Reverse(reversed)

	for _, amount := range []int64{1, 2, 3, 7, 10, 99, 100, 101, 999, 10001, 999999999999, math.MaxInt64 - 1, math.MaxInt64} {
		r1, err := CalculateSplit(amount, forward)
		if err != nil {
			t.Fatalf("forward amount=%d error: %v", amount, err)
		}
		r2, err := CalculateSplit(amount, reversed)
		if err != nil {
			t.Fatalf("reversed amount=%d error: %v", amount, err)
		}
		if r1.AllocatedMinor+r1.RoundingSuspenseMinor != amount {
			t.Fatalf("amount=%d conservation failed: %d + %d != %d", amount, r1.AllocatedMinor, r1.RoundingSuspenseMinor, amount)
		}
		if r1.RoundingSuspenseMinor != r2.RoundingSuspenseMinor {
			t.Fatalf("amount=%d suspense mismatch across permutations: %d vs %d", amount, r1.RoundingSuspenseMinor, r2.RoundingSuspenseMinor)
		}
		m1 := make(map[string]int64, len(r1.Shares))
		for _, s := range r1.Shares {
			m1[s.AccountID] = s.AmountMinor
		}
		for _, s := range r2.Shares {
			if m1[s.AccountID] != s.AmountMinor {
				t.Fatalf("amount=%d account %s mismatch across permutations: %d vs %d", amount, s.AccountID, m1[s.AccountID], s.AmountMinor)
			}
		}
	}
}

func TestCalculateSplitValidationErrors(t *testing.T) {
	valid := []SplitAllocation{{AccountID: "a", BPS: 10000}}
	cases := []struct {
		name   string
		amount int64
		allocs []SplitAllocation
	}{
		{"zero amount", 0, valid},
		{"negative amount", -10, valid},
		{"empty allocations", 100, nil},
		{"empty account_id", 100, []SplitAllocation{{AccountID: "  ", BPS: 5000}}},
		{"duplicate account_id", 100, []SplitAllocation{{AccountID: "a", BPS: 5000}, {AccountID: "a", BPS: 5000}}},
		{"zero bps", 100, []SplitAllocation{{AccountID: "a", BPS: 0}}},
		{"negative bps", 100, []SplitAllocation{{AccountID: "a", BPS: -100}}},
		{"total bps > 10000", 100, []SplitAllocation{{AccountID: "a", BPS: 6000}, {AccountID: "b", BPS: 5000}}},
		{"negative priority", 100, []SplitAllocation{{AccountID: "a", BPS: 5000, Priority: -1}}},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := CalculateSplit(tc.amount, tc.allocs); err == nil {
				t.Fatalf("CalculateSplit succeeded for %s, want error", tc.name)
			}
		})
	}
}

func assertSharesMatch(t *testing.T, res SplitResult, wantAlloc, wantSuspense int64, want map[string]int64) {
	t.Helper()
	if res.AllocatedMinor != wantAlloc {
		t.Errorf("AllocatedMinor = %d, want %d", res.AllocatedMinor, wantAlloc)
	}
	if res.RoundingSuspenseMinor != wantSuspense {
		t.Errorf("RoundingSuspenseMinor = %d, want %d", res.RoundingSuspenseMinor, wantSuspense)
	}
	if res.AllocatedMinor+res.RoundingSuspenseMinor != res.GrossAmountMinor {
		t.Errorf("conservation failed: %d + %d != %d", res.AllocatedMinor, res.RoundingSuspenseMinor, res.GrossAmountMinor)
	}
	for _, s := range res.Shares {
		if s.AmountMinor != want[s.AccountID] {
			t.Errorf("account %s AmountMinor = %d, want %d", s.AccountID, s.AmountMinor, want[s.AccountID])
		}
	}
}
