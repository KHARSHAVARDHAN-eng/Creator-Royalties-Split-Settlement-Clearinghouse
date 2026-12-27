package ledger

import (
	"fmt"
	"math"
	"math/bits"
	"slices"
	"strings"
)

// BasisPointsDenominator represents 100.00% in integer basis points.
const BasisPointsDenominator int64 = 10000

// SplitAllocation defines one recipient's basis-point share in a split rule.
type SplitAllocation struct {
	AccountID string `json:"account_id"`
	Role      string `json:"role,omitempty"`
	BPS       int64  `json:"bps"`
	Priority  int    `json:"priority,omitempty"`
}

// PartyShare represents the deterministic minor-unit share awarded to one recipient.
type PartyShare struct {
	AccountID    string `json:"account_id"`
	Role         string `json:"role,omitempty"`
	BPS          int64  `json:"bps"`
	Priority     int    `json:"priority,omitempty"`
	FloorMinor   int64  `json:"floor_minor"`
	RemainderBPS int64  `json:"remainder_bps"`
	BonusMinor   int64  `json:"bonus_minor"`
	AmountMinor  int64  `json:"amount_minor"`
}

// SplitResult holds the complete deterministic breakdown of a royalty split.
// Conservation invariant: sum(Shares[i].AmountMinor) + RoundingSuspenseMinor == GrossAmountMinor.
type SplitResult struct {
	GrossAmountMinor      int64        `json:"gross_amount_minor"`
	TotalBPS              int64        `json:"total_bps"`
	AllocatedMinor        int64        `json:"allocated_minor"`
	RoundingSuspenseMinor int64        `json:"rounding_suspense_minor"`
	Shares                []PartyShare `json:"shares"`
}

// CalculateSplit splits grossAmountMinor across allocations using overflow-safe integer
// Hamilton (largest-remainder) rounding, routing any unallocated residual minor units
// (when sum(bps) < 10000) into RoundingSuspenseMinor.
//
// Determinism guarantees:
//   - Zero floating-point arithmetic (128-bit integer mul/div via math/bits).
//   - Largest-remainder bonus units are assigned strictly by:
//     1. RemainderBPS DESC
//     2. Positive Priority ASC (unset/0 sorts after positive priorities)
//     3. AccountID ASC (canonical UUID lexicographical tie-breaker)
//   - Result per account is completely invariant to input slice ordering.
func CalculateSplit(grossAmountMinor int64, allocations []SplitAllocation) (SplitResult, error) {
	if grossAmountMinor <= 0 {
		return SplitResult{}, fmt.Errorf("%w: gross_amount_minor must be > 0, got %d", ErrInvalidRequest, grossAmountMinor)
	}
	if len(allocations) == 0 {
		return SplitResult{}, fmt.Errorf("%w: split rule must contain at least one allocation", ErrInvalidRequest)
	}

	seen := make(map[string]struct{}, len(allocations))
	shares := make([]PartyShare, len(allocations))
	var totalBPS int64
	var sumFloor int64

	for i, alloc := range allocations {
		acctID := strings.TrimSpace(alloc.AccountID)
		if acctID == "" {
			return SplitResult{}, fmt.Errorf("%w: allocation[%d] account_id must not be empty", ErrInvalidRequest, i)
		}
		if _, dup := seen[acctID]; dup {
			return SplitResult{}, fmt.Errorf("%w: duplicate allocation account_id %q", ErrInvalidRequest, acctID)
		}
		seen[acctID] = struct{}{}

		if alloc.BPS <= 0 || alloc.BPS > BasisPointsDenominator {
			return SplitResult{}, fmt.Errorf("%w: allocation[%d] bps must be in [1, %d], got %d", ErrInvalidRequest, i, BasisPointsDenominator, alloc.BPS)
		}
		if alloc.Priority < 0 {
			return SplitResult{}, fmt.Errorf("%w: allocation[%d] priority must be >= 0, got %d", ErrInvalidRequest, i, alloc.Priority)
		}

		totalBPS += alloc.BPS
		if totalBPS > BasisPointsDenominator {
			return SplitResult{}, fmt.Errorf("%w: total split bps (%d) exceeds %d", ErrInvalidRequest, totalBPS, BasisPointsDenominator)
		}

		floorShare, remBPS := mulDivMod10000(grossAmountMinor, alloc.BPS)
		sumFloor += floorShare

		shares[i] = PartyShare{
			AccountID:    acctID,
			Role:         strings.TrimSpace(alloc.Role),
			BPS:          alloc.BPS,
			Priority:     alloc.Priority,
			FloorMinor:   floorShare,
			RemainderBPS: remBPS,
			BonusMinor:   0,
			AmountMinor:  floorShare,
		}
	}

	// Total minor units allocatable to named parties: floor(gross * totalBPS / 10000).
	// When totalBPS == 10000, targetAllocated == grossAmountMinor and suspense == 0.
	// When totalBPS < 10000 (e.g., 3-way 3333/3333/3333 = 9999 bps), the residual
	// grossAmountMinor - targetAllocated = ceil(gross * (10000 - totalBPS) / 10000)
	// is deterministically routed into suspense_rounding.
	targetAllocated, _ := mulDivMod10000(grossAmountMinor, totalBPS)
	bonusUnits := targetAllocated - sumFloor
	suspenseMinor := grossAmountMinor - targetAllocated

	if bonusUnits < 0 || bonusUnits >= int64(len(shares)) {
		return SplitResult{}, fmt.Errorf("internal rounding invariant violated: bonusUnits=%d for %d shares", bonusUnits, len(shares))
	}

	if bonusUnits > 0 {
		order := make([]int, len(shares))
		for i := range order {
			order[i] = i
		}
		slices.SortFunc(order, func(a, b int) int {
			sa, sb := shares[a], shares[b]
			// 1. Largest fractional remainder first.
			if sa.RemainderBPS != sb.RemainderBPS {
				if sa.RemainderBPS > sb.RemainderBPS {
					return -1
				}
				return 1
			}
			// 2. Lowest positive priority number wins (0/unset sorts last).
			pa, pb := effectivePriority(sa.Priority), effectivePriority(sb.Priority)
			if pa != pb {
				if pa < pb {
					return -1
				}
				return 1
			}
			// 3. Canonical ascending account_id tie-breaker.
			return strings.Compare(sa.AccountID, sb.AccountID)
		})

		for k := int64(0); k < bonusUnits; k++ {
			idx := order[k]
			shares[idx].BonusMinor = 1
			shares[idx].AmountMinor++
		}
	}

	var allocatedTotal int64
	for _, s := range shares {
		allocatedTotal += s.AmountMinor
	}
	if allocatedTotal+suspenseMinor != grossAmountMinor {
		return SplitResult{}, fmt.Errorf(
			"split conservation invariant violated: allocated=%d + suspense=%d != gross=%d",
			allocatedTotal, suspenseMinor, grossAmountMinor,
		)
	}

	return SplitResult{
		GrossAmountMinor:      grossAmountMinor,
		TotalBPS:              totalBPS,
		AllocatedMinor:        allocatedTotal,
		RoundingSuspenseMinor: suspenseMinor,
		Shares:                shares,
	}, nil
}

// mulDivMod10000 computes floor(a*b/10000) and (a*b)%10000 without int64 overflow
// for any a in [1, math.MaxInt64] and b in [1, 10000].
func mulDivMod10000(a, b int64) (quotient, remainder int64) {
	hi, lo := bits.Mul64(uint64(a), uint64(b))
	q, r := bits.Div64(hi, lo, uint64(BasisPointsDenominator))
	return int64(q), int64(r)
}

func effectivePriority(p int) int {
	if p <= 0 {
		return math.MaxInt
	}
	return p
}
