package ledger_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/KHARSHAVARDHAN-eng/Creator-Royalties-Split-Settlement-Clearinghouse/internal/ledger"
	"github.com/jackc/pgx/v5/pgxpool"
)

func addChargebackAccount(t *testing.T, pool *pgxpool.Pool, tenantID string) string {
	t.Helper()
	var id string
	if err := pool.QueryRow(context.Background(), `
		INSERT INTO accounts (tenant_id, code, name, account_type, role, currency, allow_negative)
		VALUES ($1, 'clearing:chargeback', 'Chargeback & Refund Clearing', 'asset', 'chargeback', 'USD', TRUE)
		RETURNING id
	`, tenantID).Scan(&id); err != nil {
		t.Fatalf("insert chargeback clearing account: %v", err)
	}
	return id
}

func int64Ptr(v int64) *int64 { return &v }

func TestReversalFullAndSequentialPartialContraEntries(t *testing.T) {
	pool := setupPostgres(t)
	ingestSvc := ledger.NewIngestService(pool)
	revSvc := ledger.NewReversalService(pool)
	f := newTestTenantFixture(t, pool, "rev-contra")
	chargebackID := addChargebackAccount(t, pool, f.TenantID)
	ctx := context.Background()

	// 1. Ingest 101 cents with default_royalty_split (51 / 20 / 20 / 10).
	orig1, err := ingestSvc.Ingest(ctx, ledger.IngestRequest{
		TenantID:         f.TenantID,
		IdempotencyKey:   "ing-101",
		ExternalEventID:  "dsp-evt-101",
		SplitRuleCode:    "default_royalty_split",
		GrossAmountMinor: 101,
		Currency:         "USD",
	})
	if err != nil {
		t.Fatalf("ingest 101: %v", err)
	}

	// Capture original immutable journal_entry + postings before any reversal.
	var origDesc string
	var origPostingCount int
	if err := pool.QueryRow(ctx, `SELECT description FROM journal_entries WHERE id = $1`, orig1.Response.JournalEntryID).Scan(&origDesc); err != nil {
		t.Fatalf("read orig journal_entry: %v", err)
	}
	if err := pool.QueryRow(ctx, `SELECT COUNT(*) FROM postings WHERE journal_entry_id = $1`, orig1.Response.JournalEntryID).Scan(&origPostingCount); err != nil {
		t.Fatalf("count orig postings: %v", err)
	}

	// 2. Partial refund of 50 cents.
	rev1, err := revSvc.Reverse(ctx, ledger.ReverseRequest{
		TenantID:        f.TenantID,
		IdempotencyKey:  "rev-part-1",
		OriginalEventID: orig1.Response.EventID,
		ExternalEventID: "refund-101-part1",
		ReversalType:    ledger.EventTypeRefund,
		AmountMinor:     int64Ptr(50),
		Reason:          "Partial customer refund",
	})
	if err != nil {
		t.Fatalf("partial refund 50: %v", err)
	}
	if rev1.HTTPStatus != http.StatusCreated || rev1.Replayed {
		t.Fatalf("rev1 status=%d replayed=%v, want 201/false", rev1.HTTPStatus, rev1.Replayed)
	}
	if rev1.Response.OriginalEventStatus != "partially_reversed" {
		t.Errorf("original_event_status = %q, want partially_reversed", rev1.Response.OriginalEventStatus)
	}
	if rev1.Response.ReversedEntryID != orig1.Response.JournalEntryID {
		t.Errorf("reversed_entry_id = %s, want %s", rev1.Response.ReversedEntryID, orig1.Response.JournalEntryID)
	}
	if rev1.Response.CumulativeReversedMinor != 50 || rev1.Response.RemainingReversibleMinor != 51 {
		t.Errorf("cumulative=%d remaining=%d, want 50/51", rev1.Response.CumulativeReversedMinor, rev1.Response.RemainingReversibleMinor)
	}

	// 3. Final chargeback with nil AmountMinor (auto-reverses remaining 51 cents) lookup by original_external_event_id.
	rev2, err := revSvc.Reverse(ctx, ledger.ReverseRequest{
		TenantID:                f.TenantID,
		IdempotencyKey:          "rev-part-2",
		OriginalExternalEventID: "dsp-evt-101",
		ExternalEventID:         "chargeback-101-rest",
		ReversalType:            ledger.EventTypeChargeback,
		AmountMinor:             nil, // full remaining!
		Reason:                  "Card network chargeback for remainder",
	})
	if err != nil {
		t.Fatalf("remaining chargeback: %v", err)
	}
	if rev2.Response.OriginalEventStatus != "reversed" {
		t.Errorf("original_event_status = %q, want reversed", rev2.Response.OriginalEventStatus)
	}
	if rev2.Response.ReversedAmountMinor != 51 || rev2.Response.CumulativeReversedMinor != 101 || rev2.Response.RemainingReversibleMinor != 0 {
		t.Errorf("rev2 amounts=(%d, cum:%d, rem:%d), want (51, 101, 0)",
			rev2.Response.ReversedAmountMinor, rev2.Response.CumulativeReversedMinor, rev2.Response.RemainingReversibleMinor)
	}

	// Verify original journal_entry and postings were NEVER mutated.
	var afterDesc string
	var afterPostingCount int
	if err := pool.QueryRow(ctx, `SELECT description FROM journal_entries WHERE id = $1`, orig1.Response.JournalEntryID).Scan(&afterDesc); err != nil {
		t.Fatalf("re-read orig journal_entry: %v", err)
	}
	if err := pool.QueryRow(ctx, `SELECT COUNT(*) FROM postings WHERE journal_entry_id = $1`, orig1.Response.JournalEntryID).Scan(&afterPostingCount); err != nil {
		t.Fatalf("re-count orig postings: %v", err)
	}
	if afterDesc != origDesc || afterPostingCount != origPostingCount {
		t.Fatalf("original journal_entry/postings changed: desc=%q vs %q, postings=%d vs %d", afterDesc, origDesc, afterPostingCount, origPostingCount)
	}

	// Verify all recipient balances returned to EXACT 0, clearing=101, chargeback=-101!
	snap := captureSnapshot(t, pool, f.TenantID)
	wantBalances := map[string]int64{
		f.ClearingID: 101,
		chargebackID: -101,
		f.CreatorID:  0,
		f.ProducerID: 0,
		f.LabelID:    0,
		f.PlatformID: 0,
		f.SuspenseID: 0,
	}
	for id, want := range wantBalances {
		if got := snap.Accounts[id].BalanceMinor; got != want {
			t.Errorf("account %s balance=%d, want %d", id, got, want)
		}
	}

	// 4. Attempting another reversal on the fully reversed event must fail with ErrAlreadyReversed.
	_, err = revSvc.Reverse(ctx, ledger.ReverseRequest{
		TenantID:        f.TenantID,
		IdempotencyKey:  "rev-after-full",
		OriginalEventID: orig1.Response.EventID,
		ExternalEventID: "refund-101-extra",
		ReversalType:    ledger.EventTypeRefund,
		AmountMinor:     int64Ptr(1),
	})
	if !errors.Is(err, ledger.ErrAlreadyReversed) {
		t.Fatalf("extra reversal err=%v, want ErrAlreadyReversed", err)
	}

	// 5. Full reversal of a 9999 bps split (100 cents -> 33/33/33 + suspense 1) also unwinds suspense_rounding to 0!
	orig2, err := ingestSvc.Ingest(ctx, ledger.IngestRequest{
		TenantID:         f.TenantID,
		IdempotencyKey:   "ing-susp-100",
		ExternalEventID:  "dsp-susp-100",
		SplitRuleCode:    "three_way_equal",
		GrossAmountMinor: 100,
		Currency:         "USD",
	})
	if err != nil {
		t.Fatalf("ingest suspense 100: %v", err)
	}
	if orig2.Response.RoundingSuspenseMinor != 1 {
		t.Fatalf("expected 1 cent in suspense, got %d", orig2.Response.RoundingSuspenseMinor)
	}

	revSusp, err := revSvc.Reverse(ctx, ledger.ReverseRequest{
		TenantID:        f.TenantID,
		IdempotencyKey:  "rev-susp-full",
		OriginalEventID: orig2.Response.EventID,
		ExternalEventID: "refund-susp-100",
		ReversalType:    ledger.EventTypeRefund,
	})
	if err != nil {
		t.Fatalf("full reverse suspense 100: %v", err)
	}
	if revSusp.Response.OriginalEventStatus != "reversed" || revSusp.Response.ReversedAmountMinor != 100 {
		t.Fatalf("unexpected revSusp response: %+v", revSusp.Response)
	}

	snapFinal := captureSnapshot(t, pool, f.TenantID)
	if snapFinal.Accounts[f.SuspenseID].BalanceMinor != 0 {
		t.Errorf("suspense_rounding balance = %d, want 0 after full reversal", snapFinal.Accounts[f.SuspenseID].BalanceMinor)
	}
	if snapFinal.Accounts[f.ClearingID].BalanceMinor != 201 || snapFinal.Accounts[chargebackID].BalanceMinor != -201 {
		t.Errorf("clearing=%d chargeback=%d, want 201 and -201", snapFinal.Accounts[f.ClearingID].BalanceMinor, snapFinal.Accounts[chargebackID].BalanceMinor)
	}

	assertLedgerConservation(t, pool, f.TenantID)
}

func TestReversalIdempotencyReplayConflictAndZeroWrites(t *testing.T) {
	pool := setupPostgres(t)
	ingestSvc := ledger.NewIngestService(pool)
	revSvc := ledger.NewReversalService(pool)
	f := newTestTenantFixture(t, pool, "rev-idem")
	_ = addChargebackAccount(t, pool, f.TenantID)
	ctx := context.Background()

	orig, err := ingestSvc.Ingest(ctx, ledger.IngestRequest{
		TenantID:         f.TenantID,
		IdempotencyKey:   "ing-key-orig",
		ExternalEventID:  "dsp-evt-orig",
		SplitRuleCode:    "default_royalty_split",
		GrossAmountMinor: 1000,
		Currency:         "USD",
	})
	if err != nil {
		t.Fatalf("ingest: %v", err)
	}

	tsUTC := time.Date(2026, 12, 28, 1, 0, 0, 0, time.UTC)
	tsIST := tsUTC.In(time.FixedZone("IST", 5*3600+30*60))

	firstRev, err := revSvc.Reverse(ctx, ledger.ReverseRequest{
		TenantID:        f.TenantID,
		IdempotencyKey:  "rev-key-1",
		OriginalEventID: orig.Response.EventID,
		ExternalEventID: "ref-ext-1",
		ReversalType:    ledger.EventTypeRefund,
		AmountMinor:     int64Ptr(400),
		OccurredAt:      &tsUTC,
		Payload:         json.RawMessage(`{"b":2,"a":1}`),
	})
	if err != nil {
		t.Fatalf("first reversal: %v", err)
	}
	snapAfterFirst := captureSnapshot(t, pool, f.TenantID)

	// 1. Replay with semantically identical payload (reordered keys + equivalent timezone).
	replay, err := revSvc.Reverse(ctx, ledger.ReverseRequest{
		TenantID:        f.TenantID,
		IdempotencyKey:  "rev-key-1",
		OriginalEventID: orig.Response.EventID,
		ExternalEventID: "ref-ext-1",
		ReversalType:    ledger.EventTypeRefund,
		AmountMinor:     int64Ptr(400),
		OccurredAt:      &tsIST,
		Payload:         json.RawMessage(`{"a":1,"b":2}`),
	})
	if err != nil {
		t.Fatalf("reversal replay failed: %v", err)
	}
	if !replay.Replayed || replay.Response.JournalEntryID != firstRev.Response.JournalEntryID || replay.Response.ReversalEventID != firstRev.Response.ReversalEventID {
		t.Fatalf("unexpected replay: %+v vs %+v", replay, firstRev)
	}

	// 2. Same key with mutated amount -> 409 ErrIdempotencyConflict + ZERO WRITES.
	_, err = revSvc.Reverse(ctx, ledger.ReverseRequest{
		TenantID:        f.TenantID,
		IdempotencyKey:  "rev-key-1",
		OriginalEventID: orig.Response.EventID,
		ExternalEventID: "ref-ext-1",
		ReversalType:    ledger.EventTypeRefund,
		AmountMinor:     int64Ptr(500),
		OccurredAt:      &tsUTC,
		Payload:         json.RawMessage(`{"a":1,"b":2}`),
	})
	if !errors.Is(err, ledger.ErrIdempotencyConflict) {
		t.Fatalf("mutated amount err=%v, want ErrIdempotencyConflict", err)
	}

	// 3. Cross-endpoint idempotency reuse (reusing ing-key-orig on reverse) -> 409 + ZERO WRITES.
	_, err = revSvc.Reverse(ctx, ledger.ReverseRequest{
		TenantID:        f.TenantID,
		IdempotencyKey:  "ing-key-orig",
		OriginalEventID: orig.Response.EventID,
		ExternalEventID: "ref-ext-cross",
		ReversalType:    ledger.EventTypeRefund,
		AmountMinor:     int64Ptr(100),
	})
	if !errors.Is(err, ledger.ErrIdempotencyConflict) {
		t.Fatalf("cross-endpoint key reuse err=%v, want ErrIdempotencyConflict", err)
	}

	// 4. Reversal exceeding remaining (remaining=600, ask 601) -> 422 ErrReversalExceedsRemaining + ZERO WRITES.
	_, err = revSvc.Reverse(ctx, ledger.ReverseRequest{
		TenantID:        f.TenantID,
		IdempotencyKey:  "rev-key-too-much",
		OriginalEventID: orig.Response.EventID,
		ExternalEventID: "ref-ext-too-much",
		ReversalType:    ledger.EventTypeChargeback,
		AmountMinor:     int64Ptr(601),
	})
	if !errors.Is(err, ledger.ErrReversalExceedsRemaining) {
		t.Fatalf("exceeds remaining err=%v, want ErrReversalExceedsRemaining", err)
	}

	// 5. Duplicate external_event_id under a different Idempotency-Key -> 409 + ZERO WRITES.
	_, err = revSvc.Reverse(ctx, ledger.ReverseRequest{
		TenantID:        f.TenantID,
		IdempotencyKey:  "rev-key-dup-ext",
		OriginalEventID: orig.Response.EventID,
		ExternalEventID: "ref-ext-1",
		ReversalType:    ledger.EventTypeRefund,
		AmountMinor:     int64Ptr(100),
	})
	if !errors.Is(err, ledger.ErrDuplicateExternalEvent) {
		t.Fatalf("duplicate external_event_id err=%v, want ErrDuplicateExternalEvent", err)
	}

	// Verify ZERO writes across all tables and accounts!
	snapAfter := captureSnapshot(t, pool, f.TenantID)
	if snapAfter.EventCount != snapAfterFirst.EventCount ||
		snapAfter.JournalCount != snapAfterFirst.JournalCount ||
		snapAfter.PostingCount != snapAfterFirst.PostingCount ||
		snapAfter.OutboxCount != snapAfterFirst.OutboxCount ||
		snapAfter.IdempotencyCount != snapAfterFirst.IdempotencyCount {
		t.Fatalf("table counts mutated after replay/conflicts:\n before=%+v\n after=%+v", snapAfterFirst, snapAfter)
	}
	for id, before := range snapAfterFirst.Accounts {
		if after := snapAfter.Accounts[id]; after != before {
			t.Fatalf("account %s mutated after replay/conflicts: before=%+v after=%+v", id, before, after)
		}
	}
	assertLedgerConservation(t, pool, f.TenantID)
}

func TestReversalConcurrentOverReversalAndMixedHotAccountStress(t *testing.T) {
	pool := setupPostgres(t)
	ingestSvc := ledger.NewIngestService(pool)
	revSvc := ledger.NewReversalService(pool)
	f := newTestTenantFixture(t, pool, "rev-race")
	chargebackID := addChargebackAccount(t, pool, f.TenantID)
	ctx := context.Background()

	// Part A: Concurrent over-reversal serialization test on a single 1000-cent event.
	orig, err := ingestSvc.Ingest(ctx, ledger.IngestRequest{
		TenantID:         f.TenantID,
		IdempotencyKey:   "race-orig-1000",
		ExternalEventID:  "race-evt-1000",
		SplitRuleCode:    "default_royalty_split",
		GrossAmountMinor: 1000,
		Currency:         "USD",
	})
	if err != nil {
		t.Fatalf("ingest race-orig-1000: %v", err)
	}

	// Fire 10 concurrent partial refunds of 300 cents each -> exactly 3 must succeed (900), 7 must fail ErrReversalExceedsRemaining!
	const partialAttempts = 10
	startA := make(chan struct{})
	var wgA sync.WaitGroup
	var okPartial, exceededPartial atomic.Int32
	errChA := make(chan error, partialAttempts)

	for i := 0; i < partialAttempts; i++ {
		i := i
		wgA.Add(1)
		go func() {
			defer wgA.Done()
			<-startA
			_, err := revSvc.Reverse(ctx, ledger.ReverseRequest{
				TenantID:        f.TenantID,
				IdempotencyKey:  fmt.Sprintf("race-part-%02d", i),
				OriginalEventID: orig.Response.EventID,
				ExternalEventID: fmt.Sprintf("race-ref-%02d", i),
				ReversalType:    ledger.EventTypeRefund,
				AmountMinor:     int64Ptr(300),
			})
			switch {
			case err == nil:
				okPartial.Add(1)
			case errors.Is(err, ledger.ErrReversalExceedsRemaining):
				exceededPartial.Add(1)
			default:
				errChA <- fmt.Errorf("attempt %d unexpected err: %w", i, err)
			}
		}()
	}
	close(startA)
	wgA.Wait()
	close(errChA)

	for err := range errChA {
		t.Fatalf("part A unexpected error: %v", err)
	}
	if okPartial.Load() != 3 || exceededPartial.Load() != 7 {
		t.Fatalf("part A ok=%d exceeded=%d, want 3 ok and 7 exceeded", okPartial.Load(), exceededPartial.Load())
	}

	// Fire 5 concurrent full-remaining reversals (nil AmountMinor) -> exactly 1 succeeds (100), 4 fail ErrAlreadyReversed!
	const finalAttempts = 5
	startB := make(chan struct{})
	var wgB sync.WaitGroup
	var okFinal, alreadyFinal atomic.Int32
	errChB := make(chan error, finalAttempts)

	for i := 0; i < finalAttempts; i++ {
		i := i
		wgB.Add(1)
		go func() {
			defer wgB.Done()
			<-startB
			_, err := revSvc.Reverse(ctx, ledger.ReverseRequest{
				TenantID:        f.TenantID,
				IdempotencyKey:  fmt.Sprintf("race-final-%02d", i),
				OriginalEventID: orig.Response.EventID,
				ExternalEventID: fmt.Sprintf("race-cb-final-%02d", i),
				ReversalType:    ledger.EventTypeChargeback,
			})
			switch {
			case err == nil:
				okFinal.Add(1)
			case errors.Is(err, ledger.ErrAlreadyReversed):
				alreadyFinal.Add(1)
			default:
				errChB <- fmt.Errorf("final attempt %d unexpected err: %w", i, err)
			}
		}()
	}
	close(startB)
	wgB.Wait()
	close(errChB)

	for err := range errChB {
		t.Fatalf("part B unexpected error: %v", err)
	}
	if okFinal.Load() != 1 || alreadyFinal.Load() != 4 {
		t.Fatalf("part B ok=%d already=%d, want 1 ok and 4 already reversed", okFinal.Load(), alreadyFinal.Load())
	}

	// Part B: Mixed concurrent Ingests + Reversals hammering the exact same hot accounts (deadlock stress).
	const mixedPairs = 20
	preIngested := make([]string, mixedPairs)
	for i := 0; i < mixedPairs; i++ {
		res, err := ingestSvc.Ingest(ctx, ledger.IngestRequest{
			TenantID:         f.TenantID,
			IdempotencyKey:   fmt.Sprintf("pre-ing-%02d", i),
			ExternalEventID:  fmt.Sprintf("pre-evt-%02d", i),
			SplitRuleCode:    "reversed_hot_split",
			GrossAmountMinor: int64(200 + i),
			Currency:         "USD",
		})
		if err != nil {
			t.Fatalf("pre-ingest %d: %v", i, err)
		}
		preIngested[i] = res.Response.EventID
	}

	startC := make(chan struct{})
	var wgC sync.WaitGroup
	errChC := make(chan error, mixedPairs*2)

	for i := 0; i < mixedPairs; i++ {
		i := i
		wgC.Add(2)
		go func() {
			defer wgC.Done()
			<-startC
			if _, err := ingestSvc.Ingest(ctx, ledger.IngestRequest{
				TenantID:         f.TenantID,
				IdempotencyKey:   fmt.Sprintf("mix-ing-%02d", i),
				ExternalEventID:  fmt.Sprintf("mix-evt-%02d", i),
				SplitRuleCode:    "default_royalty_split",
				GrossAmountMinor: int64(301 + i),
				Currency:         "USD",
			}); err != nil {
				errChC <- fmt.Errorf("mixed ingest %d: %w", i, err)
			}
		}()
		go func() {
			defer wgC.Done()
			<-startC
			if _, err := revSvc.Reverse(ctx, ledger.ReverseRequest{
				TenantID:        f.TenantID,
				IdempotencyKey:  fmt.Sprintf("mix-rev-%02d", i),
				OriginalEventID: preIngested[i],
				ExternalEventID: fmt.Sprintf("mix-cb-%02d", i),
				ReversalType:    ledger.EventTypeChargeback,
			}); err != nil {
				errChC <- fmt.Errorf("mixed reverse %d: %w", i, err)
			}
		}()
	}

	close(startC)
	wgC.Wait()
	close(errChC)

	for err := range errChC {
		t.Fatalf("mixed hot-account stress error: %v", err)
	}

	// Verify chargeback clearing balance equals exact sum of reversed events (1000 + sum(200+i)).
	var wantReversed int64 = 1000
	for i := 0; i < mixedPairs; i++ {
		wantReversed += int64(200 + i)
	}
	snap := captureSnapshot(t, pool, f.TenantID)
	if got := snap.Accounts[chargebackID].BalanceMinor; got != -wantReversed {
		t.Errorf("chargeback clearing balance = %d, want %d", got, -wantReversed)
	}
	assertLedgerConservation(t, pool, f.TenantID)
}

func TestQueryBalancesStatementsAndJournalEntries(t *testing.T) {
	pool := setupPostgres(t)
	ingestSvc := ledger.NewIngestService(pool)
	revSvc := ledger.NewReversalService(pool)
	querySvc := ledger.NewQueryService(pool)
	f := newTestTenantFixture(t, pool, "query")
	_ = addChargebackAccount(t, pool, f.TenantID)
	otherTenant := newTestTenantFixture(t, pool, "query-other")
	ctx := context.Background()

	ing, err := ingestSvc.Ingest(ctx, ledger.IngestRequest{
		TenantID:         f.TenantID,
		IdempotencyKey:   "q-ing-1",
		ExternalEventID:  "q-evt-1",
		SplitRuleCode:    "default_royalty_split",
		GrossAmountMinor: 1000,
		Currency:         "USD",
	})
	if err != nil {
		t.Fatalf("ingest: %v", err)
	}

	rev, err := revSvc.Reverse(ctx, ledger.ReverseRequest{
		TenantID:        f.TenantID,
		IdempotencyKey:  "q-rev-1",
		OriginalEventID: ing.Response.EventID,
		ExternalEventID: "q-ref-1",
		ReversalType:    ledger.EventTypeRefund,
		AmountMinor:     int64Ptr(400),
	})
	if err != nil {
		t.Fatalf("reverse: %v", err)
	}

	// 1. ListAccounts (all + role filter)
	allAccts, err := querySvc.ListAccounts(ctx, ledger.AccountsListFilter{TenantID: f.TenantID})
	if err != nil {
		t.Fatalf("ListAccounts: %v", err)
	}
	if allAccts.Count != 7 { // 6 base + chargeback
		t.Errorf("ListAccounts count=%d, want 7", allAccts.Count)
	}
	creators, err := querySvc.ListAccounts(ctx, ledger.AccountsListFilter{TenantID: f.TenantID, Role: "creator", Currency: "USD"})
	if err != nil {
		t.Fatalf("ListAccounts(role=creator): %v", err)
	}
	if creators.Count != 1 || creators.Accounts[0].BalanceMinor != 300 { // 500 - 200
		t.Fatalf("creator account = %+v, want balance 300", creators.Accounts)
	}

	// 2. GetAccountBalance + cross-tenant isolation
	bal, err := querySvc.GetAccountBalance(ctx, f.TenantID, f.CreatorID)
	if err != nil {
		t.Fatalf("GetAccountBalance: %v", err)
	}
	if bal.BalanceMinor != 300 || bal.PostedCreditMinor != 500 || bal.PostedDebitMinor != 200 || bal.Version != 2 {
		t.Errorf("creator balance snapshot = %+v, want bal=300 credit=500 debit=200 ver=2", bal)
	}
	if _, err := querySvc.GetAccountBalance(ctx, otherTenant.TenantID, f.CreatorID); !errors.Is(err, ledger.ErrNotFound) {
		t.Errorf("cross-tenant GetAccountBalance err=%v, want ErrNotFound", err)
	}

	// 3. GetAccountStatement (verifies immutable credit + contra debit + pagination)
	stmt, err := querySvc.GetAccountStatement(ctx, ledger.StatementFilter{
		TenantID:  f.TenantID,
		AccountID: f.CreatorID,
		Limit:     1,
		Offset:    0,
	})
	if err != nil {
		t.Fatalf("GetAccountStatement page 1: %v", err)
	}
	if stmt.TotalCount != 2 || !stmt.HasMore || len(stmt.Entries) != 1 {
		t.Fatalf("page 1 metadata=(total:%d hasMore:%v len:%d), want (2, true, 1)", stmt.TotalCount, stmt.HasMore, len(stmt.Entries))
	}
	if stmt.PeriodCreditMinor != 500 || stmt.PeriodDebitMinor != 200 {
		t.Errorf("period totals=(credit:%d debit:%d), want (500, 200)", stmt.PeriodCreditMinor, stmt.PeriodDebitMinor)
	}
	if stmt.Entries[0].EntryType != ledger.EntryTypeReversalRefund || stmt.Entries[0].Direction != "debit" || stmt.Entries[0].AmountMinor != 200 {
		t.Errorf("latest statement line = %+v, want reversal_refund debit 200", stmt.Entries[0])
	}
	if stmt.Entries[0].ReversedEntryID == nil || *stmt.Entries[0].ReversedEntryID != ing.Response.JournalEntryID {
		t.Errorf("latest statement reversed_entry_id = %v, want %s", stmt.Entries[0].ReversedEntryID, ing.Response.JournalEntryID)
	}

	// 4. ListJournalEntries + GetJournalEntry + cross-tenant isolation
	entries, err := querySvc.ListJournalEntries(ctx, ledger.JournalEntriesFilter{
		TenantID: f.TenantID,
	})
	if err != nil {
		t.Fatalf("ListJournalEntries: %v", err)
	}
	if entries.TotalCount != 2 || len(entries.Entries) != 2 {
		t.Fatalf("ListJournalEntries total=%d len=%d, want 2", entries.TotalCount, len(entries.Entries))
	}
	if len(entries.Entries[0].Postings) != 5 || len(entries.Entries[1].Postings) != 5 {
		t.Errorf("hydrated postings lens = (%d, %d), want (5, 5)", len(entries.Entries[0].Postings), len(entries.Entries[1].Postings))
	}

	single, err := querySvc.GetJournalEntry(ctx, f.TenantID, rev.Response.JournalEntryID)
	if err != nil {
		t.Fatalf("GetJournalEntry: %v", err)
	}
	if single.EntryType != ledger.EntryTypeReversalRefund || single.ReversedEntryID == nil || *single.ReversedEntryID != ing.Response.JournalEntryID {
		t.Errorf("single journal entry = %+v", single)
	}
	if _, err := querySvc.GetJournalEntry(ctx, otherTenant.TenantID, rev.Response.JournalEntryID); !errors.Is(err, ledger.ErrNotFound) {
		t.Errorf("cross-tenant GetJournalEntry err=%v, want ErrNotFound", err)
	}
}
