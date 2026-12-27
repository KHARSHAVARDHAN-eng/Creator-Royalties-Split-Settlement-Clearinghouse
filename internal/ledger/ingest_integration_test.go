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

	"github.com/KHARSHAVARDHAN-eng/Creator-Royalties-Split-Settlement-Clearinghouse/internal/config"
	"github.com/KHARSHAVARDHAN-eng/Creator-Royalties-Split-Settlement-Clearinghouse/internal/db"
	"github.com/KHARSHAVARDHAN-eng/Creator-Royalties-Split-Settlement-Clearinghouse/internal/ledger"
	"github.com/KHARSHAVARDHAN-eng/Creator-Royalties-Split-Settlement-Clearinghouse/migrations"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

type tenantFixture struct {
	TenantID   string
	ClearingID string
	SuspenseID string
	CreatorID  string
	ProducerID string
	LabelID    string
	PlatformID string

	DefaultRuleID   string // 5000 / 2000 / 2000 / 1000 (10000 bps)
	ThreeWayRuleID  string // 3333 / 3333 / 3333 (9999 bps -> suspense_rounding)
	UnevenRuleID    string // 3334 / 3333 / 3332 (9999 bps -> largest-remainder + suspense_rounding)
	ReversedRuleID  string // overlapping hot accounts in reversed JSONB order (deadlock stress)
}

type tenantSnapshot struct {
	EventCount       int
	JournalCount     int
	PostingCount     int
	OutboxCount      int
	IdempotencyCount int
	Accounts         map[string]accountSnapshot
}

type accountSnapshot struct {
	BalanceMinor int64
	DebitMinor   int64
	CreditMinor  int64
	Version      int64
}

func setupPostgres(t *testing.T) *pgxpool.Pool {
	t.Helper()
	if testing.Short() {
		t.Skip("skipping live Postgres integration test in -short mode")
	}

	cfg, err := config.Load()
	if err != nil {
		t.Fatalf("config.Load: %v", err)
	}
	// Ensure ample pool size for concurrent stress tests.
	if cfg.DBMaxConns < 30 {
		cfg.DBMaxConns = 30
	}

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	pool, err := db.NewPostgresPool(ctx, cfg)
	if err != nil {
		t.Fatalf("NewPostgresPool: %v", err)
	}
	t.Cleanup(pool.Close)

	migrator := db.NewMigrator(pool, migrations.FS)
	if _, err := migrator.Up(ctx); err != nil {
		t.Fatalf("migrator.Up: %v", err)
	}
	return pool
}

func newTestTenantFixture(t *testing.T, pool *pgxpool.Pool, label string) tenantFixture {
	t.Helper()
	ctx := context.Background()

	var f tenantFixture
	slug := fmt.Sprintf("test-%s-%d", label, time.Now().UnixNano())
	if err := pool.QueryRow(ctx, `
		INSERT INTO tenants (slug, name, default_currency, status)
		VALUES ($1, $2, 'USD', 'active')
		RETURNING id
	`, slug, "Test Tenant "+label).Scan(&f.TenantID); err != nil {
		t.Fatalf("insert test tenant: %v", err)
	}

	mkAcct := func(code, name, acctType, role string, allowNeg bool) string {
		var id string
		if err := pool.QueryRow(ctx, `
			INSERT INTO accounts (tenant_id, code, name, account_type, role, currency, allow_negative)
			VALUES ($1, $2, $3, $4, $5, 'USD', $6)
			RETURNING id
		`, f.TenantID, code, name, acctType, role, allowNeg).Scan(&id); err != nil {
			t.Fatalf("insert account %s: %v", code, err)
		}
		return id
	}

	f.ClearingID = mkAcct("clearing:royalty_inflow", "Clearing", "asset", "clearing", true)
	f.SuspenseID = mkAcct("suspense:rounding", "Rounding Suspense", "liability", "suspense_rounding", true)
	f.CreatorID = mkAcct("payable:creator:maya", "Creator", "liability", "creator", false)
	f.ProducerID = mkAcct("payable:producer:kai", "Producer", "liability", "producer", false)
	f.LabelID = mkAcct("payable:label:nova", "Label", "liability", "label", false)
	f.PlatformID = mkAcct("revenue:platform_fee", "Platform", "revenue", "platform", false)

	mkRule := func(code, name string, allocs []ledger.SplitAllocation) string {
		raw, err := json.Marshal(allocs)
		if err != nil {
			t.Fatalf("marshal allocs: %v", err)
		}
		var id string
		if err := pool.QueryRow(ctx, `
			INSERT INTO split_rules (
				tenant_id, code, name, version, currency,
				source_account_id, suspense_account_id, allocations, is_active
			)
			VALUES ($1, $2, $3, 1, 'USD', $4, $5, $6::jsonb, TRUE)
			RETURNING id
		`, f.TenantID, code, name, f.ClearingID, f.SuspenseID, string(raw)).Scan(&id); err != nil {
			t.Fatalf("insert split_rule %s: %v", code, err)
		}
		return id
	}

	f.DefaultRuleID = mkRule("default_royalty_split", "Default 4-Party Split", []ledger.SplitAllocation{
		{AccountID: f.CreatorID, Role: "creator", BPS: 5000, Priority: 1},
		{AccountID: f.ProducerID, Role: "producer", BPS: 2000, Priority: 2},
		{AccountID: f.LabelID, Role: "label", BPS: 2000, Priority: 3},
		{AccountID: f.PlatformID, Role: "platform", BPS: 1000, Priority: 4},
	})

	f.ThreeWayRuleID = mkRule("three_way_equal", "Three-Way 3333/3333/3333", []ledger.SplitAllocation{
		{AccountID: f.CreatorID, Role: "creator", BPS: 3333, Priority: 1},
		{AccountID: f.ProducerID, Role: "producer", BPS: 3333, Priority: 2},
		{AccountID: f.LabelID, Role: "label", BPS: 3333, Priority: 3},
	})

	f.UnevenRuleID = mkRule("three_way_uneven", "Three-Way 3334/3333/3332", []ledger.SplitAllocation{
		{AccountID: f.CreatorID, Role: "creator", BPS: 3334, Priority: 1},
		{AccountID: f.ProducerID, Role: "producer", BPS: 3333, Priority: 2},
		{AccountID: f.LabelID, Role: "label", BPS: 3332, Priority: 3},
	})

	// Deliberately list overlapping hot accounts in reversed order in JSONB to verify
	// that ORDER BY id ASC FOR UPDATE prevents deadlocks regardless of rule definition order.
	f.ReversedRuleID = mkRule("reversed_hot_split", "Reversed Overlapping Split", []ledger.SplitAllocation{
		{AccountID: f.PlatformID, Role: "platform", BPS: 1500, Priority: 1},
		{AccountID: f.LabelID, Role: "label", BPS: 2500, Priority: 2},
		{AccountID: f.ProducerID, Role: "producer", BPS: 2500, Priority: 3},
		{AccountID: f.CreatorID, Role: "creator", BPS: 3499, Priority: 4},
	})

	return f
}

func captureSnapshot(t *testing.T, pool *pgxpool.Pool, tenantID string) tenantSnapshot {
	t.Helper()
	ctx := context.Background()
	snap := tenantSnapshot{Accounts: make(map[string]accountSnapshot)}

	queries := []struct {
		sql  string
		dest *int
	}{
		{`SELECT COUNT(*) FROM events WHERE tenant_id = $1`, &snap.EventCount},
		{`SELECT COUNT(*) FROM journal_entries WHERE tenant_id = $1`, &snap.JournalCount},
		{`SELECT COUNT(*) FROM postings WHERE tenant_id = $1`, &snap.PostingCount},
		{`SELECT COUNT(*) FROM outbox_events WHERE tenant_id = $1`, &snap.OutboxCount},
		{`SELECT COUNT(*) FROM idempotency_keys WHERE tenant_id = $1`, &snap.IdempotencyCount},
	}
	for _, q := range queries {
		if err := pool.QueryRow(ctx, q.sql, tenantID).Scan(q.dest); err != nil {
			t.Fatalf("snapshot query %q: %v", q.sql, err)
		}
	}

	rows, err := pool.Query(ctx, `
		SELECT id, balance_minor, posted_debit_minor, posted_credit_minor, version
		FROM accounts
		WHERE tenant_id = $1
	`, tenantID)
	if err != nil {
		t.Fatalf("snapshot accounts: %v", err)
	}
	defer rows.Close()

	for rows.Next() {
		var id string
		var a accountSnapshot
		if err := rows.Scan(&id, &a.BalanceMinor, &a.DebitMinor, &a.CreditMinor, &a.Version); err != nil {
			t.Fatalf("scan account snapshot: %v", err)
		}
		snap.Accounts[id] = a
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("iterate account snapshot: %v", err)
	}
	return snap
}

func assertLedgerConservation(t *testing.T, pool *pgxpool.Pool, tenantID string) {
	t.Helper()
	ctx := context.Background()

	// 1. Global double-entry zero-sum check across all postings for tenant.
	var totalDebits, totalCredits int64
	if err := pool.QueryRow(ctx, `
		SELECT
			COALESCE(SUM(CASE WHEN direction = 'debit'  THEN amount_minor ELSE 0 END), 0),
			COALESCE(SUM(CASE WHEN direction = 'credit' THEN amount_minor ELSE 0 END), 0)
		FROM postings
		WHERE tenant_id = $1
	`, tenantID).Scan(&totalDebits, &totalCredits); err != nil {
		t.Fatalf("query global postings sum: %v", err)
	}
	if totalDebits != totalCredits {
		t.Fatalf("global zero-sum violated for tenant %s: debits=%d credits=%d", tenantID, totalDebits, totalCredits)
	}

	// 2. Materialized account balances & totals must match SUM(postings) for every account.
	rows, err := pool.Query(ctx, `
		SELECT
			a.id,
			a.code,
			a.account_type,
			a.balance_minor,
			a.posted_debit_minor,
			a.posted_credit_minor,
			a.version,
			COALESCE(SUM(CASE WHEN p.direction = 'debit'  THEN p.amount_minor ELSE 0 END), 0) AS calc_debit,
			COALESCE(SUM(CASE WHEN p.direction = 'credit' THEN p.amount_minor ELSE 0 END), 0) AS calc_credit,
			COUNT(DISTINCT p.journal_entry_id) AS entry_touches
		FROM accounts a
		LEFT JOIN postings p ON p.account_id = a.id
		WHERE a.tenant_id = $1
		GROUP BY a.id
	`, tenantID)
	if err != nil {
		t.Fatalf("verify materialized balances: %v", err)
	}
	defer rows.Close()

	for rows.Next() {
		var (
			id, code, acctType                                            string
			bal, deb, cred, ver, calcDeb, calcCred, entryTouches          int64
		)
		if err := rows.Scan(&id, &code, &acctType, &bal, &deb, &cred, &ver, &calcDeb, &calcCred, &entryTouches); err != nil {
			t.Fatalf("scan balance reconciliation row: %v", err)
		}
		if deb != calcDeb || cred != calcCred {
			t.Errorf("account %s totals mismatch: stored=(d:%d, c:%d) vs postings=(d:%d, c:%d)", code, deb, cred, calcDeb, calcCred)
		}
		var wantBal int64
		if acctType == "asset" || acctType == "expense" {
			wantBal = calcDeb - calcCred
		} else {
			wantBal = calcCred - calcDeb
		}
		if bal != wantBal {
			t.Errorf("account %s balance_minor=%d, want %d", code, bal, wantBal)
		}
		if ver != entryTouches {
			t.Errorf("account %s version=%d, want %d (distinct journal entries touching account)", code, ver, entryTouches)
		}
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("iterate reconciliation rows: %v", err)
	}
}

func TestIngestExactLargestRemainderAndSuspenseRounding(t *testing.T) {
	pool := setupPostgres(t)
	svc := ledger.NewIngestService(pool)
	f := newTestTenantFixture(t, pool, "rounding")
	ctx := context.Background()

	// 1. Exact split: 1000 cents -> 500, 200, 200, 100 (suspense 0)
	res1, err := svc.Ingest(ctx, ledger.IngestRequest{
		TenantID:         f.TenantID,
		IdempotencyKey:   "idem-exact-1000",
		ExternalEventID:  "evt-exact-1000",
		SplitRuleCode:    "default_royalty_split",
		GrossAmountMinor: 1000,
		Currency:         "USD",
		Payload:          json.RawMessage(`{"dsp":"spotify"}`),
	})
	if err != nil {
		t.Fatalf("Ingest exact 1000 failed: %v", err)
	}
	if res1.HTTPStatus != http.StatusCreated || res1.Replayed {
		t.Fatalf("unexpected result status=%d replayed=%v", res1.HTTPStatus, res1.Replayed)
	}
	if res1.Response.AllocatedMinor != 1000 || res1.Response.RoundingSuspenseMinor != 0 {
		t.Fatalf("exact split allocated=%d suspense=%d, want 1000/0", res1.Response.AllocatedMinor, res1.Response.RoundingSuspenseMinor)
	}
	if len(res1.Response.Postings) != 5 {
		t.Fatalf("exact split postings len=%d, want 5 (1 debit + 4 credits)", len(res1.Response.Postings))
	}

	// 2. Largest-remainder split: 101 cents -> creator 51, producer 20, label 20, platform 10
	res2, err := svc.Ingest(ctx, ledger.IngestRequest{
		TenantID:         f.TenantID,
		IdempotencyKey:   "idem-lr-101",
		ExternalEventID:  "evt-lr-101",
		SplitRuleCode:    "default_royalty_split",
		GrossAmountMinor: 101,
		Currency:         "USD",
	})
	if err != nil {
		t.Fatalf("Ingest largest-remainder 101 failed: %v", err)
	}
	if res2.Response.RoundingSuspenseMinor != 0 {
		t.Fatalf("101 cents suspense=%d, want 0", res2.Response.RoundingSuspenseMinor)
	}

	// 3. 3-way 3333/3333/3333 (9999 bps): 100 cents -> 33, 33, 33 + suspense_rounding 1
	res3, err := svc.Ingest(ctx, ledger.IngestRequest{
		TenantID:         f.TenantID,
		IdempotencyKey:   "idem-susp-100",
		ExternalEventID:  "evt-susp-100",
		SplitRuleID:      f.ThreeWayRuleID,
		GrossAmountMinor: 100,
		Currency:         "USD",
	})
	if err != nil {
		t.Fatalf("Ingest suspense 100 failed: %v", err)
	}
	if res3.Response.AllocatedMinor != 99 || res3.Response.RoundingSuspenseMinor != 1 {
		t.Fatalf("3-way 100 allocated=%d suspense=%d, want 99/1", res3.Response.AllocatedMinor, res3.Response.RoundingSuspenseMinor)
	}

	// 4. 3-way uneven 3334/3333/3332 (9999 bps): 101 cents -> 34, 33, 33 + suspense_rounding 1
	res4, err := svc.Ingest(ctx, ledger.IngestRequest{
		TenantID:         f.TenantID,
		IdempotencyKey:   "idem-both-101",
		ExternalEventID:  "evt-both-101",
		SplitRuleCode:    "three_way_uneven",
		GrossAmountMinor: 101,
		Currency:         "USD",
	})
	if err != nil {
		t.Fatalf("Ingest uneven 101 failed: %v", err)
	}
	if res4.Response.AllocatedMinor != 100 || res4.Response.RoundingSuspenseMinor != 1 {
		t.Fatalf("uneven 101 allocated=%d suspense=%d, want 100/1", res4.Response.AllocatedMinor, res4.Response.RoundingSuspenseMinor)
	}

	// 5. Micro-amount: 1 cent on 9999 bps -> 0 to parties, 1 cent straight to suspense_rounding (2 postings)
	res5, err := svc.Ingest(ctx, ledger.IngestRequest{
		TenantID:         f.TenantID,
		IdempotencyKey:   "idem-micro-1",
		ExternalEventID:  "evt-micro-1",
		SplitRuleCode:    "three_way_equal",
		GrossAmountMinor: 1,
		Currency:         "USD",
	})
	if err != nil {
		t.Fatalf("Ingest micro 1 failed: %v", err)
	}
	if res5.Response.AllocatedMinor != 0 || res5.Response.RoundingSuspenseMinor != 1 {
		t.Fatalf("micro 1 allocated=%d suspense=%d, want 0/1", res5.Response.AllocatedMinor, res5.Response.RoundingSuspenseMinor)
	}
	if len(res5.Response.Postings) != 2 {
		t.Fatalf("micro 1 postings len=%d, want 2 (1 debit clearing + 1 credit suspense)", len(res5.Response.Postings))
	}

	// Verify exact cumulative balances across all 5 events (total gross = 1000+101+100+101+1 = 1303).
	snap := captureSnapshot(t, pool, f.TenantID)
	wantBalances := map[string]int64{
		f.ClearingID: 1303,
		f.CreatorID:  500 + 51 + 33 + 34, // 618
		f.ProducerID: 200 + 20 + 33 + 33, // 286
		f.LabelID:    200 + 20 + 33 + 33, // 286
		f.PlatformID: 100 + 10,           // 110
		f.SuspenseID: 0 + 0 + 1 + 1 + 1,  // 3
	}
	for id, want := range wantBalances {
		if got := snap.Accounts[id].BalanceMinor; got != want {
			t.Errorf("account %s balance = %d, want %d", id, got, want)
		}
	}
	if snap.EventCount != 5 || snap.JournalCount != 5 || snap.OutboxCount != 5 || snap.IdempotencyCount != 5 {
		t.Errorf("counts = (events:%d je:%d outbox:%d idem:%d), want all 5",
			snap.EventCount, snap.JournalCount, snap.OutboxCount, snap.IdempotencyCount)
	}

	assertLedgerConservation(t, pool, f.TenantID)
}

func TestIngestIdempotencyReplayAndConflictZeroWrites(t *testing.T) {
	pool := setupPostgres(t)
	svc := ledger.NewIngestService(pool)
	f := newTestTenantFixture(t, pool, "idem")
	ctx := context.Background()

	tsUTC := time.Date(2026, 12, 28, 0, 0, 0, 0, time.UTC)
	tsIST := tsUTC.In(time.FixedZone("IST", 5*3600+30*60))

	first, err := svc.Ingest(ctx, ledger.IngestRequest{
		TenantID:         f.TenantID,
		IdempotencyKey:   "idem-key-1",
		ExternalEventID:  "ext-evt-1",
		SplitRuleCode:    "default_royalty_split",
		GrossAmountMinor: 1000,
		Currency:         "USD",
		OccurredAt:       &tsUTC,
		Payload:          json.RawMessage(`{"b":2,"a":1}`),
	})
	if err != nil {
		t.Fatalf("first Ingest failed: %v", err)
	}
	if first.Replayed {
		t.Fatalf("first Ingest unexpectedly marked Replayed=true")
	}

	snapAfterFirst := captureSnapshot(t, pool, f.TenantID)

	// 1. Replay with identical semantic payload (reordered JSON keys & equivalent timezone).
	replay, err := svc.Ingest(ctx, ledger.IngestRequest{
		TenantID:         f.TenantID,
		IdempotencyKey:   "idem-key-1",
		ExternalEventID:  "ext-evt-1",
		SplitRuleCode:    "default_royalty_split",
		GrossAmountMinor: 1000,
		Currency:         "USD",
		OccurredAt:       &tsIST,
		Payload:          json.RawMessage(`{ "a": 1, "b": 2 }`),
	})
	if err != nil {
		t.Fatalf("idempotent replay failed: %v", err)
	}
	if !replay.Replayed {
		t.Fatalf("replay unexpectedly marked Replayed=false")
	}
	if replay.HTTPStatus != first.HTTPStatus {
		t.Errorf("replay status=%d, want %d", replay.HTTPStatus, first.HTTPStatus)
	}
	if replay.Response.EventID != first.Response.EventID ||
		replay.Response.JournalEntryID != first.Response.JournalEntryID ||
		replay.Response.OutboxEventID != first.Response.OutboxEventID {
		t.Fatalf("replay response IDs differ from original: got %+v vs %+v", replay.Response, first.Response)
	}

	// 2. Conflict: same Idempotency-Key with mutated gross_amount_minor -> 409 + ZERO WRITES.
	_, err = svc.Ingest(ctx, ledger.IngestRequest{
		TenantID:         f.TenantID,
		IdempotencyKey:   "idem-key-1",
		ExternalEventID:  "ext-evt-1",
		SplitRuleCode:    "default_royalty_split",
		GrossAmountMinor: 2500, // mismatched!
		Currency:         "USD",
		OccurredAt:       &tsUTC,
		Payload:          json.RawMessage(`{"a":1,"b":2}`),
	})
	if !errors.Is(err, ledger.ErrIdempotencyConflict) {
		t.Fatalf("mismatched payload err = %v, want ErrIdempotencyConflict", err)
	}

	// 3. Conflict: same Idempotency-Key with mutated payload JSON -> 409 + ZERO WRITES.
	_, err = svc.Ingest(ctx, ledger.IngestRequest{
		TenantID:         f.TenantID,
		IdempotencyKey:   "idem-key-1",
		ExternalEventID:  "ext-evt-1",
		SplitRuleCode:    "default_royalty_split",
		GrossAmountMinor: 1000,
		Currency:         "USD",
		OccurredAt:       &tsUTC,
		Payload:          json.RawMessage(`{"a":1,"b":999}`), // mismatched!
	})
	if !errors.Is(err, ledger.ErrIdempotencyConflict) {
		t.Fatalf("mismatched payload JSON err = %v, want ErrIdempotencyConflict", err)
	}

	// 4. Conflict: duplicate external_event_id under a DIFFERENT Idempotency-Key -> 409 + ZERO WRITES.
	_, err = svc.Ingest(ctx, ledger.IngestRequest{
		TenantID:         f.TenantID,
		IdempotencyKey:   "idem-key-2-new",
		ExternalEventID:  "ext-evt-1", // already posted under idem-key-1!
		SplitRuleCode:    "default_royalty_split",
		GrossAmountMinor: 1000,
		Currency:         "USD",
		OccurredAt:       &tsUTC,
		Payload:          json.RawMessage(`{"a":1,"b":2}`),
	})
	if !errors.Is(err, ledger.ErrDuplicateExternalEvent) {
		t.Fatalf("duplicate external_event_id err = %v, want ErrDuplicateExternalEvent", err)
	}

	// Verify ZERO WRITES across every single table, balance, and optimistic version!
	snapAfterConflicts := captureSnapshot(t, pool, f.TenantID)
	if snapAfterConflicts.EventCount != snapAfterFirst.EventCount ||
		snapAfterConflicts.JournalCount != snapAfterFirst.JournalCount ||
		snapAfterConflicts.PostingCount != snapAfterFirst.PostingCount ||
		snapAfterConflicts.OutboxCount != snapAfterFirst.OutboxCount ||
		snapAfterConflicts.IdempotencyCount != snapAfterFirst.IdempotencyCount {
		t.Fatalf("table row counts changed after replay/conflicts:\n before=%+v\n after=%+v", snapAfterFirst, snapAfterConflicts)
	}
	for id, before := range snapAfterFirst.Accounts {
		after := snapAfterConflicts.Accounts[id]
		if after != before {
			t.Fatalf("account %s mutated after replay/conflicts: before=%+v after=%+v", id, before, after)
		}
	}
	assertLedgerConservation(t, pool, f.TenantID)
}

func TestIngestConcurrentHotAccountStress(t *testing.T) {
	pool := setupPostgres(t)
	svc := ledger.NewIngestService(pool)
	f := newTestTenantFixture(t, pool, "hot-stress")
	ctx := context.Background()

	// 60 concurrent goroutines hammering the exact same hot accounts using two rules whose
	// JSONB allocation orders are opposites (testing deadlock-free ORDER BY id ASC FOR UPDATE).
	const workers = 60
	start := make(chan struct{})
	var wg sync.WaitGroup
	errCh := make(chan error, workers)

	var expectedGross atomic.Int64
	var expectedSuspense atomic.Int64

	for i := 0; i < workers; i++ {
		i := i
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start

			ruleCode := "default_royalty_split"
			amount := int64(101 + i) // odd amounts forcing largest-remainder
			if i%2 == 1 {
				ruleCode = "reversed_hot_split" // 9999 bps, reversed allocation order, hits suspense_rounding
				amount = int64(100 + i)
			}

			res, err := svc.Ingest(ctx, ledger.IngestRequest{
				TenantID:         f.TenantID,
				IdempotencyKey:   fmt.Sprintf("hot-idem-%03d", i),
				ExternalEventID:  fmt.Sprintf("hot-evt-%03d", i),
				SplitRuleCode:    ruleCode,
				GrossAmountMinor: amount,
				Currency:         "USD",
			})
			if err != nil {
				errCh <- fmt.Errorf("worker %d (%s, amount=%d): %w", i, ruleCode, amount, err)
				return
			}
			if res.Replayed {
				errCh <- fmt.Errorf("worker %d unexpectedly replayed", i)
				return
			}
			expectedGross.Add(amount)
			expectedSuspense.Add(res.Response.RoundingSuspenseMinor)
		}()
	}

	close(start)
	wg.Wait()
	close(errCh)

	for err := range errCh {
		t.Errorf("concurrent hot-account error: %v", err)
	}
	if t.Failed() {
		t.FailNow()
	}

	snap := captureSnapshot(t, pool, f.TenantID)
	if snap.EventCount != workers || snap.JournalCount != workers || snap.OutboxCount != workers || snap.IdempotencyCount != workers {
		t.Fatalf("unexpected row counts: events=%d je=%d outbox=%d idem=%d (want %d)",
			snap.EventCount, snap.JournalCount, snap.OutboxCount, snap.IdempotencyCount, workers)
	}
	if got := snap.Accounts[f.ClearingID].BalanceMinor; got != expectedGross.Load() {
		t.Fatalf("clearing balance = %d, want %d", got, expectedGross.Load())
	}
	if got := snap.Accounts[f.SuspenseID].BalanceMinor; got != expectedSuspense.Load() {
		t.Fatalf("suspense_rounding balance = %d, want %d", got, expectedSuspense.Load())
	}
	// Every odd worker (30 workers) hit reversed_hot_split (9999 bps) with amount in [101..159] -> 1 cent each = 30 cents.
	if expectedSuspense.Load() != workers/2 {
		t.Errorf("expectedSuspense = %d, want %d", expectedSuspense.Load(), workers/2)
	}

	assertLedgerConservation(t, pool, f.TenantID)
}

func TestIngestConcurrentSameIdempotencyKeyRace(t *testing.T) {
	pool := setupPostgres(t)
	svc := ledger.NewIngestService(pool)
	f := newTestTenantFixture(t, pool, "idem-race")
	ctx := context.Background()

	const racers = 20
	start := make(chan struct{})
	var wg sync.WaitGroup

	results := make([]ledger.IngestResult, racers)
	errs := make([]error, racers)

	ts := time.Date(2026, 12, 28, 0, 0, 0, 0, time.UTC)

	for i := 0; i < racers; i++ {
		i := i
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			res, err := svc.Ingest(ctx, ledger.IngestRequest{
				TenantID:         f.TenantID,
				IdempotencyKey:   "shared-race-key",
				ExternalEventID:  "shared-race-evt",
				SplitRuleCode:    "default_royalty_split",
				GrossAmountMinor: 1001,
				Currency:         "USD",
				OccurredAt:       &ts,
				Payload:          json.RawMessage(`{"batch":"race"}`),
			})
			results[i] = res
			errs[i] = err
		}()
	}

	close(start)
	wg.Wait()

	var createdCount, replayedCount int
	var canonicalEventID, canonicalJournalID string

	for i := 0; i < racers; i++ {
		if errs[i] != nil {
			t.Fatalf("racer %d failed: %v", i, errs[i])
		}
		if results[i].HTTPStatus != http.StatusCreated {
			t.Errorf("racer %d status = %d, want 201", i, results[i].HTTPStatus)
		}
		if results[i].Replayed {
			replayedCount++
		} else {
			createdCount++
		}
		if canonicalEventID == "" {
			canonicalEventID = results[i].Response.EventID
			canonicalJournalID = results[i].Response.JournalEntryID
		} else {
			if results[i].Response.EventID != canonicalEventID || results[i].Response.JournalEntryID != canonicalJournalID {
				t.Errorf("racer %d got inconsistent IDs (%s, %s) vs (%s, %s)",
					i, results[i].Response.EventID, results[i].Response.JournalEntryID, canonicalEventID, canonicalJournalID)
			}
		}
	}

	if createdCount != 1 || replayedCount != racers-1 {
		t.Fatalf("created=%d replayed=%d, want 1 created and %d replayed", createdCount, replayedCount, racers-1)
	}

	snap := captureSnapshot(t, pool, f.TenantID)
	if snap.EventCount != 1 || snap.JournalCount != 1 || snap.OutboxCount != 1 || snap.IdempotencyCount != 1 {
		t.Fatalf("duplicate ledger rows written under concurrent race: %+v", snap)
	}
	if snap.Accounts[f.ClearingID].BalanceMinor != 1001 {
		t.Fatalf("clearing balance = %d, want 1001 (exactly once)", snap.Accounts[f.ClearingID].BalanceMinor)
	}
	assertLedgerConservation(t, pool, f.TenantID)
}

func TestIngestConcurrentIdempotencyConflictRace(t *testing.T) {
	pool := setupPostgres(t)
	svc := ledger.NewIngestService(pool)
	f := newTestTenantFixture(t, pool, "conflict-race")
	ctx := context.Background()

	const perSide = 10
	start := make(chan struct{})
	var wg sync.WaitGroup

	var okA, conflictA, okB, conflictB atomic.Int32
	errCh := make(chan error, perSide*2)

	for i := 0; i < perSide; i++ {
		wg.Add(2)
		go func() {
			defer wg.Done()
			<-start
			_, err := svc.Ingest(ctx, ledger.IngestRequest{
				TenantID:         f.TenantID,
				IdempotencyKey:   "contested-key",
				ExternalEventID:  "contested-evt-a",
				SplitRuleCode:    "default_royalty_split",
				GrossAmountMinor: 1000,
				Currency:         "USD",
			})
			switch {
			case err == nil:
				okA.Add(1)
			case errors.Is(err, ledger.ErrIdempotencyConflict):
				conflictA.Add(1)
			default:
				errCh <- fmt.Errorf("side A unexpected error: %w", err)
			}
		}()

		go func() {
			defer wg.Done()
			<-start
			_, err := svc.Ingest(ctx, ledger.IngestRequest{
				TenantID:         f.TenantID,
				IdempotencyKey:   "contested-key",
				ExternalEventID:  "contested-evt-b",
				SplitRuleCode:    "default_royalty_split",
				GrossAmountMinor: 2000,
				Currency:         "USD",
			})
			switch {
			case err == nil:
				okB.Add(1)
			case errors.Is(err, ledger.ErrIdempotencyConflict):
				conflictB.Add(1)
			default:
				errCh <- fmt.Errorf("side B unexpected error: %w", err)
			}
		}()
	}

	close(start)
	wg.Wait()
	close(errCh)

	for err := range errCh {
		t.Fatalf("unexpected error in conflict race: %v", err)
	}

	aWon := okA.Load() == perSide && conflictA.Load() == 0 && okB.Load() == 0 && conflictB.Load() == perSide
	bWon := okB.Load() == perSide && conflictB.Load() == 0 && okA.Load() == 0 && conflictA.Load() == perSide
	if !aWon && !bWon {
		t.Fatalf("expected exactly one payload to win cleanly: A(ok=%d,conflict=%d) B(ok=%d,conflict=%d)",
			okA.Load(), conflictA.Load(), okB.Load(), conflictB.Load())
	}

	snap := captureSnapshot(t, pool, f.TenantID)
	if snap.EventCount != 1 || snap.JournalCount != 1 || snap.OutboxCount != 1 || snap.IdempotencyCount != 1 {
		t.Fatalf("expected exactly 1 event/journal/outbox/idempotency row, got %+v", snap)
	}
	wantClearing := int64(1000)
	if bWon {
		wantClearing = 2000
	}
	if snap.Accounts[f.ClearingID].BalanceMinor != wantClearing {
		t.Fatalf("clearing balance = %d, want %d", snap.Accounts[f.ClearingID].BalanceMinor, wantClearing)
	}
	assertLedgerConservation(t, pool, f.TenantID)
}

func TestIngestRecoveryAfterPGBackendTermination(t *testing.T) {
	pool := setupPostgres(t)
	cfg, err := config.Load()
	if err != nil {
		t.Fatalf("config.Load: %v", err)
	}

	svc := ledger.NewIngestService(pool)
	f := newTestTenantFixture(t, pool, "pg-kill")
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	// Open a separate connection that locks the tenant's clearing account FOR UPDATE,
	// forcing the concurrent Ingest transaction to block mid-tx right after inserting
	// its in_progress idempotency_keys row.
	blockerConn, err := pgx.Connect(ctx, cfg.DatabaseURL)
	if err != nil {
		t.Fatalf("connect blocker pgx conn: %v", err)
	}
	defer func() { _ = blockerConn.Close(context.Background()) }()

	blockerTx, err := blockerConn.Begin(ctx)
	if err != nil {
		t.Fatalf("begin blocker tx: %v", err)
	}
	defer func() { _ = blockerTx.Rollback(context.Background()) }()

	var blockerPID int32
	if err := blockerTx.QueryRow(ctx, `SELECT pg_backend_pid()`).Scan(&blockerPID); err != nil {
		t.Fatalf("get blocker pid: %v", err)
	}
	var locked int
	if err := blockerTx.QueryRow(ctx, `SELECT 1 FROM accounts WHERE id = $1 FOR UPDATE`, f.ClearingID).Scan(&locked); err != nil {
		t.Fatalf("acquire blocker row lock: %v", err)
	}

	req := ledger.IngestRequest{
		TenantID:         f.TenantID,
		IdempotencyKey:   "pg-kill-retry-key",
		ExternalEventID:  "pg-kill-retry-evt",
		SplitRuleCode:    "default_royalty_split",
		GrossAmountMinor: 1000,
		Currency:         "USD",
		Payload:          json.RawMessage(`{"chaos":"pg_terminate_backend"}`),
	}

	type ingestOutcome struct {
		res ledger.IngestResult
		err error
	}
	outcomeCh := make(chan ingestOutcome, 1)
	go func() {
		res, err := svc.Ingest(ctx, req)
		outcomeCh <- ingestOutcome{res: res, err: err}
	}()

	// Wait until Postgres reports our Ingest backend blocked on blockerPID, then hard-terminate it.
	var victimPID int32
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		err := pool.QueryRow(ctx, `
			SELECT pid
			FROM pg_stat_activity
			WHERE datname = current_database()
			  AND $1 = ANY(pg_blocking_pids(pid))
			LIMIT 1
		`, blockerPID).Scan(&victimPID)
		if err == nil && victimPID > 0 {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if victimPID == 0 {
		t.Fatalf("timed out waiting for Ingest backend to block on blockerPID=%d", blockerPID)
	}

	var terminated bool
	if err := pool.QueryRow(ctx, `SELECT pg_terminate_backend($1)`, victimPID).Scan(&terminated); err != nil {
		t.Fatalf("pg_terminate_backend(%d): %v", victimPID, err)
	}
	if !terminated {
		t.Fatalf("pg_terminate_backend(%d) returned false", victimPID)
	}

	out := <-outcomeCh
	if out.err == nil {
		t.Fatalf("expected Ingest to fail after pg_terminate_backend, got result %+v", out.res)
	}

	// Release blocker lock so retry can proceed cleanly.
	if err := blockerTx.Rollback(ctx); err != nil {
		t.Fatalf("rollback blocker tx: %v", err)
	}

	// Verify the terminated transaction left ZERO partial rows and ZERO leaked in_progress idempotency keys.
	snapAfterKill := captureSnapshot(t, pool, f.TenantID)
	if snapAfterKill.EventCount != 0 || snapAfterKill.JournalCount != 0 || snapAfterKill.PostingCount != 0 ||
		snapAfterKill.OutboxCount != 0 || snapAfterKill.IdempotencyCount != 0 {
		t.Fatalf("terminated tx leaked partial state: %+v", snapAfterKill)
	}

	// Retrying the exact same Idempotency-Key must now succeed cleanly with zero-sum conservation.
	retryRes, err := svc.Ingest(ctx, req)
	if err != nil {
		t.Fatalf("retry Ingest after backend termination failed: %v", err)
	}
	if retryRes.HTTPStatus != http.StatusCreated || retryRes.Replayed {
		t.Fatalf("retry result status=%d replayed=%v, want 201/false", retryRes.HTTPStatus, retryRes.Replayed)
	}

	snapAfterRetry := captureSnapshot(t, pool, f.TenantID)
	if snapAfterRetry.EventCount != 1 || snapAfterRetry.JournalCount != 1 ||
		snapAfterRetry.OutboxCount != 1 || snapAfterRetry.IdempotencyCount != 1 {
		t.Fatalf("unexpected post-retry row counts: %+v", snapAfterRetry)
	}
	if snapAfterRetry.Accounts[f.ClearingID].BalanceMinor != 1000 || snapAfterRetry.Accounts[f.CreatorID].BalanceMinor != 500 {
		t.Fatalf("unexpected post-retry balances: clearing=%d creator=%d",
			snapAfterRetry.Accounts[f.ClearingID].BalanceMinor, snapAfterRetry.Accounts[f.CreatorID].BalanceMinor)
	}
	assertLedgerConservation(t, pool, f.TenantID)
}
