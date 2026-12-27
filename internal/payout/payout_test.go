package payout_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/KHARSHAVARDHAN-eng/Creator-Royalties-Split-Settlement-Clearinghouse/internal/config"
	"github.com/KHARSHAVARDHAN-eng/Creator-Royalties-Split-Settlement-Clearinghouse/internal/db"
	"github.com/KHARSHAVARDHAN-eng/Creator-Royalties-Split-Settlement-Clearinghouse/internal/ledger"
	"github.com/KHARSHAVARDHAN-eng/Creator-Royalties-Split-Settlement-Clearinghouse/internal/payout"
	"github.com/KHARSHAVARDHAN-eng/Creator-Royalties-Split-Settlement-Clearinghouse/migrations"
	"github.com/jackc/pgx/v5/pgxpool"
)

func discardLogger() *slog.Logger {
	return slog.New(slog.NewJSONHandler(io.Discard, nil))
}

func TestHashCreateBatchRequestAndSimulatedProviderUnit(t *testing.T) {
	req1 := payout.CreateBatchRequest{
		TenantID:       "11111111-1111-4111-8111-111111111111",
		BatchReference: "batch-2026-w4",
		Currency:       "USD",
		Items: []payout.BatchItemRequest{
			{AccountID: "22222222-2222-4222-8222-222222222206", AmountMinor: 200},
			{AccountID: "22222222-2222-4222-8222-222222222205", AmountMinor: 500},
		},
		Metadata: json.RawMessage(`{"rail": "ach", "cycle": "weekly"}`),
	}
	req2 := payout.CreateBatchRequest{
		TenantID:       "11111111-1111-4111-8111-111111111111",
		BatchReference: "batch-2026-w4",
		Currency:       "USD",
		Items: []payout.BatchItemRequest{
			{AccountID: "22222222-2222-4222-8222-222222222205", AmountMinor: 500},
			{AccountID: "22222222-2222-4222-8222-222222222206", AmountMinor: 200},
		},
		Metadata: json.RawMessage(`{"cycle":"weekly","rail":"ach"}`),
	}

	h1, _, err := payout.HashCreateBatchRequest(req1)
	if err != nil {
		t.Fatalf("hash req1: %v", err)
	}
	h2, _, err := payout.HashCreateBatchRequest(req2)
	if err != nil {
		t.Fatalf("hash req2: %v", err)
	}
	if len(h1) != 64 || h1 != h2 {
		t.Fatalf("expected identical 64-char hash across item/key ordering: %s vs %s", h1, h2)
	}

	// SimulatedProvider must be idempotent by BatchID and generate unique ItemRefs even when account UUIDs share an 8-char prefix.
	prov := payout.NewSimulatedProvider()
	tr := payout.TransferRequest{
		BatchID:        "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa",
		BatchReference: "ref-1",
		Currency:       "USD",
		TotalMinor:     700,
		Items: []payout.TransferItem{
			{ItemID: "i1", AccountID: "22222222-2222-4222-8222-222222222205", AmountMinor: 500, Currency: "USD"},
			{ItemID: "i2", AccountID: "22222222-2222-4222-8222-222222222206", AmountMinor: 200, Currency: "USD"},
		},
	}
	r1, err := prov.ExecuteBatch(context.Background(), tr)
	if err != nil {
		t.Fatalf("ExecuteBatch 1: %v", err)
	}
	r2, err := prov.ExecuteBatch(context.Background(), tr)
	if err != nil {
		t.Fatalf("ExecuteBatch 2: %v", err)
	}
	if r1.ProviderBatchID != r2.ProviderBatchID || prov.UniqueExecutions() != 1 || prov.TotalCalls() != 2 {
		t.Fatalf("provider not idempotent: r1=%+v r2=%+v unique=%d total=%d", r1, r2, prov.UniqueExecutions(), prov.TotalCalls())
	}
	if r1.ItemRefs["22222222-2222-4222-8222-222222222205"] == r1.ItemRefs["22222222-2222-4222-8222-222222222206"] {
		t.Fatalf("shared-prefix accounts collided on external_payout_id: %+v", r1.ItemRefs)
	}
}

type payoutFixture struct {
	TenantID     string
	ClearingID   string
	SettlementID string
	ChargebackID string
	SuspenseID   string
	CreatorID    string
	ProducerID   string
	LabelID      string
	PlatformID   string
}

func setupPayoutPostgres(t *testing.T) *pgxpool.Pool {
	t.Helper()
	if testing.Short() {
		t.Skip("skipping live payout Postgres test in -short mode")
	}

	cfg, err := config.Load()
	if err != nil {
		t.Fatalf("config.Load: %v", err)
	}
	if cfg.DBMaxConns < 25 {
		cfg.DBMaxConns = 25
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

func newPayoutFixture(t *testing.T, pool *pgxpool.Pool, label string) payoutFixture {
	t.Helper()
	ctx := context.Background()

	var f payoutFixture
	slug := fmt.Sprintf("payout-%s-%d", label, time.Now().UnixNano())
	if err := pool.QueryRow(ctx, `
		INSERT INTO tenants (slug, name, default_currency, status)
		VALUES ($1, $2, 'USD', 'active')
		RETURNING id
	`, slug, "Payout Test "+label).Scan(&f.TenantID); err != nil {
		t.Fatalf("insert tenant: %v", err)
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
	f.SettlementID = mkAcct("settlement:payout_outflow", "Settlement Outflow", "asset", "settlement", true)
	f.ChargebackID = mkAcct("clearing:chargeback", "Chargeback", "asset", "chargeback", true)
	f.SuspenseID = mkAcct("suspense:rounding", "Suspense", "liability", "suspense_rounding", true)
	f.CreatorID = mkAcct("payable:creator:maya", "Creator", "liability", "creator", false)
	f.ProducerID = mkAcct("payable:producer:kai", "Producer", "liability", "producer", false)
	f.LabelID = mkAcct("payable:label:nova", "Label", "liability", "label", false)
	f.PlatformID = mkAcct("revenue:platform_fee", "Platform", "revenue", "platform", false)

	if _, err := pool.Exec(ctx, `
		INSERT INTO split_rules (
			tenant_id, code, name, version, currency,
			source_account_id, suspense_account_id, allocations, is_active
		)
		VALUES (
			$1, 'default_royalty_split', 'Default Split', 1, 'USD', $2, $3,
			jsonb_build_array(
				jsonb_build_object('account_id', $4::text, 'role', 'creator',  'bps', 5000, 'priority', 1),
				jsonb_build_object('account_id', $5::text, 'role', 'producer', 'bps', 2000, 'priority', 2),
				jsonb_build_object('account_id', $6::text, 'role', 'label',    'bps', 2000, 'priority', 3),
				jsonb_build_object('account_id', $7::text, 'role', 'platform', 'bps', 1000, 'priority', 4)
			),
			TRUE
		)
	`, f.TenantID, f.ClearingID, f.SuspenseID, f.CreatorID, f.ProducerID, f.LabelID, f.PlatformID); err != nil {
		t.Fatalf("insert split rule: %v", err)
	}

	return f
}

func assertGlobalZeroSumAndBalances(t *testing.T, pool *pgxpool.Pool, tenantID string) {
	t.Helper()
	ctx := context.Background()

	var debits, credits int64
	if err := pool.QueryRow(ctx, `
		SELECT
			COALESCE(SUM(CASE WHEN direction = 'debit'  THEN amount_minor ELSE 0 END), 0),
			COALESCE(SUM(CASE WHEN direction = 'credit' THEN amount_minor ELSE 0 END), 0)
		FROM postings WHERE tenant_id = $1
	`, tenantID).Scan(&debits, &credits); err != nil {
		t.Fatalf("global postings check: %v", err)
	}
	if debits != credits {
		t.Fatalf("global double-entry zero-sum violated: debits=%d credits=%d", debits, credits)
	}

	rows, err := pool.Query(ctx, `
		SELECT a.code, a.account_type, a.balance_minor,
			COALESCE(SUM(CASE WHEN p.direction = 'debit'  THEN p.amount_minor ELSE 0 END), 0),
			COALESCE(SUM(CASE WHEN p.direction = 'credit' THEN p.amount_minor ELSE 0 END), 0)
		FROM accounts a
		LEFT JOIN postings p ON p.account_id = a.id
		WHERE a.tenant_id = $1
		GROUP BY a.id
	`, tenantID)
	if err != nil {
		t.Fatalf("check account balances: %v", err)
	}
	defer rows.Close()

	for rows.Next() {
		var code, acctType string
		var bal, d, c int64
		if err := rows.Scan(&code, &acctType, &bal, &d, &c); err != nil {
			t.Fatalf("scan balance check: %v", err)
		}
		want := c - d
		if acctType == "asset" || acctType == "expense" {
			want = d - c
		}
		if bal != want {
			t.Errorf("account %s balance=%d, want %d (d=%d c=%d)", code, bal, want, d, c)
		}
	}
}

type funcProvider struct {
	fn func(ctx context.Context, req payout.TransferRequest) (payout.TransferResult, error)
}

func (f funcProvider) ExecuteBatch(ctx context.Context, req payout.TransferRequest) (payout.TransferResult, error) {
	return f.fn(ctx, req)
}

func TestPayoutLifecycleIdempotencyReservationAndSettlement(t *testing.T) {
	pool := setupPayoutPostgres(t)
	ctx := context.Background()
	f := newPayoutFixture(t, pool, "lifecycle")

	ingestSvc := ledger.NewIngestService(pool)
	querySvc := ledger.NewQueryService(pool)
	payoutSvc := payout.NewService(pool)

	// 1. Ingest 1000 cents -> creator 500, producer 200, label 200, platform 100.
	if _, err := ingestSvc.Ingest(ctx, ledger.IngestRequest{
		TenantID:         f.TenantID,
		IdempotencyKey:   "ing-1000",
		ExternalEventID:  "evt-1000",
		SplitRuleCode:    "default_royalty_split",
		GrossAmountMinor: 1000,
		Currency:         "USD",
	}); err != nil {
		t.Fatalf("ingest: %v", err)
	}

	// 2. Create payout batch via auto-sweep (sweeps creator 500 + producer 200 + label 200 = 900; excludes platform revenue).
	created, err := payoutSvc.CreateBatch(ctx, payout.CreateBatchRequest{
		TenantID:       f.TenantID,
		IdempotencyKey: "payout-idem-1",
		BatchReference: "batch-2026-w4",
		Currency:       "USD",
		MinPayoutMinor: 100,
	})
	if err != nil {
		t.Fatalf("CreateBatch: %v", err)
	}
	if created.Replayed || created.Batch.Status != "pending" || created.Batch.TotalAmountMinor != 900 || created.Batch.ItemCount != 3 {
		t.Fatalf("unexpected batch: %+v", created)
	}

	// 3. Idempotent replay -> exact same batch ID, Replayed=true.
	replay, err := payoutSvc.CreateBatch(ctx, payout.CreateBatchRequest{
		TenantID:       f.TenantID,
		IdempotencyKey: "payout-idem-1",
		BatchReference: "batch-2026-w4",
		Currency:       "USD",
		MinPayoutMinor: 100,
	})
	if err != nil || !replay.Replayed || replay.Batch.ID != created.Batch.ID {
		t.Fatalf("replay failed: %+v err=%v", replay, err)
	}

	// 4. Same Idempotency-Key with mismatched MinPayoutMinor -> 409 ErrIdempotencyConflict.
	if _, err := payoutSvc.CreateBatch(ctx, payout.CreateBatchRequest{
		TenantID:       f.TenantID,
		IdempotencyKey: "payout-idem-1",
		BatchReference: "batch-2026-w4",
		Currency:       "USD",
		MinPayoutMinor: 250,
	}); !errors.Is(err, ledger.ErrIdempotencyConflict) {
		t.Fatalf("mismatch err=%v, want ErrIdempotencyConflict", err)
	}

	// 5. Attempting a 2nd concurrent batch against already-reserved payables must fail!
	if _, err := payoutSvc.CreateBatch(ctx, payout.CreateBatchRequest{
		TenantID:       f.TenantID,
		IdempotencyKey: "payout-idem-double",
		BatchReference: "batch-2026-w4-dup",
		Currency:       "USD",
		Items:          []payout.BatchItemRequest{{AccountID: f.CreatorID, AmountMinor: 1}},
	}); !errors.Is(err, ledger.ErrInsufficientBalance) {
		t.Fatalf("double-reservation err=%v, want ErrInsufficientBalance", err)
	}

	// 6. Run PayoutWorker to settle the pending batch.
	simProv := payout.NewSimulatedProvider()
	worker := payout.NewWorker(pool, simProv, payout.WorkerConfig{
		WorkerID: "payout-worker-1",
		TenantID: f.TenantID,
		Logger:   discardLogger(),
	})

	st, err := worker.ProcessOnce(ctx)
	if err != nil {
		t.Fatalf("worker ProcessOnce: %v", err)
	}
	if st.Claimed != 1 || st.Settled != 1 {
		t.Fatalf("worker stats=%+v, want claimed=1 settled=1", st)
	}

	// 7. Verify settled batch, zeroed payable balances, settlement outflow = -900, platform revenue untouched = 100!
	settled, err := payoutSvc.GetBatch(ctx, f.TenantID, created.Batch.ID)
	if err != nil {
		t.Fatalf("GetBatch: %v", err)
	}
	if settled.Status != "settled" || settled.JournalEntryID == nil || settled.EventID == nil || settled.SettledAt == nil {
		t.Fatalf("unexpected settled batch: %+v", settled)
	}
	for _, it := range settled.Items {
		if it.Status != "settled" || it.ExternalPayoutID == nil {
			t.Errorf("item %s not settled: %+v", it.AccountCode, it)
		}
	}

	checkBal := func(id string, want int64) {
		t.Helper()
		b, err := querySvc.GetAccountBalance(ctx, f.TenantID, id)
		if err != nil {
			t.Fatalf("GetAccountBalance(%s): %v", id, err)
		}
		if b.BalanceMinor != want {
			t.Errorf("account %s balance=%d, want %d", b.Code, b.BalanceMinor, want)
		}
	}
	checkBal(f.CreatorID, 0)
	checkBal(f.ProducerID, 0)
	checkBal(f.LabelID, 0)
	checkBal(f.PlatformID, 100)
	checkBal(f.ClearingID, 1000)
	checkBal(f.SettlementID, -900)

	assertGlobalZeroSumAndBalances(t, pool, f.TenantID)
}

func TestPayoutFailureModesBackoffCrashRecoveryAndRace(t *testing.T) {
	pool := setupPayoutPostgres(t)
	ctx := context.Background()
	ingestSvc := ledger.NewIngestService(pool)
	payoutSvc := payout.NewService(pool)

	t.Run("provider hiccup retries with exponential backoff then settles once", func(t *testing.T) {
		f := newPayoutFixture(t, pool, "flaky-prov")
		if _, err := ingestSvc.Ingest(ctx, ledger.IngestRequest{
			TenantID: f.TenantID, IdempotencyKey: "i1", ExternalEventID: "e1",
			SplitRuleCode: "default_royalty_split", GrossAmountMinor: 1000, Currency: "USD",
		}); err != nil {
			t.Fatalf("ingest: %v", err)
		}
		created, err := payoutSvc.CreateBatch(ctx, payout.CreateBatchRequest{
			TenantID: f.TenantID, IdempotencyKey: "p1", BatchReference: "ref-flaky",
			Currency: "USD", Items: []payout.BatchItemRequest{{AccountID: f.CreatorID, AmountMinor: 500}},
		})
		if err != nil {
			t.Fatalf("CreateBatch: %v", err)
		}

		sim := payout.NewSimulatedProvider()
		var attempts atomic.Int32
		flaky := funcProvider{fn: func(ctx context.Context, req payout.TransferRequest) (payout.TransferResult, error) {
			if attempts.Add(1) <= 2 {
				return payout.TransferResult{}, errors.New("bank rail 503 temporary outage")
			}
			return sim.ExecuteBatch(ctx, req)
		}}

		now := time.Now().UTC().Add(time.Second)
		w := payout.NewWorker(pool, flaky, payout.WorkerConfig{
			WorkerID: "w-flaky", TenantID: f.TenantID, BaseBackoff: 5 * time.Second,
			Logger: discardLogger(), Clock: func() time.Time { return now },
		})

		// Attempt 1 fails -> pending + 5s backoff.
		if st, _ := w.ProcessOnce(ctx); st.Retried != 1 {
			t.Fatalf("attempt 1 stats=%+v, want retried=1", st)
		}
		now = now.Add(3 * time.Second)
		if st, _ := w.ProcessOnce(ctx); st.Claimed != 0 {
			t.Fatalf("claimed early before backoff: %+v", st)
		}
		now = now.Add(3 * time.Second)
		// Attempt 2 fails -> pending + 10s backoff.
		if st, _ := w.ProcessOnce(ctx); st.Retried != 1 {
			t.Fatalf("attempt 2 stats=%+v, want retried=1", st)
		}
		now = now.Add(11 * time.Second)
		// Attempt 3 succeeds!
		if st, _ := w.ProcessOnce(ctx); st.Settled != 1 {
			t.Fatalf("attempt 3 stats=%+v, want settled=1", st)
		}

		b, _ := payoutSvc.GetBatch(ctx, f.TenantID, created.Batch.ID)
		if b.Status != "settled" || b.Attempts != 3 || sim.UniqueExecutions() != 1 {
			t.Fatalf("unexpected final batch: status=%s attempts=%d unique=%d", b.Status, b.Attempts, sim.UniqueExecutions())
		}
		assertGlobalZeroSumAndBalances(t, pool, f.TenantID)
	})

	t.Run("worker crash after provider execution recovers lease without double-paying or double-posting", func(t *testing.T) {
		f := newPayoutFixture(t, pool, "crash-rec")
		if _, err := ingestSvc.Ingest(ctx, ledger.IngestRequest{
			TenantID: f.TenantID, IdempotencyKey: "i1", ExternalEventID: "e1",
			SplitRuleCode: "default_royalty_split", GrossAmountMinor: 1000, Currency: "USD",
		}); err != nil {
			t.Fatalf("ingest: %v", err)
		}
		created, err := payoutSvc.CreateBatch(ctx, payout.CreateBatchRequest{
			TenantID: f.TenantID, IdempotencyKey: "p1", BatchReference: "ref-crash",
			Currency: "USD", Items: []payout.BatchItemRequest{{AccountID: f.CreatorID, AmountMinor: 500}},
		})
		if err != nil {
			t.Fatalf("CreateBatch: %v", err)
		}

		sim := payout.NewSimulatedProvider()
		now := time.Now().UTC().Add(time.Second)
		clock := func() time.Time { return now }

		workerA := payout.NewWorker(pool, sim, payout.WorkerConfig{
			WorkerID: "worker-A-crash", TenantID: f.TenantID, LeaseDuration: 30 * time.Second,
			Logger: discardLogger(), Clock: clock,
		})
		workerB := payout.NewWorker(pool, sim, payout.WorkerConfig{
			WorkerID: "worker-B-recover", TenantID: f.TenantID, LeaseDuration: 30 * time.Second,
			Logger: discardLogger(), Clock: clock,
		})

		// Worker A claims batch, calls provider (external bank rail pays!), then CRASHES before CommitSettlement.
		claimed, err := workerA.ClaimBatches(ctx)
		if err != nil || len(claimed) != 1 {
			t.Fatalf("workerA claim: len=%d err=%v", len(claimed), err)
		}
		resA, err := sim.ExecuteBatch(ctx, payout.TransferRequest{
			BatchID: claimed[0].ID, BatchReference: claimed[0].BatchReference,
			TenantID: claimed[0].TenantID, Currency: "USD", TotalMinor: 500, Items: claimed[0].Items,
		})
		if err != nil {
			t.Fatalf("provider execute: %v", err)
		}

		// Before lease expiry, Worker B must not touch it.
		now = now.Add(20 * time.Second)
		if st, _ := workerB.ProcessOnce(ctx); st.Claimed != 0 {
			t.Fatalf("workerB stole active lease: %+v", st)
		}

		// After lease expiry, Worker B reclaims, re-calls idempotent provider (uniqueExecs stays 1!), and commits single ledger entry.
		now = now.Add(15 * time.Second)
		stB, err := workerB.ProcessOnce(ctx)
		if err != nil || stB.Settled != 1 {
			t.Fatalf("workerB recovery stats=%+v err=%v", stB, err)
		}

		// Stalled Worker A wakes up late and attempts CommitSettlement -> idempotent no-op, zero duplicate postings!
		if err := workerA.CommitSettlement(ctx, claimed[0], resA); err != nil {
			t.Fatalf("stalled workerA CommitSettlement err=%v, want nil (idempotent already settled)", err)
		}

		if sim.UniqueExecutions() != 1 || sim.TotalCalls() != 2 {
			t.Fatalf("provider counts: unique=%d total=%d, want 1 unique and 2 total calls", sim.UniqueExecutions(), sim.TotalCalls())
		}

		var payoutEntryCount int
		if err := pool.QueryRow(ctx, `SELECT COUNT(*) FROM journal_entries WHERE tenant_id = $1 AND entry_type = 'payout_batch'`, f.TenantID).Scan(&payoutEntryCount); err != nil {
			t.Fatalf("count payout journal entries: %v", err)
		}
		if payoutEntryCount != 1 {
			t.Fatalf("payout_batch journal entries = %d, want exactly 1", payoutEntryCount)
		}

		b, _ := payoutSvc.GetBatch(ctx, f.TenantID, created.Batch.ID)
		if b.Status != "settled" {
			t.Fatalf("batch status=%s, want settled", b.Status)
		}
		assertGlobalZeroSumAndBalances(t, pool, f.TenantID)
	})

	t.Run("permanent failure releases reservation and chargeback before settlement fails safely", func(t *testing.T) {
		f := newPayoutFixture(t, pool, "fail-release")
		ing, err := ingestSvc.Ingest(ctx, ledger.IngestRequest{
			TenantID: f.TenantID, IdempotencyKey: "i1", ExternalEventID: "e1",
			SplitRuleCode: "default_royalty_split", GrossAmountMinor: 1000, Currency: "USD",
		})
		if err != nil {
			t.Fatalf("ingest: %v", err)
		}

		// Batch 1 fails permanently after max_attempts=2 -> releases creator's 500 reservation.
		b1, err := payoutSvc.CreateBatch(ctx, payout.CreateBatchRequest{
			TenantID: f.TenantID, IdempotencyKey: "p-fail", BatchReference: "ref-perm-fail",
			Currency: "USD", Items: []payout.BatchItemRequest{{AccountID: f.CreatorID, AmountMinor: 500}},
		})
		if err != nil {
			t.Fatalf("CreateBatch b1: %v", err)
		}
		if _, err := pool.Exec(ctx, `UPDATE payout_batches SET max_attempts = 2 WHERE id = $1`, b1.Batch.ID); err != nil {
			t.Fatalf("set max_attempts: %v", err)
		}

		now := time.Now().UTC().Add(time.Second)
		alwaysFail := funcProvider{fn: func(context.Context, payout.TransferRequest) (payout.TransferResult, error) {
			return payout.TransferResult{}, errors.New("invalid bank routing")
		}}
		wFail := payout.NewWorker(pool, alwaysFail, payout.WorkerConfig{
			WorkerID: "w-perm-fail", TenantID: f.TenantID, BaseBackoff: 1 * time.Second,
			Logger: discardLogger(), Clock: func() time.Time { return now },
		})
		_, _ = wFail.ProcessOnce(ctx)
		now = now.Add(5 * time.Second)
		st2, _ := wFail.ProcessOnce(ctx)
		if st2.Failed != 1 {
			t.Fatalf("expected permanent failure on attempt 2, stats=%+v", st2)
		}

		// Creator's 500 is un-reserved! Create Batch 2, then drain creator's balance via chargeback BEFORE settlement.
		b2, err := payoutSvc.CreateBatch(ctx, payout.CreateBatchRequest{
			TenantID: f.TenantID, IdempotencyKey: "p-after-fail", BatchReference: "ref-after-fail",
			Currency: "USD", Items: []payout.BatchItemRequest{{AccountID: f.CreatorID, AmountMinor: 500}},
		})
		if err != nil {
			t.Fatalf("CreateBatch b2 after release should succeed: %v", err)
		}

		// Chargeback reverses 1000 -> creator balance drops from 500 to 0!
		revSvc := ledger.NewReversalService(pool)
		if _, err := revSvc.Reverse(ctx, ledger.ReverseRequest{
			TenantID: f.TenantID, IdempotencyKey: "cb-drain", OriginalEventID: ing.Response.EventID,
			ExternalEventID: "cb-drain-evt", ReversalType: ledger.EventTypeChargeback,
		}); err != nil {
			t.Fatalf("chargeback drain: %v", err)
		}

		// Settling b2 must NOT produce negative balance; it must cleanly mark b2 'failed'!
		wOK := payout.NewWorker(pool, payout.NewSimulatedProvider(), payout.WorkerConfig{
			WorkerID: "w-cb-guard", TenantID: f.TenantID, Logger: discardLogger(),
		})
		stGuard, err := wOK.ProcessOnce(ctx)
		if err != nil {
			t.Fatalf("ProcessOnce guard error: %v", err)
		}
		if stGuard.Failed != 1 || stGuard.Settled != 0 {
			t.Fatalf("expected insufficient-balance safe failure, got stats=%+v", stGuard)
		}
		b2After, _ := payoutSvc.GetBatch(ctx, f.TenantID, b2.Batch.ID)
		if b2After.Status != "failed" {
			t.Fatalf("b2 status=%s, want failed", b2After.Status)
		}
		assertGlobalZeroSumAndBalances(t, pool, f.TenantID)
	})

	t.Run("concurrent settlement race posts exactly one payout_batch journal entry", func(t *testing.T) {
		f := newPayoutFixture(t, pool, "settle-race")
		if _, err := ingestSvc.Ingest(ctx, ledger.IngestRequest{
			TenantID: f.TenantID, IdempotencyKey: "i1", ExternalEventID: "e1",
			SplitRuleCode: "default_royalty_split", GrossAmountMinor: 1000, Currency: "USD",
		}); err != nil {
			t.Fatalf("ingest: %v", err)
		}
		created, err := payoutSvc.CreateBatch(ctx, payout.CreateBatchRequest{
			TenantID: f.TenantID, IdempotencyKey: "p-race", BatchReference: "ref-race",
			Currency: "USD", MinPayoutMinor: 1,
		})
		if err != nil {
			t.Fatalf("CreateBatch: %v", err)
		}

		sim := payout.NewSimulatedProvider()
		const racers = 8
		start := make(chan struct{})
		var wg sync.WaitGroup
		var settledTotal atomic.Int32

		for i := 0; i < racers; i++ {
			i := i
			wg.Add(1)
			go func() {
				defer wg.Done()
				w := payout.NewWorker(pool, sim, payout.WorkerConfig{
					WorkerID: fmt.Sprintf("race-w-%d", i), TenantID: f.TenantID, Logger: discardLogger(),
				})
				<-start
				if i%2 == 0 {
					st, _ := w.ProcessOnce(ctx)
					settledTotal.Add(int32(st.Settled))
				} else {
					_, _ = w.SettleBatchByID(ctx, f.TenantID, created.Batch.ID)
				}
			}()
		}
		close(start)
		wg.Wait()

		var payoutEntryCount int
		if err := pool.QueryRow(ctx, `SELECT COUNT(*) FROM journal_entries WHERE tenant_id = $1 AND entry_type = 'payout_batch'`, f.TenantID).Scan(&payoutEntryCount); err != nil {
			t.Fatalf("count payout entries: %v", err)
		}
		if payoutEntryCount != 1 {
			t.Fatalf("payout_batch journal entries = %d, want exactly 1", payoutEntryCount)
		}
		if sim.UniqueExecutions() != 1 {
			t.Fatalf("provider UniqueExecutions = %d, want 1", sim.UniqueExecutions())
		}
		assertGlobalZeroSumAndBalances(t, pool, f.TenantID)
	})
}
