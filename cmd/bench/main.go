package main

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"os"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/KHARSHAVARDHAN-eng/Creator-Royalties-Split-Settlement-Clearinghouse/internal/config"
	"github.com/KHARSHAVARDHAN-eng/Creator-Royalties-Split-Settlement-Clearinghouse/internal/db"
	"github.com/KHARSHAVARDHAN-eng/Creator-Royalties-Split-Settlement-Clearinghouse/internal/ledger"
	"github.com/KHARSHAVARDHAN-eng/Creator-Royalties-Split-Settlement-Clearinghouse/internal/outbox"
	"github.com/KHARSHAVARDHAN-eng/Creator-Royalties-Split-Settlement-Clearinghouse/internal/payout"
	"github.com/KHARSHAVARDHAN-eng/Creator-Royalties-Split-Settlement-Clearinghouse/internal/reconciliation"
	"github.com/KHARSHAVARDHAN-eng/Creator-Royalties-Split-Settlement-Clearinghouse/migrations"
	"github.com/jackc/pgx/v5/pgxpool"
)

type loadResult struct {
	Name       string
	Ops        int
	Workers    int
	Elapsed    time.Duration
	OpsPerSec  float64
	P50MS      float64
	P95MS      float64
	P99MS      float64
	Errors     int64
}

func main() {
	cfg, err := config.Load()
	if err != nil {
		fmt.Fprintf(os.Stderr, "config.Load: %v\n", err)
		os.Exit(1)
	}
	if cfg.DBMaxConns < 40 {
		cfg.DBMaxConns = 40
	}

	ctx := context.Background()
	pool, err := db.NewPostgresPool(ctx, cfg)
	if err != nil {
		fmt.Fprintf(os.Stderr, "postgres connect: %v\n", err)
		os.Exit(1)
	}
	defer pool.Close()

	rdb, err := db.NewRedisClient(ctx, cfg)
	if err != nil {
		fmt.Fprintf(os.Stderr, "redis connect: %v\n", err)
		os.Exit(1)
	}
	defer func() { _ = rdb.Close() }()

	if _, err := db.NewMigrator(pool, migrations.FS).Up(ctx); err != nil {
		fmt.Fprintf(os.Stderr, "migrate: %v\n", err)
		os.Exit(1)
	}

	tenantID := setupBenchTenant(ctx, pool)
	ingestSvc := ledger.NewIngestService(pool)
	revSvc := ledger.NewReversalService(pool)
	payoutSvc := payout.NewService(pool)
	discard := slog.New(slog.NewJSONHandler(io.Discard, nil))

	fmt.Println("=== Creator Royalties & Split-Settlement Clearinghouse Live Load Benchmark ===")
	fmt.Printf("Tenant: %s | Postgres Pool MaxConns: %d\n\n", tenantID, cfg.DBMaxConns)

	// 1. Sequential hot-account ingestion (200 ops, 1 worker)
	ingestedIDs := make([]string, 0, 200)
	var idMu sync.Mutex
	r1 := runLoad("Ingest (1 worker, hot accounts)", 200, 1, func(i int) error {
		res, err := ingestSvc.Ingest(ctx, ledger.IngestRequest{
			TenantID: tenantID, IdempotencyKey: fmt.Sprintf("b1-k-%d", i),
			ExternalEventID: fmt.Sprintf("b1-e-%d", i), SplitRuleCode: "default_royalty_split",
			GrossAmountMinor: int64(1001 + i%97), Currency: "USD",
		})
		if err == nil {
			idMu.Lock()
			ingestedIDs = append(ingestedIDs, res.Response.EventID)
			idMu.Unlock()
		}
		return err
	})
	printResult(r1)

	// 2. Concurrent hot-account ingestion (400 ops, 8 workers)
	r2 := runLoad("Ingest (8 workers, hot accounts)", 400, 8, func(i int) error {
		_, err := ingestSvc.Ingest(ctx, ledger.IngestRequest{
			TenantID: tenantID, IdempotencyKey: fmt.Sprintf("b2-k-%d", i),
			ExternalEventID: fmt.Sprintf("b2-e-%d", i), SplitRuleCode: "default_royalty_split",
			GrossAmountMinor: int64(501 + i%53), Currency: "USD",
		})
		return err
	})
	printResult(r2)

	// 3. High-contention hot-account ingestion (400 ops, 32 workers, mixed opposite-order rules)
	r3 := runLoad("Ingest (32 workers, overlapping hot rules)", 400, 32, func(i int) error {
		rule := "default_royalty_split"
		if i%2 == 1 {
			rule = "reversed_9999"
		}
		_, err := ingestSvc.Ingest(ctx, ledger.IngestRequest{
			TenantID: tenantID, IdempotencyKey: fmt.Sprintf("b3-k-%d", i),
			ExternalEventID: fmt.Sprintf("b3-e-%d", i), SplitRuleCode: rule,
			GrossAmountMinor: int64(301 + i%41), Currency: "USD",
		})
		return err
	})
	printResult(r3)

	// 4. Idempotent replay throughput (400 ops, 16 workers hitting existing key)
	r4 := runLoad("Idempotent Replay (16 workers, same key)", 400, 16, func(i int) error {
		res, err := ingestSvc.Ingest(ctx, ledger.IngestRequest{
			TenantID: tenantID, IdempotencyKey: "b1-k-0",
			ExternalEventID: "b1-e-0", SplitRuleCode: "default_royalty_split",
			GrossAmountMinor: 1001, Currency: "USD",
		})
		if err != nil {
			return err
		}
		if !res.Replayed {
			return fmt.Errorf("expected replay")
		}
		return nil
	})
	printResult(r4)

	// 5. Mixed concurrent Ingests + Contra-Entry Reversals (200 ops, 16 workers)
	r5 := runLoad("Mixed Ingest + Contra-Reversal (16 workers)", 200, 16, func(i int) error {
		if i%2 == 0 {
			_, err := ingestSvc.Ingest(ctx, ledger.IngestRequest{
				TenantID: tenantID, IdempotencyKey: fmt.Sprintf("b5-ing-k-%d", i),
				ExternalEventID: fmt.Sprintf("b5-ing-e-%d", i), SplitRuleCode: "default_royalty_split",
				GrossAmountMinor: 500, Currency: "USD",
			})
			return err
		}
		idx := i / 2
		amt := int64(250)
		_, err := revSvc.Reverse(ctx, ledger.ReverseRequest{
			TenantID: tenantID, IdempotencyKey: fmt.Sprintf("b5-rev-k-%d", i),
			OriginalEventID: ingestedIDs[idx], ExternalEventID: fmt.Sprintf("b5-rev-e-%d", i),
			ReversalType: ledger.EventTypeRefund, AmountMinor: &amt,
		})
		return err
	})
	printResult(r5)

	// 6. Outbox Dispatcher draining all accumulated tenant outbox events to Redis Streams
	streamKey := fmt.Sprintf("bench:outbox:%d", time.Now().UnixNano())
	defer func() { _ = rdb.Del(ctx, streamKey).Err() }()
	disp := outbox.NewDispatcher(pool, outbox.NewRedisStreamPublisher(rdb, streamKey), outbox.DispatcherConfig{
		WorkerID: "bench-outbox", TenantID: tenantID, BatchSize: 50, Logger: discard,
	})
	outboxStart := time.Now()
	totalPub := 0
	for {
		st, err := disp.ProcessOnce(ctx)
		if err != nil {
			fmt.Fprintf(os.Stderr, "outbox bench error: %v\n", err)
			os.Exit(1)
		}
		totalPub += st.Published
		if st.Claimed == 0 {
			break
		}
	}
	outboxElapsed := time.Since(outboxStart)
	fmt.Printf("%-44s | ops=%4d | elapsed=%8.2fms | throughput=%8.1f msg/s\n",
		"Outbox -> Redis Streams (batch=50)", totalPub, float64(outboxElapsed.Microseconds())/1000.0, float64(totalPub)/outboxElapsed.Seconds())

	// 7. Payout batch creation + settlement + reconciliation run
	pStart := time.Now().UTC().Add(-1 * time.Hour)
	payStart := time.Now()
	cb, err := payoutSvc.CreateBatch(ctx, payout.CreateBatchRequest{
		TenantID: tenantID, IdempotencyKey: "bench-pb-1", BatchReference: "bench-batch-1", Currency: "USD",
	})
	if err != nil {
		fmt.Fprintf(os.Stderr, "CreateBatch: %v\n", err)
		os.Exit(1)
	}
	pw := payout.NewWorker(pool, payout.NewSimulatedProvider(), payout.WorkerConfig{
		WorkerID: "bench-payout", TenantID: tenantID, Logger: discard,
	})
	if _, err := pw.SettleBatchByID(ctx, tenantID, cb.Batch.ID); err != nil {
		fmt.Fprintf(os.Stderr, "SettleBatchByID: %v\n", err)
		os.Exit(1)
	}
	payElapsed := time.Since(payStart)
	fmt.Printf("%-44s | items=%3d | total=%d minor | elapsed=%8.2fms\n",
		"Payout Create + Atomic Settle", cb.Batch.ItemCount, cb.Batch.TotalAmountMinor, float64(payElapsed.Microseconds())/1000.0)

	reconStart := time.Now()
	reconRunner := reconciliation.NewRunner(pool, reconciliation.NewLedgerMirrorReportProvider(pool), reconciliation.RunnerConfig{Logger: discard})
	rep, err := reconRunner.Run(ctx, reconciliation.RunRequest{
		TenantID: tenantID, SourceName: "bench_rail", Currency: "USD",
		PeriodStart: pStart, PeriodEnd: time.Now().UTC().Add(1 * time.Hour),
	})
	if err != nil {
		fmt.Fprintf(os.Stderr, "Reconciliation: %v\n", err)
		os.Exit(1)
	}
	reconElapsed := time.Since(reconStart)
	fmt.Printf("%-44s | status=%s | checked=%d | variance=%d | elapsed=%8.2fms\n",
		"Reconciliation Self-Audit + Settlement Diff", rep.Status, rep.CheckedCount, rep.VarianceMinor, float64(reconElapsed.Microseconds())/1000.0)
}

func runLoad(name string, totalOps, workers int, fn func(i int) error) loadResult {
	latencies := make([]float64, totalOps)
	var errCount atomic.Int64
	jobs := make(chan int, totalOps)
	for i := 0; i < totalOps; i++ {
		jobs <- i
	}
	close(jobs)

	start := time.Now()
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for idx := range jobs {
				t0 := time.Now()
				if err := fn(idx); err != nil {
					errCount.Add(1)
				}
				latencies[idx] = float64(time.Since(t0).Microseconds()) / 1000.0
			}
		}()
	}
	wg.Wait()
	elapsed := time.Since(start)

	slices.Sort(latencies)
	pct := func(p float64) float64 {
		i := int(float64(len(latencies)-1) * p)
		return latencies[i]
	}

	return loadResult{
		Name:      name,
		Ops:       totalOps,
		Workers:   workers,
		Elapsed:   elapsed,
		OpsPerSec: float64(totalOps) / elapsed.Seconds(),
		P50MS:     pct(0.50),
		P95MS:     pct(0.95),
		P99MS:     pct(0.99),
		Errors:    errCount.Load(),
	}
}

func printResult(r loadResult) {
	fmt.Printf("%-44s | ops=%4d | %7.1f ops/s | p50=%6.2fms p95=%6.2fms p99=%6.2fms | errs=%d\n",
		r.Name, r.Ops, r.OpsPerSec, r.P50MS, r.P95MS, r.P99MS, r.Errors)
}

func setupBenchTenant(ctx context.Context, pool *pgxpool.Pool) string {
	var tenantID string
	slug := fmt.Sprintf("bench-%d", time.Now().UnixNano())
	if err := pool.QueryRow(ctx, `
		INSERT INTO tenants (slug, name, default_currency, status)
		VALUES ($1, 'Benchmark Tenant', 'USD', 'active')
		RETURNING id
	`, slug).Scan(&tenantID); err != nil {
		panic(err)
	}
	mk := func(code, name, t, role string, neg bool) string {
		var id string
		if err := pool.QueryRow(ctx, `
			INSERT INTO accounts (tenant_id, code, name, account_type, role, currency, allow_negative)
			VALUES ($1, $2, $3, $4, $5, 'USD', $6) RETURNING id
		`, tenantID, code, name, t, role, neg).Scan(&id); err != nil {
			panic(err)
		}
		return id
	}
	clearing := mk("clearing:royalty_inflow", "Clearing", "asset", "clearing", true)
	_ = mk("settlement:payout_outflow", "Settlement", "asset", "settlement", true)
	_ = mk("clearing:chargeback", "Chargeback", "asset", "chargeback", true)
	susp := mk("suspense:rounding", "Suspense", "liability", "suspense_rounding", true)
	c := mk("payable:creator:maya", "Creator", "liability", "creator", false)
	p := mk("payable:producer:kai", "Producer", "liability", "producer", false)
	l := mk("payable:label:nova", "Label", "liability", "label", false)
	pf := mk("revenue:platform_fee", "Platform", "revenue", "platform", false)

	if _, err := pool.Exec(ctx, `
		INSERT INTO split_rules (tenant_id, code, name, version, currency, source_account_id, suspense_account_id, allocations, is_active)
		VALUES (
			$1, 'default_royalty_split', 'Default', 1, 'USD', $2, $3,
			jsonb_build_array(
				jsonb_build_object('account_id', $4::text, 'role', 'creator',  'bps', 5000, 'priority', 1),
				jsonb_build_object('account_id', $5::text, 'role', 'producer', 'bps', 2000, 'priority', 2),
				jsonb_build_object('account_id', $6::text, 'role', 'label',    'bps', 2000, 'priority', 3),
				jsonb_build_object('account_id', $7::text, 'role', 'platform', 'bps', 1000, 'priority', 4)
			), TRUE
		),
		(
			$1, 'reversed_9999', 'Reversed 9999', 1, 'USD', $2, $3,
			jsonb_build_array(
				jsonb_build_object('account_id', $7::text, 'role', 'platform', 'bps', 1000, 'priority', 1),
				jsonb_build_object('account_id', $6::text, 'role', 'label',    'bps', 2000, 'priority', 2),
				jsonb_build_object('account_id', $5::text, 'role', 'producer', 'bps', 2000, 'priority', 3),
				jsonb_build_object('account_id', $4::text, 'role', 'creator',  'bps', 4999, 'priority', 4)
			), TRUE
		)
	`, tenantID, clearing, susp, c, p, l, pf); err != nil {
		panic(err)
	}
	return tenantID
}
