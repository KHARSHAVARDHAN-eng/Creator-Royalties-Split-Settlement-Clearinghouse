# Benchmarks & Load Test Results

All measurements below were collected locally against live Docker containers (**PostgreSQL 16 Alpine** + **Redis 7 Alpine**) with full ACID transactions, PostgreSQL deferred zero-sum constraint triggers, append-only immutability triggers, ordered `SELECT ... FOR UPDATE` row locking, idempotency hashing/persistence, and transactional outbox writes enabled.

---

## Test Environment

| Component | Details |
|---|---|
| Host Hardware | Apple M1 (8 cores, 8 GiB RAM, macOS `arm64`) |
| Go Toolchain | `go1.26.5 darwin/amd64` (running under Rosetta 2) |
| Database | Docker `postgres:16-alpine` (default config, host port `5434`) |
| Broker / Cache | Docker `redis:7-alpine` (AOF enabled, host port `6379`) |
| Connection Pool | `pgxpool` with `DB_MAX_CONNS=40` during load harness |
| Date Measured | `2026-12-28` |

---

## 1. Pure CPU Microbenchmarks

Reproduce with:
```bash
go test -run=^$ -bench=. -benchmem -count=1 ./internal/ledger
```

| Benchmark | Iterations | Latency (`ns/op`) | Throughput (single core) | Memory (`B/op`) | Allocations (`allocs/op`) |
|---|---:|---:|---:|---:|---:|
| `BenchmarkCalculateSplit4Party-8` | 3,692,913 | `322.2 ns/op` | ~3.10M ops/s | `320 B/op` | `1` |
| `BenchmarkCalculateSplitSuspense9999-8` | 5,264,929 | `236.7 ns/op` | ~4.22M ops/s | `240 B/op` | `1` |
| `BenchmarkCalculateReversalPartial-8` | 1,716,108 | `738.0 ns/op` | ~1.36M ops/s | `320 B/op` | `2` |
| `BenchmarkHashIngestRequest-8` | 200,706 | `6,005 ns/op` | ~166.5k ops/s | `2,458 B/op` | `36` |

**Takeaway**: 128-bit integer Hamilton largest-remainder rounding (`math/bits.Mul64` / `bits.Div64`) executes in **~237–322 ns** with **1 allocation**, and canonical JSON + SHA-256 request hashing takes **~6 µs**—negligible compared to PostgreSQL transaction I/O.

---

## 2. Live PostgreSQL + Redis Load Benchmarks

Reproduce with:
```bash
make bench
# or directly:
DATABASE_URL="postgres://clearinghouse:clearinghouse@localhost:5434/clearinghouse?sslmode=disable" \
REDIS_ADDR="localhost:6379" \
go run ./cmd/bench
```

### Ledger Write, Replay & Mixed Contention Workloads

All write workloads below intentionally contend on a **single tenant's exact same hot accounts** (`clearing:royalty_inflow`, `payable:creator:maya`, `payable:producer:kai`, `payable:label:nova`, `revenue:platform_fee`, `suspense:rounding`) to stress worst-case lock contention and deadlock prevention:

| Workload | Total Ops | Workers | Throughput | p50 | p95 | p99 | Errors / Deadlocks |
|---|---:|---:|---:|---:|---:|---:|---:|
| Ingest (hot accounts, sequential) | 200 | 1 | **168.9 ops/s** | `5.48 ms` | `6.74 ms` | `13.22 ms` | `0` |
| Ingest (hot accounts, concurrent) | 400 | 8 | **194.7 ops/s** | `37.81 ms` | `68.47 ms` | `84.66 ms` | `0` |
| Ingest (overlapping opposite-order rules, `default_royalty_split` + `reversed_9999`) | 400 | 32 | **146.5 ops/s** | `178.94 ms` | `360.60 ms` | `379.42 ms` | `0` |
| Idempotent Replay (same key, read-only conflict lookup) | 400 | 16 | **3,382.7 ops/s** | `4.40 ms` | `6.51 ms` | `10.38 ms` | `0` |
| Mixed Ingest + Partial Contra-Entry Reversal | 200 | 16 | **176.1 ops/s** | `115.81 ms` | `165.47 ms` | `180.38 ms` | `0` |

### Outbox, Payout Settlement & Reconciliation Latencies

| Operation | Scope | Elapsed | Throughput / Result |
|---|---|---:|---|
| Outbox Dispatcher → Redis Streams (`XADD`, `batch=50`) | 1,200 pending outbox events | `968.08 ms` | **1,239.6 msg/s** (0 dropped, 0 duplicates) |
| Payout Batch Create + Atomic Settlement (`payout_batch` entry) | 3 payable accounts (`515,777` minor units) | `32.92 ms` | Balanced debit/credit + outbox emitted |
| Reconciliation Run (Internal Self-Audit + Settlement Diff) | 8 accounts audited + 3 settled items (`checked=11`) | `14.60 ms` | `status=matched`, `variance_minor=0` |

---

## 3. Concurrency & Scaling Analysis

1. **Zero Deadlocks Under Extreme Contention**:
   - Even with 32 concurrent workers applying overlapping split rules whose JSONB allocations list hot accounts in opposite orders—and 16 workers interleaving `POST /v1/events/ingest` with `POST /v1/events/reverse`—**zero PostgreSQL deadlocks (`40P01`)** occurred because every transaction locks `accounts` in canonical ascending UUID order (`ORDER BY id ASC FOR UPDATE`).
2. **Hot-Account Serialization Bound**:
   - Single-tenant hot-account write throughput peaks near **~195 tx/s** because every transaction serializes on the same shared `clearing:royalty_inflow` and `revenue:platform_fee` rows inside a single local Docker PostgreSQL container.
   - To scale beyond single-row hot-account limits in multi-thousand TPS production environments, clearing/platform accounts can be sharded into `N` sub-accounts (e.g., `clearing:royalty_inflow:shard_0..15`) hashed by `event_id` and periodically consolidated via `adjustment` journal entries, while multi-tenant workloads already scale horizontally across independent tenant account rows.
3. **Fast Idempotent Replay Path**:
   - Retries matching an existing `(tenant_id, idempotency_key)` skip account locking and ledger inserts entirely, sustaining **3,382.7 req/s** at **4.40 ms p50** on local Docker Postgres.
4. **Outbox Dispatch Headroom**:
   - Single-worker batched outbox dispatch sustains **1,239.6 msg/s** into Redis Streams (~6× higher than single-tenant write throughput), and scales linearly across multiple workers via `FOR UPDATE SKIP LOCKED`.
