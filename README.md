# Creator Royalties & Split-Settlement Clearinghouse

A production-style, multi-tenant **double-entry financial ledger and split-settlement clearinghouse** written in Go, backed by **PostgreSQL 16** and **Redis 7**.

It ingests high-contention creator/producer/label/platform royalty events with deterministic integer basis-point splitting, handles immutable full and partial contra-entry reversals (refunds and chargebacks), settles payout batches safely via crash-recoverable workers, publishes domain events through a transactional outbox into Redis Streams, and reconciles settled payouts against external bank/processor settlement reports with automated mismatch alerts and Prometheus observability.

---

## Core Guarantees & Financial Invariants

- **Strict Double-Entry Zero-Sum Conservation**: Every `journal_entry` requires `>= 2` postings with `SUM(debit) == SUM(credit) > 0`, verified in Go and enforced on `COMMIT` by PostgreSQL deferred `CONSTRAINT TRIGGER`s (`enforce_journal_entry_zero_sum`, SQLSTATE `23514`).
- **Append-Only Ledger Immutability**: `journal_entries` and `postings` forbid `UPDATE` and `DELETE` via `BEFORE UPDATE OR DELETE` triggers (`prevent_ledger_mutation`, SQLSTATE `23001`). Refunds and chargebacks append linked contra-entries (`reversed_entry_id`) without ever mutating history.
- **Zero Floating-Point Arithmetic**: All amounts are integer `BIGINT` minor units (`100` = \$1.00 USD). Splits use 128-bit integer Hamilton largest-remainder rounding (`math/bits.Mul64`/`Div64`, safe up to `math.MaxInt64`), deterministic tie-breaking (`Remainder DESC → Priority ASC → AccountID ASC`), and route unallocated basis-point residuals (e.g., 3-way `3333/3333/3333 = 9999 bps`) into a canonical `suspense_rounding` account.
- **Zero-Drift Partial Reversals**: Sequential partial refunds/chargebacks apportion debits proportionally against each original credited account's remaining reversible balance (`original_credit - prior_contra_debits`), guaranteeing an exact `0` unwind with zero rounding drift on full reversal.
- **Strong Idempotency (`Idempotency-Key` + SHA-256 Hash)**: Mutating endpoints (`ingest`, `reverse`, `payouts/batches`) atomically claim `(tenant_id, idempotency_key)` inside the ACID transaction. Matching retries replay the exact stored response (`Idempotency-Replayed: true`); payload mismatches or cross-endpoint key reuse return `409 Conflict` with **zero writes**.
- **Deadlock-Free Hot-Account Concurrency**: Every write transaction acquires account locks in canonical ascending UUID order (`SELECT ... FROM accounts WHERE id = ANY($1) ORDER BY id ASC FOR UPDATE`) under a strict acyclic global lock hierarchy—eliminating PostgreSQL deadlocks (`40P01`) even under 32–60 concurrent goroutines contending on the same accounts.
- **Crash-Safe Transactional Outbox & Payout Settlement**: Background workers claim work via `FOR UPDATE SKIP LOCKED`, recover expired leases automatically, fence stale workers with `WHERE locked_by = $workerID`, apply capped exponential backoff on transient failures, move poison pills to `dead_letter` / `failed`, and pair with idempotent payout rails and Redis `SET NX` consumer deduplication.
- **Continuous Reconciliation & Mismatch Alerts**: Periodic and on-demand runs perform internal double-entry/balance self-audits and item-level diffs against external settlement files, persisting variances in `reconciliation_runs`, emitting transactional `reconciliation.mismatch_detected` outbox alerts, and exposing `/v1/reconciliation/alerts` and `/metrics`.

---

## System Architecture

### Visual Flow (Mermaid)

```mermaid
flowchart LR
    Clients["DSP / Webhook / Operator Clients"] -->|HTTP + Idempotency-Key| API["Go REST API (cmd/api)"]

    subgraph Core["ACID Domain Services (PostgreSQL 16)"]
        Ingest["IngestService\n(128-bit Largest-Remainder\n+ suspense_rounding)"]
        Reverse["ReversalService\n(Immutable Contra-Entries\nFull & Partial)"]
        Query["QueryService\n(Balances, Statements,\nJournal Entries)"]
        PayoutSvc["Payout Service\n(Reservation Guard +\nBatch Creation)"]
        Recon["Reconciliation Runner\n(Self-Audit + Diffs +\nMismatch Alerts)"]
    end

    API --> Ingest & Reverse & Query & PayoutSvc & Recon

    subgraph PG["PostgreSQL 16 (Append-Only Ledger + Outbox)"]
        LedgerTables["tenants • accounts • split_rules\nevents • journal_entries • postings\nidempotency_keys"]
        PayoutTables["payout_batches\npayout_batch_items"]
        OutboxTable["outbox_events\n(pending / processing / published / dead_letter)"]
        ReconTable["reconciliation_runs\n(matched / mismatch / failed)"]
    end

    Ingest & Reverse --> LedgerTables & OutboxTable
    PayoutSvc --> PayoutTables & OutboxTable
    Query --> LedgerTables
    Recon --> LedgerTables & PayoutTables & ReconTable & OutboxTable

    subgraph Workers["Background Workers (SKIP LOCKED + Lease Fencing)"]
        PayoutWorker["Payout Settlement Worker\n(Idempotent Rail + Double-Entry Post)"]
        OutboxWorker["Outbox Dispatcher\n(Backoff + Lease Recovery + DLQ)"]
        ReconCron["Periodic Reconciliation\nScheduler"]
    end

    PayoutWorker <--> PayoutTables
    PayoutWorker --> LedgerTables & OutboxTable
    PayoutWorker --> Rail["External Payout Rail\n(Provider Interface / Simulator)"]
    OutboxWorker <--> OutboxTable
    OutboxWorker -->|XADD| Redis["Redis 7 Streams\n+ IdempotentConsumer Dedup"]
    ReconCron --> Recon

    API -->|/metrics & slog JSON| Obs["Observability\n(Prometheus Text / JSON + Sanitized Logs)"]
```

### ASCII Overview

```text
                       Idempotency-Key + JSON
  Clients / DSPs ─────────────────────────────────► Go HTTP API (:8080)
                                                     ├── POST /v1/events/ingest          (ACID split + ordered FOR UPDATE)
                                                     ├── POST /v1/events/reverse         (Immutable contra-entry)
                                                     ├── GET  /v1/accounts/*             (Balances & paginated statements)
                                                     ├── GET  /v1/journal-entries/*      (Hydrated double-entry ledger)
                                                     ├── POST/GET /v1/payouts/batches*   (Reserved batches + settlement)
                                                     ├── POST/GET /v1/reconciliation/*   (Self-audit, diffs & alerts)
                                                     ├── GET/POST /v1/outbox*            (Inspection & DLQ requeue)
                                                     └── GET  /healthz, /metrics         (Probes & Prometheus/JSON metrics)
                                                                  │
                                                                  ▼
                                               ┌─────────────────────────────────────┐
                                               │           PostgreSQL 16             │
                                               │  • Append-only journal_entries/     │
                                               │    postings (SQLSTATE 23001 guard)  │
                                               │  • Deferred zero-sum commit trigger │
                                               │  • payout_batches / items           │
                                               │  • outbox_events / recon_runs       │
                                               └──────────┬──────────────┬───────────┘
                                                          │              │
                     FOR UPDATE SKIP LOCKED + Lease Fencing              │ FOR UPDATE SKIP LOCKED
                                   │                                     │
                                   ▼                                     ▼
                       ┌───────────────────────┐             ┌───────────────────────┐
                       │   Payout Worker       │             │   Outbox Dispatcher   │
                       │  • Idempotent Rail    │             │  • Exp. Backoff + DLQ │
                       │  • payout_batch JE    │             │  • XADD Redis Streams │
                       └───────────────────────┘             └───────────┬───────────┘
                                                                         ▼
                                                             ┌───────────────────────┐
                                                             │   Redis 7 Streams     │
                                                             │  + Dedup Consumer     │
                                                             └───────────────────────┘
```

---

## Quickstart

### Prerequisites
- **Go 1.26+**
- **Docker Desktop** (or Docker Engine with Compose v2)

### 1. Start PostgreSQL 16 & Redis 7
```bash
make up
```
> Default host ports: PostgreSQL on `localhost:5434` (avoids colliding with local Postgres on `5432`/`5433`), Redis on `localhost:6379`. Copy `.env.example` to `.env` if you want to override defaults.

### 2. Apply Migrations & Idempotent Seed Data
```bash
make migrate
make migrate-status
make seed
```
Seed data creates sample tenant **`Acme Music Collective`** (`tenant_id`: `11111111-1111-4111-8111-111111111111`), 8 chart-of-accounts entries (clearing, settlement, chargeback, `suspense:rounding`, creator, producer, label, platform), and `default_royalty_split` v1 (`5000 / 2000 / 2000 / 1000` bps).

### 3. Run the API Server & Background Workers
```bash
make run
```
Verify liveness and dependencies:
```bash
curl -s http://localhost:8080/healthz
```

---

## API Reference

All responses are JSON (`Content-Type: application/json; charset=utf-8`) except `GET /metrics` (Prometheus text by default, or JSON with `?format=json`). Every response includes an `X-Request-Id` header. Mutating endpoints require `Idempotency-Key` and return `Idempotency-Key` and `Idempotency-Replayed: true|false`.

| Method & Route | Purpose | Key Headers / Query Params |
|---|---|---|
| `GET /healthz` | Concurrent Postgres + Redis readiness probe (`200` / `503`) | — |
| `GET /metrics` | Prometheus exposition (`text/plain`) or JSON snapshot | Optional `?format=json` |
| `POST /v1/events/ingest` | Atomic royalty split ingestion (`201`, `409` on hash mismatch/dup) | Required `Idempotency-Key` |
| `POST /v1/events/reverse` | Full (`amount_minor` omitted) or partial contra-entry refund/chargeback | Required `Idempotency-Key` |
| `GET /v1/accounts` | List tenant accounts & materialized balances | `?tenant_id=<uuid>[&role=...&currency=...]` |
| `GET /v1/accounts/{account_id}/balance` | Single tenant-scoped account balance snapshot | `?tenant_id=<uuid>` |
| `GET /v1/accounts/{account_id}/statement` | Account statement with period debit/credit totals & pagination | `?tenant_id=<uuid>[&from=&to=&limit=&offset=]` |
| `GET /v1/journal-entries` | List immutable journal entries hydrated with balanced postings | `?tenant_id=<uuid>[&event_id=&entry_type=&limit=&offset=]` |
| `GET /v1/journal-entries/{entry_id}` | Single immutable journal entry with all postings | `?tenant_id=<uuid>` |
| `POST /v1/payouts/batches` | Create idempotent payout batch (explicit `items` or auto-sweep) | Required `Idempotency-Key` |
| `GET /v1/payouts/batches` | List payout batches hydrated with payout items | `?tenant_id=<uuid>[&status=&limit=&offset=]` |
| `GET /v1/payouts/batches/{batch_id}` | Retrieve a payout batch & settlement journal entry link | `?tenant_id=<uuid>` |
| `POST /v1/payouts/batches/{batch_id}/settle` | Trigger crash-safe settlement immediately (fenced with worker) | `?tenant_id=<uuid>` |
| `GET /v1/outbox` | Inspect outbox events (`pending`, `processing`, `published`, `dead_letter`) | `?tenant_id=<uuid>[&status=&limit=&offset=]` |
| `POST /v1/outbox/{outbox_id}/requeue` | Reset a `dead_letter` outbox event back to `pending` (`attempts=0`) | `?tenant_id=<uuid>` |
| `POST /v1/reconciliation/runs` | Run on-demand self-audit + external settlement diff | JSON body (`external_items` optional) |
| `GET /v1/reconciliation/runs` | List persisted reconciliation runs | `?tenant_id=<uuid>[&status=&limit=&offset=]` |
| `GET /v1/reconciliation/runs/{run_id}` | Fetch a single reconciliation run with discrepancy details | `?tenant_id=<uuid>` |
| `GET /v1/reconciliation/alerts` | List active `mismatch` and `failed` reconciliation alerts by severity | `?tenant_id=<uuid>[&limit=&offset=]` |

### Example End-to-End Flow (`curl`)

```bash
TENANT="11111111-1111-4111-8111-111111111111"

# 1. Ingest a 101-cent royalty event (largest-remainder awards 51 / 20 / 20 / 10)
curl -s -X POST http://localhost:8080/v1/events/ingest \
  -H "Content-Type: application/json" \
  -H "Idempotency-Key: demo-ingest-101" \
  -d "{
    \"tenant_id\": \"$TENANT\",
    \"external_event_id\": \"dsp-spotify-demo-101\",
    \"split_rule_code\": \"default_royalty_split\",
    \"gross_amount_minor\": 101,
    \"currency\": \"USD\",
    \"payload\": {\"dsp\": \"spotify\", \"track\": \"aurora\"}
  }"

# 2. Issue a partial 50-cent refund contra-entry (original postings stay immutable)
curl -s -X POST http://localhost:8080/v1/events/reverse \
  -H "Content-Type: application/json" \
  -H "Idempotency-Key: demo-refund-50" \
  -d "{
    \"tenant_id\": \"$TENANT\",
    \"original_external_event_id\": \"dsp-spotify-demo-101\",
    \"external_event_id\": \"refund-demo-50\",
    \"reversal_type\": \"refund\",
    \"amount_minor\": 50,
    \"reason\": \"Partial DSP refund\"
  }"

# 3. Create a payout batch sweeping all remaining payable balances
curl -s -X POST http://localhost:8080/v1/payouts/batches \
  -H "Content-Type: application/json" \
  -H "Idempotency-Key: demo-payout-1" \
  -d "{
    \"tenant_id\": \"$TENANT\",
    \"batch_reference\": \"demo-batch-2026-w4\",
    \"currency\": \"USD\"
  }"

# 4. Inspect balances, statements, reconciliation alerts, and Prometheus metrics
curl -s "http://localhost:8080/v1/accounts?tenant_id=$TENANT"
curl -s "http://localhost:8080/v1/reconciliation/alerts?tenant_id=$TENANT"
curl -s "http://localhost:8080/metrics"
```

---

## Project Layout

```text
.
├── cmd/
│   ├── api/                 # HTTP server + graceful outbox, payout & reconciliation workers
│   ├── migrate/             # Advisory-locked SQL schema migrator & idempotent seeder
│   └── bench/               # Reproducible live PostgreSQL + Redis load benchmark harness
├── internal/
│   ├── config/              # Typed environment configuration loader & validator
│   ├── db/                  # pgxpool, go-redis, health probes & embedded migrator
│   ├── httpserver/          # net/http router, middleware, REST handlers & metrics endpoint
│   ├── ledger/              # 128-bit rounding, idempotency hashing, ingest, reversal & queries
│   ├── observability/       # Race-free Prometheus/JSON metrics & secret-redacting slog helpers
│   ├── outbox/              # SKIP LOCKED dispatcher, backoff, lease recovery, DLQ & Redis Streams
│   ├── payout/              # Reserved payout batch creation & crash-safe settlement worker
│   └── reconciliation/      # Ledger self-audit, settlement diffing, periodic runner & alert store
├── migrations/
│   ├── 000001_initial_schema.sql   # Core double-entry ledger, triggers, outbox & reconciliation
│   └── 000002_payout_batches.sql   # Payout batches & payout batch items
├── seeds/
│   └── 001_sample_tenant.sql       # Idempotent sample tenant, chart of accounts & split rule
├── BENCHMARKS.md            # Real measured CPU microbenchmarks & live load test numbers
├── FAILURE_MODES.md         # 16-scenario fault-tolerance matrix & recovery guarantees
├── Dockerfile               # Multi-stage Alpine production image (api + migrate)
├── docker-compose.yml       # Postgres 16 + Redis 7 (+ optional api profile)
└── Makefile                 # Dev, migration, test, vet, build & benchmark targets
```

---

## Testing, Static Analysis & Benchmarks

```bash
# Static analysis
make vet

# Fast unit tests only (-short -race, no Docker required)
make test-unit

# Full unit + live Postgres/Redis integration + concurrency + failure-mode suite (-race)
make test

# Build api and migrate binaries
make build

# Run CPU microbenchmarks and live Postgres/Redis load harness
make bench
```

---

## Deep-Dive Documentation

- **[BENCHMARKS.md](BENCHMARKS.md)**: Real local CPU microbenchmarks (`~237–322 ns/op` 128-bit rounding) and live Docker PostgreSQL 16 + Redis 7 throughput/latency results (`194.7 ops/s` hot-account concurrent ingest with 0 deadlocks, `3,382.7 ops/s` idempotent replay, `1,239.6 msg/s` outbox → Redis Streams).
- **[FAILURE_MODES.md](FAILURE_MODES.md)**: Complete catalog of 16 failure modes—idempotency races, hot-account deadlocks, rounding drift, ledger tampering, concurrent over-reversals, double payout reservations, Redis/broker outages, worker crashes, split-brain leases, and reconciliation variances—mapped to their enforcing mechanisms and automated tests.
