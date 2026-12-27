# Failure Modes & Fault-Tolerance Guarantees

This document catalogs the concrete failure modes handled by the **Creator Royalties & Split-Settlement Clearinghouse**, the invariant protected in each scenario, the exact enforcement mechanism in PostgreSQL/Go, observable API/metric behavior, and the automated test proving each guarantee.

---

## Summary Matrix

| # | Failure Mode | Primary Protection | Observable Outcome | Verified By |
|---|---|---|---|---|
| 1 | Duplicate webhook / network retry | `(tenant_id, idempotency_key)` + SHA-256 hash | Exact cached `201` replay (`Idempotency-Replayed: true`), 0 extra ledger writes | `TestIngestIdempotencyReplayAndConflictZeroWrites`, `TestReversalIdempotencyReplayConflictAndZeroWrites`, `TestPayoutLifecycleIdempotencyReservationAndSettlement` |
| 2 | Reused idempotency key with mutated payload or different endpoint | Stored `endpoint` + `request_hash` comparison inside ACID tx | `409 Conflict` (`idempotency_conflict`), **zero writes** across all tables | `TestIngestIdempotencyReplayAndConflictZeroWrites`, `TestReversalIdempotencyReplayConflictAndZeroWrites` |
| 3 | Concurrent same-key race (N clients retry simultaneously) | PostgreSQL unique index lock on `INSERT ... ON CONFLICT DO NOTHING` | Exactly 1 writer commits; N-1 block and replay identical response | `TestIngestConcurrentSameIdempotencyKeyRace`, `TestIngestConcurrentIdempotencyConflictRace` |
| 4 | Duplicate `external_event_id` under new idempotency key | `uq_events_tenant_external_id` unique constraint | `409 Conflict` (`duplicate_external_event`), full rollback (no leaked idempotency row) | `TestIngestIdempotencyReplayAndConflictZeroWrites`, `TestReversalIdempotencyReplayConflictAndZeroWrites` |
| 5 | Hot-account deadlocks under overlapping rules or mixed ingest/reversal | Strict global lock hierarchy + `ORDER BY id ASC FOR UPDATE` | 0 PostgreSQL deadlocks (`40P01`), 100% linearizable balance/version updates | `TestIngestConcurrentHotAccountStress`, `TestReversalConcurrentOverReversalAndMixedHotAccountStress` |
| 6 | Floating-point drift / penny loss on uneven splits | 128-bit integer Hamilton largest-remainder (`math/bits`) + `suspense_rounding` | Exact conservation `sum(shares) + suspense == gross` up to `math.MaxInt64` | `TestCalculateSplitPermutationInvarianceAndOverflowSafety`, `TestIngestExactLargestRemainderAndSuspenseRounding` |
| 7 | Ledger mutation / tampering attempt (`UPDATE`/`DELETE`) | `BEFORE UPDATE OR DELETE` trigger `prevent_ledger_mutation()` | Rejected with SQLSTATE `23001` (`restrict_violation`); contra-entries required | `TestLedgerDatabaseInvariants` |
| 8 | Unbalanced double-entry commit attempt | Deferred `CONSTRAINT TRIGGER` `enforce_journal_entry_zero_sum()` | Transaction aborted on `COMMIT` with SQLSTATE `23514` (`check_violation`) | `TestLedgerDatabaseInvariants` |
| 9 | Concurrent partial over-reversal race (e.g., 10 × 300 against 1000) | Row-level `SELECT ... FROM events ... FOR UPDATE` on original event | Exactly 3 succeed (900), 7 rejected with `422` (`reversal_exceeds_remaining`) | `TestReversalConcurrentOverReversalAndMixedHotAccountStress` |
| 10 | Concurrent double payout batch reservation | Ordered `accounts FOR UPDATE` minus pending/processing `payout_batch_items` | Second batch rejected with `422` (`insufficient_balance`); zero over-scheduling | `TestPayoutLifecycleIdempotencyReservationAndSettlement` |
| 11 | Chargeback drains payable balance before payout batch settles | Re-validation of `allow_negative \|\| newBalance >= 0` under `accounts FOR UPDATE` | Batch transitions cleanly to `failed`, emits `payout_batch.failed`, zero negative balances | `TestPayoutFailureModesBackoffCrashRecoveryAndRace` |
| 12 | Broker / Redis transient outage during outbox dispatch | Outbox DB-first persistence + exponential backoff (`next_attempt_at`) | Row returns to `pending` with capped `base * 2^(attempt-1)` delay; recovers cleanly | `TestOutboxRedisStreamPublishAndBackoffRetry`, `TestOutboxRedisOutageHiccupAndConcurrentSkipLockedWorkers` |
| 13 | Permanent broker/provider poison pill | `attempts >= max_attempts` dead-letter / failure cutoff | Outbox moves to `dead_letter` (recoverable via `POST /v1/outbox/{id}/requeue`); payout marks `failed` and releases reservations | `TestOutboxDeadLetterAndRequeue`, `TestPayoutFailureModesBackoffCrashRecoveryAndRace` |
| 14 | Worker crash mid-flight & stale-worker split-brain | `FOR UPDATE SKIP LOCKED` lease expiry recovery + `locked_by` fencing + idempotent provider/consumer | Orphaned lease reclaimed after `LeaseDuration`; stale ACK returns `ErrLeaseLost`; Redis `IdempotentConsumer` & idempotent `Provider` prevent duplicate side effects | `TestOutboxCrashRecoveryLeaseFencingAndDuplicateDeliveryDedup`, `TestPayoutFailureModesBackoffCrashRecoveryAndRace` |
| 15 | External settlement report variance / missing or orphan transfer | `reconciliation.Runner` item-level diff + internal zero-sum self-audit | Persists `status='mismatch'` in `reconciliation_runs`, emits transactional `reconciliation.mismatch_detected` outbox alert, exposes `GET /v1/reconciliation/alerts`, increments Prometheus counters | `TestReconciliationMatchedMismatchAlertsAndProviderFailure`, `TestPhase5ReconciliationAndMetricsHTTPEndToEnd` |
| 16 | Credential/secret leakage in logs or DB `last_error` columns | `observability.SanitizeError` redaction & truncation | DSN passwords, Bearer tokens, and `password`/`api_key`/`token` pairs redacted to `[REDACTED]` | `TestSanitizeErrorAndJSONLoggerHygiene`, `TestReconciliationMatchedMismatchAlertsAndProviderFailure` |

---

## Detailed Failure Scenarios & Recovery Walkthroughs

### 1. Idempotency & Duplicate Delivery Across All Mutating Endpoints
- **Applies to**: `POST /v1/events/ingest`, `POST /v1/events/reverse`, `POST /v1/payouts/batches`.
- **Mechanism**:
  1. Every mutating request requires a non-empty `Idempotency-Key` header.
  2. Request fields and JSON `payload`/`metadata` are deterministically canonicalized (keys recursively sorted, integers preserved via `json.Decoder.UseNumber()`, timestamps normalized to UTC, server-side defaults excluded) and hashed with SHA-256 (`64` lowercase hex chars).
  3. Inside the ACID transaction, the service executes `INSERT INTO idempotency_keys (...) ON CONFLICT (tenant_id, idempotency_key) DO NOTHING RETURNING id`.
  4. **Concurrent race**: PostgreSQL's unique index blocks concurrent transactions sharing `(tenant_id, idempotency_key)` until the first commits or rolls back. If the first commits, waiting transactions read the committed `completed` row and either replay (`Idempotency-Replayed: true`) or reject with `409 Conflict` (`idempotency_conflict`, zero writes). If the first rolls back on error, PostgreSQL unblocks the next transaction to retry cleanly—leaving zero leaked `in_progress` rows.
  5. **Cross-endpoint guard**: Because `endpoint` is checked alongside `request_hash`, reusing an ingest key on `/v1/events/reverse` or `/v1/payouts/batches` is always rejected with `409 Conflict`.

### 2. Hot-Account Deadlock Prevention (Global Lock Hierarchy)
- **Failure**: Concurrent royalty ingests, overlapping split rules listing accounts in different orders, reversals, and payout settlements contending on shared accounts (`clearing:royalty_inflow`, `payable:creator:*`, `suspense:rounding`) would deadlock (`SQLSTATE 40P01`) without canonical lock ordering.
- **Mechanism**: Every write transaction follows a strict acyclic lock order:
  1. `idempotency_keys` (unique per `(tenant_id, idempotency_key)`)
  2. Target `events` row (reversals only) or `payout_batches` row (settlement only) — never locked by ingest
  3. `accounts` rows via `SELECT ... FROM accounts WHERE tenant_id = $1 AND id = ANY($2::uuid[]) ORDER BY id ASC FOR UPDATE`
  4. Append-only inserts (`events`, `journal_entries`, `postings`, `outbox_events`) and ordered updates
- **Result**: Circular waits are structurally impossible. Verified under 60-goroutine hot-account stress tests and 40-goroutine mixed ingest + reversal stress tests with zero deadlocks.

### 3. Double-Entry & Rounding Conservation Failures
- **Rounding drift**: `internal/ledger/rounding.go` (`CalculateSplit`) and `internal/ledger/reversal.go` (`CalculateReversal`) perform zero floating-point arithmetic, using 128-bit integer arithmetic (`math/bits.Mul64` / `bits.Div64`).
  - For splits with `total_bps < 10000` (e.g., 3-way `3333/3333/3333 = 9999 bps`), residual minor units route deterministically to `suspense_rounding`.
  - For sequential partial reversals, shares are computed against each account's remaining reversible balance (`original_credit - prior_contra_debits`), guaranteeing exact `0` residual unwind on completion with zero cumulative rounding drift.
- **Database safety net**: Even if application code had a bug, PostgreSQL enforces:
  - `trg_journal_entries_append_only` & `trg_postings_append_only` (SQLSTATE `23001` on any `UPDATE` or `DELETE`)
  - `trg_journal_entries_zero_sum` & `trg_postings_zero_sum` (deferred `CONSTRAINT TRIGGER` raising SQLSTATE `23514` if `COUNT(postings) < 2` or `SUM(debit) != SUM(credit)`)
  - `chk_accounts_negative_balance` (`allow_negative OR balance_minor >= 0`)
  - `chk_accounts_balance_matches_totals` (debit-normal vs credit-normal balance integrity)

### 4. Broker / Redis Outages, Worker Crashes & At-Least-Once Duplicate Delivery
- **Outbox claim & lease recovery (`internal/outbox/dispatcher.go`)**:
  - Workers claim batches with `FOR UPDATE SKIP LOCKED` over `(status = 'pending' AND next_attempt_at <= now) OR (status = 'processing' AND locked_at <= now - lease_duration)`, incrementing `attempts` on claim and committing the claim transaction **before** calling Redis/broker I/O.
  - **Transient Redis outage**: `Publish` fails, DB row transitions back to `pending` with `next_attempt_at = now + min(base * 2^(attempt-1), maxBackoff)` and sanitized `last_error`.
  - **Poison pill**: Once `attempts >= max_attempts`, the row moves to `dead_letter`, increments `clearinghouse_outbox_events_total{event="dead_lettered"}`, and stops polling until operator intervention via `POST /v1/outbox/{outbox_id}/requeue`.
  - **Crash after Redis `XADD` before DB `published` ACK**: After `LeaseDuration` elapses, another worker reclaims the row, publishes again (at-least-once), and marks it `published`. If the stalled worker wakes up late, its `WHERE id = $id AND status = 'processing' AND locked_by = $workerID` fencing update affects 0 rows (`ErrLeaseLost`). Downstream consumers wrap side effects with `outbox.IdempotentConsumer` (`Redis SET NX EX` keyed by `outbox_id`) to guarantee exactly-once processing.

### 5. Payout Worker Crashes, External Rail Failures & Concurrent Chargebacks
- **Double-scheduling guard**: `payout.Service.CreateBatch` locks candidate payable accounts `ORDER BY id ASC FOR UPDATE` and subtracts `SUM(amount_minor)` of existing `pending`/`processing` `payout_batch_items` before validating `available >= requested`.
- **Crash after external payment rail executes**: `payout.Provider.ExecuteBatch` receives `BatchID` as the provider idempotency key. When a recovery worker reclaims an expired lease and re-invokes `ExecuteBatch(BatchID)`, the idempotent rail returns the existing `ProviderBatchID` and `ItemRefs` without sending a second transfer. `CommitSettlement` re-locks `payout_batches FOR UPDATE` and returns cleanly without double-posting if the batch is already `settled`.
- **Permanent rail failure**: Marks `payout_batches` and `payout_batch_items` as `failed`, emits `payout_batch.failed` to the outbox, and immediately releases the reserved payable balances so a replacement batch can retry cleanly.
- **Chargeback before settlement**: If a chargeback drains a creator's payable account between batch creation and settlement, `CommitSettlement` rolls back the ledger tx before inserting any postings, marks the batch `failed` (`insufficient_balance`), and emits `payout_batch.failed`—preserving `balance_minor >= 0` on all payable accounts.

### 6. Reconciliation Mismatches & External Report Outages
- **Internal ledger self-audit**: Every reconciliation run audits `SUM(debits) == SUM(credits)` and `accounts.balance_minor == SUM(postings)` across all tenant accounts for the currency; any internal drift is flagged `critical`.
- **External report mismatch**: Item-level diff detects `missing_in_external`, `missing_in_ledger`, `amount_mismatch`, `currency_mismatch`, and `duplicate_external_ref`, enforces PostgreSQL `CHECK (variance_minor = ledger_total_minor - external_total_minor)`, persists `status = 'mismatch'` in `reconciliation_runs`, atomically inserts `reconciliation.mismatch_detected` into `outbox_events`, invokes `AlertSink`, logs structured `reconciliation_mismatch_alert`, and exposes the alert via `GET /v1/reconciliation/alerts`.
- **Report fetch failure**: Persists `status = 'failed'` with sanitized `error_message` (credentials redacted), emits `reconciliation.run_failed` outbox alert, and surfaces a `critical` alert on `GET /v1/reconciliation/alerts`.
