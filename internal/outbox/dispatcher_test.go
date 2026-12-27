package outbox_test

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
	"github.com/KHARSHAVARDHAN-eng/Creator-Royalties-Split-Settlement-Clearinghouse/internal/outbox"
	"github.com/KHARSHAVARDHAN-eng/Creator-Royalties-Split-Settlement-Clearinghouse/migrations"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/redis/go-redis/v9"
)

func discardLogger() *slog.Logger {
	return slog.New(slog.NewJSONHandler(io.Discard, nil))
}

func TestComputeBackoff(t *testing.T) {
	base := 1 * time.Second
	maxB := 10 * time.Second

	cases := []struct {
		attempt int
		want    time.Duration
	}{
		{0, 1 * time.Second},
		{1, 1 * time.Second},
		{2, 2 * time.Second},
		{3, 4 * time.Second},
		{4, 8 * time.Second},
		{5, 10 * time.Second}, // capped
		{10, 10 * time.Second},
	}
	for _, tc := range cases {
		if got := outbox.ComputeBackoff(tc.attempt, base, maxB); got != tc.want {
			t.Errorf("ComputeBackoff(%d) = %v, want %v", tc.attempt, got, tc.want)
		}
	}
}

func setupOutboxLiveDeps(t *testing.T) (*pgxpool.Pool, *redis.Client) {
	t.Helper()
	if testing.Short() {
		t.Skip("skipping live outbox Postgres/Redis test in -short mode")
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

	rdb, err := db.NewRedisClient(ctx, cfg)
	if err != nil {
		t.Fatalf("NewRedisClient: %v", err)
	}
	t.Cleanup(func() { _ = rdb.Close() })

	migrator := db.NewMigrator(pool, migrations.FS)
	if _, err := migrator.Up(ctx); err != nil {
		t.Fatalf("migrator.Up: %v", err)
	}

	return pool, rdb
}

func createOutboxTestTenant(t *testing.T, pool *pgxpool.Pool, label string) string {
	t.Helper()
	var id string
	slug := fmt.Sprintf("outbox-%s-%d", label, time.Now().UnixNano())
	if err := pool.QueryRow(context.Background(), `
		INSERT INTO tenants (slug, name, default_currency, status)
		VALUES ($1, $2, 'USD', 'active')
		RETURNING id
	`, slug, "Outbox Test "+label).Scan(&id); err != nil {
		t.Fatalf("create tenant: %v", err)
	}
	return id
}

func insertOutboxRow(t *testing.T, pool *pgxpool.Pool, tenantID, eventType string, maxAttempts int, nextAttempt time.Time) string {
	t.Helper()
	var id string
	if err := pool.QueryRow(context.Background(), `
		INSERT INTO outbox_events (
			tenant_id, aggregate_type, aggregate_id, event_type, payload,
			status, attempts, max_attempts, next_attempt_at
		)
		VALUES ($1, 'journal_entry', gen_random_uuid(), $2, '{"amount":100}'::jsonb, 'pending', 0, $3, $4)
		RETURNING id
	`, tenantID, eventType, maxAttempts, nextAttempt).Scan(&id); err != nil {
		t.Fatalf("insert outbox_events: %v", err)
	}
	return id
}

type funcPublisher struct {
	fn func(ctx context.Context, msg outbox.Message) error
}

func (f funcPublisher) Publish(ctx context.Context, msg outbox.Message) error {
	return f.fn(ctx, msg)
}

func TestOutboxRedisStreamPublishAndBackoffRetry(t *testing.T) {
	pool, rdb := setupOutboxLiveDeps(t)
	ctx := context.Background()
	tenantID := createOutboxTestTenant(t, pool, "backoff")

	streamKey := fmt.Sprintf("test:outbox:stream:%d", time.Now().UnixNano())
	t.Cleanup(func() { _ = rdb.Del(context.Background(), streamKey).Err() })

	redisPub := outbox.NewRedisStreamPublisher(rdb, streamKey)

	// Flaky broker: fails twice (simulating transient Redis/broker hiccup), succeeds on 3rd attempt.
	var calls atomic.Int32
	flakyPub := funcPublisher{fn: func(ctx context.Context, msg outbox.Message) error {
		n := calls.Add(1)
		if n <= 2 {
			return fmt.Errorf("simulated broker hiccup #%d", n)
		}
		return redisPub.Publish(ctx, msg)
	}}

	now := time.Now().UTC().Truncate(time.Second)
	clock := func() time.Time { return now }

	outboxID := insertOutboxRow(t, pool, tenantID, "royalty_split.posted", 4, now)

	disp := outbox.NewDispatcher(pool, flakyPub, outbox.DispatcherConfig{
		WorkerID:      "worker-backoff-1",
		TenantID:      tenantID,
		BatchSize:     10,
		LeaseDuration: 30 * time.Second,
		BaseBackoff:   5 * time.Second,
		MaxBackoff:    60 * time.Second,
		Logger:        discardLogger(),
		Clock:         clock,
	})

	// Attempt 1 fails -> status='pending', attempts=1, next_attempt_at = now + 5s.
	s1, err := disp.ProcessOnce(ctx)
	if err != nil {
		t.Fatalf("cycle 1 error: %v", err)
	}
	if s1.Claimed != 1 || s1.Retried != 1 || s1.Published != 0 {
		t.Fatalf("cycle 1 stats=%+v, want claimed=1 retried=1", s1)
	}

	// Polling before backoff expires (now + 4s) must claim 0 rows.
	now = now.Add(4 * time.Second)
	sEarly, err := disp.ProcessOnce(ctx)
	if err != nil {
		t.Fatalf("early cycle error: %v", err)
	}
	if sEarly.Claimed != 0 {
		t.Fatalf("early cycle claimed %d rows before backoff elapsed, want 0", sEarly.Claimed)
	}

	// Advance to now + 6s -> Attempt 2 fails -> next_attempt_at = now + 10s (2*5s).
	now = now.Add(2 * time.Second)
	s2, err := disp.ProcessOnce(ctx)
	if err != nil {
		t.Fatalf("cycle 2 error: %v", err)
	}
	if s2.Claimed != 1 || s2.Retried != 1 {
		t.Fatalf("cycle 2 stats=%+v, want claimed=1 retried=1", s2)
	}

	// Advance 9s (< 10s backoff) -> still 0 claimed.
	now = now.Add(9 * time.Second)
	if sWait, _ := disp.ProcessOnce(ctx); sWait.Claimed != 0 {
		t.Fatalf("claimed %d rows before 10s backoff elapsed, want 0", sWait.Claimed)
	}

	// Advance 2s (total 11s >= 10s) -> Attempt 3 succeeds and writes to Redis Stream!
	now = now.Add(2 * time.Second)
	s3, err := disp.ProcessOnce(ctx)
	if err != nil {
		t.Fatalf("cycle 3 error: %v", err)
	}
	if s3.Claimed != 1 || s3.Published != 1 {
		t.Fatalf("cycle 3 stats=%+v, want claimed=1 published=1", s3)
	}

	// Verify DB row is published with cleared lock/error.
	var status string
	var attempts int
	var lastErr, lockedBy *string
	var publishedAt *time.Time
	if err := pool.QueryRow(ctx, `
		SELECT status, attempts, last_error, locked_by, published_at
		FROM outbox_events WHERE id = $1
	`, outboxID).Scan(&status, &attempts, &lastErr, &lockedBy, &publishedAt); err != nil {
		t.Fatalf("query outbox row: %v", err)
	}
	if status != "published" || attempts != 3 || lastErr != nil || lockedBy != nil || publishedAt == nil {
		t.Fatalf("unexpected final outbox state: status=%q attempts=%d lastErr=%v lockedBy=%v publishedAt=%v",
			status, attempts, lastErr, lockedBy, publishedAt)
	}

	// Verify Redis Stream actually contains the published message.
	entries, err := rdb.XRange(ctx, streamKey, "-", "+").Result()
	if err != nil {
		t.Fatalf("redis XRange: %v", err)
	}
	if len(entries) != 1 {
		t.Fatalf("redis stream len = %d, want 1", len(entries))
	}
	if entries[0].Values["outbox_id"] != outboxID || entries[0].Values["event_type"] != "royalty_split.posted" {
		t.Errorf("unexpected stream entry values: %+v", entries[0].Values)
	}
}

func TestOutboxDeadLetterAndRequeue(t *testing.T) {
	pool, rdb := setupOutboxLiveDeps(t)
	ctx := context.Background()
	tenantID := createOutboxTestTenant(t, pool, "dlq")

	streamKey := fmt.Sprintf("test:outbox:dlq:%d", time.Now().UnixNano())
	t.Cleanup(func() { _ = rdb.Del(context.Background(), streamKey).Err() })

	now := time.Now().UTC().Truncate(time.Second)
	clock := func() time.Time { return now }

	outboxID := insertOutboxRow(t, pool, tenantID, "royalty_split.posted", 3, now)

	alwaysFail := funcPublisher{fn: func(context.Context, outbox.Message) error {
		return errors.New("broker permanently unreachable")
	}}
	dispFail := outbox.NewDispatcher(pool, alwaysFail, outbox.DispatcherConfig{
		WorkerID:    "worker-dlq-fail",
		TenantID:    tenantID,
		BaseBackoff: 1 * time.Second,
		MaxBackoff:  10 * time.Second,
		Logger:      discardLogger(),
		Clock:       clock,
	})

	// Attempts 1 and 2 retry; attempt 3 transitions to dead_letter.
	for attempt := 1; attempt <= 3; attempt++ {
		st, err := dispFail.ProcessOnce(ctx)
		if err != nil {
			t.Fatalf("attempt %d error: %v", attempt, err)
		}
		if attempt < 3 && (st.Retried != 1 || st.DeadLettered != 0) {
			t.Fatalf("attempt %d stats=%+v, want retried=1", attempt, st)
		}
		if attempt == 3 && (st.DeadLettered != 1 || st.Retried != 0) {
			t.Fatalf("attempt 3 stats=%+v, want dead_lettered=1", st)
		}
		now = now.Add(15 * time.Second)
	}

	// Dead-lettered rows are not polled again automatically.
	if st, _ := dispFail.ProcessOnce(ctx); st.Claimed != 0 {
		t.Fatalf("dead_letter row was re-claimed: %+v", st)
	}

	// Requeue dead_letter event and dispatch with healthy Redis publisher.
	dispHealthy := outbox.NewDispatcher(pool, outbox.NewRedisStreamPublisher(rdb, streamKey), outbox.DispatcherConfig{
		WorkerID: "worker-dlq-recover",
		TenantID: tenantID,
		Logger:   discardLogger(),
		Clock:    clock,
	})

	requeued, err := dispHealthy.RequeueDeadLetter(ctx, tenantID, outboxID)
	if err != nil {
		t.Fatalf("RequeueDeadLetter: %v", err)
	}
	if requeued.Status != "pending" || requeued.Attempts != 0 {
		t.Fatalf("requeued record = %+v, want pending/0", requeued)
	}

	// Requeueing a non-dead_letter row must fail with ErrNotDeadLetter.
	if _, err := dispHealthy.RequeueDeadLetter(ctx, tenantID, outboxID); !errors.Is(err, outbox.ErrNotDeadLetter) {
		t.Fatalf("requeue non-dlq err=%v, want ErrNotDeadLetter", err)
	}

	st, err := dispHealthy.ProcessOnce(ctx)
	if err != nil {
		t.Fatalf("healthy recovery cycle error: %v", err)
	}
	if st.Published != 1 {
		t.Fatalf("recovery stats=%+v, want published=1", st)
	}
}

func TestOutboxCrashRecoveryLeaseFencingAndDuplicateDeliveryDedup(t *testing.T) {
	pool, rdb := setupOutboxLiveDeps(t)
	ctx := context.Background()
	tenantID := createOutboxTestTenant(t, pool, "crash-dedup")

	streamKey := fmt.Sprintf("test:outbox:crash:%d", time.Now().UnixNano())
	dedupPrefix := fmt.Sprintf("test:dedup:%d:", time.Now().UnixNano())
	t.Cleanup(func() { _ = rdb.Del(context.Background(), streamKey).Err() })

	now := time.Now().UTC().Truncate(time.Second)
	clock := func() time.Time { return now }

	outboxID := insertOutboxRow(t, pool, tenantID, "royalty_split.posted", 5, now)
	redisPub := outbox.NewRedisStreamPublisher(rdb, streamKey)

	workerA := outbox.NewDispatcher(pool, redisPub, outbox.DispatcherConfig{
		WorkerID:      "worker-A-crashed",
		TenantID:      tenantID,
		LeaseDuration: 30 * time.Second,
		Logger:        discardLogger(),
		Clock:         clock,
	})
	workerB := outbox.NewDispatcher(pool, redisPub, outbox.DispatcherConfig{
		WorkerID:      "worker-B-recovery",
		TenantID:      tenantID,
		LeaseDuration: 30 * time.Second,
		Logger:        discardLogger(),
		Clock:         clock,
	})

	// 1. Worker A claims the row and successfully publishes to Redis, then CRASHES before MarkPublished!
	claimed, err := workerA.ClaimBatch(ctx)
	if err != nil || len(claimed) != 1 {
		t.Fatalf("workerA ClaimBatch len=%d err=%v, want 1", len(claimed), err)
	}
	if err := redisPub.Publish(ctx, claimed[0]); err != nil {
		t.Fatalf("workerA publish to Redis: %v", err)
	}

	// 2. While Worker A's lease is still active (now + 20s < 30s), Worker B must NOT steal it.
	now = now.Add(20 * time.Second)
	if st, err := workerB.ProcessOnce(ctx); err != nil || st.Claimed != 0 {
		t.Fatalf("workerB stole active lease: stats=%+v err=%v", st, err)
	}

	// 3. Lease expires (now + 35s > 30s): Worker B reclaims the orphaned row, re-publishes (at-least-once), and marks published.
	now = now.Add(15 * time.Second)
	stB, err := workerB.ProcessOnce(ctx)
	if err != nil {
		t.Fatalf("workerB recovery ProcessOnce error: %v", err)
	}
	if stB.Claimed != 1 || stB.Published != 1 {
		t.Fatalf("workerB recovery stats=%+v, want claimed=1 published=1", stB)
	}

	// 4. Stalled Worker A wakes up late and tries to mark failed -> fencing check returns ErrLeaseLost!
	if _, err := workerA.MarkFailed(ctx, claimed[0], errors.New("stale timeout")); !errors.Is(err, outbox.ErrLeaseLost) {
		t.Fatalf("stalled workerA MarkFailed err=%v, want ErrLeaseLost", err)
	}

	// 5. Verify Redis Stream received duplicate delivery (2 messages with same outbox_id),
	// and IdempotentConsumer executes the downstream side effect EXACTLY ONCE!
	entries, err := rdb.XRange(ctx, streamKey, "-", "+").Result()
	if err != nil {
		t.Fatalf("XRange: %v", err)
	}
	if len(entries) != 2 {
		t.Fatalf("expected 2 at-least-once stream deliveries after crash, got %d", len(entries))
	}

	consumer := outbox.NewIdempotentConsumer(rdb, dedupPrefix, time.Minute)
	t.Cleanup(func() { _ = rdb.Del(context.Background(), dedupPrefix+outboxID).Err() })

	var sideEffects int
	for idx, entry := range entries {
		id := fmt.Sprint(entry.Values["outbox_id"])
		processed, err := consumer.ProcessOnce(ctx, id, func(context.Context) error {
			sideEffects++
			return nil
		})
		if err != nil {
			t.Fatalf("IdempotentConsumer error: %v", err)
		}
		if idx == 0 && !processed {
			t.Errorf("first delivery should report processed=true")
		}
		if idx > 0 && processed {
			t.Errorf("duplicate delivery %d should report processed=false", idx)
		}
	}
	if sideEffects != 1 {
		t.Fatalf("downstream sideEffects = %d across 2 duplicate deliveries, want exactly 1", sideEffects)
	}
}

func TestOutboxRedisOutageHiccupAndConcurrentSkipLockedWorkers(t *testing.T) {
	pool, rdb := setupOutboxLiveDeps(t)
	ctx := context.Background()
	tenantID := createOutboxTestTenant(t, pool, "hiccup-conc")

	// Part A: Live closed-port Redis hiccup gracefully triggers backoff instead of crashing.
	deadRedis := redis.NewClient(&redis.Options{
		Addr:        "127.0.0.1:1", // closed port
		DialTimeout: 200 * time.Millisecond,
		MaxRetries:  0,
	})
	t.Cleanup(func() { _ = deadRedis.Close() })

	now := time.Now().UTC().Truncate(time.Second)
	outboxID := insertOutboxRow(t, pool, tenantID, "royalty_split.posted", 3, now)

	dispDead := outbox.NewDispatcher(pool, outbox.NewRedisStreamPublisher(deadRedis, "dead-stream"), outbox.DispatcherConfig{
		WorkerID:    "worker-redis-outage",
		TenantID:    tenantID,
		BaseBackoff: 2 * time.Second,
		Logger:      discardLogger(),
		Clock:       func() time.Time { return now },
	})
	stDead, err := dispDead.ProcessOnce(ctx)
	if err != nil {
		t.Fatalf("ProcessOnce during Redis outage should handle error gracefully, got: %v", err)
	}
	if stDead.Claimed != 1 || stDead.Retried != 1 {
		t.Fatalf("Redis outage stats=%+v, want claimed=1 retried=1", stDead)
	}

	// Part B: 5 concurrent SKIP LOCKED workers draining 30 pending events + the recovered event = 31 total.
	now = now.Add(5 * time.Second)
	const extra = 30
	for i := 0; i < extra; i++ {
		insertOutboxRow(t, pool, tenantID, "royalty_split.posted", 5, now)
	}

	streamKey := fmt.Sprintf("test:outbox:conc:%d", time.Now().UnixNano())
	t.Cleanup(func() { _ = rdb.Del(context.Background(), streamKey).Err() })

	var totalPublished atomic.Int64
	var seenMu sync.Mutex
	seenIDs := make(map[string]int)

	countingPub := funcPublisher{fn: func(ctx context.Context, msg outbox.Message) error {
		seenMu.Lock()
		seenIDs[msg.ID]++
		seenMu.Unlock()
		return outbox.NewRedisStreamPublisher(rdb, streamKey).Publish(ctx, msg)
	}}

	const numWorkers = 5
	start := make(chan struct{})
	var wg sync.WaitGroup
	errCh := make(chan error, numWorkers)

	for w := 0; w < numWorkers; w++ {
		w := w
		wg.Add(1)
		go func() {
			defer wg.Done()
			disp := outbox.NewDispatcher(pool, countingPub, outbox.DispatcherConfig{
				WorkerID:  fmt.Sprintf("conc-worker-%d", w),
				TenantID:  tenantID,
				BatchSize: 5,
				Logger:    discardLogger(),
				Clock:     func() time.Time { return now },
			})
			<-start
			for {
				st, err := disp.ProcessOnce(ctx)
				if err != nil {
					errCh <- err
					return
				}
				totalPublished.Add(int64(st.Published))
				if st.Claimed == 0 {
					return
				}
			}
		}()
	}
	close(start)
	wg.Wait()
	close(errCh)

	for err := range errCh {
		t.Fatalf("concurrent outbox worker error: %v", err)
	}

	wantTotal := int64(extra + 1)
	if totalPublished.Load() != wantTotal {
		t.Fatalf("totalPublished=%d, want %d", totalPublished.Load(), wantTotal)
	}
	if len(seenIDs) != int(wantTotal) {
		t.Fatalf("distinct published IDs=%d, want %d", len(seenIDs), wantTotal)
	}
	if seenIDs[outboxID] != 1 {
		t.Errorf("recovered outboxID %s published %d times, want 1", outboxID, seenIDs[outboxID])
	}
	for id, count := range seenIDs {
		if count != 1 {
			t.Errorf("SKIP LOCKED violation: outbox %s delivered %d times", id, count)
		}
	}

	// Verify ListEvents inspection API.
	listResp, err := dispDead.ListEvents(ctx, outbox.ListFilter{TenantID: tenantID, Status: "published", Limit: 50})
	if err != nil {
		t.Fatalf("ListEvents: %v", err)
	}
	if listResp.TotalCount != int(wantTotal) {
		t.Errorf("ListEvents published TotalCount=%d, want %d", listResp.TotalCount, wantTotal)
	}
	var payloadCheck map[string]any
	if err := json.Unmarshal(listResp.Events[0].Payload, &payloadCheck); err != nil {
		t.Errorf("invalid event payload JSON: %v", err)
	}
}

func TestOutboxRecoveryAfterRedisClientKill(t *testing.T) {
	pool, adminRDB := setupOutboxLiveDeps(t)
	cfg, err := config.Load()
	if err != nil {
		t.Fatalf("config.Load: %v", err)
	}

	ctx := context.Background()
	tenantID := createOutboxTestTenant(t, pool, "redis-kill")
	streamKey := fmt.Sprintf("test:outbox:rediskill:%d", time.Now().UnixNano())
	t.Cleanup(func() { _ = adminRDB.Del(context.Background(), streamKey).Err() })

	// Dedicated single-connection Redis client with MaxRetries=0 so CLIENT KILL surfaces
	// as a genuine TCP EOF/broken pipe on the next write before reconnecting.
	pubRDB := redis.NewClient(&redis.Options{
		Addr:         cfg.RedisAddr,
		Password:     cfg.RedisPassword,
		DB:           cfg.RedisDB,
		PoolSize:     1,
		MinIdleConns: 1,
		MaxRetries:   0,
	})
	t.Cleanup(func() { _ = pubRDB.Close() })

	now := time.Now().UTC().Truncate(time.Second)
	disp := outbox.NewDispatcher(pool, outbox.NewRedisStreamPublisher(pubRDB, streamKey), outbox.DispatcherConfig{
		WorkerID:    "worker-redis-kill",
		TenantID:    tenantID,
		BaseBackoff: 2 * time.Second,
		MaxBackoff:  10 * time.Second,
		Logger:      discardLogger(),
		Clock:       func() time.Time { return now },
	})

	// 1. Publish first event to establish and verify the live Redis connection.
	id1 := insertOutboxRow(t, pool, tenantID, "royalty_split.posted", 5, now)
	st1, err := disp.ProcessOnce(ctx)
	if err != nil || st1.Published != 1 {
		t.Fatalf("initial publish stats=%+v err=%v, want published=1", st1, err)
	}

	// 2. Capture pubRDB's Redis server client ID and forcefully kill that connection from adminRDB.
	origClientID, err := pubRDB.ClientID(ctx).Result()
	if err != nil {
		t.Fatalf("pubRDB ClientID: %v", err)
	}
	killed, err := adminRDB.Do(ctx, "CLIENT", "KILL", "ID", origClientID).Int()
	if err != nil {
		t.Fatalf("admin CLIENT KILL ID %d: %v", origClientID, err)
	}
	if killed != 1 {
		t.Fatalf("CLIENT KILL ID %d killed=%d, want 1", origClientID, killed)
	}

	// 3. Enqueue a second event; dispatcher must either reconnect directly or retry cleanly after backoff.
	id2 := insertOutboxRow(t, pool, tenantID, "payout_batch.settled", 5, now)
	st2, err := disp.ProcessOnce(ctx)
	if err != nil {
		t.Fatalf("post-kill ProcessOnce returned fatal error: %v", err)
	}
	if st2.Published == 0 {
		if st2.Retried != 1 {
			t.Fatalf("expected post-kill publish or clean retry, got stats=%+v", st2)
		}
		now = now.Add(5 * time.Second)
		st3, err := disp.ProcessOnce(ctx)
		if err != nil || st3.Published != 1 {
			t.Fatalf("recovery cycle after backoff stats=%+v err=%v, want published=1", st3, err)
		}
	}

	// 4. Confirm both events are marked published in Postgres and present in the Redis Stream.
	var status2 string
	if err := pool.QueryRow(ctx, `SELECT status FROM outbox_events WHERE id = $1`, id2).Scan(&status2); err != nil {
		t.Fatalf("query second outbox status: %v", err)
	}
	if status2 != "published" {
		t.Fatalf("second outbox event status = %q, want published", status2)
	}

	entries, err := adminRDB.XRange(ctx, streamKey, "-", "+").Result()
	if err != nil {
		t.Fatalf("admin XRange: %v", err)
	}
	if len(entries) != 2 {
		t.Fatalf("redis stream len = %d, want 2", len(entries))
	}
	seen := map[string]bool{}
	for _, e := range entries {
		seen[fmt.Sprint(e.Values["outbox_id"])] = true
	}
	if !seen[id1] || !seen[id2] {
		t.Fatalf("stream missing expected outbox IDs: seen=%v want %s and %s", seen, id1, id2)
	}

	// Verify pubRDB actually re-established a fresh Redis connection after CLIENT KILL.
	newClientID, err := pubRDB.ClientID(ctx).Result()
	if err != nil {
		t.Fatalf("post-recovery ClientID: %v", err)
	}
	if newClientID == origClientID {
		t.Errorf("expected fresh Redis client ID after CLIENT KILL, still got %d", newClientID)
	}
}
