package db_test

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/KHARSHAVARDHAN-eng/Creator-Royalties-Split-Settlement-Clearinghouse/internal/config"
	"github.com/KHARSHAVARDHAN-eng/Creator-Royalties-Split-Settlement-Clearinghouse/internal/db"
	"github.com/KHARSHAVARDHAN-eng/Creator-Royalties-Split-Settlement-Clearinghouse/internal/httpserver"
	"github.com/KHARSHAVARDHAN-eng/Creator-Royalties-Split-Settlement-Clearinghouse/migrations"
	"github.com/KHARSHAVARDHAN-eng/Creator-Royalties-Split-Settlement-Clearinghouse/seeds"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/redis/go-redis/v9"
)

const (
	seedTenantID       = "11111111-1111-4111-8111-111111111111"
	seedClearingAcctID = "22222222-2222-4222-8222-222222222201"
	seedSuspenseAcctID = "22222222-2222-4222-8222-222222222204"
	seedCreatorAcctID  = "22222222-2222-4222-8222-222222222205"
	seedProducerAcctID = "22222222-2222-4222-8222-222222222206"
)

func setupLiveDeps(t *testing.T) (*pgxpool.Pool, *redis.Client) {
	t.Helper()
	if testing.Short() {
		t.Skip("skipping live Postgres/Redis integration test in -short mode")
	}

	cfg, err := config.Load()
	if err != nil {
		t.Fatalf("config.Load: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	pool, err := db.NewPostgresPool(ctx, cfg)
	if err != nil {
		t.Fatalf("connect postgres (%s): %v", cfg.DatabaseURL, err)
	}
	t.Cleanup(pool.Close)

	rdb, err := db.NewRedisClient(ctx, cfg)
	if err != nil {
		t.Fatalf("connect redis (%s): %v", cfg.RedisAddr, err)
	}
	t.Cleanup(func() { _ = rdb.Close() })

	return pool, rdb
}

func TestPhase1MigrationsSeedAndHealthSmoke(t *testing.T) {
	pool, rdb := setupLiveDeps(t)
	ctx := context.Background()

	migrator := db.NewMigrator(pool, migrations.FS)

	// 1. Run migrations twice to verify idempotency and checksum validation.
	if _, err := migrator.Up(ctx); err != nil {
		t.Fatalf("first migrator.Up failed: %v", err)
	}
	appliedSecond, err := migrator.Up(ctx)
	if err != nil {
		t.Fatalf("second migrator.Up failed: %v", err)
	}
	if len(appliedSecond) != 0 {
		t.Fatalf("second migrator.Up applied %v, want 0 new migrations", appliedSecond)
	}

	// 2. Verify all required tables exist.
	requiredTables := []string{
		"schema_migrations",
		"tenants",
		"accounts",
		"split_rules",
		"events",
		"journal_entries",
		"postings",
		"idempotency_keys",
		"outbox_events",
		"reconciliation_runs",
	}
	for _, tbl := range requiredTables {
		var exists bool
		err := pool.QueryRow(ctx, `
			SELECT EXISTS (
				SELECT 1 FROM information_schema.tables
				WHERE table_schema = 'public' AND table_name = $1
			)
		`, tbl).Scan(&exists)
		if err != nil {
			t.Fatalf("check table %s: %v", tbl, err)
		}
		if !exists {
			t.Errorf("required table %q does not exist", tbl)
		}
	}

	// 3. Run seed data twice and verify idempotency.
	if _, err := migrator.Seed(ctx, seeds.FS); err != nil {
		t.Fatalf("first seed failed: %v", err)
	}
	if _, err := migrator.Seed(ctx, seeds.FS); err != nil {
		t.Fatalf("second seed failed: %v", err)
	}

	var tenantCount, acctCount, suspenseCount, ruleCount int
	if err := pool.QueryRow(ctx, `SELECT COUNT(*) FROM tenants WHERE id = $1`, seedTenantID).Scan(&tenantCount); err != nil {
		t.Fatalf("query tenant count: %v", err)
	}
	if tenantCount != 1 {
		t.Fatalf("seeded tenant count = %d, want 1", tenantCount)
	}

	if err := pool.QueryRow(ctx, `SELECT COUNT(*) FROM accounts WHERE tenant_id = $1`, seedTenantID).Scan(&acctCount); err != nil {
		t.Fatalf("query account count: %v", err)
	}
	if acctCount != 8 {
		t.Fatalf("seeded account count = %d, want 8", acctCount)
	}

	if err := pool.QueryRow(ctx, `SELECT COUNT(*) FROM accounts WHERE tenant_id = $1 AND role = 'suspense_rounding'`, seedTenantID).Scan(&suspenseCount); err != nil {
		t.Fatalf("query suspense account count: %v", err)
	}
	if suspenseCount != 1 {
		t.Fatalf("suspense_rounding account count = %d, want 1", suspenseCount)
	}

	if err := pool.QueryRow(ctx, `SELECT COUNT(*) FROM split_rules WHERE tenant_id = $1 AND code = 'default_royalty_split'`, seedTenantID).Scan(&ruleCount); err != nil {
		t.Fatalf("query split_rules count: %v", err)
	}
	if ruleCount != 1 {
		t.Fatalf("default_royalty_split count = %d, want 1", ruleCount)
	}

	// 4. Smoke test live GET /healthz against Docker Postgres & Redis.
	srv := httpserver.New(httpserver.Options{
		ServiceName:   "royalties-clearinghouse",
		HealthTimeout: 2 * time.Second,
		Logger:        slog.New(slog.NewJSONHandler(io.Discard, nil)),
		Postgres:      db.NewPostgresHealthChecker(pool),
		Redis:         db.NewRedisHealthChecker(rdb),
	})

	req := httptest.NewRequest(http.MethodGet, "/healthz", nil)
	rec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("GET /healthz status = %d, want 200; body=%s", rec.Code, rec.Body.String())
	}

	var health httpserver.HealthResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &health); err != nil {
		t.Fatalf("unmarshal health response: %v", err)
	}
	if health.Status != "ok" {
		t.Errorf("health.Status = %q, want ok", health.Status)
	}
	if health.Checks["postgres"].Status != "ok" {
		t.Errorf("postgres check = %+v, want ok", health.Checks["postgres"])
	}
	if health.Checks["redis"].Status != "ok" {
		t.Errorf("redis check = %+v, want ok", health.Checks["redis"])
	}
}

func TestLedgerDatabaseInvariants(t *testing.T) {
	pool, _ := setupLiveDeps(t)
	ctx := context.Background()

	migrator := db.NewMigrator(pool, migrations.FS)
	if _, err := migrator.Up(ctx); err != nil {
		t.Fatalf("migrator.Up: %v", err)
	}
	if _, err := migrator.Seed(ctx, seeds.FS); err != nil {
		t.Fatalf("migrator.Seed: %v", err)
	}

	t.Run("balanced journal entry passes zero-sum check and resists mutation", func(t *testing.T) {
		tx, err := pool.Begin(ctx)
		if err != nil {
			t.Fatalf("begin tx: %v", err)
		}
		defer func() { _ = tx.Rollback(ctx) }()

		var entryID string
		err = tx.QueryRow(ctx, `
			INSERT INTO journal_entries (tenant_id, entry_type, currency, description)
			VALUES ($1, 'royalty_split', 'USD', 'balanced invariant test')
			RETURNING id
		`, seedTenantID).Scan(&entryID)
		if err != nil {
			t.Fatalf("insert journal_entry: %v", err)
		}

		_, err = tx.Exec(ctx, `
			INSERT INTO postings (journal_entry_id, tenant_id, account_id, direction, amount_minor, currency)
			VALUES
				($1, $2, $3, 'debit',  1000, 'USD'),
				($1, $2, $4, 'credit',  700, 'USD'),
				($1, $2, $5, 'credit',  300, 'USD')
		`, entryID, seedTenantID, seedClearingAcctID, seedCreatorAcctID, seedProducerAcctID)
		if err != nil {
			t.Fatalf("insert balanced postings: %v", err)
		}

		// Force deferred zero-sum constraint triggers to evaluate inside this rolled-back tx.
		if _, err := tx.Exec(ctx, `SET CONSTRAINTS ALL IMMEDIATE`); err != nil {
			t.Fatalf("balanced journal entry unexpectedly failed zero-sum check: %v", err)
		}

		// Verify append-only immutability on journal_entries (UPDATE & DELETE must fail).
		if _, err := tx.Exec(ctx, `SAVEPOINT sp_je_upd`); err != nil {
			t.Fatalf("savepoint: %v", err)
		}
		_, err = tx.Exec(ctx, `UPDATE journal_entries SET description = 'tampered' WHERE id = $1`, entryID)
		assertPGErrorCode(t, err, "23001", "UPDATE journal_entries")
		_, _ = tx.Exec(ctx, `ROLLBACK TO SAVEPOINT sp_je_upd`)

		if _, err := tx.Exec(ctx, `SAVEPOINT sp_je_del`); err != nil {
			t.Fatalf("savepoint: %v", err)
		}
		_, err = tx.Exec(ctx, `DELETE FROM journal_entries WHERE id = $1`, entryID)
		assertPGErrorCode(t, err, "23001", "DELETE journal_entries")
		_, _ = tx.Exec(ctx, `ROLLBACK TO SAVEPOINT sp_je_del`)

		// Verify append-only immutability on postings (UPDATE & DELETE must fail).
		if _, err := tx.Exec(ctx, `SAVEPOINT sp_p_upd`); err != nil {
			t.Fatalf("savepoint: %v", err)
		}
		_, err = tx.Exec(ctx, `UPDATE postings SET amount_minor = 9999 WHERE journal_entry_id = $1`, entryID)
		assertPGErrorCode(t, err, "23001", "UPDATE postings")
		_, _ = tx.Exec(ctx, `ROLLBACK TO SAVEPOINT sp_p_upd`)

		if _, err := tx.Exec(ctx, `SAVEPOINT sp_p_del`); err != nil {
			t.Fatalf("savepoint: %v", err)
		}
		_, err = tx.Exec(ctx, `DELETE FROM postings WHERE journal_entry_id = $1`, entryID)
		assertPGErrorCode(t, err, "23001", "DELETE postings")
		_, _ = tx.Exec(ctx, `ROLLBACK TO SAVEPOINT sp_p_del`)
	})

	t.Run("unbalanced journal entry is rejected by zero-sum trigger", func(t *testing.T) {
		tx, err := pool.Begin(ctx)
		if err != nil {
			t.Fatalf("begin tx: %v", err)
		}
		defer func() { _ = tx.Rollback(ctx) }()

		var entryID string
		err = tx.QueryRow(ctx, `
			INSERT INTO journal_entries (tenant_id, entry_type, currency, description)
			VALUES ($1, 'royalty_split', 'USD', 'unbalanced invariant test')
			RETURNING id
		`, seedTenantID).Scan(&entryID)
		if err != nil {
			t.Fatalf("insert journal_entry: %v", err)
		}

		_, err = tx.Exec(ctx, `
			INSERT INTO postings (journal_entry_id, tenant_id, account_id, direction, amount_minor, currency)
			VALUES
				($1, $2, $3, 'debit',  1000, 'USD'),
				($1, $2, $4, 'credit',  999, 'USD')
		`, entryID, seedTenantID, seedClearingAcctID, seedCreatorAcctID)
		if err != nil {
			t.Fatalf("insert postings: %v", err)
		}

		_, err = tx.Exec(ctx, `SET CONSTRAINTS ALL IMMEDIATE`)
		assertPGErrorCode(t, err, "23514", "unbalanced zero-sum trigger")
	})

	t.Run("duplicate tenant idempotency key is rejected", func(t *testing.T) {
		tx, err := pool.Begin(ctx)
		if err != nil {
			t.Fatalf("begin tx: %v", err)
		}
		defer func() { _ = tx.Rollback(ctx) }()

		hash := "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
		_, err = tx.Exec(ctx, `
			INSERT INTO idempotency_keys (tenant_id, idempotency_key, endpoint, request_hash)
			VALUES ($1, 'idem-phase1-test', 'POST /v1/events/royalties', $2)
		`, seedTenantID, hash)
		if err != nil {
			t.Fatalf("first idempotency_keys insert: %v", err)
		}

		_, err = tx.Exec(ctx, `
			INSERT INTO idempotency_keys (tenant_id, idempotency_key, endpoint, request_hash)
			VALUES ($1, 'idem-phase1-test', 'POST /v1/events/royalties', $2)
		`, seedTenantID, hash)
		assertPGErrorCode(t, err, "23505", "duplicate (tenant_id, idempotency_key)")
	})

	t.Run("invalid split rule exceeding 10000 bps is rejected", func(t *testing.T) {
		tx, err := pool.Begin(ctx)
		if err != nil {
			t.Fatalf("begin tx: %v", err)
		}
		defer func() { _ = tx.Rollback(ctx) }()

		_, err = tx.Exec(ctx, `
			INSERT INTO split_rules (
				tenant_id, code, name, version, currency,
				source_account_id, suspense_account_id, allocations
			)
			VALUES (
				$1, 'invalid_rule_test', 'Invalid >100% Split', 1, 'USD',
				$2, $3,
				jsonb_build_array(
					jsonb_build_object('account_id', $4::text, 'role', 'creator', 'bps', 6000),
					jsonb_build_object('account_id', $5::text, 'role', 'producer', 'bps', 5000)
				)
			)
		`, seedTenantID, seedClearingAcctID, seedSuspenseAcctID, seedCreatorAcctID, seedProducerAcctID)
		assertPGErrorCode(t, err, "23514", "split_rules bps > 10000")
	})
}

func assertPGErrorCode(t *testing.T, err error, wantCode, label string) {
	t.Helper()
	if err == nil {
		t.Fatalf("%s unexpectedly succeeded; want PostgreSQL SQLSTATE %s", label, wantCode)
	}
	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) {
		t.Fatalf("%s returned non-PgError: %v", label, err)
	}
	if pgErr.Code != wantCode {
		t.Fatalf("%s returned SQLSTATE %s (%s), want %s", label, pgErr.Code, pgErr.Message, wantCode)
	}
}
