package db

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io/fs"
	"sort"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// migrationAdvisoryLockKey is a fixed 64-bit PostgreSQL advisory lock ID used to serialize
// schema migrations and seed runs across concurrent processes.
const migrationAdvisoryLockKey int64 = 724910384710293847

// MigrationStatus represents the applied state of a single SQL migration file.
type MigrationStatus struct {
	Version   string
	Checksum  string
	Applied   bool
	AppliedAt *time.Time
}

// Migrator executes embedded SQL schema migrations and idempotent seed scripts.
type Migrator struct {
	pool         *pgxpool.Pool
	migrationsFS fs.FS
}

// NewMigrator returns a Migrator bound to a PostgreSQL pool and migration filesystem.
func NewMigrator(pool *pgxpool.Pool, migrationsFS fs.FS) *Migrator {
	return &Migrator{
		pool:         pool,
		migrationsFS: migrationsFS,
	}
}

// Up applies all pending SQL migrations in lexicographical order inside ACID transactions.
// It verifies SHA-256 checksums of already-applied migrations to guard against drift.
func (m *Migrator) Up(ctx context.Context) ([]string, error) {
	conn, release, err := m.acquireLockedConn(ctx)
	if err != nil {
		return nil, err
	}
	defer release()

	if err := ensureMigrationsTable(ctx, conn); err != nil {
		return nil, err
	}

	applied, err := loadAppliedMigrations(ctx, conn)
	if err != nil {
		return nil, err
	}

	files, err := listSQLFiles(m.migrationsFS)
	if err != nil {
		return nil, fmt.Errorf("list migration files: %w", err)
	}

	var newlyApplied []string
	for _, filename := range files {
		raw, err := fs.ReadFile(m.migrationsFS, filename)
		if err != nil {
			return nil, fmt.Errorf("read migration %s: %w", filename, err)
		}
		checksum := sha256Hex(raw)

		if existing, ok := applied[filename]; ok {
			if existing.checksum != checksum {
				return nil, fmt.Errorf(
					"migration checksum mismatch for %s: applied=%s current=%s",
					filename, existing.checksum, checksum,
				)
			}
			continue
		}

		tx, err := conn.BeginTx(ctx, pgx.TxOptions{})
		if err != nil {
			return nil, fmt.Errorf("begin tx for migration %s: %w", filename, err)
		}

		if _, err := tx.Exec(ctx, string(raw)); err != nil {
			_ = tx.Rollback(ctx)
			return nil, fmt.Errorf("execute migration %s: %w", filename, err)
		}

		if _, err := tx.Exec(
			ctx,
			`INSERT INTO schema_migrations (version, checksum) VALUES ($1, $2)`,
			filename, checksum,
		); err != nil {
			_ = tx.Rollback(ctx)
			return nil, fmt.Errorf("record migration %s: %w", filename, err)
		}

		if err := tx.Commit(ctx); err != nil {
			return nil, fmt.Errorf("commit migration %s: %w", filename, err)
		}

		newlyApplied = append(newlyApplied, filename)
	}

	return newlyApplied, nil
}

// Status reports all known migration files and whether each has been applied.
func (m *Migrator) Status(ctx context.Context) ([]MigrationStatus, error) {
	conn, release, err := m.acquireLockedConn(ctx)
	if err != nil {
		return nil, err
	}
	defer release()

	if err := ensureMigrationsTable(ctx, conn); err != nil {
		return nil, err
	}

	applied, err := loadAppliedMigrations(ctx, conn)
	if err != nil {
		return nil, err
	}

	files, err := listSQLFiles(m.migrationsFS)
	if err != nil {
		return nil, fmt.Errorf("list migration files: %w", err)
	}

	statuses := make([]MigrationStatus, 0, len(files))
	for _, filename := range files {
		raw, err := fs.ReadFile(m.migrationsFS, filename)
		if err != nil {
			return nil, fmt.Errorf("read migration %s: %w", filename, err)
		}
		st := MigrationStatus{
			Version:  filename,
			Checksum: sha256Hex(raw),
		}
		if rec, ok := applied[filename]; ok {
			t := rec.appliedAt
			st.Applied = true
			st.AppliedAt = &t
		}
		statuses = append(statuses, st)
	}
	return statuses, nil
}

// Seed executes all idempotent SQL seed files in lexicographical order inside ACID transactions.
func (m *Migrator) Seed(ctx context.Context, seedFS fs.FS) ([]string, error) {
	conn, release, err := m.acquireLockedConn(ctx)
	if err != nil {
		return nil, err
	}
	defer release()

	files, err := listSQLFiles(seedFS)
	if err != nil {
		return nil, fmt.Errorf("list seed files: %w", err)
	}

	executed := make([]string, 0, len(files))
	for _, filename := range files {
		raw, err := fs.ReadFile(seedFS, filename)
		if err != nil {
			return nil, fmt.Errorf("read seed %s: %w", filename, err)
		}

		tx, err := conn.BeginTx(ctx, pgx.TxOptions{})
		if err != nil {
			return nil, fmt.Errorf("begin tx for seed %s: %w", filename, err)
		}

		if _, err := tx.Exec(ctx, string(raw)); err != nil {
			_ = tx.Rollback(ctx)
			return nil, fmt.Errorf("execute seed %s: %w", filename, err)
		}

		if err := tx.Commit(ctx); err != nil {
			return nil, fmt.Errorf("commit seed %s: %w", filename, err)
		}

		executed = append(executed, filename)
	}

	return executed, nil
}

func (m *Migrator) acquireLockedConn(ctx context.Context) (*pgxpool.Conn, func(), error) {
	conn, err := m.pool.Acquire(ctx)
	if err != nil {
		return nil, nil, fmt.Errorf("acquire postgres connection: %w", err)
	}

	if _, err := conn.Exec(ctx, `SELECT pg_advisory_lock($1)`, migrationAdvisoryLockKey); err != nil {
		conn.Release()
		return nil, nil, fmt.Errorf("acquire migration advisory lock: %w", err)
	}

	release := func() {
		unlockCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_, _ = conn.Exec(unlockCtx, `SELECT pg_advisory_unlock($1)`, migrationAdvisoryLockKey)
		conn.Release()
	}

	return conn, release, nil
}

type appliedRecord struct {
	checksum  string
	appliedAt time.Time
}

func ensureMigrationsTable(ctx context.Context, conn *pgxpool.Conn) error {
	_, err := conn.Exec(ctx, `
		CREATE TABLE IF NOT EXISTS schema_migrations (
			version    TEXT        PRIMARY KEY,
			checksum   CHAR(64)    NOT NULL,
			applied_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
		)
	`)
	if err != nil {
		return fmt.Errorf("ensure schema_migrations table: %w", err)
	}
	return nil
}

func loadAppliedMigrations(ctx context.Context, conn *pgxpool.Conn) (map[string]appliedRecord, error) {
	rows, err := conn.Query(ctx, `SELECT version, checksum, applied_at FROM schema_migrations`)
	if err != nil {
		return nil, fmt.Errorf("query schema_migrations: %w", err)
	}
	defer rows.Close()

	applied := make(map[string]appliedRecord)
	for rows.Next() {
		var version, checksum string
		var appliedAt time.Time
		if err := rows.Scan(&version, &checksum, &appliedAt); err != nil {
			return nil, fmt.Errorf("scan schema_migrations row: %w", err)
		}
		applied[version] = appliedRecord{
			checksum:  checksum,
			appliedAt: appliedAt,
		}
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate schema_migrations: %w", err)
	}
	return applied, nil
}

func listSQLFiles(fsys fs.FS) ([]string, error) {
	entries, err := fs.ReadDir(fsys, ".")
	if err != nil {
		return nil, err
	}
	var files []string
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		if strings.HasSuffix(entry.Name(), ".sql") {
			files = append(files, entry.Name())
		}
	}
	sort.Strings(files)
	return files, nil
}

func sha256Hex(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}
