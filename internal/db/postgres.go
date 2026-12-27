package db

import (
	"context"
	"fmt"

	"github.com/KHARSHAVARDHAN-eng/Creator-Royalties-Split-Settlement-Clearinghouse/internal/config"
	"github.com/jackc/pgx/v5/pgxpool"
)

// NewPostgresPool initializes a PostgreSQL connection pool and verifies connectivity.
func NewPostgresPool(ctx context.Context, cfg config.Config) (*pgxpool.Pool, error) {
	poolCfg, err := pgxpool.ParseConfig(cfg.DatabaseURL)
	if err != nil {
		return nil, fmt.Errorf("parse DATABASE_URL: %w", err)
	}

	poolCfg.MaxConns = cfg.DBMaxConns
	poolCfg.MinConns = cfg.DBMinConns
	poolCfg.MaxConnLifetime = cfg.DBMaxConnLifetime
	poolCfg.MaxConnIdleTime = cfg.DBMaxConnIdleTime

	pool, err := pgxpool.NewWithConfig(ctx, poolCfg)
	if err != nil {
		return nil, fmt.Errorf("create postgres pool: %w", err)
	}

	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("ping postgres: %w", err)
	}

	return pool, nil
}

// PostgresHealthChecker verifies PostgreSQL query execution health.
type PostgresHealthChecker struct {
	pool *pgxpool.Pool
}

// NewPostgresHealthChecker wraps a pgxpool.Pool for health probes.
func NewPostgresHealthChecker(pool *pgxpool.Pool) *PostgresHealthChecker {
	return &PostgresHealthChecker{pool: pool}
}

// Ping executes a lightweight query to confirm PostgreSQL readiness.
func (c *PostgresHealthChecker) Ping(ctx context.Context) error {
	var one int
	if err := c.pool.QueryRow(ctx, "SELECT 1").Scan(&one); err != nil {
		return fmt.Errorf("postgres query failed: %w", err)
	}
	if one != 1 {
		return fmt.Errorf("unexpected postgres health check result: %d", one)
	}
	return nil
}
