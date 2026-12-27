package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"time"

	"github.com/KHARSHAVARDHAN-eng/Creator-Royalties-Split-Settlement-Clearinghouse/internal/config"
	"github.com/KHARSHAVARDHAN-eng/Creator-Royalties-Split-Settlement-Clearinghouse/internal/db"
	"github.com/KHARSHAVARDHAN-eng/Creator-Royalties-Split-Settlement-Clearinghouse/migrations"
	"github.com/KHARSHAVARDHAN-eng/Creator-Royalties-Split-Settlement-Clearinghouse/seeds"
)

func main() {
	action := flag.String("action", "up", "migration action: up, status, or seed")
	timeout := flag.Duration("timeout", 30*time.Second, "command execution timeout")
	flag.Parse()

	cfg, err := config.Load()
	if err != nil {
		slog.Error("failed to load configuration", slog.String("error", err.Error()))
		os.Exit(1)
	}

	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{
		Level: cfg.LogLevel,
	}))

	ctx, cancel := context.WithTimeout(context.Background(), *timeout)
	defer cancel()

	pool, err := db.NewPostgresPool(ctx, cfg)
	if err != nil {
		logger.Error("failed to connect to postgres", slog.String("error", err.Error()))
		os.Exit(1)
	}
	defer pool.Close()

	migrator := db.NewMigrator(pool, migrations.FS)

	switch *action {
	case "up":
		applied, err := migrator.Up(ctx)
		if err != nil {
			logger.Error("migration up failed", slog.String("error", err.Error()))
			os.Exit(1)
		}
		if len(applied) == 0 {
			logger.Info("database schema is already up to date")
			return
		}
		for _, v := range applied {
			logger.Info("applied migration", slog.String("version", v))
		}

	case "status":
		statuses, err := migrator.Status(ctx)
		if err != nil {
			logger.Error("migration status failed", slog.String("error", err.Error()))
			os.Exit(1)
		}
		for _, st := range statuses {
			state := "pending"
			appliedAt := "-"
			if st.Applied {
				state = "applied"
				if st.AppliedAt != nil {
					appliedAt = st.AppliedAt.UTC().Format(time.RFC3339)
				}
			}
			fmt.Printf("%-36s  %-8s  %s  sha256:%s\n", st.Version, state, appliedAt, st.Checksum[:12])
		}

	case "seed":
		executed, err := migrator.Seed(ctx, seeds.FS)
		if err != nil {
			logger.Error("seed execution failed", slog.String("error", err.Error()))
			os.Exit(1)
		}
		for _, file := range executed {
			logger.Info("executed idempotent seed", slog.String("file", file))
		}

	default:
		fmt.Fprintf(os.Stderr, "unsupported -action=%q (expected: up, status, seed)\n", *action)
		os.Exit(2)
	}
}
