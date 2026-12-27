package main

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/KHARSHAVARDHAN-eng/Creator-Royalties-Split-Settlement-Clearinghouse/internal/config"
	"github.com/KHARSHAVARDHAN-eng/Creator-Royalties-Split-Settlement-Clearinghouse/internal/db"
	"github.com/KHARSHAVARDHAN-eng/Creator-Royalties-Split-Settlement-Clearinghouse/internal/httpserver"
	"github.com/KHARSHAVARDHAN-eng/Creator-Royalties-Split-Settlement-Clearinghouse/internal/ledger"
	"github.com/KHARSHAVARDHAN-eng/Creator-Royalties-Split-Settlement-Clearinghouse/internal/observability"
	"github.com/KHARSHAVARDHAN-eng/Creator-Royalties-Split-Settlement-Clearinghouse/internal/outbox"
	"github.com/KHARSHAVARDHAN-eng/Creator-Royalties-Split-Settlement-Clearinghouse/internal/payout"
	"github.com/KHARSHAVARDHAN-eng/Creator-Royalties-Split-Settlement-Clearinghouse/internal/reconciliation"
)

func main() {
	cfg, err := config.Load()
	if err != nil {
		slog.Error("failed to load configuration", slog.String("error", err.Error()))
		os.Exit(1)
	}

	logger := observability.NewLogger(cfg.LogLevel, cfg.AppName, cfg.AppEnv, os.Stdout)
	slog.SetDefault(logger)

	metrics := observability.NewMetrics()

	startupCtx, cancelStartup := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancelStartup()

	pgPool, err := db.NewPostgresPool(startupCtx, cfg)
	if err != nil {
		logger.Error("failed to connect to postgres", slog.String("error", observability.SanitizeError(err)))
		os.Exit(1)
	}
	defer pgPool.Close()

	redisClient, err := db.NewRedisClient(startupCtx, cfg)
	if err != nil {
		logger.Error("failed to connect to redis", slog.String("error", observability.SanitizeError(err)))
		os.Exit(1)
	}
	defer func() {
		if closeErr := redisClient.Close(); closeErr != nil {
			logger.Warn("redis close error", slog.String("error", observability.SanitizeError(closeErr)))
		}
	}()

	outboxDispatcher := outbox.NewDispatcher(
		pgPool,
		outbox.NewRedisStreamPublisher(redisClient, cfg.OutboxStreamKey),
		outbox.DispatcherConfig{
			BatchSize:     cfg.OutboxBatchSize,
			PollInterval:  cfg.OutboxPollInterval,
			LeaseDuration: cfg.OutboxLeaseDuration,
			Logger:        logger,
			Metrics:       metrics,
		},
	)
	payoutService := payout.NewService(pgPool)
	payoutWorker := payout.NewWorker(
		pgPool,
		payout.NewSimulatedProvider(),
		payout.WorkerConfig{
			BatchSize:     cfg.PayoutBatchSize,
			PollInterval:  cfg.PayoutPollInterval,
			LeaseDuration: cfg.PayoutLeaseDuration,
			Logger:        logger,
			Metrics:       metrics,
		},
	)
	reconRunner := reconciliation.NewRunner(
		pgPool,
		reconciliation.NewLedgerMirrorReportProvider(pgPool),
		reconciliation.RunnerConfig{
			Interval: cfg.ReconciliationInterval,
			Lookback: cfg.ReconciliationLookback,
			Logger:   logger,
			Metrics:  metrics,
		},
	)

	apiServer := httpserver.New(httpserver.Options{
		ServiceName:    cfg.AppName,
		HealthTimeout:  cfg.HealthCheckTimeout,
		Logger:         logger,
		Postgres:       db.NewPostgresHealthChecker(pgPool),
		Redis:          db.NewRedisHealthChecker(redisClient),
		Ingester:       ledger.NewIngestService(pgPool),
		Reverser:       ledger.NewReversalService(pgPool),
		Querier:        ledger.NewQueryService(pgPool),
		Payouts:        payoutService,
		Settler:        payoutWorker,
		Outbox:         outboxDispatcher,
		Reconciliation: reconRunner,
		Metrics:        metrics,
		APIKeys:        cfg.APIKeys,
		RateLimitRPS:   cfg.RateLimitRPS,
		RateLimitBurst: cfg.RateLimitBurst,
	})

	httpSrv := &http.Server{
		Addr:              cfg.HTTPAddr,
		Handler:           apiServer.Handler(),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       15 * time.Second,
		WriteTimeout:      15 * time.Second,
		IdleTimeout:       60 * time.Second,
	}

	workerCtx, cancelWorkers := context.WithCancel(context.Background())
	var workerWG sync.WaitGroup
	if cfg.WorkersEnabled {
		workerWG.Add(3)
		go func() {
			defer workerWG.Done()
			outboxDispatcher.Run(workerCtx)
		}()
		go func() {
			defer workerWG.Done()
			payoutWorker.Run(workerCtx)
		}()
		go func() {
			defer workerWG.Done()
			reconRunner.RunPeriodic(workerCtx)
		}()
	}

	errCh := make(chan error, 1)
	go func() {
		logger.Info("http server listening", slog.String("addr", cfg.HTTPAddr))
		if serveErr := httpSrv.ListenAndServe(); serveErr != nil && !errors.Is(serveErr, http.ErrServerClosed) {
			errCh <- serveErr
		}
		close(errCh)
	}()

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)

	select {
	case sig := <-sigCh:
		logger.Info("shutdown signal received", slog.String("signal", sig.String()))
	case serveErr := <-errCh:
		if serveErr != nil {
			cancelWorkers()
			workerWG.Wait()
			logger.Error("http server terminated unexpectedly", slog.String("error", serveErr.Error()))
			os.Exit(1)
		}
	}

	cancelWorkers()

	shutdownCtx, cancelShutdown := context.WithTimeout(context.Background(), cfg.ShutdownTimeout)
	defer cancelShutdown()

	if err := httpSrv.Shutdown(shutdownCtx); err != nil {
		logger.Error("graceful shutdown failed", slog.String("error", err.Error()))
		os.Exit(1)
	}
	workerWG.Wait()
	logger.Info("server stopped cleanly")
}
