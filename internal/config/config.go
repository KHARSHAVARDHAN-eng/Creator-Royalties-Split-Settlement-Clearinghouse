package config

import (
	"fmt"
	"log/slog"
	"os"
	"strconv"
	"strings"
	"time"
)

// Config holds runtime configuration for the clearinghouse service.
type Config struct {
	AppEnv             string
	AppName            string
	HTTPAddr           string
	LogLevel           slog.Level
	ShutdownTimeout    time.Duration
	HealthCheckTimeout time.Duration

	DatabaseURL       string
	DBMaxConns        int32
	DBMinConns        int32
	DBMaxConnLifetime time.Duration
	DBMaxConnIdleTime time.Duration

	RedisAddr     string
	RedisPassword string
	RedisDB       int

	WorkersEnabled      bool
	OutboxStreamKey     string
	OutboxPollInterval  time.Duration
	OutboxLeaseDuration time.Duration
	OutboxBatchSize     int
	PayoutPollInterval     time.Duration
	PayoutLeaseDuration    time.Duration
	PayoutBatchSize        int
	ReconciliationInterval time.Duration
	ReconciliationLookback time.Duration

	APIKeys        []string
	RateLimitRPS   float64
	RateLimitBurst int
}

// Load reads configuration from environment variables with safe development defaults.
func Load() (Config, error) {
	cfg := Config{
		AppEnv:              envOrDefault("APP_ENV", "development"),
		AppName:             envOrDefault("APP_NAME", "royalties-clearinghouse"),
		HTTPAddr:            envOrDefault("HTTP_ADDR", ":8080"),
		DatabaseURL:         envOrDefault("DATABASE_URL", "postgres://clearinghouse:clearinghouse@localhost:5434/clearinghouse?sslmode=disable"),
		RedisAddr:           envOrDefault("REDIS_ADDR", "localhost:6379"),
		RedisPassword:       os.Getenv("REDIS_PASSWORD"),
		ShutdownTimeout:     10 * time.Second,
		HealthCheckTimeout:  2 * time.Second,
		DBMaxConns:          20,
		DBMinConns:          2,
		DBMaxConnLifetime:   30 * time.Minute,
		DBMaxConnIdleTime:   5 * time.Minute,
		RedisDB:             0,
		WorkersEnabled:      true,
		OutboxStreamKey:     envOrDefault("OUTBOX_STREAM_KEY", "clearinghouse:outbox:events"),
		OutboxPollInterval:  500 * time.Millisecond,
		OutboxLeaseDuration: 30 * time.Second,
		OutboxBatchSize:     25,
		PayoutPollInterval:     1 * time.Second,
		PayoutLeaseDuration:    30 * time.Second,
		PayoutBatchSize:        10,
		ReconciliationInterval: 5 * time.Minute,
		ReconciliationLookback: 24 * time.Hour,
		APIKeys:                parseCSVEnv("API_KEYS"),
		RateLimitRPS:           0,
		RateLimitBurst:         0,
	}

	var err error
	if cfg.LogLevel, err = parseLogLevel(envOrDefault("LOG_LEVEL", "info")); err != nil {
		return Config{}, err
	}
	if cfg.ShutdownTimeout, err = parseDurationEnv("SHUTDOWN_TIMEOUT", cfg.ShutdownTimeout); err != nil {
		return Config{}, err
	}
	if cfg.HealthCheckTimeout, err = parseDurationEnv("HEALTH_CHECK_TIMEOUT", cfg.HealthCheckTimeout); err != nil {
		return Config{}, err
	}
	if cfg.DBMaxConns, err = parseInt32Env("DB_MAX_CONNS", cfg.DBMaxConns); err != nil {
		return Config{}, err
	}
	if cfg.DBMinConns, err = parseInt32Env("DB_MIN_CONNS", cfg.DBMinConns); err != nil {
		return Config{}, err
	}
	if cfg.DBMaxConnLifetime, err = parseDurationEnv("DB_MAX_CONN_LIFETIME", cfg.DBMaxConnLifetime); err != nil {
		return Config{}, err
	}
	if cfg.DBMaxConnIdleTime, err = parseDurationEnv("DB_MAX_CONN_IDLE_TIME", cfg.DBMaxConnIdleTime); err != nil {
		return Config{}, err
	}
	if cfg.RedisDB, err = parseIntEnv("REDIS_DB", cfg.RedisDB); err != nil {
		return Config{}, err
	}
	if cfg.WorkersEnabled, err = parseBoolEnv("WORKERS_ENABLED", cfg.WorkersEnabled); err != nil {
		return Config{}, err
	}
	if cfg.OutboxPollInterval, err = parseDurationEnv("OUTBOX_POLL_INTERVAL", cfg.OutboxPollInterval); err != nil {
		return Config{}, err
	}
	if cfg.OutboxLeaseDuration, err = parseDurationEnv("OUTBOX_LEASE_DURATION", cfg.OutboxLeaseDuration); err != nil {
		return Config{}, err
	}
	if cfg.OutboxBatchSize, err = parseIntEnv("OUTBOX_BATCH_SIZE", cfg.OutboxBatchSize); err != nil {
		return Config{}, err
	}
	if cfg.PayoutPollInterval, err = parseDurationEnv("PAYOUT_POLL_INTERVAL", cfg.PayoutPollInterval); err != nil {
		return Config{}, err
	}
	if cfg.PayoutLeaseDuration, err = parseDurationEnv("PAYOUT_LEASE_DURATION", cfg.PayoutLeaseDuration); err != nil {
		return Config{}, err
	}
	if cfg.PayoutBatchSize, err = parseIntEnv("PAYOUT_BATCH_SIZE", cfg.PayoutBatchSize); err != nil {
		return Config{}, err
	}
	if cfg.ReconciliationInterval, err = parseDurationEnv("RECONCILIATION_INTERVAL", cfg.ReconciliationInterval); err != nil {
		return Config{}, err
	}
	if cfg.ReconciliationLookback, err = parseDurationEnv("RECONCILIATION_LOOKBACK", cfg.ReconciliationLookback); err != nil {
		return Config{}, err
	}
	if cfg.RateLimitRPS, err = parseFloat64Env("RATE_LIMIT_RPS", cfg.RateLimitRPS); err != nil {
		return Config{}, err
	}
	if cfg.RateLimitBurst, err = parseIntEnv("RATE_LIMIT_BURST", cfg.RateLimitBurst); err != nil {
		return Config{}, err
	}

	if err := cfg.Validate(); err != nil {
		return Config{}, err
	}
	return cfg, nil
}

// Validate checks invariants on loaded configuration values.
func (c Config) Validate() error {
	if strings.TrimSpace(c.HTTPAddr) == "" {
		return fmt.Errorf("HTTP_ADDR must not be empty")
	}
	if strings.TrimSpace(c.DatabaseURL) == "" {
		return fmt.Errorf("DATABASE_URL must not be empty")
	}
	if strings.TrimSpace(c.RedisAddr) == "" {
		return fmt.Errorf("REDIS_ADDR must not be empty")
	}
	if c.DBMaxConns <= 0 {
		return fmt.Errorf("DB_MAX_CONNS must be > 0, got %d", c.DBMaxConns)
	}
	if c.DBMinConns < 0 || c.DBMinConns > c.DBMaxConns {
		return fmt.Errorf("DB_MIN_CONNS (%d) must be between 0 and DB_MAX_CONNS (%d)", c.DBMinConns, c.DBMaxConns)
	}
	if c.HealthCheckTimeout <= 0 {
		return fmt.Errorf("HEALTH_CHECK_TIMEOUT must be > 0")
	}
	if c.ShutdownTimeout <= 0 {
		return fmt.Errorf("SHUTDOWN_TIMEOUT must be > 0")
	}
	if c.RedisDB < 0 {
		return fmt.Errorf("REDIS_DB must be >= 0, got %d", c.RedisDB)
	}
	if strings.TrimSpace(c.OutboxStreamKey) == "" {
		return fmt.Errorf("OUTBOX_STREAM_KEY must not be empty")
	}
	if c.OutboxPollInterval <= 0 || c.OutboxLeaseDuration <= 0 || c.OutboxBatchSize <= 0 {
		return fmt.Errorf("outbox poll interval, lease duration, and batch size must be > 0")
	}
	if c.PayoutPollInterval <= 0 || c.PayoutLeaseDuration <= 0 || c.PayoutBatchSize <= 0 {
		return fmt.Errorf("payout poll interval, lease duration, and batch size must be > 0")
	}
	if c.ReconciliationInterval <= 0 || c.ReconciliationLookback <= 0 {
		return fmt.Errorf("reconciliation interval and lookback must be > 0")
	}
	if c.RateLimitRPS < 0 {
		return fmt.Errorf("RATE_LIMIT_RPS must be >= 0, got %v", c.RateLimitRPS)
	}
	if c.RateLimitBurst < 0 {
		return fmt.Errorf("RATE_LIMIT_BURST must be >= 0, got %d", c.RateLimitBurst)
	}
	return nil
}

func envOrDefault(key, fallback string) string {
	if v, ok := os.LookupEnv(key); ok && strings.TrimSpace(v) != "" {
		return v
	}
	return fallback
}

func parseLogLevel(raw string) (slog.Level, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "debug":
		return slog.LevelDebug, nil
	case "info":
		return slog.LevelInfo, nil
	case "warn", "warning":
		return slog.LevelWarn, nil
	case "error":
		return slog.LevelError, nil
	default:
		return slog.LevelInfo, fmt.Errorf("invalid LOG_LEVEL %q (expected debug, info, warn, error)", raw)
	}
}

func parseDurationEnv(key string, fallback time.Duration) (time.Duration, error) {
	raw, ok := os.LookupEnv(key)
	if !ok || strings.TrimSpace(raw) == "" {
		return fallback, nil
	}
	d, err := time.ParseDuration(raw)
	if err != nil {
		return 0, fmt.Errorf("invalid duration for %s=%q: %w", key, raw, err)
	}
	return d, nil
}

func parseIntEnv(key string, fallback int) (int, error) {
	raw, ok := os.LookupEnv(key)
	if !ok || strings.TrimSpace(raw) == "" {
		return fallback, nil
	}
	v, err := strconv.Atoi(raw)
	if err != nil {
		return 0, fmt.Errorf("invalid integer for %s=%q: %w", key, raw, err)
	}
	return v, nil
}

func parseInt32Env(key string, fallback int32) (int32, error) {
	v, err := parseIntEnv(key, int(fallback))
	if err != nil {
		return 0, err
	}
	return int32(v), nil
}

func parseBoolEnv(key string, fallback bool) (bool, error) {
	raw, ok := os.LookupEnv(key)
	if !ok || strings.TrimSpace(raw) == "" {
		return fallback, nil
	}
	v, err := strconv.ParseBool(strings.TrimSpace(raw))
	if err != nil {
		return false, fmt.Errorf("invalid boolean for %s=%q: %w", key, raw, err)
	}
	return v, nil
}

func parseFloat64Env(key string, fallback float64) (float64, error) {
	raw, ok := os.LookupEnv(key)
	if !ok || strings.TrimSpace(raw) == "" {
		return fallback, nil
	}
	v, err := strconv.ParseFloat(strings.TrimSpace(raw), 64)
	if err != nil {
		return 0, fmt.Errorf("invalid float for %s=%q: %w", key, raw, err)
	}
	return v, nil
}

func parseCSVEnv(key string) []string {
	raw, ok := os.LookupEnv(key)
	if !ok || strings.TrimSpace(raw) == "" {
		return nil
	}
	parts := strings.Split(raw, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		if trimmed := strings.TrimSpace(p); trimmed != "" {
			out = append(out, trimmed)
		}
	}
	return out
}
