package config

import (
	"log/slog"
	"testing"
	"time"
)

func TestLoadDefaults(t *testing.T) {
	t.Setenv("APP_ENV", "")
	t.Setenv("HTTP_ADDR", "")
	t.Setenv("LOG_LEVEL", "")
	t.Setenv("DATABASE_URL", "")
	t.Setenv("REDIS_ADDR", "")
	t.Setenv("DB_MAX_CONNS", "")
	t.Setenv("DB_MIN_CONNS", "")
	t.Setenv("API_KEYS", "")
	t.Setenv("RATE_LIMIT_RPS", "")
	t.Setenv("RATE_LIMIT_BURST", "")

	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load() unexpected error: %v", err)
	}
	if cfg.AppEnv != "development" {
		t.Errorf("AppEnv = %q, want development", cfg.AppEnv)
	}
	if cfg.HTTPAddr != ":8080" {
		t.Errorf("HTTPAddr = %q, want :8080", cfg.HTTPAddr)
	}
	if cfg.LogLevel != slog.LevelInfo {
		t.Errorf("LogLevel = %v, want info", cfg.LogLevel)
	}
	if cfg.HealthCheckTimeout != 2*time.Second {
		t.Errorf("HealthCheckTimeout = %v, want 2s", cfg.HealthCheckTimeout)
	}
	if len(cfg.APIKeys) != 0 {
		t.Errorf("APIKeys = %v, want empty by default", cfg.APIKeys)
	}
	if cfg.RateLimitRPS != 0 || cfg.RateLimitBurst != 0 {
		t.Errorf("RateLimit = (%v, %d), want (0, 0) by default", cfg.RateLimitRPS, cfg.RateLimitBurst)
	}
}

func TestLoadAuthAndRateLimitEnv(t *testing.T) {
	t.Setenv("API_KEYS", " key-one , , key-two ,key-three ")
	t.Setenv("RATE_LIMIT_RPS", "25.5")
	t.Setenv("RATE_LIMIT_BURST", "50")

	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load() unexpected error: %v", err)
	}
	if len(cfg.APIKeys) != 3 || cfg.APIKeys[0] != "key-one" || cfg.APIKeys[1] != "key-two" || cfg.APIKeys[2] != "key-three" {
		t.Errorf("APIKeys = %#v, want [key-one key-two key-three]", cfg.APIKeys)
	}
	if cfg.RateLimitRPS != 25.5 {
		t.Errorf("RateLimitRPS = %v, want 25.5", cfg.RateLimitRPS)
	}
	if cfg.RateLimitBurst != 50 {
		t.Errorf("RateLimitBurst = %d, want 50", cfg.RateLimitBurst)
	}
}

func TestLoadValidationErrors(t *testing.T) {
	cases := []struct {
		name string
		env  map[string]string
	}{
		{
			name: "invalid log level",
			env:  map[string]string{"LOG_LEVEL": "verbose"},
		},
		{
			name: "invalid health check timeout",
			env:  map[string]string{"HEALTH_CHECK_TIMEOUT": "not-a-duration"},
		},
		{
			name: "min conns greater than max conns",
			env:  map[string]string{"DB_MAX_CONNS": "5", "DB_MIN_CONNS": "10"},
		},
		{
			name: "negative redis db",
			env:  map[string]string{"REDIS_DB": "-1"},
		},
		{
			name: "invalid workers enabled bool",
			env:  map[string]string{"WORKERS_ENABLED": "not-a-bool"},
		},
		{
			name: "non-positive outbox batch size",
			env:  map[string]string{"OUTBOX_BATCH_SIZE": "0"},
		},
		{
			name: "negative rate limit rps",
			env:  map[string]string{"RATE_LIMIT_RPS": "-1"},
		},
		{
			name: "invalid rate limit rps float",
			env:  map[string]string{"RATE_LIMIT_RPS": "fast"},
		},
		{
			name: "negative rate limit burst",
			env:  map[string]string{"RATE_LIMIT_BURST": "-5"},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			for k, v := range tc.env {
				t.Setenv(k, v)
			}
			if _, err := Load(); err == nil {
				t.Fatalf("Load() succeeded for %s, want error", tc.name)
			}
		})
	}
}
