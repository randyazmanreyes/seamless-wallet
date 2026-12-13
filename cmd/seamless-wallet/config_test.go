package main

import (
	"strings"
	"testing"
	"time"
)

func envOf(m map[string]string) func(string) string {
	return func(k string) string { return m[k] }
}

func TestConfigDefaultsKeepLocalModeOpen(t *testing.T) {
	cfg, err := loadConfig(envOf(map[string]string{"DATABASE_URL": "postgres://x"}))
	if err != nil {
		t.Fatal(err)
	}
	if cfg.publicDemo || cfg.rateLimit || cfg.checkCacheTTL != 0 || cfg.trustedProxies != "" ||
		cfg.sseMaxPerIP != 0 || cfg.globalRPS != 0 || cfg.globalSimulateInterval != 0 ||
		cfg.simulateMaxInFlight != 0 || cfg.resetDBSize != 0 || cfg.accessLogRate != 0 {
		t.Fatalf("local defaults are not open: %+v", cfg)
	}
}

func TestConfigPublicDefaults(t *testing.T) {
	cfg, err := loadConfig(envOf(map[string]string{"DATABASE_URL": "postgres://x", "PUBLIC_DEMO": "true"}))
	if err != nil {
		t.Fatal(err)
	}
	if !cfg.rateLimit || cfg.rateLimitRPS != 3 || cfg.rateLimitBurst != 6 ||
		cfg.simulateInterval != 10*time.Second || cfg.checkCacheTTL != 10*time.Second ||
		cfg.resetHour != 3 || cfg.resetMinute != 0 || cfg.maxBalance != 100_000_000 ||
		cfg.sseMaxPerIP != 5 || cfg.sseMaxClients != 200 || cfg.sseMaxLifetime != 15*time.Minute ||
		cfg.globalRPS != 30 || cfg.globalBurst != 60 || cfg.globalSimulateInterval != 5*time.Second ||
		cfg.simulateMaxInFlight != 4 || cfg.resetDBSize != 1<<30 || cfg.resetDBSizeCheck != time.Minute ||
		cfg.accessLogRate != 5 {
		t.Fatalf("public defaults: %+v", cfg)
	}
}

func TestConfigReportsAllErrors(t *testing.T) {
	_, err := loadConfig(envOf(map[string]string{
		"PUBLIC_DEMO":      "yes please",
		"RATE_LIMIT_RPS":   "-1",
		"SSE_MAX_LIFETIME": "forever",
	}))
	if err == nil {
		t.Fatal("want errors")
	}
	for _, want := range []string{"DATABASE_URL", "PUBLIC_DEMO", "RATE_LIMIT_RPS", "SSE_MAX_LIFETIME"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error does not mention %s: %v", want, err)
		}
	}
}

func TestConfigRejectsBadResetTime(t *testing.T) {
	_, err := loadConfig(envOf(map[string]string{"DATABASE_URL": "x", "PUBLIC_DEMO": "true", "PUBLIC_RESET_AT": "3am"}))
	if err == nil || !strings.Contains(err.Error(), "PUBLIC_RESET_AT") {
		t.Fatalf("got %v", err)
	}
}

// Rate limiting switched on outside public mode keeps the roomier
// per-client defaults.
func TestConfigLocalRateLimitDefaults(t *testing.T) {
	cfg, err := loadConfig(envOf(map[string]string{"DATABASE_URL": "x", "RATE_LIMIT": "true"}))
	if err != nil || cfg.rateLimitRPS != 10 || cfg.rateLimitBurst != 20 {
		t.Fatalf("local rate limit defaults: %v %v %v", cfg.rateLimitRPS, cfg.rateLimitBurst, err)
	}
}

func TestConfigValidatesRateLimitsOutsidePublicMode(t *testing.T) {
	_, err := loadConfig(envOf(map[string]string{"DATABASE_URL": "x", "RATE_LIMIT": "true", "RATE_LIMIT_BURST": "0"}))
	if err == nil || !strings.Contains(err.Error(), "RATE_LIMIT_BURST") {
		t.Fatalf("got %v", err)
	}
}

func TestConfigPublicOverridesAndOff(t *testing.T) {
	cfg, err := loadConfig(envOf(map[string]string{
		"DATABASE_URL": "x", "PUBLIC_DEMO": "true",
		"RATE_LIMIT_GLOBAL_RPS": "0", "RATE_LIMIT_SIMULATE_GLOBAL_INTERVAL": "0s",
		"SIMULATE_MAX_IN_FLIGHT": "0", "PUBLIC_RESET_DB_SIZE_MB": "0", "ACCESS_LOG_RATE": "0",
	}))
	if err != nil {
		t.Fatal(err)
	}
	if cfg.globalRPS != 0 || cfg.globalSimulateInterval != 0 || cfg.simulateMaxInFlight != 0 || cfg.resetDBSize != 0 ||
		cfg.accessLogRate != 0 {
		t.Fatalf("zero should turn the public extras off: %+v", cfg)
	}
	cfg, err = loadConfig(envOf(map[string]string{"DATABASE_URL": "x", "PUBLIC_DEMO": "true", "PUBLIC_RESET_DB_SIZE_MB": "512"}))
	if err != nil || cfg.resetDBSize != 512<<20 {
		t.Fatalf("size threshold: %d %v", cfg.resetDBSize, err)
	}
}

func TestConfigRejectsBadPublicExtras(t *testing.T) {
	_, err := loadConfig(envOf(map[string]string{
		"DATABASE_URL": "x", "PUBLIC_DEMO": "true",
		"RATE_LIMIT_GLOBAL_BURST": "0", "PUBLIC_RESET_DB_SIZE_CHECK": "0s", "SIMULATE_MAX_IN_FLIGHT": "-2",
		"ACCESS_LOG_RATE": "lots",
	}))
	if err == nil {
		t.Fatal("want errors")
	}
	for _, want := range []string{"RATE_LIMIT_GLOBAL_BURST", "PUBLIC_RESET_DB_SIZE_CHECK", "SIMULATE_MAX_IN_FLIGHT", "ACCESS_LOG_RATE"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error does not mention %s: %v", want, err)
		}
	}
	_, err = loadConfig(envOf(map[string]string{"DATABASE_URL": "x", "ACCESS_LOG_RATE": "99999999999999999"}))
	if err == nil || !strings.Contains(err.Error(), "ACCESS_LOG_RATE") {
		t.Fatalf("huge log rate accepted: %v", err)
	}
	_, err = loadConfig(envOf(map[string]string{"DATABASE_URL": "x", "PUBLIC_DEMO": "true", "PUBLIC_RESET_DB_SIZE_MB": "99999999999"}))
	if err == nil || !strings.Contains(err.Error(), "PUBLIC_RESET_DB_SIZE_MB") {
		t.Fatalf("overflowing size accepted: %v", err)
	}
}

func TestPublicWarnings(t *testing.T) {
	safe := map[string]string{"DATABASE_URL": "x", "PUBLIC_DEMO": "true", "TRUSTED_PROXIES": "10.0.0.1"}
	cfg, err := loadConfig(envOf(safe))
	if err != nil {
		t.Fatal(err)
	}
	if w := cfg.publicWarnings(); len(w) != 0 {
		t.Fatalf("warnings for the public defaults: %v", w)
	}
	cfg, err = loadConfig(envOf(map[string]string{"DATABASE_URL": "x", "RATE_LIMIT": "false", "SSE_MAX_PER_IP": "0"}))
	if err != nil {
		t.Fatal(err)
	}
	if w := cfg.publicWarnings(); len(w) != 0 {
		t.Fatalf("warnings outside public mode: %v", w)
	}
	cfg, err = loadConfig(envOf(map[string]string{"DATABASE_URL": "x", "PUBLIC_DEMO": "true",
		"RATE_LIMIT": "false", "PUBLIC_MAX_CREDIT": "0", "SSE_MAX_PER_IP": "0"}))
	if err != nil {
		t.Fatal(err)
	}
	got := strings.Join(cfg.publicWarnings(), "\n")
	for _, want := range []string{"RATE_LIMIT is off", "TRUSTED_PROXIES", "PUBLIC_MAX_CREDIT", "SSE_MAX_PER_IP"} {
		if !strings.Contains(got, want) {
			t.Errorf("no warning about %s in:\n%s", want, got)
		}
	}
	cfg, err = loadConfig(envOf(map[string]string{"DATABASE_URL": "x", "PUBLIC_DEMO": "true",
		"TRUSTED_PROXIES": "10.0.0.1", "RATE_LIMIT_GLOBAL_RPS": "0"}))
	if err != nil {
		t.Fatal(err)
	}
	if w := cfg.publicWarnings(); len(w) != 1 || !strings.Contains(w[0], "RATE_LIMIT_GLOBAL_RPS") {
		t.Fatalf("global limit off: %v", w)
	}
}

// The public compose file passes every optional setting through, as an
// empty string when unset; empty must mean the default.
func TestConfigEmptyValuesMeanDefaults(t *testing.T) {
	env := map[string]string{"DATABASE_URL": "x", "PUBLIC_DEMO": "true"}
	want, err := loadConfig(envOf(env))
	if err != nil {
		t.Fatal(err)
	}
	for _, k := range []string{"PUBLIC_MAX_CREDIT", "PUBLIC_MAX_BALANCE", "RATE_LIMIT", "RATE_LIMIT_RPS",
		"RATE_LIMIT_BURST", "RATE_LIMIT_GLOBAL_RPS", "RATE_LIMIT_GLOBAL_BURST", "RATE_LIMIT_SIMULATE_INTERVAL",
		"RATE_LIMIT_SIMULATE_GLOBAL_INTERVAL", "SIMULATE_MAX_IN_FLIGHT", "LEDGER_CHECK_CACHE", "SSE_MAX_CLIENTS",
		"SSE_MAX_PER_IP", "SSE_MAX_LIFETIME", "SSE_WRITE_TIMEOUT", "PUBLIC_RESET_DB_SIZE_MB",
		"PUBLIC_RESET_DB_SIZE_CHECK", "ACCESS_LOG_RATE"} {
		env[k] = ""
	}
	got, err := loadConfig(envOf(env))
	if err != nil || got != want {
		t.Fatalf("empty values changed the config:\n got %+v\nwant %+v\n err %v", got, want, err)
	}
}
