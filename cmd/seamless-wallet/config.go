package main

import (
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/nats-io/nats.go"

	"github.com/randyazmanreyes/seamless-wallet/internal/demo"
)

type config struct {
	httpAddr       string
	databaseURL    string
	natsURL        string
	logLevel       string
	tracesExporter string
	dbMaxConns     int32
	migrate        bool
	seed           bool

	// Public demo protections. Off by default so local use is unchanged.
	publicDemo       bool
	maxCredit        int64
	maxBalance       int64
	resetAt          string
	resetHour        int
	resetMinute      int
	rateLimit        bool
	rateLimitRPS     float64
	rateLimitBurst   int
	simulateInterval time.Duration
	trustedProxies   string
	checkCacheTTL    time.Duration
	// Site-wide limits on top of the per-client ones; 0 turns them off.
	globalRPS              int
	globalBurst            int
	globalSimulateInterval time.Duration
	simulateMaxInFlight    int
	// Reset early when the database passes resetDBSize bytes (0: off).
	resetDBSize      int64
	resetDBSizeCheck time.Duration
	// Ordinary access-log lines per second (0: every request).
	accessLogRate int

	// Event stream limits apply in every mode.
	sseMaxClients   int
	sseMaxPerIP     int
	sseMaxLifetime  time.Duration
	sseWriteTimeout time.Duration
}

// envParser reads typed settings and collects every error, so a bad
// configuration is reported in one go.
type envParser struct {
	getenv func(string) string
	errs   []error
}

func (p *envParser) str(key, fallback string) string {
	if v := p.getenv(key); v != "" {
		return v
	}
	return fallback
}

func (p *envParser) boolean(key string, fallback bool) bool {
	v, err := strconv.ParseBool(p.str(key, strconv.FormatBool(fallback)))
	if err != nil {
		p.errs = append(p.errs, fmt.Errorf("%s must be true or false", key))
	}
	return v
}

func (p *envParser) integer(key string, fallback int64) int64 {
	v, err := strconv.ParseInt(p.str(key, strconv.FormatInt(fallback, 10)), 10, 64)
	if err != nil || v < 0 {
		p.errs = append(p.errs, fmt.Errorf("%s must be a non-negative integer", key))
	}
	return v
}

func (p *envParser) float(key string, fallback float64) float64 {
	v, err := strconv.ParseFloat(p.str(key, strconv.FormatFloat(fallback, 'f', -1, 64)), 64)
	if err != nil || v <= 0 {
		p.errs = append(p.errs, fmt.Errorf("%s must be a positive number", key))
	}
	return v
}

func (p *envParser) duration(key string, fallback time.Duration) time.Duration {
	v, err := time.ParseDuration(p.str(key, fallback.String()))
	if err != nil || v < 0 {
		p.errs = append(p.errs, fmt.Errorf("%s must be a duration such as 10s or 15m", key))
	}
	return v
}

func loadConfig(getenv func(string) string) (config, error) {
	p := &envParser{getenv: getenv}
	cfg := config{
		httpAddr:       p.str("HTTP_ADDR", ":8080"),
		databaseURL:    p.str("DATABASE_URL", ""),
		natsURL:        p.str("NATS_URL", nats.DefaultURL),
		logLevel:       p.str("LOG_LEVEL", "info"),
		tracesExporter: p.str("OTEL_TRACES_EXPORTER", "none"),
		migrate:        p.boolean("MIGRATE_ON_START", true),
		seed:           p.boolean("SEED_DEMO", false),
		publicDemo:     p.boolean("PUBLIC_DEMO", false),
	}
	if n := p.integer("DB_MAX_CONNS", 20); n >= 1 && n <= 1000 {
		cfg.dbMaxConns = int32(n)
	} else {
		p.errs = append(p.errs, errors.New("DB_MAX_CONNS must be between 1 and 1000"))
	}
	if cfg.databaseURL == "" {
		p.errs = append(p.errs, errors.New("DATABASE_URL is required"))
	}

	// Local mode keeps today's behaviour: no check cache, no per-IP stream
	// cap, no site-wide limits, no early reset and a log line per request.
	defaultCacheTTL, defaultPerIP := time.Duration(0), int64(0)
	defaultGlobalRPS, defaultGlobalSim, defaultInFlight, defaultDBSizeMB := int64(0), time.Duration(0), int64(0), int64(0)
	defaultLogRate := int64(0)
	defaultRPS, defaultBurst := 10.0, int64(20)
	if cfg.publicDemo {
		// Low enough that a handful of clients cannot take the whole
		// site-wide budget; the dashboard sends one POST per click.
		defaultRPS, defaultBurst = 3, 6
		defaultCacheTTL, defaultPerIP = 10*time.Second, 5
		defaultGlobalRPS, defaultGlobalSim, defaultInFlight, defaultDBSizeMB = 30, 5*time.Second, 4, 1024
		defaultLogRate = 5
	}
	cfg.maxCredit = p.integer("PUBLIC_MAX_CREDIT", 100_000)       // 1,000.00
	cfg.maxBalance = p.integer("PUBLIC_MAX_BALANCE", 100_000_000) // 1,000,000.00
	cfg.resetAt = p.str("PUBLIC_RESET_AT", "03:00")
	cfg.rateLimit = p.boolean("RATE_LIMIT", cfg.publicDemo)
	cfg.rateLimitRPS = p.float("RATE_LIMIT_RPS", defaultRPS)
	cfg.rateLimitBurst = int(p.integer("RATE_LIMIT_BURST", defaultBurst))
	cfg.simulateInterval = p.duration("RATE_LIMIT_SIMULATE_INTERVAL", 10*time.Second)
	cfg.globalRPS = int(p.integer("RATE_LIMIT_GLOBAL_RPS", defaultGlobalRPS))
	cfg.globalBurst = int(p.integer("RATE_LIMIT_GLOBAL_BURST", 60))
	cfg.globalSimulateInterval = p.duration("RATE_LIMIT_SIMULATE_GLOBAL_INTERVAL", defaultGlobalSim)
	cfg.simulateMaxInFlight = int(p.integer("SIMULATE_MAX_IN_FLIGHT", defaultInFlight))
	if mb := p.integer("PUBLIC_RESET_DB_SIZE_MB", defaultDBSizeMB); mb <= 1<<20 {
		cfg.resetDBSize = mb << 20
	} else {
		p.errs = append(p.errs, errors.New("PUBLIC_RESET_DB_SIZE_MB must be at most 1048576 (1 TiB)"))
	}
	cfg.resetDBSizeCheck = p.duration("PUBLIC_RESET_DB_SIZE_CHECK", time.Minute)
	if n := p.integer("ACCESS_LOG_RATE", defaultLogRate); n <= 10_000 {
		cfg.accessLogRate = int(n)
	} else {
		p.errs = append(p.errs, errors.New("ACCESS_LOG_RATE must be at most 10000"))
	}
	cfg.trustedProxies = p.str("TRUSTED_PROXIES", "")
	cfg.checkCacheTTL = p.duration("LEDGER_CHECK_CACHE", defaultCacheTTL)
	cfg.sseMaxClients = int(p.integer("SSE_MAX_CLIENTS", 200))
	cfg.sseMaxPerIP = int(p.integer("SSE_MAX_PER_IP", defaultPerIP))
	cfg.sseMaxLifetime = p.duration("SSE_MAX_LIFETIME", 15*time.Minute)
	cfg.sseWriteTimeout = p.duration("SSE_WRITE_TIMEOUT", 10*time.Second)

	if cfg.publicDemo {
		var err error
		if cfg.resetHour, cfg.resetMinute, err = demo.ParseClock(cfg.resetAt); err != nil {
			p.errs = append(p.errs, fmt.Errorf("PUBLIC_RESET_AT: %w", err))
		}
	}
	if cfg.rateLimit {
		if cfg.rateLimitRPS <= 0 {
			p.errs = append(p.errs, errors.New("RATE_LIMIT_RPS must be positive"))
		}
		if cfg.rateLimitBurst < 1 {
			p.errs = append(p.errs, errors.New("RATE_LIMIT_BURST must be at least 1"))
		}
		if cfg.simulateInterval <= 0 {
			p.errs = append(p.errs, errors.New("RATE_LIMIT_SIMULATE_INTERVAL must be positive"))
		}
		if cfg.globalRPS > 0 && cfg.globalBurst < 1 {
			p.errs = append(p.errs, errors.New("RATE_LIMIT_GLOBAL_BURST must be at least 1"))
		}
	}
	if cfg.publicDemo && cfg.resetDBSize > 0 && cfg.resetDBSizeCheck <= 0 {
		p.errs = append(p.errs, errors.New("PUBLIC_RESET_DB_SIZE_CHECK must be positive"))
	}
	if err := errors.Join(p.errs...); err != nil {
		return config{}, err
	}
	return cfg, nil
}

// publicWarnings lists public-mode settings that leave the demo exposed.
// They are allowed (e.g. for a load test) but logged at startup.
func (c config) publicWarnings() []string {
	if !c.publicDemo {
		return nil
	}
	var w []string
	if !c.rateLimit {
		w = append(w, "RATE_LIMIT is off: no request limits at all")
	} else if c.globalRPS == 0 {
		w = append(w, "RATE_LIMIT_GLOBAL_RPS is 0: no site-wide POST limit")
	}
	if c.trustedProxies == "" {
		w = append(w, "TRUSTED_PROXIES is empty: behind a proxy every visitor shares one limit")
	}
	if c.maxCredit == 0 || c.maxBalance == 0 {
		w = append(w, "PUBLIC_MAX_CREDIT or PUBLIC_MAX_BALANCE is 0: credits are uncapped")
	}
	if c.sseMaxClients == 0 || c.sseMaxPerIP == 0 {
		w = append(w, "SSE_MAX_CLIENTS or SSE_MAX_PER_IP is 0: event streams are uncapped")
	}
	return w
}
