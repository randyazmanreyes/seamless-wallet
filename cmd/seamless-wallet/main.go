// Command seamless-wallet runs the wallet service.
//
// Usage:
//
//	seamless-wallet [serve]     run the HTTP service (default)
//	seamless-wallet check       reconcile the ledger; exit 1 if unbalanced
//	seamless-wallet healthcheck probe /readyz (for container health checks)
//	seamless-wallet reset-demo  wipe the ledger and re-seed the demo wallets
package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	"github.com/randyazmanreyes/seamless-wallet/internal/api"
	"github.com/randyazmanreyes/seamless-wallet/internal/clientip"
	"github.com/randyazmanreyes/seamless-wallet/internal/db"
	"github.com/randyazmanreyes/seamless-wallet/internal/demo"
	"github.com/randyazmanreyes/seamless-wallet/internal/feed"
	"github.com/randyazmanreyes/seamless-wallet/internal/ledger"
	"github.com/randyazmanreyes/seamless-wallet/internal/outbox"
	"github.com/randyazmanreyes/seamless-wallet/internal/ratelimit"
	"github.com/randyazmanreyes/seamless-wallet/internal/telemetry"
	"github.com/randyazmanreyes/seamless-wallet/web"
)

const serviceName = "seamless-wallet"

func main() {
	cmd := "serve"
	if len(os.Args) > 1 {
		cmd = os.Args[1]
	}
	var err error
	switch cmd {
	case "serve":
		err = serve()
	case "check":
		err = check()
	case "healthcheck":
		err = healthcheck()
	case "reset-demo":
		err = resetDemo()
	default:
		err = fmt.Errorf("unknown command %q (want serve, check, healthcheck or reset-demo)", cmd)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		os.Exit(1)
	}
}

func env(key, fallback string) string {
	if v, ok := os.LookupEnv(key); ok && v != "" {
		return v
	}
	return fallback
}

func serve() error {
	cfg, err := loadConfig(os.Getenv)
	if err != nil {
		return err
	}
	log, err := telemetry.NewLogger(os.Stdout, cfg.logLevel, serviceName)
	if err != nil {
		return err
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	shutdownTracing, err := telemetry.SetupTracing(ctx, cfg.tracesExporter, serviceName)
	if err != nil {
		return err
	}
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := shutdownTracing(ctx); err != nil {
			log.Warn().Err(err).Msg("flush traces")
		}
	}()

	if cfg.migrate {
		if err := db.Migrate(cfg.databaseURL); err != nil {
			return err
		}
		log.Info().Msg("migrations applied")
	}
	pool, err := db.Connect(ctx, cfg.databaseURL, cfg.dbMaxConns)
	if err != nil {
		return err
	}
	defer pool.Close()

	svc, err := ledger.NewService(ctx, pool)
	if err != nil {
		return err
	}
	if cfg.publicDemo {
		svc.SetLimits(ledger.Limits{MaxCredit: cfg.maxCredit, MaxBalance: cfg.maxBalance})
	}
	if cfg.seed {
		if err := demo.Seed(ctx, svc); err != nil {
			return err
		}
		log.Info().Msg("demo wallets seeded")
	}

	// The service starts and takes bets even if NATS is down; the outbox
	// holds events until it is back.
	nc, err := nats.Connect(cfg.natsURL,
		nats.Name(serviceName),
		nats.RetryOnFailedConnect(true),
		nats.MaxReconnects(-1),
		nats.ReconnectWait(time.Second),
		nats.ReconnectBufSize(-1), // fail fast instead of buffering; the outbox is the buffer
		nats.DisconnectErrHandler(func(_ *nats.Conn, err error) {
			log.Warn().Err(err).Msg("nats disconnected")
		}),
		nats.ReconnectHandler(func(c *nats.Conn) {
			log.Info().Str("url", c.ConnectedUrlRedacted()).Msg("nats connected")
		}),
	)
	if err != nil {
		return fmt.Errorf("connect nats: %w", err)
	}
	defer nc.Close()
	js, err := jetstream.New(nc)
	if err != nil {
		return fmt.Errorf("jetstream: %w", err)
	}

	ips, err := clientip.New(cfg.trustedProxies)
	if err != nil {
		return fmt.Errorf("TRUSTED_PROXIES: %w", err)
	}

	hub := feed.NewHub()
	hub.SetLimits(feed.Limits{
		MaxClients:   cfg.sseMaxClients,
		MaxPerKey:    cfg.sseMaxPerIP,
		MaxLifetime:  cfg.sseMaxLifetime,
		WriteTimeout: cfg.sseWriteTimeout,
		ClientKey:    func(r *http.Request) string { return clientip.Key(ips.IP(r)) },
	})
	if _, err := nc.Subscribe(ledger.SubjectPrefix+">", func(m *nats.Msg) { hub.Broadcast(m.Data) }); err != nil {
		return fmt.Errorf("subscribe to events: %w", err)
	}

	publisher := outbox.NewJetStreamPublisher(js)
	relay := outbox.NewRelay(pool, publisher, log)
	relayDone := make(chan struct{})
	go func() {
		defer close(relayDone)
		relay.Run(ctx)
	}()

	checks := ledger.NewCheckCache(svc, cfg.checkCacheTTL)
	deps := api.Deps{
		Ledger:        svc,
		CheckCache:    checks,
		Events:        hub,
		Static:        web.FS,
		Logger:        log,
		ClientIP:      ips.IP,
		CheckCacheTTL: cfg.checkCacheTTL,
		Ready: func(ctx context.Context) (map[string]string, error) {
			checks := map[string]string{"postgres": "ok", "nats": "ok"}
			if !nc.IsConnected() {
				// Not fatal: bets still commit and events wait in the outbox.
				checks["nats"] = "disconnected (events queued in outbox)"
			}
			if err := pool.Ping(ctx); err != nil {
				checks["postgres"] = "unreachable"
				return checks, err
			}
			return checks, nil
		},
	}
	if cfg.rateLimit {
		deps.MutationLimit = ratelimit.New(cfg.rateLimitRPS, cfg.rateLimitBurst)
		deps.SimulateLimit = ratelimit.New(1/cfg.simulateInterval.Seconds(), 1)
		if cfg.globalRPS > 0 {
			deps.GlobalMutationLimit = ratelimit.New(float64(cfg.globalRPS), cfg.globalBurst)
		}
		if cfg.globalSimulateInterval > 0 {
			deps.GlobalSimulateLimit = ratelimit.New(1/cfg.globalSimulateInterval.Seconds(), 1)
		}
	}
	deps.SimulateMaxInFlight = cfg.simulateMaxInFlight
	if cfg.accessLogRate > 0 {
		deps.AccessLogLimit = ratelimit.New(float64(cfg.accessLogRate), 10*cfg.accessLogRate)
	}
	if cfg.publicDemo {
		gate := &sync.RWMutex{}
		deps.Gate = gate
		deps.Public = &api.PublicDemo{
			Provider:   demo.Provider,
			ResetAtUTC: cfg.resetAt,
			MaxCredit:  cfg.maxCredit,
			MaxBalance: cfg.maxBalance,
		}
		resetter := &demo.Resetter{
			Ledger: svc, Log: log, Gate: gate,
			Pause: relay.Pause, Purge: publisher.Purge, After: hub.ResyncAll,
			Invalidate: checks.Invalidate, Timeout: 2 * time.Minute,
		}
		go resetter.RunDaily(ctx, cfg.resetHour, cfg.resetMinute)
		if cfg.resetDBSize > 0 {
			go resetter.WatchSize(ctx, demo.SizeWatch{
				Interval:   cfg.resetDBSizeCheck,
				Threshold:  cfg.resetDBSize,
				Size:       svc.DatabaseSize,
				Backoff:    30 * time.Minute,
				MaxBackoff: 24 * time.Hour,
			})
		}
	}
	log.Info().Bool("public_demo", cfg.publicDemo).Bool("rate_limit", cfg.rateLimit).
		Int("global_rps", cfg.globalRPS).Dur("global_simulate_interval", cfg.globalSimulateInterval).
		Int("simulate_max_in_flight", cfg.simulateMaxInFlight).Int64("reset_db_size_bytes", cfg.resetDBSize).
		Dur("ledger_check_cache", cfg.checkCacheTTL).Int("access_log_rate", cfg.accessLogRate).Msg("configuration")
	for _, w := range cfg.publicWarnings() {
		log.Warn().Msg("public demo: " + w)
	}
	router := api.NewRouter(deps)

	srv := &http.Server{
		Addr:              cfg.httpAddr,
		Handler:           router,
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       10 * time.Second, // bodies are at most 64 KB
		IdleTimeout:       60 * time.Second,
		MaxHeaderBytes:    16 << 10,
		// No WriteTimeout: the event stream is long-lived.
	}
	srv.RegisterOnShutdown(hub.Close)

	serveErr := make(chan error, 1)
	go func() {
		log.Info().Str("addr", cfg.httpAddr).Msg("listening")
		serveErr <- srv.ListenAndServe()
	}()

	select {
	case err := <-serveErr:
		return fmt.Errorf("http server: %w", err)
	case <-ctx.Done():
	}

	log.Info().Msg("shutting down")
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := srv.Shutdown(shutdownCtx); err != nil {
		log.Error().Err(err).Msg("http shutdown")
	}
	<-relayDone
	if err := nc.Drain(); err != nil {
		log.Warn().Err(err).Msg("drain nats")
	}
	return nil
}

func check() error {
	cfg, err := loadConfig(os.Getenv)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	pool, err := db.Connect(ctx, cfg.databaseURL, 2)
	if err != nil {
		return err
	}
	defer pool.Close()
	svc, err := ledger.NewService(ctx, pool)
	if err != nil {
		return err
	}
	report, err := svc.Check(ctx)
	if err != nil {
		return err
	}
	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", "  ")
	if err := enc.Encode(report); err != nil {
		return fmt.Errorf("print report: %w", err)
	}
	if !report.Balanced {
		return errors.New("ledger is NOT balanced")
	}
	return nil
}

func healthcheck() error {
	_, port, err := net.SplitHostPort(env("HTTP_ADDR", ":8080"))
	if err != nil {
		return fmt.Errorf("HTTP_ADDR: %w", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://127.0.0.1:"+port+"/readyz", nil)
	if err != nil {
		return err
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return err
	}
	// The status code is all a probe needs; a close error changes nothing.
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("readyz returned %s", resp.Status)
	}
	return nil
}

// resetDemo resets a demo database from the command line. While the server
// runs, prefer its own nightly reset, which also holds back API requests
// and pauses the outbox relay; this command relies on the reset's single
// database transaction (and retries if it deadlocks with live traffic).
func resetDemo() error {
	cfg, err := loadConfig(os.Getenv)
	if err != nil {
		return err
	}
	log, err := telemetry.NewLogger(os.Stdout, cfg.logLevel, serviceName)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	pool, err := db.Connect(ctx, cfg.databaseURL, 2)
	if err != nil {
		return err
	}
	defer pool.Close()
	svc, err := ledger.NewService(ctx, pool)
	if err != nil {
		return err
	}
	nc, err := nats.Connect(cfg.natsURL, nats.Name(serviceName+"-reset"), nats.Timeout(3*time.Second))
	if err != nil {
		return fmt.Errorf("connect nats (needed to purge the event stream): %w", err)
	}
	defer nc.Close()
	js, err := jetstream.New(nc)
	if err != nil {
		return fmt.Errorf("jetstream: %w", err)
	}
	r := &demo.Resetter{Ledger: svc, Log: log, Purge: outbox.NewJetStreamPublisher(js).Purge}
	return r.Reset(ctx)
}
