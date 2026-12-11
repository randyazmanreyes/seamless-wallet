// Command seamless-wallet runs the wallet service.
//
// Usage:
//
//	seamless-wallet [serve]     run the HTTP service (default)
//	seamless-wallet check       reconcile the ledger; exit 1 if unbalanced
//	seamless-wallet healthcheck probe /readyz (for container health checks)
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
	"strconv"
	"syscall"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	"github.com/randyazmanreyes/seamless-wallet/internal/api"
	"github.com/randyazmanreyes/seamless-wallet/internal/db"
	"github.com/randyazmanreyes/seamless-wallet/internal/demo"
	"github.com/randyazmanreyes/seamless-wallet/internal/feed"
	"github.com/randyazmanreyes/seamless-wallet/internal/ledger"
	"github.com/randyazmanreyes/seamless-wallet/internal/outbox"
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
	default:
		err = fmt.Errorf("unknown command %q (want serve, check or healthcheck)", cmd)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		os.Exit(1)
	}
}

type config struct {
	httpAddr       string
	databaseURL    string
	natsURL        string
	logLevel       string
	tracesExporter string
	dbMaxConns     int32
	migrate        bool
	seed           bool
}

func loadConfig() (config, error) {
	cfg := config{
		httpAddr:       env("HTTP_ADDR", ":8080"),
		databaseURL:    os.Getenv("DATABASE_URL"),
		natsURL:        env("NATS_URL", nats.DefaultURL),
		logLevel:       env("LOG_LEVEL", "info"),
		tracesExporter: env("OTEL_TRACES_EXPORTER", "none"),
	}
	if cfg.databaseURL == "" {
		return config{}, errors.New("DATABASE_URL is required")
	}
	maxConns, err := strconv.ParseInt(env("DB_MAX_CONNS", "20"), 10, 32)
	if err != nil {
		return config{}, fmt.Errorf("DB_MAX_CONNS: %w", err)
	}
	cfg.dbMaxConns = int32(maxConns)
	if cfg.migrate, err = strconv.ParseBool(env("MIGRATE_ON_START", "true")); err != nil {
		return config{}, fmt.Errorf("MIGRATE_ON_START: %w", err)
	}
	if cfg.seed, err = strconv.ParseBool(env("SEED_DEMO", "false")); err != nil {
		return config{}, fmt.Errorf("SEED_DEMO: %w", err)
	}
	return cfg, nil
}

func env(key, fallback string) string {
	if v, ok := os.LookupEnv(key); ok && v != "" {
		return v
	}
	return fallback
}

func serve() error {
	cfg, err := loadConfig()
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

	hub := feed.NewHub()
	if _, err := nc.Subscribe(ledger.SubjectPrefix+">", func(m *nats.Msg) { hub.Broadcast(m.Data) }); err != nil {
		return fmt.Errorf("subscribe to events: %w", err)
	}

	relay := outbox.NewRelay(pool, outbox.NewJetStreamPublisher(js), log)
	relayDone := make(chan struct{})
	go func() {
		defer close(relayDone)
		relay.Run(ctx)
	}()

	router := api.NewRouter(api.Deps{
		Ledger: svc,
		Events: hub,
		Static: web.FS,
		Logger: log,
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
	})

	srv := &http.Server{
		Addr:              cfg.httpAddr,
		Handler:           router,
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       15 * time.Second,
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
	cfg, err := loadConfig()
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
