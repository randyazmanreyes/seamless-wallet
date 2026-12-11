// Package testenv starts real Postgres and NATS in Docker for integration
// tests, using testcontainers.
package testenv

import (
	"context"
	"fmt"
	"net"
	"net/netip"
	"strconv"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/moby/moby/api/types/container"
	"github.com/moby/moby/api/types/network"
	"github.com/testcontainers/testcontainers-go"
	tcpostgres "github.com/testcontainers/testcontainers-go/modules/postgres"
	"github.com/testcontainers/testcontainers-go/wait"

	"github.com/randyazmanreyes/seamless-wallet/internal/db"
)

// Postgres starts a migrated Postgres and returns a pool and a cleanup func.
func Postgres(ctx context.Context) (*pgxpool.Pool, func(), error) {
	c, err := tcpostgres.Run(ctx, "postgres:17-alpine",
		tcpostgres.WithDatabase("wallet_test"),
		tcpostgres.WithUsername("test"),
		tcpostgres.WithPassword("test"),
		tcpostgres.BasicWaitStrategies(),
	)
	if err != nil {
		return nil, nil, fmt.Errorf("start postgres: %w", err)
	}
	stop := func() { _ = testcontainers.TerminateContainer(c) }

	dsn, err := c.ConnectionString(ctx, "sslmode=disable")
	if err != nil {
		stop()
		return nil, nil, fmt.Errorf("postgres dsn: %w", err)
	}
	if err := db.Migrate(dsn); err != nil {
		stop()
		return nil, nil, err
	}
	pool, err := db.Connect(ctx, dsn, 40)
	if err != nil {
		stop()
		return nil, nil, err
	}
	return pool, func() { pool.Close(); stop() }, nil
}

// NATS is a running NATS server with JetStream enabled.
type NATS struct {
	Container testcontainers.Container
	URL       string
}

// StartNATS starts NATS with JetStream. The client port is bound to a fixed
// free host port so the container can be stopped and started again at the
// same address, which is how tests simulate a broker outage.
func StartNATS(ctx context.Context) (*NATS, func(), error) {
	port, err := freePort(ctx)
	if err != nil {
		return nil, nil, err
	}
	c, err := testcontainers.GenericContainer(ctx, testcontainers.GenericContainerRequest{
		ContainerRequest: testcontainers.ContainerRequest{
			Image:        "nats:2.11-alpine",
			Cmd:          []string{"-js"},
			ExposedPorts: []string{"4222/tcp"},
			WaitingFor:   wait.ForLog("Server is ready").WithStartupTimeout(30 * time.Second),
			HostConfigModifier: func(hc *container.HostConfig) {
				hc.PortBindings = network.PortMap{
					network.MustParsePort("4222/tcp"): {{HostIP: netip.MustParseAddr("127.0.0.1"), HostPort: strconv.Itoa(port)}},
				}
			},
		},
		Started: true,
	})
	if err != nil {
		return nil, nil, fmt.Errorf("start nats: %w", err)
	}
	n := &NATS{Container: c, URL: fmt.Sprintf("nats://127.0.0.1:%d", port)}
	return n, func() { _ = testcontainers.TerminateContainer(c) }, nil
}

func freePort(ctx context.Context) (int, error) {
	var lc net.ListenConfig
	l, err := lc.Listen(ctx, "tcp", "127.0.0.1:0")
	if err != nil {
		return 0, fmt.Errorf("find free port: %w", err)
	}
	defer func() { _ = l.Close() }()
	return l.Addr().(*net.TCPAddr).Port, nil
}
