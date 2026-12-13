// Package outbox publishes events that were written to the outbox table in
// the same database transaction as the money movement. An event is marked
// published only after the broker acknowledged it, so a broker outage delays
// events but never loses them.
package outbox

import (
	"context"
	"fmt"
	"strconv"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/rs/zerolog"
)

// Publisher delivers one event. msgID is stable across retries so the
// broker can drop duplicates.
type Publisher interface {
	Publish(ctx context.Context, subject, msgID string, data []byte) error
}

// Relay moves outbox rows to a Publisher.
type Relay struct {
	// busy holds a token while a batch is in flight, so Pause can wait for
	// it, and give up when its context ends.
	busy      chan struct{}
	pool      *pgxpool.Pool
	pub       Publisher
	log       zerolog.Logger
	Interval  time.Duration
	BatchSize int
	// MaxBackoff caps the wait between attempts while the broker is down.
	MaxBackoff time.Duration
}

// NewRelay returns a Relay with defaults suited to the demo.
func NewRelay(pool *pgxpool.Pool, pub Publisher, log zerolog.Logger) *Relay {
	return &Relay{
		busy:       make(chan struct{}, 1),
		pool:       pool,
		pub:        pub,
		log:        log.With().Str("component", "outbox").Logger(),
		Interval:   100 * time.Millisecond,
		BatchSize:  100,
		MaxBackoff: 5 * time.Second,
	}
}

// Run publishes until ctx is cancelled.
func (r *Relay) Run(ctx context.Context) {
	wait := r.Interval
	failing := false
	for {
		select {
		case r.busy <- struct{}{}:
		case <-ctx.Done():
			return
		}
		n, err := r.PublishBatch(ctx)
		<-r.busy
		switch {
		case ctx.Err() != nil:
			return
		case err != nil:
			if !failing {
				r.log.Warn().Err(err).Msg("publishing paused; events stay in the outbox")
			}
			failing = true
			wait = min(wait*2, r.MaxBackoff)
		default:
			if failing {
				r.log.Info().Msg("publishing resumed")
			}
			failing = false
			wait = r.Interval
			if n == r.BatchSize {
				continue // more rows waiting
			}
		}

		select {
		case <-ctx.Done():
			return
		case <-time.After(wait):
		}
	}
}

// Pause runs fn with publishing stopped: after any batch in flight, and
// before the next one. If ctx ends while it waits for the batch, it
// returns ctx's error without running fn.
func (r *Relay) Pause(ctx context.Context, fn func() error) error {
	select {
	case r.busy <- struct{}{}:
	case <-ctx.Done():
		return ctx.Err()
	}
	defer func() { <-r.busy }()
	return fn()
}

// PublishBatch publishes up to BatchSize pending events in id order and
// returns how many it published. SKIP LOCKED lets several instances relay
// in parallel without publishing the same row twice.
func (r *Relay) PublishBatch(ctx context.Context) (int, error) {
	tx, err := r.pool.Begin(ctx)
	if err != nil {
		return 0, fmt.Errorf("begin: %w", err)
	}
	// Rollback after a successful Commit is a no-op.
	defer func() { _ = tx.Rollback(ctx) }()

	rows, err := tx.Query(ctx, `
		SELECT id, subject, payload FROM outbox
		WHERE published_at IS NULL
		ORDER BY id
		LIMIT $1
		FOR UPDATE SKIP LOCKED`, r.BatchSize)
	if err != nil {
		return 0, fmt.Errorf("select outbox: %w", err)
	}
	type event struct {
		id      int64
		subject string
		payload []byte
	}
	events, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (event, error) {
		var e event
		err := row.Scan(&e.id, &e.subject, &e.payload)
		return e, err
	})
	if err != nil {
		return 0, fmt.Errorf("scan outbox: %w", err)
	}

	var pubErr error
	ids := make([]int64, 0, len(events))
	for _, e := range events {
		if pubErr = r.pub.Publish(ctx, e.subject, strconv.FormatInt(e.id, 10), e.payload); pubErr != nil {
			pubErr = fmt.Errorf("publish event %d: %w", e.id, pubErr)
			break
		}
		ids = append(ids, e.id)
	}

	// Mark and commit whatever was acknowledged, even if a later publish
	// failed, so those events are not sent again.
	if len(ids) > 0 {
		if _, err := tx.Exec(ctx, `UPDATE outbox SET published_at = now() WHERE id = ANY($1)`, ids); err != nil {
			return 0, fmt.Errorf("mark published: %w", err)
		}
	}
	if err := tx.Commit(ctx); err != nil {
		return 0, fmt.Errorf("commit: %w", err)
	}
	return len(ids), pubErr
}

// Pending returns how many events wait to be published.
func Pending(ctx context.Context, pool *pgxpool.Pool) (int64, error) {
	var n int64
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM outbox WHERE published_at IS NULL`).Scan(&n); err != nil {
		return 0, fmt.Errorf("count pending events: %w", err)
	}
	return n, nil
}
