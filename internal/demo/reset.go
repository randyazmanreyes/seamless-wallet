package demo

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/rs/zerolog"

	"github.com/randyazmanreyes/seamless-wallet/internal/ledger"
)

// ErrResetInProgress is returned when a reset is asked for while one runs.
var ErrResetInProgress = errors.New("a demo reset is already running")

// ErrStreamNotPurged is returned when the ledger reset committed but the
// event stream could not be purged. The data is reset all the same.
var ErrStreamNotPurged = errors.New("ledger reset, but the event stream was not purged")

// Resetter puts the public demo back to its seeded state.
type Resetter struct {
	Ledger *ledger.Service
	Log    zerolog.Logger
	// Gate, if set, is held exclusively during the reset. The HTTP layer
	// holds it shared around every API request, so requests wait for the
	// reset instead of racing it.
	Gate *sync.RWMutex
	// Pause, if set, stops the outbox relay while fn runs, so the seed
	// events are published after the stream is purged, not before. It
	// gives up when ctx ends.
	Pause func(ctx context.Context, fn func() error) error
	// Purge, if set, empties the event stream.
	Purge func(context.Context) error
	// After, if set, runs once the ledger reset committed (e.g. tell
	// browsers to refetch), even if the purge then failed.
	After func()
	// Invalidate, if set, runs after every reset attempt, still under the
	// gate, to drop caches of the old data (e.g. the ledger check cache).
	Invalidate func()
	// Timeout, if set, bounds a reset including its waits for the gate and
	// the relay, so a hung database cannot hold the gate forever.
	Timeout time.Duration

	running sync.Mutex
}

// Reset wipes the ledger and re-seeds the demo wallets in one database
// transaction, then purges the event stream. If a reset is already
// running it returns ErrResetInProgress at once.
func (r *Resetter) Reset(ctx context.Context) error {
	if !r.running.TryLock() {
		return ErrResetInProgress
	}
	defer r.running.Unlock()
	began := time.Now()
	if r.Timeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, r.Timeout)
		defer cancel()
	}
	if r.Gate != nil {
		if err := lock(ctx, r.Gate); err != nil {
			r.Log.Error().Err(err).Msg("demo reset failed: requests in flight did not finish in time")
			return err
		}
		defer r.Gate.Unlock()
	}
	if r.Invalidate != nil {
		defer r.Invalidate() // runs before the gate is released
	}
	committed := false
	run := func() error {
		if err := r.Ledger.ResetDemo(ctx, SeedWallets); err != nil {
			return err
		}
		committed = true
		if r.Purge != nil {
			if err := r.Purge(ctx); err != nil {
				return fmt.Errorf("%w: %w", ErrStreamNotPurged, err)
			}
		}
		return nil
	}
	var err error
	if r.Pause != nil {
		err = r.Pause(ctx, run)
	} else {
		err = run()
	}
	if !committed {
		r.Log.Error().Err(err).Msg("demo reset failed")
		return err
	}
	r.Log.Info().Dur("duration_ms", time.Since(began)).Int("wallets", len(SeedWallets)).Msg("demo reset")
	if err != nil {
		r.Log.Error().Err(err).Msg("event stream not purged after demo reset")
	}
	if r.After != nil {
		r.After() // the data changed either way: browsers must refetch
	}
	return err
}

// lock takes mu exclusively, or gives up when ctx ends. sync.RWMutex
// cannot be cancelled, so a lock that arrives after giving up is released
// at once; until then it still holds back new requests, as any pending
// reset would.
func lock(ctx context.Context, mu *sync.RWMutex) error {
	locked := make(chan struct{})
	go func() {
		mu.Lock()
		close(locked)
	}()
	select {
	case <-locked:
		return nil
	case <-ctx.Done():
		go func() {
			<-locked
			mu.Unlock()
		}()
		return ctx.Err()
	}
}

// ParseClock parses "HH:MM" (24-hour, UTC).
func ParseClock(s string) (hour, minute int, err error) {
	t, err := time.Parse("15:04", s)
	if err != nil {
		return 0, 0, fmt.Errorf("time %q must be HH:MM (24-hour, UTC)", s)
	}
	return t.Hour(), t.Minute(), nil
}

// NextRun returns the first time strictly after now at hour:minute UTC.
func NextRun(now time.Time, hour, minute int) time.Time {
	now = now.UTC()
	next := time.Date(now.Year(), now.Month(), now.Day(), hour, minute, 0, 0, time.UTC)
	if !next.After(now) {
		next = next.AddDate(0, 0, 1)
	}
	return next
}

// RunDaily resets the demo every day at hour:minute UTC until ctx ends. A
// failed reset is logged and retried at the next scheduled time.
func (r *Resetter) RunDaily(ctx context.Context, hour, minute int) {
	for {
		next := NextRun(time.Now(), hour, minute)
		r.Log.Info().Time("next_reset", next).Msg("demo reset scheduled")
		timer := time.NewTimer(time.Until(next))
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}
		if err := r.Reset(ctx); errors.Is(err, ErrResetInProgress) {
			r.Log.Info().Msg("scheduled demo reset skipped: another reset is running")
		} // other errors are logged inside Reset
	}
}

// SizeWatch triggers a reset when the database grows past Threshold
// bytes, checked every Interval. The nightly reset bounds data by time;
// this bounds it by size, since a steady flood within the rate limits can
// still fill a small disk before the night.
type SizeWatch struct {
	Interval  time.Duration
	Threshold int64
	// Size reports the current database size in bytes.
	Size func(context.Context) (int64, error)
	// Backoff is the pause after a reset that left the database still
	// above Threshold. It doubles each time that happens again, up to
	// MaxBackoff, so a threshold set too low cannot cause a reset loop.
	Backoff, MaxBackoff time.Duration
}

// WatchSize runs w until ctx ends.
func (r *Resetter) WatchSize(ctx context.Context, w SizeWatch) {
	ticker := time.NewTicker(w.Interval)
	defer ticker.Stop()
	backoff := w.Backoff
	var pausedUntil time.Time
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
		if time.Now().Before(pausedUntil) {
			continue
		}
		size, err := w.Size(ctx)
		if err != nil {
			r.Log.Warn().Err(err).Msg("database size check failed")
			continue
		}
		if size <= w.Threshold {
			backoff = w.Backoff
			continue
		}
		r.Log.Warn().Int64("db_bytes", size).Int64("threshold_bytes", w.Threshold).
			Msg("database over size threshold: demo reset")
		// A reset whose purge failed still reset the data, so it counts.
		if err := r.Reset(ctx); err != nil && !errors.Is(err, ErrStreamNotPurged) {
			if !errors.Is(err, ErrResetInProgress) {
				pausedUntil = time.Now().Add(backoff) // failure is logged inside Reset
			}
			continue
		}
		if size, err = w.Size(ctx); err == nil && size > w.Threshold {
			r.Log.Error().Int64("db_bytes", size).Int64("threshold_bytes", w.Threshold).
				Dur("pause", backoff).Msg("database still over size threshold after demo reset; size resets paused")
			pausedUntil = time.Now().Add(backoff)
			backoff = min(backoff*2, w.MaxBackoff)
		}
	}
}
