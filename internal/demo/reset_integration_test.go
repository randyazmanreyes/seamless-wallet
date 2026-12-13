package demo_test

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/rs/zerolog"

	"github.com/randyazmanreyes/seamless-wallet/internal/demo"
	"github.com/randyazmanreyes/seamless-wallet/internal/ledger"
	"github.com/randyazmanreyes/seamless-wallet/internal/outbox"
	"github.com/randyazmanreyes/seamless-wallet/internal/testenv"
)

var (
	pool *pgxpool.Pool
	svc  *ledger.Service
	js   jetstream.JetStream
)

func TestMain(m *testing.M) {
	os.Exit(run(m))
}

func run(m *testing.M) int {
	ctx := context.Background()
	fail := func(err error) int { fmt.Fprintln(os.Stderr, err); return 1 }
	p, stopPG, err := testenv.Postgres(ctx)
	if err != nil {
		return fail(err)
	}
	defer stopPG()
	n, stopNATS, err := testenv.StartNATS(ctx)
	if err != nil {
		return fail(err)
	}
	defer stopNATS()
	nc, err := nats.Connect(n.URL)
	if err != nil {
		return fail(err)
	}
	defer nc.Close()
	if js, err = jetstream.New(nc); err != nil {
		return fail(err)
	}
	pool = p
	if svc, err = ledger.NewService(ctx, pool); err != nil {
		return fail(err)
	}
	// Public demo limits: the reset's seed deposits must not be capped by them.
	svc.SetLimits(ledger.Limits{MaxCredit: 1_000, MaxBalance: 100_000})
	return m.Run()
}

func count(t *testing.T, q string) int64 {
	t.Helper()
	var n int64
	if err := pool.QueryRow(context.Background(), q).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

func streamMsgs(t *testing.T) uint64 {
	t.Helper()
	s, err := js.Stream(context.Background(), outbox.StreamName)
	if err != nil {
		t.Fatal(err)
	}
	info, err := s.Info(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	return info.State.Msgs
}

func exec(t *testing.T, req ledger.Request) {
	t.Helper()
	if _, err := svc.Execute(context.Background(), req); err != nil {
		t.Fatalf("%s %s: %v", req.Kind, req.TxID, err)
	}
}

func TestResetRestoresSeededState(t *testing.T) {
	ctx := context.Background()
	if err := demo.Seed(ctx, svc); err != nil {
		t.Fatal(err)
	}
	// Activity to wipe: an extra wallet, bets, a tombstone, published events.
	if _, err := svc.CreateWallet(ctx, "intruder"); err != nil {
		t.Fatal(err)
	}
	exec(t, ledger.Request{Provider: demo.Provider, TxID: "pre-b1", PlayerID: "alice", Kind: ledger.KindBet, Amount: 700})
	exec(t, ledger.Request{Provider: demo.Provider, TxID: "pre-rb", PlayerID: "bob", Kind: ledger.KindRollback, BetTxID: "never-arrived"})
	pub := outbox.NewJetStreamPublisher(js)
	relay := outbox.NewRelay(pool, pub, zerolog.Nop())
	if _, err := relay.PublishBatch(ctx); err != nil {
		t.Fatal(err)
	}
	if streamMsgs(t) == 0 {
		t.Fatal("setup: nothing published")
	}

	resynced := false
	r := &demo.Resetter{Ledger: svc, Log: zerolog.Nop(), Gate: &sync.RWMutex{},
		Pause: relay.Pause, Purge: pub.Purge, After: func() { resynced = true }}
	if err := r.Reset(ctx); err != nil {
		t.Fatal(err)
	}

	report, err := svc.Check(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if !report.Balanced || report.Transactions != int64(len(demo.SeedWallets)) {
		t.Fatalf("after reset: %+v", report)
	}
	wallets, total, err := svc.Wallets(ctx, "", 100)
	if err != nil {
		t.Fatal(err)
	}
	if total != int64(len(demo.SeedWallets)) {
		t.Fatalf("wallets after reset: %+v", wallets)
	}
	for _, sw := range demo.SeedWallets {
		w, err := svc.Wallet(ctx, sw.PlayerID)
		if err != nil || w.Balance != sw.Funds {
			t.Fatalf("%s: %+v %v", sw.PlayerID, w, err)
		}
	}
	if n := count(t, `SELECT count(*) FROM cancelled_bets`); n != 0 {
		t.Fatalf("tombstones left: %d", n)
	}
	if n := streamMsgs(t); n != 0 {
		t.Fatalf("stream not purged: %d messages", n)
	}
	if !resynced {
		t.Fatal("After hook not called")
	}

	// The seed events go out after the purge; money endpoints work, and a
	// tx id used before the reset is a fresh id again.
	if n, err := relay.PublishBatch(ctx); err != nil || n != len(demo.SeedWallets) {
		t.Fatalf("seed events: n=%d err=%v", n, err)
	}
	exec(t, ledger.Request{Provider: demo.Provider, TxID: "pre-b1", PlayerID: "alice", Kind: ledger.KindBet, Amount: 700})
	if w, _ := svc.Wallet(ctx, "alice"); w.Balance != 250_000-700 {
		t.Fatalf("alice after a bet: %d", w.Balance)
	}
	exec(t, ledger.Request{Provider: demo.Provider, TxID: "post-b", PlayerID: "bob", Kind: ledger.KindBet, Amount: 1})
}

// Live traffic while the reset runs (no HTTP gate, as with the CLI): no
// request may observe or create partial state.
func TestResetUnderTraffic(t *testing.T) {
	ctx := context.Background()
	if err := demo.Seed(ctx, svc); err != nil {
		t.Fatal(err)
	}
	stop := make(chan struct{})
	var wg sync.WaitGroup
	var unexpected atomic.Int64
	var seq atomic.Int64
	for w := range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			player := demo.SeedWallets[w%len(demo.SeedWallets)].PlayerID
			for {
				select {
				case <-stop:
					return
				default:
				}
				_, err := svc.Execute(ctx, ledger.Request{Provider: demo.Provider,
					TxID: fmt.Sprintf("traffic-%d", seq.Add(1)), PlayerID: player, Kind: ledger.KindBet, Amount: 1})
				var le *ledger.Error
				if err != nil && !errors.As(err, &le) {
					unexpected.Add(1) // e.g. a request Postgres aborted in a deadlock
				}
			}
		}()
	}
	time.Sleep(100 * time.Millisecond)
	for range 3 {
		r := &demo.Resetter{Ledger: svc, Log: zerolog.Nop()}
		if err := r.Reset(ctx); err != nil {
			t.Fatalf("reset under traffic: %v", err)
		}
		time.Sleep(50 * time.Millisecond)
	}
	close(stop)
	wg.Wait()

	report, err := svc.Check(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if !report.Balanced {
		t.Fatalf("ledger not balanced after resets under traffic: %+v", report)
	}
	for _, sw := range demo.SeedWallets {
		if _, err := svc.Wallet(ctx, sw.PlayerID); err != nil {
			t.Fatalf("seed wallet %s missing: %v", sw.PlayerID, err)
		}
	}
	t.Logf("requests that failed with an infrastructure error: %d", unexpected.Load())
}

// A reset that hangs (here: the purge) gives up at Timeout and frees the
// gate, instead of holding every request forever.
func TestResetTimesOut(t *testing.T) {
	ctx := context.Background()
	gate := &sync.RWMutex{}
	r := &demo.Resetter{Ledger: svc, Log: zerolog.Nop(), Gate: gate, Timeout: 300 * time.Millisecond,
		Purge: func(ctx context.Context) error {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(10 * time.Second):
				return nil
			}
		}}
	errc := make(chan error, 1)
	start := time.Now()
	go func() { errc <- r.Reset(ctx) }()
	select {
	case err := <-errc:
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("got %v, want a deadline error", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("reset still holding the gate after 5s with a 300ms timeout")
	}
	if took := time.Since(start); took > 3*time.Second {
		t.Fatalf("reset took %v", took)
	}
	if !gate.TryLock() {
		t.Fatal("gate still held after the timed-out reset")
	}
	gate.Unlock()
}

// The timeout also covers the wait for requests in flight: a request
// that never releases the gate makes the reset give up, and the gate is
// usable again once that request ends.
func TestResetTimeoutCoversGateWait(t *testing.T) {
	gate := &sync.RWMutex{}
	gate.RLock() // a request that does not finish
	resynced := false
	r := &demo.Resetter{Ledger: svc, Log: zerolog.Nop(), Gate: gate, Timeout: 300 * time.Millisecond,
		After: func() { resynced = true }}
	errc := make(chan error, 1)
	go func() { errc <- r.Reset(context.Background()) }()
	select {
	case err := <-errc:
		if !errors.Is(err, context.DeadlineExceeded) || resynced {
			t.Fatalf("got %v (resynced %v), want a deadline error and no reset", err, resynced)
		}
	case <-time.After(5 * time.Second):
		gate.RUnlock()
		t.Fatal("reset still waiting for the gate after 5s with a 300ms timeout")
	}
	gate.RUnlock()
	for deadline := time.Now().Add(5 * time.Second); !gate.TryLock(); time.Sleep(10 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("gate never released after the abandoned reset")
		}
	}
	gate.Unlock()
}

// A purge that fails after the ledger reset committed: the data is reset,
// so browsers are still told to resync, and the size watch counts it as a
// reset (it checks the size again) rather than as a failure.
func TestFailedPurgeAfterCommitStillCounts(t *testing.T) {
	ctx := context.Background()
	if err := demo.Seed(ctx, svc); err != nil {
		t.Fatal(err)
	}
	exec(t, ledger.Request{Provider: demo.Provider, TxID: "purge-b1", PlayerID: "alice", Kind: ledger.KindBet, Amount: 1})
	var resyncs atomic.Int64
	var logs syncBuffer
	r := &demo.Resetter{Ledger: svc, Log: zerolog.New(&logs), Gate: &sync.RWMutex{},
		Purge: func(context.Context) error { return errors.New("nats down") },
		After: func() { resyncs.Add(1) }}
	err := r.Reset(ctx)
	if !errors.Is(err, demo.ErrStreamNotPurged) || resyncs.Load() != 1 {
		t.Fatalf("reset with a failed purge: err=%v resyncs=%d", err, resyncs.Load())
	}
	if w, _ := svc.Wallet(ctx, "alice"); w.Balance != 250_000 {
		t.Fatalf("ledger not reset: alice %d", w.Balance)
	}

	wctx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		r.WatchSize(wctx, demo.SizeWatch{
			Interval: 10 * time.Millisecond, Threshold: 100, Backoff: time.Hour, MaxBackoff: time.Hour,
			Size: func(context.Context) (int64, error) { return 101, nil },
		})
	}()
	for deadline := time.Now().Add(5 * time.Second); !strings.Contains(logs.String(), "still over size threshold"); time.Sleep(10 * time.Millisecond) {
		if time.Now().After(deadline) {
			cancel()
			<-done
			t.Fatalf("size watch treated the committed reset as a failure:\n%s", logs.String())
		}
	}
	cancel()
	<-done
	if n := resyncs.Load(); n != 2 {
		t.Fatalf("resyncs: %d, want 2", n)
	}
}

// The ledger check cache must not keep serving the pre-reset report.
func TestResetInvalidatesCheckCache(t *testing.T) {
	ctx := context.Background()
	if err := demo.Seed(ctx, svc); err != nil {
		t.Fatal(err)
	}
	exec(t, ledger.Request{Provider: demo.Provider, TxID: "cache-b1", PlayerID: "alice", Kind: ledger.KindBet, Amount: 1})
	cache := ledger.NewCheckCache(svc, time.Hour)
	before, err := cache.Check(ctx)
	if err != nil {
		t.Fatal(err)
	}
	r := &demo.Resetter{Ledger: svc, Log: zerolog.Nop(), Gate: &sync.RWMutex{}, Invalidate: cache.Invalidate}
	if err := r.Reset(ctx); err != nil {
		t.Fatal(err)
	}
	after, err := cache.Check(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if after.Transactions != int64(len(demo.SeedWallets)) || !after.CheckedAt.After(before.CheckedAt) {
		t.Fatalf("stale check after reset: before %+v, after %+v", before, after)
	}
}

// Two resets never run at once; the second one is refused, not queued.
func TestResetsDoNotOverlap(t *testing.T) {
	ctx := context.Background()
	inPurge, release := make(chan struct{}), make(chan struct{})
	var calls atomic.Int64
	slow := &demo.Resetter{Ledger: svc, Log: zerolog.Nop(), Purge: func(context.Context) error {
		if calls.Add(1) == 1 {
			close(inPurge)
			<-release
		}
		return nil
	}}
	errc := make(chan error, 1)
	go func() { errc <- slow.Reset(ctx) }()
	<-inPurge
	if err := slow.Reset(ctx); !errors.Is(err, demo.ErrResetInProgress) {
		close(release)
		t.Fatalf("second reset: %v", err)
	}
	close(release)
	if err := <-errc; err != nil {
		t.Fatal(err)
	}
}

// Over the size threshold, the watch resets once. If the database is still
// too big afterwards, it logs and backs off instead of resetting in a loop.
func TestSizeWatchResetsOnceAndBacksOff(t *testing.T) {
	var resets atomic.Int64
	var logs syncBuffer
	r := &demo.Resetter{Ledger: svc, Log: zerolog.New(&logs), Gate: &sync.RWMutex{},
		After: func() { resets.Add(1) }}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		r.WatchSize(ctx, demo.SizeWatch{
			Interval: 10 * time.Millisecond, Threshold: 100, Backoff: time.Hour, MaxBackoff: time.Hour,
			Size: func(context.Context) (int64, error) { return 101, nil }, // never shrinks
		})
	}()
	time.Sleep(500 * time.Millisecond) // about 50 checks
	cancel()
	<-done
	if n := resets.Load(); n != 1 {
		t.Fatalf("resets: %d, want 1", n)
	}
	if !strings.Contains(logs.String(), "still over size threshold") {
		t.Fatalf("no warning logged: %s", logs.String())
	}
}

// Under the threshold nothing happens; crossing it triggers a reset; a
// size check error is logged and does not reset.
func TestSizeWatchThreshold(t *testing.T) {
	var resets atomic.Int64
	var size atomic.Int64
	var failing atomic.Bool
	r := &demo.Resetter{Ledger: svc, Log: zerolog.Nop(), Gate: &sync.RWMutex{},
		After: func() { resets.Add(1); size.Store(10) }}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go r.WatchSize(ctx, demo.SizeWatch{
		Interval: 10 * time.Millisecond, Threshold: 100, Backoff: time.Hour, MaxBackoff: time.Hour,
		Size: func(context.Context) (int64, error) {
			if failing.Load() {
				return 0, errors.New("db down")
			}
			return size.Load(), nil
		},
	})
	size.Store(100) // at the threshold, not over it
	time.Sleep(100 * time.Millisecond)
	failing.Store(true)
	size.Store(500)
	time.Sleep(100 * time.Millisecond)
	if n := resets.Load(); n != 0 {
		t.Fatalf("reset at or under the threshold, or on a failed check: %d", n)
	}
	failing.Store(false)
	for deadline := time.Now().Add(5 * time.Second); resets.Load() == 0; time.Sleep(10 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("no reset over the threshold")
		}
	}
	time.Sleep(100 * time.Millisecond)
	if n := resets.Load(); n != 1 {
		t.Fatalf("resets after shrinking back: %d", n)
	}
}

type syncBuffer struct {
	mu sync.Mutex
	b  strings.Builder
}

func (s *syncBuffer) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}

func (s *syncBuffer) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.String()
}

func TestDatabaseSize(t *testing.T) {
	n, err := svc.DatabaseSize(context.Background())
	if err != nil || n < 1<<20 {
		t.Fatalf("size %d, err %v", n, err)
	}
}

// MaxInFlight bounds the connections one simulation holds, while its bets
// still run concurrently against the one wallet.
func TestSimulateMaxInFlight(t *testing.T) {
	ctx := context.Background()
	cfg := pool.Config().Copy()
	cfg.MaxConns = 10
	small, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer small.Close()
	s, err := ledger.NewService(ctx, small)
	if err != nil {
		t.Fatal(err)
	}
	if err := demo.Seed(ctx, s); err != nil {
		t.Fatal(err)
	}
	peak := func(maxInFlight int) int32 {
		stop := make(chan struct{})
		peakc := make(chan int32)
		go func() {
			var p int32
			for {
				select {
				case <-stop:
					peakc <- p
					return
				default:
				}
				p = max(p, small.Stat().AcquiredConns())
				time.Sleep(100 * time.Microsecond)
			}
		}()
		res, err := demo.Simulate(ctx, s, "alice", 300, 1, demo.SimOptions{MaxInFlight: maxInFlight})
		close(stop)
		p := <-peakc
		if err != nil || !res.BalanceMatches || res.Failed != 0 {
			t.Fatalf("simulation: %+v %v", res, err)
		}
		return p
	}
	if p := peak(3); p > 3 || p < 2 {
		t.Fatalf("peak connections with MaxInFlight 3: %d", p)
	}
	if p := peak(0); p <= 3 {
		t.Fatalf("peak connections without a cap: %d; the test cannot tell the cap apart", p)
	}
}
