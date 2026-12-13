package outbox_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/rs/zerolog"

	"github.com/randyazmanreyes/seamless-wallet/internal/ledger"
	"github.com/randyazmanreyes/seamless-wallet/internal/outbox"
	"github.com/randyazmanreyes/seamless-wallet/internal/testenv"
)

var (
	pool *pgxpool.Pool
	svc  *ledger.Service
	ns   *testenv.NATS
)

func TestMain(m *testing.M) {
	os.Exit(run(m))
}

func run(m *testing.M) int {
	ctx := context.Background()
	p, stopPG, err := testenv.Postgres(ctx)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	defer stopPG()
	n, stopNATS, err := testenv.StartNATS(ctx)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	defer stopNATS()
	pool, ns = p, n
	if svc, err = ledger.NewService(ctx, pool); err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	return m.Run()
}

func placeBets(t *testing.T, player string, n int) []string {
	t.Helper()
	ids := make([]string, n)
	for i := range ids {
		ids[i] = fmt.Sprintf("%s-bet-%d-%d", player, time.Now().UnixNano(), i)
		if _, err := svc.Execute(context.Background(), ledger.Request{
			Provider: "demo-provider", TxID: ids[i], PlayerID: player, Kind: ledger.KindBet, Amount: 1,
		}); err != nil {
			t.Fatalf("bet: %v", err)
		}
	}
	return ids
}

func newPlayer(t *testing.T, name string) string {
	t.Helper()
	ctx := context.Background()
	if _, err := svc.CreateWallet(ctx, name); err != nil {
		t.Fatal(err)
	}
	if _, err := svc.Execute(ctx, ledger.Request{Provider: ledger.CashierScope, TxID: name + "-fund", PlayerID: name, Kind: ledger.KindDeposit, Amount: 1_000}); err != nil {
		t.Fatal(err)
	}
	return name
}

func waitFor(t *testing.T, timeout time.Duration, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(100 * time.Millisecond)
	}
}

func pending(t *testing.T) int64 {
	t.Helper()
	n, err := outbox.Pending(context.Background(), pool)
	if err != nil {
		t.Fatal(err)
	}
	return n
}

// streamTxIDs reads every message in the stream and counts tx ids.
func streamTxIDs(t *testing.T, js jetstream.JetStream) map[string]int {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	stream, err := js.Stream(ctx, outbox.StreamName)
	if err != nil {
		t.Fatal(err)
	}
	info, err := stream.Info(ctx)
	if err != nil {
		t.Fatal(err)
	}
	cons, err := stream.OrderedConsumer(ctx, jetstream.OrderedConsumerConfig{})
	if err != nil {
		t.Fatal(err)
	}
	seen := map[string]int{}
	for range info.State.Msgs {
		msg, err := cons.Next(jetstream.FetchMaxWait(5 * time.Second))
		if err != nil {
			t.Fatal(err)
		}
		var ev ledger.Event
		if err := json.Unmarshal(msg.Data(), &ev); err != nil {
			t.Fatal(err)
		}
		seen[ev.TxID]++
	}
	return seen
}

func TestEventsSurviveNATSOutage(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	nc, err := nats.Connect(ns.URL, nats.MaxReconnects(-1), nats.ReconnectWait(200*time.Millisecond), nats.ReconnectBufSize(-1))
	if err != nil {
		t.Fatal(err)
	}
	defer nc.Close()
	js, err := jetstream.New(nc)
	if err != nil {
		t.Fatal(err)
	}

	relay := outbox.NewRelay(pool, outbox.NewJetStreamPublisher(js), zerolog.Nop())
	relay.Interval, relay.MaxBackoff = 50*time.Millisecond, 500*time.Millisecond
	done := make(chan struct{})
	go func() { defer close(done); relay.Run(ctx) }()
	defer func() { cancel(); <-done }()

	player := newPlayer(t, "outage")
	before := placeBets(t, player, 5)
	waitFor(t, 10*time.Second, "events published while NATS is up", func() bool { return pending(t) == 0 })

	// Broker goes away: money keeps moving, events wait in the outbox.
	stopTimeout := 5 * time.Second
	if err := ns.Container.Stop(ctx, &stopTimeout); err != nil {
		t.Fatal(err)
	}
	during := placeBets(t, player, 5)
	time.Sleep(time.Second)
	if n := pending(t); n != 5 {
		t.Fatalf("want 5 events held in the outbox while NATS is down, got %d", n)
	}

	// Broker is back: the relay catches up without losing anything.
	if err := ns.Container.Start(ctx); err != nil {
		t.Fatal(err)
	}
	waitFor(t, 30*time.Second, "outbox drained after NATS restart", func() bool { return pending(t) == 0 })
	waitFor(t, 10*time.Second, "client reconnected", nc.IsConnected)

	seen := streamTxIDs(t, js)
	for _, id := range append(before, during...) {
		if seen[id] != 1 {
			t.Errorf("event for %s delivered %d times, want 1", id, seen[id])
		}
	}
}

// countingPublisher records how often each message id is published.
type countingPublisher struct {
	mu    sync.Mutex
	count map[string]int
	fail  bool
}

func (p *countingPublisher) Publish(_ context.Context, _, msgID string, _ []byte) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.fail {
		return errors.New("broker unavailable")
	}
	p.count[msgID]++
	// Give the competing relay time to hit the locked rows.
	time.Sleep(time.Millisecond)
	return nil
}

func TestParallelRelaysPublishEachEventOnce(t *testing.T) {
	ctx := context.Background()
	drainOutbox(t)
	player := newPlayer(t, "parallel")
	placeBets(t, player, 60)

	pub := &countingPublisher{count: map[string]int{}}
	var wg sync.WaitGroup
	for range 3 {
		relay := outbox.NewRelay(pool, pub, zerolog.Nop())
		relay.BatchSize = 10
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				n, err := relay.PublishBatch(ctx)
				if err != nil {
					t.Error(err)
					return
				}
				if n == 0 && pending(t) == 0 {
					return
				}
			}
		}()
	}
	wg.Wait()

	if len(pub.count) != 61 { // 60 bets + the funding deposit
		t.Fatalf("published %d distinct events, want 61", len(pub.count))
	}
	for id, n := range pub.count {
		if n != 1 {
			t.Errorf("event %s published %d times", id, n)
		}
	}
}

func TestFailedPublishKeepsEvents(t *testing.T) {
	ctx := context.Background()
	drainOutbox(t)
	player := newPlayer(t, "failing")
	placeBets(t, player, 3)

	pub := &countingPublisher{count: map[string]int{}, fail: true}
	relay := outbox.NewRelay(pool, pub, zerolog.Nop())
	if _, err := relay.PublishBatch(ctx); err == nil {
		t.Fatal("want an error from a failing publisher")
	}
	if n := pending(t); n != 4 {
		t.Fatalf("want 4 pending events, got %d", n)
	}
	pub.fail = false
	if n, err := relay.PublishBatch(ctx); err != nil || n != 4 {
		t.Fatalf("publish after recovery: n=%d err=%v", n, err)
	}
}

func drainOutbox(t *testing.T) {
	t.Helper()
	if _, err := pool.Exec(context.Background(), `UPDATE outbox SET published_at = now() WHERE published_at IS NULL`); err != nil {
		t.Fatal(err)
	}
}

// blockingPublisher holds its first Publish call until released.
type blockingPublisher struct {
	started, release chan struct{}
	once             sync.Once
}

func (b *blockingPublisher) Publish(context.Context, string, string, []byte) error {
	b.once.Do(func() { close(b.started) })
	<-b.release
	return errors.New("released")
}

// Pause waits for the batch in flight, but gives up when its context ends,
// so a stuck broker cannot hold a demo reset forever.
func TestPauseGivesUpWhileBatchInFlight(t *testing.T) {
	drainOutbox(t)
	placeBets(t, newPlayer(t, "pausing"), 1)
	pub := &blockingPublisher{started: make(chan struct{}), release: make(chan struct{})}
	relay := outbox.NewRelay(pool, pub, zerolog.Nop())
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { defer close(done); relay.Run(ctx) }()
	defer func() { cancel(); <-done }()
	<-pub.started

	short, stop := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer stop()
	ran := false
	err := relay.Pause(short, func() error { ran = true; return nil })
	if !errors.Is(err, context.DeadlineExceeded) || ran {
		t.Fatalf("pause during a stuck batch: err=%v ran=%v", err, ran)
	}
	close(pub.release)
	if err := relay.Pause(context.Background(), func() error { ran = true; return nil }); err != nil || !ran {
		t.Fatalf("pause after the batch: err=%v ran=%v", err, ran)
	}
	drainOutbox(t)
}
