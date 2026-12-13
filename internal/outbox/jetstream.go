package outbox

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/nats-io/nats.go/jetstream"
)

// StreamName is the JetStream stream that stores wallet events.
const StreamName = "WALLET"

// JetStreamPublisher publishes to a JetStream stream and waits for the
// server's acknowledgement, so a nil error means the event is stored.
type JetStreamPublisher struct {
	js      jetstream.JetStream
	timeout time.Duration

	mu    sync.Mutex
	ready bool
}

// NewJetStreamPublisher returns a publisher that creates the stream on
// first use, so the service can start while NATS is still down.
func NewJetStreamPublisher(js jetstream.JetStream) *JetStreamPublisher {
	return &JetStreamPublisher{js: js, timeout: 2 * time.Second}
}

// Publish implements Publisher. The msgID is used for JetStream's
// duplicate detection, which covers a crash between publish and commit.
func (p *JetStreamPublisher) Publish(ctx context.Context, subject, msgID string, data []byte) error {
	ctx, cancel := context.WithTimeout(ctx, p.timeout)
	defer cancel()

	if err := p.ensureStream(ctx); err != nil {
		return err
	}
	if _, err := p.js.Publish(ctx, subject, data, jetstream.WithMsgID(msgID)); err != nil {
		p.mu.Lock()
		p.ready = false // the stream may be gone after a broker restart
		p.mu.Unlock()
		return err
	}
	return nil
}

func (p *JetStreamPublisher) ensureStream(ctx context.Context) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.ready {
		return nil
	}
	_, err := p.js.CreateOrUpdateStream(ctx, jetstream.StreamConfig{
		Name:       StreamName,
		Subjects:   []string{"wallet.>"},
		MaxAge:     24 * time.Hour,
		MaxBytes:   256 << 20, // old events are dropped first; the ledger is the record
		Duplicates: 2 * time.Minute,
	})
	if err != nil {
		return fmt.Errorf("ensure stream %s: %w", StreamName, err)
	}
	p.ready = true
	return nil
}

// Purge deletes every stored event. A missing stream is already empty.
func (p *JetStreamPublisher) Purge(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	stream, err := p.js.Stream(ctx, StreamName)
	if errors.Is(err, jetstream.ErrStreamNotFound) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("find stream %s: %w", StreamName, err)
	}
	if err := stream.Purge(ctx); err != nil {
		return fmt.Errorf("purge stream %s: %w", StreamName, err)
	}
	return nil
}
