// Package feed fans transaction events out to browsers as server-sent
// events.
package feed

import (
	"bytes"
	"errors"
	"net/http"
	"sync"
	"time"
)

const (
	clientBuffer      = 64
	heartbeatInterval = 15 * time.Second
)

// Limits bound the resources streams can hold. Zero means unlimited.
type Limits struct {
	MaxClients int // streams in total
	MaxPerKey  int // streams per client key (the client IP)
	// MaxLifetime ends a stream after this long; browsers reconnect on
	// their own, so this only recycles long-lived connections.
	MaxLifetime time.Duration
	// WriteTimeout bounds each write, so a client that stops reading
	// cannot pin a goroutine and its buffers forever.
	WriteTimeout time.Duration
	// ClientKey identifies the client for MaxPerKey.
	ClientKey func(*http.Request) string
}

// Hub broadcasts messages to every connected SSE client.
type Hub struct {
	limits  Limits
	mu      sync.Mutex
	clients map[*client]struct{}
	perKey  map[string]int
	done    chan struct{}
	closed  bool
}

type client struct {
	key  string
	msgs chan []byte
	// resync is signalled when the client missed messages.
	resync chan struct{}
}

// NewHub returns an empty hub.
func NewHub() *Hub {
	return &Hub{clients: make(map[*client]struct{}), perKey: map[string]int{}, done: make(chan struct{})}
}

// SetLimits sets the stream limits. Call it before serving.
func (h *Hub) SetLimits(l Limits) { h.limits = l }

// ResyncAll tells every client to refetch its state, e.g. after the demo
// data was reset.
func (h *Hub) ResyncAll() {
	h.mu.Lock()
	defer h.mu.Unlock()
	for c := range h.clients {
		select {
		case c.resync <- struct{}{}:
		default:
		}
	}
}

// Clients reports how many streams are open.
func (h *Hub) Clients() int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return len(h.clients)
}

// Broadcast sends msg to every client. A client that is not keeping up
// misses the message rather than slowing everyone else down, and is told to
// resync: the feed is a live view, the ledger is the record.
func (h *Hub) Broadcast(msg []byte) {
	h.mu.Lock()
	defer h.mu.Unlock()
	for c := range h.clients {
		select {
		case c.msgs <- msg:
		default:
			select {
			case c.resync <- struct{}{}:
			default: // already pending
			}
		}
	}
}

// Close ends all open streams, so the HTTP server can shut down.
func (h *Hub) Close() {
	h.mu.Lock()
	defer h.mu.Unlock()
	if !h.closed {
		h.closed = true
		close(h.done)
	}
}

// subscribe registers a client, or reports false if a limit is reached.
func (h *Hub) subscribe(key string) (*client, func(), bool) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.limits.MaxClients > 0 && len(h.clients) >= h.limits.MaxClients {
		return nil, nil, false
	}
	if h.limits.MaxPerKey > 0 && h.perKey[key] >= h.limits.MaxPerKey {
		return nil, nil, false
	}
	c := &client{key: key, msgs: make(chan []byte, clientBuffer), resync: make(chan struct{}, 1)}
	h.clients[c] = struct{}{}
	h.perKey[key]++
	return c, func() {
		h.mu.Lock()
		defer h.mu.Unlock()
		delete(h.clients, c)
		if h.perKey[c.key]--; h.perKey[c.key] <= 0 {
			delete(h.perKey, c.key)
		}
	}, true
}

// ServeHTTP streams events until the client disconnects, the stream's
// lifetime ends or the hub closes.
func (h *Hub) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	key := ""
	if h.limits.ClientKey != nil {
		key = h.limits.ClientKey(r)
	}
	c, unsubscribe, ok := h.subscribe(key)
	if !ok {
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Retry-After", "30")
		w.WriteHeader(http.StatusServiceUnavailable)
		// The client is told to retry; nothing else to do if this fails.
		_, _ = w.Write([]byte(`{"error":{"code":"too_many_streams","message":"too many open event streams; try again shortly"}}` + "\n"))
		return
	}
	defer unsubscribe()
	h.stream(w, r, c)
}

func (h *Hub) stream(w http.ResponseWriter, r *http.Request, c *client) {
	rc := http.NewResponseController(w)
	// The server's ReadTimeout is meant for request bodies; this response
	// lives much longer, so make sure no read deadline can end it.
	if err := rc.SetReadDeadline(time.Time{}); err != nil && !errors.Is(err, http.ErrNotSupported) {
		http.Error(w, "stream unavailable", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("X-Accel-Buffering", "no")
	w.WriteHeader(http.StatusOK)

	// "retry" sets the browser's reconnect delay after a stream ends.
	if !h.write(w, rc, []byte(": connected\nretry: 2000\n\n")) {
		return
	}
	heartbeat := time.NewTicker(heartbeatInterval)
	defer heartbeat.Stop()
	var expired <-chan time.Time
	if h.limits.MaxLifetime > 0 {
		lifetime := time.NewTimer(h.limits.MaxLifetime)
		defer lifetime.Stop()
		expired = lifetime.C
	}

	for {
		select {
		case <-r.Context().Done():
			return
		case <-h.done:
			return
		case <-expired:
			return
		case <-heartbeat.C:
			if !h.write(w, rc, []byte(": ping\n\n")) {
				return
			}
		case <-c.resync:
			// Drop what is still queued: the client refetches current state,
			// and older events would only move its view backwards.
			drain(c.msgs)
			if !h.write(w, rc, []byte("event: resync\ndata: {}\n\n")) {
				return
			}
		case msg := <-c.msgs:
			if !h.write(w, rc, frame(msg)) {
				return
			}
		}
	}
}

func drain(ch chan []byte) {
	for {
		select {
		case <-ch:
		default:
			return
		}
	}
}

func frame(msg []byte) []byte {
	var b bytes.Buffer
	b.WriteString("event: transaction\n")
	for _, line := range bytes.Split(msg, []byte("\n")) {
		b.WriteString("data: ")
		b.Write(line)
		b.WriteByte('\n')
	}
	b.WriteByte('\n')
	return b.Bytes()
}

// write reports whether the client is still there and keeping up.
func (h *Hub) write(w http.ResponseWriter, rc *http.ResponseController, b []byte) bool {
	if h.limits.WriteTimeout > 0 {
		err := rc.SetWriteDeadline(time.Now().Add(h.limits.WriteTimeout))
		if err != nil && !errors.Is(err, http.ErrNotSupported) {
			return false
		}
	}
	if _, err := w.Write(b); err != nil {
		return false
	}
	return rc.Flush() == nil
}
