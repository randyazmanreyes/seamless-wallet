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

// Hub broadcasts messages to every connected SSE client.
type Hub struct {
	mu      sync.Mutex
	clients map[*client]struct{}
	done    chan struct{}
	closed  bool
}

type client struct {
	msgs chan []byte
	// resync is signalled when the client missed messages.
	resync chan struct{}
}

// NewHub returns an empty hub.
func NewHub() *Hub {
	return &Hub{clients: make(map[*client]struct{}), done: make(chan struct{})}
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

func (h *Hub) subscribe() (*client, func()) {
	c := &client{msgs: make(chan []byte, clientBuffer), resync: make(chan struct{}, 1)}
	h.mu.Lock()
	h.clients[c] = struct{}{}
	h.mu.Unlock()
	return c, func() {
		h.mu.Lock()
		delete(h.clients, c)
		h.mu.Unlock()
	}
}

// ServeHTTP streams events until the client disconnects.
func (h *Hub) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	c, unsubscribe := h.subscribe()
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

	if !write(w, rc, []byte(": connected\n\n")) {
		return
	}
	heartbeat := time.NewTicker(heartbeatInterval)
	defer heartbeat.Stop()

	for {
		select {
		case <-r.Context().Done():
			return
		case <-h.done:
			return
		case <-heartbeat.C:
			if !write(w, rc, []byte(": ping\n\n")) {
				return
			}
		case <-c.resync:
			// Drop what is still queued: the client refetches current state,
			// and older events would only move its view backwards.
			drain(c.msgs)
			if !write(w, rc, []byte("event: resync\ndata: {}\n\n")) {
				return
			}
		case msg := <-c.msgs:
			if !write(w, rc, frame(msg)) {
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

// write reports whether the client is still there.
func write(w http.ResponseWriter, rc *http.ResponseController, b []byte) bool {
	if _, err := w.Write(b); err != nil {
		return false
	}
	return rc.Flush() == nil
}
