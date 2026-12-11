package feed

import (
	"bufio"
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestFrameSplitsLines(t *testing.T) {
	got := string(frame([]byte("a\nb")))
	want := "event: transaction\ndata: a\ndata: b\n\n"
	if got != want {
		t.Fatalf("got %q, want %q", got, want)
	}
}

func TestBroadcastNeverBlocksOnSlowClient(t *testing.T) {
	h := NewHub()
	_, unsubscribe := h.subscribe() // never reads
	defer unsubscribe()

	done := make(chan struct{})
	go func() {
		for range 1_000 {
			h.Broadcast([]byte("x"))
		}
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("Broadcast blocked on a slow client")
	}
}

func TestServeHTTPStreamsAndStopsOnClose(t *testing.T) {
	h := NewHub()
	srv := httptest.NewServer(h)
	defer srv.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, srv.URL, nil)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()

	r := bufio.NewReader(resp.Body)
	if line, err := r.ReadString('\n'); err != nil || !strings.HasPrefix(line, ": connected") {
		t.Fatalf("first line %q, err %v", line, err)
	}
	h.Broadcast([]byte(`{"tx_id":"t1"}`))
	var got []string
	for len(got) < 2 {
		line, err := r.ReadString('\n')
		if err != nil {
			t.Fatal(err)
		}
		if line = strings.TrimSpace(line); line != "" {
			got = append(got, line)
		}
	}
	if got[0] != "event: transaction" || got[1] != `data: {"tx_id":"t1"}` {
		t.Fatalf("got %q", got)
	}

	h.Close()
	if _, err := r.ReadString('\n'); err == nil {
		// The blank line after the event may still be buffered; the next
		// read must then hit EOF.
		if _, err := r.ReadString('\n'); err == nil {
			t.Fatal("stream still open after Close")
		}
	}
}

// The production server sets ReadTimeout; the stream must outlive it.
func TestStreamOutlivesServerReadTimeout(t *testing.T) {
	h := NewHub()
	defer h.Close()
	const readTimeout = 300 * time.Millisecond
	srv := httptest.NewUnstartedServer(h)
	srv.Config.ReadTimeout = readTimeout
	srv.Start()
	defer srv.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, srv.URL, nil)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	r := bufio.NewReader(resp.Body)
	if _, err := r.ReadString('\n'); err != nil {
		t.Fatal(err)
	}

	time.Sleep(3 * readTimeout)
	h.Broadcast([]byte(`{"tx_id":"after-timeout"}`))

	for {
		line, err := r.ReadString('\n')
		if err != nil {
			t.Fatalf("stream closed after the server's ReadTimeout: %v", err)
		}
		if strings.Contains(line, "after-timeout") {
			return
		}
	}
}

func TestSlowClientIsToldToResync(t *testing.T) {
	h := NewHub()
	c, unsubscribe := h.subscribe()
	defer unsubscribe()
	for range clientBuffer + 10 { // overflow the client's buffer
		h.Broadcast([]byte(`{"tx_id":"old"}`))
	}

	ctx, cancel := context.WithCancel(context.Background())
	req := httptest.NewRequest(http.MethodGet, "/", nil).WithContext(ctx)
	rec := httptest.NewRecorder()
	done := make(chan struct{})
	go func() { defer close(done); h.stream(rec, req, c) }()
	time.Sleep(200 * time.Millisecond)
	cancel()
	<-done

	out := rec.Body.String()
	_, after, found := strings.Cut(out, "event: resync\n")
	if !found {
		t.Fatalf("no resync event in %q", out)
	}
	if strings.Contains(after, "event: transaction") {
		t.Fatal("stale events were sent after the resync")
	}
}
