package feed

import (
	"bufio"
	"context"
	"io"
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
	_, unsubscribe, _ := h.subscribe("") // never reads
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
		if line = strings.TrimSpace(line); line != "" && !strings.HasPrefix(line, "retry:") {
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
	c, unsubscribe, _ := h.subscribe("")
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

func openStream(t *testing.T, ctx context.Context, url string) *http.Response {
	t.Helper()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	return resp
}

func waitClients(t *testing.T, h *Hub, want int) {
	t.Helper()
	for deadline := time.Now().Add(5 * time.Second); h.Clients() != want; time.Sleep(10 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("clients = %d, want %d", h.Clients(), want)
		}
	}
}

func TestStreamCaps(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	h := NewHub()
	h.SetLimits(Limits{MaxClients: 3, MaxPerKey: 2, ClientKey: func(r *http.Request) string {
		return r.Header.Get("X-Test-Client")
	}})
	srv := httptest.NewServer(h)
	defer srv.Close()
	defer h.Close() // ends the open streams so srv.Close can return

	// open starts a stream and returns its status, Retry-After and, for a
	// refusal, the first line of the body. Accepted streams stay open.
	open := func(client string) (status int, retryAfter, body string) {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, srv.URL, nil)
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("X-Test-Client", client)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		if resp.StatusCode == http.StatusOK {
			t.Cleanup(func() { _ = resp.Body.Close() })
			return resp.StatusCode, "", ""
		}
		defer func() { _ = resp.Body.Close() }()
		line, _ := bufio.NewReader(resp.Body).ReadString('\n')
		return resp.StatusCode, resp.Header.Get("Retry-After"), line
	}

	for range 2 {
		if s, _, _ := open("a"); s != http.StatusOK {
			t.Fatalf("a: %d", s)
		}
	}
	s, retry, body := open("a")
	if s != http.StatusServiceUnavailable || retry == "" {
		t.Fatalf("third stream for one client: %d", s)
	}
	if !strings.Contains(body, `"too_many_streams"`) {
		t.Fatalf("body %q", body)
	}
	if s, _, _ := open("b"); s != http.StatusOK {
		t.Fatalf("b: %d", s)
	}
	if s, _, _ := open("c"); s != http.StatusServiceUnavailable {
		t.Fatalf("over the global cap: %d", s)
	}
	waitClients(t, h, 3)
}

func TestStreamLifetime(t *testing.T) {
	h := NewHub()
	defer h.Close()
	h.SetLimits(Limits{MaxLifetime: 300 * time.Millisecond})
	srv := httptest.NewServer(h)
	defer srv.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	resp := openStream(t, ctx, srv.URL)
	defer func() { _ = resp.Body.Close() }()
	start := time.Now()
	if _, err := io.ReadAll(resp.Body); err != nil {
		t.Fatalf("stream did not end cleanly: %v", err)
	}
	if took := time.Since(start); took < 250*time.Millisecond || took > 3*time.Second {
		t.Fatalf("stream lasted %v, want about 300ms", took)
	}
	waitClients(t, h, 0)
}

// A client that stops reading must not hold its stream forever.
func TestStuckClientIsDropped(t *testing.T) {
	h := NewHub()
	defer h.Close()
	h.SetLimits(Limits{WriteTimeout: 200 * time.Millisecond})
	srv := httptest.NewServer(h)
	defer srv.Close()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	resp := openStream(t, ctx, srv.URL) // never read
	defer func() { _ = resp.Body.Close() }()
	waitClients(t, h, 1)

	big := []byte(strings.Repeat("x", 64<<10))
	deadline := time.Now().Add(20 * time.Second)
	for h.Clients() > 0 {
		if time.Now().After(deadline) {
			t.Fatal("stuck client still connected")
		}
		h.Broadcast(big)
		time.Sleep(time.Millisecond)
	}
}
