package api_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/rs/zerolog"

	"github.com/randyazmanreyes/seamless-wallet/internal/api"
	"github.com/randyazmanreyes/seamless-wallet/internal/ratelimit"
)

// A client that gives up mid-request (closes the connection, or resets an
// HTTP/2 stream through Caddy) cancels the request context. GETs are not
// rate limited, so such requests must not be able to write log lines past
// the access-log budget: otherwise a single client can rotate the
// "demo reset" lines out of the size-capped log in minutes.
func TestAbortedRequestsStayWithinLogBudget(t *testing.T) {
	var logs strings.Builder
	var mu sync.Mutex
	d := baseDeps
	publicDeps(t)(&d)
	d.Logger = zerolog.New(lockedWriter{&mu, &logs})
	d.AccessLogLimit = ratelimit.New(0.5, 1) // one line, then one per 2 s
	router := api.NewRouter(d)

	ctx, cancel := context.WithCancel(context.Background())
	cancel() // the client is already gone when the handler queries the database
	const aborted = 50
	for range aborted {
		req := httptest.NewRequest(http.MethodGet, "/api/v1/wallets", nil).WithContext(ctx)
		router.ServeHTTP(httptest.NewRecorder(), req)
	}

	mu.Lock()
	defer mu.Unlock()
	out := strings.TrimSpace(logs.String())
	lines := 0
	if out != "" {
		lines = len(strings.Split(out, "\n"))
	}
	if lines > 1 {
		t.Fatalf("%d aborted GETs wrote %d log lines; the budget allows 1. First lines:\n%s",
			aborted, lines, firstLines(out, 4))
	}
}

func firstLines(s string, n int) string {
	parts := strings.SplitN(s, "\n", n+1)
	if len(parts) > n {
		parts = parts[:n]
	}
	return strings.Join(parts, "\n")
}
