package api_test

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/rs/zerolog"

	"github.com/randyazmanreyes/seamless-wallet/internal/api"
	"github.com/randyazmanreyes/seamless-wallet/internal/clientip"
	"github.com/randyazmanreyes/seamless-wallet/internal/ledger"
	"github.com/randyazmanreyes/seamless-wallet/internal/ratelimit"
)

// newServer starts a router built from baseDeps changed by mutate.
func newServer(t *testing.T, mutate func(*api.Deps)) *httptest.Server {
	t.Helper()
	d := baseDeps
	mutate(&d)
	s := httptest.NewServer(api.NewRouter(d))
	t.Cleanup(s.Close)
	return s
}

func callAt(t *testing.T, s *httptest.Server, method, path, body string, header map[string]string) response {
	t.Helper()
	req, err := http.NewRequest(method, s.URL+path, strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/json")
	for k, v := range header {
		req.Header.Set(k, v)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	b, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	return response{status: resp.StatusCode, header: resp.Header, body: b}
}

func publicLedger(t *testing.T) *ledger.Service {
	t.Helper()
	svc, err := ledger.NewService(context.Background(), testPool)
	if err != nil {
		t.Fatal(err)
	}
	svc.SetLimits(ledger.Limits{MaxCredit: 100_000, MaxBalance: 1_000_000})
	return svc
}

func publicDeps(t *testing.T) func(*api.Deps) {
	svc := publicLedger(t)
	return func(d *api.Deps) {
		d.Ledger = svc
		d.Public = &api.PublicDemo{Provider: "demo-provider", ResetAtUTC: "03:00", MaxCredit: 100_000, MaxBalance: 1_000_000}
		d.Gate = &sync.RWMutex{}
	}
}

func TestPublicModeRejections(t *testing.T) {
	pub := newServer(t, publicDeps(t))
	p := newPlayer(t, 0) // created through the open server

	r := callAt(t, pub, "POST", "/api/v1/wallets", `{"player_id":"someone-new"}`, nil)
	if r.status != http.StatusForbidden || r.errorCode(t) != "disabled_in_public_demo" {
		t.Errorf("create wallet: %d %s", r.status, r.body)
	}
	r = callAt(t, pub, "POST", "/api/v1/providers/other-provider/bet", fmt.Sprintf(`{"tx_id":"%s-op","player_id":%q,"amount":1}`, p, p), nil)
	if r.status != http.StatusForbidden || r.errorCode(t) != "provider_not_allowed" {
		t.Errorf("other provider: %d %s", r.status, r.body)
	}
	r = callAt(t, pub, "POST", "/api/v1/providers/other-provider/balance", fmt.Sprintf(`{"player_id":%q}`, p), nil)
	if r.status != http.StatusForbidden {
		t.Errorf("other provider balance: %d %s", r.status, r.body)
	}

	// Per-request credit cap.
	r = callAt(t, pub, "POST", "/api/v1/wallets/"+p+"/deposit", fmt.Sprintf(`{"tx_id":"%s-big","amount":100001}`, p), nil)
	if r.status != http.StatusUnprocessableEntity || r.errorCode(t) != "credit_limit_exceeded" {
		t.Errorf("deposit over cap: %d %s", r.status, r.body)
	}
	if r := callAt(t, pub, "POST", "/api/v1/wallets/"+p+"/deposit", fmt.Sprintf(`{"tx_id":"%s-ok","amount":100000}`, p), nil); r.status != http.StatusOK {
		t.Fatalf("deposit at cap: %d %s", r.status, r.body)
	}

	// A win over the per-request cap.
	expect(t, callAt(t, pub, "POST", "/api/v1/providers/demo-provider/bet", fmt.Sprintf(`{"tx_id":"%s-b","player_id":%q,"amount":10}`, p, p), nil), http.StatusOK)
	r = callAt(t, pub, "POST", "/api/v1/providers/demo-provider/win", fmt.Sprintf(`{"tx_id":"%s-w","player_id":%q,"bet_tx_id":"%s-b","amount":100001}`, p, p, p), nil)
	if r.status != http.StatusUnprocessableEntity || r.errorCode(t) != "credit_limit_exceeded" {
		t.Errorf("win over cap: %d %s", r.status, r.body)
	}

	r = callAt(t, pub, "GET", "/api/v1/config", "", nil)
	if m := r.json(t); m["public_demo"] != true {
		t.Errorf("config: %s", r.body)
	}
	r = call(t, "GET", "/api/v1/config", "")
	if m := r.json(t); m["public_demo"] != false {
		t.Errorf("config on the open server: %s", r.body)
	}
}

func TestPublicBalanceCap(t *testing.T) {
	pub := newServer(t, publicDeps(t))
	p := newPlayer(t, 900_000) // funded through the open server
	r := callAt(t, pub, "POST", "/api/v1/wallets/"+p+"/deposit", fmt.Sprintf(`{"tx_id":"%s-d1","amount":100000}`, p), nil)
	if r.status != http.StatusOK {
		t.Fatalf("deposit up to the cap: %d %s", r.status, r.body)
	}
	r = callAt(t, pub, "POST", "/api/v1/wallets/"+p+"/deposit", fmt.Sprintf(`{"tx_id":"%s-d2","amount":1}`, p), nil)
	if r.status != http.StatusUnprocessableEntity || r.errorCode(t) != "balance_limit_exceeded" {
		t.Fatalf("deposit over the balance cap: %d %s", r.status, r.body)
	}
	// Refunds return the player's own stake and are never capped.
	expect(t, callAt(t, pub, "POST", "/api/v1/providers/demo-provider/bet", fmt.Sprintf(`{"tx_id":"%s-b","player_id":%q,"amount":500}`, p, p), nil), http.StatusOK)
	expect(t, callAt(t, pub, "POST", "/api/v1/wallets/"+p+"/deposit", fmt.Sprintf(`{"tx_id":"%s-d3","amount":500}`, p), nil), http.StatusOK)
	expect(t, callAt(t, pub, "POST", "/api/v1/providers/demo-provider/refund", fmt.Sprintf(`{"tx_id":"%s-rf","player_id":%q,"bet_tx_id":"%s-b"}`, p, p, p), nil), http.StatusOK)
}

// Exactly at the balance cap: wins up to it are paid, one unit more is
// refused; replays of accepted credits still return the original result;
// a rollback returns the stake even when that exceeds the cap.
func TestPublicCapEdges(t *testing.T) {
	pub := newServer(t, publicDeps(t))
	p := newPlayer(t, 1_000_000) // at the cap, funded through the open server
	post := func(path, body string) response {
		t.Helper()
		return callAt(t, pub, "POST", path, body, nil)
	}
	provider := "/api/v1/providers/demo-provider/"

	expect(t, post(provider+"bet", fmt.Sprintf(`{"tx_id":"%s-b1","player_id":%q,"amount":500}`, p, p)), http.StatusOK)
	win := func(tx string, amount int) response {
		return post(provider+"win", fmt.Sprintf(`{"tx_id":"%s-%s","player_id":%q,"bet_tx_id":"%s-b1","amount":%d}`, p, tx, p, p, amount))
	}
	if r := win("w1", 501); r.status != http.StatusUnprocessableEntity || r.errorCode(t) != "balance_limit_exceeded" {
		t.Fatalf("win one unit over the cap: %d %s", r.status, r.body)
	}
	paid := win("w2", 500)
	expect(t, paid, http.StatusOK)
	if got := paid.json(t)["balance"]; got != float64(1_000_000) {
		t.Fatalf("balance after a win exactly to the cap: %v", got)
	}
	replay := win("w2", 500)
	expect(t, replay, http.StatusOK)
	if replay.json(t)["transaction_id"] != paid.json(t)["transaction_id"] {
		t.Fatalf("replay at the cap: got %s, want the original %s", replay.body, paid.body)
	}

	expect(t, post(provider+"bet", fmt.Sprintf(`{"tx_id":"%s-b2","player_id":%q,"amount":700}`, p, p)), http.StatusOK)
	expect(t, post("/api/v1/wallets/"+p+"/deposit", fmt.Sprintf(`{"tx_id":"%s-d","amount":700}`, p)), http.StatusOK)
	rolledBack := post(provider+"rollback", fmt.Sprintf(`{"tx_id":"%s-rb","player_id":%q,"bet_tx_id":"%s-b2"}`, p, p, p))
	expect(t, rolledBack, http.StatusOK)
	if got := rolledBack.json(t)["balance"]; got != float64(1_000_700) {
		t.Fatalf("balance after a rollback above the cap: %v", got)
	}
}

func TestRateLimit(t *testing.T) {
	limited := newServer(t, func(d *api.Deps) {
		d.MutationLimit = ratelimit.New(0.5, 3) // 3 at once, then one every 2 s
	})
	p := newPlayer(t, 0)
	body := fmt.Sprintf(`{"player_id":%q}`, p)
	for range 3 {
		expect(t, callAt(t, limited, "POST", "/api/v1/providers/demo-provider/balance", body, nil), http.StatusOK)
	}
	r := callAt(t, limited, "POST", "/api/v1/providers/demo-provider/balance", body, nil)
	if r.status != http.StatusTooManyRequests || r.errorCode(t) != "rate_limited" {
		t.Fatalf("4th POST: %d %s", r.status, r.body)
	}
	if secs, err := strconv.Atoi(r.header.Get("Retry-After")); err != nil || secs < 1 || secs > 2 {
		t.Fatalf("Retry-After %q", r.header.Get("Retry-After"))
	}
	// GETs are not limited.
	expect(t, callAt(t, limited, "GET", "/api/v1/wallets/"+p, "", nil), http.StatusOK)
}

func TestRateLimitTrustsXFFOnlyFromProxies(t *testing.T) {
	p := newPlayer(t, 0)
	body := fmt.Sprintf(`{"player_id":%q}`, p)
	post := func(s *httptest.Server, xff string) int {
		return callAt(t, s, "POST", "/api/v1/providers/demo-provider/balance", body, map[string]string{"X-Forwarded-For": xff}).status
	}

	// No trusted proxies: X-Forwarded-For is ignored, so rotating it does
	// not escape the limit.
	direct, err := clientip.New("")
	if err != nil {
		t.Fatal(err)
	}
	untrusted := newServer(t, func(d *api.Deps) {
		d.ClientIP = direct.IP
		d.MutationLimit = ratelimit.New(0.01, 2)
	})
	statuses := []int{post(untrusted, "1.1.1.1"), post(untrusted, "2.2.2.2"), post(untrusted, "3.3.3.3")}
	if statuses[2] != http.StatusTooManyRequests {
		t.Fatalf("spoofed XFF escaped the limit: %v", statuses)
	}

	// The test client connects from 127.0.0.1: trust it as a proxy, and
	// each forwarded client gets its own bucket.
	proxied, err := clientip.New("127.0.0.1/32")
	if err != nil {
		t.Fatal(err)
	}
	trusted := newServer(t, func(d *api.Deps) {
		d.ClientIP = proxied.IP
		d.MutationLimit = ratelimit.New(0.01, 2)
	})
	for _, ip := range []string{"198.51.100.1", "198.51.100.2", "198.51.100.3"} {
		if got := post(trusted, ip); got != http.StatusOK {
			t.Fatalf("client %s: %d", ip, got)
		}
	}
	post(trusted, "198.51.100.1")
	if got := post(trusted, "198.51.100.1"); got != http.StatusTooManyRequests {
		t.Fatalf("one forwarded client over its limit: %d", got)
	}
}

func TestSimulateRateLimit(t *testing.T) {
	limited := newServer(t, func(d *api.Deps) {
		d.SimulateLimit = ratelimit.New(1.0/10, 1)
	})
	p := newPlayer(t, 10_000)
	body := fmt.Sprintf(`{"player_id":%q,"bets":5,"stake":1}`, p)
	expect(t, callAt(t, limited, "POST", "/api/v1/demo/simulate", body, nil), http.StatusOK)
	r := callAt(t, limited, "POST", "/api/v1/demo/simulate", body, nil)
	if r.status != http.StatusTooManyRequests || r.header.Get("Retry-After") == "" {
		t.Fatalf("second simulation within 10s: %d %s", r.status, r.body)
	}
}

func TestLedgerCheckIsCached(t *testing.T) {
	cached := newServer(t, func(d *api.Deps) { d.CheckCacheTTL = time.Hour })
	first := expect(t, callAt(t, cached, "GET", "/api/v1/ledger/check", "", nil), http.StatusOK).json(t)
	newPlayer(t, 1_000) // writes a transaction
	second := expect(t, callAt(t, cached, "GET", "/api/v1/ledger/check", "", nil), http.StatusOK).json(t)
	if first["checked_at"] != second["checked_at"] || first["transactions"] != second["transactions"] {
		t.Fatalf("cache not used: %v vs %v", first, second)
	}
	// Uncached server sees the new transaction.
	fresh := expect(t, call(t, "GET", "/api/v1/ledger/check", ""), http.StatusOK).json(t)
	if fresh["transactions"].(float64) <= first["transactions"].(float64) {
		t.Fatalf("uncached check is stale: %v", fresh)
	}
}

func TestResetGateHoldsRequests(t *testing.T) {
	gate := &sync.RWMutex{}
	gated := newServer(t, func(d *api.Deps) { d.Gate = gate })
	p := newPlayer(t, 0)
	gate.Lock()
	done := make(chan int)
	go func() {
		done <- callAt(t, gated, "GET", "/api/v1/wallets/"+p, "", nil).status
	}()
	select {
	case <-done:
		t.Fatal("request ran while the reset held the gate")
	case <-time.After(200 * time.Millisecond):
	}
	gate.Unlock()
	if got := <-done; got != http.StatusOK {
		t.Fatalf("after the reset: %d", got)
	}
}

// A client that trickles its request body must not hold the reset gate:
// the body is read before the gate is taken, so a reset (and everyone
// queued behind it) does not wait for a slow upload.
func TestSlowBodyDoesNotHoldResetGate(t *testing.T) {
	gate := &sync.RWMutex{}
	gated := newServer(t, func(d *api.Deps) { d.Gate = gate })
	p := newPlayer(t, 0)

	pr, pw := io.Pipe()
	req, err := http.NewRequest("POST", gated.URL+"/api/v1/providers/demo-provider/balance", pr)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/json")
	done := make(chan int, 1)
	go func() {
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			done <- -1
			return
		}
		_ = resp.Body.Close()
		done <- resp.StatusCode
	}()
	if _, err := pw.Write([]byte(`{"player_id":`)); err != nil { // headers and half a body
		t.Fatal(err)
	}
	time.Sleep(200 * time.Millisecond) // the handler chain is now waiting for the rest

	locked := make(chan struct{})
	go func() { gate.Lock(); close(locked) }()
	select {
	case <-locked:
	case <-time.After(2 * time.Second):
		_ = pw.Close()
		<-locked
		gate.Unlock()
		t.Fatal("a slow request body held the reset gate")
	}
	gate.Unlock()

	if _, err := fmt.Fprintf(pw, "%q}", p); err != nil {
		t.Fatal(err)
	}
	_ = pw.Close()
	if got := <-done; got != http.StatusOK {
		t.Fatalf("slow request after the body arrived: %d", got)
	}
}

// Moving the body read must keep the error answers: wrong content type
// 415, oversized 400, malformed 400, and the public 403s still win over
// body errors as before.
func TestBodyErrorsWithGate(t *testing.T) {
	pub := newServer(t, publicDeps(t))
	p := newPlayer(t, 0)
	path := "/api/v1/providers/demo-provider/balance"

	req, err := http.NewRequest("POST", pub.URL+path, strings.NewReader(fmt.Sprintf(`{"player_id":%q}`, p)))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "text/plain")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusUnsupportedMediaType {
		t.Errorf("wrong content type: %d", resp.StatusCode)
	}

	big := `{"player_id":"` + strings.Repeat("x", 70<<10) + `"}`
	r := callAt(t, pub, "POST", path, big, nil)
	if r.status != http.StatusBadRequest || !strings.Contains(string(r.body), "larger than 65536 bytes") {
		t.Errorf("oversized: %d %s", r.status, r.body)
	}
	r = callAt(t, pub, "POST", path, `{"player_id":`, nil)
	if r.status != http.StatusBadRequest || r.errorCode(t) != "invalid_request" {
		t.Errorf("malformed: %d %s", r.status, r.body)
	}
	r = callAt(t, pub, "POST", "/api/v1/wallets", big, nil)
	if r.status != http.StatusForbidden || r.errorCode(t) != "disabled_in_public_demo" {
		t.Errorf("oversized create wallet: %d %s", r.status, r.body)
	}
	r = callAt(t, pub, "POST", "/api/v1/providers/other-provider/bet", big, nil)
	if r.status != http.StatusForbidden || r.errorCode(t) != "provider_not_allowed" {
		t.Errorf("oversized other provider: %d %s", r.status, r.body)
	}
	expect(t, callAt(t, pub, "POST", path, fmt.Sprintf(`{"player_id":%q}`, p), nil), http.StatusOK)
}

// The site-wide POST budget is shared by every client, and it is only
// spent by requests the per-client limit let through.
func TestGlobalPostLimit(t *testing.T) {
	proxied, err := clientip.New("127.0.0.1/32")
	if err != nil {
		t.Fatal(err)
	}
	limited := newServer(t, func(d *api.Deps) {
		d.ClientIP = proxied.IP
		d.MutationLimit = ratelimit.New(0.01, 2)       // 2 per client
		d.GlobalMutationLimit = ratelimit.New(0.01, 5) // 5 in total
	})
	p := newPlayer(t, 0)
	body := fmt.Sprintf(`{"player_id":%q}`, p)
	post := func(ip string) response {
		return callAt(t, limited, "POST", "/api/v1/providers/demo-provider/balance", body, map[string]string{"X-Forwarded-For": ip})
	}

	// A noisy client is stopped by its own limit; its refused requests
	// must not drain the global budget.
	for i := range 20 {
		r := post("198.51.100.1")
		if want := http.StatusOK; i < 2 && r.status != want {
			t.Fatalf("noisy request %d: %d", i, r.status)
		}
		if i >= 2 && r.status != http.StatusTooManyRequests {
			t.Fatalf("noisy request %d: %d", i, r.status)
		}
	}
	// Three more clients fit in the remaining global budget of 3...
	for _, ip := range []string{"198.51.100.2", "198.51.100.3", "198.51.100.4"} {
		expect(t, post(ip), http.StatusOK)
	}
	// ...and then a fresh client is refused by the global limit.
	r := post("198.51.100.5")
	if r.status != http.StatusTooManyRequests || r.errorCode(t) != "rate_limited" || r.header.Get("Retry-After") == "" {
		t.Fatalf("over the global limit: %d %s %v", r.status, r.body, r.header)
	}
	// GETs are not limited.
	expect(t, callAt(t, limited, "GET", "/api/v1/wallets/"+p, "", nil), http.StatusOK)
}

// IPv6 clients are limited per /64: addresses in one /64 share a bucket.
func TestRateLimitKeysIPv6By64(t *testing.T) {
	proxied, err := clientip.New("127.0.0.1/32")
	if err != nil {
		t.Fatal(err)
	}
	limited := newServer(t, func(d *api.Deps) {
		d.ClientIP = proxied.IP
		d.MutationLimit = ratelimit.New(0.01, 2)
	})
	p := newPlayer(t, 0)
	body := fmt.Sprintf(`{"player_id":%q}`, p)
	post := func(ip string) int {
		return callAt(t, limited, "POST", "/api/v1/providers/demo-provider/balance", body, map[string]string{"X-Forwarded-For": ip}).status
	}
	got := []int{post("2001:db8:1:2::1"), post("2001:db8:1:2::2"), post("2001:db8:1:2:ffff::3")}
	if got[0] != http.StatusOK || got[1] != http.StatusOK || got[2] != http.StatusTooManyRequests {
		t.Fatalf("one /64 rotating addresses: %v", got)
	}
	if s := post("2001:db8:1:3::1"); s != http.StatusOK {
		t.Fatalf("a neighbouring /64: %d", s)
	}
	// IPv4 stays per address.
	if a, b := post("198.51.100.1"), post("198.51.100.2"); a != http.StatusOK || b != http.StatusOK {
		t.Fatalf("ipv4: %d %d", a, b)
	}
}

// Simulations are limited per client and site-wide.
func TestGlobalSimulateLimit(t *testing.T) {
	proxied, err := clientip.New("127.0.0.1/32")
	if err != nil {
		t.Fatal(err)
	}
	limited := newServer(t, func(d *api.Deps) {
		d.ClientIP = proxied.IP
		d.SimulateLimit = ratelimit.New(0.01, 1)
		d.GlobalSimulateLimit = ratelimit.New(0.01, 2)
	})
	p := newPlayer(t, 10_000)
	body := fmt.Sprintf(`{"player_id":%q,"bets":5,"stake":1}`, p)
	sim := func(ip string) response {
		return callAt(t, limited, "POST", "/api/v1/demo/simulate", body, map[string]string{"X-Forwarded-For": ip})
	}
	expect(t, sim("198.51.100.1"), http.StatusOK)
	if r := sim("198.51.100.1"); r.status != http.StatusTooManyRequests {
		t.Fatalf("same client again: %d", r.status)
	}
	expect(t, sim("198.51.100.2"), http.StatusOK) // the client refused above did not spend the global budget
	r := sim("198.51.100.3")
	if r.status != http.StatusTooManyRequests || r.errorCode(t) != "rate_limited" || r.header.Get("Retry-After") == "" {
		t.Fatalf("over the global simulate limit: %d %s", r.status, r.body)
	}
}

// In public mode a simulation reports the cached ledger check and says so
// when that check ran before the simulation; the bets themselves are still
// exact with a small in-flight cap.
func TestPublicSimulateUsesCachedCheck(t *testing.T) {
	svc := publicLedger(t)
	cache := ledger.NewCheckCache(svc, time.Hour)
	pub := newServer(t, func(d *api.Deps) {
		publicDeps(t)(d)
		d.Ledger = svc
		d.CheckCache = cache
		d.SimulateMaxInFlight = 2
	})
	cached := expect(t, callAt(t, pub, "GET", "/api/v1/ledger/check", "", nil), http.StatusOK).json(t)
	p := newPlayer(t, 30_000)
	r := expect(t, callAt(t, pub, "POST", "/api/v1/demo/simulate", fmt.Sprintf(`{"player_id":%q,"bets":500,"stake":100}`, p), nil), http.StatusOK)
	var res struct {
		Accepted        int  `json:"accepted"`
		Insufficient    int  `json:"rejected_insufficient_funds"`
		BalanceMatches  bool `json:"balance_matches"`
		LedgerBeforeRun bool `json:"ledger_before_run"`
		Ledger          struct {
			CheckedAt string `json:"checked_at"`
		} `json:"ledger"`
	}
	if err := json.Unmarshal(r.body, &res); err != nil {
		t.Fatal(err)
	}
	if res.Accepted != 300 || res.Insufficient != 200 || !res.BalanceMatches {
		t.Fatalf("simulation with an in-flight cap: %s", r.body)
	}
	if res.Ledger.CheckedAt != cached["checked_at"] || !res.LedgerBeforeRun {
		t.Fatalf("want the cached check, flagged as taken before the run: %s", r.body)
	}

	// After the cache is dropped the next run reports a fresh check.
	cache.Invalidate()
	r = expect(t, callAt(t, pub, "POST", "/api/v1/demo/simulate", fmt.Sprintf(`{"player_id":%q,"bets":5,"stake":1}`, p), nil), http.StatusOK)
	if r.json(t)["ledger_before_run"] != false {
		t.Fatalf("fresh check flagged as old: %s", r.body)
	}

	// Outside public mode the check is always fresh.
	r = expect(t, call(t, "POST", "/api/v1/demo/simulate", fmt.Sprintf(`{"player_id":%q,"bets":5,"stake":1}`, p)), http.StatusOK)
	if r.json(t)["ledger_before_run"] != false {
		t.Fatalf("open server used a cached check: %s", r.body)
	}
}

func TestCheckCacheInvalidate(t *testing.T) {
	cache := ledger.NewCheckCache(baseDeps.Ledger, time.Hour)
	cached := newServer(t, func(d *api.Deps) { d.CheckCache = cache })
	first := expect(t, callAt(t, cached, "GET", "/api/v1/ledger/check", "", nil), http.StatusOK).json(t)
	newPlayer(t, 1_000)
	if again := expect(t, callAt(t, cached, "GET", "/api/v1/ledger/check", "", nil), http.StatusOK).json(t); again["checked_at"] != first["checked_at"] {
		t.Fatalf("cache not used: %v", again)
	}
	cache.Invalidate()
	fresh := expect(t, callAt(t, cached, "GET", "/api/v1/ledger/check", "", nil), http.StatusOK).json(t)
	if fresh["transactions"].(float64) <= first["transactions"].(float64) {
		t.Fatalf("stale after Invalidate: %v vs %v", fresh, first)
	}
}

// A burst of refusals leaves one access-log line, not one per request.
func TestRefusalsAreNotLoggedPerRequest(t *testing.T) {
	var logs strings.Builder
	var mu sync.Mutex
	limited := newServer(t, func(d *api.Deps) {
		d.Logger = zerolog.New(lockedWriter{&mu, &logs})
		d.MutationLimit = ratelimit.New(0.01, 1)
	})
	p := newPlayer(t, 0)
	body := fmt.Sprintf(`{"player_id":%q}`, p)
	expect(t, callAt(t, limited, "POST", "/api/v1/providers/demo-provider/balance", body, nil), http.StatusOK)
	for range 50 {
		expect(t, callAt(t, limited, "POST", "/api/v1/providers/demo-provider/balance", body, nil), http.StatusTooManyRequests)
	}
	mu.Lock()
	defer mu.Unlock()
	if n := strings.Count(logs.String(), `"status":429`); n != 1 {
		t.Fatalf("logged %d refusals, want 1:\n%s", n, logs.String())
	}
	if n := strings.Count(logs.String(), `"status":200`); n != 1 {
		t.Fatalf("logged %d successes, want 1", n)
	}
}

// With a log budget, ordinary lines past it are counted, and the count
// is reported on the next line written.
func TestAccessLogBudget(t *testing.T) {
	var logs strings.Builder
	var mu sync.Mutex
	budgeted := newServer(t, func(d *api.Deps) {
		d.Logger = zerolog.New(lockedWriter{&mu, &logs})
		d.AccessLogLimit = ratelimit.New(0.5, 1) // one line, then one per 2 s
	})
	p := newPlayer(t, 0)
	for range 10 {
		expect(t, callAt(t, budgeted, "GET", "/api/v1/wallets/"+p, "", nil), http.StatusOK)
	}
	time.Sleep(2100 * time.Millisecond)
	expect(t, callAt(t, budgeted, "GET", "/api/v1/wallets/"+p, "", nil), http.StatusOK)
	mu.Lock()
	defer mu.Unlock()
	lines := strings.Split(strings.TrimSpace(logs.String()), "\n")
	if len(lines) != 2 {
		t.Fatalf("logged %d lines, want 2:\n%s", len(lines), logs.String())
	}
	if strings.Contains(lines[0], "over_budget_not_logged") || !strings.Contains(lines[1], `"over_budget_not_logged":9`) {
		t.Fatalf("want the 9 skipped lines reported on the second line:\n%s", logs.String())
	}
}

// Real server errors (the client is still waiting) are logged in full,
// budget or not: the abort handling must not hide them.
func TestServerErrorsAreStillLogged(t *testing.T) {
	ctx := context.Background()
	broken, err := pgxpool.NewWithConfig(ctx, testPool.Config().Copy())
	if err != nil {
		t.Fatal(err)
	}
	svc, err := ledger.NewService(ctx, broken)
	if err != nil {
		t.Fatal(err)
	}
	broken.Close() // every query now fails
	var logs strings.Builder
	var mu sync.Mutex
	s := newServer(t, func(d *api.Deps) {
		d.Ledger = svc
		d.Logger = zerolog.New(lockedWriter{&mu, &logs})
		d.AccessLogLimit = ratelimit.New(0.01, 1)
	})
	for range 3 {
		expect(t, callAt(t, s, "GET", "/api/v1/wallets", "", nil), http.StatusInternalServerError)
	}
	mu.Lock()
	defer mu.Unlock()
	if n := strings.Count(logs.String(), `"message":"request failed"`); n != 3 {
		t.Fatalf("logged %d error lines for 3 server errors:\n%s", n, logs.String())
	}
	if n := strings.Count(logs.String(), `"status":500`); n != 3 {
		t.Fatalf("logged %d 500 access lines for 3 server errors:\n%s", n, logs.String())
	}
}

type lockedWriter struct {
	mu *sync.Mutex
	w  io.Writer
}

func (l lockedWriter) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.w.Write(p)
}
