package api_test

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/rs/zerolog"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	"github.com/randyazmanreyes/seamless-wallet/internal/api"
	"github.com/randyazmanreyes/seamless-wallet/internal/feed"
	"github.com/randyazmanreyes/seamless-wallet/internal/ledger"
	"github.com/randyazmanreyes/seamless-wallet/internal/outbox"
	"github.com/randyazmanreyes/seamless-wallet/internal/testenv"
	"github.com/randyazmanreyes/seamless-wallet/web"
)

var (
	srv      *httptest.Server
	baseDeps api.Deps // what srv was built from; other tests derive variants
	testPool *pgxpool.Pool
	spans    = tracetest.NewSpanRecorder()
	seq      atomic.Int64
)

func TestMain(m *testing.M) {
	os.Exit(run(m))
}

func run(m *testing.M) int {
	// Installed before anything creates a tracer, like main does.
	otel.SetTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(spans)))
	otel.SetTextMapPropagator(propagation.TraceContext{})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	fail := func(err error) int { fmt.Fprintln(os.Stderr, err); return 1 }

	pool, stopPG, err := testenv.Postgres(ctx)
	if err != nil {
		return fail(err)
	}
	defer stopPG()
	ns, stopNATS, err := testenv.StartNATS(ctx)
	if err != nil {
		return fail(err)
	}
	defer stopNATS()

	svc, err := ledger.NewService(ctx, pool)
	if err != nil {
		return fail(err)
	}
	nc, err := nats.Connect(ns.URL)
	if err != nil {
		return fail(err)
	}
	defer nc.Close()
	js, err := jetstream.New(nc)
	if err != nil {
		return fail(err)
	}
	hub := feed.NewHub()
	if _, err := nc.Subscribe(ledger.SubjectPrefix+">", func(m *nats.Msg) { hub.Broadcast(m.Data) }); err != nil {
		return fail(err)
	}
	relay := outbox.NewRelay(pool, outbox.NewJetStreamPublisher(js), zerolog.Nop())
	relay.Interval = 20 * time.Millisecond
	go relay.Run(ctx)

	testPool = pool
	baseDeps = api.Deps{
		Ledger: svc,
		Events: hub,
		Static: web.FS,
		Logger: zerolog.Nop(),
		Ready: func(ctx context.Context) (map[string]string, error) {
			return map[string]string{"postgres": "ok"}, pool.Ping(ctx)
		},
	}
	srv = httptest.NewServer(api.NewRouter(baseDeps))
	defer srv.Close()
	defer hub.Close()
	return m.Run()
}

type response struct {
	status int
	header http.Header
	body   []byte
}

func (r response) json(t *testing.T) map[string]any {
	t.Helper()
	var m map[string]any
	if err := json.Unmarshal(r.body, &m); err != nil {
		t.Fatalf("decode %q: %v", r.body, err)
	}
	return m
}

func (r response) errorCode(t *testing.T) string {
	t.Helper()
	e, _ := r.json(t)["error"].(map[string]any)
	code, _ := e["code"].(string)
	return code
}

func call(t *testing.T, method, path, body string) response {
	t.Helper()
	req, err := http.NewRequest(method, srv.URL+path, strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/json")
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

func expect(t *testing.T, r response, status int) response {
	t.Helper()
	if r.status != status {
		t.Fatalf("want %d, got %d: %s", status, r.status, r.body)
	}
	return r
}

func newPlayer(t *testing.T, funds int64) string {
	t.Helper()
	p := fmt.Sprintf("api-player-%d", seq.Add(1))
	expect(t, call(t, "POST", "/api/v1/wallets", fmt.Sprintf(`{"player_id":%q}`, p)), http.StatusCreated)
	if funds > 0 {
		expect(t, call(t, "POST", "/api/v1/wallets/"+p+"/deposit", fmt.Sprintf(`{"tx_id":"%s-fund","amount":%d}`, p, funds)), http.StatusOK)
	}
	return p
}

func TestHealthAndReady(t *testing.T) {
	expect(t, call(t, "GET", "/healthz", ""), http.StatusOK)
	r := expect(t, call(t, "GET", "/readyz", ""), http.StatusOK)
	if r.json(t)["status"] != "ready" {
		t.Fatalf("readyz: %s", r.body)
	}
}

func TestDashboardIsServed(t *testing.T) {
	r := expect(t, call(t, "GET", "/", ""), http.StatusOK)
	if !bytes.Contains(r.body, []byte("Simulate 500 concurrent bets")) {
		t.Fatal("dashboard page missing the simulate button")
	}
}

func TestProviderFlowOverHTTP(t *testing.T) {
	p := newPlayer(t, 10_000)
	prov := "/api/v1/providers/demo-provider"

	r := expect(t, call(t, "POST", prov+"/balance", fmt.Sprintf(`{"player_id":%q}`, p)), http.StatusOK)
	if r.json(t)["balance"] != float64(10_000) {
		t.Fatalf("balance: %s", r.body)
	}

	betBody := fmt.Sprintf(`{"tx_id":"%s-b1","player_id":%q,"round_id":"r1","amount":2500}`, p, p)
	first := expect(t, call(t, "POST", prov+"/bet", betBody), http.StatusOK)
	if first.json(t)["balance"] != float64(7_500) {
		t.Fatalf("bet: %s", first.body)
	}

	// Same callback again: identical body, flagged as a replay, no second debit.
	replay := expect(t, call(t, "POST", prov+"/bet", betBody), http.StatusOK)
	if !bytes.Equal(first.body, replay.body) || replay.header.Get("Idempotent-Replayed") != "true" {
		t.Fatalf("replay differs: %s vs %s (header %q)", first.body, replay.body, replay.header.Get("Idempotent-Replayed"))
	}

	// Same id, different payload.
	conflict := call(t, "POST", prov+"/bet", fmt.Sprintf(`{"tx_id":"%s-b1","player_id":%q,"round_id":"r1","amount":2501}`, p, p))
	if expect(t, conflict, http.StatusConflict).errorCode(t) != "idempotency_conflict" {
		t.Fatalf("conflict: %s", conflict.body)
	}

	win := expect(t, call(t, "POST", prov+"/win", fmt.Sprintf(`{"tx_id":"%s-w1","player_id":%q,"round_id":"r1","bet_tx_id":"%s-b1","amount":5000}`, p, p, p)), http.StatusOK)
	if win.json(t)["balance"] != float64(12_500) {
		t.Fatalf("win: %s", win.body)
	}

	r = expect(t, call(t, "GET", "/api/v1/wallets/"+p, ""), http.StatusOK)
	if r.json(t)["balance"] != float64(12_500) {
		t.Fatalf("wallet: %s", r.body)
	}
}

func TestErrorMapping(t *testing.T) {
	p := newPlayer(t, 100)
	prov := "/api/v1/providers/demo-provider"
	tests := []struct {
		name, path, body string
		status           int
		code             string
	}{
		{"insufficient funds", prov + "/bet", fmt.Sprintf(`{"tx_id":"%s-big","player_id":%q,"amount":101}`, p, p), 422, "insufficient_funds"},
		{"unknown bet", prov + "/win", fmt.Sprintf(`{"tx_id":"%s-w","player_id":%q,"bet_tx_id":"nope","amount":1}`, p, p), 404, "unknown_bet"},
		{"unknown player", prov + "/bet", `{"tx_id":"x1","player_id":"ghost","amount":1}`, 404, "unknown_player"},
		{"float amount", prov + "/bet", fmt.Sprintf(`{"tx_id":"%s-f","player_id":%q,"amount":1.5}`, p, p), 400, "invalid_request"},
		{"string amount", prov + "/bet", fmt.Sprintf(`{"tx_id":"%s-s","player_id":%q,"amount":"10"}`, p, p), 400, "invalid_request"},
		{"negative amount", prov + "/bet", fmt.Sprintf(`{"tx_id":"%s-n","player_id":%q,"amount":-1}`, p, p), 400, "invalid_request"},
		{"unknown field", prov + "/bet", fmt.Sprintf(`{"tx_id":"%s-u","player_id":%q,"amount":1,"bonus":true}`, p, p), 400, "invalid_request"},
		{"two objects", prov + "/bet", `{"tx_id":"a","player_id":"b","amount":1}{}`, 400, "invalid_request"},
		{"malformed json", prov + "/bet", `{"tx_id":`, 400, "invalid_request"},
		{"reserved provider", "/api/v1/providers/cashier/bet", fmt.Sprintf(`{"tx_id":"%s-c","player_id":%q,"amount":1}`, p, p), 400, "invalid_request"},
		{"bad provider name", "/api/v1/providers/Bad_Name/bet", fmt.Sprintf(`{"tx_id":"%s-c","player_id":%q,"amount":1}`, p, p), 400, "invalid_request"},
		{"duplicate wallet", "/api/v1/wallets", fmt.Sprintf(`{"player_id":%q}`, p), 409, "player_exists"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			r := call(t, "POST", tc.path, tc.body)
			if r.status != tc.status || r.errorCode(t) != tc.code {
				t.Fatalf("want %d %s, got %d %s", tc.status, tc.code, r.status, r.body)
			}
		})
	}
}

func TestRollbackRulesOverHTTP(t *testing.T) {
	p := newPlayer(t, 1_000)
	prov := "/api/v1/providers/demo-provider"
	expect(t, call(t, "POST", prov+"/bet", fmt.Sprintf(`{"tx_id":"%s-b","player_id":%q,"amount":400}`, p, p)), http.StatusOK)
	rb := expect(t, call(t, "POST", prov+"/rollback", fmt.Sprintf(`{"tx_id":"%s-rb","player_id":%q,"bet_tx_id":"%s-b"}`, p, p, p)), http.StatusOK)
	if rb.json(t)["balance"] != float64(1_000) {
		t.Fatalf("rollback: %s", rb.body)
	}
	late := call(t, "POST", prov+"/win", fmt.Sprintf(`{"tx_id":"%s-w","player_id":%q,"bet_tx_id":"%s-b","amount":900}`, p, p, p))
	if expect(t, late, http.StatusConflict).errorCode(t) != "bet_rolled_back" {
		t.Fatalf("late win: %s", late.body)
	}
}

func TestEventStreamDeliversCommittedTransactions(t *testing.T) {
	p := newPlayer(t, 1_000)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	req, err := http.NewRequestWithContext(ctx, "GET", srv.URL+"/api/v1/events", nil)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	if ct := resp.Header.Get("Content-Type"); ct != "text/event-stream" {
		t.Fatalf("content type %q", ct)
	}

	txID := p + "-sse"
	expect(t, call(t, "POST", "/api/v1/providers/demo-provider/bet", fmt.Sprintf(`{"tx_id":%q,"player_id":%q,"amount":10}`, txID, p)), http.StatusOK)

	sc := bufio.NewScanner(resp.Body)
	for sc.Scan() {
		data, ok := strings.CutPrefix(sc.Text(), "data: ")
		if !ok {
			continue
		}
		var ev ledger.Event
		if err := json.Unmarshal([]byte(data), &ev); err != nil {
			t.Fatalf("bad event %q: %v", data, err)
		}
		if ev.TxID == txID {
			if ev.Kind != ledger.KindBet || ev.Balance != 990 || ev.Provider != "demo-provider" {
				t.Fatalf("event: %+v", ev)
			}
			return
		}
	}
	t.Fatalf("stream ended before the event arrived: %v", sc.Err())
}

func TestSimulateEndpoint(t *testing.T) {
	p := newPlayer(t, 30_000)
	r := expect(t, call(t, "POST", "/api/v1/demo/simulate", fmt.Sprintf(`{"player_id":%q,"bets":500,"stake":100}`, p)), http.StatusOK)
	var res struct {
		Accepted       int   `json:"accepted"`
		Insufficient   int   `json:"rejected_insufficient_funds"`
		Failed         int   `json:"failed"`
		EndBalance     int64 `json:"end_balance"`
		BalanceMatches bool  `json:"balance_matches"`
		Ledger         struct {
			Balanced bool `json:"balanced"`
		} `json:"ledger"`
	}
	if err := json.Unmarshal(r.body, &res); err != nil {
		t.Fatal(err)
	}
	if res.Accepted != 300 || res.Insufficient != 200 || res.Failed != 0 || res.EndBalance != 0 || !res.BalanceMatches || !res.Ledger.Balanced {
		t.Fatalf("simulation: %s", r.body)
	}

	over := call(t, "POST", "/api/v1/demo/simulate", fmt.Sprintf(`{"player_id":%q,"bets":501}`, p))
	if expect(t, over, http.StatusBadRequest).errorCode(t) != "invalid_request" {
		t.Fatalf("cap: %s", over.body)
	}
}

func TestLedgerCheckEndpoint(t *testing.T) {
	r := expect(t, call(t, "GET", "/api/v1/ledger/check", ""), http.StatusOK)
	if r.json(t)["balanced"] != true {
		t.Fatalf("check: %s", r.body)
	}
}

func TestSpansPerRequestAndPerDBTransaction(t *testing.T) {
	p := newPlayer(t, 1_000)
	r := expect(t, call(t, "POST", "/api/v1/providers/demo-provider/bet", fmt.Sprintf(`{"tx_id":"%s-traced","player_id":%q,"amount":5}`, p, p)), http.StatusOK)
	traceID := r.header.Get("Trace-Id")
	if traceID == "" {
		t.Fatal("no Trace-Id header")
	}

	// The request span ends just after the response is written.
	var server, dbtx sdktrace.ReadOnlySpan
	for deadline := time.Now().Add(2 * time.Second); server == nil && time.Now().Before(deadline); time.Sleep(20 * time.Millisecond) {
		for _, s := range spans.Ended() {
			if s.SpanContext().TraceID().String() != traceID {
				continue
			}
			switch s.Name() {
			case "POST /api/v1/providers/{provider}/bet":
				server = s
			case "db.tx bet":
				dbtx = s
			}
		}
	}
	if server == nil || dbtx == nil {
		t.Fatalf("missing spans for trace %s: server=%v db=%v", traceID, server != nil, dbtx != nil)
	}
	if dbtx.Parent().SpanID() != server.SpanContext().SpanID() {
		t.Fatal("db transaction span is not a child of the request span")
	}
}

func TestConcurrentSimulations(t *testing.T) {
	p := newPlayer(t, 1_000_000)
	body := fmt.Sprintf(`{"player_id":%q,"bets":500,"stake":100}`, p)

	results := make([]response, 2)
	start := make(chan struct{})
	done := make(chan int)
	for i := range results {
		go func() {
			<-start
			results[i] = call(t, "POST", "/api/v1/demo/simulate", body)
			done <- i
		}()
	}
	close(start)
	<-done
	<-done

	statuses := map[int]int{}
	for _, r := range results {
		statuses[r.status]++
		switch r.status {
		case http.StatusOK:
			if r.json(t)["balance_matches"] != true {
				t.Errorf("simulation reported a false mismatch: %s", r.body)
			}
		case http.StatusTooManyRequests:
			if r.errorCode(t) != "simulation_in_progress" {
				t.Errorf("429 body: %s", r.body)
			}
		default:
			t.Errorf("unexpected status %d: %s", r.status, r.body)
		}
	}
	if statuses[http.StatusOK] != 1 || statuses[http.StatusTooManyRequests] != 1 {
		t.Fatalf("want one 200 and one 429, got %v", statuses)
	}
}

func TestRollbackBeforeBetOverHTTP(t *testing.T) {
	p := newPlayer(t, 1_000)
	prov := "/api/v1/providers/demo-provider"
	rb := fmt.Sprintf(`{"tx_id":"%s-rb","player_id":%q,"bet_tx_id":"%s-late"}`, p, p, p)
	first := expect(t, call(t, "POST", prov+"/rollback", rb), http.StatusOK)
	if m := first.json(t); m["amount"] != float64(0) || m["balance"] != float64(1_000) || m["transaction_id"] != nil {
		t.Fatalf("rollback of unseen bet: %s", first.body)
	}
	retry := expect(t, call(t, "POST", prov+"/rollback", rb), http.StatusOK)
	if !bytes.Equal(first.body, retry.body) || retry.header.Get("Idempotent-Replayed") != "true" {
		t.Fatalf("rollback retry: %s", retry.body)
	}
	betBody := fmt.Sprintf(`{"tx_id":"%s-late","player_id":%q,"amount":400}`, p, p)
	for range 2 { // the late bet and its retry
		late := call(t, "POST", prov+"/bet", betBody)
		if expect(t, late, http.StatusConflict).errorCode(t) != "bet_rolled_back" {
			t.Fatalf("late bet: %s", late.body)
		}
	}
	if r := expect(t, call(t, "GET", "/api/v1/wallets/"+p, ""), http.StatusOK); r.json(t)["balance"] != float64(1_000) {
		t.Fatalf("balance: %s", r.body)
	}
}

func TestHTTPEdgeCases(t *testing.T) {
	p := newPlayer(t, 100)

	r := call(t, "GET", "/api/v1/nope", "")
	if r.status != http.StatusNotFound || r.errorCode(t) != "not_found" {
		t.Errorf("404: %d %s", r.status, r.body)
	}
	r = call(t, "GET", "/no-such-page", "")
	if r.status != http.StatusNotFound || r.errorCode(t) != "not_found" {
		t.Errorf("404 outside api: %d %s", r.status, r.body)
	}
	r = call(t, "DELETE", "/api/v1/wallets", "")
	if r.status != http.StatusMethodNotAllowed || r.errorCode(t) != "method_not_allowed" {
		t.Errorf("405: %d %s", r.status, r.body)
	}

	req, err := http.NewRequest("POST", srv.URL+"/api/v1/providers/demo-provider/bet",
		strings.NewReader(fmt.Sprintf(`{"tx_id":"%s-ct","player_id":%q,"amount":1}`, p, p)))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "text/plain")
	req.Header.Set("X-Request-Id", strings.Repeat("x", 65)+"<script>")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusUnsupportedMediaType {
		t.Errorf("415: got %d", resp.StatusCode)
	}
	if id := resp.Header.Get("X-Request-Id"); len(id) == 0 || len(id) > 64 || strings.Contains(id, "x") {
		t.Errorf("unsafe request id was not replaced: %q", id)
	}

	r = call(t, "POST", "/api/v1/providers/demo-provider/bet", fmt.Sprintf(`{"tx_id":"%s-dup","player_id":%q,"amount":1,"amount":100}`, p, p))
	if r.status != http.StatusBadRequest || !strings.Contains(string(r.body), `duplicate field \"amount\"`) {
		t.Errorf("duplicate key: %d %s", r.status, r.body)
	}
	r = call(t, "POST", "/api/v1/providers/demo-provider/bet", fmt.Sprintf(`{"tx_id":"%s-f","player_id":%q,"amount":1.5}`, p, p))
	if strings.Contains(string(r.body), "int64") || strings.Contains(string(r.body), "Go ") {
		t.Errorf("error leaks Go types: %s", r.body)
	}

	r = call(t, "POST", "/api/v1/demo/simulate", fmt.Sprintf(`{"player_id":%q,"bets":10}`, p))
	if r.status != http.StatusBadRequest || !strings.Contains(string(r.body), "stake") {
		t.Errorf("missing stake: %d %s", r.status, r.body)
	}
	r = call(t, "POST", "/api/v1/demo/simulate", fmt.Sprintf(`{"player_id":%q,"bets":10,"stake":0}`, p))
	if r.status != http.StatusBadRequest || !strings.Contains(string(r.body), "stake must be") {
		t.Errorf("zero stake: %d %s", r.status, r.body)
	}
}

func TestWalletSearch(t *testing.T) {
	newPlayer(t, 0)
	target := newPlayer(t, 0)
	r := expect(t, call(t, "GET", "/api/v1/wallets?q="+target, ""), http.StatusOK)
	var body struct {
		Wallets []ledger.Wallet `json:"wallets"`
		Total   int64           `json:"total"`
	}
	if err := json.Unmarshal(r.body, &body); err != nil {
		t.Fatal(err)
	}
	if body.Total != 1 || len(body.Wallets) != 1 || body.Wallets[0].PlayerID != target {
		t.Fatalf("search: %s", r.body)
	}
	r = expect(t, call(t, "GET", "/api/v1/wallets?limit=1", ""), http.StatusOK)
	if err := json.Unmarshal(r.body, &body); err != nil {
		t.Fatal(err)
	}
	if len(body.Wallets) != 1 || body.Total < 2 || body.Wallets[0].PlayerID != target {
		t.Fatalf("newest first with limit: %s", r.body)
	}
	expect(t, call(t, "GET", "/api/v1/wallets?limit=1000", ""), http.StatusBadRequest)
}

func TestFieldNamesAreExactAndUnique(t *testing.T) {
	p := newPlayer(t, 10_000)
	bet := "/api/v1/providers/demo-provider/bet"
	for name, body := range map[string]string{
		"AMOUNT overrides amount": fmt.Sprintf(`{"tx_id":"%s-c1","player_id":%q,"amount":1,"AMOUNT":7777}`, p, p),
		"TX_ID overrides tx_id":   fmt.Sprintf(`{"tx_id":"%s-c2","player_id":%q,"amount":1,"TX_ID":"%s-c3"}`, p, p, p),
		"Amount alone":            fmt.Sprintf(`{"tx_id":"%s-c4","player_id":%q,"Amount":1}`, p, p),
		"Player_Id alone":         fmt.Sprintf(`{"tx_id":"%s-c5","Player_Id":%q,"amount":1}`, p, p),
	} {
		t.Run(name, func(t *testing.T) {
			r := call(t, "POST", bet, body)
			if r.status != http.StatusBadRequest || r.errorCode(t) != "invalid_request" {
				t.Fatalf("want 400 invalid_request, got %d %s", r.status, r.body)
			}
		})
	}
	if r := expect(t, call(t, "GET", "/api/v1/wallets/"+p, ""), http.StatusOK); r.json(t)["balance"] != float64(10_000) {
		t.Fatalf("money moved: %s", r.body)
	}
}

func TestBadTextInputsAre400(t *testing.T) {
	tests := []struct{ name, method, path, body string }{
		{"q with NUL", "GET", "/api/v1/wallets?q=%00", ""},
		{"q with invalid UTF-8", "GET", "/api/v1/wallets?q=%ff", ""},
		{"wallet path with NUL", "GET", "/api/v1/wallets/%00", ""},
		{"wallet path with invalid UTF-8", "GET", "/api/v1/wallets/%ff", ""},
		{"balance with NUL player", "POST", "/api/v1/providers/demo-provider/balance", `{"player_id":"a\u0000b"}`},
		{"simulate with NUL player", "POST", "/api/v1/demo/simulate", `{"player_id":"a\u0000b","bets":1,"stake":1}`},
		{"bet with NUL tx id", "POST", "/api/v1/providers/demo-provider/bet", `{"tx_id":"a\u0000b","player_id":"x","amount":1}`},
		{"bet with NUL round id", "POST", "/api/v1/providers/demo-provider/bet", `{"tx_id":"ok-nul-round","player_id":"x","round_id":"r\u0000","amount":1}`},
		{"provider with NUL", "POST", "/api/v1/providers/demo%00/bet", `{"tx_id":"ok-nul-prov","player_id":"x","amount":1}`},
		{"deposit to NUL player", "POST", "/api/v1/wallets/%00/deposit", `{"tx_id":"ok-nul-dep","amount":1}`},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			r := call(t, tc.method, tc.path, tc.body)
			if r.status != http.StatusBadRequest {
				t.Fatalf("want 400, got %d %s", r.status, r.body)
			}
		})
	}
}

func TestSimulationIgnoresOtherTraffic(t *testing.T) {
	p := newPlayer(t, 30_000)
	stop := make(chan struct{})
	deposits := make(chan int)
	go func() {
		n := 0
		for {
			select {
			case <-stop:
				deposits <- n
				return
			default:
			}
			n++
			r := call(t, "POST", "/api/v1/wallets/"+p+"/deposit", fmt.Sprintf(`{"tx_id":"%s-other-%d","amount":1}`, p, n))
			if r.status != http.StatusOK {
				t.Errorf("deposit: %d %s", r.status, r.body)
			}
		}
	}()
	r := call(t, "POST", "/api/v1/demo/simulate", fmt.Sprintf(`{"player_id":%q,"bets":500,"stake":100}`, p))
	close(stop)
	<-deposits
	m := expect(t, r, http.StatusOK).json(t)
	if m["balance_matches"] != true {
		t.Fatalf("other traffic made the simulation report a mismatch: %s", r.body)
	}
}

func TestDashboardHeadAndIndex(t *testing.T) {
	if r := call(t, "HEAD", "/", ""); r.status != http.StatusOK {
		t.Errorf("HEAD /: %d", r.status)
	}
	r := call(t, "GET", "/index.html", "") // the client follows the redirect
	if r.status != http.StatusOK || !bytes.Contains(r.body, []byte("Simulate 500 concurrent bets")) {
		t.Errorf("GET /index.html: %d", r.status)
	}
}
