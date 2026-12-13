// Package api exposes the wallet over HTTP: the provider callbacks, the
// cashier endpoints for the demo, the event stream and the dashboard.
package api

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net/http"
	"reflect"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/go-chi/chi/v5/middleware"
	"github.com/rs/zerolog"

	"github.com/randyazmanreyes/seamless-wallet/internal/demo"
	"github.com/randyazmanreyes/seamless-wallet/internal/ledger"
	"github.com/randyazmanreyes/seamless-wallet/internal/ratelimit"
)

const maxBodyBytes = 64 << 10

// Error codes produced by the HTTP layer itself.
const (
	codeNotFound             ledger.Code = "not_found"
	codeMethodNotAllowed     ledger.Code = "method_not_allowed"
	codeUnsupportedMedia     ledger.Code = "unsupported_media_type"
	codeSimulationInProgress ledger.Code = "simulation_in_progress"
	codeInternal             ledger.Code = "internal"
	codeDisabled             ledger.Code = "disabled_in_public_demo"
	codeProviderNotAllowed   ledger.Code = "provider_not_allowed"
	codeRateLimited          ledger.Code = "rate_limited"
)

var providerPattern = regexp.MustCompile(`^[a-z0-9][a-z0-9-]{0,31}$`)

// ReadyCheck reports dependency health for /readyz. A non-nil error for a
// required dependency makes the service unready.
type ReadyCheck func(ctx context.Context) (checks map[string]string, err error)

// Deps are the collaborators and settings of the HTTP layer. Everything
// after Logger is optional; the zero value is the open local setup.
type Deps struct {
	Ledger *ledger.Service
	Events http.Handler
	Ready  ReadyCheck
	Static fs.FS
	Logger zerolog.Logger

	// Public turns on the public demo rules.
	Public *PublicDemo
	// ClientIP resolves the client address. Defaults to the peer address.
	// Per-client limits key it by clientip.Key (IPv6 by /64).
	ClientIP func(*http.Request) string
	// MutationLimit rate limits every POST per client IP.
	MutationLimit *ratelimit.Limiter
	// GlobalMutationLimit rate limits all POSTs together, after the
	// per-client limit, so requests refused per client cost nothing here.
	GlobalMutationLimit *ratelimit.Limiter
	// SimulateLimit additionally rate limits simulations per client IP.
	SimulateLimit *ratelimit.Limiter
	// GlobalSimulateLimit rate limits all simulations together.
	GlobalSimulateLimit *ratelimit.Limiter
	// SimulateMaxInFlight caps how many of a simulation's bets use a
	// database connection at once. 0: no cap. In public mode simulations
	// also use the cached ledger check.
	SimulateMaxInFlight int
	// CheckCacheTTL serves GET /ledger/check from a report at most this old.
	// Ignored when CheckCache is set.
	CheckCacheTTL time.Duration
	// CheckCache, if set, is the shared check cache (so a reset can
	// invalidate it). Otherwise one is built from CheckCacheTTL.
	CheckCache *ledger.CheckCache
	// Gate is held shared around each API request (not event streams), so
	// a demo reset holding it exclusively runs alone.
	Gate *sync.RWMutex
	// AccessLogLimit, if set, caps ordinary access-log lines (5xx and
	// sampled refusals are not counted against it).
	AccessLogLimit *ratelimit.Limiter
}

// PublicDemo describes the public demo rules, also shown to the dashboard.
type PublicDemo struct {
	Provider   string `json:"provider"`
	ResetAtUTC string `json:"reset_at_utc"`
	MaxCredit  int64  `json:"max_credit"`
	MaxBalance int64  `json:"max_balance"`
}

type handlers struct {
	Deps
}

// NewRouter builds the HTTP handler.
func NewRouter(d Deps) http.Handler {
	h := &handlers{Deps: d}
	if h.ClientIP == nil {
		h.ClientIP = peerIP
	}
	if h.CheckCache == nil {
		h.CheckCache = ledger.NewCheckCache(d.Ledger, d.CheckCacheTTL)
	}
	r := chi.NewRouter()
	r.Use(requestID, withClientIP(h.ClientIP), observe(d.Logger, d.AccessLogLimit), middleware.Recoverer)
	r.NotFound(func(w http.ResponseWriter, r *http.Request) {
		writeError(w, r, &ledger.Error{Code: codeNotFound, Message: "no such endpoint"})
	})
	r.MethodNotAllowed(func(w http.ResponseWriter, r *http.Request) {
		writeError(w, r, &ledger.Error{Code: codeMethodNotAllowed, Message: "method not allowed on this endpoint"})
	})

	r.Get("/healthz", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, r, http.StatusOK, map[string]string{"status": "ok"})
	})
	r.Get("/readyz", h.ready)

	r.Route("/api/v1", func(r chi.Router) {
		r.Use(requireJSON)
		r.Get("/events", d.Events.ServeHTTP) // long-lived: outside the gate

		r.Group(func(r chi.Router) {
			// Limits first, so a refused request costs nothing. The body is
			// read before taking the gate, so a slow upload cannot hold it.
			r.Use(h.limitPosts, readBody, h.gate)
			r.Get("/config", h.config)
			r.Get("/wallets", h.listWallets)
			r.Post("/wallets", h.createWallet)
			r.Get("/wallets/{playerID}", h.getWallet)
			r.Post("/wallets/{playerID}/deposit", h.cashier(ledger.KindDeposit))
			r.Post("/wallets/{playerID}/withdraw", h.cashier(ledger.KindWithdraw))

			r.Route("/providers/{provider}", func(r chi.Router) {
				r.Post("/balance", h.providerBalance)
				r.Post("/bet", h.provider(ledger.KindBet))
				r.Post("/win", h.provider(ledger.KindWin))
				r.Post("/refund", h.provider(ledger.KindRefund))
				r.Post("/rollback", h.provider(ledger.KindRollback))
			})

			r.Get("/ledger/check", h.check)
			r.With(h.limitSimulations).Post("/demo/simulate", h.simulate)
		})
	})

	static := http.FileServerFS(d.Static)
	// /index.html is answered with a redirect to / by the file server.
	for _, path := range []string{"/", "/index.html", "/app.js", "/style.css", "/favicon.svg"} {
		r.Get(path, static.ServeHTTP)
		r.Head(path, static.ServeHTTP)
	}
	return r
}

func (h *handlers) ready(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
	defer cancel()
	checks, err := h.Ready(ctx)
	if err != nil {
		writeJSON(w, r, http.StatusServiceUnavailable, map[string]any{"status": "unavailable", "checks": checks})
		return
	}
	writeJSON(w, r, http.StatusOK, map[string]any{"status": "ready", "checks": checks})
}

// listWallets returns the newest wallets, optionally filtered by a
// substring of the player id (?q=), with the total number of matches.
func (h *handlers) listWallets(w http.ResponseWriter, r *http.Request) {
	limit := 50
	if v := r.URL.Query().Get("limit"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil || n < 1 || n > 100 {
			writeError(w, r, &ledger.Error{Code: ledger.CodeInvalidRequest, Message: "limit must be an integer between 1 and 100"})
			return
		}
		limit = n
	}
	wallets, total, err := h.Ledger.Wallets(r.Context(), r.URL.Query().Get("q"), limit)
	if err != nil {
		writeError(w, r, err)
		return
	}
	writeJSON(w, r, http.StatusOK, map[string]any{"wallets": wallets, "total": total})
}

func (h *handlers) config(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, r, http.StatusOK, map[string]any{"public_demo": h.Public != nil, "public": h.Public})
}

func (h *handlers) createWallet(w http.ResponseWriter, r *http.Request) {
	if h.Public != nil {
		writeError(w, r, &ledger.Error{Code: codeDisabled, Message: "creating wallets is disabled in the public demo"})
		return
	}
	var body struct {
		PlayerID string `json:"player_id"`
	}
	if err := decode(w, r, &body); err != nil {
		writeError(w, r, err)
		return
	}
	wallet, err := h.Ledger.CreateWallet(r.Context(), body.PlayerID)
	if err != nil {
		writeError(w, r, err)
		return
	}
	writeJSON(w, r, http.StatusCreated, wallet)
}

func (h *handlers) getWallet(w http.ResponseWriter, r *http.Request) {
	h.getWalletByID(w, r, chi.URLParam(r, "playerID"))
}

func (h *handlers) cashier(kind ledger.Kind) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			TxID   string `json:"tx_id"`
			Amount int64  `json:"amount"`
		}
		if err := decode(w, r, &body); err != nil {
			writeError(w, r, err)
			return
		}
		h.execute(w, r, ledger.Request{
			Provider: ledger.CashierScope,
			TxID:     body.TxID,
			PlayerID: chi.URLParam(r, "playerID"),
			Kind:     kind,
			Amount:   body.Amount,
		})
	}
}

// providerBody is the generic callback shape shared by all provider calls.
type providerBody struct {
	TxID     string `json:"tx_id"`
	PlayerID string `json:"player_id"`
	RoundID  string `json:"round_id"`
	BetTxID  string `json:"bet_tx_id"`
	Amount   int64  `json:"amount"`
}

func (h *handlers) provider(kind ledger.Kind) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		provider, err := h.providerParam(r)
		if err != nil {
			writeError(w, r, err)
			return
		}
		var body providerBody
		if err := decode(w, r, &body); err != nil {
			writeError(w, r, err)
			return
		}
		h.execute(w, r, ledger.Request{
			Provider: provider,
			TxID:     body.TxID,
			PlayerID: body.PlayerID,
			Kind:     kind,
			Amount:   body.Amount,
			RoundID:  body.RoundID,
			BetTxID:  body.BetTxID,
		})
	}
}

func (h *handlers) providerBalance(w http.ResponseWriter, r *http.Request) {
	if _, err := h.providerParam(r); err != nil {
		writeError(w, r, err)
		return
	}
	var body struct {
		PlayerID string `json:"player_id"`
	}
	if err := decode(w, r, &body); err != nil {
		writeError(w, r, err)
		return
	}
	h.getWalletByID(w, r, body.PlayerID)
}

func (h *handlers) getWalletByID(w http.ResponseWriter, r *http.Request, playerID string) {
	wallet, err := h.Ledger.Wallet(r.Context(), playerID)
	if err != nil {
		writeError(w, r, err)
		return
	}
	writeJSON(w, r, http.StatusOK, wallet)
}

func (h *handlers) execute(w http.ResponseWriter, r *http.Request, req ledger.Request) {
	res, err := h.Ledger.Execute(r.Context(), req)
	if err != nil {
		writeError(w, r, err)
		return
	}
	if res.Replayed {
		w.Header().Set("Idempotent-Replayed", "true")
	}
	writeJSON(w, r, http.StatusOK, res)
}

// check serves the ledger check, from the cache if one is configured. The
// cache's lock is never held while writing to a client.
func (h *handlers) check(w http.ResponseWriter, r *http.Request) {
	report, err := h.CheckCache.Check(r.Context())
	if err != nil {
		writeError(w, r, err)
		return
	}
	writeJSON(w, r, http.StatusOK, report)
}

func (h *handlers) simulate(w http.ResponseWriter, r *http.Request) {
	var body struct {
		PlayerID string `json:"player_id"`
		Bets     *int   `json:"bets"`
		Stake    *int64 `json:"stake"`
	}
	if err := decode(w, r, &body); err != nil {
		writeError(w, r, err)
		return
	}
	if body.Bets == nil || body.Stake == nil {
		writeError(w, r, &ledger.Error{Code: ledger.CodeInvalidRequest, Message: "bets and stake are required"})
		return
	}
	opts := demo.SimOptions{MaxInFlight: h.SimulateMaxInFlight}
	if h.Public != nil {
		opts.Check = h.CheckCache.Check
	}
	res, err := demo.Simulate(r.Context(), h.Ledger, body.PlayerID, *body.Bets, *body.Stake, opts)
	if err != nil {
		writeError(w, r, err)
		return
	}
	writeJSON(w, r, http.StatusOK, res)
}

func (h *handlers) providerParam(r *http.Request) (string, error) {
	p := chi.URLParam(r, "provider")
	// "cashier" is reserved for deposits and withdrawals, which share the
	// idempotency key space with providers.
	if !providerPattern.MatchString(p) || p == ledger.CashierScope {
		return "", &ledger.Error{Code: ledger.CodeInvalidRequest,
			Message: "provider must match [a-z0-9][a-z0-9-]{0,31} and not be \"cashier\""}
	}
	if h.Public != nil && p != h.Public.Provider {
		return "", &ledger.Error{Code: codeProviderNotAllowed,
			Message: fmt.Sprintf("the public demo only accepts provider %q", h.Public.Provider)}
	}
	return p, nil
}

func decode(w http.ResponseWriter, r *http.Request, dst any) error {
	data, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxBodyBytes))
	if err != nil {
		var tooBig *http.MaxBytesError
		if errors.As(err, &tooBig) {
			return badRequest(fmt.Sprintf("request body is larger than %d bytes", maxBodyBytes))
		}
		return badRequest("could not read the request body")
	}
	if err := checkKeys(data, jsonFields(dst)); err != nil {
		return err
	}
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	if err := dec.Decode(dst); err != nil {
		return badRequest(describeJSONError(err))
	}
	if err := dec.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		return badRequest("body must contain a single JSON object")
	}
	return nil
}

func badRequest(msg string) *ledger.Error {
	return &ledger.Error{Code: ledger.CodeInvalidRequest, Message: msg}
}

// expectedType says, in client terms, what a mistyped field should hold.
func expectedType(e *json.UnmarshalTypeError) string {
	if e.Type == nil {
		return "see the API docs"
	}
	switch e.Type.Kind() {
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64,
		reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		if e.Field == "amount" || e.Field == "stake" {
			return "amounts are integers in minor units"
		}
		return "must be an integer"
	case reflect.String:
		return "must be a string"
	default:
		return "see the API docs"
	}
}

// describeJSONError explains a decode failure without leaking Go types.
func describeJSONError(err error) string {
	var typeErr *json.UnmarshalTypeError
	switch {
	case errors.As(err, &typeErr) && typeErr.Field != "":
		return fmt.Sprintf("field %q has the wrong type (%s)", typeErr.Field, expectedType(typeErr))
	case strings.HasPrefix(err.Error(), "json: unknown field "):
		return "unknown field " + strings.TrimPrefix(err.Error(), "json: unknown field ")
	default:
		return "body must be a valid JSON object"
	}
}

// checkKeys walks the raw JSON before it is decoded. encoding/json matches
// field names case-insensitively and keeps the last of repeated keys, so
// {"amount":1,"AMOUNT":7777} would silently debit 7777. Every top-level key
// must therefore be an exact, case-sensitive field name, and no object may
// repeat a key, compared case-insensitively.
func checkKeys(data []byte, fields map[string]bool) error {
	type object struct {
		keys      map[string]bool
		expectKey bool
	}
	var stack []*object // nil entries are arrays
	valueDone := func() {
		if n := len(stack); n > 0 && stack[n-1] != nil {
			stack[n-1].expectKey = true
		}
	}
	dec := json.NewDecoder(bytes.NewReader(data))
	for {
		tok, err := dec.Token()
		if err != nil {
			return nil // EOF, or a syntax error the real decode will report
		}
		switch tok {
		case json.Delim('{'):
			stack = append(stack, &object{keys: map[string]bool{}, expectKey: true})
			continue
		case json.Delim('['):
			stack = append(stack, nil)
			continue
		case json.Delim('}'), json.Delim(']'):
			stack = stack[:len(stack)-1]
			valueDone()
			continue
		}
		n := len(stack)
		if n == 0 || stack[n-1] == nil || !stack[n-1].expectKey {
			valueDone()
			continue
		}
		top := stack[n-1]
		key, _ := tok.(string)
		if n == 1 && !fields[key] {
			return badRequest(fmt.Sprintf("unknown field %q (field names are case-sensitive)", key))
		}
		folded := strings.ToLower(key)
		if top.keys[folded] {
			return badRequest(fmt.Sprintf("duplicate field %q", key))
		}
		top.keys[folded] = true
		top.expectKey = false
	}
}

// jsonFields lists the JSON names of a struct's fields.
func jsonFields(v any) map[string]bool {
	t := reflect.TypeOf(v)
	for t.Kind() == reflect.Pointer {
		t = t.Elem()
	}
	fields := map[string]bool{}
	for f := range t.Fields() {
		name, _, _ := strings.Cut(f.Tag.Get("json"), ",")
		if name != "" && name != "-" {
			fields[name] = true
		}
	}
	return fields
}

func statusFor(code ledger.Code) int {
	switch code {
	case ledger.CodeInvalidRequest:
		return http.StatusBadRequest
	case ledger.CodeUnknownPlayer, ledger.CodeUnknownBet:
		return http.StatusNotFound
	case ledger.CodeInsufficientFunds, ledger.CodeCreditLimit, ledger.CodeBalanceLimit:
		return http.StatusUnprocessableEntity
	case codeDisabled, codeProviderNotAllowed:
		return http.StatusForbidden
	case codeRateLimited:
		return http.StatusTooManyRequests
	case ledger.CodeIdempotencyConflict, ledger.CodeBetRolledBack, ledger.CodeBetClosed, ledger.CodePlayerExists:
		return http.StatusConflict
	case codeNotFound:
		return http.StatusNotFound
	case codeMethodNotAllowed:
		return http.StatusMethodNotAllowed
	case codeUnsupportedMedia:
		return http.StatusUnsupportedMediaType
	case codeSimulationInProgress:
		return http.StatusTooManyRequests
	default:
		return http.StatusInternalServerError
	}
}

type errorBody struct {
	Error *ledger.Error `json:"error"`
}

// StatusClientClosed records a request whose client went away before the
// answer (nginx's convention). Nobody receives it.
const StatusClientClosed = 499

func writeError(w http.ResponseWriter, r *http.Request, err error) {
	var le *ledger.Error
	switch {
	case r.Context().Err() != nil:
		// The client gave up, so the failure is ours to ignore, not to log:
		// aborted requests are free to send, and would flood the log.
		w.WriteHeader(StatusClientClosed)
	case errors.As(err, &le):
		writeJSON(w, r, statusFor(le.Code), errorBody{Error: le})
	case errors.Is(err, demo.ErrSimulationInProgress):
		writeJSON(w, r, http.StatusTooManyRequests, errorBody{Error: &ledger.Error{
			Code: codeSimulationInProgress, Message: "a simulation is already running; try again in a few seconds"}})
	default:
		zerolog.Ctx(r.Context()).Error().Err(err).Msg("request failed")
		writeJSON(w, r, http.StatusInternalServerError,
			errorBody{Error: &ledger.Error{Code: codeInternal, Message: "internal error"}})
	}
}

func writeJSON(w http.ResponseWriter, r *http.Request, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	if err := json.NewEncoder(w).Encode(v); err != nil && r.Context().Err() == nil {
		zerolog.Ctx(r.Context()).Warn().Err(err).Msg("write response")
	}
}
