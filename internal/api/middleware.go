package api

import (
	"bytes"
	"context"
	"crypto/rand"
	"io"
	"math"
	"mime"
	"net"
	"net/http"
	"regexp"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/go-chi/chi/v5/middleware"
	"github.com/rs/zerolog"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"

	"github.com/randyazmanreyes/seamless-wallet/internal/clientip"
	"github.com/randyazmanreyes/seamless-wallet/internal/ledger"
	"github.com/randyazmanreyes/seamless-wallet/internal/ratelimit"
)

// observe starts a server span per request (continuing an incoming
// traceparent), puts a request-scoped logger in the context and writes one
// JSON access log line with the trace id. With a budget, ordinary lines
// beyond it are counted instead of written; errors are always written.
func observe(base zerolog.Logger, budget *ratelimit.Limiter) func(http.Handler) http.Handler {
	tracer := otel.Tracer("github.com/randyazmanreyes/seamless-wallet/internal/api")
	refused := &sampler{every: time.Minute}
	var overBudget atomic.Int64
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			start := time.Now()
			ctx := otel.GetTextMapPropagator().Extract(r.Context(), propagation.HeaderCarrier(r.Header))
			ctx, span := tracer.Start(ctx, r.Method, trace.WithSpanKind(trace.SpanKindServer),
				trace.WithAttributes(
					attribute.String("http.request.method", r.Method),
					attribute.String("url.path", r.URL.Path),
				))
			defer span.End()

			traceID := span.SpanContext().TraceID().String()
			log := base.With().
				Str("request_id", middleware.GetReqID(ctx)).
				Str("client_ip", ClientIPFrom(r)).
				Str("trace_id", traceID).
				Logger()
			ctx = log.WithContext(ctx)

			ww := middleware.NewWrapResponseWriter(w, r.ProtoMajor)
			ww.Header().Set("Trace-Id", traceID)
			next.ServeHTTP(ww, r.WithContext(ctx))

			route := r.URL.Path
			if rc := chi.RouteContext(r.Context()); rc != nil && rc.RoutePattern() != "" {
				route = rc.RoutePattern()
			}
			status := ww.Status()
			if status == 0 {
				status = http.StatusOK
			}
			if r.Context().Err() != nil {
				status = StatusClientClosed // whatever was written, nobody got it
			}
			span.SetName(r.Method + " " + route)
			span.SetAttributes(
				attribute.String("http.route", route),
				attribute.Int("http.response.status_code", status),
			)
			if status >= 500 {
				span.SetStatus(codes.Error, http.StatusText(status))
			}

			var ev *zerolog.Event
			switch {
			case status == http.StatusTooManyRequests || status == StatusClientClosed ||
				(status == http.StatusServiceUnavailable && route == "/api/v1/events"):
				// A flood of refusals or aborted requests would rotate useful
				// lines out of the log: log one per minute, with how many
				// were left out.
				skipped, ok := refused.take(time.Now())
				if !ok {
					return
				}
				ev = log.Info().Int("refused_not_logged", skipped)
			case status >= 500:
				ev = log.Error()
			case route == "/healthz" || route == "/readyz":
				ev = log.Debug() // probes would drown everything else
			default:
				// Unlimited GETs could otherwise rotate the reset and error
				// lines out of a size-capped log.
				if budget != nil {
					if ok, _ := budget.Allow(""); !ok {
						overBudget.Add(1)
						return
					}
					if n := overBudget.Swap(0); n > 0 {
						log = log.With().Int64("over_budget_not_logged", n).Logger()
					}
				}
				ev = log.Info()
			}
			ev.Str("method", r.Method).
				Str("route", route).
				Str("path", r.URL.Path).
				Int("status", status).
				Int("bytes", ww.BytesWritten()).
				Dur("duration_ms", time.Since(start)).
				Msg("request")
		})
	}
}

// sampler lets one event through per period and counts the rest.
type sampler struct {
	every time.Duration

	mu      sync.Mutex
	last    time.Time
	skipped int
}

// take reports whether to log now and how many events were skipped since
// the last one logged.
func (s *sampler) take(now time.Time) (skipped int, ok bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.last.IsZero() && now.Sub(s.last) < s.every {
		s.skipped++
		return 0, false
	}
	skipped, s.skipped, s.last = s.skipped, 0, now
	return skipped, true
}

var requestIDPattern = regexp.MustCompile(`^[A-Za-z0-9._-]{1,64}$`)

// requestID keeps a caller's X-Request-Id only if it is short and safe to
// log; otherwise it generates one.
func requestID(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		id := r.Header.Get("X-Request-Id")
		if !requestIDPattern.MatchString(id) {
			id = rand.Text()
		}
		w.Header().Set("X-Request-Id", id)
		next.ServeHTTP(w, r.WithContext(context.WithValue(r.Context(), middleware.RequestIDKey, id)))
	})
}

// requireJSON answers 415 to a POST whose body is not declared as JSON.
func requireJSON(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost {
			mediaType, _, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
			if err != nil || mediaType != "application/json" {
				writeError(w, r, &ledger.Error{Code: codeUnsupportedMedia, Message: "Content-Type must be application/json"})
				return
			}
		}
		next.ServeHTTP(w, r)
	})
}

type clientIPKey struct{}

// withClientIP resolves the client address once per request.
func withClientIP(resolve func(*http.Request) string) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			ctx := context.WithValue(r.Context(), clientIPKey{}, resolve(r))
			next.ServeHTTP(w, r.WithContext(ctx))
		})
	}
}

// ClientIPFrom returns the client address resolved for this request.
func ClientIPFrom(r *http.Request) string {
	ip, _ := r.Context().Value(clientIPKey{}).(string)
	return ip
}

func peerIP(r *http.Request) string {
	host, _, err := net.SplitHostPort(r.RemoteAddr)
	if err != nil {
		return r.RemoteAddr
	}
	return host
}

// readBody reads a POST body (bounded by maxBodyBytes) into memory before
// the handler runs. A read error is replayed to decode, so the handler
// answers exactly as if it had read the body itself.
func readBody(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost {
			data, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxBodyBytes))
			if err != nil {
				r.Body = io.NopCloser(errReader{err})
			} else {
				r.Body = io.NopCloser(bytes.NewReader(data))
			}
		}
		next.ServeHTTP(w, r)
	})
}

type errReader struct{ err error }

func (e errReader) Read([]byte) (int, error) { return 0, e.err }

// gate holds the reset gate shared for the duration of the request.
func (h *handlers) gate(next http.Handler) http.Handler {
	if h.Gate == nil {
		return next
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		h.Gate.RLock()
		defer h.Gate.RUnlock()
		next.ServeHTTP(w, r)
	})
}

func (h *handlers) limitPosts(next http.Handler) http.Handler {
	return limit(h.MutationLimit, h.GlobalMutationLimit, func(r *http.Request) bool { return r.Method == http.MethodPost }, next)
}

func (h *handlers) limitSimulations(next http.Handler) http.Handler {
	return limit(h.SimulateLimit, h.GlobalSimulateLimit, func(*http.Request) bool { return true }, next)
}

// limit applies the per-client limiter, then the global one. Either may
// be nil. The per-client check comes first so one noisy client is refused
// on its own budget and cannot use up everyone else's.
func limit(perClient, global *ratelimit.Limiter, applies func(*http.Request) bool, next http.Handler) http.Handler {
	if perClient == nil && global == nil {
		return next
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if applies(r) {
			ok, wait := true, time.Duration(0)
			if perClient != nil {
				ok, wait = perClient.Allow(clientip.Key(ClientIPFrom(r)))
			}
			if ok && global != nil {
				ok, wait = global.Allow("")
			}
			if !ok {
				w.Header().Set("Retry-After", strconv.Itoa(max(1, int(math.Ceil(wait.Seconds())))))
				writeError(w, r, &ledger.Error{Code: codeRateLimited, Message: "too many requests; slow down"})
				return
			}
		}
		next.ServeHTTP(w, r)
	})
}
