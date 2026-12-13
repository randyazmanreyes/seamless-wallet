# Public demo hardening

## What it does

`PUBLIC_DEMO=true` makes the service safe to leave open on the internet. It is
off by default, so local use is unchanged.

- **Public mode**:
  - `POST /wallets` returns 403 `disabled_in_public_demo`;
  - providers other than `demo-provider` get 403 `provider_not_allowed`;
  - a deposit or win above `PUBLIC_MAX_CREDIT`, or one that would push a
    wallet above `PUBLIC_MAX_BALANCE`, returns 422 `credit_limit_exceeded` or
    `balance_limit_exceeded` and moves no money;
  - refunds and rollbacks are never capped, because they only return the
    player's own stake.
- **Dashboard:** it reads `GET /api/v1/config` and shows "Public demo: data
  resets daily at HH:MM UTC".
- **Rate limits** (`RATE_LIMIT`, on by default in public mode):
  - each client gets a token bucket for POSTs (3 rps, burst 6 in public
    mode; 10 rps, burst 20 when `RATE_LIMIT=true` is set locally), and
    `/demo/simulate` is limited to once per 10 s;
  - in public mode, all POSTs together share a site-wide bucket
    (`RATE_LIMIT_GLOBAL_RPS` 30, burst 60), and simulations a site-wide
    limit of once per 5 s (`RATE_LIMIT_SIMULATE_GLOBAL_INTERVAL`). The
    per-client limit is checked first, so requests it refuses do not spend
    the shared budget;
  - over a limit returns 429 `rate_limited` with `Retry-After`;
  - a client is an IPv4 address or an IPv6 /64, for POSTs, simulations and
    SSE streams alike (logs keep the full address);
  - idle buckets are swept, and a limiter tracks at most 50,000 keys. At
    the cap, new keys share one overflow bucket: a flood of new addresses
    is limited like a single client, and known clients keep their own
    buckets;
  - the client IP comes from `X-Forwarded-For` only when the direct peer is in
    `TRUSTED_PROXIES`. The rightmost untrusted hop wins, so a spoofed header
    from a client is ignored;
  - at startup, public mode logs a warning for risky settings: rate limits
    or the site-wide POST limit off, `TRUSTED_PROXIES` empty, credit caps
    or stream caps at 0.
- **Ledger check cache:** `GET /ledger/check` reuses its last result for
  `LEDGER_CHECK_CACHE` (10 s in public mode), and only one check runs at a
  time. A reset drops the cached report.
- **Simulate in public mode:** it reports the cached check, with
  `ledger_before_run: true` when that check ran before the simulation, and
  the dashboard shows when the check ran. Its bets hold at most
  `SIMULATE_MAX_IN_FLIGHT` (4) database connections at once; they still all
  start together and contend for the one wallet.
- **SSE caps:**
  - total streams (`SSE_MAX_CLIENTS`, 200) and streams per IP
    (`SSE_MAX_PER_IP`, 5 in public mode); over the cap returns 503
    `too_many_streams`;
  - each stream ends after `SSE_MAX_LIFETIME` (15 m);
  - each write has a deadline (`SSE_WRITE_TIMEOUT`).
- **Nightly reset** at `PUBLIC_RESET_AT` (UTC), also available as
  `seamless-wallet reset-demo`:
  - one transaction locks the ledger tables, truncates them and re-seeds;
  - a deadlock with live traffic is retried;
  - in the server, requests wait on a gate while it runs, and the outbox
    relay is paused. Request bodies (up to 64 KB) are read before the gate
    is taken, so a slow upload cannot hold up a reset;
  - the JetStream stream is purged after the commit, and SSE clients are told
    to resync;
  - a reset is bounded by a 2-minute timeout, which also covers waiting for
    requests in flight and for the relay's batch in flight. A
    `sync.RWMutex` cannot be cancelled, so a timed-out wait for the gate
    releases the lock as soon as it arrives; until then new requests still
    queue behind it, as behind any pending reset;
  - two resets never run at once;
  - if the purge fails after the ledger reset committed (including a
    timeout), the data is reset all the same: dashboards are still told
    to resync, the reset is logged, the purge failure is logged as an
    error, and the size watch counts it as a reset.
- **Early reset by size:** every `PUBLIC_RESET_DB_SIZE_CHECK` (1 m) the
  server checks `pg_database_size`. Past `PUBLIC_RESET_DB_SIZE_MB` (1024) it
  runs the same reset. If the database is still over afterwards, it logs an
  error and pauses size resets for 30 minutes, doubling up to a day, so it
  cannot loop.
- **Logs:** refusals (429, and stream 503s) and requests the client gave up
  on are logged once a minute with a count (`refused_not_logged`). An
  aborted request is recorded as status 499, with no error line, because a
  client can abort requests for free in a loop. In public mode other access
  lines are capped at `ACCESS_LOG_RATE` (5 per second), and the lines left
  out are counted on the next one. Real server errors (the client still
  waiting), their 5xx access lines and the reset lines are always logged.
  Caddy samples its per-abort proxy warning: the first 5 per minute, then
  one in 1000.
- **Dashboard reconnects:** when the stream is refused (for example 503 with
  every slot taken) the browser gives up. The dashboard then reopens it
  itself, never with more than one stream or timer. Each delay is random
  within [d/2, d]: the first retry comes after 1 to 2 s, and d doubles up to
  60 s, so later retries come every 30 to 60 s. It resets the backoff once
  connected and refetches the wallets. The 503's `Retry-After` is not used:
  `EventSource` does not expose response headers.
- **Deployment files:** `deploy/` holds the Caddy front end, hardened
  containers and the runbook (`deploy/README.md`). Caddy pools connections
  to the app (`keepalive 30s`, 512 idle connections), shorter than the
  app's 60 s idle timeout. It has header, body and idle timeouts but no
  write timeout, logs only 5xx, and serves HTTP/1.1 and HTTP/2 only. The
  security headers also go on Caddy's own errors, no answer has a `Server`
  or `Via` header, and requests for other host names or the bare IP get the
  connection closed. The public compose file passes every optional setting
  from `.env` to the app; an unset one is empty, which the app reads as its
  default.

## How it was tested

- **Unit tests:**
  - `internal/clientip`: TestIP (including IPv6 in XFF, all hops trusted
    and a trailing comma), TestIPMultipleXFFHeaders, TestKey,
    TestNewRejectsGarbage;
  - `internal/ratelimit`: TestBurstThenRefill, TestSlowLimiter,
    TestIdleBucketsAreForgotten, TestKeyCap;
  - `internal/api`: TestSamplerLogsOncePerPeriod;
  - `internal/demo`: TestNextRun, TestParseClock;
  - `cmd/seamless-wallet`: the config tests.
- **Integration tests** (Postgres and NATS in containers):
  - `internal/api`: TestPublicModeRejections, TestPublicBalanceCap,
    TestPublicCapEdges, TestRateLimit,
    TestRateLimitTrustsXFFOnlyFromProxies, TestSimulateRateLimit,
    TestGlobalPostLimit, TestGlobalSimulateLimit,
    TestRateLimitKeysIPv6By64, TestLedgerCheckIsCached,
    TestCheckCacheInvalidate, TestPublicSimulateUsesCachedCheck,
    TestResetGateHoldsRequests, TestSlowBodyDoesNotHoldResetGate,
    TestBodyErrorsWithGate, TestRefusalsAreNotLoggedPerRequest,
    TestAccessLogBudget, TestAbortedRequestsStayWithinLogBudget,
    TestServerErrorsAreStillLogged;
  - `internal/feed`: TestStreamCaps, TestStreamLifetime,
    TestStuckClientIsDropped;
  - `internal/demo`: TestResetRestoresSeededState, TestResetUnderTraffic,
    TestResetTimesOut, TestResetTimeoutCoversGateWait,
    TestFailedPurgeAfterCommitStillCounts, TestResetInvalidatesCheckCache,
    TestResetsDoNotOverlap, TestSizeWatchResetsOnceAndBacksOff,
    TestSizeWatchThreshold, TestDatabaseSize, TestSimulateMaxInFlight;
  - `internal/outbox`: TestPauseGivesUpWhileBatchInFlight.
- **Dashboard** (no JS test tooling): checked in headless Chrome against
  the public stack. With all 200 stream slots taken, the page got five 503s
  at growing, jittered intervals. Once the slots were freed it connected,
  refetched the wallets and never had more than one live stream.
- **Load** (200 open streams, 8 mixed-load clients, 3 simulate clients
  through Caddy): no 5xx, 0 sockets in TIME_WAIT (16,390 with the old
  Caddy config). Peak memory: Caddy 80, Postgres 64, app 36, NATS 16 MiB.
- **Aborts** (20,000 GETs cancelled after 4 ms, 17,123 of them aborted):
  the app log grew 24 KB, within the access budget, with one 499 line; the
  "demo reset" line was kept. 50 aborted event streams gave 5 Caddy
  warnings (50 without sampling).
- **Headers:** checked with curl, including with the app stopped (502 with
  CSP, HSTS and nosniff, no `Server`); a foreign Host or bare IP got the
  connection closed, a foreign TLS name a failed handshake.
- **Dashboard use at 3 rps:** top-up and simulate worked in headless
  Chrome; 10 back-to-back deposits gave 6 × 200, then 429, and deposits
  2.5 per second apart all succeeded.
- **Smoke test:** the public stack ran locally with `DOMAIN=localhost`. The
  dashboard loaded through Caddy with the headers and no console errors, and
  the live feed worked through Caddy. 429s appeared past the limits, a
  spoofed `X-Forwarded-For` was ignored, and port 8080 was closed.
  `reset-demo` restored the seed state.

## Limits

- **CLI reset:** `reset-demo` run in a separate process cannot pause the
  server's relay, hold its gate or tell dashboards to resync. It relies on
  the database transaction alone. The data stays consistent, but seed
  events the relay publishes before the purge can be dropped from the
  stream. Live dashboards still receive them; restarting the app does not
  bring them back. The nightly reset inside the server does not have this
  gap.
- **IPv6:** launch without an AAAA record; see `deploy/README.md`.
- **Per-instance state:** rate limits and the check cache live in each
  instance's memory. That is fine for the one-instance demo.
- **Site-wide budgets can be starved (accepted):** the site-wide POST
  budget is 30 per second (burst 60), and each IPv4 client may use 3
  (burst 6), so about ten clients at full rate leave nothing for others,
  who get 429 until it refills. Before the per-client limit was lowered
  from 10 per second, three or four were enough. Simulations are worse: with 10 s
  per client and 5 s site-wide, two clients alternating can keep
  everyone else from simulating. The alternative, no site-wide limits, lets
  the same few clients fill the disk instead. The data is disposable, so a
  temporary denial is the lesser harm for a demo.
- **Simulate writes are outside the POST budget:** one simulation writes up
  to 500 bets, and at most one runs every 5 s, so simulations add up to
  100 writes a second on top of the 30 POSTs. That keeps the demo's point
  (500 concurrent bets on one wallet); the size-triggered reset bounds the
  disk use.
