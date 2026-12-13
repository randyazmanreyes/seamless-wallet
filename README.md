# seamless-wallet

A game-provider **seamless wallet** in Go, built on a **double-entry ledger** in PostgreSQL. It stays correct when callbacks are retried, arrive twice at the same moment, come late, or hit one wallet 1,000 times at once. Every committed transaction is published to NATS through a transactional outbox, and a live dashboard shows it all happening.

![CI](https://github.com/randyazmanreyes/seamless-wallet/actions/workflows/ci.yml/badge.svg)

## Live demo

**<https://DEMO-URL-PLACEHOLDER>**

This runs in public demo mode:
- wallet creation is off, and only `demo-provider` is accepted;
- deposits and wins are capped;
- POSTs and simulations are rate limited per client and site-wide;
- the data resets every night at 03:00 UTC.

Most of the API below works against it: replace `localhost:8080` with the demo URL. The exceptions are `POST /wallets` and any provider other than `demo-provider`, which get `403`, and credits over the caps, which get `422`.

## Architecture

```mermaid
flowchart LR
    P[Game provider] -- "HTTP: bet / win / refund / rollback" --> API
    UI[Dashboard] -- "HTTP + SSE" --> API
    subgraph svc [Go service]
        API[chi HTTP API] --> L[Ledger service]
        R[Outbox relay]
        H[SSE hub]
    end
    L -- "one DB transaction:<br/>idempotency key + entries +<br/>balance update + outbox row" --> PG[(PostgreSQL)]
    R -- "FOR UPDATE SKIP LOCKED" --> PG
    R -- "publish + ack (JetStream)" --> N[(NATS)]
    N -- "wallet.tx.*" --> H
    H -- "server-sent events" --> UI
```

## Quick start

```bash
docker compose up --build
```

Open **http://localhost:8080**. Compose starts the service, Postgres 17 and NATS (JetStream), runs the migrations and seeds four demo wallets (`alice`, `bob`, `carol`, `dave`). Only the app port is published, and only on `127.0.0.1`. If 8080 is taken, run `HTTP_PORT=18080 docker compose up --build`. To reach Postgres and NATS from the host while debugging, add `-f docker-compose.yml -f docker-compose.debug.yml`; they then listen on `127.0.0.1:25432` and `127.0.0.1:24222`.

On the dashboard you'll see:
- **Wallets**: the newest 25 with live balances, plus a search box that covers every wallet.
- **Live transaction feed**: server-sent events streamed from NATS. If the browser falls behind and misses events, the server tells it to resync and it refetches balances.
- **Simulate 500 concurrent bets**: fires 500 bets at any wallet at the same instant (default stake 10.00, so a fresh `alice` gets about half of them rejected). It then shows accepted and rejected counts, and what the run's own ledger entries moved against the expected `accepted × stake` (✓). That check reads only the run's own entries, so a deposit landing mid-run can't fake a mismatch; such traffic is shown separately. Then comes **ledger check: balanced ✓**. One simulation runs at a time; a second gets `429`.
- **Top up wallet +1,000.00**: refills the selected wallet with a fresh deposit. It is disabled while a simulation or its own request is running.

Built with Go 1.26.

Other commands:

| Command | What it does |
|---|---|
| `make test` | All tests, with `-race`. Postgres and NATS start in Docker via testcontainers. |
| `make lint` | golangci-lint (config in `.golangci.yml`). Uses a local binary if there is one, otherwise the official `golangci/golangci-lint` Docker image. |
| `make k6` | 1,000 concurrent bets on one wallet against the running stack. Honours `HTTP_PORT` or `BASE_URL`, e.g. `make k6 HTTP_PORT=18080`. |
| `make check` | Ledger reconciliation from the CLI (`seamless-wallet check`). Exits 1 if unbalanced. |
| `make reset` | `docker compose down -v`: wipes the demo data |

### Configuration

The service is configured with environment variables. The defaults keep local use open; every public protection below switches on with `PUBLIC_DEMO=true`.

| Variable | Default | Purpose |
|---|---|---|
| `HTTP_ADDR` | `:8080` | Listen address |
| `DATABASE_URL` | (required) | Postgres URL |
| `NATS_URL` | `nats://127.0.0.1:4222` | NATS URL |
| `LOG_LEVEL` | `info` | zerolog level |
| `OTEL_TRACES_EXPORTER` | `none` | `none`, `stdout` or `otlp` |
| `DB_MAX_CONNS` | `20` | Pool size (1–1000) |
| `MIGRATE_ON_START` | `true` | Run migrations at startup |
| `SEED_DEMO` | `false` (compose sets `true`) | Create the four demo wallets |
| `PUBLIC_DEMO` | `false` | Public demo mode: no `POST /wallets` (403); only `demo-provider` (403 for others); credit caps; nightly reset |
| `PUBLIC_MAX_CREDIT` | `100000` (1,000.00) | Public mode: the most one deposit or win may credit (422 `credit_limit_exceeded`) |
| `PUBLIC_MAX_BALANCE` | `100000000` (1,000,000.00) | Public mode: the most a wallet may hold after a deposit or win (422 `balance_limit_exceeded`) |
| `PUBLIC_RESET_AT` | `03:00` | Public mode: daily reset time, UTC |
| `RATE_LIMIT` | same as `PUBLIC_DEMO` | Rate limiting. Clients are keyed by IPv4 address or IPv6 /64 |
| `RATE_LIMIT_RPS` / `RATE_LIMIT_BURST` | `3` / `6` public, `10` / `20` otherwise | Token bucket for each client's POST requests |
| `RATE_LIMIT_GLOBAL_RPS` / `RATE_LIMIT_GLOBAL_BURST` | `30` / `60` public, `0` (off) otherwise | Token bucket for all POST requests together. Checked after the per-client one, so requests refused per client do not spend it |
| `RATE_LIMIT_SIMULATE_INTERVAL` | `10s` | At most one `/demo/simulate` per client per interval |
| `RATE_LIMIT_SIMULATE_GLOBAL_INTERVAL` | `5s` public, `0` (off) otherwise | At most one `/demo/simulate` site-wide per interval |
| `SIMULATE_MAX_IN_FLIGHT` | `4` public, `0` (off) otherwise | Database connections one simulation's bets may hold at once; all bets still contend for the one wallet |
| `TRUSTED_PROXIES` | (empty) | Comma-separated CIDRs or IPs. `X-Forwarded-For` is used only when the direct peer is one of them; otherwise the header is ignored |
| `LEDGER_CHECK_CACHE` | `10s` public, `0` otherwise | How long `GET /ledger/check` reuses its last result |
| `SSE_MAX_CLIENTS` | `200` | Open event streams in total (503 above it) |
| `SSE_MAX_PER_IP` | `5` public, `0` (off) otherwise | Open event streams per client (IPv4 address or IPv6 /64) |
| `SSE_MAX_LIFETIME` | `15m` | A stream is closed after this long; browsers reconnect by themselves |
| `SSE_WRITE_TIMEOUT` | `10s` | A client that stops reading is dropped after this long |
| `PUBLIC_RESET_DB_SIZE_MB` | `1024` public, `0` (off) otherwise | Public mode: reset early when the database grows past this size. If it is still over after a reset, size resets pause for 30 minutes, doubling up to a day |
| `PUBLIC_RESET_DB_SIZE_CHECK` | `1m` | How often the database size is checked |
| `ACCESS_LOG_RATE` | `5` public, `0` (every request) otherwise | Access-log lines per second (burst 10×). Lines over it are counted in the next line; real server errors are always logged. Refusals (`429`, stream `503`) and requests the client gave up on (recorded as `499`, with no error line) are logged once a minute with a count in every mode |

Public mode resets the data every night inside the server: API requests wait, the outbox relay pauses, the event stream is purged and dashboards are told to refetch. `seamless-wallet reset-demo` restores the seeded state from the command line, but runs in its own process without those steps. Its seed events can be missing from the JetStream stream, and open dashboards are not told to refetch (see [deploy/README.md](deploy/README.md#reset-the-demo-now)).

### Running publicly

[deploy/README.md](deploy/README.md) is the runbook for a small single host. It covers:
- Caddy with automatic HTTPS and security headers in front of the app;
- hardened containers with memory limits sized for 1 GB;
- host prerequisites;
- start, update, logs and rollback.

Optional tracing UI: `OTEL_TRACES_EXPORTER=otlp docker compose --profile tracing up --build`, then open http://localhost:16686 (Jaeger, bound to 127.0.0.1).

## API

All amounts are **integers in minor units** (`2500` = 25.00). The following are all rejected with `400`:
- any JSON number with a fraction, and any string amount;
- any field name that isn't an exact, case-sensitive match (`"Amount"` is rejected; Go's decoder would otherwise accept it);
- any field that appears twice, compared case-insensitively (`{"amount":1,"AMOUNT":7777}` is rejected, where a plain decoder would silently take the last value);
- text containing NUL bytes or invalid UTF-8. POST bodies must be sent as `Content-Type: application/json`, otherwise the answer is `415`. Provider calls are keyed by `(provider, tx_id)`.

| Method | Path | Body | Purpose |
|---|---|---|---|
| POST | `/api/v1/providers/{provider}/balance` | `player_id` | Current balance |
| POST | `/api/v1/providers/{provider}/bet` | `tx_id, player_id, round_id?, amount` | Debit a stake |
| POST | `/api/v1/providers/{provider}/win` | `tx_id, player_id, round_id?, bet_tx_id, amount` | Credit a win for a known bet |
| POST | `/api/v1/providers/{provider}/refund` | `tx_id, player_id, bet_tx_id` | Return the stake of an open bet (round cancelled) |
| POST | `/api/v1/providers/{provider}/rollback` | `tx_id, player_id, bet_tx_id` | Reverse exactly that bet, once (also before it arrives, see below) |
| GET | `/api/v1/wallets?q=&limit=` | | Newest wallets first (`limit` 1–100, default 50), filtered by player-id substring, with `total` |
| POST | `/api/v1/wallets` | `player_id` | Open a wallet |
| GET | `/api/v1/wallets/{player}` | | One wallet |
| POST | `/api/v1/wallets/{player}/deposit` | `tx_id, amount` | Demo top-up (idempotent) |
| POST | `/api/v1/wallets/{player}/withdraw` | `tx_id, amount` | Demo withdrawal (idempotent) |
| GET | `/api/v1/ledger/check` | | Rebuild balances from entries and compare |
| GET | `/api/v1/events` | | Server-sent event stream of committed transactions |
| POST | `/api/v1/demo/simulate` | `player_id, bets (1–500), stake` (both required) | Concurrency demo used by the dashboard |
| GET | `/api/v1/config` | | `{"public_demo": bool, "public": {...} or null}`, used by the dashboard |
| GET | `/healthz`, `/readyz` | | Liveness; readiness (Postgres required, NATS reported) |

Errors look like `{"error":{"code":"insufficient_funds","message":"..."}}`:

| Status | Codes |
|---|---|
| 400 | `invalid_request` |
| 403 | `disabled_in_public_demo`, `provider_not_allowed` (public mode only) |
| 404 | `unknown_player`, `unknown_bet`, `not_found` (no such endpoint) |
| 405 | `method_not_allowed` |
| 409 | `idempotency_conflict`, `bet_rolled_back`, `bet_closed`, `player_exists` |
| 415 | `unsupported_media_type` |
| 422 | `insufficient_funds`; `credit_limit_exceeded` and `balance_limit_exceeded` (public mode only) |
| 429 | `simulation_in_progress`; `rate_limited` (with `Retry-After`) |
| 500 | `internal` (details are logged, never returned) |
| 503 | `too_many_streams` (event stream caps, with `Retry-After`) |

Provider rules at a glance:

| Situation | Answer | Money moves | Saved for retries |
|---|---|---|---|
| `win` or `refund` for a bet we have not seen | `404 unknown_bet` | no | **no**: a retry after the bet arrives succeeds |
| `rollback` for a bet we have not seen | `200`, `amount: 0`, with a `note` | no | yes, and the bet is marked cancelled for that player |
| the cancelled bet arrives later for that player (and its retries) | `409 bet_rolled_back` | no | yes |
| `win` or `refund` naming a cancelled bet | `409 bet_rolled_back` | no | yes |
| `rollback` of a known open bet | `200`, the stake is credited back | yes | yes |
| a second `rollback` under a new `tx_id` | `409 bet_rolled_back` | no | yes |
| `win` after a rollback | `409 bet_rolled_back` | no | yes |
| `win` after a refund, or `refund`/`rollback` after a win | `409 bet_closed` | no | yes |

Try it. The ids get a timestamp suffix so a shared demo doesn't replay someone else's calls:

```bash
ID=$(date +%s)
API=localhost:8080/api/v1/providers/demo-provider

# bet 25.00
curl -s -X POST $API/bet -H 'Content-Type: application/json' \
  -d '{"tx_id":"b-'$ID'","player_id":"alice","round_id":"r-1","amount":2500}'
# {"transaction_id":5,"tx_id":"b-<ID>","player_id":"alice","kind":"bet","amount":2500,"balance":247500,"currency":"USD"}

# the provider retries: same body back, header "Idempotent-Replayed: true", no second debit
curl -si -X POST $API/bet -H 'Content-Type: application/json' \
  -d '{"tx_id":"b-'$ID'","player_id":"alice","round_id":"r-1","amount":2500}'

# same tx_id, different amount -> 409 idempotency_conflict
curl -s -X POST $API/bet -H 'Content-Type: application/json' \
  -d '{"tx_id":"b-'$ID'","player_id":"alice","round_id":"r-1","amount":9999}'

# win 60.00 on that bet
curl -s -X POST $API/win -H 'Content-Type: application/json' \
  -d '{"tx_id":"w-'$ID'","player_id":"alice","round_id":"r-1","bet_tx_id":"b-'$ID'","amount":6000}'

# roll back another bet, then a late win for it -> 409 bet_rolled_back
curl -s -X POST $API/bet -H 'Content-Type: application/json' \
  -d '{"tx_id":"b2-'$ID'","player_id":"bob","amount":500}'
curl -s -X POST $API/rollback -H 'Content-Type: application/json' \
  -d '{"tx_id":"rb2-'$ID'","player_id":"bob","bet_tx_id":"b2-'$ID'"}'
curl -s -X POST $API/win -H 'Content-Type: application/json' \
  -d '{"tx_id":"w2-'$ID'","player_id":"bob","bet_tx_id":"b2-'$ID'","amount":800}'

# rollback that overtakes its bet: 200 with no movement, then the bet is refused
curl -s -X POST $API/rollback -H 'Content-Type: application/json' \
  -d '{"tx_id":"rb3-'$ID'","player_id":"carol","bet_tx_id":"b3-'$ID'"}'
curl -s -X POST $API/bet -H 'Content-Type: application/json' \
  -d '{"tx_id":"b3-'$ID'","player_id":"carol","amount":500}'

# reconcile the whole ledger
curl -s localhost:8080/api/v1/ledger/check
# {"balanced":true,"transactions":8,"entries":16,"entries_sum":0,"unbalanced_transactions":0,"mismatched_balances":0,...}

# watch the live feed
curl -N localhost:8080/api/v1/events
```

## Design decisions

**Double-entry ledger.** Every money movement is a `transactions` row with two `entries` that sum to zero: a bet is `player −2500 / house +2500`, a deposit is `player +X / cashier −X`. A deferred constraint trigger rejects, at commit time, any transaction whose entries don't sum to zero. Another trigger makes entries append-only, so corrections are new transactions, never edits. `balances` is a cache of `SUM(entries)` per player wallet, with `CHECK (balance >= 0)`. `GET /api/v1/ledger/check` and `seamless-wallet check` rebuild every balance from the entries in one `REPEATABLE READ` snapshot, so they are safe under live traffic. They then compare: no unbalanced transactions, a global sum of zero, and no cached balance that drifted. A test tampers with a balance on purpose to prove the check catches it.

Cached balances exist only for player wallets. The house account takes part in every bet, so updating a cached house balance would turn one row into a global lock across all players. Its balance is derived from entries instead.

**`SELECT ... FOR UPDATE` versus optimistic locking.** Each operation locks the player's balance row first, then checks funds and writes. Operations on one wallet run one after another; different wallets never wait on each other. Optimistic locking (a version column and retry on conflict) avoids holding locks. But under heavy contention on one hot wallet, which is exactly the "1,000 bets at once" case, most attempts conflict and retry, so it wastes work and adds tail latency. A row lock queues them fairly and is easy to reason about. The `CHECK (balance >= 0)` constraint is the backstop: with the lock removed, the concurrency test fails, and Postgres still refuses to let a balance go negative.

**Idempotency.** `idempotency_keys` has a primary key on `(provider, tx_id)`. It stores a SHA-256 fingerprint of the payload and the saved response, written in the same database transaction as the money movement. A retry with the same payload gets the original response byte for byte (plus `Idempotent-Replayed: true`). The same `tx_id` with a different payload gets `409`. Two identical callbacks at the same instant are safe too: the second `INSERT ... ON CONFLICT DO NOTHING` waits on the first transaction's unique-index entry, then replays its outcome. **Business rejections are saved too.** A bet refused for insufficient funds stays refused on retry, even after a top-up, because the provider already treated it as rejected.

**Provider rules.** A `win` or `refund` must name a bet of the same provider and player, otherwise `404 unknown_bet` (or `409 bet_rolled_back` if that bet was already cancelled by an earlier rollback, see below). That rejection is the one answer *not* saved: the bet may simply still be on its way, so the provider's retry is evaluated again. A bet moves from `open` to `settled` (one or more wins), `refunded` or `rolled_back`, under a row lock. A `rollback` credits exactly that bet's stake and works once; a second rollback with a new `tx_id` gets `409 bet_rolled_back`. A late `win` after a rollback is also rejected with `bet_rolled_back`.

A rollback can overtake its bet: the provider timed out waiting for the bet's answer and cancelled it. That rollback is accepted with no movement and leaves a marker in `cancelled_bets`, scoped to the provider, the bet id and the player. When the bet does arrive, it gets `409 bet_rolled_back` and nothing is debited. Another player's bet that happens to reuse the id is not affected. A transaction-scoped advisory lock on `(provider, bet id)` serialises a bet and a rollback that race each other, even across players. Without the marker, the late bet would be taken as an open bet that nobody can roll back any more, which means money lost for the player.

**Transactional outbox.** The event row is inserted in the same transaction as the ledger entries, so an event exists if and only if the money moved. A relay goroutine claims batches with `FOR UPDATE SKIP LOCKED`, so several instances can relay without double publishing. It publishes to JetStream, waits for the server's ack, and only then marks the row published. If NATS is down, bets keep working, events wait in the table, and the relay backs off and catches up once NATS returns. The outbox row id is sent as `Nats-Msg-Id`, so JetStream de-duplicates a crash between publish and commit. Delivery is at least once; consumers key on `transaction_id`. `/readyz` stays green while NATS is down, because the outbox absorbs the outage.

**No floats, anywhere.** Money is `int64` minor units in Go, `BIGINT` in Postgres and integers in JSON. Floats can't represent 0.10 exactly, and the rounding errors add up across millions of postings. The JSON decoder rejects fractional amounts outright, rather than rounding them. A per-movement cap (`1e11` minor units) keeps all balance arithmetic far from overflow. The browser turns minor units into decimals by splitting the digit string, never by dividing.

**Long-lived streams.** The SSE handler clears the connection's read deadline, so the server's `ReadTimeout` (meant for request bodies) can never cut a stream. This is a defensive guard: Go 1.26's net/http already clears the deadline for a streaming GET with no body. A test holds a stream past `ReadTimeout` to keep it that way.

**Observability.** zerolog writes one JSON access-log line per request, with `request_id` and `trace_id`. OpenTelemetry creates a server span per request, continuing an incoming `traceparent`, and a child `db.tx <operation>` span per database transaction. Every response carries a `Trace-Id` header. The exporter is `none`, `stdout` or `otlp` (`OTEL_TRACES_EXPORTER`).

## Test and load results

**Tests** (run on 13 Dec 2026, Go 1.26.12): `go test -race -count=1 ./...` gives **111 tests and 188 including subtests: 188 passed, 0 failed, 0 skipped**. The integration tests run against real Postgres 17 and NATS 2.11 containers. Highlights:

| Test | Proves |
|---|---|
| `TestConcurrentBetsNeverOverspend` | 300 simultaneous bets of 70 on a 10,000 wallet: exactly 142 accepted, final balance 60, ledger balanced |
| `TestConcurrentDuplicateCallbacks` | 50 copies of one callback at once: one debit, 50 identical results |
| `TestIdempotentReplay` / `TestIdempotencyConflict` / `TestRejectionIsReplayed` | Replays, 409 on payload change, saved rejections |
| `TestProviderRules` | Unknown bet, other player's bet, rollback once, late win after rollback, refund and settle rules |
| `TestRollbackBeforeBet` / `TestUnknownBetRejectionIsNotSaved` / `TestTombstoneIsScopedToThePlayer` / `TestFollowUpOnCancelledBet` / `TestRollbackRacingItsBet` | Rollback that overtakes its bet, in both orders and with retries; the marker only affects that player; a win or refund naming a cancelled bet gets 409; a rollback racing its bet never leaves money moved; a win or refund retried after its bet arrives succeeds |
| `TestConcurrentSimulations` | Two simulations at once: one runs and reports an exact balance, the other gets `429` |
| `TestStreamOutlivesServerReadTimeout` / `TestSlowClientIsToldToResync` | The SSE stream outlives the server's `ReadTimeout`; a client that falls behind is told to resync |
| `TestFieldNamesAreExactAndUnique` / `TestBadTextInputsAre400` | Case-variant and repeated field names, NUL bytes and invalid UTF-8 get `400`, and no money moves |
| `TestSimulationIgnoresOtherTraffic` | Deposits hitting the wallet mid-simulation don't make it report a false mismatch |
| `TestDatabaseRejectsUnbalancedEntries` / `...NegativeBalance` / `TestEntriesAreAppendOnly` | Database-level guarantees hold even if application code is bypassed |
| `TestCheckDetectsDrift` | The ledger check catches a tampered balance |
| `TestEventsSurviveNATSOutage` | The NATS container is stopped, bets continue, 5 events wait in the outbox. NATS restarts and all 10 events are in the stream exactly once. |
| `TestParallelRelaysPublishEachEventOnce` | 3 relays in parallel publish 61 events, each once |
| `TestEventStreamDeliversCommittedTransactions` | A bet over HTTP arrives on the SSE stream through NATS |
| `TestSpansPerRequestAndPerDBTransaction` | The request span has a child DB-transaction span in the same trace |
| `TestPublicModeRejections` / `TestPublicBalanceCap` | Public mode: `POST /wallets` and other providers get `403`, over-cap deposits and wins get `422` and move no money, refunds are never capped |
| `TestRateLimit` / `TestSimulateRateLimit` / `TestRateLimitTrustsXFFOnlyFromProxies` | `429` with `Retry-After` past the limits; a spoofed `X-Forwarded-For` is ignored unless it comes from a trusted proxy |
| `TestGlobalPostLimit` / `TestGlobalSimulateLimit` / `TestRateLimitKeysIPv6By64` / `TestKeyCap` | Site-wide limits apply after the per-client ones, so a refused client spends none of the shared budget; IPv6 clients share a bucket per /64; at the key cap, new keys share one bucket while known clients keep theirs |
| `TestLedgerCheckIsCached` / `TestCheckCacheInvalidate` / `TestPublicSimulateUsesCachedCheck` | `GET /ledger/check` reuses its result within the TTL; a reset drops it; a public simulation reports the cached check and says when it ran before the run |
| `TestSimulateMaxInFlight` | A simulation's bets hold at most the configured number of connections, and the result stays exact |
| `TestStreamCaps` / `TestStreamLifetime` / `TestStuckClientIsDropped` | Event streams over the global or per-IP cap get `503`; streams end at their lifetime; a client that stops reading is dropped |
| `TestResetRestoresSeededState` / `TestResetUnderTraffic` / `TestResetGateHoldsRequests` | The reset restores exactly the seeded wallets, clears tombstones, purges the stream and leaves a balanced ledger, even while bets are being placed |
| `TestSlowBodyDoesNotHoldResetGate` / `TestResetTimesOut` / `TestResetTimeoutCoversGateWait` / `TestPauseGivesUpWhileBatchInFlight` / `TestResetsDoNotOverlap` | A client trickling its body does not hold up a reset; a hung reset, or one waiting for a request or a relay batch that never ends, gives up and frees the gate; two resets never overlap |
| `TestSizeWatchResetsOnceAndBacksOff` / `TestSizeWatchThreshold` / `TestFailedPurgeAfterCommitStillCounts` | Over the size threshold the server resets once, then backs off instead of looping if the database stays too big; a reset whose purge failed after the commit still resyncs dashboards and counts as a reset |
| `TestRefusalsAreNotLoggedPerRequest` / `TestAccessLogBudget` / `TestAbortedRequestsStayWithinLogBudget` / `TestServerErrorsAreStillLogged` | A flood of `429`s or aborted requests leaves one log line; access lines over the budget are counted, not written; real server errors are still logged in full |

**k6, a sample run** (12 Dec 2026, Apple M4 laptop with 10 cores, Docker Desktop, fresh `docker compose up`): `make k6` runs `scripts/k6/concurrent-bets.js`. It starts 1,000 VUs, each placing one bet of 150 on the **same** wallet (funded with 100,000) and then retrying the same `tx_id`. Latency varies from run to run and machine to machine; the balance and ledger results must not.

```
bets_accepted......................: 666
bets_rejected_insufficient_funds...: 334
checks_succeeded...................: 100.00% 2002 out of 2002
http_req_failed....................: 0.00%  0 out of 2004
http_reqs..........................: 2004   1858/s
http_req_duration..................: avg=436.94ms med=442.91ms p(90)=720.77ms p(95)=734.3ms max=820.4ms
final balance 100 (expected 100); ledger balanced=true transactions=671 entries=1342 entries_sum=0 unbalanced=0 mismatched=0
```

Exactly `floor(100000 / 150) = 666` bets succeeded, the final balance is exactly `100`, every retry returned the original response, and the ledger reconciles. The latency is the honest cost of 1,000 requests queueing for **one** wallet row, which is the worst case by design. Bets on different wallets don't wait on each other.

## Project layout

```
cmd/seamless-wallet/   main: serve, check (ledger reconciliation), reset-demo, healthcheck; env config
internal/ledger/       double-entry posting, idempotency, provider rules, ledger check
internal/api/          chi router, handlers, error mapping, tracing and logging middleware
internal/outbox/       outbox relay and JetStream publisher
internal/feed/         SSE hub fed from NATS
internal/telemetry/    zerolog and OpenTelemetry setup
internal/demo/         demo wallet seeding, the concurrent-bets simulation, nightly reset
internal/clientip/     client IP from X-Forwarded-For, only behind trusted proxies
internal/ratelimit/    per-key token bucket that forgets idle keys
internal/db/           pgx pool and embedded migrations runner
internal/testenv/      testcontainers helpers (Postgres, NATS)
migrations/            SQL schema (embedded into the binary)
web/                   dashboard: plain HTML/JS/CSS, embedded, no build step
scripts/k6/            load test
deploy/                public stack: compose override, Caddyfile, NATS limits, runbook
docs/                  feature notes
```

## Not included (on purpose)

This is a focused demo, not a product. There is no provider request signing or authentication, no multi-currency or FX, no admin back office, no real payment providers and no Kubernetes. In production, provider callbacks would be authenticated, for example with an HMAC signature per provider. The public demo limits the damage an anonymous visitor can do with rate limits, caps and a nightly reset, but it is not authentication.

## License

MIT, © 2026 Randy Azman Reyes
