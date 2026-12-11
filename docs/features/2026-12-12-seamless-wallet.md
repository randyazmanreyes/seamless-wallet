# Feature: seamless wallet service

## What it does
A Go 1.26 service with a game-provider seamless wallet API (balance, bet, win, refund and rollback, plus demo deposit and withdraw). It runs on a double-entry ledger in PostgreSQL, with idempotent callbacks, row-lock concurrency control, a transactional outbox to NATS JetStream, an SSE live feed and an embedded demo dashboard. See README.md for the API, the provider-rules table and the design notes.

## How to use it
- `docker compose up --build`, then open http://localhost:8080. Only the app port is published, on 127.0.0.1. `docker-compose.debug.yml` publishes Postgres on 127.0.0.1:25432 and NATS on 127.0.0.1:24222 for debugging.
- `make test`, `make lint` (falls back to the golangci-lint Docker image), `make k6` (honours `HTTP_PORT` or `BASE_URL`), `make check`.

## Provider rules worth knowing
- A rollback for a bet we have not seen returns 200 with no movement and records the bet in `cancelled_bets`, scoped to that player. If the bet arrives later for that player, it and its retries get `409 bet_rolled_back`, and nothing is debited. A win or refund naming the cancelled bet also gets `409`. An advisory lock on (provider, bet id) serialises a bet and a rollback that race each other.
- `unknown_bet` rejections (a win or refund that arrives before its bet) are not saved, so the provider's retry succeeds once the bet exists. Every other business rejection is saved and replayed.

## How it was tested
- `go test -race -count=1 ./...`: unit tests, plus integration tests against real Postgres 17 and NATS 2.11 through testcontainers. These cover concurrency, idempotency, provider rules (including a rollback that arrives before its bet), database-level guarantees, the ledger check, a NATS outage (container stopped and restarted), SSE (resync, and a stream outliving ReadTimeout), tracing, HTTP edge cases (404/405/415, duplicate JSON keys, request-id sanitising) and concurrent simulations.
- These tests were shown to fail before their fix and pass after:
  - `TestRollbackBeforeBet` and `TestUnknownBetRejectionIsNotSaved`;
  - `TestConcurrentSimulations`, where both runs reported a false mismatch before single-flighting;
  - the concurrency test, which fails with the `FOR UPDATE` lock removed.
- Fix round 2 added tests that failed before their fix and pass after:
  - `TestFieldNamesAreExactAndUnique`: case-variant keys were accepted (`"AMOUNT":7777` debited 7777);
  - `TestBadTextInputsAre400`: NUL bytes and invalid UTF-8 gave 500;
  - `TestTombstoneIsScopedToThePlayer` and `TestFollowUpOnCancelledBet`;
  - `TestSimulationIgnoresOtherTraffic`: concurrent deposits caused a false ✗;
  - `TestDashboardHeadAndIndex`: `HEAD /` gave 405 and `/index.html` gave 404.
- `TestStreamOutlivesServerReadTimeout` guards the SSE read-deadline reset. The reset is a defensive guard, not a bug fix: Go 1.26's net/http already clears the deadline for a streaming GET. The test does fail when a read deadline is forced in the handler.
- k6: 1,000 concurrent bets on one wallet, each retried. Results: 666 accepted, 334 rejected, final balance exactly 100, ledger balanced.
- golangci-lint v2.16.0 (Docker image): 0 issues.

## Design choices
- The system accounts are `system:house` (game flows) and `system:cashier` (deposits and withdrawals), rather than a per-provider clearing account.
- Cached balances are kept for player wallets only. System balances are derived from entries, to avoid a global hot row.
- Only one demo simulation runs at a time (`429 simulation_in_progress`). Its ✓ comes from the run's own ledger entries, so other traffic on the wallet can't skew it; that traffic is reported as `other_traffic_delta`.
- Request bodies must use exact, case-sensitive field names, with no repeats compared case-insensitively. encoding/json alone would accept `"AMOUNT"` and keep the last of repeated keys.
