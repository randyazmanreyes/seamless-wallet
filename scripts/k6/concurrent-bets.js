// 1,000 concurrent bets on ONE wallet, each sent twice (a provider retry).
//
// The wallet is funded with 100,000 minor units and every bet is 150, so
// exactly floor(100000 / 150) = 666 bets can succeed and the final balance
// must be exactly 100. Anything else means money was double spent or lost.
//
//   k6 run scripts/k6/concurrent-bets.js
//   k6 run -e BASE_URL=http://localhost:18080 scripts/k6/concurrent-bets.js
import http from "k6/http";
import { check, fail } from "k6";
import { Counter } from "k6/metrics";

const BASE = __ENV.BASE_URL || "http://localhost:8080";
const BETS = 1000;
const FUNDS = 100000;
const STAKE = 150;
const EXPECTED_ACCEPTED = Math.floor(FUNDS / STAKE);
const EXPECTED_BALANCE = FUNDS - EXPECTED_ACCEPTED * STAKE;
const JSON_HEADERS = { headers: { "Content-Type": "application/json" } };

const accepted = new Counter("bets_accepted");
const rejected = new Counter("bets_rejected_insufficient_funds");

// 422 insufficient_funds is a correct answer here, not a failed request.
http.setResponseCallback(http.expectedStatuses(200, 201, 422));

export const options = {
  scenarios: {
    one_wallet: { executor: "per-vu-iterations", vus: BETS, iterations: 1, maxDuration: "2m" },
  },
  thresholds: {
    checks: ["rate==1.0"],
    http_req_failed: ["rate==0"],
    bets_accepted: [`count==${EXPECTED_ACCEPTED}`],
  },
};

export function setup() {
  const player = `k6-${Date.now()}`;
  const created = http.post(`${BASE}/api/v1/wallets`, JSON.stringify({ player_id: player }), JSON_HEADERS);
  if (created.status !== 201) fail(`create wallet: ${created.status} ${created.body}`);
  const funded = http.post(
    `${BASE}/api/v1/wallets/${player}/deposit`,
    JSON.stringify({ tx_id: `${player}-funding`, amount: FUNDS }),
    JSON_HEADERS,
  );
  if (funded.status !== 200) fail(`fund wallet: ${funded.status} ${funded.body}`);
  return { player };
}

export default function (data) {
  const body = JSON.stringify({
    tx_id: `${data.player}-bet-${__VU}`,
    player_id: data.player,
    round_id: `round-${__VU}`,
    amount: STAKE,
  });
  const url = `${BASE}/api/v1/providers/demo-provider/bet`;

  const res = http.post(url, body, JSON_HEADERS);
  const ok = res.status === 200;
  const insufficient = res.status === 422 && res.json("error.code") === "insufficient_funds";
  check(res, { "bet accepted or rejected for insufficient funds": () => ok || insufficient });
  if (ok) accepted.add(1);
  if (insufficient) rejected.add(1);

  // Provider retry with the same tx_id: must return the original answer.
  const retry = http.post(url, body, JSON_HEADERS);
  check(retry, {
    "retry returns the original result": (r) => r.status === res.status && r.body === res.body,
  });
}

export function teardown(data) {
  const wallet = http.get(`${BASE}/api/v1/wallets/${data.player}`).json();
  const ledger = http.get(`${BASE}/api/v1/ledger/check`).json();
  console.log(
    `final balance ${wallet.balance} (expected ${EXPECTED_BALANCE}); ` +
      `ledger balanced=${ledger.balanced} transactions=${ledger.transactions} entries=${ledger.entries} ` +
      `entries_sum=${ledger.entries_sum} unbalanced=${ledger.unbalanced_transactions} mismatched=${ledger.mismatched_balances}`,
  );
  check(wallet, { "final balance is exact": (w) => w.balance === EXPECTED_BALANCE });
  check(ledger, { "ledger check is balanced": (l) => l.balanced === true });
}
