"use strict";

const FEED_ROWS = 40;
const WALLET_ROWS = 25;
const TOPUP_AMOUNT = 100000;
const balances = new Map(); // wallets currently shown
const topup = document.getElementById("topup-button");
const lastTx = new Map();

// String operations only: money never becomes a float.
function money(minor) {
  const digits = String(Math.abs(minor)).padStart(3, "0");
  const whole = digits.slice(0, -2).replace(/\B(?=(\d{3})+(?!\d))/g, ",");
  return `${minor < 0 ? "-" : ""}${whole}.${digits.slice(-2)}`;
}

function el(tag, text, cls) {
  const e = document.createElement(tag);
  if (text !== undefined) e.textContent = text;
  if (cls) e.className = cls;
  return e;
}

async function api(path, options = {}) {
  const res = await fetch(path, { headers: { "Content-Type": "application/json" }, ...options });
  const body = await res.json();
  if (!res.ok) throw new Error(body.error ? body.error.message : res.statusText);
  return body;
}

function uniqueID(prefix) {
  return `${prefix}-${Date.now()}-${Math.random().toString(36).slice(2, 10)}`;
}

function renderWallets(total) {
  const tbody = document.getElementById("wallets");
  tbody.replaceChildren();
  const list = document.getElementById("player-list");
  list.replaceChildren();
  for (const [player, balance] of balances) {
    const tr = el("tr");
    tr.dataset.player = player;
    const use = el("button", "use", "link");
    use.type = "button";
    use.title = "Use this wallet in the concurrency test";
    use.addEventListener("click", () => { document.getElementById("sim-player").value = player; });
    tr.append(el("td", player), el("td", money(balance), "num"), el("td"));
    tr.lastChild.append(use);
    tbody.append(tr);
    const opt = el("option");
    opt.value = player;
    list.append(opt);
  }
  if (balances.size === 0) {
    const empty = el("td", "no wallets match");
    empty.colSpan = 3;
    tbody.append(el("tr"));
    tbody.lastChild.append(empty);
  }
  document.getElementById("wallet-count").textContent =
    total > balances.size ? `newest ${balances.size} of ${total}` : `${total} wallet${total === 1 ? "" : "s"}`;
}

async function loadWallets() {
  const q = document.getElementById("search-q").value.trim();
  const { wallets, total } = await api(`/api/v1/wallets?limit=${WALLET_ROWS}&q=${encodeURIComponent(q)}`);
  balances.clear();
  for (const w of wallets) balances.set(w.player_id, w.balance);
  renderWallets(total);
}

// At most one refresh per interval, however many events ask for one.
let refreshTimer = null;
function scheduleRefresh() {
  if (refreshTimer) return;
  refreshTimer = setTimeout(() => {
    refreshTimer = null;
    loadWallets().catch(console.error);
  }, 2000);
}

function resync() {
  lastTx.clear();
  loadWallets().catch(console.error);
}

function onTransaction(ev) {
  const tbody = document.getElementById("feed");
  const tr = el("tr", undefined, `kind-${ev.kind}`);
  const sign = ["bet", "withdraw"].includes(ev.kind) ? -ev.amount : ev.amount;
  tr.append(
    el("td", new Date(ev.occurred_at).toLocaleTimeString()),
    el("td", String(ev.transaction_id)),
    el("td", ev.kind),
    el("td", ev.player_id),
    el("td", ev.provider),
    el("td", money(sign), "num"),
    el("td", money(ev.balance), "num"),
  );
  tbody.prepend(tr);
  while (tbody.children.length > FEED_ROWS) tbody.lastChild.remove();

  if (!balances.has(ev.player_id)) {
    // Not on screen. Refresh lazily so new wallets show up, without one
    // request per event.
    if (!document.getElementById("search-q").value.trim()) scheduleRefresh();
    return;
  }
  // Events can arrive out of order across relays; never move a balance
  // backwards to an older transaction's value.
  if (ev.transaction_id < (lastTx.get(ev.player_id) || 0)) return;
  lastTx.set(ev.player_id, ev.transaction_id);
  balances.set(ev.player_id, ev.balance);
  const row = document.querySelector(`#wallets tr[data-player="${CSS.escape(ev.player_id)}"]`);
  if (row) {
    row.children[1].textContent = money(ev.balance);
    row.classList.remove("flash");
    void row.offsetWidth;
    row.classList.add("flash");
  }
}

// The browser retries a dropped stream by itself, but gives up for good
// after a non-200 answer such as 503 when all stream slots are taken.
// Then we reopen it ourselves, backing off with jitter so many tabs do not
// come back in lockstep.
const RETRY_MIN_MS = 2000;
const RETRY_MAX_MS = 60000;
let source = null;
let retryTimer = null;
let retryDelay = RETRY_MIN_MS;
let dropped = false;

function connect() {
  clearTimeout(retryTimer);
  retryTimer = null;
  if (source) source.close();
  const status = document.getElementById("stream-status");
  const es = new EventSource("/api/v1/events");
  source = es;
  es.onopen = () => {
    if (es !== source) return;
    status.textContent = "live";
    status.className = "pill ok";
    retryDelay = RETRY_MIN_MS;
    if (dropped) resync(); // events were missed while disconnected
    dropped = false;
  };
  es.onerror = () => {
    if (es !== source) return;
    dropped = true;
    status.textContent = "reconnecting…";
    status.className = "pill warn";
    if (es.readyState === EventSource.CLOSED && !retryTimer) {
      const delay = retryDelay / 2 + Math.random() * (retryDelay / 2);
      retryDelay = Math.min(retryDelay * 2, RETRY_MAX_MS);
      retryTimer = setTimeout(connect, delay);
    }
  };
  es.addEventListener("transaction", (e) => onTransaction(JSON.parse(e.data)));
  // The server says this browser fell behind and missed events.
  es.addEventListener("resync", resync);
}

// The public demo may answer with a cached check, so always say when it ran.
function showCheck(target, report, beforeRun = false) {
  target.hidden = false;
  const when = new Date(report.checked_at).toLocaleTimeString();
  target.replaceChildren(
    el("strong", report.balanced ? "ledger check: balanced ✓" : "ledger check: NOT balanced ✗", report.balanced ? "ok" : "bad"),
    el("span", ` ${report.transactions} transactions, ${report.entries} entries, entries sum ${report.entries_sum}, ` +
      `${report.unbalanced_transactions} unbalanced, ${report.mismatched_balances} mismatched balances; ` +
      (beforeRun ? `cached check from ${when}, before this run` : `checked at ${when}`)),
  );
}

document.getElementById("search").addEventListener("submit", (e) => e.preventDefault());
let searchTimer = null;
document.getElementById("search-q").addEventListener("input", () => {
  clearTimeout(searchTimer);
  searchTimer = setTimeout(() => loadWallets().catch(console.error), 250);
});

document.getElementById("simulate").addEventListener("submit", async (e) => {
  e.preventDefault();
  const button = document.getElementById("sim-button");
  const out = document.getElementById("sim-result");
  out.hidden = false;
  const stake = Number(document.getElementById("sim-stake").value);
  if (!Number.isSafeInteger(stake) || stake < 1) {
    out.textContent = "Stake must be a whole number of minor units, at least 1.";
    return;
  }
  button.disabled = true;
  topup.disabled = true; // a top-up mid-run would only blur the picture
  out.textContent = "running 500 concurrent bets…";
  try {
    const r = await api("/api/v1/demo/simulate", {
      method: "POST",
      body: JSON.stringify({ player_id: document.getElementById("sim-player").value.trim(), bets: 500, stake }),
    });
    out.replaceChildren(
      el("div", `${r.accepted} accepted, ${r.rejected_insufficient_funds} rejected (insufficient funds), ${r.failed} failed in ${r.elapsed_ms} ms`),
      el("div", `this run moved ${money(r.run_delta)} (expected ${money(r.expected_run_delta)}) ${r.balance_matches ? "✓" : "✗"}`, r.balance_matches ? "ok" : "bad"),
      el("div", `balance ${money(r.start_balance)} → ${money(r.end_balance)}` +
        (r.other_traffic_delta !== 0 ? ` (other traffic on this wallet during the run: ${money(r.other_traffic_delta)})` : "")),
    );
    const check = el("div");
    out.append(check);
    showCheck(check, r.ledger, r.ledger_before_run);
    await loadWallets();
  } catch (err) {
    out.textContent = `error: ${err.message}`;
  } finally {
    button.disabled = false;
    topup.disabled = false;
  }
});

topup.addEventListener("click", async () => {
  const player = document.getElementById("sim-player").value.trim();
  const out = document.getElementById("sim-result");
  out.hidden = false;
  // One click, one deposit: each click gets a fresh tx_id, so block repeats.
  topup.disabled = true;
  try {
    const r = await api(`/api/v1/wallets/${encodeURIComponent(player)}/deposit`, {
      method: "POST",
      body: JSON.stringify({ tx_id: uniqueID("topup"), amount: TOPUP_AMOUNT }),
    });
    out.textContent = `${player} topped up: balance ${money(r.balance)}`;
  } catch (err) {
    out.textContent = `error: ${err.message}`;
  } finally {
    topup.disabled = document.getElementById("sim-button").disabled;
  }
});

document.getElementById("check-button").addEventListener("click", async () => {
  const out = document.getElementById("check-result");
  try {
    showCheck(out, await api("/api/v1/ledger/check"));
  } catch (err) {
    out.hidden = false;
    out.textContent = `error: ${err.message}`;
  }
});

async function loadConfig() {
  const cfg = await api("/api/v1/config");
  if (!cfg.public_demo) return;
  const note = document.getElementById("public-note");
  note.textContent = `Public demo: data resets daily at ${cfg.public.reset_at_utc} UTC`;
  note.hidden = false;
  topup.title = `Deposits are capped at ${money(cfg.public.max_credit)}, wallets at ${money(cfg.public.max_balance)}`;
}

loadConfig().catch(console.error);
loadWallets().catch(console.error);
connect();
