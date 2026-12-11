package ledger_test

import (
	"context"
	"errors"
	"fmt"
	"os"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/randyazmanreyes/seamless-wallet/internal/ledger"
	"github.com/randyazmanreyes/seamless-wallet/internal/testenv"
)

const provider = "demo-provider"

var (
	pool *pgxpool.Pool
	svc  *ledger.Service
	seq  atomic.Int64
)

func TestMain(m *testing.M) {
	os.Exit(run(m))
}

func run(m *testing.M) int {
	ctx := context.Background()
	p, cleanup, err := testenv.Postgres(ctx)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	defer cleanup()
	pool = p
	if svc, err = ledger.NewService(ctx, pool); err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	return m.Run()
}

func uid(prefix string) string { return fmt.Sprintf("%s-%d", prefix, seq.Add(1)) }

// newWallet creates a wallet funded with funds minor units.
func newWallet(t *testing.T, funds int64) string {
	t.Helper()
	player := uid("player")
	if _, err := svc.CreateWallet(context.Background(), player); err != nil {
		t.Fatalf("create wallet: %v", err)
	}
	if funds > 0 {
		mustExec(t, ledger.Request{Provider: ledger.CashierScope, TxID: uid("fund"), PlayerID: player, Kind: ledger.KindDeposit, Amount: funds})
	}
	return player
}

func mustExec(t *testing.T, req ledger.Request) ledger.Result {
	t.Helper()
	res, err := svc.Execute(context.Background(), req)
	if err != nil {
		t.Fatalf("%s %s: %v", req.Kind, req.TxID, err)
	}
	return res
}

func wantCode(t *testing.T, err error, code ledger.Code) {
	t.Helper()
	var le *ledger.Error
	if !errors.As(err, &le) || le.Code != code {
		t.Fatalf("want %s, got %v", code, err)
	}
}

func balance(t *testing.T, player string) int64 {
	t.Helper()
	w, err := svc.Wallet(context.Background(), player)
	if err != nil {
		t.Fatalf("wallet: %v", err)
	}
	return w.Balance
}

func countRows(t *testing.T, query string, args ...any) int64 {
	t.Helper()
	var n int64
	if err := pool.QueryRow(context.Background(), query, args...).Scan(&n); err != nil {
		t.Fatalf("count: %v", err)
	}
	return n
}

func assertBalanced(t *testing.T) {
	t.Helper()
	r, err := svc.Check(context.Background())
	if err != nil {
		t.Fatalf("check: %v", err)
	}
	if !r.Balanced {
		t.Fatalf("ledger not balanced: %+v", r)
	}
}

func bet(player, txID string, amount int64) ledger.Request {
	return ledger.Request{Provider: provider, TxID: txID, PlayerID: player, Kind: ledger.KindBet, Amount: amount, RoundID: "r1"}
}

func follow(kind ledger.Kind, player, txID, betTxID string, amount int64) ledger.Request {
	return ledger.Request{Provider: provider, TxID: txID, PlayerID: player, Kind: kind, Amount: amount, BetTxID: betTxID}
}

func TestDepositWithdrawBetWin(t *testing.T) {
	player := newWallet(t, 10_000)

	if got := mustExec(t, ledger.Request{Provider: ledger.CashierScope, TxID: uid("w"), PlayerID: player, Kind: ledger.KindWithdraw, Amount: 2_500}).Balance; got != 7_500 {
		t.Fatalf("after withdraw: %d", got)
	}
	b := mustExec(t, bet(player, "b1-"+player, 1_000))
	if b.Balance != 6_500 || b.Amount != 1_000 || b.Currency != "USD" {
		t.Fatalf("after bet: %+v", b)
	}
	if got := mustExec(t, follow(ledger.KindWin, player, "w1-"+player, "b1-"+player, 3_000)).Balance; got != 9_500 {
		t.Fatalf("after win: %d", got)
	}
	// A second win on the same bet (e.g. a bonus round) is allowed.
	if got := mustExec(t, follow(ledger.KindWin, player, "w2-"+player, "b1-"+player, 500)).Balance; got != 10_000 {
		t.Fatalf("after second win: %d", got)
	}
	assertBalanced(t)
}

func TestEveryTransactionHasBalancedEntries(t *testing.T) {
	player := newWallet(t, 5_000)
	res := mustExec(t, bet(player, uid("b"), 1_234))

	var n, sum int64
	if err := pool.QueryRow(context.Background(),
		`SELECT count(*), sum(amount)::bigint FROM entries WHERE transaction_id = $1`, res.TransactionID,
	).Scan(&n, &sum); err != nil {
		t.Fatal(err)
	}
	if n != 2 || sum != 0 {
		t.Fatalf("want 2 entries summing to 0, got %d entries summing to %d", n, sum)
	}
}

func TestInsufficientFunds(t *testing.T) {
	player := newWallet(t, 100)
	_, err := svc.Execute(context.Background(), bet(player, uid("b"), 101))
	wantCode(t, err, ledger.CodeInsufficientFunds)
	_, err = svc.Execute(context.Background(), ledger.Request{Provider: ledger.CashierScope, TxID: uid("w"), PlayerID: player, Kind: ledger.KindWithdraw, Amount: 101})
	wantCode(t, err, ledger.CodeInsufficientFunds)
	if got := balance(t, player); got != 100 {
		t.Fatalf("balance changed to %d", got)
	}
	// Spending the exact balance is fine.
	if got := mustExec(t, bet(player, uid("b"), 100)).Balance; got != 0 {
		t.Fatalf("want 0, got %d", got)
	}
}

func TestUnknownPlayer(t *testing.T) {
	_, err := svc.Execute(context.Background(), bet("nobody", uid("b"), 1))
	wantCode(t, err, ledger.CodeUnknownPlayer)
	_, err = svc.Wallet(context.Background(), "nobody")
	wantCode(t, err, ledger.CodeUnknownPlayer)
}

func TestCreateWalletTwice(t *testing.T) {
	player := newWallet(t, 0)
	_, err := svc.CreateWallet(context.Background(), player)
	wantCode(t, err, ledger.CodePlayerExists)
}

func TestIdempotentReplay(t *testing.T) {
	player := newWallet(t, 1_000)
	req := bet(player, uid("b"), 300)

	first := mustExec(t, req)
	second := mustExec(t, req)
	if first.Replayed || !second.Replayed {
		t.Fatalf("replayed flags: first=%v second=%v", first.Replayed, second.Replayed)
	}
	second.Replayed = false
	if first != second {
		t.Fatalf("replay differs:\n first %+v\nsecond %+v", first, second)
	}
	if got := balance(t, player); got != 700 {
		t.Fatalf("money moved more than once: balance %d", got)
	}
	if n := countRows(t, `SELECT count(*) FROM transactions WHERE provider = $1 AND external_id = $2`, provider, req.TxID); n != 1 {
		t.Fatalf("want 1 transaction, got %d", n)
	}
	if n := countRows(t, `SELECT count(*) FROM outbox WHERE payload->>'tx_id' = $1`, req.TxID); n != 1 {
		t.Fatalf("want 1 outbox event, got %d", n)
	}
}

func TestIdempotencyConflict(t *testing.T) {
	player := newWallet(t, 1_000)
	txID := uid("b")
	mustExec(t, bet(player, txID, 300))

	_, err := svc.Execute(context.Background(), bet(player, txID, 301))
	wantCode(t, err, ledger.CodeIdempotencyConflict)

	// The same id reused for a different operation is also a conflict.
	_, err = svc.Execute(context.Background(), follow(ledger.KindWin, player, txID, txID, 300))
	wantCode(t, err, ledger.CodeIdempotencyConflict)

	if got := balance(t, player); got != 700 {
		t.Fatalf("balance %d", got)
	}
}

func TestRejectionIsReplayed(t *testing.T) {
	player := newWallet(t, 100)
	req := bet(player, uid("b"), 500)
	_, err := svc.Execute(context.Background(), req)
	wantCode(t, err, ledger.CodeInsufficientFunds)

	// Even after the wallet is topped up, a retry of the rejected call keeps
	// its original answer: the provider already treated it as rejected.
	mustExec(t, ledger.Request{Provider: ledger.CashierScope, TxID: uid("d"), PlayerID: player, Kind: ledger.KindDeposit, Amount: 1_000})
	_, err = svc.Execute(context.Background(), req)
	wantCode(t, err, ledger.CodeInsufficientFunds)
	if got := balance(t, player); got != 1_100 {
		t.Fatalf("balance %d", got)
	}
}

func TestConcurrentDuplicateCallbacks(t *testing.T) {
	player := newWallet(t, 10_000)
	req := bet(player, uid("b"), 1_000)

	const n = 50
	results := make([]ledger.Result, n)
	errs := make([]error, n)
	var wg sync.WaitGroup
	start := make(chan struct{})
	for i := range n {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			results[i], errs[i] = svc.Execute(context.Background(), req)
		}()
	}
	close(start)
	wg.Wait()

	originals := 0
	for i := range n {
		if errs[i] != nil {
			t.Fatalf("call %d: %v", i, errs[i])
		}
		if !results[i].Replayed {
			originals++
		}
		r := results[i]
		r.Replayed = false
		if r.TransactionID != results[0].TransactionID || r.Balance != 9_000 {
			t.Fatalf("call %d got a different result: %+v", i, r)
		}
	}
	if originals != 1 {
		t.Fatalf("want exactly 1 original, got %d", originals)
	}
	if got := balance(t, player); got != 9_000 {
		t.Fatalf("balance %d", got)
	}
}

func TestConcurrentBetsNeverOverspend(t *testing.T) {
	const (
		funds = 10_000
		stake = 70
		bets  = 300
	)
	player := newWallet(t, funds)

	var accepted, insufficient atomic.Int64
	var wg sync.WaitGroup
	start := make(chan struct{})
	for i := range bets {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			_, err := svc.Execute(context.Background(), bet(player, fmt.Sprintf("%s-b%d", player, i), stake))
			var le *ledger.Error
			switch {
			case err == nil:
				accepted.Add(1)
			case errors.As(err, &le) && le.Code == ledger.CodeInsufficientFunds:
				insufficient.Add(1)
			default:
				t.Errorf("bet %d: %v", i, err)
			}
		}()
	}
	close(start)
	wg.Wait()

	wantAccepted := int64(funds / stake) // 142
	if accepted.Load() != wantAccepted || insufficient.Load() != bets-wantAccepted {
		t.Fatalf("accepted %d, insufficient %d; want %d and %d", accepted.Load(), insufficient.Load(), wantAccepted, bets-wantAccepted)
	}
	if got, want := balance(t, player), funds-wantAccepted*stake; got != want {
		t.Fatalf("final balance %d, want %d", got, want)
	}
	assertBalanced(t)
}

func TestConcurrentMixedTrafficStaysBalanced(t *testing.T) {
	players := make([]string, 5)
	for i := range players {
		players[i] = newWallet(t, 5_000)
	}
	var wg sync.WaitGroup
	for i := range 200 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			p := players[i%len(players)]
			betID := fmt.Sprintf("%s-mix%d", p, i)
			if _, err := svc.Execute(context.Background(), bet(p, betID, int64(10+i))); err != nil {
				return // insufficient funds is expected now and then
			}
			var err error
			switch i % 3 {
			case 0:
				_, err = svc.Execute(context.Background(), follow(ledger.KindWin, p, betID+"-w", betID, int64(5+i)))
			case 1:
				_, err = svc.Execute(context.Background(), follow(ledger.KindRollback, p, betID+"-rb", betID, 0))
			}
			if err != nil {
				t.Errorf("follow-up %d: %v", i, err)
			}
		}()
	}
	wg.Wait()
	assertBalanced(t)
}

func TestProviderRules(t *testing.T) {
	ctx := context.Background()

	t.Run("win for unknown bet is rejected", func(t *testing.T) {
		player := newWallet(t, 1_000)
		_, err := svc.Execute(ctx, follow(ledger.KindWin, player, uid("w"), "no-such-bet", 100))
		wantCode(t, err, ledger.CodeUnknownBet)
		if got := balance(t, player); got != 1_000 {
			t.Fatalf("balance %d", got)
		}
	})

	t.Run("refund for unknown bet is rejected", func(t *testing.T) {
		player := newWallet(t, 1_000)
		_, err := svc.Execute(ctx, follow(ledger.KindRefund, player, uid("rf"), "no-such-bet", 0))
		wantCode(t, err, ledger.CodeUnknownBet)
	})

	t.Run("win for another player's bet is rejected", func(t *testing.T) {
		alice, bob := newWallet(t, 1_000), newWallet(t, 1_000)
		betID := uid("b")
		mustExec(t, bet(alice, betID, 100))
		_, err := svc.Execute(ctx, follow(ledger.KindWin, bob, uid("w"), betID, 100))
		wantCode(t, err, ledger.CodeUnknownBet)
	})

	t.Run("bet from another provider is unknown", func(t *testing.T) {
		player := newWallet(t, 1_000)
		betID := uid("b")
		mustExec(t, bet(player, betID, 100))
		req := follow(ledger.KindWin, player, uid("w"), betID, 100)
		req.Provider = "other-provider"
		_, err := svc.Execute(ctx, req)
		wantCode(t, err, ledger.CodeUnknownBet)
	})

	t.Run("rollback reverses exactly the named bet, once", func(t *testing.T) {
		player := newWallet(t, 1_000)
		keep, undo := uid("b"), uid("b")
		mustExec(t, bet(player, keep, 100))
		mustExec(t, bet(player, undo, 250))

		rb := follow(ledger.KindRollback, player, uid("rb"), undo, 0)
		res := mustExec(t, rb)
		if res.Amount != 250 || res.Balance != 900 {
			t.Fatalf("rollback: %+v", res)
		}
		// Retrying the same rollback is an idempotent replay.
		if again := mustExec(t, rb); !again.Replayed || again.Balance != 900 {
			t.Fatalf("replay: %+v", again)
		}
		// A second rollback under a new id is refused.
		_, err := svc.Execute(ctx, follow(ledger.KindRollback, player, uid("rb"), undo, 0))
		wantCode(t, err, ledger.CodeBetRolledBack)
		if got := balance(t, player); got != 900 {
			t.Fatalf("balance %d, want 900", got)
		}
	})

	t.Run("late win after rollback is rejected", func(t *testing.T) {
		player := newWallet(t, 1_000)
		betID := uid("b")
		mustExec(t, bet(player, betID, 400))
		mustExec(t, follow(ledger.KindRollback, player, uid("rb"), betID, 0))
		_, err := svc.Execute(ctx, follow(ledger.KindWin, player, uid("w"), betID, 800))
		wantCode(t, err, ledger.CodeBetRolledBack)
		if got := balance(t, player); got != 1_000 {
			t.Fatalf("balance %d", got)
		}
	})

	t.Run("refund returns the stake and closes the bet", func(t *testing.T) {
		player := newWallet(t, 1_000)
		betID := uid("b")
		mustExec(t, bet(player, betID, 300))
		if res := mustExec(t, follow(ledger.KindRefund, player, uid("rf"), betID, 0)); res.Amount != 300 || res.Balance != 1_000 {
			t.Fatalf("refund: %+v", res)
		}
		_, err := svc.Execute(ctx, follow(ledger.KindWin, player, uid("w"), betID, 50))
		wantCode(t, err, ledger.CodeBetClosed)
		_, err = svc.Execute(ctx, follow(ledger.KindRefund, player, uid("rf"), betID, 0))
		wantCode(t, err, ledger.CodeBetClosed)
	})

	t.Run("settled bet cannot be rolled back", func(t *testing.T) {
		player := newWallet(t, 1_000)
		betID := uid("b")
		mustExec(t, bet(player, betID, 300))
		mustExec(t, follow(ledger.KindWin, player, uid("w"), betID, 600))
		_, err := svc.Execute(ctx, follow(ledger.KindRollback, player, uid("rb"), betID, 0))
		wantCode(t, err, ledger.CodeBetClosed)
	})

	assertBalanced(t)
}

func TestDatabaseRejectsUnbalancedEntries(t *testing.T) {
	ctx := context.Background()
	player := newWallet(t, 0)
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	var txID int64
	if err := tx.QueryRow(ctx, `
		INSERT INTO transactions (kind, provider, external_id, account_id, amount)
		SELECT 'deposit', 'test', $1, id, 100 FROM accounts WHERE code = $2
		RETURNING id`, uid("raw"), player).Scan(&txID); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(ctx, `
		INSERT INTO entries (transaction_id, account_id, amount)
		SELECT $1, id, 100 FROM accounts WHERE code = $2`, txID, player); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(ctx); err == nil {
		t.Fatal("commit of a one-sided entry succeeded; want the balance trigger to reject it")
	}
}

func TestDatabaseRejectsNegativeBalance(t *testing.T) {
	player := newWallet(t, 100)
	_, err := pool.Exec(context.Background(), `
		UPDATE balances SET balance = -1
		WHERE account_id = (SELECT id FROM accounts WHERE code = $1)`, player)
	if err == nil {
		t.Fatal("negative balance was accepted")
	}
}

func TestEntriesAreAppendOnly(t *testing.T) {
	player := newWallet(t, 100)
	_, err := pool.Exec(context.Background(), `
		UPDATE entries SET amount = amount * 2
		WHERE account_id = (SELECT id FROM accounts WHERE code = $1)`, player)
	if err == nil {
		t.Fatal("entry update was accepted")
	}
}

func TestCheckDetectsDrift(t *testing.T) {
	ctx := context.Background()
	player := newWallet(t, 1_000)
	assertBalanced(t)

	// Tamper with the cached balance behind the ledger's back.
	const tamper = `UPDATE balances SET balance = balance + $2
		WHERE account_id = (SELECT id FROM accounts WHERE code = $1)`
	if _, err := pool.Exec(ctx, tamper, player, 1); err != nil {
		t.Fatal(err)
	}
	r, err := svc.Check(ctx)
	if restoreErr := func() error { _, err := pool.Exec(ctx, tamper, player, -1); return err }(); restoreErr != nil {
		t.Fatalf("restore: %v", restoreErr)
	}
	if err != nil {
		t.Fatal(err)
	}
	if r.Balanced || r.MismatchedBalances != 1 {
		t.Fatalf("check missed the drift: %+v", r)
	}
	assertBalanced(t)
}

func TestRollbackBeforeBet(t *testing.T) {
	ctx := context.Background()
	player := newWallet(t, 1_000)
	betID := uid("late-bet")

	// The rollback arrives first: accepted, nothing to move.
	rb := follow(ledger.KindRollback, player, uid("rb"), betID, 0)
	res := mustExec(t, rb)
	if res.Amount != 0 || res.Balance != 1_000 || res.TransactionID != 0 {
		t.Fatalf("rollback of unseen bet: %+v", res)
	}
	// Its retry replays the same answer.
	if again := mustExec(t, rb); !again.Replayed || again.Balance != 1_000 || again.Amount != 0 {
		t.Fatalf("rollback retry: %+v", again)
	}

	// The bet arrives late: refused, no money moves.
	late := bet(player, betID, 400)
	_, err := svc.Execute(ctx, late)
	wantCode(t, err, ledger.CodeBetRolledBack)
	// And its retries keep being refused.
	_, err = svc.Execute(ctx, late)
	wantCode(t, err, ledger.CodeBetRolledBack)

	// A second rollback under a new id is refused, as for a real bet.
	_, err = svc.Execute(ctx, follow(ledger.KindRollback, player, uid("rb"), betID, 0))
	wantCode(t, err, ledger.CodeBetRolledBack)

	if got := balance(t, player); got != 1_000 {
		t.Fatalf("balance %d, want 1000", got)
	}
	if n := countRows(t, `SELECT count(*) FROM transactions WHERE provider = $1 AND external_id = $2`, provider, betID); n != 0 {
		t.Fatalf("late bet was recorded: %d rows", n)
	}
	assertBalanced(t)
}

func TestRollbackAfterBetWithRetries(t *testing.T) {
	ctx := context.Background()
	player := newWallet(t, 1_000)
	betID := uid("b")
	b := bet(player, betID, 400)
	mustExec(t, b)
	if again := mustExec(t, b); !again.Replayed || again.Balance != 600 {
		t.Fatalf("bet retry: %+v", again)
	}
	rb := follow(ledger.KindRollback, player, uid("rb"), betID, 0)
	if res := mustExec(t, rb); res.Amount != 400 || res.Balance != 1_000 {
		t.Fatalf("rollback: %+v", res)
	}
	if again := mustExec(t, rb); !again.Replayed || again.Balance != 1_000 {
		t.Fatalf("rollback retry: %+v", again)
	}
	// A bet retry after the rollback replays the original acceptance; it
	// does not debit again.
	if again := mustExec(t, b); !again.Replayed || again.Balance != 600 {
		t.Fatalf("bet retry after rollback: %+v", again)
	}
	if got := balance(t, player); got != 1_000 {
		t.Fatalf("balance %d", got)
	}
	_, err := svc.Execute(ctx, follow(ledger.KindWin, player, uid("w"), betID, 10))
	wantCode(t, err, ledger.CodeBetRolledBack)
}

func TestUnknownBetRejectionIsNotSaved(t *testing.T) {
	ctx := context.Background()
	for _, kind := range []ledger.Kind{ledger.KindWin, ledger.KindRefund} {
		t.Run(string(kind), func(t *testing.T) {
			player := newWallet(t, 1_000)
			betID := uid("b")
			amount := int64(0)
			if kind == ledger.KindWin {
				amount = 700
			}
			req := follow(kind, player, uid(string(kind)), betID, amount)

			// Arrives before its bet: rejected, but not remembered...
			_, err := svc.Execute(ctx, req)
			wantCode(t, err, ledger.CodeUnknownBet)

			// ...so the provider's retry succeeds once the bet is there.
			mustExec(t, bet(player, betID, 300))
			res := mustExec(t, req)
			want := map[ledger.Kind]int64{ledger.KindWin: 1_400, ledger.KindRefund: 1_000}[kind]
			if res.Replayed || res.Balance != want {
				t.Fatalf("retry after bet arrived: %+v, want balance %d", res, want)
			}
		})
	}
	assertBalanced(t)
}

func TestTombstoneIsScopedToThePlayer(t *testing.T) {
	tb1, tb2 := newWallet(t, 1_000), newWallet(t, 1_000)
	betID := uid("o")
	mustExec(t, follow(ledger.KindRollback, tb1, uid("rb"), betID, 0))

	// Another player's bet that happens to reuse the id is not blocked.
	if res := mustExec(t, bet(tb2, betID, 300)); res.Balance != 700 {
		t.Fatalf("other player's bet: %+v", res)
	}
	assertBalanced(t)
}

func TestFollowUpOnCancelledBet(t *testing.T) {
	ctx := context.Background()
	player := newWallet(t, 1_000)
	betID := uid("o")
	mustExec(t, follow(ledger.KindRollback, player, uid("rb"), betID, 0))

	_, err := svc.Execute(ctx, follow(ledger.KindWin, player, uid("w"), betID, 500))
	wantCode(t, err, ledger.CodeBetRolledBack)
	_, err = svc.Execute(ctx, follow(ledger.KindRefund, player, uid("rf"), betID, 0))
	wantCode(t, err, ledger.CodeBetRolledBack)
	if got := balance(t, player); got != 1_000 {
		t.Fatalf("balance %d", got)
	}
}

// A rollback racing its own bet must never leave money moved: either the
// bet lands and is reversed, or it is refused.
func TestRollbackRacingItsBet(t *testing.T) {
	for i := range 30 {
		player := newWallet(t, 1_000)
		betID := uid("race")
		var wg sync.WaitGroup
		wg.Add(2)
		go func() {
			defer wg.Done()
			_, _ = svc.Execute(context.Background(), bet(player, betID, 250))
		}()
		go func() {
			defer wg.Done()
			if _, err := svc.Execute(context.Background(), follow(ledger.KindRollback, player, uid("rb"), betID, 0)); err != nil {
				t.Errorf("round %d rollback: %v", i, err)
			}
		}()
		wg.Wait()
		if got := balance(t, player); got != 1_000 {
			t.Fatalf("round %d: balance %d, want 1000", i, got)
		}
	}
	assertBalanced(t)
}
