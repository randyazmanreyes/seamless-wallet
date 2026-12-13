package ledger

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
)

// System account codes created by the first migration.
const (
	HouseAccount   = "system:house"
	CashierAccount = "system:cashier"
)

type betStatus string

const (
	statusOpen       betStatus = "open"
	statusSettled    betStatus = "settled"
	statusRefunded   betStatus = "refunded"
	statusRolledBack betStatus = "rolled_back"
)

// Service posts wallet operations to the ledger.
type Service struct {
	pool      *pgxpool.Pool
	tracer    trace.Tracer
	houseID   int64
	cashierID int64
	limits    Limits
}

// Limits cap credits for a public demo. Zero means no limit.
type Limits struct {
	// MaxCredit caps the amount of one deposit or win.
	MaxCredit int64
	// MaxBalance caps a wallet's balance after a deposit or win. Refunds
	// and rollbacks only return a player's own stake and are never capped.
	MaxBalance int64
}

// SetLimits sets credit limits. Call it before serving traffic.
func (s *Service) SetLimits(l Limits) { s.limits = l }

func (s *Service) checkCredit(w wallet, amount int64) *Error {
	if s.limits.MaxCredit > 0 && amount > s.limits.MaxCredit {
		return reject(CodeCreditLimit, "a single deposit or win may be at most %d in this demo", s.limits.MaxCredit)
	}
	if s.limits.MaxBalance > 0 && w.balance+amount > s.limits.MaxBalance {
		return reject(CodeBalanceLimit, "a wallet may hold at most %d in this demo", s.limits.MaxBalance)
	}
	return nil
}

// NewService loads the system account ids and returns a ready Service.
func NewService(ctx context.Context, pool *pgxpool.Pool) (*Service, error) {
	s := &Service{pool: pool, tracer: otel.Tracer("github.com/randyazmanreyes/seamless-wallet/internal/ledger")}
	err := pool.QueryRow(ctx,
		`SELECT (SELECT id FROM accounts WHERE code = $1), (SELECT id FROM accounts WHERE code = $2)`,
		HouseAccount, CashierAccount,
	).Scan(&s.houseID, &s.cashierID)
	if err != nil {
		return nil, fmt.Errorf("load system accounts (are migrations applied?): %w", err)
	}
	return s, nil
}

// inTx runs fn in one database transaction with its own trace span. fn's
// error rolls the transaction back; nil commits it.
func (s *Service) inTx(ctx context.Context, name string, opts pgx.TxOptions, fn func(context.Context, pgx.Tx) error) error {
	ctx, span := s.tracer.Start(ctx, "db.tx "+name,
		trace.WithSpanKind(trace.SpanKindClient),
		trace.WithAttributes(attribute.String("db.system", "postgresql")),
	)
	defer span.End()

	err := pgx.BeginTxFunc(ctx, s.pool, opts, func(tx pgx.Tx) error { return fn(ctx, tx) })
	if err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, err.Error())
	}
	return err
}

// Execute validates and applies one wallet operation exactly once per
// (Provider, TxID). A business rejection is returned as *Error and is also
// remembered, so a retry gets the same rejection.
func (s *Service) Execute(ctx context.Context, req Request) (Result, error) {
	if err := req.Validate(); err != nil {
		return Result{}, err
	}

	var (
		res      Result
		rejected *Error
	)
	err := s.inTx(ctx, string(req.Kind), pgx.TxOptions{}, func(ctx context.Context, tx pgx.Tx) error {
		var err error
		res, rejected, err = s.execute(ctx, tx, req)
		return err
	})
	if err != nil {
		return Result{}, err
	}
	if rejected != nil {
		trace.SpanFromContext(ctx).SetAttributes(attribute.String("wallet.rejected", string(rejected.Code)))
		return Result{}, rejected
	}
	return res, nil
}

type outcome struct {
	Result *Result `json:"result,omitempty"`
	Error  *Error  `json:"error,omitempty"`
}

func (s *Service) execute(ctx context.Context, tx pgx.Tx, req Request) (Result, *Error, error) {
	fp := req.fingerprint()

	// A concurrent duplicate blocks on this insert until the first request
	// commits, then sees the conflict and replays the saved outcome.
	tag, err := tx.Exec(ctx,
		`INSERT INTO idempotency_keys (scope, key, request_hash) VALUES ($1, $2, $3) ON CONFLICT DO NOTHING`,
		req.Provider, req.TxID, fp)
	if err != nil {
		return Result{}, nil, fmt.Errorf("claim idempotency key: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return replay(ctx, tx, req, fp)
	}

	res, rejected, err := s.apply(ctx, tx, req)
	if err != nil {
		return Result{}, nil, err
	}
	if rejected != nil && rejected.Code == CodeUnknownBet {
		// The bet may still be on its way. Forget the key so the provider's
		// retry is evaluated again instead of replaying this rejection.
		if _, err := tx.Exec(ctx,
			`DELETE FROM idempotency_keys WHERE scope = $1 AND key = $2`,
			req.Provider, req.TxID); err != nil {
			return Result{}, nil, fmt.Errorf("release idempotency key: %w", err)
		}
		return Result{}, rejected, nil
	}

	out := outcome{Error: rejected}
	if rejected == nil {
		out.Result = &res
	}
	raw, err := json.Marshal(out)
	if err != nil {
		return Result{}, nil, fmt.Errorf("encode outcome: %w", err)
	}
	if _, err := tx.Exec(ctx,
		`UPDATE idempotency_keys SET response = $3 WHERE scope = $1 AND key = $2`,
		req.Provider, req.TxID, raw); err != nil {
		return Result{}, nil, fmt.Errorf("save outcome: %w", err)
	}

	if rejected == nil && res.TransactionID != 0 {
		if err := enqueue(ctx, tx, req, res); err != nil {
			return Result{}, nil, err
		}
	}
	return res, rejected, nil
}

func replay(ctx context.Context, tx pgx.Tx, req Request, fp []byte) (Result, *Error, error) {
	var (
		storedHash []byte
		raw        []byte
	)
	err := tx.QueryRow(ctx,
		`SELECT request_hash, response FROM idempotency_keys WHERE scope = $1 AND key = $2`,
		req.Provider, req.TxID).Scan(&storedHash, &raw)
	if err != nil {
		return Result{}, nil, fmt.Errorf("load idempotency key: %w", err)
	}
	if !bytes.Equal(storedHash, fp) {
		return Result{}, reject(CodeIdempotencyConflict,
			"tx_id %q was already used with a different payload", req.TxID), nil
	}
	if raw == nil {
		return Result{}, nil, fmt.Errorf("idempotency key %s/%s has no saved outcome", req.Provider, req.TxID)
	}

	var out outcome
	if err := json.Unmarshal(raw, &out); err != nil {
		return Result{}, nil, fmt.Errorf("decode saved outcome: %w", err)
	}
	if out.Error != nil {
		return Result{}, out.Error, nil
	}
	if out.Result == nil {
		return Result{}, nil, errors.New("saved outcome is empty")
	}
	res := *out.Result
	res.Replayed = true
	return res, nil, nil
}

type wallet struct {
	accountID int64
	playerID  string
	currency  string
	balance   int64
}

// apply performs every check before its first write, so a rejection leaves
// nothing behind except the saved outcome.
func (s *Service) apply(ctx context.Context, tx pgx.Tx, req Request) (Result, *Error, error) {
	w := wallet{playerID: req.PlayerID}
	// Locking the player's balance row serialises all money movements of
	// that wallet; other wallets are unaffected.
	err := tx.QueryRow(ctx, `
		SELECT a.id, a.currency, b.balance
		FROM accounts a JOIN balances b ON b.account_id = a.id
		WHERE a.code = $1 AND a.kind = 'player'
		FOR UPDATE OF b`, req.PlayerID).Scan(&w.accountID, &w.currency, &w.balance)
	if errors.Is(err, pgx.ErrNoRows) {
		return Result{}, reject(CodeUnknownPlayer, "player %q has no wallet", req.PlayerID), nil
	}
	if err != nil {
		return Result{}, nil, fmt.Errorf("lock wallet: %w", err)
	}

	switch req.Kind {
	case KindDeposit:
		if rejected := s.checkCredit(w, req.Amount); rejected != nil && !req.seed {
			return Result{}, rejected, nil
		}
		res, err := s.post(ctx, tx, w, req, req.Amount, s.cashierID, nil)
		return res, nil, err

	case KindWithdraw, KindBet:
		if req.Kind == KindBet {
			if err := lockBetID(ctx, tx, req.Provider, req.TxID); err != nil {
				return Result{}, nil, err
			}
			cancelled, err := isCancelled(ctx, tx, req.Provider, req.TxID, w.accountID)
			if err != nil {
				return Result{}, nil, err
			}
			if cancelled {
				return Result{}, reject(CodeBetRolledBack, "bet %q was rolled back before it arrived", req.TxID), nil
			}
		}
		if w.balance < req.Amount {
			return Result{}, reject(CodeInsufficientFunds,
				"balance %d is less than %d", w.balance, req.Amount), nil
		}
		counter := s.cashierID
		if req.Kind == KindBet {
			counter = s.houseID
		}
		res, err := s.post(ctx, tx, w, req, -req.Amount, counter, nil)
		return res, nil, err

	case KindWin, KindRefund, KindRollback:
		if err := lockBetID(ctx, tx, req.Provider, req.BetTxID); err != nil {
			return Result{}, nil, err
		}
		var (
			betID     int64
			betAmount int64
			status    *betStatus
			kind      Kind
			accountID int64
		)
		err := tx.QueryRow(ctx, `
			SELECT id, amount, status, kind, account_id FROM transactions
			WHERE provider = $1 AND external_id = $2
			FOR UPDATE`, req.Provider, req.BetTxID).Scan(&betID, &betAmount, &status, &kind, &accountID)
		unseen := errors.Is(err, pgx.ErrNoRows)
		if err != nil && !unseen {
			return Result{}, nil, fmt.Errorf("lock bet: %w", err)
		}
		if unseen {
			cancelled, err := isCancelled(ctx, tx, req.Provider, req.BetTxID, w.accountID)
			if err != nil {
				return Result{}, nil, err
			}
			if cancelled {
				return Result{}, reject(CodeBetRolledBack, "bet was rolled back"), nil
			}
			if req.Kind == KindRollback {
				return s.cancelUnseenBet(ctx, tx, w, req)
			}
		}
		if unseen || kind != KindBet || accountID != w.accountID || status == nil {
			return Result{}, reject(CodeUnknownBet,
				"no bet %q for player %q", req.BetTxID, req.PlayerID), nil
		}

		next, rejected := betTransition(req.Kind, *status)
		if rejected != nil {
			return Result{}, rejected, nil
		}
		amount := req.Amount
		if req.Kind != KindWin {
			amount = betAmount
		} else if rejected := s.checkCredit(w, amount); rejected != nil {
			return Result{}, rejected, nil
		}
		res, err := s.post(ctx, tx, w, req, amount, s.houseID, &betID)
		if err != nil {
			return Result{}, nil, err
		}
		if _, err := tx.Exec(ctx, `UPDATE transactions SET status = $1 WHERE id = $2`, next, betID); err != nil {
			return Result{}, nil, fmt.Errorf("update bet status: %w", err)
		}
		return res, nil, nil
	}
	return Result{}, nil, fmt.Errorf("unhandled kind %q", req.Kind)
}

// lockBetID serialises everything that concerns one provider bet id for the
// rest of the transaction: the bet itself, and a rollback that may overtake
// it, even when they name different players. Ids cannot contain '/'.
func lockBetID(ctx context.Context, tx pgx.Tx, provider, betTxID string) error {
	if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtextextended($1 || '/' || $2, 0))`, provider, betTxID); err != nil {
		return fmt.Errorf("lock bet id: %w", err)
	}
	return nil
}

func isCancelled(ctx context.Context, tx pgx.Tx, provider, betTxID string, accountID int64) (bool, error) {
	var cancelled bool
	err := tx.QueryRow(ctx, `
		SELECT EXISTS (SELECT 1 FROM cancelled_bets
		WHERE provider = $1 AND bet_tx_id = $2 AND account_id = $3)`,
		provider, betTxID, accountID).Scan(&cancelled)
	if err != nil {
		return false, fmt.Errorf("check cancelled bets: %w", err)
	}
	return cancelled, nil
}

// cancelUnseenBet accepts a rollback for a bet that has not arrived: no
// money moves, and a marker makes sure the bet is refused if it turns up.
func (s *Service) cancelUnseenBet(ctx context.Context, tx pgx.Tx, w wallet, req Request) (Result, *Error, error) {
	tag, err := tx.Exec(ctx, `
		INSERT INTO cancelled_bets (provider, bet_tx_id, account_id, rollback_tx_id)
		VALUES ($1, $2, $3, $4) ON CONFLICT DO NOTHING`,
		req.Provider, req.BetTxID, w.accountID, req.TxID)
	if err != nil {
		return Result{}, nil, fmt.Errorf("record cancelled bet: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return Result{}, reject(CodeBetRolledBack, "bet was rolled back"), nil
	}
	return Result{
		TxID:     req.TxID,
		PlayerID: w.playerID,
		Kind:     KindRollback,
		Balance:  w.balance,
		Currency: w.currency,
		Note:     "bet not seen yet; it will be refused if it arrives",
	}, nil, nil
}

// betTransition returns the bet's next status for a follow-up call, or why
// the call is not allowed. Several wins per bet are allowed (bonus rounds);
// refund and rollback only apply to a bet that has not been settled.
func betTransition(k Kind, current betStatus) (betStatus, *Error) {
	if current == statusRolledBack {
		return "", reject(CodeBetRolledBack, "bet was rolled back")
	}
	switch k {
	case KindWin:
		if current == statusRefunded {
			return "", reject(CodeBetClosed, "bet was refunded")
		}
		return statusSettled, nil
	case KindRefund:
		if current != statusOpen {
			return "", reject(CodeBetClosed, "bet is already %s", current)
		}
		return statusRefunded, nil
	case KindRollback:
		if current != statusOpen {
			return "", reject(CodeBetClosed, "bet is already %s", current)
		}
		return statusRolledBack, nil
	}
	return "", invalid(fmt.Sprintf("%s does not reference a bet", k))
}

// post writes the transaction, its two balancing entries and the new cached
// balance. delta is the signed change to the player's wallet.
func (s *Service) post(ctx context.Context, tx pgx.Tx, w wallet, req Request, delta, counterAccount int64, betID *int64) (Result, error) {
	amount := delta
	if amount < 0 {
		amount = -amount
	}
	var status *betStatus
	if req.Kind == KindBet {
		open := statusOpen
		status = &open
	}

	var txID int64
	err := tx.QueryRow(ctx, `
		INSERT INTO transactions (kind, provider, external_id, account_id, amount, round_id, bet_id, status)
		VALUES ($1, $2, $3, $4, $5, NULLIF($6, ''), $7, $8)
		RETURNING id`,
		req.Kind, req.Provider, req.TxID, w.accountID, amount, req.RoundID, betID, status).Scan(&txID)
	if err != nil {
		return Result{}, fmt.Errorf("insert transaction: %w", err)
	}

	if _, err := tx.Exec(ctx,
		`INSERT INTO entries (transaction_id, account_id, amount) VALUES ($1, $2, $3), ($1, $4, $5)`,
		txID, w.accountID, delta, counterAccount, -delta); err != nil {
		return Result{}, fmt.Errorf("insert entries: %w", err)
	}

	var balance int64
	if err := tx.QueryRow(ctx,
		`UPDATE balances SET balance = balance + $1, updated_at = now() WHERE account_id = $2 RETURNING balance`,
		delta, w.accountID).Scan(&balance); err != nil {
		return Result{}, fmt.Errorf("update balance: %w", err)
	}

	return Result{
		TransactionID: txID,
		TxID:          req.TxID,
		PlayerID:      w.playerID,
		Kind:          req.Kind,
		Amount:        amount,
		Balance:       balance,
		Currency:      w.currency,
	}, nil
}

func enqueue(ctx context.Context, tx pgx.Tx, req Request, res Result) error {
	payload, err := json.Marshal(Event{
		TransactionID: res.TransactionID,
		Kind:          res.Kind,
		Provider:      req.Provider,
		TxID:          res.TxID,
		PlayerID:      res.PlayerID,
		Amount:        res.Amount,
		Balance:       res.Balance,
		Currency:      res.Currency,
		OccurredAt:    time.Now().UTC().Format(time.RFC3339Nano),
	})
	if err != nil {
		return fmt.Errorf("encode event: %w", err)
	}
	if _, err := tx.Exec(ctx,
		`INSERT INTO outbox (subject, payload) VALUES ($1, $2)`,
		SubjectPrefix+string(res.Kind), payload); err != nil {
		return fmt.Errorf("enqueue event: %w", err)
	}
	return nil
}
