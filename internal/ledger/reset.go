package ledger

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// SeedWallet is a wallet created, with this balance, by ResetDemo.
type SeedWallet struct {
	PlayerID string
	Funds    int64
}

// Seed creates the given wallets if they are missing and funds each one
// once. Funding uses fixed tx ids ("seed-<player>"), so running it on every
// start deposits only once.
func (s *Service) Seed(ctx context.Context, wallets []SeedWallet) error {
	for _, sw := range wallets {
		_, err := s.CreateWallet(ctx, sw.PlayerID)
		var le *Error
		exists := errors.As(err, &le) && le.Code == CodePlayerExists
		if err != nil && !exists {
			return fmt.Errorf("create wallet %s: %w", sw.PlayerID, err)
		}
		if sw.Funds == 0 {
			continue
		}
		req := Request{Provider: CashierScope, TxID: "seed-" + sw.PlayerID, PlayerID: sw.PlayerID,
			Kind: KindDeposit, Amount: sw.Funds, seed: true}
		if _, err := s.Execute(ctx, req); err != nil {
			return fmt.Errorf("fund wallet %s: %w", sw.PlayerID, err)
		}
	}
	return nil
}

// ResetDemo wipes every money movement and player wallet and recreates the
// given wallets, all in one database transaction: concurrent requests either
// finish before it or run after it against the fresh data, never against a
// half-reset ledger. System accounts are kept, and ids keep counting up so
// event ids stay unique for the broker's duplicate detection.
func (s *Service) ResetDemo(ctx context.Context, wallets []SeedWallet) error {
	var err error
	for attempt := 1; attempt <= 5; attempt++ {
		err = s.inTx(ctx, "reset_demo", pgx.TxOptions{}, func(ctx context.Context, tx pgx.Tx) error {
			return s.reset(ctx, tx, wallets)
		})
		var pgErr *pgconn.PgError
		if err == nil || !errors.As(err, &pgErr) || (pgErr.Code != "40P01" && pgErr.Code != "40001") {
			return err
		}
		// Deadlock with live traffic: Postgres rolled us back cleanly. Retry.
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(time.Duration(attempt) * 100 * time.Millisecond):
		}
	}
	return fmt.Errorf("reset demo: %w", err)
}

func (s *Service) reset(ctx context.Context, tx pgx.Tx, wallets []SeedWallet) error {
	// Lock in the order requests first touch these tables, so a request in
	// flight finishes instead of deadlocking with us.
	if _, err := tx.Exec(ctx, `LOCK TABLE idempotency_keys, accounts, balances, cancelled_bets,
		transactions, entries, outbox IN ACCESS EXCLUSIVE MODE`); err != nil {
		return fmt.Errorf("lock tables: %w", err)
	}
	// TRUNCATE is a statement-level operation, so the row-level append-only
	// trigger on entries does not fire: this is the one sanctioned wipe.
	if _, err := tx.Exec(ctx, `TRUNCATE entries, transactions, cancelled_bets, idempotency_keys, outbox, balances`); err != nil {
		return fmt.Errorf("truncate: %w", err)
	}
	if _, err := tx.Exec(ctx, `DELETE FROM accounts WHERE kind = 'player'`); err != nil {
		return fmt.Errorf("delete player accounts: %w", err)
	}
	for _, sw := range wallets {
		var id int64
		if err := tx.QueryRow(ctx,
			`INSERT INTO accounts (code, kind) VALUES ($1, 'player') RETURNING id`, sw.PlayerID).Scan(&id); err != nil {
			return fmt.Errorf("create wallet %s: %w", sw.PlayerID, err)
		}
		if _, err := tx.Exec(ctx, `INSERT INTO balances (account_id) VALUES ($1)`, id); err != nil {
			return fmt.Errorf("create balance %s: %w", sw.PlayerID, err)
		}
		if sw.Funds == 0 {
			continue
		}
		_, rejected, err := s.execute(ctx, tx, Request{
			Provider: CashierScope,
			TxID:     "seed-" + sw.PlayerID,
			PlayerID: sw.PlayerID,
			Kind:     KindDeposit,
			Amount:   sw.Funds,
			seed:     true,
		})
		if err != nil {
			return fmt.Errorf("fund wallet %s: %w", sw.PlayerID, err)
		}
		if rejected != nil {
			return fmt.Errorf("fund wallet %s: %w", sw.PlayerID, rejected)
		}
	}
	return nil
}

// DatabaseSize returns the size of the current database in bytes.
func (s *Service) DatabaseSize(ctx context.Context) (int64, error) {
	var n int64
	if err := s.pool.QueryRow(ctx, `SELECT pg_database_size(current_database())`).Scan(&n); err != nil {
		return 0, fmt.Errorf("database size: %w", err)
	}
	return n, nil
}
