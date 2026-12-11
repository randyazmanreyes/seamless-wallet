package ledger

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"unicode/utf8"

	"github.com/jackc/pgx/v5"
)

// Wallet is a player's current balance in minor units.
type Wallet struct {
	PlayerID string `json:"player_id"`
	Balance  int64  `json:"balance"`
	Currency string `json:"currency"`
}

// CreateWallet opens an empty wallet. It fails with CodePlayerExists if the
// player already has one.
func (s *Service) CreateWallet(ctx context.Context, playerID string) (Wallet, error) {
	if !idPattern.MatchString(playerID) {
		return Wallet{}, invalid("player_id must be 1-64 characters of [A-Za-z0-9._:-]")
	}
	w := Wallet{PlayerID: playerID}
	var created bool
	err := s.inTx(ctx, "create_wallet", pgx.TxOptions{}, func(ctx context.Context, tx pgx.Tx) error {
		var id int64
		err := tx.QueryRow(ctx,
			`INSERT INTO accounts (code, kind) VALUES ($1, 'player') ON CONFLICT (code) DO NOTHING RETURNING id, currency`,
			playerID).Scan(&id, &w.Currency)
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		if err != nil {
			return fmt.Errorf("insert account: %w", err)
		}
		if _, err := tx.Exec(ctx, `INSERT INTO balances (account_id) VALUES ($1)`, id); err != nil {
			return fmt.Errorf("insert balance: %w", err)
		}
		created = true
		return nil
	})
	if err != nil {
		return Wallet{}, err
	}
	if !created {
		return Wallet{}, reject(CodePlayerExists, "player %q already has a wallet", playerID)
	}
	return w, nil
}

// Wallet returns one player's balance.
func (s *Service) Wallet(ctx context.Context, playerID string) (Wallet, error) {
	if !idPattern.MatchString(playerID) {
		return Wallet{}, invalid("player_id must be 1-64 characters of [A-Za-z0-9._:-]")
	}
	w := Wallet{PlayerID: playerID}
	err := s.pool.QueryRow(ctx, `
		SELECT a.currency, b.balance
		FROM accounts a JOIN balances b ON b.account_id = a.id
		WHERE a.code = $1 AND a.kind = 'player'`, playerID).Scan(&w.Currency, &w.Balance)
	if errors.Is(err, pgx.ErrNoRows) {
		return Wallet{}, reject(CodeUnknownPlayer, "player %q has no wallet", playerID)
	}
	if err != nil {
		return Wallet{}, fmt.Errorf("load wallet: %w", err)
	}
	return w, nil
}

// Wallets lists up to limit wallets, newest first, whose player id
// contains query (all wallets if query is empty), plus the total number of
// matches.
func (s *Service) Wallets(ctx context.Context, query string, limit int) ([]Wallet, int64, error) {
	if len(query) > 64 || !utf8.ValidString(query) || strings.ContainsRune(query, 0) {
		return nil, 0, invalid("search query must be valid UTF-8 text of at most 64 bytes")
	}
	const match = `a.kind = 'player' AND ($1 = '' OR strpos(lower(a.code), lower($1)) > 0)`
	var total int64
	if err := s.pool.QueryRow(ctx, `SELECT count(*) FROM accounts a WHERE `+match, query).Scan(&total); err != nil {
		return nil, 0, fmt.Errorf("count wallets: %w", err)
	}
	rows, err := s.pool.Query(ctx, `
		SELECT a.code, a.currency, b.balance
		FROM accounts a JOIN balances b ON b.account_id = a.id
		WHERE `+match+`
		ORDER BY a.id DESC
		LIMIT $2`, query, limit)
	if err != nil {
		return nil, 0, fmt.Errorf("list wallets: %w", err)
	}
	wallets, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (Wallet, error) {
		var w Wallet
		err := row.Scan(&w.PlayerID, &w.Currency, &w.Balance)
		return w, err
	})
	if err != nil {
		return nil, 0, fmt.Errorf("scan wallets: %w", err)
	}
	return wallets, total, nil
}

// RunMovements reports how many of the given transactions exist and what
// they did, in total, to one player's wallet. Other traffic on the wallet
// does not affect the answer.
func (s *Service) RunMovements(ctx context.Context, playerID string, transactionIDs []int64) (count, total int64, err error) {
	err = s.pool.QueryRow(ctx, `
		SELECT count(DISTINCT e.transaction_id), COALESCE(sum(e.amount), 0)::bigint
		FROM entries e JOIN accounts a ON a.id = e.account_id
		WHERE e.transaction_id = ANY($1) AND a.code = $2`,
		transactionIDs, playerID).Scan(&count, &total)
	if err != nil {
		return 0, 0, fmt.Errorf("sum run movements: %w", err)
	}
	return count, total, nil
}
