package ledger

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
)

// CheckReport is the result of reconciling the ledger with itself.
type CheckReport struct {
	Balanced bool `json:"balanced"`
	// Transactions and Entries count the rows checked.
	Transactions int64 `json:"transactions"`
	Entries      int64 `json:"entries"`
	// EntriesSum is the sum of every entry; zero in a sound ledger.
	EntriesSum int64 `json:"entries_sum"`
	// UnbalancedTransactions have entries that do not sum to zero, or fewer
	// than two entries.
	UnbalancedTransactions int64 `json:"unbalanced_transactions"`
	// MismatchedBalances are cached wallet balances that differ from the
	// balance rebuilt from the entries.
	MismatchedBalances int64     `json:"mismatched_balances"`
	CheckedAt          time.Time `json:"checked_at"`
}

// Check rebuilds every wallet balance from the entries and compares it with
// the cached balance, and verifies each transaction sums to zero. It reads
// one consistent snapshot, so it is safe to run under live traffic.
func (s *Service) Check(ctx context.Context) (CheckReport, error) {
	var r CheckReport
	opts := pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly}
	err := s.inTx(ctx, "ledger_check", opts, func(ctx context.Context, tx pgx.Tx) error {
		if err := tx.QueryRow(ctx,
			`SELECT count(*), COALESCE(sum(amount), 0)::bigint FROM entries`,
		).Scan(&r.Entries, &r.EntriesSum); err != nil {
			return fmt.Errorf("sum entries: %w", err)
		}
		if err := tx.QueryRow(ctx, `SELECT count(*) FROM transactions`).Scan(&r.Transactions); err != nil {
			return fmt.Errorf("count transactions: %w", err)
		}
		if err := tx.QueryRow(ctx, `
			SELECT count(*) FROM transactions t
			LEFT JOIN (
				SELECT transaction_id, count(*) AS n, sum(amount) AS total
				FROM entries GROUP BY transaction_id
			) e ON e.transaction_id = t.id
			WHERE e.n IS NULL OR e.n < 2 OR e.total <> 0`,
		).Scan(&r.UnbalancedTransactions); err != nil {
			return fmt.Errorf("find unbalanced transactions: %w", err)
		}
		if err := tx.QueryRow(ctx, `
			SELECT count(*) FROM balances b
			LEFT JOIN (
				SELECT account_id, sum(amount) AS total FROM entries GROUP BY account_id
			) e ON e.account_id = b.account_id
			WHERE b.balance <> COALESCE(e.total, 0)`,
		).Scan(&r.MismatchedBalances); err != nil {
			return fmt.Errorf("compare balances: %w", err)
		}
		return nil
	})
	if err != nil {
		return CheckReport{}, err
	}
	r.Balanced = r.EntriesSum == 0 && r.UnbalancedTransactions == 0 && r.MismatchedBalances == 0
	r.CheckedAt = time.Now().UTC()
	return r, nil
}

// CheckCache serves Check results up to ttl old, and runs one check at a
// time: a full reconciliation scans every entry, so public callers must not
// be able to run it in a loop. A zero ttl disables caching.
type CheckCache struct {
	svc *Service
	ttl time.Duration

	mu     sync.Mutex
	at     time.Time
	report CheckReport
}

// NewCheckCache returns a cache in front of svc.Check.
func NewCheckCache(svc *Service, ttl time.Duration) *CheckCache {
	return &CheckCache{svc: svc, ttl: ttl}
}

// Check returns a report at most ttl old. Its CheckedAt says when the
// check actually ran.
func (c *CheckCache) Check(ctx context.Context) (CheckReport, error) {
	if c.ttl <= 0 {
		return c.svc.Check(ctx)
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.at.IsZero() || time.Since(c.at) >= c.ttl {
		report, err := c.svc.Check(ctx)
		if err != nil {
			return CheckReport{}, err
		}
		c.report, c.at = report, time.Now()
	}
	return c.report, nil
}

// Invalidate drops the cached report, e.g. after the data was reset.
func (c *CheckCache) Invalidate() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.at = time.Time{}
}
