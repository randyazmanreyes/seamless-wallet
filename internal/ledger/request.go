// Package ledger implements a double-entry ledger with a seamless-wallet API
// on top: every money movement is one database transaction that writes
// balanced entries, updates the cached player balance, records the
// idempotency outcome and enqueues an outbox event.
package ledger

import (
	"crypto/sha256"
	"fmt"
	"regexp"
	"strconv"
)

// Kind is the type of a money movement.
type Kind string

// Supported money movements.
const (
	KindDeposit  Kind = "deposit"
	KindWithdraw Kind = "withdraw"
	KindBet      Kind = "bet"
	KindWin      Kind = "win"
	KindRefund   Kind = "refund"
	KindRollback Kind = "rollback"
)

// CashierScope is the idempotency scope used for deposits and withdrawals.
const CashierScope = "cashier"

// MaxAmount caps a single movement (in minor units) far below the int64
// limit, so balance arithmetic can never overflow.
const MaxAmount int64 = 100_000_000_000

// SubjectPrefix is the NATS subject prefix of transaction events.
const SubjectPrefix = "wallet.tx."

var idPattern = regexp.MustCompile(`^[A-Za-z0-9._:-]{1,64}$`)

// Request is one wallet operation. Provider and TxID together are the
// idempotency key. Amounts are integer minor units (cents).
type Request struct {
	Provider string
	TxID     string
	PlayerID string
	Kind     Kind
	Amount   int64
	RoundID  string
	BetTxID  string

	// seed marks the service's own seeding deposits, which are exempt from
	// the public demo's credit limits.
	seed bool
}

// Validate checks the request shape. It does not touch the database.
func (r Request) Validate() error {
	switch {
	case !idPattern.MatchString(r.Provider):
		return invalid("provider must be 1-64 characters of [A-Za-z0-9._:-]")
	case !idPattern.MatchString(r.TxID):
		return invalid("tx_id must be 1-64 characters of [A-Za-z0-9._:-]")
	case !idPattern.MatchString(r.PlayerID):
		return invalid("player_id must be 1-64 characters of [A-Za-z0-9._:-]")
	case r.RoundID != "" && !idPattern.MatchString(r.RoundID):
		return invalid("round_id must be 1-64 characters of [A-Za-z0-9._:-]")
	}

	switch r.Kind {
	case KindDeposit, KindWithdraw, KindBet:
		if r.BetTxID != "" {
			return invalid(fmt.Sprintf("bet_tx_id is not allowed for %s", r.Kind))
		}
		return validAmount(r.Amount)
	case KindWin:
		if !idPattern.MatchString(r.BetTxID) {
			return invalid("bet_tx_id is required")
		}
		return validAmount(r.Amount)
	case KindRefund, KindRollback:
		if !idPattern.MatchString(r.BetTxID) {
			return invalid("bet_tx_id is required")
		}
		if r.Amount != 0 {
			return invalid(fmt.Sprintf("amount is not allowed for %s: the bet's stake is returned", r.Kind))
		}
		return nil
	default:
		return invalid(fmt.Sprintf("unknown kind %q", r.Kind))
	}
}

func validAmount(a int64) error {
	if a <= 0 || a > MaxAmount {
		return invalid(fmt.Sprintf("amount must be an integer number of minor units between 1 and %d", MaxAmount))
	}
	return nil
}

// fingerprint identifies the payload behind an idempotency key, so a reused
// key with a different payload can be told apart from an honest retry.
func (r Request) fingerprint() []byte {
	h := sha256.New()
	for _, f := range []string{string(r.Kind), r.PlayerID, strconv.FormatInt(r.Amount, 10), r.RoundID, r.BetTxID} {
		h.Write([]byte(f))
		h.Write([]byte{0})
	}
	return h.Sum(nil)
}

// Result is the outcome of a successful operation. Retries of the same
// request get an identical Result with Replayed set. TransactionID is zero
// when no money moved (a rollback of a bet that never arrived).
type Result struct {
	TransactionID int64  `json:"transaction_id,omitempty"`
	TxID          string `json:"tx_id"`
	PlayerID      string `json:"player_id"`
	Kind          Kind   `json:"kind"`
	Amount        int64  `json:"amount"`
	Balance       int64  `json:"balance"`
	Currency      string `json:"currency"`
	Note          string `json:"note,omitempty"`
	Replayed      bool   `json:"-"`
}

// Event is the payload published to NATS for each committed transaction.
type Event struct {
	TransactionID int64  `json:"transaction_id"`
	Kind          Kind   `json:"kind"`
	Provider      string `json:"provider"`
	TxID          string `json:"tx_id"`
	PlayerID      string `json:"player_id"`
	Amount        int64  `json:"amount"`
	Balance       int64  `json:"balance"`
	Currency      string `json:"currency"`
	OccurredAt    string `json:"occurred_at"`
}
