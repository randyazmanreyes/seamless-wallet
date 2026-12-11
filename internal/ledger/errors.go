package ledger

import "fmt"

// Code is a stable, machine-readable rejection reason.
type Code string

// Rejection codes. The HTTP layer maps them to status codes.
const (
	CodeInvalidRequest      Code = "invalid_request"
	CodeUnknownPlayer       Code = "unknown_player"
	CodeUnknownBet          Code = "unknown_bet"
	CodeInsufficientFunds   Code = "insufficient_funds"
	CodeBetRolledBack       Code = "bet_rolled_back"
	CodeBetClosed           Code = "bet_closed"
	CodeIdempotencyConflict Code = "idempotency_conflict"
	CodePlayerExists        Code = "player_exists"
)

// Error is a business rejection: the request was understood and refused.
// Infrastructure failures are returned as plain errors instead.
type Error struct {
	Code    Code   `json:"code"`
	Message string `json:"message"`
}

func (e *Error) Error() string { return fmt.Sprintf("%s: %s", e.Code, e.Message) }

func reject(code Code, format string, args ...any) *Error {
	return &Error{Code: code, Message: fmt.Sprintf(format, args...)}
}

func invalid(msg string) *Error { return &Error{Code: CodeInvalidRequest, Message: msg} }
