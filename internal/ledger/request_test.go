package ledger

import (
	"bytes"
	"errors"
	"testing"
)

func TestValidate(t *testing.T) {
	base := Request{Provider: "demo-provider", TxID: "t1", PlayerID: "alice", Kind: KindBet, Amount: 100}
	tests := []struct {
		name   string
		mutate func(*Request)
		ok     bool
	}{
		{"valid bet", func(*Request) {}, true},
		{"valid win", func(r *Request) { r.Kind, r.BetTxID = KindWin, "b1" }, true},
		{"valid rollback", func(r *Request) { r.Kind, r.BetTxID, r.Amount = KindRollback, "b1", 0 }, true},
		{"zero amount", func(r *Request) { r.Amount = 0 }, false},
		{"negative amount", func(r *Request) { r.Amount = -5 }, false},
		{"amount over cap", func(r *Request) { r.Amount = MaxAmount + 1 }, false},
		{"amount at cap", func(r *Request) { r.Amount = MaxAmount }, true},
		{"missing tx id", func(r *Request) { r.TxID = "" }, false},
		{"tx id with space", func(r *Request) { r.TxID = "a b" }, false},
		{"tx id too long", func(r *Request) { r.TxID = string(bytes.Repeat([]byte("x"), 65)) }, false},
		{"missing player", func(r *Request) { r.PlayerID = "" }, false},
		{"bad round id", func(r *Request) { r.RoundID = "r/1" }, false},
		{"unknown kind", func(r *Request) { r.Kind = "jackpot" }, false},
		{"bet with bet ref", func(r *Request) { r.BetTxID = "b1" }, false},
		{"win without bet ref", func(r *Request) { r.Kind = KindWin }, false},
		{"refund with amount", func(r *Request) { r.Kind, r.BetTxID = KindRefund, "b1" }, false},
		{"rollback without bet ref", func(r *Request) { r.Kind, r.Amount = KindRollback, 0 }, false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			r := base
			tc.mutate(&r)
			err := r.Validate()
			if tc.ok {
				if err != nil {
					t.Fatalf("want valid, got %v", err)
				}
				return
			}
			var le *Error
			if !errors.As(err, &le) || le.Code != CodeInvalidRequest {
				t.Fatalf("want invalid_request, got %v", err)
			}
		})
	}
}

func TestFingerprint(t *testing.T) {
	a := Request{Provider: "p", TxID: "t", PlayerID: "alice", Kind: KindBet, Amount: 100, RoundID: "r"}
	if !bytes.Equal(a.fingerprint(), a.fingerprint()) {
		t.Fatal("fingerprint is not stable")
	}
	for name, b := range map[string]Request{
		"amount": {Provider: "p", TxID: "t", PlayerID: "alice", Kind: KindBet, Amount: 101, RoundID: "r"},
		"kind":   {Provider: "p", TxID: "t", PlayerID: "alice", Kind: KindWithdraw, Amount: 100, RoundID: "r"},
		"player": {Provider: "p", TxID: "t", PlayerID: "bob", Kind: KindBet, Amount: 100, RoundID: "r"},
		// Field boundaries matter: "alice"+"1" must differ from "alice1"+"".
		"shifted": {Provider: "p", TxID: "t", PlayerID: "alice1", Kind: KindBet, Amount: 100, RoundID: ""},
	} {
		if bytes.Equal(a.fingerprint(), b.fingerprint()) {
			t.Errorf("fingerprint ignores a change in %s", name)
		}
	}
}

func TestBetTransition(t *testing.T) {
	tests := []struct {
		kind    Kind
		current betStatus
		next    betStatus
		code    Code
	}{
		{KindWin, statusOpen, statusSettled, ""},
		{KindWin, statusSettled, statusSettled, ""},
		{KindWin, statusRefunded, "", CodeBetClosed},
		{KindWin, statusRolledBack, "", CodeBetRolledBack},
		{KindRefund, statusOpen, statusRefunded, ""},
		{KindRefund, statusSettled, "", CodeBetClosed},
		{KindRefund, statusRolledBack, "", CodeBetRolledBack},
		{KindRollback, statusOpen, statusRolledBack, ""},
		{KindRollback, statusSettled, "", CodeBetClosed},
		{KindRollback, statusRefunded, "", CodeBetClosed},
		{KindRollback, statusRolledBack, "", CodeBetRolledBack},
	}
	for _, tc := range tests {
		t.Run(string(tc.kind)+"/"+string(tc.current), func(t *testing.T) {
			next, rej := betTransition(tc.kind, tc.current)
			if tc.code == "" {
				if rej != nil || next != tc.next {
					t.Fatalf("want %s, got %s (%v)", tc.next, next, rej)
				}
				return
			}
			if rej == nil || rej.Code != tc.code {
				t.Fatalf("want %s, got %v", tc.code, rej)
			}
		})
	}
}
