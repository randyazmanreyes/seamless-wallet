package api

import (
	"encoding/json"
	"testing"
)

func TestCheckKeys(t *testing.T) {
	fields := map[string]bool{"a": true, "b": true, "amount": true}
	tests := []struct {
		body string
		ok   bool
	}{
		{`{"a":1,"b":2}`, true},
		{`{"a":1,"a":2}`, false},
		{`{"amount":1,"AMOUNT":7777}`, false},   // case-insensitive duplicate
		{`{"Amount":1}`, false},                 // not an exact field name
		{`{"amount":1,"ſamount":2}`, false},     // unknown key
		{`{"c":1}`, false},                      // unknown key
		{`{"a":{"x":1},"b":{"x":2}}`, true},     // same key in sibling objects
		{`{"a":{"x":1,"X":2}}`, false},          // nested duplicate
		{`{"a":[{"x":1},{"x":1}],"b":1}`, true}, // array elements are separate objects
		{`{"a":[1,2],"a":[3]}`, false},
		{`{"a":"b","b":"a"}`, true}, // string values are not keys
		{`{"a":`, true},             // syntax errors are left to the decoder
	}
	for _, tc := range tests {
		err := checkKeys([]byte(tc.body), fields)
		if (err == nil) != tc.ok {
			t.Errorf("%s: got %v", tc.body, err)
		}
	}
}

func TestJSONFields(t *testing.T) {
	var v struct {
		A int `json:"a"`
		B int `json:"b,omitempty"`
		C int `json:"-"`
		D int
	}
	got := jsonFields(&v)
	if len(got) != 2 || !got["a"] || !got["b"] {
		t.Fatalf("got %v", got)
	}
}

func TestWrongTypeMessageNamesTheExpectedType(t *testing.T) {
	cases := map[string]string{
		`{"tx_id":"t1","player_id":"alice","amount":"100","round_id":"r1"}`:  `field "amount" has the wrong type (amounts are integers in minor units)`,
		`{"tx_id":"t1","player_id":"alice","amount":100,"round_id":{"a":1}}`: `field "round_id" has the wrong type (must be a string)`,
	}
	for body, want := range cases {
		var req struct {
			TxID     string `json:"tx_id"`
			PlayerID string `json:"player_id"`
			Amount   int64  `json:"amount"`
			RoundID  string `json:"round_id"`
		}
		err := json.Unmarshal([]byte(body), &req)
		if got := describeJSONError(err); got != want {
			t.Errorf("body %s:\n got  %s\n want %s", body, got, want)
		}
	}
}
