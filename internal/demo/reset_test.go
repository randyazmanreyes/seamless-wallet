package demo

import (
	"testing"
	"time"
)

func TestNextRun(t *testing.T) {
	at := func(s string) time.Time {
		v, err := time.Parse(time.RFC3339, s)
		if err != nil {
			t.Fatal(err)
		}
		return v
	}
	tests := []struct{ now, want string }{
		{"2026-12-12T01:00:00Z", "2026-12-12T03:00:00Z"},
		{"2026-12-12T03:00:00Z", "2026-12-13T03:00:00Z"}, // exactly now: next day
		{"2026-12-12T23:59:00Z", "2026-12-13T03:00:00Z"},
		{"2026-12-31T05:00:00Z", "2027-01-01T03:00:00Z"},
		{"2026-12-12T10:00:00+08:00", "2026-12-12T03:00:00Z"}, // 02:00 UTC
	}
	for _, tc := range tests {
		got := NextRun(at(tc.now), 3, 0)
		if !got.Equal(at(tc.want)) {
			t.Errorf("NextRun(%s) = %s, want %s", tc.now, got, tc.want)
		}
	}
}

func TestParseClock(t *testing.T) {
	if h, m, err := ParseClock("03:30"); err != nil || h != 3 || m != 30 {
		t.Fatalf("got %d:%d %v", h, m, err)
	}
	for _, bad := range []string{"3am", "24:00", "", "03:60"} {
		if _, _, err := ParseClock(bad); err == nil {
			t.Errorf("%q accepted", bad)
		}
	}
}
