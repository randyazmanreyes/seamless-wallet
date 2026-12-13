package clientip

import (
	"net/http/httptest"
	"testing"
)

func TestIP(t *testing.T) {
	tests := []struct {
		name, trusted, peer, xff, want string
	}{
		{"no proxies: XFF ignored", "", "203.0.113.7:5000", "1.2.3.4", "203.0.113.7"},
		{"untrusted peer: XFF ignored", "10.0.0.0/8", "203.0.113.7:5000", "1.2.3.4", "203.0.113.7"},
		{"trusted peer: client from XFF", "10.0.0.0/8", "10.0.0.2:5000", "198.51.100.9", "198.51.100.9"},
		{"spoofed left entries are skipped", "10.0.0.0/8", "10.0.0.2:5000", "6.6.6.6, 198.51.100.9", "198.51.100.9"},
		{"chain of trusted proxies", "10.0.0.0/8", "10.0.0.2:5000", "198.51.100.9, 10.0.0.5", "198.51.100.9"},
		{"trusted peer without XFF", "10.0.0.0/8", "10.0.0.2:5000", "", "10.0.0.2"},
		{"garbage XFF falls back to peer", "10.0.0.0/8", "10.0.0.2:5000", "not-an-ip", "10.0.0.2"},
		{"bare address as trusted proxy", "10.0.0.2", "10.0.0.2:5000", "198.51.100.9", "198.51.100.9"},
		{"ipv6 peer", "", "[2001:db8::1]:5000", "1.2.3.4", "2001:db8::1"},
		{"ipv6 client in XFF", "10.0.0.0/8", "10.0.0.2:5000", "2001:db8::7", "2001:db8::7"},
		{"ipv4-mapped client in XFF", "10.0.0.0/8", "10.0.0.2:5000", "::ffff:198.51.100.9", "198.51.100.9"},
		{"all hops trusted: leftmost hop", "10.0.0.0/8", "10.0.0.2:5000", "10.0.0.9, 10.0.0.5", "10.0.0.9"},
		{"trailing comma stops at the peer", "10.0.0.0/8", "10.0.0.2:5000", "198.51.100.9,", "10.0.0.2"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			r, err := New(tc.trusted)
			if err != nil {
				t.Fatal(err)
			}
			req := httptest.NewRequest("GET", "/", nil)
			req.RemoteAddr = tc.peer
			if tc.xff != "" {
				req.Header.Set("X-Forwarded-For", tc.xff)
			}
			if got := r.IP(req); got != tc.want {
				t.Fatalf("got %s, want %s", got, tc.want)
			}
		})
	}
}

// Several X-Forwarded-For headers form one list, in order; the last
// header holds the hop the trusted proxy appended.
func TestIPMultipleXFFHeaders(t *testing.T) {
	r, err := New("10.0.0.0/8")
	if err != nil {
		t.Fatal(err)
	}
	req := httptest.NewRequest("GET", "/", nil)
	req.RemoteAddr = "10.0.0.2:5000"
	req.Header.Add("X-Forwarded-For", "6.6.6.6")
	req.Header.Add("X-Forwarded-For", "198.51.100.9, 10.0.0.5")
	if got := r.IP(req); got != "198.51.100.9" {
		t.Fatalf("got %s", got)
	}
}

func TestKey(t *testing.T) {
	tests := map[string]string{
		"198.51.100.9":         "198.51.100.9",
		"2001:db8:1:2:aaaa::1": "2001:db8:1:2::/64",
		"2001:db8:1:2:bbbb::9": "2001:db8:1:2::/64",
		"2001:db8:1:3::1":      "2001:db8:1:3::/64",
		"::ffff:198.51.100.9":  "198.51.100.9",
		"fe80::1%eth0":         "fe80::/64",
		"not-an-ip":            "not-an-ip",
		"":                     "",
	}
	for in, want := range tests {
		if got := Key(in); got != want {
			t.Errorf("Key(%q) = %q, want %q", in, got, want)
		}
	}
}

func TestNewRejectsGarbage(t *testing.T) {
	if _, err := New("10.0.0.0/8, nonsense"); err == nil {
		t.Fatal("want error")
	}
}
