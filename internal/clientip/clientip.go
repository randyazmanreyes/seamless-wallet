// Package clientip works out which address a request came from. Proxy
// headers are only believed when the direct peer is a configured proxy:
// anyone can send X-Forwarded-For.
package clientip

import (
	"fmt"
	"net"
	"net/http"
	"net/netip"
	"strings"
)

// Resolver resolves client addresses behind an optional set of trusted
// reverse proxies.
type Resolver struct {
	trusted []netip.Prefix
}

// New parses a comma-separated list of CIDRs (or bare addresses) of the
// reverse proxies whose X-Forwarded-For header may be trusted.
func New(trustedProxies string) (*Resolver, error) {
	r := &Resolver{}
	for _, s := range strings.Split(trustedProxies, ",") {
		s = strings.TrimSpace(s)
		if s == "" {
			continue
		}
		p, err := netip.ParsePrefix(s)
		if err != nil {
			addr, addrErr := netip.ParseAddr(s)
			if addrErr != nil {
				return nil, fmt.Errorf("trusted proxy %q is not a CIDR or address", s)
			}
			p = netip.PrefixFrom(addr, addr.BitLen())
		}
		r.trusted = append(r.trusted, p.Masked())
	}
	return r, nil
}

func (r *Resolver) isTrusted(a netip.Addr) bool {
	a = a.Unmap()
	for _, p := range r.trusted {
		if p.Contains(a) {
			return true
		}
	}
	return false
}

// IP returns the client address. With a trusted peer it walks
// X-Forwarded-For from the right, skipping trusted proxies, and returns the
// first address that is not one: entries further left were written by the
// client and could be anything.
func (r *Resolver) IP(req *http.Request) string {
	host, _, err := net.SplitHostPort(req.RemoteAddr)
	if err != nil {
		host = req.RemoteAddr
	}
	peer, err := netip.ParseAddr(host)
	if err != nil {
		return host
	}
	peer = peer.Unmap()
	if !r.isTrusted(peer) {
		return peer.String()
	}

	var hops []string
	for _, h := range req.Header.Values("X-Forwarded-For") {
		hops = append(hops, strings.Split(h, ",")...)
	}
	client := peer
	for i := len(hops) - 1; i >= 0; i-- {
		a, err := netip.ParseAddr(strings.TrimSpace(hops[i]))
		if err != nil {
			break // garbage: stop at the last address we could verify
		}
		client = a.Unmap()
		if !r.isTrusted(client) {
			break
		}
	}
	return client.String()
}

// Key turns a client address into a rate-limit key: the address itself
// for IPv4, its /64 prefix for IPv6. One IPv6 subscriber usually gets a
// whole /64, so keying by full address would let one client rotate
// through billions of keys. Anything unparsable is returned unchanged.
func Key(ip string) string {
	a, err := netip.ParseAddr(ip)
	if err != nil {
		return ip
	}
	a = a.Unmap().WithZone("")
	if a.Is4() {
		return a.String()
	}
	return netip.PrefixFrom(a, 64).Masked().String()
}
