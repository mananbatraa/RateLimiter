// Package clientip works out which address a request really came from, and
// which bucket that address counts in, so that a client cannot get around a
// per-IP limit by forging a header or by hopping between the addresses it owns.
package clientip

import (
	"fmt"
	"net/netip"
	"strings"
)

// DefaultIPv6Prefix is the block an IPv6 client is limited by. A /64 is the
// smallest network a provider hands out, so every address in it belongs to
// one customer, who can switch between all 2^64 of them at will.
const DefaultIPv6Prefix = 64

// Resolver finds the client address behind a chain of proxies.
//
// X-Forwarded-For is read from the right. Each proxy appends the address it
// accepted the connection from, so only the entries written by proxies we
// trust mean anything; whatever a client sent itself sits to the left of
// them. The first address that is not a trusted proxy is the client. The zero
// Resolver trusts nobody and always answers with the peer address.
type Resolver struct {
	// TrustPeer trusts whoever opened the connection, for when a proxy is
	// the only way in but its address is not known (or is a unix socket).
	TrustPeer bool
	// Trusted lists the proxies' addresses. Every hop in the chain that
	// should be skipped must be covered.
	Trusted []netip.Prefix
}

// Resolve returns the client address for a connection from remoteAddr
// (host:port) carrying the given X-Forwarded-For header lines, in the order
// they were received. The result has no port or zone, and IPv4-mapped IPv6 is
// written as IPv4. If remoteAddr is not an IP address and no trusted hop names
// a client, remoteAddr is returned as it is.
func (r Resolver) Resolve(remoteAddr string, forwarded []string) string {
	peer, ok := parseAddr(remoteAddr)
	client := remoteAddr
	if ok {
		client = peer.String()
	}
	if !r.TrustPeer && (!ok || !r.trusted(peer)) {
		return client
	}
	for i := len(forwarded) - 1; i >= 0; i-- {
		line := forwarded[i]
		for more := true; more; {
			entry := line
			if cut := strings.LastIndexByte(line, ','); cut >= 0 {
				line, entry = line[:cut], line[cut+1:]
			} else {
				more = false
			}
			entry = strings.TrimSpace(entry)
			if entry == "" {
				continue // empty list elements are legal and carry nothing
			}
			addr, ok := parseAddr(entry)
			if !ok {
				// A trusted proxy vouched for something unreadable
				// ("unknown", an obfuscated name). Nothing further left can
				// be believed, so settle for the last hop we know.
				return client
			}
			client = addr.String()
			if !r.trusted(addr) {
				return client
			}
		}
	}
	return client
}

func (r Resolver) trusted(a netip.Addr) bool {
	for _, p := range r.Trusted {
		if p.Contains(a) {
			return true
		}
	}
	return false
}

// parseAddr reads an address with or without a port, dropping any zone.
func parseAddr(s string) (netip.Addr, bool) {
	a, err := netip.ParseAddr(strings.TrimSuffix(strings.TrimPrefix(s, "["), "]"))
	if err != nil {
		ap, err := netip.ParseAddrPort(s)
		if err != nil {
			return netip.Addr{}, false
		}
		a = ap.Addr()
	}
	return a.WithZone("").Unmap(), true
}

// Bucket returns the key that client's requests are counted under: an IPv4
// address as it is, and an IPv6 address widened to its /ipv6Prefix block (0
// means DefaultIPv6Prefix). minBits keeps the block from growing past a more
// specific entry the operator configured for this client; pass 0 for none.
// Anything that is not an IP address is returned unchanged.
func Bucket(client string, ipv6Prefix, minBits int) string {
	a, err := netip.ParseAddr(client)
	if err != nil || !a.Is6() {
		return client
	}
	if ipv6Prefix == 0 {
		ipv6Prefix = DefaultIPv6Prefix
	}
	p, err := a.Prefix(max(ipv6Prefix, minBits))
	if err != nil || p.IsSingleIP() {
		return client
	}
	return p.String()
}

// ParsePrefix reads a CIDR, or a single address as a prefix of full length.
// IPv4-mapped IPv6 is converted to IPv4, matching what Resolve returns.
func ParsePrefix(s string) (netip.Prefix, error) {
	var p netip.Prefix
	if strings.Contains(s, "/") {
		var err error
		if p, err = netip.ParsePrefix(s); err != nil {
			return p, fmt.Errorf("invalid CIDR %q", s)
		}
		p = p.Masked()
	} else {
		a, err := netip.ParseAddr(s)
		if err != nil {
			return p, fmt.Errorf("%q is not an IP address or CIDR", s)
		}
		p = netip.PrefixFrom(a, a.BitLen())
	}
	if p.Addr().Is4In6() && p.Bits() >= 96 {
		p = netip.PrefixFrom(p.Addr().Unmap(), p.Bits()-96)
	}
	return p, nil
}
