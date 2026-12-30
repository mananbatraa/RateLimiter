package clientip

import (
	"net/netip"
	"strings"
	"testing"
)

func prefixes(t testing.TB, list ...string) []netip.Prefix {
	t.Helper()
	var out []netip.Prefix
	for _, s := range list {
		p, err := ParsePrefix(s)
		if err != nil {
			t.Fatal(err)
		}
		out = append(out, p)
	}
	return out
}

func TestResolve(t *testing.T) {
	proxies := []string{"10.0.0.0/8", "2001:db8:1::/48"}
	cases := []struct {
		name      string
		trustPeer bool
		trusted   []string
		peer      string
		xff       []string
		want      string
	}{
		{"no proxies: header ignored", false, nil, "192.0.2.1:99", []string{"203.0.113.9"}, "192.0.2.1"},
		{"peer trusted, one hop", true, nil, "192.0.2.1:99", []string{"203.0.113.9"}, "203.0.113.9"},
		{"peer trusted, forged entry on the left", true, nil, "192.0.2.1:99", []string{"1.2.3.4, 203.0.113.9"}, "203.0.113.9"},
		{"peer trusted, forged header line", true, nil, "192.0.2.1:99", []string{"1.2.3.4", "203.0.113.9"}, "203.0.113.9"},
		{"peer trusted, no header", true, nil, "192.0.2.1:99", nil, "192.0.2.1"},
		{"unix socket peer", true, nil, "@", []string{"203.0.113.9"}, "203.0.113.9"},
		{"unix socket peer, not trusted", false, proxies, "@", []string{"203.0.113.9"}, "@"},

		{"chain of listed proxies", false, proxies, "10.0.0.2:99", []string{"203.0.113.9, 10.1.1.1, 10.2.2.2"}, "203.0.113.9"},
		{"chain with forged entry", false, proxies, "10.0.0.2:99", []string{"1.2.3.4, 203.0.113.9, 10.1.1.1"}, "203.0.113.9"},
		{"forged entry that looks like a proxy", false, proxies, "10.0.0.2:99", []string{"10.9.9.9, 203.0.113.9, 10.1.1.1"}, "203.0.113.9"},
		{"chain across header lines", false, proxies, "10.0.0.2:99", []string{"1.2.3.4", "203.0.113.9", "10.1.1.1"}, "203.0.113.9"},
		{"client connects directly and forges", false, proxies, "198.51.100.7:99", []string{"1.2.3.4"}, "198.51.100.7"},
		{"everything is a proxy", false, proxies, "10.0.0.2:99", []string{"10.3.3.3, 10.1.1.1"}, "10.3.3.3"},
		{"trusted peer plus listed hop", true, proxies, "192.0.2.1:99", []string{"1.2.3.4, 203.0.113.9, 10.1.1.1"}, "203.0.113.9"},
		{"ipv6 proxy and client", false, proxies, "[2001:db8:1::5]:99", []string{"2001:DB8:2::9"}, "2001:db8:2::9"},
		{"ipv4-mapped proxy", false, proxies, "[::ffff:10.0.0.2]:99", []string{"::ffff:203.0.113.9"}, "203.0.113.9"},

		{"unreadable entry stops at the hop that sent it", false, proxies, "10.0.0.2:99", []string{"1.2.3.4, unknown, 10.1.1.1"}, "10.1.1.1"},
		{"unreadable nearest entry", true, nil, "192.0.2.1:99", []string{"1.2.3.4, not-an-ip"}, "192.0.2.1"},
		{"empty elements", true, nil, "192.0.2.1:99", []string{"203.0.113.9, ,", ""}, "203.0.113.9"},
		{"entries with ports", false, proxies, "10.0.0.2:99", []string{"[2001:db8:2::9]:443, 10.1.1.1:80"}, "2001:db8:2::9"},
		{"bracketed entry without a port", true, nil, "10.0.0.2:99", []string{"[2001:db8:2::9]"}, "2001:db8:2::9"},
		{"zone is dropped", false, nil, "[fe80::1%eth0]:99", nil, "fe80::1"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			r := Resolver{TrustPeer: tc.trustPeer, Trusted: prefixes(t, tc.trusted...)}
			if got := r.Resolve(tc.peer, tc.xff); got != tc.want {
				t.Fatalf("Resolve(%q, %q) = %q, want %q", tc.peer, tc.xff, got, tc.want)
			}
		})
	}
}

// FuzzResolveIgnoresForgedPrefix is the property the limiter depends on:
// whatever a client puts in the header, on the same line as the proxies'
// entries or on lines of its own, it is still identified by the address the
// first trusted proxy saw.
func FuzzResolveIgnoresForgedPrefix(f *testing.F) {
	for _, s := range []string{"", "1.2.3.4", "10.0.0.1", ",,,", "10.0.0.1, 10.0.0.2", "unknown", "[::1]:80", "::ffff:10.0.0.1", "\x00,%"} {
		f.Add(s)
	}
	const client = "203.0.113.9"
	chain := Resolver{Trusted: prefixes(f, "10.0.0.0/8")}
	single := Resolver{TrustPeer: true}
	f.Fuzz(func(t *testing.T, forged string) {
		for name, got := range map[string]string{
			"chain, same line":   chain.Resolve("10.0.0.2:1", []string{forged + ", " + client + ", 10.1.1.1"}),
			"chain, own line":    chain.Resolve("10.0.0.2:1", []string{forged, client + ", 10.1.1.1"}),
			"single, same line":  single.Resolve("10.0.0.2:1", []string{forged + "," + client}),
			"single, own line":   single.Resolve("10.0.0.2:1", []string{forged, client}),
			"direct, not listed": chain.Resolve(client+":1", []string{forged}),
		} {
			if got != client {
				t.Fatalf("%s: forged %q made the client %q", name, forged, got)
			}
		}
	})
}

func TestBucket(t *testing.T) {
	cases := []struct {
		client           string
		prefix, override int
		want             string
	}{
		{"192.0.2.1", 0, 0, "192.0.2.1"},
		{"192.0.2.1", 32, 8, "192.0.2.1"},
		{"2001:db8:1:2:3:4:5:6", 0, 0, "2001:db8:1:2::/64"},
		{"2001:db8:1:2:ffff::1", 64, 0, "2001:db8:1:2::/64"},
		{"2001:db8:1:2:3:4:5:6", 56, 0, "2001:db8:1::/56"},
		{"2001:db8:1:2:3:4:5:6", 128, 0, "2001:db8:1:2:3:4:5:6"},
		{"2001:db8:1:2:3:4:5:6", 64, 128, "2001:db8:1:2:3:4:5:6"},
		{"2001:db8:1:2:3:4:5:6", 64, 80, "2001:db8:1:2:3::/80"},
		{"2001:db8:1:2:3:4:5:6", 64, 32, "2001:db8:1:2::/64"},
		{"unix-socket", 64, 0, "unix-socket"},
	}
	for _, tc := range cases {
		if got := Bucket(tc.client, tc.prefix, tc.override); got != tc.want {
			t.Errorf("Bucket(%q, %d, %d) = %q, want %q", tc.client, tc.prefix, tc.override, got, tc.want)
		}
	}
}

func TestParsePrefix(t *testing.T) {
	for in, want := range map[string]string{
		"10.1.2.3/8":          "10.0.0.0/8",
		"10.1.2.3":            "10.1.2.3/32",
		"2001:db8::1":         "2001:db8::1/128",
		"::ffff:10.0.0.0/104": "10.0.0.0/8",
	} {
		if p, err := ParsePrefix(in); err != nil || p.String() != want {
			t.Errorf("ParsePrefix(%q) = %v, %v, want %s", in, p, err, want)
		}
	}
	for _, in := range []string{"", "lb.internal", "10.0.0.0/33"} {
		if _, err := ParsePrefix(in); err == nil {
			t.Errorf("ParsePrefix(%q) succeeded", in)
		}
	}
}

func BenchmarkResolve(b *testing.B) {
	chain := Resolver{Trusted: prefixes(b, "10.0.0.0/8", "172.16.0.0/12", "192.168.0.0/16")}
	for name, tc := range map[string]struct {
		r   Resolver
		xff []string
	}{
		"no_proxy":    {Resolver{}, nil},
		"two_hops":    {chain, []string{"203.0.113.9, 10.1.1.1"}},
		"forged_8KiB": {chain, []string{strings.Repeat("1.2.3.4,", 1024) + "203.0.113.9, 10.1.1.1"}},
	} {
		b.Run(name, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				Bucket(tc.r.Resolve("10.0.0.2:4711", tc.xff), 64, 0)
			}
		})
	}
}
