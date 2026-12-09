package config

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"strconv"
	"strings"
	"testing"
	"time"
)

func sha(s string) string {
	sum := sha256.Sum256([]byte(s))
	return "sha256:" + hex.EncodeToString(sum[:])
}

func TestOverridesByAPIKey(t *testing.T) {
	rs, err := ParseRules([]byte(`
rules:
  - name: search
    path_prefix: /api/search
    algorithm: token_bucket
    limit: 10
    window: 1m
    burst: 20
    cost: 2
    key: header:X-API-Key
    overrides:
      - name: pro
        clients: [key-pro-1, "` + sha("key-pro-2") + `"]
        limit: 1000
      - name: partner
        clients: [key-partner]
        limit: 50
        window: 1s
        burst: 100
      - name: internal
        clients: ["` + strings.ToUpper(sha("key-internal")) + `"]
        exempt: true
`))
	if err != nil {
		t.Fatal(err)
	}
	r := &rs.Rules[0]
	cases := []struct {
		client string
		tier   string
		bucket string
		limit  int64
		window time.Duration
		burst  int64
		exempt bool
	}{
		{"key-free", "", "search", 10, time.Minute, 20, false},
		{"key-pro-1", "pro", "search@pro", 1000, time.Minute, 0, false},
		{"key-pro-2", "pro", "search@pro", 1000, time.Minute, 0, false}, // hashed entry
		{"key-partner", "partner", "search@partner", 50, time.Second, 100, false},
		{"key-internal", "internal", "search@internal", 10, time.Minute, 20, true},
		{"KEY-PRO-1", "", "search", 10, time.Minute, 20, false}, // header values are case sensitive
	}
	for _, c := range cases {
		res := r.Resolve(c.client)
		if res.Tier() != c.tier || res.Bucket != c.bucket || res.Exempt() != c.exempt {
			t.Errorf("%s: tier %q bucket %q exempt %v, want %q %q %v", c.client, res.Tier(), res.Bucket, res.Exempt(), c.tier, c.bucket, c.exempt)
			continue
		}
		e := res.Rule
		if e.Name != "search" || e.Limit != c.limit || e.Window != c.window || e.Burst != c.burst {
			t.Errorf("%s: effective rule %+v", c.client, e)
		}
		if e.Algorithm != r.Algorithm || e.Cost != 2 || e.Key != r.Key || (c.tier != "" && len(e.Overrides) != 0) {
			t.Errorf("%s: algorithm, cost and key must be inherited: %+v", c.client, e)
		}
	}
	if r.Limit != 10 || r.Burst != 20 {
		t.Fatalf("base rule modified: %+v", r)
	}
}

func TestOverridesByIP(t *testing.T) {
	rs, err := ParseRules([]byte(`
default:
  limit: 10
  window: 1s
  overrides:
    - name: office
      clients: [10.0.0.0/8, "2001:db8::/32"]
      limit: 100
    - name: lab
      clients: [10.1.0.0/16]
      limit: 500
    - name: monitor
      clients: [10.1.2.3, "` + sha("192.0.2.7") + `"]
      exempt: true
`))
	if err != nil {
		t.Fatal(err)
	}
	r := rs.Default
	for client, want := range map[string]string{
		"10.9.9.9":          "office",
		"10.1.9.9":          "lab",     // most specific prefix wins
		"10.1.2.3":          "monitor", // a single address beats both prefixes
		"::ffff:10.1.2.3":   "monitor", // IPv4-mapped IPv6 is the same client
		"192.0.2.7":         "monitor", // hashed address
		"2001:db8:1::5":     "office",
		"172.16.0.1":        "",
		"not-an-ip":         "",
		"2001:db9::1":       "",
		"::ffff:10.200.0.1": "office",
	} {
		if got := r.Resolve(client).Tier(); got != want {
			t.Errorf("Resolve(%q) = %q, want %q", client, got, want)
		}
	}
	if !r.Resolve("10.1.2.3").Exempt() || r.Resolve("10.1.9.9").Rule.Limit != 500 {
		t.Fatal("wrong effective limits")
	}
}

func TestOverrideErrors(t *testing.T) {
	base := "rules:\n  - name: r\n    path_prefix: /\n    limit: 10\n    window: 1m\n    cost: 3\n    key: %s\n    overrides:\n"
	cases := map[string]struct{ key, ov, want string }{
		"no name":          {"header:K", "      - clients: [a]\n        limit: 5", "override name is required"},
		"bad name":         {"header:K", "      - name: a:b\n        clients: [a]\n        limit: 5", "must not contain"},
		"duplicate name":   {"header:K", "      - {name: a, clients: [x], limit: 5}\n      - {name: a, clients: [y], limit: 5}", "duplicate name"},
		"no clients":       {"header:K", "      - name: a\n        limit: 5", "at least one client"},
		"empty client":     {"header:K", "      - {name: a, clients: [' '], limit: 5}", "empty client"},
		"no limit":         {"header:K", "      - {name: a, clients: [x]}", "limit must be > 0"},
		"exempt w/ limit":  {"header:K", "      - {name: a, clients: [x], exempt: true, limit: 5}", "takes no limit"},
		"cost > capacity":  {"header:K", "      - {name: a, clients: [x], limit: 2}", "exceeds the override's capacity"},
		"bad window":       {"header:K", "      - {name: a, clients: [x], limit: 5, window: 1us}", "window"},
		"client twice":     {"header:K", "      - {name: a, clients: [secret-api-key], limit: 5}\n      - {name: b, clients: [secret-api-key], limit: 5}", `client "secr…" is already listed in override "a"`},
		"client and hash":  {"header:K", "      - {name: a, clients: [x], limit: 5}\n      - {name: b, clients: ['" + sha("x") + "'], limit: 5}", "already listed"},
		"bad hash":         {"header:K", "      - {name: a, clients: ['sha256:abc'], limit: 5}", "64 hex digits"},
		"global key":       {"global", "      - {name: a, clients: [x], limit: 5}", "per-client key"},
		"ip not an ip":     {"ip", "      - {name: a, clients: [some-key], limit: 5}", "not an IP address"},
		"bad cidr":         {"ip", "      - {name: a, clients: [10.0.0.0/33], limit: 5}", "invalid CIDR"},
		"same cidr":        {"ip", "      - {name: a, clients: [10.0.0.0/8], limit: 5}\n      - {name: b, clients: [10.1.2.3/8], limit: 5}", "already listed"},
		"mapped duplicate": {"ip", "      - {name: a, clients: [10.0.0.1], limit: 5}\n      - {name: b, clients: ['::ffff:10.0.0.1'], limit: 5}", "already listed"},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			_, err := ParseRules([]byte(strings.Replace(base, "%s", c.key, 1) + c.ov))
			if err == nil || !strings.Contains(err.Error(), c.want) {
				t.Fatalf("err = %v, want %q", err, c.want)
			}
		})
	}
}

func TestOverrideLocalRuleScalesTheTier(t *testing.T) {
	rs, err := ParseRules([]byte(`
failure_policy: local
local_replicas: 4
rules:
  - name: r
    path_prefix: /
    limit: 8
    window: 1m
    key: header:K
    overrides:
      - {name: pro, clients: [p], limit: 400}
`))
	if err != nil {
		t.Fatal(err)
	}
	r := &rs.Rules[0]
	if got := rs.LocalRule(r.Resolve("p").Rule).Limit; got != 100 {
		t.Fatalf("local pro limit = %d, want 100", got)
	}
	if got := rs.LocalRule(r.Resolve("free").Rule).Limit; got != 2 {
		t.Fatalf("local base limit = %d, want 2", got)
	}
}

// BenchmarkResolve shows that the per-request override lookup stays flat as
// the number of listed API keys grows (map lookups), and how a few CIDR
// entries cost on an ip-keyed rule.
func BenchmarkResolve(b *testing.B) {
	for _, n := range []int{0, 100, 10_000} {
		var sb strings.Builder
		sb.WriteString("rules:\n  - {name: r, path_prefix: /, limit: 10, window: 1m, key: 'header:K', overrides: [")
		if n > 0 {
			sb.WriteString("{name: pro, limit: 100, clients: [")
			for i := range n {
				if i > 0 {
					sb.WriteString(",")
				}
				fmt.Fprintf(&sb, "key-%d", i)
			}
			sb.WriteString("]}")
		}
		sb.WriteString("]}\n")
		rs, err := ParseRules([]byte(sb.String()))
		if err != nil {
			b.Fatal(err)
		}
		r := &rs.Rules[0]
		// Half the lookups hit a listed key, half miss.
		clients := make([]string, 2*max(n, 1))
		for i := range clients {
			clients[i] = "key-" + strconv.Itoa(i)
		}
		b.Run(fmt.Sprintf("header/keys=%d", n), func(b *testing.B) {
			for i := 0; b.Loop(); i++ {
				_ = r.Resolve(clients[i%len(clients)])
			}
		})
	}
	rs, err := ParseRules([]byte(`default: {limit: 1, window: 1s, overrides: [
  {name: a, clients: [10.0.0.0/8, 172.16.0.0/12, 192.168.0.0/16, "fd00::/8"], limit: 5},
  {name: b, clients: [10.1.0.0/16, 10.2.0.0/16, 10.3.0.0/16, 10.4.0.0/16], limit: 9},
  {name: c, clients: [10.1.2.3], exempt: true}]}`))
	if err != nil {
		b.Fatal(err)
	}
	b.Run("ip/cidrs=9", func(b *testing.B) {
		for b.Loop() {
			_ = rs.Default.Resolve("10.4.200.7")
		}
	})
}

func TestShippedRulesOverrides(t *testing.T) {
	rs, err := LoadRules("../../config/rules.yaml")
	if err != nil {
		t.Fatal(err)
	}
	var search *Rule
	for i := range rs.Rules {
		if rs.Rules[i].Name == "search" {
			search = &rs.Rules[i]
		}
	}
	if search == nil {
		t.Fatal("no search rule")
	}
	if res := search.Resolve("demo-pro-key"); res.Tier() != "pro" || res.Rule.Limit != 1000 {
		t.Errorf("demo-pro-key: %+v", res)
	}
	if !search.Resolve("demo-internal-key").Exempt() || search.Resolve("anything-else").Tier() != "" {
		t.Error("internal key should be exempt and other keys get the base limit")
	}
}
