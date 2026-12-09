package middleware

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/mananbatraa/RateLimiter/internal/limiter"
)

func sha(s string) string {
	sum := sha256.Sum256([]byte(s))
	return "sha256:" + hex.EncodeToString(sum[:])
}

var tierRules = `
rules:
  - name: search
    path_prefix: /search
    limit: 2
    window: 1m
    key: header:X-API-Key
    overrides:
      - name: pro
        clients: [pro-key, "` + sha("pro-key-hashed") + `"]
        limit: 5
      - name: internal
        clients: [internal-key]
        exempt: true
default:
  limit: 1
  window: 1m
  overrides:
    - name: office
      clients: [10.0.0.0/8]
      limit: 3
    - name: monitor
      clients: [10.9.9.9]
      exempt: true
`

func statuses(h *harness, n int, path, remote string, hdr map[string]string) []int {
	out := make([]int, n)
	for i := range out {
		out[i] = h.do("GET", path, remote, hdr).Code
	}
	return out
}

func countOK(codes []int) int {
	n := 0
	for _, c := range codes {
		if c == 200 {
			n++
		}
	}
	return n
}

func TestOverridesApplyPerClient(t *testing.T) {
	h := newHarness(t, tierRules, nil)
	cases := []struct {
		name, path, remote, key string
		allowed                 int
		limitHeader             string
	}{
		{"free key", "/search", "1.1.1.1:1", "free-key", 2, "2"},
		{"pro key", "/search", "1.1.1.1:1", "pro-key", 5, "5"},
		{"hashed pro key", "/search", "1.1.1.1:1", "pro-key-hashed", 5, "5"},
		{"exempt key", "/search", "1.1.1.1:1", "internal-key", 10, ""},
		{"public ip", "/", "203.0.113.1:1", "", 1, "1"},
		{"office ip", "/", "10.1.1.1:1", "", 3, "3"},
		{"monitor ip", "/", "10.9.9.9:1", "", 10, ""},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			hdr := map[string]string{}
			if c.key != "" {
				hdr["X-API-Key"] = c.key
			}
			first := h.do("GET", c.path, c.remote, hdr)
			if got := first.Header().Get("RateLimit-Limit"); got != c.limitHeader {
				t.Fatalf("RateLimit-Limit = %q, want %q", got, c.limitHeader)
			}
			codes := append([]int{first.Code}, statuses(h, 9, c.path, c.remote, hdr)...)
			if got := countOK(codes); got != c.allowed {
				t.Fatalf("allowed %d of 10 (%v), want %d", got, codes, c.allowed)
			}
		})
	}

	// Exempt clients never reach Redis; tiers get buckets of their own.
	for _, k := range h.mr.Keys() {
		if strings.Contains(k, "internal") || strings.Contains(k, "10.9.9.9") {
			t.Errorf("exempt client created limiter state %q", k)
		}
	}
	if !h.mr.Exists("t:{search@pro:pro-key}:tb") || !h.mr.Exists("t:{search:free-key}:tb") {
		t.Errorf("expected per-tier buckets, have %v", h.mr.Keys())
	}

	m := h.metrics
	for _, c := range []struct {
		rule, tier, outcome string
		want                float64
	}{
		{"search", "pro", "allowed", 10}, // two pro clients x 5
		{"search", "pro", "limited", 10},
		{"search", "internal", "exempt", 10},
		{"default", "office", "allowed", 3},
		{"default", "monitor", "exempt", 10},
	} {
		if got := testutil.ToFloat64(m.TierDecisions.WithLabelValues(c.rule, c.tier, c.outcome)); got != c.want {
			t.Errorf("tier_decisions %s/%s/%s = %v, want %v", c.rule, c.tier, c.outcome, got, c.want)
		}
	}
	// decisions_total still counts every request under the rule's name.
	if got := testutil.ToFloat64(m.Decisions.WithLabelValues("search", "token_bucket", "exempt")); got != 10 {
		t.Errorf("decisions exempt = %v, want 10", got)
	}
	if got := testutil.ToFloat64(m.Decisions.WithLabelValues("search", "token_bucket", "allowed")); got != 12 {
		t.Errorf("decisions allowed = %v, want 12 (2 free + 10 pro)", got)
	}
}

// countingLimiter fails every call and counts them.
type countingLimiter struct{ calls atomic.Int64 }

func (c *countingLimiter) Allow(context.Context, string, limiter.Rule, int64) (limiter.Result, error) {
	c.calls.Add(1)
	return limiter.Result{}, errBackend
}
func (c *countingLimiter) Key(r, k string) string { return r + ":" + k }

var errBackend = status.Error(codes.Internal, "backend down")

func TestExemptClientsPassDuringOutageEvenWhenFailClosed(t *testing.T) {
	lim := &countingLimiter{}
	h := newHarness(t, "failure_policy: closed\n"+strings.TrimPrefix(tierRules, "\n"), lim)
	if code := h.do("GET", "/", "10.9.9.9:1", nil).Code; code != 200 {
		t.Fatalf("exempt client got %d during an outage", code)
	}
	if lim.calls.Load() != 0 {
		t.Fatalf("exempt client called the limiter %d times", lim.calls.Load())
	}
	if code := h.do("GET", "/", "10.1.1.1:1", nil).Code; code != 503 {
		t.Fatalf("office client got %d, want 503 under fail-closed", code)
	}
}

func TestOverrideTierScaledOnLocalFallback(t *testing.T) {
	h, _ := newLocalHarness(t, `
failure_policy: local
local_replicas: 2
rules:
  - name: api
    path_prefix: /
    limit: 2
    window: 1m
    key: header:K
    overrides:
      - {name: pro, clients: [p], limit: 8}
`, failingLimiter{})
	pro := statuses(h, 6, "/", "1.1.1.1:1", map[string]string{"K": "p"})
	free := statuses(h, 3, "/", "1.1.1.1:1", map[string]string{"K": "f"})
	if countOK(pro) != 4 || countOK(free) != 1 {
		t.Fatalf("local fallback: pro %v (want 4 allowed), free %v (want 1)", pro, free)
	}
	if got := testutil.ToFloat64(h.metrics.TierDecisions.WithLabelValues("api", "pro", "fallback_limited")); got != 2 {
		t.Fatalf("fallback_limited for pro = %v, want 2", got)
	}
}

func TestShadowRuleRespectsOverrides(t *testing.T) {
	h := newHarness(t, `
rules:
  - name: trial
    path_prefix: /
    shadow: true
    limit: 1
    window: 1m
    overrides:
      - {name: lb, clients: [10.0.0.1], exempt: true}
default: {limit: 100, window: 1m}
`, nil)
	statuses(h, 3, "/", "10.0.0.1:1", nil)
	statuses(h, 3, "/", "10.0.0.2:1", nil)
	m := h.metrics
	for outcome, want := range map[string]float64{"shadow_exempt": 3, "shadow_limited": 2, "shadow_allowed": 1} {
		if got := testutil.ToFloat64(m.Decisions.WithLabelValues("trial", "token_bucket", outcome)); got != want {
			t.Errorf("%s = %v, want %v", outcome, got, want)
		}
	}
}

func TestGRPCOverrides(t *testing.T) {
	h := newGRPCHarness(t, `
rules:
  - name: check
    path_prefix: /grpc.health.v1.Health/Check
    limit: 1
    window: 1m
    key: header:X-API-Key
    overrides:
      - {name: pro, clients: [pro], limit: 3}
      - {name: ops, clients: [ops], exempt: true}
`, Options{})
	count := func(key string) (ok int, last error) {
		for range 5 {
			if _, err := h.check(t, "x-api-key", key); err == nil {
				ok++
			} else {
				last = err
			}
		}
		return ok, last
	}
	if n, err := count("free"); n != 1 || status.Code(err) != codes.ResourceExhausted {
		t.Fatalf("free: %d allowed, last err %v", n, err)
	}
	if n, _ := count("pro"); n != 3 {
		t.Fatalf("pro: %d allowed, want 3", n)
	}
	hdr, err := h.check(t, "x-api-key", "ops")
	if err != nil || len(hdr.Get("ratelimit-limit")) != 0 {
		t.Fatalf("exempt call: err %v, headers %v", err, hdr)
	}
	if n, _ := count("ops"); n != 5 {
		t.Fatalf("ops: %d allowed, want 5", n)
	}
	if got := testutil.ToFloat64(h.metrics.TierDecisions.WithLabelValues("check", "ops", "exempt")); got != 6 {
		t.Fatalf("ops exempt = %v, want 6", got)
	}
}
