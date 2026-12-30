package middleware

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/mananbatraa/RateLimiter/internal/config"
	"github.com/mananbatraa/RateLimiter/internal/limiter"
)

// gate limits with the in-memory limiter, which is all these tests need.
func gate(t *testing.T, rules string, opts Options) http.Handler {
	t.Helper()
	rs, err := config.ParseRules([]byte(rules))
	if err != nil {
		t.Fatal(err)
	}
	opts.Rules = rs
	opts.Limiter = memKeyed{limiter.NewMemory(nil)}
	return RateLimit(opts)(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) }))
}

type memKeyed struct{ *limiter.MemoryLimiter }

func (memKeyed) Key(rule, key string) string { return rule + ":" + key }

func send(h http.Handler, remote string, xff ...string) int {
	req := httptest.NewRequest("GET", "/", nil)
	req.RemoteAddr = remote
	for _, v := range xff {
		req.Header.Add("X-Forwarded-For", v)
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec.Code
}

const threePerMinute = "default: {algorithm: sliding_window_log, limit: 3, window: 1m}"

// A client behind a proxy sends a different forged X-Forwarded-For on every
// request; the proxy appends the real address, on the same line or its own.
func TestForgedForwardedForDoesNotEscapeTheLimit(t *testing.T) {
	proxies := []netip.Prefix{netip.MustParsePrefix("10.0.0.0/8")}
	for name, opts := range map[string]Options{
		"trust proxy":     {TrustProxy: true},
		"trusted proxies": {TrustedProxies: proxies},
	} {
		for _, ownLine := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/own line %v", name, ownLine), func(t *testing.T) {
				h := gate(t, threePerMinute, opts)
				allowed := 0
				for i := range 50 {
					forged := fmt.Sprintf("198.51.100.%d", i)
					xff := []string{forged + ", 203.0.113.9"}
					if ownLine {
						xff = []string{forged, "203.0.113.9"}
					}
					if send(h, "10.0.0.2:1234", xff...) == http.StatusOK {
						allowed++
					}
				}
				if allowed != 3 {
					t.Fatalf("%d of 50 requests allowed, want 3", allowed)
				}
				if code := send(h, "10.0.0.2:1234", "203.0.113.10"); code != http.StatusOK {
					t.Fatalf("another client behind the same proxy got %d", code)
				}
			})
		}
	}
}

// One host cycling through its /64 is one client; the next /64 is another.
func TestIPv6RotationDoesNotEscapeTheLimit(t *testing.T) {
	flood := func(h http.Handler) (allowed int) {
		for i := range 50 {
			if send(h, fmt.Sprintf("[2001:db8:0:1::%x]:1234", i+1)) == http.StatusOK {
				allowed++
			}
		}
		return allowed
	}
	h := gate(t, threePerMinute, Options{})
	if n := flood(h); n != 3 {
		t.Fatalf("%d of 50 requests allowed, want 3", n)
	}
	if code := send(h, "[2001:db8:0:2::1]:1234"); code != http.StatusOK {
		t.Fatalf("neighbouring /64 got %d", code)
	}
	if n := flood(gate(t, threePerMinute, Options{IPv6Prefix: 128})); n != 50 {
		t.Fatalf("IPv6Prefix 128: %d of 50 allowed, want each address limited separately", n)
	}
}

// Overrides are matched on the exact address, and a client given its own
// entry is not lumped in with the rest of its /64.
func TestIPv6OverridesKeepTheirPrecision(t *testing.T) {
	h := gate(t, `
default:
  algorithm: sliding_window_log
  limit: 1
  window: 1m
  overrides:
    - {name: partner, clients: ["2001:db8::a", "2001:db8::b"], limit: 2}
    - {name: monitor, clients: ["2001:db8::c"], exempt: true}
    - {name: office, clients: ["2001:db8:5::/48"], limit: 2}
`, Options{})
	check := func(addr string, want ...int) {
		t.Helper()
		for i, w := range want {
			if got := send(h, "["+addr+"]:1"); got != w {
				t.Fatalf("%s request %d: %d, want %d", addr, i+1, got, w)
			}
		}
	}
	check("2001:db8::a", 200, 200, 429)
	check("2001:db8::b", 200, 200, 429) // its own budget, same /64 and tier
	check("2001:db8::c", 200, 200, 200)
	check("2001:db8::d", 200, 429) // the rest of the /64 shares the base limit
	check("2001:db8::e", 429)
	check("2001:db8:5:1::1", 200, 200, 429)
	check("2001:db8:5:1::2", 429)
	check("2001:db8:5:2::1", 200) // a different /64 inside the office range
}

func TestGRPCForgedForwardedFor(t *testing.T) {
	h := newGRPCHarness(t, "default: {limit: 1, window: 1m}", Options{TrustProxy: true, Timeout: time.Second})
	if _, err := h.check(t, "x-forwarded-for", "1.1.1.1, 203.0.113.9"); err != nil {
		t.Fatal(err)
	}
	for _, xff := range []string{"2.2.2.2, 203.0.113.9", "203.0.113.9"} {
		if _, err := h.check(t, "x-forwarded-for", xff); status.Code(err) != codes.ResourceExhausted {
			t.Fatalf("%s: %v, want ResourceExhausted", xff, err)
		}
	}
	// Two metadata entries: the client's own, then the proxy's.
	if _, err := h.check(t, "x-forwarded-for", "3.3.3.3", "x-forwarded-for", "203.0.113.9"); status.Code(err) != codes.ResourceExhausted {
		t.Fatalf("separate entries: %v, want ResourceExhausted", err)
	}
}
