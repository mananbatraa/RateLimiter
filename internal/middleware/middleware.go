// Package middleware applies rate limiting rules to HTTP requests.
package middleware

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"math"
	"net/http"
	"net/netip"
	"strconv"
	"strings"
	"time"

	"github.com/mananbatraa/RateLimiter/internal/clientip"
	"github.com/mananbatraa/RateLimiter/internal/config"
	"github.com/mananbatraa/RateLimiter/internal/limiter"
	"github.com/mananbatraa/RateLimiter/internal/metrics"
)

// KeyedLimiter is a Limiter that also namespaces keys per rule.
type KeyedLimiter = limiter.KeyedLimiter

// Options configures the middleware.
type Options struct {
	Limiter KeyedLimiter
	// Rules is read on every request, so a reloadable *config.Store takes
	// effect without a restart. A plain *config.Rules works too.
	Rules config.Source
	// Fallback is consulted when Limiter fails and the failure policy is
	// "local". Typically a *limiter.MemoryLimiter.
	Fallback limiter.Limiter
	Metrics  *metrics.Metrics
	Logger   *slog.Logger
	// TrustProxy believes the X-Forwarded-For entry added by whoever opened
	// the connection. Set it only when every connection comes from a proxy.
	TrustProxy bool
	// TrustedProxies lists proxies to look past when reading X-Forwarded-For
	// from right to left. See clientip.Resolver.
	TrustedProxies []netip.Prefix
	// IPv6Prefix is the block IPv6 clients are limited by on ip-keyed
	// rules, so rotating through a network does not reset the limit.
	// Defaults to 64; 128 limits every address separately.
	IPv6Prefix int
	// Timeout bounds each limiter call. Zero means no extra timeout.
	Timeout time.Duration
}

// RateLimit returns middleware that enforces opts.Rules on every request.
func RateLimit(opts Options) func(http.Handler) http.Handler {
	if opts.Logger == nil {
		opts.Logger = slog.Default()
	}
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			rules := opts.Rules.Current()
			for _, sr := range rules.ShadowMatches(r) {
				opts.shadow(r, rules, sr)
			}

			rule := rules.Match(r)
			if rule == nil {
				next.ServeHTTP(w, r)
				return
			}
			if rule.Shadow { // a shadow default: observe only
				opts.shadow(r, rules, rule)
				next.ServeHTTP(w, r)
				return
			}
			clientKey, ok := opts.clientKey(r, rule.Key)
			if !ok {
				writeError(w, http.StatusBadRequest, "missing_client_key",
					"request is missing the "+strings.TrimPrefix(rule.Key, "header:")+" header")
				return
			}

			d := opts.decide(r.Context(), rules, rule, clientKey)
			switch {
			case d.exempt:
				record(opts.Metrics, rule, d.tier, "exempt")
				next.ServeHTTP(w, r)
			case d.err != nil && rules.FailurePolicy == config.FailClosed:
				record(opts.Metrics, rule, d.tier, "error_rejected")
				w.Header().Set("Retry-After", "1")
				writeError(w, http.StatusServiceUnavailable, "limiter_unavailable",
					"rate limiter is unavailable, try again shortly")
			case d.err != nil:
				record(opts.Metrics, rule, d.tier, "error_allowed")
				next.ServeHTTP(w, r)
			case !d.res.Allowed:
				setHeaders(w.Header(), d.res, d.rule)
				record(opts.Metrics, rule, d.tier, d.prefix+"limited")
				w.Header().Set("Retry-After", strconv.FormatInt(ceilSeconds(d.res.RetryAfter), 10))
				writeError(w, http.StatusTooManyRequests, "rate_limited", "too many requests")
			default:
				setHeaders(w.Header(), d.res, d.rule)
				record(opts.Metrics, rule, d.tier, d.prefix+"allowed")
				next.ServeHTTP(w, r)
			}
		})
	}
}

// shadow evaluates a shadow rule for its metrics and log line only. It never
// writes to the response, and a request without the rule's key is skipped.
// Every outcome it records contains "shadow" (shadow_allowed, shadow_limited,
// shadow_error, with the fallback_ prefix when the local limiter decided), so
// dashboards can leave shadow decisions out of request totals: a request on a
// route with a shadow rule is one request, not two.
func (opts Options) shadow(r *http.Request, rules *config.Rules, rule *config.Rule) {
	clientKey, ok := opts.clientKey(r, rule.Key)
	if !ok {
		return
	}
	d := opts.decide(r.Context(), rules, rule, clientKey)
	switch {
	case d.exempt:
		record(opts.Metrics, rule, d.tier, "shadow_exempt")
	case d.err != nil:
		record(opts.Metrics, rule, d.tier, "shadow_error")
	case d.res.Allowed:
		record(opts.Metrics, rule, d.tier, d.prefix+"shadow_allowed")
	default:
		record(opts.Metrics, rule, d.tier, d.prefix+"shadow_limited")
		opts.Logger.Info("shadow rule would limit request", "rule", rule.Name,
			"tier", d.tier, "client", clientKey, "retry_after", d.res.RetryAfter)
	}
}

// decision is the outcome of asking the limiters about one rule.
type decision struct {
	res  limiter.Result
	rule limiter.Rule // the rule actually applied (scaled down on fallback)
	// prefix is "fallback_" when the local fallback limiter decided.
	prefix string
	// err is set when no limiter could decide.
	err error
	// tier is the matching override's name, "" for the rule's own limit.
	tier string
	// exempt is set when an exempt override matched; no limiter was asked.
	exempt bool
}

// decide resolves the client's override, if any, then asks the primary
// limiter and, under the "local" failure policy, falls back to the
// in-process limiter when the primary fails. Metrics and logs keep the
// configured rule's name; the limits and the limiter bucket come from the
// override when one matches.
func (opts Options) decide(ctx context.Context, rules *config.Rules, cfg *config.Rule, clientKey string) decision {
	res := cfg.Resolve(clientKey)
	d := decision{tier: res.Tier()}
	if res.Exempt() {
		d.exempt = true
		return d
	}
	if opts.Timeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, opts.Timeout)
		defer cancel()
	}
	rule := res.Rule
	if cfg.Key == "ip" {
		// Overrides were matched on the exact address; count by its block.
		clientKey = clientip.Bucket(clientKey, opts.IPv6Prefix, res.PrefixBits)
	}
	key := opts.Limiter.Key(res.Bucket, clientKey)
	d.rule = rule.Limiter()
	start := time.Now()
	d.res, d.err = opts.Limiter.Allow(ctx, key, d.rule, rule.Cost)
	switch {
	case opts.Metrics == nil:
	case d.res.Cached:
		// Not a backend round trip, so it would only dilute the latency
		// histogram.
		opts.Metrics.DenyCacheHits.WithLabelValues(rule.Name).Inc()
	default:
		opts.Metrics.Latency.WithLabelValues(rule.Name, string(d.rule.Algorithm)).Observe(time.Since(start).Seconds())
	}
	if d.err == nil {
		return d
	}

	if errors.Is(d.err, limiter.ErrCircuitOpen) {
		opts.Logger.Debug("rate limiter circuit open", "rule", rule.Name)
	} else {
		opts.Logger.Error("rate limiter backend error", "rule", rule.Name, "err", d.err)
	}
	if opts.Metrics != nil {
		opts.Metrics.Errors.WithLabelValues(rule.Name).Inc()
	}
	if rules.FailurePolicy == config.FailLocal && opts.Fallback != nil {
		d.rule = rules.LocalRule(rule)
		d.prefix = "fallback_"
		d.res, d.err = opts.Fallback.Allow(ctx, key, d.rule, rule.Cost)
	}
	return d
}

// setHeaders writes the IETF draft RateLimit-* headers.
func setHeaders(h http.Header, res limiter.Result, rule limiter.Rule) {
	h.Set("RateLimit-Limit", strconv.FormatInt(res.Limit, 10))
	h.Set("RateLimit-Remaining", strconv.FormatInt(res.Remaining, 10))
	h.Set("RateLimit-Reset", strconv.FormatInt(ceilSeconds(res.ResetAfter), 10))
	h.Set("RateLimit-Policy", strconv.FormatInt(rule.Limit, 10)+";w="+strconv.FormatInt(ceilSeconds(rule.Window), 10))
}

func record(m *metrics.Metrics, rule *config.Rule, tier, outcome string) {
	if m == nil {
		return
	}
	m.Decisions.WithLabelValues(rule.Name, string(rule.Algorithm), outcome).Inc()
	if tier != "" {
		m.TierDecisions.WithLabelValues(rule.Name, tier, outcome).Inc()
	}
}

func ceilSeconds(d time.Duration) int64 {
	if d <= 0 {
		return 0
	}
	return int64(math.Ceil(d.Seconds()))
}

// clientKey extracts the identity a rule limits on. It returns false when the
// identity is missing (for example, a required header is absent).
func (opts Options) clientKey(r *http.Request, spec string) (string, bool) {
	switch {
	case spec == "global":
		return "global", true
	case strings.HasPrefix(spec, "header:"):
		v := strings.TrimSpace(r.Header.Get(strings.TrimPrefix(spec, "header:")))
		return v, v != ""
	default:
		// All header lines: a proxy may add its own line instead of
		// extending the client's, and only the last entry is the proxy's.
		res := clientip.Resolver{TrustPeer: opts.TrustProxy, Trusted: opts.TrustedProxies}
		return res.Resolve(r.RemoteAddr, r.Header.Values("X-Forwarded-For")), true
	}
}

func writeError(w http.ResponseWriter, status int, code, msg string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(map[string]string{"error": code, "message": msg})
}
