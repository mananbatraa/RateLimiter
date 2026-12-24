// Package metrics defines the Prometheus metrics exported by the limiter.
package metrics

import "github.com/prometheus/client_golang/prometheus"

// Metrics groups the collectors so tests can use an isolated registry.
type Metrics struct {
	Decisions *prometheus.CounterVec
	Latency   *prometheus.HistogramVec
	Errors    *prometheus.CounterVec
	// BreakerOpen is 1 while the Redis circuit breaker is open.
	BreakerOpen prometheus.Gauge
	// TierDecisions counts decisions made under a per-client override.
	TierDecisions *prometheus.CounterVec
	// DenyCacheHits counts denials answered in process, without Redis.
	DenyCacheHits *prometheus.CounterVec
	// RuleReloads counts rules file reloads by result (reloaded, unchanged, rejected).
	RuleReloads *prometheus.CounterVec
}

// New creates the collectors and registers them with reg.
func New(reg prometheus.Registerer) *Metrics {
	m := &Metrics{
		Decisions: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: "ratelimiter",
			Name:      "decisions_total",
			Help:      "Rate limit decisions by rule, algorithm and outcome (allowed, limited, fallback_allowed, fallback_limited, error_allowed, error_rejected; shadow rules record shadow_allowed, shadow_limited, shadow_error, fallback_shadow_allowed, fallback_shadow_limited; exempt and shadow_exempt for exempt overrides).",
		}, []string{"rule", "algorithm", "outcome"}),
		Latency: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Namespace: "ratelimiter",
			Name:      "decision_duration_seconds",
			Help:      "Time spent deciding, including the Redis round trip. Deny cache hits are not observed.",
			Buckets:   []float64{.0001, .00025, .0005, .001, .0025, .005, .01, .025, .05, .1},
		}, []string{"rule", "algorithm"}),
		Errors: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: "ratelimiter",
			Name:      "backend_errors_total",
			Help:      "Limiter backend (Redis) errors by rule.",
		}, []string{"rule"}),
		BreakerOpen: prometheus.NewGauge(prometheus.GaugeOpts{
			Namespace: "ratelimiter",
			Name:      "breaker_open",
			Help:      "1 while the Redis circuit breaker is open and the failure policy applies without calling Redis.",
		}),
		TierDecisions: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: "ratelimiter",
			Name:      "tier_decisions_total",
			Help:      "Decisions made under a per-client override, by rule, override (tier) and outcome. Also counted in decisions_total.",
		}, []string{"rule", "tier", "outcome"}),
		DenyCacheHits: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: "ratelimiter",
			Name:      "deny_cache_hits_total",
			Help:      "Repeat denials answered by the in-process deny cache without a Redis call, by rule. Also counted in decisions_total as limited or shadow_limited.",
		}, []string{"rule"}),
		RuleReloads: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: "ratelimiter",
			Name:      "rule_reloads_total",
			Help:      "Rules file reload attempts by result (reloaded, unchanged, rejected).",
		}, []string{"result"}),
	}
	reg.MustRegister(m.Decisions, m.Latency, m.Errors, m.BreakerOpen, m.RuleReloads, m.TierDecisions, m.DenyCacheHits)
	return m
}
