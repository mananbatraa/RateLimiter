// Package config loads rate limiting rules from YAML and server settings
// from environment variables.
package config

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"net/http"
	"net/netip"
	"os"
	"slices"
	"strconv"
	"strings"
	"time"

	"gopkg.in/yaml.v3"

	"github.com/mananbatraa/RateLimiter/internal/clientip"
	"github.com/mananbatraa/RateLimiter/internal/limiter"
)

// FailurePolicy decides what happens to a request when Redis is unavailable.
type FailurePolicy string

const (
	// FailOpen lets requests through when the limiter errors.
	FailOpen FailurePolicy = "open"
	// FailClosed rejects requests with 503 when the limiter errors.
	FailClosed FailurePolicy = "closed"
	// FailLocal falls back to an in-process limiter on each replica when
	// the limiter errors, so abusive clients stay limited during an outage.
	FailLocal FailurePolicy = "local"
)

// Rule is one entry in the rules file.
type Rule struct {
	Name       string            `yaml:"name"`
	PathPrefix string            `yaml:"path_prefix"`
	Methods    []string          `yaml:"methods"`
	Algorithm  limiter.Algorithm `yaml:"algorithm"`
	Limit      int64             `yaml:"limit"`
	Window     time.Duration     `yaml:"window"`
	Burst      int64             `yaml:"burst"`
	// Key selects the client identity: "ip", "header:<Name>" or "global".
	Key string `yaml:"key"`
	// Cost is how many units each request consumes. Defaults to 1.
	Cost int64 `yaml:"cost"`
	// Shadow evaluates and counts the rule without enforcing it: requests
	// over the limit are let through and recorded as "shadow_limited", no
	// RateLimit-* headers are sent, and limiter errors never reject. Every
	// matching shadow rule runs alongside the first matching enforcing rule,
	// so a new limit can be trialled next to the one in force.
	Shadow bool `yaml:"shadow"`
	// Overrides give listed clients different limits than the rule's own:
	// pricing tiers, a partner with a raised quota, or exempt internal
	// callers. See Resolve.
	Overrides []Override `yaml:"overrides"`

	// Built by normalize from Overrides.
	exact  map[string]*Override
	hashed map[[sha256.Size]byte]*Override
	nets   []prefixOverride
}

// Override is a per-client exception to a rule. A client listed in an
// override is limited by the override's limit, window and burst (the
// algorithm and cost stay the rule's), in a bucket of its own, or not at all
// when Exempt is set.
type Override struct {
	// Name labels the override (for example a pricing tier) in metrics, logs
	// and Redis keys. Unique within its rule.
	Name string `yaml:"name"`
	// Clients lists the client keys the override applies to. An entry is an
	// exact client key (an API key, an IP address), "sha256:<hex>" for the
	// SHA-256 of a client key so secrets stay out of the rules file, or, for
	// rules keyed by ip, a CIDR prefix such as 10.0.0.0/8. A client matching
	// several prefixes gets the most specific one; an exact or hashed entry
	// beats any prefix.
	Clients []string `yaml:"clients"`
	// Limit, Window and Burst replace the rule's values. Window defaults to
	// the rule's window. Burst is not inherited: unset, it equals Limit.
	Limit  int64         `yaml:"limit"`
	Window time.Duration `yaml:"window"`
	Burst  int64         `yaml:"burst"`
	// Exempt clients are never limited and never touch the limiter backend.
	// Exempt overrides take no limit, window or burst.
	Exempt bool `yaml:"exempt"`

	rule   *Rule  // the effective rule, built by normalize
	bucket string // "<rule>@<override>"
}

// Effective returns the rule a client of this override is limited by: the
// configured rule with the override's limit, window and burst. It is nil
// until the rules file has been parsed.
func (ov *Override) Effective() *Rule { return ov.rule }

type prefixOverride struct {
	prefix netip.Prefix
	ov     *Override
}

// Resolution is the outcome of Rule.Resolve for one client.
type Resolution struct {
	// Rule is the effective rule: the rule itself, or a copy carrying the
	// override's limits. Its Name is always the configured rule's name.
	Rule *Rule
	// Override is the matching override, or nil.
	Override *Override
	// Bucket names the limiter state: the rule's name, or "<rule>@<override>"
	// so an override never shares counters with the base limit.
	Bucket string
	// PrefixBits is the length of the address prefix that selected the
	// override on an ip-keyed rule (128 for a single IPv6 address), or 0. A
	// client block must not be counted wider than this.
	PrefixBits int
}

// Exempt reports whether the client must not be limited at all.
func (res Resolution) Exempt() bool { return res.Override != nil && res.Override.Exempt }

// Tier is the matching override's name, or "" for the rule's own limit.
func (res Resolution) Tier() string {
	if res.Override == nil {
		return ""
	}
	return res.Override.Name
}

// Resolve picks the limits that apply to clientKey under r. Lookups are a
// map hit for exact and hashed entries plus a scan of the CIDR entries, so
// the per-request cost stays flat however many API keys are listed.
func (r *Rule) Resolve(clientKey string) Resolution {
	if ov, bits := r.match(clientKey); ov != nil {
		return Resolution{Rule: ov.rule, Override: ov, Bucket: ov.bucket, PrefixBits: bits}
	}
	return Resolution{Rule: r, Bucket: r.Name}
}

// match finds clientKey's override and, on ip-keyed rules, the length of the
// prefix that matched.
func (r *Rule) match(clientKey string) (*Override, int) {
	if len(r.Overrides) == 0 {
		return nil, 0
	}
	if r.Key == "ip" {
		addr, err := netip.ParseAddr(clientKey)
		if err != nil {
			return nil, 0
		}
		addr = addr.Unmap()
		var best *prefixOverride
		for i := range r.nets {
			p := &r.nets[i]
			if p.prefix.Contains(addr) && (best == nil || p.prefix.Bits() > best.prefix.Bits()) {
				best = p
			}
		}
		if best != nil && best.prefix.IsSingleIP() {
			return best.ov, best.prefix.Bits()
		}
		if len(r.hashed) > 0 {
			if ov := r.hashed[sha256.Sum256([]byte(addr.String()))]; ov != nil {
				return ov, addr.BitLen()
			}
		}
		if best != nil {
			return best.ov, best.prefix.Bits()
		}
		return nil, 0
	}
	if ov := r.exact[clientKey]; ov != nil {
		return ov, 0
	}
	if len(r.hashed) > 0 {
		return r.hashed[sha256.Sum256([]byte(clientKey))], 0
	}
	return nil, 0
}

// Limiter converts the rule to the limiter package's representation.
func (r Rule) Limiter() limiter.Rule {
	return limiter.Rule{Algorithm: r.Algorithm, Limit: r.Limit, Window: r.Window, Burst: r.Burst}
}

// Matches reports whether the rule applies to the request.
func (r Rule) Matches(req *http.Request) bool {
	if !strings.HasPrefix(req.URL.Path, r.PathPrefix) {
		return false
	}
	return len(r.Methods) == 0 || slices.Contains(r.Methods, req.Method)
}

// Rules is the parsed rules file.
type Rules struct {
	FailurePolicy FailurePolicy `yaml:"failure_policy"`
	// LocalReplicas is how many replicas share traffic. Under the "local"
	// policy each replica enforces limit/LocalReplicas (at least 1), so the
	// fleet-wide total stays close to the configured limit. Defaults to 1.
	LocalReplicas int64 `yaml:"local_replicas"`
	// Rules are matched in order; the first match wins.
	Rules []Rule `yaml:"rules"`
	// Default applies when no rule matches. Optional.
	Default *Rule `yaml:"default"`
}

// Current returns rs itself, so a fixed *Rules can be used wherever a
// reloadable source of rules is expected.
func (rs *Rules) Current() *Rules { return rs }

// LocalRule returns r scaled down for one of LocalReplicas replicas.
func (rs *Rules) LocalRule(r *Rule) limiter.Rule {
	lr := r.Limiter()
	n := max(rs.LocalReplicas, 1)
	if n == 1 {
		return lr
	}
	lr.Limit = max(lr.Limit/n, 1)
	if lr.Burst > 0 {
		lr.Burst = max(lr.Burst/n, 1)
	}
	// Keep a request's cost admissible after scaling.
	if lr.Capacity() < r.Cost {
		if lr.Burst > 0 {
			lr.Burst = r.Cost
		} else {
			lr.Limit = r.Cost
		}
	}
	return lr
}

// Match returns the first enforcing (non-shadow) rule matching req, then the
// default, or nil. Shadow rules never take a request away from the rule that
// enforces it; see ShadowMatches.
func (rs *Rules) Match(req *http.Request) *Rule {
	for i := range rs.Rules {
		if !rs.Rules[i].Shadow && rs.Rules[i].Matches(req) {
			return &rs.Rules[i]
		}
	}
	return rs.Default
}

// ShadowMatches returns every shadow rule matching req, in file order. They
// are evaluated in addition to the enforcing rule from Match, so a candidate
// limit can be observed on live traffic next to the limit in force.
func (rs *Rules) ShadowMatches(req *http.Request) []*Rule {
	var out []*Rule
	for i := range rs.Rules {
		if rs.Rules[i].Shadow && rs.Rules[i].Matches(req) {
			out = append(out, &rs.Rules[i])
		}
	}
	return out
}

// ParseRules decodes and validates a rules document.
func ParseRules(data []byte) (*Rules, error) {
	var rs Rules
	dec := yaml.NewDecoder(strings.NewReader(string(data)))
	dec.KnownFields(true)
	if err := dec.Decode(&rs); err != nil {
		return nil, fmt.Errorf("config: parse rules: %w", err)
	}
	if err := rs.normalize(); err != nil {
		return nil, err
	}
	return &rs, nil
}

// LoadRules reads and parses a rules file.
func LoadRules(path string) (*Rules, error) {
	data, err := os.ReadFile(path) //nolint:gosec // G304: the path comes from operator config (RULES_PATH), not from requests.
	if err != nil {
		return nil, fmt.Errorf("config: %w", err)
	}
	return ParseRules(data)
}

func (rs *Rules) normalize() error {
	switch rs.FailurePolicy {
	case "":
		rs.FailurePolicy = FailOpen
	case FailOpen, FailClosed, FailLocal:
	default:
		return fmt.Errorf("config: failure_policy must be %q, %q or %q", FailOpen, FailClosed, FailLocal)
	}
	switch {
	case rs.LocalReplicas == 0:
		rs.LocalReplicas = 1
	case rs.LocalReplicas < 0:
		return errors.New("config: local_replicas must be >= 1")
	}
	seen := map[string]bool{}
	var errs []error
	for i := range rs.Rules {
		r := &rs.Rules[i]
		if r.Name == "" {
			errs = append(errs, fmt.Errorf("config: rule %d: name is required", i))
			continue
		}
		if seen[r.Name] {
			errs = append(errs, fmt.Errorf("config: rule %q: duplicate name", r.Name))
		}
		seen[r.Name] = true
		if err := normalizeRule(r); err != nil {
			errs = append(errs, err)
		}
	}
	if rs.Default != nil {
		if rs.Default.Name == "" {
			rs.Default.Name = "default"
		}
		if err := normalizeRule(rs.Default); err != nil {
			errs = append(errs, err)
		}
	}
	if len(rs.Rules) == 0 && rs.Default == nil {
		errs = append(errs, errors.New("config: at least one rule or a default is required"))
	}
	return errors.Join(errs...)
}

func normalizeRule(r *Rule) error {
	if r.Algorithm == "" {
		r.Algorithm = limiter.TokenBucket
	}
	if r.Key == "" {
		r.Key = "ip"
	}
	if r.Cost == 0 {
		r.Cost = 1
	}
	for i, m := range r.Methods {
		r.Methods[i] = strings.ToUpper(m)
	}
	if r.Key != "ip" && r.Key != "global" && !strings.HasPrefix(r.Key, "header:") {
		return fmt.Errorf("config: rule %q: key must be ip, global or header:<Name>", r.Name)
	}
	if strings.HasPrefix(r.Key, "header:") && strings.TrimPrefix(r.Key, "header:") == "" {
		return fmt.Errorf("config: rule %q: header key needs a header name", r.Name)
	}
	if err := r.Limiter().Validate(); err != nil {
		return fmt.Errorf("config: rule %q: %w", r.Name, err)
	}
	if r.Cost < 0 || r.Cost > r.Limiter().Capacity() {
		return fmt.Errorf("config: rule %q: cost must be between 1 and capacity", r.Name)
	}
	return r.buildOverrides()
}

// buildOverrides validates r.Overrides and indexes their clients.
func (r *Rule) buildOverrides() error {
	r.exact, r.hashed, r.nets = nil, nil, nil
	if len(r.Overrides) == 0 {
		return nil
	}
	if r.Key == "global" {
		return fmt.Errorf("config: rule %q: overrides need a per-client key (ip or header:<Name>)", r.Name)
	}
	r.exact = map[string]*Override{}
	r.hashed = map[[sha256.Size]byte]*Override{}
	names := map[string]bool{}
	owner := map[string]string{} // canonical client entry -> override name
	var errs []error
	for i := range r.Overrides {
		ov := &r.Overrides[i]
		if err := r.buildOverride(ov, names, owner); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

func (r *Rule) buildOverride(ov *Override, names map[string]bool, owner map[string]string) error {
	where := fmt.Sprintf("config: rule %q: override %q", r.Name, ov.Name)
	switch {
	case ov.Name == "":
		return fmt.Errorf("config: rule %q: override name is required", r.Name)
	case strings.ContainsAny(ov.Name, "{}:@ \t"):
		return fmt.Errorf("%s: name must not contain spaces or any of {}:@", where)
	case names[ov.Name]:
		return fmt.Errorf("%s: duplicate name", where)
	case len(ov.Clients) == 0:
		return fmt.Errorf("%s: clients must list at least one client", where)
	}
	names[ov.Name] = true

	eff := *r
	eff.Overrides, eff.exact, eff.hashed, eff.nets = nil, nil, nil, nil
	if ov.Exempt {
		if ov.Limit != 0 || ov.Window != 0 || ov.Burst != 0 {
			return fmt.Errorf("%s: an exempt override takes no limit, window or burst", where)
		}
	} else {
		eff.Limit, eff.Burst = ov.Limit, ov.Burst
		if ov.Window != 0 {
			eff.Window = ov.Window
		}
		if err := eff.Limiter().Validate(); err != nil {
			return fmt.Errorf("%s: %w", where, err)
		}
		if eff.Cost > eff.Limiter().Capacity() {
			return fmt.Errorf("%s: the rule's cost %d exceeds the override's capacity", where, eff.Cost)
		}
	}
	ov.rule, ov.bucket = &eff, r.Name+"@"+ov.Name

	for _, c := range ov.Clients {
		canon, err := r.indexClient(ov, strings.TrimSpace(c))
		if err != nil {
			return fmt.Errorf("%s: %w", where, err)
		}
		if prev, dup := owner[canon]; dup {
			return fmt.Errorf("%s: client %q is already listed in override %q", where, redact(c), prev)
		}
		owner[canon] = ov.Name
	}
	return nil
}

// indexClient adds one clients entry to the rule's lookup tables and returns
// its canonical form, used to reject a client listed twice.
func (r *Rule) indexClient(ov *Override, c string) (string, error) {
	if c == "" {
		return "", errors.New("empty client entry")
	}
	if len(c) >= 7 && strings.EqualFold(c[:7], "sha256:") {
		b, err := hex.DecodeString(c[7:])
		if err != nil || len(b) != sha256.Size {
			return "", errors.New("sha256: entries need 64 hex digits")
		}
		sum := [sha256.Size]byte(b)
		r.hashed[sum] = ov
		return "sha256:" + hex.EncodeToString(b), nil
	}
	if r.Key != "ip" {
		r.exact[c] = ov
		return hashHex(c), nil
	}
	p, err := clientip.ParsePrefix(c)
	if err != nil {
		return "", fmt.Errorf("%w (the rule is keyed by ip)", err)
	}
	r.nets = append(r.nets, prefixOverride{prefix: p, ov: ov})
	if p.IsSingleIP() {
		return hashHex(p.Addr().String()), nil
	}
	return p.String(), nil
}

func hashHex(s string) string {
	sum := sha256.Sum256([]byte(s))
	return "sha256:" + hex.EncodeToString(sum[:])
}

// redact shortens a client entry for error messages, so a rejected rules
// file does not print a full API key into logs.
func redact(c string) string {
	if len(c) <= 8 || strings.ContainsAny(c, "./:") {
		return c
	}
	return c[:4] + "…"
}

// RedisMode is the Redis deployment the limiter talks to.
type RedisMode string

const (
	// RedisStandalone is a single Redis server (REDIS_ADDR is host:port).
	RedisStandalone RedisMode = "standalone"
	// RedisSentinel finds the current master through Sentinel and follows
	// failovers (REDIS_ADDR lists sentinels, REDIS_MASTER_NAME names the master).
	RedisSentinel RedisMode = "sentinel"
	// RedisCluster shards keys across a Redis Cluster (REDIS_ADDR lists seed
	// nodes). Limiter keys carry a hash tag, so each Lua script touches one slot.
	RedisCluster RedisMode = "cluster"
)

// Server holds process settings read from the environment.
type Server struct {
	ListenAddr string
	// RedisMode selects standalone, sentinel or cluster. Default standalone.
	RedisMode RedisMode
	// RedisAddr is one host:port, or a comma-separated list of sentinels or
	// cluster seed nodes.
	RedisAddr string
	// RedisMasterName is the Sentinel master name (sentinel mode only).
	RedisMasterName string
	RedisPassword   string
	RedisDB         int
	RulesPath       string
	KeyPrefix       string
	// UpstreamURL, when set, turns the server into a rate limiting reverse proxy.
	UpstreamURL string
	// TrustProxy trusts X-Forwarded-For from whoever connects: the ip key
	// is the address the nearest proxy reported. See clientip.Resolver.
	TrustProxy bool
	// TrustedProxies lists the proxies whose X-Forwarded-For entries are
	// believed, for chains of proxies and for ports clients can also reach
	// directly.
	TrustedProxies []netip.Prefix
	// IPv6Prefix is the block size IPv6 clients are limited by.
	IPv6Prefix int
	// RedisTimeout bounds every limiter call.
	RedisTimeout time.Duration
	// RulesReloadInterval polls the rules file for changes. Zero disables
	// polling; SIGHUP always triggers a reload.
	RulesReloadInterval time.Duration
	// BreakerFailures consecutive Redis errors open the circuit breaker for
	// BreakerCooldown, during which the failure policy applies immediately.
	BreakerFailures int
	BreakerCooldown time.Duration
	// DenyCacheTTL caps how long a replica answers a client's repeat denials
	// itself instead of asking Redis. Zero disables the cache.
	DenyCacheTTL time.Duration
	// DenyCacheSize is how many denials a replica remembers.
	DenyCacheSize int
	// AdminToken enables GET /admin/rules for bearers of this token. Empty
	// disables the endpoint.
	AdminToken string
}

// FromEnv reads Server settings, applying defaults.
func FromEnv(getenv func(string) string) (Server, error) {
	get := func(k, def string) string {
		if v := getenv(k); v != "" {
			return v
		}
		return def
	}
	s := Server{
		ListenAddr:      get("LISTEN_ADDR", ":8080"),
		RedisAddr:       get("REDIS_ADDR", "localhost:6379"),
		RedisMode:       RedisMode(strings.ToLower(get("REDIS_MODE", string(RedisStandalone)))),
		RedisMasterName: getenv("REDIS_MASTER_NAME"),
		RedisPassword:   getenv("REDIS_PASSWORD"),
		RulesPath:       get("RULES_PATH", "config/rules.yaml"),
		KeyPrefix:       get("KEY_PREFIX", "rl"),
		UpstreamURL:     getenv("UPSTREAM_URL"),
		AdminToken:      getenv("ADMIN_TOKEN"),
	}
	var err error
	if _, err = fmt.Sscanf(get("REDIS_DB", "0"), "%d", &s.RedisDB); err != nil {
		return s, fmt.Errorf("config: REDIS_DB: %w", err)
	}
	if s.RedisTimeout, err = time.ParseDuration(get("REDIS_TIMEOUT", "50ms")); err != nil {
		return s, fmt.Errorf("config: REDIS_TIMEOUT: %w", err)
	}
	if s.RulesReloadInterval, err = time.ParseDuration(get("RULES_RELOAD_INTERVAL", "0s")); err != nil || s.RulesReloadInterval < 0 {
		return s, fmt.Errorf("config: RULES_RELOAD_INTERVAL: invalid duration %q", getenv("RULES_RELOAD_INTERVAL"))
	}
	if _, err = fmt.Sscanf(get("BREAKER_FAILURES", "5"), "%d", &s.BreakerFailures); err != nil || s.BreakerFailures < 1 {
		return s, fmt.Errorf("config: BREAKER_FAILURES: must be an integer >= 1")
	}
	if s.BreakerCooldown, err = time.ParseDuration(get("BREAKER_COOLDOWN", "1s")); err != nil || s.BreakerCooldown <= 0 {
		return s, fmt.Errorf("config: BREAKER_COOLDOWN: invalid duration %q", getenv("BREAKER_COOLDOWN"))
	}
	if s.DenyCacheTTL, err = time.ParseDuration(get("DENY_CACHE_TTL", "1s")); err != nil || s.DenyCacheTTL < 0 {
		return s, fmt.Errorf("config: DENY_CACHE_TTL: invalid duration %q", getenv("DENY_CACHE_TTL"))
	}
	if s.DenyCacheSize, err = strconv.Atoi(get("DENY_CACHE_SIZE", "65536")); err != nil || s.DenyCacheSize < 1 {
		return s, errors.New("config: DENY_CACHE_SIZE: must be an integer >= 1")
	}
	if err := s.validateRedis(); err != nil {
		return s, err
	}
	switch strings.ToLower(get("TRUST_PROXY", "false")) {
	case "1", "true", "yes":
		s.TrustProxy = true
	case "0", "false", "no":
	default:
		return s, errors.New("config: TRUST_PROXY must be true or false")
	}
	if s.TrustedProxies, err = parseProxies(getenv("TRUSTED_PROXIES")); err != nil {
		return s, fmt.Errorf("config: TRUSTED_PROXIES: %w", err)
	}
	if s.IPv6Prefix, err = strconv.Atoi(get("IPV6_PREFIX", strconv.Itoa(clientip.DefaultIPv6Prefix))); err != nil ||
		s.IPv6Prefix < 32 || s.IPv6Prefix > 128 {
		return s, errors.New("config: IPV6_PREFIX: must be an integer from 32 to 128")
	}
	return s, nil
}

func parseProxies(list string) ([]netip.Prefix, error) {
	var out []netip.Prefix
	for e := range strings.SplitSeq(list, ",") {
		if e = strings.TrimSpace(e); e == "" {
			continue
		}
		p, err := clientip.ParsePrefix(e)
		if err != nil {
			return nil, err
		}
		if p.Bits() == 0 {
			return nil, fmt.Errorf("%q would trust every client to name its own address; list the proxies' networks", e)
		}
		out = append(out, p)
	}
	return out, nil
}

// RedisAddrs splits RedisAddr into its comma-separated addresses.
func (s Server) RedisAddrs() []string {
	var out []string
	for a := range strings.SplitSeq(s.RedisAddr, ",") {
		if a = strings.TrimSpace(a); a != "" {
			out = append(out, a)
		}
	}
	return out
}

func (s Server) validateRedis() error {
	addrs := s.RedisAddrs()
	if len(addrs) == 0 {
		return errors.New("config: REDIS_ADDR must list at least one host:port")
	}
	switch s.RedisMode {
	case RedisStandalone:
		if len(addrs) > 1 {
			return errors.New("config: REDIS_ADDR lists several addresses; set REDIS_MODE=sentinel or cluster")
		}
		if s.RedisMasterName != "" {
			return errors.New("config: REDIS_MASTER_NAME is only used with REDIS_MODE=sentinel")
		}
	case RedisSentinel:
		if s.RedisMasterName == "" {
			return errors.New("config: REDIS_MODE=sentinel requires REDIS_MASTER_NAME")
		}
	case RedisCluster:
		if s.RedisDB != 0 {
			return errors.New("config: Redis Cluster only supports REDIS_DB=0")
		}
		if s.RedisMasterName != "" {
			return errors.New("config: REDIS_MASTER_NAME is only used with REDIS_MODE=sentinel")
		}
	default:
		return fmt.Errorf("config: REDIS_MODE must be %q, %q or %q", RedisStandalone, RedisSentinel, RedisCluster)
	}
	return nil
}
