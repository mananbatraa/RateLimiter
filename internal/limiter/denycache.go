package limiter

import (
	"context"
	"hash/maphash"
	"sync"
	"time"
)

const (
	denyShards = 64
	// denyEvictSample is how many entries a full shard looks at to make room.
	denyEvictSample = 8

	defaultDenyTTL     = time.Second
	defaultDenyEntries = 65536
)

// DenyCacheOptions tunes a DenyCache.
type DenyCacheOptions struct {
	// MaxTTL caps how long a denial is served without asking the backend
	// again. It bounds how long the replica can miss state that disappeared
	// from Redis (an operator deleting a key, a failover that lost writes).
	// Defaults to 1s.
	MaxTTL time.Duration
	// MaxEntries bounds the cache. Defaults to 65536.
	MaxEntries int
	// Now overrides the clock in tests.
	Now func() time.Time
}

// DenyCache remembers denials in process, so a client that keeps hammering a
// limit it has already exhausted is rejected without a Redis round trip.
//
// This never rejects a request the backend would have admitted. When a
// request is denied, RetryAfter is the earliest moment the same request could
// fit: tokens refill at a fixed rate, log entries expire at fixed times and
// the previous window's weight decays linearly, while anything other replicas
// admit in the meantime can only push that moment further away. Admissions
// are never cached, so limits stay exact across replicas.
//
// The deadline is counted from before the backend call. The backend decided
// later than that, so network delay makes an entry expire early, never late,
// and only elapsed local time is used: clock skew with Redis does not matter.
//
// The rule is part of the cache key, so a hot reload that changes a limit
// takes effect at once.
type DenyCache struct {
	next     KeyedLimiter
	maxTTL   time.Duration
	perShard int
	now      func() time.Time
	seed     maphash.Seed
	shards   [denyShards]denyShard
}

type denyShard struct {
	mu      sync.Mutex
	entries map[denyKey]denial
}

type denyKey struct {
	key  string
	rule Rule
	cost int64
}

type denial struct {
	res     Result
	at      time.Time // when the backend was asked
	expires time.Time
}

// NewDenyCache wraps next.
func NewDenyCache(next KeyedLimiter, opts DenyCacheOptions) *DenyCache {
	if opts.MaxTTL <= 0 {
		opts.MaxTTL = defaultDenyTTL
	}
	if opts.MaxEntries <= 0 {
		opts.MaxEntries = defaultDenyEntries
	}
	if opts.Now == nil {
		opts.Now = time.Now
	}
	c := &DenyCache{
		next:     next,
		maxTTL:   opts.MaxTTL,
		perShard: max(opts.MaxEntries/denyShards, 1),
		now:      opts.Now,
		seed:     maphash.MakeSeed(),
	}
	for i := range c.shards {
		c.shards[i].entries = make(map[denyKey]denial)
	}
	return c
}

// Key implements KeyedLimiter.
func (c *DenyCache) Key(ruleName, key string) string { return c.next.Key(ruleName, key) }

// Allow implements Limiter. Results served from the cache have Cached set.
func (c *DenyCache) Allow(ctx context.Context, key string, rule Rule, cost int64) (Result, error) {
	k := denyKey{key: key, rule: rule, cost: cost}
	sh := &c.shards[maphash.String(c.seed, key)%denyShards]
	start := c.now()
	if res, ok := sh.get(k, start); ok {
		return res, nil
	}

	res, err := c.next.Allow(ctx, key, rule, cost)
	if err != nil || res.Allowed {
		return res, err
	}
	// Backends round RetryAfter up to the next microsecond; give that back.
	if ttl := min(res.RetryAfter-time.Microsecond, c.maxTTL); ttl > 0 {
		sh.put(k, denial{res: res, at: start, expires: start.Add(ttl)}, c.perShard)
	}
	return res, nil
}

// Len reports how many denials are held, including expired ones that have
// not been evicted yet.
func (c *DenyCache) Len() int {
	n := 0
	for i := range c.shards {
		sh := &c.shards[i]
		sh.mu.Lock()
		n += len(sh.entries)
		sh.mu.Unlock()
	}
	return n
}

// get returns the cached denial for k with its waits counted down to now.
func (sh *denyShard) get(k denyKey, now time.Time) (Result, bool) {
	sh.mu.Lock()
	defer sh.mu.Unlock()
	d, ok := sh.entries[k]
	if !ok {
		return Result{}, false
	}
	if !now.Before(d.expires) {
		delete(sh.entries, k)
		return Result{}, false
	}
	res, age := d.res, now.Sub(d.at)
	res.RetryAfter -= age // positive: expires is before at+RetryAfter
	res.ResetAfter = max(res.ResetAfter-age, 0)
	res.Cached = true
	return res, true
}

func (sh *denyShard) put(k denyKey, d denial, limit int) {
	sh.mu.Lock()
	defer sh.mu.Unlock()
	if _, exists := sh.entries[k]; !exists && len(sh.entries) >= limit {
		sh.evict(d.at)
	}
	sh.entries[k] = d
}

// evict makes room for one entry in constant time: it looks at a few entries
// (map iteration starts at a random one), drops those that have expired, and
// if none have, the one closest to expiring.
func (sh *denyShard) evict(now time.Time) {
	var (
		victim  denyKey
		soonest time.Time
		seen    int
		freed   bool
	)
	for k, d := range sh.entries {
		if !now.Before(d.expires) {
			delete(sh.entries, k)
			freed = true
		} else if soonest.IsZero() || d.expires.Before(soonest) {
			victim, soonest = k, d.expires
		}
		if seen++; seen == denyEvictSample {
			break
		}
	}
	if !freed {
		delete(sh.entries, victim)
	}
}
