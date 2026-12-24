package limiter

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// countingLimiter counts calls that reach the wrapped limiter and can fail,
// or take (simulated) time after deciding.
type countingLimiter struct {
	Limiter
	calls atomic.Int64
	err   error
	after func()
}

func (c *countingLimiter) Key(ruleName, key string) string { return ruleName + ":" + key }

func (c *countingLimiter) Allow(ctx context.Context, key string, rule Rule, cost int64) (Result, error) {
	c.calls.Add(1)
	if c.err != nil {
		return Result{}, c.err
	}
	res, err := c.Limiter.Allow(ctx, key, rule, cost)
	if c.after != nil {
		c.after()
	}
	return res, err
}

func newCached(opts DenyCacheOptions) (*DenyCache, *countingLimiter, *fakeClock) {
	clk := newFakeClock()
	next := &countingLimiter{Limiter: NewMemory(clk.Now)}
	opts.Now = clk.Now
	return NewDenyCache(next, opts), next, clk
}

func mustAllow(t *testing.T, l Limiter, key string, rule Rule, cost int64) Result {
	t.Helper()
	res, err := l.Allow(context.Background(), key, rule, cost)
	if err != nil {
		t.Fatalf("Allow: %v", err)
	}
	return res
}

var oneADay = Rule{Algorithm: SlidingWindowLog, Limit: 1, Window: 24 * time.Hour}

func TestDenyCacheServesRepeatDenials(t *testing.T) {
	c, next, clk := newCached(DenyCacheOptions{MaxTTL: time.Hour})
	rule := Rule{Algorithm: SlidingWindowLog, Limit: 1, Window: 10 * time.Second}

	if res := mustAllow(t, c, "k", rule, 1); !res.Allowed || res.Cached {
		t.Fatalf("first request: %+v", res)
	}
	if res := mustAllow(t, c, "k", rule, 1); res.Allowed || res.Cached {
		t.Fatalf("first denial should come from the backend: %+v", res)
	}
	clk.Advance(4 * time.Second)
	res := mustAllow(t, c, "k", rule, 1)
	if res.Allowed || !res.Cached {
		t.Fatalf("repeat denial should be cached: %+v", res)
	}
	if res.RetryAfter != 6*time.Second || res.ResetAfter != 6*time.Second || res.Limit != 1 {
		t.Fatalf("waits should count down with the clock: %+v", res)
	}
	if n := next.calls.Load(); n != 2 {
		t.Fatalf("backend called %d times, want 2", n)
	}
	clk.Advance(6 * time.Second)
	if res := mustAllow(t, c, "k", rule, 1); !res.Allowed {
		t.Fatalf("request at RetryAfter should pass: %+v", res)
	}
}

func TestDenyCacheMaxTTLRechecksBackend(t *testing.T) {
	c, next, clk := newCached(DenyCacheOptions{}) // default 1s
	mustAllow(t, c, "k", oneADay, 1)
	mustAllow(t, c, "k", oneADay, 1)

	// The backend loses its state (key deleted, failover): the client gets
	// back in after MaxTTL, not after the day-long RetryAfter.
	next.Limiter = NewMemory(clk.Now)
	clk.Advance(999 * time.Millisecond)
	if res := mustAllow(t, c, "k", oneADay, 1); !res.Cached {
		t.Fatalf("want a cached denial inside MaxTTL, got %+v", res)
	}
	clk.Advance(time.Millisecond)
	if res := mustAllow(t, c, "k", oneADay, 1); !res.Allowed {
		t.Fatalf("want a fresh decision at MaxTTL, got %+v", res)
	}
}

// The deadline must run from before the backend call: a slow reply may
// shorten the cached denial but never stretch it past the real unlock time.
func TestDenyCacheIgnoresReplyLatency(t *testing.T) {
	c, next, clk := newCached(DenyCacheOptions{MaxTTL: time.Hour})
	rule := Rule{Algorithm: SlidingWindowLog, Limit: 1, Window: time.Second}
	mustAllow(t, c, "k", rule, 1)
	next.after = func() { clk.Advance(300 * time.Millisecond) }
	mustAllow(t, c, "k", rule, 1)
	next.after = nil
	if res := mustAllow(t, c, "k", rule, 1); !res.Cached || res.RetryAfter != 700*time.Millisecond {
		t.Fatalf("got %+v, want a cached denial with 700ms left", res)
	}
	clk.Advance(700 * time.Millisecond)
	if res := mustAllow(t, c, "k", rule, 1); !res.Allowed {
		t.Fatalf("over-rejected after a slow reply: %+v", res)
	}
}

func TestDenyCacheKeepsRequestsApart(t *testing.T) {
	c, _, _ := newCached(DenyCacheOptions{MaxTTL: time.Hour})
	rule := Rule{Algorithm: SlidingWindowLog, Limit: 5, Window: time.Minute}
	mustAllow(t, c, "k", rule, 3)
	if res := mustAllow(t, c, "k", rule, 3); res.Allowed {
		t.Fatalf("cost 3 should not fit: %+v", res)
	}
	if res := mustAllow(t, c, "k", rule, 1); !res.Allowed {
		t.Errorf("a cheaper request still fits: %+v", res)
	}
	if res := mustAllow(t, c, "other", rule, 3); !res.Allowed {
		t.Errorf("another client was denied: %+v", res)
	}
	raised := rule
	raised.Limit = 50 // hot reload
	if res := mustAllow(t, c, "k", raised, 3); !res.Allowed {
		t.Errorf("a raised limit must apply at once: %+v", res)
	}
}

func TestDenyCacheDoesNotCacheErrors(t *testing.T) {
	c, next, _ := newCached(DenyCacheOptions{})
	next.err = errors.New("redis down")
	for range 3 {
		if _, err := c.Allow(context.Background(), "k", oneADay, 1); !errors.Is(err, next.err) {
			t.Fatalf("err = %v", err)
		}
	}
	if next.calls.Load() != 3 || c.Len() != 0 {
		t.Fatalf("calls %d, entries %d; want 3, 0", next.calls.Load(), c.Len())
	}
}

func TestDenyCacheIsBounded(t *testing.T) {
	c, _, clk := newCached(DenyCacheOptions{MaxEntries: 2 * denyShards})
	deny := func(prefix string, n int) {
		for i := range n {
			key := fmt.Sprintf("%s%d", prefix, i)
			mustAllow(t, c, key, oneADay, 1)
			mustAllow(t, c, key, oneADay, 1)
			if res := mustAllow(t, c, key, oneADay, 1); !res.Cached {
				t.Fatalf("newest denial %s should be cached", key)
			}
		}
	}
	deny("a", 2000)
	if n := c.Len(); n > 2*denyShards {
		t.Fatalf("%d entries, bound %d", n, 2*denyShards)
	}
	clk.Advance(2 * time.Second)
	deny("b", 2000) // expired entries make way
	if n := c.Len(); n > 2*denyShards {
		t.Fatalf("%d entries after expiry, bound %d", n, 2*denyShards)
	}
}

func TestDenyCacheEvictsExpiredFirst(t *testing.T) {
	sh := &denyShard{entries: map[denyKey]denial{}}
	entry := func(ttl time.Duration) denial { return denial{at: t0, expires: t0.Add(ttl)} }
	sh.put(denyKey{key: "live"}, entry(time.Hour), 3)
	sh.put(denyKey{key: "soon"}, entry(time.Minute), 3)
	sh.put(denyKey{key: "dead"}, entry(0), 3)
	sh.put(denyKey{key: "new1"}, entry(time.Hour), 3)
	if _, ok := sh.entries[denyKey{key: "dead"}]; ok || len(sh.entries) != 3 {
		t.Fatalf("the expired entry should go first: %v", sh.entries)
	}
	sh.put(denyKey{key: "new2"}, entry(time.Hour), 3)
	if _, ok := sh.entries[denyKey{key: "soon"}]; ok || len(sh.entries) != 3 {
		t.Fatalf("then the one closest to expiring: %v", sh.entries)
	}
}

// TestPropertyDenyCacheNeverChangesADecision is the cache's contract: two
// replicas with their own caches share one backend, and every decision they
// make must equal the one an identical uncached backend makes for the same
// traffic. A denial held a moment too long would show up as a mismatch.
func TestPropertyDenyCacheNeverChangesADecision(t *testing.T) {
	for _, b := range backends {
		for _, alg := range []Algorithm{SlidingWindowLog, SlidingWindowCounter, TokenBucket} {
			t.Run(b.name+"/"+string(alg), func(t *testing.T) {
				hits := 0
				forEachSeed(t, func(t *testing.T, rng *rand.Rand) {
					// Limits that divide the window keep token arithmetic exact.
					rule := Rule{Algorithm: alg, Limit: []int64{1, 2, 4, 5, 8, 10, 20}[rng.IntN(7)], Window: time.Second}
					plain, advPlain := b.new(t)
					shared, advShared := b.new(t)
					clk := newFakeClock()
					opts := DenyCacheOptions{MaxTTL: time.Hour, Now: clk.Now}
					var replicas [2]*DenyCache
					for i := range replicas {
						replicas[i] = NewDenyCache(&countingLimiter{Limiter: shared}, opts)
					}
					for i, s := range randomSteps(rng, 400, rule.Window/4, rule.Capacity()) {
						advPlain(s.advance)
						advShared(s.advance)
						clk.Advance(s.advance)
						want := mustAllow(t, plain, "k", rule, s.cost)
						got := mustAllow(t, replicas[rng.IntN(2)], "k", rule, s.cost)
						if got.Allowed != want.Allowed {
							t.Fatalf("step %d (%+v, rule %+v): cached %+v, plain %+v", i, s, rule, got, want)
						}
						if got.Cached {
							hits++
							if got.RetryAfter <= 0 || got.RetryAfter > want.RetryAfter+time.Microsecond {
								t.Fatalf("step %d: cached RetryAfter %v, plain %v", i, got.RetryAfter, want.RetryAfter)
							}
						}
					}
				})
				if hits == 0 {
					t.Fatal("the traffic never hit the cache, so this proved nothing")
				}
			})
		}
	}
}

func TestDenyCacheConcurrent(t *testing.T) {
	next := &countingLimiter{Limiter: NewMemory(nil)}
	c := NewDenyCache(next, DenyCacheOptions{MaxTTL: time.Hour, MaxEntries: 1})
	rule := Rule{Algorithm: TokenBucket, Limit: 100, Window: 24 * time.Hour}
	var allowed atomic.Int64
	var wg sync.WaitGroup
	for g := range 16 {
		wg.Go(func() {
			for i := range 500 {
				if res, err := c.Allow(context.Background(), "hot", rule, 1); err != nil {
					t.Error(err)
				} else if res.Allowed {
					allowed.Add(1)
				}
				// Unique keys churn the shards alongside the hot one.
				_, _ = c.Allow(context.Background(), fmt.Sprintf("%d-%d", g, i), oneADay, 1)
			}
		})
	}
	wg.Wait()
	if got := allowed.Load(); got != 100 {
		t.Fatalf("allowed %d, want exactly 100", got)
	}
}

func BenchmarkDenyCacheHit(b *testing.B) {
	c := NewDenyCache(&countingLimiter{Limiter: NewMemory(nil)}, DenyCacheOptions{MaxTTL: time.Hour})
	for range 2 {
		_, _ = c.Allow(context.Background(), "k", oneADay, 1)
	}
	b.ReportAllocs()
	for b.Loop() {
		if res, _ := c.Allow(context.Background(), "k", oneADay, 1); !res.Cached {
			b.Fatal("miss")
		}
	}
}
