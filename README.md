# RateLimiter

A distributed API rate limiter in Go, backed by Redis. Any number of app replicas share one Redis, and limits hold across all of them. Each decision is a single atomic Lua script that takes about 30 µs.

It ships as a gateway you can run in front of any HTTP service (`UPSTREAM_URL`), as Go middleware you can drop into your own server, or as gRPC interceptors that enforce the same rules on unary and streaming calls.

- **Three algorithms:** token bucket, sliding window log and sliding window counter, chosen per route.
- **Atomic and skew-proof:** every check is one Redis Lua script that reads the clock with Redis `TIME`, so there are no read-modify-write races and no reliance on app server clocks.
- **Per-route YAML rules:** match on path prefix and method, then limit by client IP, API key header or a global budget. Rules can also give a request a weighted cost.
- **Standard headers:** `RateLimit-Limit`, `RateLimit-Remaining`, `RateLimit-Reset` and `RateLimit-Policy` (IETF draft), plus `Retry-After` on `429`.
- **Graceful degradation:** if Redis is down, fail open (serve traffic), fail closed (`503`), or fail **local**: keep limiting with an in-process limiter on each replica that makes the same decisions as the Lua scripts. A circuit breaker stops paying the Redis timeout on every request during an outage.
- **gRPC too:** unary and stream server interceptors share the rules file, limiters, failure policy, shadow rules and metrics with the HTTP middleware. Limited calls fail with `RESOURCE_EXHAUSTED` carrying standard `RetryInfo` and `ErrorInfo` details, and `ratelimit-*` / `retry-after` arrive as response metadata.
- **Per-client tiers and allowlists:** `overrides` give listed API keys, IPs or CIDR ranges their own limits (a pricing tier, a partner quota) in a bucket of their own, or exempt them entirely. Keys can be listed as SHA-256 hashes so secrets stay out of the rules file; lookup is a map hit, 13 ns with 10,000 keys listed and no allocations.
- **Floods stay off Redis:** once a client is over its limit, each replica answers its repeat requests from an in-process deny cache: 0.2 µs instead of 23 µs and no Redis call, with the same decisions Redis would have made (see [Deny cache](#deny-cache)).
- **Per-IP limits that hold:** `X-Forwarded-For` is read from the right through the proxies you list, so forged entries are ignored, and IPv6 clients are limited per /64, so rotating addresses doesn't help (see [Who is the client?](#who-is-the-client)).
- **Shadow rules:** mark a rule `shadow: true` to run a candidate limit on live traffic next to the one in force. Would-be rejections are counted and logged, but never enforced.
- **Any Redis topology:** standalone, Sentinel (follows failovers) or Cluster (`REDIS_MODE`). Keys carry a hash tag, so every Lua script stays on one slot; integration tests check exact limits on a 3-master cluster and across a live Sentinel failover.
- **Hot reload:** edit `rules.yaml` and send `SIGHUP` (or let it poll). Invalid edits are rejected and the last good rules stay in force.
- **Kubernetes:** a Helm chart (`deploy/helm/ratelimiter`) mounts the rules from a ConfigMap so `helm upgrade` changes limits with no pod restart, derives `local_replicas` from the replica count (or HPA maximum), and keeps pods Ready through a Redis outage so the fallback can do its job. CI installs it on kind and proves all three.
- **Observability:** Prometheus metrics for decisions, latency, backend errors, breaker state and reloads, a provisioned Grafana dashboard, `/healthz`, `/readyz`, and a token-protected `/admin/rules` that shows the rules in force and the hash of the file they came from.
- **Load tested:** k6 against two replicas lets through 319 of 6,000 requests where the configured limit allows 320, with p99 under 1.5 ms; with Redis stopped mid-run the local fallback holds the same ~11 req/s and no request fails (see [Load test results](#load-test-results)).
- **Tested:** 252 test cases plus two fuzz targets, golangci-lint clean. Property tests drive random traffic through both backends and check that no window ever admits more than the algorithm allows, a differential test checks the in-memory fallback matches the Lua scripts decision for decision, and a concurrency test against real Redis fires 500 requests at once and checks that exactly 100 get through.

## Architecture

```mermaid
flowchart LR
    C[Clients] --> LB[Load balancer]
    LB --> A[limiter replica A]
    LB --> B[limiter replica B]
    A -- "EVALSHA (atomic Lua)" --> R[(Redis)]
    B -- "EVALSHA (atomic Lua)" --> R
    A -- allowed --> U[Upstream service]
    B -- allowed --> U
    P[Prometheus] -. scrape /metrics .-> A
    P -. scrape /metrics .-> B
    G[Grafana] -. query .-> P
```

Inside a replica, the Redis limiter sits behind a deny cache and a circuit breaker, with an in-process limiter as the fallback:

```mermaid
flowchart LR
    MW[Middleware] --> DC{Deny cache}
    DC -- "already over limit" --> E429[429]
    DC -- otherwise --> BR{Circuit breaker}
    BR -- closed --> RL[Redis limiter<br/>Lua scripts] --> R[(Redis)]
    BR -- "open / error" --> FP{failure_policy}
    FP -- open --> ALLOW[serve request]
    FP -- closed --> E503[503]
    FP -- local --> ML["Memory limiter<br/>limit / local_replicas"]
    RS[(rules.yaml)] -- "SIGHUP / poll<br/>atomic swap" --> MW
```

Request flow inside one replica:

```mermaid
sequenceDiagram
    participant Client
    participant MW as Middleware
    participant Redis
    participant App as Upstream
    Client->>MW: GET /api/search (X-API-Key: k1)
    MW->>MW: match rule "search", key = header X-API-Key
    MW->>Redis: EVALSHA sliding_window_counter rl:{search:k1}
    Redis-->>MW: {allowed, remaining, retry_us, reset_us}
    alt allowed
        MW->>App: proxy request (+ RateLimit-* headers)
        App-->>Client: 200
    else limited
        MW-->>Client: 429 + Retry-After
    end
```

## Algorithms and trade-offs

| Algorithm | Redis state per key | Accuracy | Bursts | Good for |
|---|---|---|---|---|
| `token_bucket` | 1 hash (2 fields) | Exact | Allowed up to `burst`, then refills at `limit/window` | General API traffic |
| `sliding_window_log` | 1 sorted set, one entry per request | Exact, with no window-boundary bursts | No | Low limits that must be exact (login, OTP) |
| `sliding_window_counter` | 1 hash (3 fields) | Approximate: weights the previous window linearly | No | High limits where memory matters |

A **fixed window** counter lets a client send 2× the limit across a window boundary. Both sliding algorithms avoid that. The log version is exact but stores one entry per request. The counter version uses constant memory and assumes requests in the previous window were spread evenly.

**Why Lua plus Redis `TIME`?** Rate limiting is read-then-write. If two replicas each read "9 of 10 used" before either writes, both allow, and you get 11. A Lua script runs atomically on Redis, so that can't happen (`TestConcurrentAtomicity` checks this). Reading the time inside the script means every replica uses one clock, so skewed app servers can't hand out extra tokens.

**Keys** look like `rl:{rule:client}:tb` (`:swl`, `:swc` for the other algorithms). The braces form a Redis Cluster hash tag, so each script touches exactly one slot. The algorithm suffix sits outside the tag: when a reload switches a rule's algorithm, it starts from fresh state instead of hitting a `WRONGTYPE` error on the old key. Every key gets a TTL that matches its window, so idle clients cost no memory.

## When Redis goes down

A rate limiter that depends on Redis has to decide what an outage means. There are three policies, set with `failure_policy`:

| Policy | During an outage | Choose it when |
|---|---|---|
| `open` | Every request is served, unlimited | Availability matters more than protection |
| `closed` | Every limited route returns `503` + `Retry-After: 1` | Protecting the upstream matters more than availability |
| `local` | Each replica limits on its own, in memory | You want both: abusive clients stay limited, normal clients are served |

**`local` in detail.** Each replica holds a `MemoryLimiter` that implements the same three algorithms with the same arithmetic as the Lua scripts (`TestMemoryMatchesLua` replays random traffic through both and checks every decision matches). State is per replica, so with N replicas behind a round-robin balancer a client could get N times its limit. `local_replicas: N` divides each limit by N (never below 1, never below the rule's cost) to keep the fleet-wide total close to the configured one. The fallback starts empty, so a client gets a fresh budget at the moment Redis fails; that is the trade for not needing any shared state.

**Circuit breaker.** Without one, every request during an outage waits the full `REDIS_TIMEOUT` before the policy applies, which adds 50 ms to every request exactly when the system is under stress. After `BREAKER_FAILURES` consecutive errors the breaker opens and calls fail instantly for `BREAKER_COOLDOWN`. Then a single trial request goes to Redis (half-open): success closes the circuit, failure re-opens it. Invalid rules and cancelled client requests don't count as failures. `ratelimiter_breaker_open` shows the state.

## Deny cache

The client sending the most traffic is usually one that is already over its limit, and without help every one of those rejections costs a Redis script call. Each replica therefore remembers denials: until the client could possibly be let in again, it answers `429` itself.

**It never rejects a request Redis would have allowed.** When Redis denies a request it also returns the earliest moment that request could fit. Tokens refill at a fixed rate, log entries expire at fixed times and the previous window's weight decays linearly, so nothing brings that moment forward; requests admitted by other replicas only push it back. The replica counts from just *before* it called Redis, so a slow reply makes the entry expire early rather than late, and it only measures elapsed time, so clock skew against Redis doesn't matter. Admissions are never cached, so limits stay exact across replicas.

| | Behaviour |
|---|---|
| `DENY_CACHE_TTL` (`1s`) | Upper bound on serving one denial before asking Redis again, even if `Retry-After` is an hour. If the state in Redis goes away (you delete a client's key to unblock it, or a failover loses writes), replicas notice within this time. A blocked client costs about one Redis call per second per replica. `0s` turns the cache off. |
| `DENY_CACHE_SIZE` (`65536`) | Most denials held. A full shard samples 8 entries and drops the expired ones, or the one closest to expiring, so inserting is constant time during a flood of distinct clients. |
| Hot reload | The limits are part of the cache key, so raising a limit applies at once. |
| Redis outage | Denials already cached are served until they expire; then the failure policy applies. |
| Headers | `Retry-After` and `RateLimit-Reset` count down as they would from Redis. `RateLimit-Remaining` is the value from the last Redis answer. |
| Metrics | Cached denials count as `limited` as usual, plus `ratelimiter_deny_cache_hits_total{rule}`. They are left out of the latency histogram, which tracks backend calls. |

One client flooding an exhausted limit (`BenchmarkFlood`, 4 vCPU, local Redis 7, parallel callers, Dec 24 2026):

| Algorithm | Without cache | With cache | Requests reaching Redis |
|---|---|---|---|
| token_bucket | 23,314 ns/op | 205 ns/op | 100% → under 0.001% |
| sliding_window_log | 25,004 ns/op | 199 ns/op | 100% → under 0.001% |
| sliding_window_counter | 22,104 ns/op | 202 ns/op | 100% → under 0.001% |

The share reaching Redis depends on the flood's rate (this one is millions per second); the fixed cost is the one call per second per replica.

`TestPropertyDenyCacheNeverChangesADecision` checks the claim: two replicas with separate caches share a backend, and every decision on random traffic must equal that of an identical limiter with no cache, for all three algorithms on both the Lua scripts and the memory limiter.

## Hot reload

The rules file is reloaded on `SIGHUP`, and also every `RULES_RELOAD_INTERVAL` when that is set (docker-compose uses 10s). Reload compares a SHA-256 of the file, so polling is cheap and works with Kubernetes ConfigMap symlink swaps, where file-watch events are unreliable. New rules are validated with the same strict parser as startup and swapped in atomically: requests in flight finish with the rules they started with, and a broken file is logged, counted as `rejected` and ignored.

```bash
vim config/rules.yaml && docker compose kill -s HUP limiter-a limiter-b
```

To check what each replica is actually enforcing, set `ADMIN_TOKEN` and ask it. The response carries the SHA-256 of the file and when it was loaded, so comparing replicas after a rollout is one `curl` each. The rules, hash and load time are swapped as one value, so the hash always describes the rules shown.

```bash
curl -s -H "Authorization: Bearer $ADMIN_TOKEN" localhost:8081/admin/rules | jq '{sha256, loaded_at, failure_policy}'
```

Without `ADMIN_TOKEN` the endpoint answers `404`, and a wrong token gets `401` (compared in constant time). Like the health and metrics routes it is never rate limited, so in proxy mode `/admin/rules` is not forwarded upstream.

## Quick start

```bash
docker compose up --build        # Redis, 2 limiter replicas (:8081, :8082), Prometheus (:9090), Grafana (:3000)

for i in $(seq 25); do curl -s -o /dev/null -w "%{http_code} " localhost:8081/api/hello; done
# 200 x20 (burst) ... then 429

curl -i -X POST localhost:8082/api/login     # sliding window log: 5/min per IP, shared across replicas
curl -si localhost:8081/api/search -H 'X-API-Key: k1' | grep RateLimit-Limit            # 100 (free)
curl -si localhost:8081/api/search -H 'X-API-Key: demo-pro-key' | grep RateLimit-Limit  # 1000 (pro tier override)
curl localhost:8081/metrics | grep ratelimiter_
open http://localhost:3000                   # Grafana: the RateLimiter dashboard is the home page

docker compose stop redis                    # outage: replicas fall back to local limits (2/min each for login)
curl -i -X POST localhost:8081/api/login
```

To run without Docker, you need a Redis on `localhost:6379`:

```bash
go run ./cmd/ratelimiter
```

## Configuration

Rules live in [`config/rules.yaml`](config/rules.yaml). The first matching enforcing rule wins, and `default` applies to everything else. Shadow rules (below) are evaluated in addition and never change which rule enforces.

```yaml
failure_policy: local           # open | closed | local (see "When Redis goes down")
local_replicas: 2               # local policy divides limits by this
rules:
  - name: login
    path_prefix: /api/login
    methods: [POST]
    algorithm: sliding_window_log
    limit: 5
    window: 1m
  - name: search
    path_prefix: /api/search
    algorithm: sliding_window_counter
    limit: 100
    window: 1m
    cost: 5                     # each call uses 5 units
    key: header:X-API-Key       # ip | global | header:<Name>
default:
  algorithm: token_bucket
  limit: 10                     # 10 per second sustained
  window: 1s
  burst: 20                     # bursts of up to 20
```

The rules file is validated strictly on startup and on every reload. Unknown fields, bad durations, duplicate names and costs above capacity all fail fast. The parser is fuzzed (`FuzzParseRules`): anything it accepts must be a usable rule set.

| Env var | Default | Meaning |
|---|---|---|
| `LISTEN_ADDR` | `:8080` | HTTP listen address |
| `REDIS_MODE` | `standalone` | `standalone`, `sentinel` or `cluster` (see below) |
| `REDIS_ADDR` | `localhost:6379` | One `host:port`, or a comma-separated list of sentinels / cluster seed nodes |
| `REDIS_MASTER_NAME` | – | Sentinel master name (required with `REDIS_MODE=sentinel`) |
| `REDIS_PASSWORD` / `REDIS_DB` | – / `0` | Redis auth and database (Cluster only supports `0`) |
| `RULES_PATH` | `config/rules.yaml` | Rules file |
| `UPSTREAM_URL` | – | Proxy allowed requests here. When unset, a built-in demo API answers |
| `TRUSTED_PROXIES` | – | Comma-separated addresses or CIDRs of the proxies in front of the limiter (see [Who is the client?](#who-is-the-client)) |
| `TRUST_PROXY` | `false` | Trust whoever connects as a proxy and use the last `X-Forwarded-For` address, the one it added |
| `IPV6_PREFIX` | `64` | Limit IPv6 clients per block of this size (32 to 128; 128 limits each address separately) |
| `REDIS_TIMEOUT` | `50ms` | Upper bound on each limiter call before the failure policy applies |
| `KEY_PREFIX` | `rl` | Redis key prefix |
| `RULES_RELOAD_INTERVAL` | `0s` (off) | Poll the rules file for changes. `SIGHUP` always reloads |
| `BREAKER_FAILURES` | `5` | Consecutive Redis errors that open the circuit breaker |
| `BREAKER_COOLDOWN` | `1s` | How long the breaker stays open before a trial request |
| `DENY_CACHE_TTL` | `1s` | Longest a replica answers a client's repeat denials without asking Redis. `0s` turns the [deny cache](#deny-cache) off |
| `DENY_CACHE_SIZE` | `65536` | Denials remembered per replica |
| `ADMIN_TOKEN` | – (endpoint off) | Bearer token for `GET /admin/rules` |

## Who is the client?

A per-IP limit is only as good as the IP. Two things let a client look like many:

**Forged `X-Forwarded-For`.** Proxies *append* the address they accepted the connection from, so everything to the left of that is whatever the client sent. Taking the first entry hands the client a fresh budget for every address it makes up. The limiter reads the header from the right instead: it skips addresses in `TRUSTED_PROXIES` and stops at the first one that isn't, which is the address your outermost proxy saw.

```
X-Forwarded-For: 1.2.3.4, 203.0.113.9, 10.0.3.7      TRUSTED_PROXIES=10.0.0.0/8
                 forged   client       your CDN/LB   (peer: 10.0.1.2, your ingress)
```

| Setup | Setting |
|---|---|
| Clients connect directly | Nothing: the header is ignored |
| One or more proxies with known networks | `TRUSTED_PROXIES=10.0.0.0/8,...`, covering every hop. A client that reaches the limiter without going through them is limited by its own address |
| Exactly one proxy, address unknown or a unix socket, and no way around it | `TRUST_PROXY=true`. Combined with `TRUSTED_PROXIES`, it trusts the peer and then skips the listed hops |

Repeated header lines are read as one list, entries may carry ports, and an unreadable entry ends the walk at the last hop that could be verified. `/0` networks are refused at startup, because trusting everyone brings the forgery back. `FuzzResolveIgnoresForgedPrefix` checks that no forged text changes who the client is.

**IPv6 rotation.** A single customer usually gets at least a /64, and can use a new one of its 2^64 addresses for every request. IPv6 clients are therefore counted per `IPV6_PREFIX` block (`64`; use `56` or `48` if your clients are assigned more). [Overrides](#per-client-overrides-tiers) still match the exact address, and a client listed more precisely than the block keeps a budget of its own.

Logins let through out of 200 sent by one client at the shipped 5/min limit, before and after this was added (Dec 30 2026):

| | Before | After |
|---|---|---|
| New forged `X-Forwarded-For` entry each time | 200 | 5 |
| New address from the same /64 each time | 200 | 5 |

Resolving and bucketing an address takes about 0.35 µs through two proxies, and the same with 8 KiB of forged entries in front, since those are never read.

> **Upgrading:** `TRUST_PROXY=true` used to take the *first* entry. Behind one proxy nothing changes for honest clients. Behind several, list them in `TRUSTED_PROXIES`; otherwise every client is limited as the outer proxy's address, together. IPv6 clients start on a fresh budget once, because their Redis keys change.

## Per-client overrides (tiers)

One limit per route is rarely enough: paying customers buy more, a partner negotiates a quota, and your own health checker or batch job should never be throttled. Any rule (or the default) can carry `overrides`:

```yaml
rules:
  - name: search
    path_prefix: /api/search
    algorithm: sliding_window_counter
    limit: 100
    window: 1m
    cost: 5
    key: header:X-API-Key
    overrides:
      - name: pro
        clients:
          - sha256:6c1f...e2      # SHA-256 of the key: the secret never sits in the file
          - partner-key-123       # or the key itself
        limit: 1000               # window defaults to the rule's (1m)
      - name: internal
        clients: [batch-job-key]
        exempt: true
default:
  limit: 10
  window: 1s
  burst: 20
  overrides:
    - name: office
      clients: [10.0.0.0/8, "2001:db8::/32", 192.0.2.10]
      limit: 100
```

| | Behaviour |
|---|---|
| Limits | `limit`, `window` and `burst` replace the rule's. `window` is inherited when unset; `burst` is not (unset, it equals `limit`, so raising a limit never leaves a smaller burst behind). Algorithm and `cost` stay the rule's. |
| Buckets | An override counts in a bucket of its own (Redis key `rl:{search@pro:<client>}`), so moving a client between tiers starts it on a fresh budget instead of judging it by the old one. |
| Exempt | `exempt: true` skips the limiter entirely: no Redis call, no `RateLimit-*` headers, and it passes even under `failure_policy: closed` while Redis is down. |
| Matching | Exact keys and `sha256:` hashes are map lookups. On `key: ip` rules, entries are addresses or CIDRs; the most specific prefix wins and a single address beats any range; IPv4-mapped IPv6 clients match their IPv4 entries. |
| Validation | Strict, like the rest of the file: names are unique per rule, a client may appear in only one override of a rule (a key and its hash count as the same client), CIDRs only on ip-keyed rules, no overrides on `global` rules, and the rule's cost must fit the override's capacity. Error messages truncate keys so a rejected reload does not print a secret to the logs. |
| Failure policy | Under `local`, the override's limits are scaled by `local_replicas` exactly like the rule's. |
| gRPC, shadow rules | Both honour overrides; a shadow rule with an exempt override records `shadow_exempt`. |
| Visibility | `ratelimiter_tier_decisions_total{rule,tier,outcome}` counts decisions per override (they are in `decisions_total` under the rule's name too), and `/admin/rules` lists each override's limits and how many clients it names, never the clients themselves. |

Hash a key with `printf %s "$KEY" | sha256sum`. Overrides hot-reload with the rest of the file, so upgrading a customer is an edit and a `SIGHUP`. `BenchmarkResolve` in `internal/config` measures the lookup: 3 ns with no overrides, 11 ns with 100 keys, 14 ns with 10,000, 65 ns for an IP against 9 CIDRs, all without allocating.

## Using it as a library

```go
rdb := redis.NewClient(&redis.Options{Addr: "localhost:6379"})
lim := limiter.NewRedis(rdb, "rl")

res, err := lim.Allow(ctx, lim.Key("upload", userID), limiter.Rule{
    Algorithm: limiter.TokenBucket, Limit: 10, Window: time.Minute, Burst: 3,
}, 1)
if err == nil && !res.Allowed {
    // wait res.RetryAfter
}
```

For gRPC, pass the same options to the interceptors:

```go
opts := middleware.Options{Limiter: lim, Rules: store, Fallback: limiter.NewMemory(nil), Metrics: m, Timeout: 50 * time.Millisecond}
srv := grpc.NewServer(
    grpc.UnaryInterceptor(middleware.UnaryServerInterceptor(opts)),
    grpc.StreamInterceptor(middleware.StreamServerInterceptor(opts)),
)
```

`limiter.NewMemory(nil)` gives a single-process limiter with the same interface, and `limiter.NewBreaker(lim, limiter.BreakerOptions{})` wraps any limiter in a circuit breaker. `limiter.NewDenyCache(lim, limiter.DenyCacheOptions{})` adds the deny cache; put it outermost.

## Metrics

| Metric | Type | Labels |
|---|---|---|
| `ratelimiter_decisions_total` | counter | `rule`, `algorithm`, `outcome` (`allowed`, `limited`, `fallback_allowed`, `fallback_limited`, `error_allowed`, `error_rejected`, `exempt`; shadow rules: `shadow_allowed`, `shadow_limited`, `shadow_error` and the `fallback_` forms) |
| `ratelimiter_decision_duration_seconds` | histogram | `rule`, `algorithm` |
| `ratelimiter_backend_errors_total` | counter | `rule` |
| `ratelimiter_breaker_open` | gauge | – |
| `ratelimiter_rule_reloads_total` | counter | `result` (`reloaded`, `unchanged`, `rejected`) |
| `ratelimiter_deny_cache_hits_total` | counter | `rule` (repeat denials answered without Redis; also in `decisions_total`) |
| `ratelimiter_tier_decisions_total` | counter | `rule`, `tier`, `outcome` (decisions made under a per-client override; exempt clients record `exempt`) |

The Grafana dashboard ([`deploy/grafana/dashboards/ratelimiter.json`](deploy/grafana/dashboards/ratelimiter.json)) is provisioned automatically by docker-compose: decision rate, limited %, p50/p99 latency, decisions by outcome, limited by rule, backend errors with breaker state, reloads, for each shadow rule the share of its traffic it would have limited, and the share of denials answered without Redis.

## gRPC

`middleware.UnaryServerInterceptor` and `middleware.StreamServerInterceptor` take the same `Options` as the HTTP middleware, so one rules file, one Redis and one set of metrics cover both protocols. The rules need no new syntax because a gRPC call already looks like an HTTP request: it is a `POST` over HTTP/2 to `/package.Service/Method`.

| Rules file | gRPC meaning |
|---|---|
| `path_prefix: /shop.v1.Orders/Create` | one method |
| `path_prefix: /shop.v1.Orders/` | every method of the service |
| `methods: [POST]` | matches every call (`[GET]` matches none) |
| `key: header:X-API-Key` | the `x-api-key` request metadata; missing → `INVALID_ARGUMENT` |
| `key: ip` | the peer address, or the client found in `x-forwarded-for` with `TRUSTED_PROXIES` / `TRUST_PROXY` |

| Outcome | Status | Details and metadata |
|---|---|---|
| allowed | handler runs | `ratelimit-limit`, `ratelimit-remaining`, `ratelimit-reset`, `ratelimit-policy` headers |
| limited | `RESOURCE_EXHAUSTED` | `RetryInfo{retry_delay}`, `ErrorInfo{reason: RATE_LIMITED, domain: ratelimiter, metadata: {rule}}`, plus `retry-after` |
| Redis down, `failure_policy: closed` | `UNAVAILABLE` | `RetryInfo` of 1 s, `ErrorInfo{reason: LIMITER_UNAVAILABLE}` |

`RetryInfo` is the detail gRPC clients and service meshes already read to back off, so a well-behaved client waits exactly as long as the limiter asks. A stream is checked once when it opens and costs the rule's `cost` once; messages on an open stream are not limited. The `local` fallback, circuit breaker and shadow rules behave exactly as they do for HTTP (`internal/middleware/grpc_test.go` covers each over a real gRPC connection on an in-memory listener).

## Shadow rules

Tightening a limit in production is risky: you find out who it hurts after it hurts them. A rule with `shadow: true` runs the candidate limit on live traffic without enforcing it:

```yaml
rules:
  - name: search-ip-trial       # would a per-IP cap catch shared API keys?
    path_prefix: /api/search
    shadow: true
    algorithm: sliding_window_counter
    limit: 30
    window: 1m
  - name: search                # still the rule that enforces /api/search
    path_prefix: /api/search
    ...
```

Every matching shadow rule is evaluated alongside the first matching enforcing rule, so adding one never takes a route away from the limit already in force. Requests over the shadow limit go through untouched and are counted as `ratelimiter_decisions_total{outcome="shadow_limited"}` and logged with the client key. Every outcome a shadow rule records contains `shadow` (`shadow_allowed`, `shadow_limited`, `shadow_error`), so `outcome!~".*shadow.*"` gives real traffic only; the dashboard's request rate and limited % use that, so a route with a shadow rule is not counted twice. A shadow rule never sends `RateLimit-*` or `Retry-After` headers, never answers `400` for a missing key header, and never fails closed. Once the numbers look right, delete `shadow: true` and reload.

## Redis Sentinel and Cluster

`REDIS_MODE` picks the client; the limiter only needs Lua scripting, so all three behave the same:

```bash
REDIS_MODE=sentinel REDIS_ADDR=sentinel-1:26379,sentinel-2:26379 REDIS_MASTER_NAME=mymaster ./ratelimiter
REDIS_MODE=cluster  REDIS_ADDR=redis-1:6379,redis-2:6379,redis-3:6379 ./ratelimiter
```

On a cluster each key's hash tag (`rl:{rule:client}:tb`) pins it to one slot, so every script runs on a single master with no cross-slot errors, and different clients spread across masters. Settings are validated at startup: several addresses without a multi-node mode, Sentinel without a master name, or a non-zero `REDIS_DB` on a cluster are all rejected with a clear error.

**Failover behaviour.** With Sentinel, go-redis follows `+switch-master` and reconnects to the promoted replica without a restart. `TestSentinelFailover` checks this on a running app: it uses up one client's login limit, triggers `SENTINEL FAILOVER`, and requires that the app answers from the new master again (locally within a few milliseconds, with no `503`s even under `failure_policy: closed`), that the spent client is still limited because its counters were replicated, and that exact limits still hold under concurrency. The scripts are loaded into the new master's script cache on first use (`EVALSHA` falls back to `EVAL` on `NOSCRIPT`).

The trade-off is Redis's asynchronous replication. Until Sentinel demotes the old master, it can still accept writes, and those are lost when it resyncs as a replica; increments the replica had not yet received when it was promoted are lost too. So during a failover a client can briefly get a few more requests than its limit, never fewer. For an API rate limiter that is the right side to err on: no request is wrongly rejected and the limit is exact again as soon as the switch settles. (If a hard ceiling mattered more than availability, `WAIT` after each write would close most of the gap at the cost of a second round trip.)

## Kubernetes (Helm)

[`deploy/helm/ratelimiter`](deploy/helm/ratelimiter) deploys the limiter with a rules ConfigMap, an optional bundled Redis for demos, a PodDisruptionBudget, optional HPA and Prometheus Operator `ServiceMonitor`, and a restricted security context (non-root, read-only root filesystem, no capabilities, seccomp `RuntimeDefault`). `values.schema.json` rejects bad values at install time (an external Redis without an address, Sentinel without a master name, a reload interval that is not a duration).

```bash
make kind-up    # kind cluster, image built and loaded, chart installed: 2 replicas + Redis
make kind-e2e   # the checks CI runs (below)

# Production-style: your own Sentinel, secrets from existing Secrets, autoscaling.
helm install rl deploy/helm/ratelimiter \
  --set redis.bundled=false --set redis.mode=sentinel \
  --set redis.addr='sentinel-0:26379\,sentinel-1:26379\,sentinel-2:26379' --set redis.masterName=mymaster \
  --set redis.existingSecret=redis-auth --set adminToken.existingSecret=rl-admin \
  --set autoscaling.enabled=true --set autoscaling.maxReplicas=12 --set serviceMonitor.enabled=true \
  --set-file rules.content=my-rules.yaml   # leave local_replicas out and the chart fills it in
```

Three choices in the chart are deliberate, and the kind job tests each one:

- **Rules change without a restart.** The ConfigMap is mounted as a directory, never with `subPath` (kubelet does not update `subPath` files, so hot reload would silently stop), and its checksum is *not* a pod annotation, so `helm upgrade` with new rules does not roll the Deployment. Kubelet swaps the file's symlink, the app's SHA-256 poll (`rules.reloadInterval`) picks it up, and every pod enforces the new rules with its windows intact. Secrets are env vars read at start, so their checksum *is* an annotation and a change rolls the pods.
- **`local_replicas` follows the replica count.** When `rules.content` does not set it, the chart prepends `local_replicas: <replicaCount>` (or `autoscaling.maxReplicas` with the HPA on, the conservative choice: the fleet never exceeds the limit during an outage, and smaller fleets err toward stricter). The content is kept as a string rather than round-tripped through YAML, so comments survive and large integers never become floats. A Go test parses the chart's default rules exactly as rendered, so a bad edit to `values.yaml` fails `go test`.
- **Readiness does not depend on Redis.** `/readyz` fails while Redis is unreachable, and every pod shares that Redis, so a readiness probe on it would mark *all* pods unready at once: the Service would empty, an outage of the limiter's state store would become an outage of the API it protects, and the `open`/`local` failure policies would never see a request. The chart probes `/healthz` for readiness; `readiness.checkRedis: true` switches to `/readyz` for `failure_policy: closed` setups that would rather fail over at the load balancer.

The `kubernetes` CI job (`scripts/kind-up.sh`, `scripts/kind-e2e.sh`) runs on a real kind cluster:

1. `helm test`: requests through the Service are limited (`429`) once the default burst is spent.
2. Two pods, one limit: 3 logins on pod A and 3 on pod B give `200 200 200 200 200 429`.
3. `helm upgrade --set-file rules.content=...` adds a rule; both pods report the new file's SHA-256 on `/admin/rules` (85 s after the upgrade on the first CI run, almost all of it kubelet's ConfigMap sync delay; the app's own poll is 2 s there), the new 1/min limit is shared by both pods, and the pod UIDs and restart counts are unchanged.
4. Redis scaled to 0: `/readyz` answers `503`, but both endpoints stay ready behind the Service, and each pod's local fallback enforces login at 5 / 2 replicas = 2 per minute.
5. Redis back: `/readyz` recovers with no restart.

The `helm` job runs `helm lint --strict` and `scripts/helm-check.sh`, which renders the chart with default, production-style (Sentinel, HPA, ServiceMonitor, existing Secrets), custom-rules and existing-ConfigMap values, validates every manifest with kubeconform against the Kubernetes 1.33 schemas (and the ServiceMonitor CRD), checks the rendered readiness path, `local_replicas`, selectors and Secret contents, and checks that the schema rejects bad values.

## Testing

```bash
make test          # unit tests (miniredis, fake clock): algorithms, config, middleware, gRPC, server
make integration   # + real Redis: atomicity under concurrency, real-clock refill/expiry
make bench         # per-decision latency: Redis and in-memory
make fuzz          # fuzz the rules parser for 30s
make lint          # gofmt, go vet, golangci-lint (gosec, errorlint, revive, gocritic, ...)
make load          # k6: 200 req/s across both replicas, checks shared limit + p99 < 50ms
make load-outage   # k6: 100 req/s for 60s, Redis stopped from 20s to 40s
make topologies    # local Redis Cluster (3 masters) + Sentinel, then the topology tests
make helm-check    # helm lint + render every value set, kubeconform, schema rejections
make kind-up kind-e2e  # chart on a kind cluster + the Kubernetes end-to-end checks
```

The topology tests (`cmd/ratelimiter/topology_integration_test.go`) start the real app with `REDIS_MODE=cluster` and `sentinel`, fire 20 concurrent requests per client for 24 clients on each algorithm with `failure_policy: closed`, and require exactly 3 through per client and no `503`s. On the cluster they also check the keys ended up on more than one master; on Sentinel, a third test promotes the replica mid-run (see Failover behaviour above). `scripts/redis-topologies.sh up` starts the cluster and a Sentinel-watched master + replica from `redis-server` and prints the variables to export.

`cmd/ratelimiter` tests run the real startup wiring (env, rule store, Redis client, breaker, local fallback, SIGHUP reload, graceful shutdown) on a random port against miniredis, including killing Redis mid-test and checking that the local fallback keeps enforcing the login limit.

The unit tests use [miniredis](https://github.com/alicebob/miniredis) with a controlled clock. That makes it possible to check exact refill amounts, `Retry-After` values and window-boundary behaviour without sleeping.

The property tests (`internal/limiter/property_test.go`) generate random traffic (bursts, short gaps, long idles, varied costs) from fixed seeds and run it through both the Lua scripts and the memory limiter, then check the guarantees after the fact:

- sliding window log: no window of length `window` ever admits more than `limit`;
- token bucket: any interval of length `d` admits at most `burst + rate·d`;
- sliding window counter: no fixed window admits more than `limit`, so no sliding window admits more than `2·limit`.

CI runs golangci-lint, `gofmt`, `go vet`, unit tests with `-race`, 15 s smoke runs of both fuzz targets, integration tests against a Redis service container, the topology tests against a Redis Cluster and Sentinel, a Docker build, the Helm chart checks, and the chart's end-to-end test on kind.

### Benchmarks

These come from `go test -tags integration -bench . ./internal/limiter/`, with 4 vCPU and local Redis 7, measuring parallel callers:

| Algorithm | Redis (ns/op) | In-memory fallback (ns/op) |
|---|---|---|
| token_bucket | ~30,000 | ~110 |
| sliding_window_counter | ~30,000 | ~110 |
| sliding_window_log | ~32,000 | ~200 |

The Redis numbers are dominated by the network round trip; each decision is one `EVALSHA`. The in-memory limiter (64 mutex shards, 1,024 hot keys) is about 250 times faster, so falling back to it during an outage costs nothing in latency.

### Load test results

Measured on the docker-compose stack (two limiter replicas sharing one Redis 7, 4 vCPU, k6 1.3 on the same host), Nov 19 2026.

**Shared limit** (`make load`): 200 req/s for 30 s from one client IP, spread randomly over both replicas. The default rule is a token bucket with burst 20 at 10 req/s, so at most 20 + 10·30 = 320 requests may pass.

| Allowed | Limited | Expected allowed | p95 | p99 | Checks |
|---|---|---|---|---|---|
| 319 | 5,681 | 320 | 0.90 ms | 1.49 ms | 100% |

Two replicas, one budget: the limit holds as if there were a single server.

**Redis outage** (`make load-outage`): 100 req/s for 60 s, with `docker compose stop redis` at 20 s and `start` at 40 s. `failure_policy: local` with `local_replicas: 2` gives each replica half the budget during the outage.

| Phase | Allowed | Allowed/s | Limited | Failed (5xx) |
|---|---|---|---|---|
| before (0–20 s) | 219 | 10.9 | 1,781 | 0 |
| Redis down (20–40 s) | 219 | 10.9 | 1,781 | 0 |
| after (40–60 s) | 224 | 11.2 | 1,777 | 0 |

p95 0.91 ms, p99 4.64 ms over the whole run. Users see no errors and the fleet-wide rate stays at the configured 10 req/s, because each replica enforces 5 req/s locally (with burst 10). The logs show the breaker opening when Redis stopped and closing 20 s later, on the first trial request after Redis came back.

![Grafana dashboard during the outage run](docs/grafana-dashboard.png)

The dashboard during an outage run with search and login traffic alongside: the lighter `fallback_allowed` / `fallback_limited` series take over while Redis is down, the p99 spikes are the few requests that waited for `REDIS_TIMEOUT` before the breaker opened (and again on the trial request), and the bottom-right panel shows the `search-ip-trial` shadow rule would have limited 60–70% of search calls had it been enforced.

## Project layout

```
cmd/ratelimiter/      entrypoint: build (wiring) and serve (listener, reload, graceful shutdown), tested end to end
internal/limiter/     algorithms: Lua scripts + Redis limiter, in-memory limiter, circuit breaker, deny cache, property tests
internal/clientip/    client address behind trusted proxies, IPv6 blocks, fuzz target
internal/config/      YAML rules + env settings, strict validation, hot-reload store
internal/middleware/  net/http middleware and gRPC interceptors: rule matching, client keys, headers, failure policy
internal/metrics/     Prometheus collectors
internal/server/      routes: /healthz, /readyz, /metrics, /admin/rules, demo API or reverse proxy
scripts/              redis-topologies.sh (Cluster + Sentinel for topology tests); kind-up/kind-e2e/helm-check for the chart
loadtest/             k6 scenarios: shared limit across replicas, Redis outage (+ outage.sh driver)
docs/                 dashboard screenshot
deploy/               Prometheus scrape config, Grafana provisioning + dashboard
deploy/helm/          Helm chart (ratelimiter/) and the kind test's values + rules (ci/)
```

## License

MIT
