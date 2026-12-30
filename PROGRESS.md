# Progress

Build window: Nov 18–19, 2026 (scheduled runs at 10:40 AM, 4:40 PM and 10:40 PM America/Phoenix).

## Done

### Nov 18, run 1 (10:40 AM)
- Limiter core: token bucket, sliding window log and sliding window counter as atomic Lua scripts using Redis TIME.
- Strict YAML rules (path prefix, methods, ip/global/header keys, cost) and env config.
- net/http middleware: RateLimit-* headers, Retry-After, 400 for a missing key header, fail-open/closed.
- Prometheus metrics, /healthz, /readyz, demo API, reverse proxy mode, graceful shutdown.
- Dockerfile (distroless), docker-compose (Redis + 2 replicas + Prometheus), k6 scenario, GitHub Actions CI, README.

### Nov 18, run 2 (4:40 PM)
- First CI run on main was green (gofmt, vet, unit, integration, Docker build).
- `MemoryLimiter`: the three algorithms in process (64 mutex shards, lazy TTL eviction), matching the Lua arithmetic.
- `failure_policy: local` + `local_replicas`: per-replica fallback limiting during a Redis outage, limits divided across replicas.
- `Breaker`: circuit breaker around Redis (consecutive failures, cooldown, single half-open trial); `BREAKER_FAILURES`, `BREAKER_COOLDOWN`.
- Hot reload: `config.Store` with atomic swap, SHA-256 change detection, SIGHUP plus `RULES_RELOAD_INTERVAL` polling; bad files are rejected.
- Redis keys now carry an algorithm suffix (`:tb`, `:swl`, `:swc`) outside the hash tag, so a reload that changes a rule's algorithm cannot hit WRONGTYPE.
- New metrics: `ratelimiter_breaker_open`, `ratelimiter_rule_reloads_total`, `fallback_*` decision outcomes.
- Grafana 12 provisioned in docker-compose with a RateLimiter dashboard; rules dir mounted for live reload.
- Tests: property tests on both backends (log: never > limit in any window; bucket: ≤ burst + rate·d; counter: ≤ limit per fixed window), differential test memory vs Lua, breaker tests, store/reload tests, fuzz target for the rules parser (also run 15s in CI), middleware fallback/reload tests.
- Smoke-tested the binary: login 5×200 then 429 via Redis; after killing Redis, 2×200 then 429 from the local fallback (5 / 2 replicas); SIGHUP reload counted in metrics.
- README: outage policies, circuit breaker, hot reload, property tests, new benchmarks (Redis ~30 µs vs in-memory ~0.1–0.2 µs per decision).

### Nov 18, run 3 (10:40 PM)
- CI for run 2's push was green.
- `GET /admin/rules`: active rules, failure policy, SHA-256 of the rules file and load time, behind `ADMIN_TOKEN` (404 when unset, 401 on a bad token, constant-time compare, never rate limited). `config.Store` now swaps rules + hash + load time as one atomic `Snapshot`.
- `cmd/ratelimiter` split into `run(ctx, getenv, reload, logger)`, `build(settings)` and `app.serve(ctx, listener, reload)`; `main` returns an exit code so defers run. New end-to-end tests drive the real wiring on a random port against miniredis: Redis limiting, `/metrics`, Redis killed mid-test (readyz 503, breaker open, local fallback still enforces login limit), SIGHUP reload visible through `/admin/rules`, bad config errors, graceful shutdown.
- golangci-lint v2 (`.golangci.yml`: gosec, errorlint, revive, gocritic, noctx, bodyclose, ...), new CI `lint` job, `make lint`; fixed all findings (an integration test ignored errors, `os.Exit` after defer, listener without context).
- First run of the docker-compose stack in the sandbox (Docker daemon available this time). The Dockerfile's `go mod download` cannot pass the sandbox TLS proxy, so the stack ran from a locally built binary in the same distroless base; CI still builds the real Dockerfile.
- k6 results recorded in the README: shared limit 319 allowed / 320 expected across 2 replicas, p99 1.49 ms; new `loadtest/outage.js` + `outage.sh` (`make load-outage`): Redis stopped 20–40 s, allowed/s 10.9 → 10.9 → 11.2, zero 5xx, p99 4.64 ms.
- Grafana dashboard screenshot at `docs/grafana-dashboard.png`, embedded in the README.

### Nov 19, run 1 (10:40 AM)
- CI for run 3's push was green (lint, test, Docker build).
- Shadow rules: `shadow: true` on a rule. Every matching shadow rule is evaluated alongside the first matching enforcing rule (`Rules.Match` now skips shadow rules, `Rules.ShadowMatches` returns them), so a trial limit never takes a route away from the limit in force. Over-limit requests pass and are counted as `shadow_limited` / `fallback_shadow_limited` and logged; no RateLimit headers, no 400 for a missing key header, never fails closed. Shown in `/admin/rules`. Example `search-ip-trial` rule in `config/rules.yaml`.
- Middleware refactored around one `decide` function (primary limiter, then local fallback) shared by enforcing and shadow rules.
- `REDIS_MODE=standalone|sentinel|cluster`, comma-separated `REDIS_ADDR`, `REDIS_MASTER_NAME`; validated at startup (multi-address without a multi-node mode, Sentinel without master, Cluster with `REDIS_DB` != 0 all rejected). The app builds a `redis.UniversalClient` per mode.
- Topology integration tests (`cmd/ratelimiter/topology_integration_test.go`): real app against a 3-master cluster and a Sentinel, 24 clients x 20 concurrent requests per algorithm under fail-closed, exactly 3 allowed per client, no 503s, cluster keys spread over >= 2 masters. `scripts/redis-topologies.sh up|down`, `make topologies`, new CI `topologies` job (apt redis-server). Both pass locally 3/3 runs.
- README: shadow rules and Sentinel/Cluster sections, new env vars, metric outcomes, test counts.

### Nov 19, run 2 (4:40 PM)
- CI actions bumped off the deprecated Node 20 runtime: `actions/checkout@v7`, `actions/setup-go@v7`, `golangci/golangci-lint-action@v9` (all `node24`).
- Sentinel failover test (`TestSentinelFailover`): `scripts/redis-topologies.sh` now starts a replica (6391) next to the Sentinel master and waits until Sentinel knows it. The test spends one client's login limit, waits for replication (`WAIT`), runs `SENTINEL FAILOVER`, and requires: the app recovers without a restart (about 2 ms locally, 0 `503`s under fail-closed), the spent client is still `429` on the new master, exact limits hold under concurrency, the new master holds the keys. Works in both directions, so `-count N` reruns flip the master back and forth; 6/6 local runs pass. CI and `make topologies` now run `-run 'Topology|Failover'`.
- Found while writing it: until Sentinel demotes the old master, both nodes accept writes, so a client can get a few extra requests during a failover (one run saw 4 through instead of 3). That is inherent to async replication; the test waits for the demotion before its exact checks, and the README documents the trade-off ("Failover behaviour": errs toward allowing, never wrongly rejects).
- Grafana: new panel "Shadow rules: share that would be limited" (per rule, `(fallback_)?shadow_limited` / all decisions, percent); Rule reloads panel now half width beside it.

### Nov 19, run 3 (10:40 PM, final run of the slot)
- CI for run 2's push was green: first run on the v7/v9 actions and first CI run of `TestSentinelFailover`.
- Bug found while rendering the new shadow panel: a shadow rule that allowed a request recorded plain `allowed`, so the dashboard's Decisions/s and Limited % counted every request on a route with a shadow rule twice (and understated Limited %). Shadow rules now record `shadow_allowed`, `shadow_limited`, `shadow_error` (+ `fallback_` forms), so `outcome!~".*shadow.*"` is real traffic only. Middleware tests now pin the new labels and assert the plain labels stay at 0.
- Dashboard: Decisions/s, Limited % and Decisions by outcome exclude shadow outcomes; outcome colors fixed (green allowed, red limited, lighter shades for the local fallback, yellow/orange for errors); panel descriptions added.
- Ran the compose stack again (local binary in the distroless base) with search/login traffic plus `make load-outage`, checked every panel renders, and refreshed `docs/grafana-dashboard.png`.
- README: metric outcome list and shadow rule section updated for the new labels.

## Test status
- 136 test cases passing (83 tests + 53 subtests) with `go test -race -tags integration ./...` against Redis 7 plus the local cluster and Sentinel (with replica), plus `FuzzParseRules` (15 s smoke clean).
- gofmt, go vet and golangci-lint v2.15 (with and without the integration tag): 0 issues.
- Final run of the slot (Nov 19, 10:40 PM): ALL TESTS PASSING, rerun after the shadow-label change.
- Coverage unchanged from the previous run (config 98.8%, limiter 97.2%, middleware 100%, server 95.5%, cmd 76.7%).
- Sandbox note: `go test -cover ./...` exits 1 here only because the sandbox Go toolchain lacks `covdata` for the test-less metrics package; all tests pass, and CI runs the same command green.

## Improvements after the build window

### Dec 5, 3:20 AM
- gRPC unary and stream server interceptors (`internal/middleware/grpc.go`) sharing `Options` with the HTTP middleware: rules match the full method name as a path (calls count as POST), `header:` keys read metadata, `ip` reads the peer or `x-forwarded-for` under TrustProxy. Limited calls return `RESOURCE_EXHAUSTED` with `RetryInfo` + `ErrorInfo`; fail-closed outages return `UNAVAILABLE`; `ratelimit-*` / `retry-after` sent as header metadata. Streams are checked once on open.
- `decide` now takes a context instead of an `*http.Request`, so both protocols share it.
- 10 new tests (12 cases) over a real gRPC connection on bufconn with the health service: limits + details, service prefix + default, methods list, metadata keys, TrustProxy, open/closed/local failure policy, shadow rules, streams. Middleware coverage 99.3%.

### Dec 9, 1:20 PM
- Per-client overrides (tiers and allowlists): any rule or the default takes `overrides`, each with a name, `clients` (exact keys, `sha256:<hex>` hashes so secrets stay out of the file, or IPs/CIDRs on ip-keyed rules) and either its own `limit`/`window`/`burst` or `exempt: true`. `Rule.Resolve` (internal/config) picks the override: map lookups for keys/hashes, most specific prefix for CIDRs, single address beats ranges, IPv4-mapped IPv6 unmapped. Built once at parse time, validated strictly (unique names, a client in one override only incl. key vs its hash, CIDRs only on ip rules, none on global rules, cost fits capacity), secrets truncated in errors.
- Overrides count in their own bucket (`<rule>@<tier>`); exempt clients skip the limiter (no Redis call, pass even fail-closed during an outage); local fallback scales the tier's limit. HTTP, gRPC and shadow rules all go through `decide`, which now resolves the override.
- New metric `ratelimiter_tier_decisions_total{rule,tier,outcome}`, new outcomes `exempt` / `shadow_exempt`. `/admin/rules` shows each override's limits and client count, never the clients.
- `BenchmarkResolve`: 3 ns (no overrides), 11 ns (100 keys), 14 ns (10k keys), 65 ns (IP vs 9 CIDRs), 0 allocs.
- Shipped `config/rules.yaml`: `search` has a `pro` tier (hashed demo-pro-key) and an exempt internal key. FuzzParseRules seeds + invariants extended to overrides.
- 185 test cases (182 run locally + 3 topology tests in CI), golangci-lint 0 issues.

### Dec 15, 1:20 PM
- Helm chart `deploy/helm/ratelimiter`: limiter Deployment (restricted security context, startup/liveness/readiness probes, preStop sleep, topology spread), Service, rules ConfigMap, Secret (admin token / Redis password, or existing Secrets), optional bundled in-memory Redis, PDB, optional HPA and ServiceMonitor, `values.schema.json`, `helm test`.
- Design points: rules ConfigMap mounted as a directory with no checksum annotation, so `helm upgrade` changes rules with no rollout (hot reload picks up kubelet's symlink swap); `local_replicas` prepended from `replicaCount` (HPA `maxReplicas` when autoscaling) unless the content sets it, keeping the rules as a string so comments and large ints survive; readiness on `/healthz` because `/readyz` fails for every pod at once during a Redis outage and would empty the Service (`readiness.checkRedis` opt-in). Limiter selectors carry `app.kubernetes.io/component: limiter` so they never select the bundled Redis.
- `internal/config/chart_test.go`: the chart's default rules (as rendered) and the kind test's rules parse; the local_replicas regex matches the template's.
- CI `helm` job: `helm lint --strict` + `scripts/helm-check.sh` (5 value sets through kubeconform 1.33 incl. the ServiceMonitor CRD, rendered checks, 5 schema rejections). CI `kubernetes` job on kind (`scripts/kind-up.sh`, `scripts/kind-e2e.sh`): helm test, shared limit across 2 pods (200x5 then 429), helm upgrade reload with same pod UIDs and 0 restarts (85 s, kubelet sync), Redis scaled to 0 keeps 2 ready endpoints with local fallback 200 200 429, /readyz recovers. `make helm-check kind-up kind-e2e kind-down`.
- Sandbox note: installing helm/kubeconform locally was blocked this run, so the chart was developed against CI on a draft PR.

### Dec 24, 3:20 AM
- `limiter.DenyCache` (`internal/limiter/denycache.go`): each replica answers repeat denials in process until the backend's `RetryAfter`, capped by `DENY_CACHE_TTL` (1s, `0s` = off) and `DENY_CACHE_SIZE` (65536). Sits outside the breaker. Keyed by (key, rule limits, cost), so hot reloads and different costs never share an entry; deadline counted from before the backend call; 1 µs given back for the scripts' round-up; constant-time sampled eviction.
- `Result.Cached`, metric `ratelimiter_deny_cache_hits_total{rule}`; cached denials are not observed in the latency histogram. Grafana panel "Denials answered without Redis". Chart values `denyCache.ttl` / `denyCache.size` with schema checks.
- 208 test cases (incl. topologies), golangci-lint 0 issues.
- `BenchmarkFlood`: ~23 µs → 0.2 µs per rejected request, 1 → ~0 Redis calls per request.
- Tests: differential property test (two cached replicas vs an uncached twin, 3 algorithms x 2 backends), slow-reply, TTL recheck, eviction, concurrency, 4 replicas on real Redis admit exactly 100 of 8,000 with <= 132 Redis calls, end-to-end wiring + metrics. `TestSentinelFailover` runs with the cache off so its 429s come from the new master.

### Dec 30, 1:20 PM
- Closed two ways around per-IP limits. `TRUST_PROXY` took the first `X-Forwarded-For` entry, which the client writes, and only looked at the first header line. New `internal/clientip`: `Resolver` walks the header from the right past `TRUSTED_PROXIES`; `Bucket` counts IPv6 clients per `IPV6_PREFIX` block (64). HTTP, gRPC and shadow rules share it.
- Behaviour change: `TRUST_PROXY=true` now means "trust the peer" and uses the last entry. The old `TestClientKey` / gRPC expectations encoded the forgeable behaviour and were updated.
- Overrides match the exact address; `Resolution.PrefixBits` keeps a client listed more precisely than the block in its own bucket.
- Chart values `trustedProxies`, `ipv6Prefix` with schema checks (a `/0` is refused by the schema and at startup).
- Tests: address table, fuzz target for forged headers (15 s in CI), forged-header and rotation floods, IPv6 overrides, gRPC metadata, end to end through the real wiring. 252 test cases incl. topologies, golangci-lint 0 issues. Live check with 200 logins from one client: 200 let through before, 5 after, for both tricks.

## Next steps
The build window for this project has ended (the next slot moves to secure-auth-file-share). Ideas if it is picked up again:
1. Publish the image to GHCR on tags and the chart as an OCI artifact, so `helm install` works without a local build.
2. Optional `WAIT`-after-write mode for a hard ceiling during Sentinel failover (see README "Failover behaviour").
3. The README's "Using it as a library" needs the packages out of `internal/` (other modules cannot import them today).
4. Grafana panel for `ratelimiter_tier_decisions_total` (limited % per tier); overrides loaded from a separate file or Redis so tiers can change without touching the rules file.
