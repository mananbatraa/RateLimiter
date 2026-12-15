#!/usr/bin/env bash
# End-to-end checks of the Helm chart on a kind cluster that
# scripts/kind-up.sh installed:
#   1. helm test: limits enforced through the Service
#   2. the two replicas share one limit through Redis
#   3. `helm upgrade` with new rules changes limits with no pod restart
#      (ConfigMap directory mount + the app's SHA-256 polling)
#   4. Redis down: pods stay Ready (readiness is /healthz, not /readyz),
#      so the local fallback keeps limiting instead of the Service emptying
#   5. Redis back: /readyz recovers without a restart
set -euo pipefail
cd "$(dirname "$0")/.."

NS=${NAMESPACE:-ratelimiter}
REL=${RELEASE:-rl}
FULL="$REL-ratelimiter"
TOKEN=kind-admin-token
RELOAD_TIMEOUT=${RELOAD_TIMEOUT:-180}

step() { echo; echo "=== $*"; }
fail() { echo "FAIL: $*" >&2; exit 1; }
k() { kubectl -n "$NS" "$@"; }

limiter_pods() {
  k get pods -l "app.kubernetes.io/instance=$REL,app.kubernetes.io/component=limiter" \
    -o jsonpath='{range .items[*]}{.metadata.name}{"\n"}{end}' | sort
}
pod_state() { # name uid restarts, one line per limiter pod
  k get pods -l "app.kubernetes.io/instance=$REL,app.kubernetes.io/component=limiter" \
    -o jsonpath='{range .items[*]}{.metadata.name} {.metadata.uid} {.status.containerStatuses[0].restartCount}{"\n"}{end}' | sort
}
code() { curl -s -o /dev/null -w '%{http_code}' --max-time 5 "$@"; }
admin() { curl -sf --max-time 5 -H "Authorization: Bearer $TOKEN" "localhost:$1/admin/rules"; }
codes() { # port method path count -> space-separated status codes
  local out=()
  for _ in $(seq "$4"); do out+=("$(code -X "$2" "localhost:$1$3")"); done
  echo "${out[*]}"
}
expect() { [[ "$2" == "$3" ]] || fail "$1: got '$2', want '$3'"; echo "ok   $1: $2"; }

step "1. helm test"
helm test "$REL" -n "$NS" --logs

mapfile -t PODS < <(limiter_pods)
[[ ${#PODS[@]} == 2 ]] || fail "want 2 limiter pods, got ${#PODS[*]}"
PF_PIDS=()
trap 'kill "${PF_PIDS[@]}" 2>/dev/null || true' EXIT
forward() {
  k port-forward "pod/$1" "$2:8080" >"/tmp/pf-$2.log" 2>&1 &
  PF_PIDS+=($!)
  for _ in $(seq 50); do [[ $(code "localhost:$2/healthz") == 200 ]] && return; sleep 0.2; done
  cat "/tmp/pf-$2.log"; fail "port-forward to $1"
}
A=18081 B=18082
forward "${PODS[0]}" $A
forward "${PODS[1]}" $B

expect "local_replicas derived from replicaCount" "$(admin $A | jq -r .local_replicas)" 2

step "2. one limit across both replicas (login: 5/min per IP)"
got="$(codes $A POST /api/login 3) $(codes $B POST /api/login 3)"
expect "3 logins on pod A, then 3 on pod B" "$got" "200 200 200 200 200 429"

step "3. helm upgrade with new rules, no restart"
before=$(pod_state)
expect "reload-check before the upgrade (default bucket)" "$(codes $A GET /api/reload-check 2)" "200 200"
old_sha=$(admin $A | jq -r .sha256)
helm upgrade "$REL" deploy/helm/ratelimiter -n "$NS" --reuse-values \
  --set-file rules.content=deploy/helm/ci/rules-v2.yaml --wait --timeout 3m
want_sha=$(k get configmap "$FULL-rules" -o go-template='{{index .data "rules.yaml"}}' | sha256sum | cut -d' ' -f1)
[[ "$want_sha" != "$old_sha" ]] || fail "the upgrade did not change the rules ConfigMap"
start=$SECONDS
until [[ $(admin $A | jq -r .sha256) == "$want_sha" && $(admin $B | jq -r .sha256) == "$want_sha" ]]; do
  (( SECONDS - start < RELOAD_TIMEOUT )) || fail "pods did not reload the new rules within ${RELOAD_TIMEOUT}s"
  sleep 2
done
echo "ok   both pods reloaded the new rules $((SECONDS - start))s after helm upgrade"
expect "same pods, no restarts" "$(pod_state)" "$before"
expect "first rule is now reload-check" "$(admin $B | jq -r '.rules[0].name')" reload-check
expect "local_replicas still filled in" "$(admin $B | jq -r .local_replicas)" 2
got="$(codes $A GET /api/reload-check 1) $(codes $B GET /api/reload-check 1)"
expect "reload-check (1/min) shared by both pods" "$got" "200 429"
curl -s "localhost:$A/metrics" | grep -Eq '^ratelimiter_rule_reloads_total\{[^}]*"reloaded"[^}]*\} [1-9]' \
  || fail "ratelimiter_rule_reloads_total{result=reloaded} not counted"
echo "ok   reload counted in ratelimiter_rule_reloads_total"

step "4. Redis outage: pods stay Ready, local fallback limits"
k scale deployment "$FULL-redis" --replicas=0
k wait --for=delete pod -l "app.kubernetes.io/instance=$REL,app.kubernetes.io/component=redis" --timeout=60s
for _ in $(seq 20); do [[ $(code "localhost:$A/readyz") == 503 ]] && break; sleep 0.5; done
expect "/readyz reports Redis down" "$(code "localhost:$A/readyz")" 503
sleep 15 # three readiness periods
ready=$(k get endpointslices -l "kubernetes.io/service-name=$FULL" \
  -o jsonpath='{range .items[*].endpoints[*]}{.conditions.ready}{"\n"}{end}' | grep -c true || true)
expect "ready endpoints behind the Service during the outage" "$ready" 2
# Local policy: each pod enforces login 5 / local_replicas 2 = 2 per minute.
expect "login on pod A from its local limiter" "$(codes $A POST /api/login 3)" "200 200 429"
expect "pod A still Ready" "$(k get pod "${PODS[0]}" -o jsonpath='{.status.conditions[?(@.type=="Ready")].status}')" True

step "5. Redis back"
k scale deployment "$FULL-redis" --replicas=1
k rollout status deployment "$FULL-redis" --timeout=120s
for _ in $(seq 60); do [[ $(code "localhost:$A/readyz") == 200 ]] && break; sleep 1; done
expect "/readyz recovered" "$(code "localhost:$A/readyz")" 200
expect "same pods, no restarts after the outage" "$(pod_state)" "$before"

echo
echo "ALL KIND CHECKS PASSED"
