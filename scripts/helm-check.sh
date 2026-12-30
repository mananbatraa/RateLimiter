#!/usr/bin/env bash
# Render the chart with several value sets, validate every manifest with
# kubeconform, and check the rendering choices that matter (readiness path,
# local_replicas, selectors, secrets, schema rejections). Needs helm and
# kubeconform; CI's `helm` job runs it.
set -euo pipefail
cd "$(dirname "$0")/.."

CHART=deploy/helm/ratelimiter
KUBE_VERSION=${KUBE_VERSION:-1.33.0}
CRDS='https://raw.githubusercontent.com/datreeio/CRDs-catalog/main/{{.Group}}/{{.ResourceKind}}_{{.ResourceAPIVersion}}.json'
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT

fail() { echo "FAIL: $*" >&2; exit 1; }
render() { # name, then helm template args
  local name=$1; shift
  helm template t "$CHART" --kube-version "$KUBE_VERSION" "$@" >"$tmp/$name.yaml"
  kubeconform -strict -summary -kubernetes-version "$KUBE_VERSION" \
    -schema-location default -schema-location "$CRDS" "$tmp/$name.yaml"
}
has() { grep -Eq -- "$2" "$tmp/$1.yaml" || fail "$1: expected /$2/"; echo "ok   $1: /$2/"; }
lacks() { ! grep -Eq -- "$2" "$tmp/$1.yaml" || fail "$1: unexpected /$2/"; echo "ok   $1: no /$2/"; }

render default
has default 'local_replicas: 2 # set by the Helm chart'
has default 'path: /healthz'
lacks default 'path: /readyz'
has default 'value: "t-ratelimiter-redis:6379"'
has default 'mountPath: /etc/ratelimiter$'
lacks default '^ +subPath:'
lacks default 'kind: Secret'
lacks default 'checksum/rules'
has default 'kind: PodDisruptionBudget'
has default 'value: "65536"'
lacks default 'name: TRUSTED_PROXIES'
has default 'name: IPV6_PREFIX'

render production \
  --set redis.bundled=false --set redis.mode=sentinel \
  --set redis.addr='s1:26379\,s2:26379\,s3:26379' --set redis.masterName=mymaster \
  --set 'trustedProxies={10.0.0.0/8,2001:db8::/32}' \
  --set redis.existingSecret=redis-auth --set adminToken.value=s3cret \
  --set autoscaling.enabled=true --set autoscaling.maxReplicas=12 \
  --set serviceMonitor.enabled=true --set readiness.checkRedis=true
has production 'local_replicas: 12 '
has production 'kind: HorizontalPodAutoscaler'
has production 'kind: ServiceMonitor'
has production 'path: /readyz'
has production 'value: "s1:26379,s2:26379,s3:26379"'
has production 'name: redis-auth'
has production 'value: "10.0.0.0/8,2001:db8::/32"'
has production 'admin-token: "czNjcmV0"'
lacks production 'redis-password:'
lacks production 't-ratelimiter-redis'
lacks production '^  replicas:'

render own-rules --set-string rules.content=$'local_replicas: 7\nrules: []\n'
has own-rules '^    local_replicas: 7$'
lacks own-rules 'set by the Helm chart'

render existing-cm --set rules.existingConfigMap=my-rules --set replicaCount=1
lacks existing-cm 'kind: ConfigMap'
has existing-cm 'name: my-rules'
lacks existing-cm 'kind: PodDisruptionBudget'

# The bundled Redis must not be selected by the limiter's Deployment,
# Service or PDB (they share name/instance labels).
[[ $(grep -c 'app.kubernetes.io/component: limiter' "$tmp/default.yaml") -ge 5 ]] \
  || fail "limiter selectors are missing the component label"
echo "ok   limiter selectors carry the component label"

# values.schema.json must reject these.
for bad in 'redis.bundled=false' 'redis.mode=sentinel' 'replicaCount=0' \
           'rules.reloadInterval=soon' 'redis.mode=memcached' \
           'denyCache.ttl=forever' 'denyCache.size=0' \
           'trustedProxies={0.0.0.0/0}' 'trustedProxies={my-lb}' 'ipv6Prefix=16'; do
  if helm template t "$CHART" --kube-version "$KUBE_VERSION" --set "$bad" >/dev/null 2>&1; then
    fail "schema accepted --set $bad"
  fi
  echo "ok   rejected --set $bad"
done

echo "helm checks passed"
