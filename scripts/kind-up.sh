#!/usr/bin/env bash
# Build the image, load it into a local kind cluster and install the Helm
# chart (two limiter replicas + bundled Redis). CI runs this, then
# scripts/kind-e2e.sh.
#
#   ./scripts/kind-up.sh                 # creates the cluster if needed
#   KIND_CLUSTER=dev ./scripts/kind-up.sh
set -euo pipefail
cd "$(dirname "$0")/.."

CLUSTER=${KIND_CLUSTER:-ratelimiter}
NS=${NAMESPACE:-ratelimiter}
REL=${RELEASE:-rl}

step() { echo; echo "=== $*"; }

if ! kind get clusters 2>/dev/null | grep -qx "$CLUSTER"; then
  step "creating kind cluster $CLUSTER"
  kind create cluster --name "$CLUSTER" --wait 120s
fi
kubectl config use-context "kind-$CLUSTER" >/dev/null

if [[ "${SKIP_BUILD:-}" != 1 ]]; then
  step "building ratelimiter:kind"
  docker build -q -t ratelimiter:kind .
fi
step "loading the image into kind"
kind load docker-image --name "$CLUSTER" ratelimiter:kind

step "installing the chart (release $REL, namespace $NS)"
helm upgrade --install "$REL" deploy/helm/ratelimiter -n "$NS" --create-namespace \
  -f deploy/helm/ci/kind-values.yaml --wait --timeout 5m

kubectl -n "$NS" get pods -o wide
