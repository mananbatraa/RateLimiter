.PHONY: test integration topologies bench fuzz lint run up down load load-outage helm-check kind-up kind-e2e kind-down

test:
	go test -race -cover ./...

integration:
	go test -race -tags integration ./...

# Starts a local Redis Cluster + Sentinel, runs the topology tests, stops them.
topologies:
	scripts/redis-topologies.sh up > /tmp/rl-topologies.env
	. /tmp/rl-topologies.env && go test -race -tags integration -run 'Topology|Failover' -v ./cmd/ratelimiter/; \
	  status=$$?; scripts/redis-topologies.sh down; exit $$status

bench:
	go test -tags integration -run '^$$' -bench . ./internal/limiter/

fuzz:
	go test -run '^$$' -fuzz FuzzParseRules -fuzztime 30s ./internal/config/
	go test -run '^$$' -fuzz FuzzResolveIgnoresForgedPrefix -fuzztime 30s ./internal/clientip/

lint:
	gofmt -l . && go vet ./... && go vet -tags integration ./...
	golangci-lint run --build-tags integration ./...

run:
	go run ./cmd/ratelimiter

up:
	docker compose up --build -d

down:
	docker compose down

load:
	k6 run loadtest/k6.js

load-outage:
	./loadtest/outage.sh

# Kubernetes: chart checks (helm + kubeconform), then a kind cluster with the
# chart installed and the end-to-end checks CI runs.
helm-check:
	helm lint --strict --kube-version 1.33.0 deploy/helm/ratelimiter -f deploy/helm/ci/kind-values.yaml
	scripts/helm-check.sh

kind-up:
	scripts/kind-up.sh

kind-e2e:
	scripts/kind-e2e.sh

kind-down:
	kind delete cluster --name ratelimiter
