# wsfanout — common developer tasks.
# (Works in bash / WSL / CI. Windows PowerShell equivalents are in the README.)

GO       ?= go
BIN      ?= bin
PKG      := ./...
LDFLAGS  := -s -w

.PHONY: all build test vet race cover run-local run-demo loadgen \
        docker docker-redis compose-up compose-down fmt tidy clean

all: vet test build

build: ## Build gateway, publisher, loadgen (stdlib only)
	$(GO) build -ldflags="$(LDFLAGS)" -o $(BIN)/gateway   ./cmd/gateway
	$(GO) build -ldflags="$(LDFLAGS)" -o $(BIN)/publisher ./cmd/publisher
	$(GO) build -ldflags="$(LDFLAGS)" -o $(BIN)/loadgen   ./cmd/loadgen

test: ## Run all tests
	$(GO) test -count=1 $(PKG)

race: ## Run tests under the race detector
	$(GO) test -race -count=1 $(PKG)

vet: ## go vet
	$(GO) vet $(PKG)

cover: ## Coverage report
	$(GO) test -coverprofile=coverage.out $(PKG)
	$(GO) tool cover -func=coverage.out | tail -1

run-local: ## Single node, no broker, no simulator (connect a loadgen/publisher yourself)
	BUS_KIND=local $(GO) run ./cmd/gateway

run-demo: ## Single node with embedded market simulator — open web/index.html
	BUS_KIND=local SIMULATE_SYMBOLS=RELIANCE,INFY,TCS,HDFCBANK SIMULATE_RATE=20 \
	WIRE_FORMAT=json $(GO) run ./cmd/gateway

loadgen: ## Hammer a running gateway and assert ordering/latency
	$(GO) run ./cmd/loadgen -url ws://127.0.0.1:8080/ws -conns 2000 \
	  -symbols RELIANCE,INFY,TCS -wire json -duration 30s

docker: ## Build the default (stdlib) image
	docker build -t wsfanout:local .

docker-redis: ## Build the Redis-enabled image (for deploy/k8s)
	docker build --build-arg BUILD_TAGS=redis -t wsfanout:redis .

compose-up: ## HAProxy + 3 gateways + publisher + Prometheus (mesh bus)
	docker compose up --build

compose-down:
	docker compose down -v

fmt: ; $(GO) fmt $(PKG)
tidy: ; $(GO) mod tidy
clean: ; rm -rf $(BIN) coverage.out
