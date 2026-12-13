GO ?= go
BIN_DIR := bin
MODULE  := github.com/HalxDocs/reflow
VERSION ?= dev

.PHONY: all build test test-race test-postgres test-temporal test-integration vet lint fmt \
        check clean migrate run-api run-worker run-cli dev docs tidy e2e-postgres

all: build

# --- build -------------------------------------------------------------------
build: fmt-check vet test
	@mkdir -p $(BIN_DIR)
	$(GO) build -trimpath -ldflags "-s -w -X main.version=$(VERSION)" -o $(BIN_DIR)/reflow ./cmd/reflow
	$(GO) build -trimpath -ldflags "-s -w -X main.version=$(VERSION)" -o $(BIN_DIR)/reflow-api ./cmd/reflow-api
	$(GO) build -trimpath -ldflags "-s -w -X main.version=$(VERSION)" -o $(BIN_DIR)/reflow-worker ./cmd/reflow-worker

build-only:
	@mkdir -p $(BIN_DIR)
	$(GO) build -o $(BIN_DIR)/reflow ./cmd/reflow
	$(GO) build -o $(BIN_DIR)/reflow-api ./cmd/reflow-api
	$(GO) build -o $(BIN_DIR)/reflow-worker ./cmd/reflow-worker

# --- tests -------------------------------------------------------------------
test:
	$(GO) test ./... -count=1

test-race:
	$(GO) test ./... -count=1 -race

test-postgres:
	@test -n "$$TEST_POSTGRES_DSN" || (echo "set TEST_POSTGRES_DSN"; exit 1)
	$(GO) test ./... -count=1

test-temporal:
	$(GO) test ./internal/temporal/... -count=1 -v

test-integration:
	$(GO) test ./tests/... -count=1

vet:
	$(GO) vet ./...

lint:
	@command -v golangci-lint >/dev/null 2>&1 && golangci-lint run ./... || echo "golangci-lint not installed"

fmt:
	$(GO) fmt ./...

fmt-check:
	@test -z "$$(gofmt -l .)" || (echo "gofmt needed:"; gofmt -l .; exit 1)

check: fmt-check vet test-race

tidy:
	$(GO) mod tidy

# --- local run ------------------------------------------------------------------
migrate:
	$(BIN_DIR)/reflow init --migrate || $(GO) run ./cmd/reflow init --migrate

run-api:
	$(GO) run ./cmd/reflow-api

run-worker:
	$(GO) run ./cmd/reflow-worker

run-cli:
	$(GO) run ./cmd/reflow

dev:
	docker compose up -d postgres temporal
	$(GO) run ./cmd/reflow-api &
	$(GO) run ./cmd/reflow-worker

# --- housekeeping -----------------------------------------------------------------
clean:
	rm -rf $(BIN_DIR) coverage.txt coverage.html

docs:
	@echo "docs/ in Markdown; api/openapi.yaml for API"

# Live PostgreSQL -> PostgreSQL smoke + worker kill/restart recovery.
# Expects PostgreSQL (PGPORT, default 5432) and Temporal (localhost:7233).
e2e-postgres:
	bash scripts/e2e-postgres.sh
