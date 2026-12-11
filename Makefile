# briihass — make targets for local development.
# CI runs the same checks (fmt, vet, race tests, Postgres store suite) on
# every PR; container images are built from the Dockerfile. This Makefile is
# for the local dev loop; test-postgres honors DOCKER (e.g. make
# test-postgres DOCKER=podman).

DOCKER        ?= docker

BINARY        := briihass
PKG           := ./...
COMMIT        := $(shell git rev-parse --short HEAD 2>/dev/null || echo unknown)
GO_BUILD_FLAGS := -trimpath -ldflags="-s -w -X main.commit=$(COMMIT)"

.PHONY: build test test-race test-postgres vet fmt fmt-check lint tidy clean run docker-build export-check help

help: ## Show this help.
	@awk 'BEGIN {FS = ":.*?## "} /^[a-zA-Z_-]+:.*?## / {printf "  %-14s %s\n", $$1, $$2}' $(MAKEFILE_LIST)

build: ## Build the briihass binary into ./bin/.
	@mkdir -p bin
	go build $(GO_BUILD_FLAGS) -o bin/$(BINARY) ./cmd/briihass

test: ## Run unit tests.
	go test $(PKG)

test-race: ## Run unit tests with the race detector.
	go test -race $(PKG)

test-postgres: ## Spin up a throwaway Postgres in Docker and run the store integration tests.
	@$(DOCKER) rm -f briihass-pg-test 2>/dev/null || true
	@$(DOCKER) run -d --rm --name briihass-pg-test -p 5433:5432 -e POSTGRES_PASSWORD=test docker.io/library/postgres:16.15-alpine@sha256:aa6cb33cf4c19c765cefcf48d96176258800870a9a1e930ad126200f9d825139 >/dev/null
	@for i in $$(seq 1 30); do \
	  if $(DOCKER) exec briihass-pg-test pg_isready -U postgres -h 127.0.0.1 >/dev/null 2>&1; then break; fi; \
	  sleep 1; \
	done
	@TEST_POSTGRES_DSN='postgres://postgres:test@localhost:5433/postgres?sslmode=disable' \
	  go test -race -count=1 -v ./internal/store/...; rc=$$?; \
	  $(DOCKER) rm -f briihass-pg-test >/dev/null; \
	  exit $$rc

vet: ## go vet.
	go vet $(PKG)

fmt: ## gofmt -w all sources.
	gofmt -w .

fmt-check: ## Fail if any source is not gofmt-clean.
	@unformatted=$$(gofmt -l .); \
	if [ -n "$$unformatted" ]; then \
	  echo "gofmt needed:"; echo "$$unformatted"; exit 1; \
	fi

lint: vet fmt-check ## All static checks (vet + fmt).

tidy: ## go mod tidy.
	go mod tidy

clean: ## Remove build artifacts.
	rm -rf bin/

run: build ## Build and run with dev credentials sourced from the user file.
	@eval "$$(scripts/dev-creds.sh --print)"; \
	  BRIIHASS_CONFIG=$$HOME/.config/briihass/briihass.yaml \
	  ./bin/$(BINARY)

docker-build: ## Build the production container image locally.
	docker build --build-arg COMMIT=$(COMMIT) -t $(BINARY):$(COMMIT) .

export-check: ## Self-test the export scan and verify HEAD exports cleanly (private-only tooling).
	@test -x scripts/export-public.sh || { echo "export-check: scripts/export-public.sh not present (private-only tooling)"; exit 1; }
	scripts/export-public-selftest.sh
