.PHONY: node infra-up infra-up-pg infra-down build build-server web-embed docker-image run-dev test vet vet-all test-all ci depcheck web java python all e2e examples-build build-loadgen loadtest loadtest-quick
SHELL := /bin/bash
JDK17 ?= /usr/lib/jvm/java-17-openjdk-amd64
JDK8  ?= /usr/lib/jvm/java-8-openjdk-amd64
# Server build metadata (the Dockerfile passes its own VERSION).
VERSION ?= dev
LDFLAGS := -X main.version=$(VERSION)
# URL prefix the embedded Web UI is built for; it must match http.base_path of
# the server (docs/operations.md §2.4), e.g. `make web-embed GOLOG_WEB_BASE=/gologs/`.
GOLOG_WEB_BASE ?= /

# Every Go module of the repository (the Python virtualenv and node_modules may
# contain vendored modules with their own go.mod, hence the exclusions). Evaluated
# by make, so a newly added module is picked up automatically.
GO_MODULES := $(shell find . -name go.mod -not -path './sdk/python/.venv/*' -not -path '*/node_modules/*' -exec dirname {} \; | sort)
# Modules covered by `make test` itself; the rest are built and tested by test-all.
TESTED_GO_MODULES := ./server ./sdk/go
AUX_GO_MODULES := $(filter-out $(TESTED_GO_MODULES),$(GO_MODULES))

# infra-up starts MySQL + Redis + S3 (the default development stack).
# infra-up-pg additionally starts the optional PostgreSQL 16 on 127.0.0.1:15432
# (profile "postgres"); run the repository tests against it with
#   source deploy/test.env && GOLOG_TEST_DB_DRIVER=postgres go test ./internal/...
infra-up:
	docker compose -f deploy/docker-compose.yml up -d
infra-up-pg:
	docker compose -f deploy/docker-compose.yml --profile postgres up -d
infra-down:
	docker compose -f deploy/docker-compose.yml --profile postgres down -v

build:
	cd server && go build ./...
# Static server binary with the Web UI embedded (make web-embed first for a real
# UI; a source checkout embeds the built-in "UI not built" page).
build-server:
	cd server && CGO_ENABLED=0 go build -trimpath -ldflags "$(LDFLAGS)" -o ../bin/golog-server ./cmd/golog-server
	@ls -lh bin/golog-server
vet:
	cd server && go vet ./...
# Vet every Go module (server, SDK, examples, e2e harness).
vet-all:
	@set -e; for m in $(GO_MODULES); do \
		echo "==> go vet $$m"; \
		(cd "$$m" && go vet ./...); \
	done
depcheck:
	./scripts/depcheck.sh
test:
	source deploy/test.env && cd server && go test -race ./...
	cd sdk/go && go test -race ./...
# Full Go sweep: race tests of server + SDK (make test) plus vet and the
# auxiliary modules (examples/go-inventory, scripts/e2e/harness), which have no
# meaningful tests but must still compile.
test-all: vet-all test
	@set -e; for m in $(AUX_GO_MODULES); do \
		echo "==> go build/test $$m"; \
		tmp=$$(mktemp -d); \
		(cd "$$m" && go build -o "$$tmp" ./... && go test ./...); \
		rm -rf "$$tmp"; \
	done
# Pipeline entry point for the lightweight, toolchain-free jobs.
# web/java/python need Node 24, JDK 17 (Maven) and Python 3 respectively and are
# deliberately NOT part of `ci`; run them as separate pipeline jobs (.github/workflows/ci.yml):
#   make web java python e2e
ci: build vet-all depcheck test

web:
	cd web && npm ci && npm run build && npm test -- --run
# Build the React UI into the directory embedded by server/web/embed.go.
web-embed:
	cd web && npm ci && GOLOG_WEB_OUTDIR=../server/web/dist GOLOG_WEB_BASE=$(GOLOG_WEB_BASE) npm run build
# Build the runtime container (multi-stage: node build + static Go binary).
docker-image:
	docker build -f deploy/Dockerfile --build-arg VERSION=$(VERSION) --build-arg GOPROXY=$(shell go env GOPROXY) --build-arg GOLOG_WEB_BASE=$(GOLOG_WEB_BASE) -t golog-server:$(VERSION) .
# Run an all-in-one development server against the docker-compose dev infra.
run-dev: build-server
	./bin/golog-server --config deploy/golog.example.yaml --roles all --auto-migrate

java:
	cd sdk/java && JAVA_HOME=$(JDK17) mvn -q -B verify
node:
	cd sdk/node && npm ci && npm run typecheck && npm test && npm run build
python:
	cd sdk/python && python3 -m venv .venv && . .venv/bin/activate && pip install -q -e '.[test]' && pytest -q

# Cross-language end-to-end test: builds and runs golog-server plus the three
# example services (Java 17/Boot 3, Java 8/Boot 2, Go, Python) on the dev
# infrastructure and asserts through the query API (docs/examples.md).
e2e:
	./scripts/e2e.sh

# Build (but do not run) the example services, e.g. before demoing them by hand.
examples-build: build-server
	cd examples/go-inventory && go build -trimpath -o ../../bin/go-inventory .
	cd examples/java-gateway && JAVA_HOME=$(JDK17) mvn -B -q -DskipTests package
	cd examples/java-legacy && JAVA_HOME=$(JDK17) mvn -B -q -DskipTests package
	@echo "examples built: bin/golog-server bin/go-inventory examples/java-gateway/target/ examples/java-legacy/target/"
	@echo "python: use sdk/python/.venv or 'pip install -e sdk/python[flask]'"

build-loadgen:
	cd server && go build -trimpath -o ../bin/golog-loadgen ./cmd/golog-loadgen

loadtest:
	./scripts/loadtest.sh

loadtest-quick:
	./scripts/loadtest.sh --quick

all: build vet depcheck test
