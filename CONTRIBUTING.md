# Contributing to goLogs

Thank you for your interest in contributing to **goLogs**! This guide covers the local development workflow, architecture rules, and test commands across the Go server, multi-language SDKs, and React Web UI.

> Note: Most detailed architecture and protocol specifications under [`docs/`](docs/README.md) are currently written in Chinese. Issues and pull requests are welcome in either English or Chinese.

## Prerequisites

| Component | Required Toolchain | Notes |
|---|---|---|
| Server (`server/`) | Go 1.26+, C compiler (`gcc`/`clang`) | C compiler is required for `go test -race` (cgo) |
| Go SDK (`sdk/go/`) | Go 1.23+ | Zero third-party dependencies in the core module |
| Java SDK (`sdk/java/`) | JDK 17, Maven 3.x (JDK 8 optional) | JDK 17 builds all modules (`--release 8` for Java 8 targets); JDK 8 is used to verify legacy runtime tests and `examples/java-legacy` |
| Python SDK (`sdk/python/`) | Python 3.8+ (`venv`, `pip`, `pytest`) | Pure standard library core; framework adapters are optional extras |
| Web UI (`web/`) | Node.js 24+, npm | Zero external UI/CSS framework; offline-ready bundle |
| Dev Infrastructure | Docker + Docker Compose v2 | Runs MySQL 8.0, Redis 7, and S3 mock (`adobe/s3mock`) |

See [`.github/workflows/ci.yml`](.github/workflows/ci.yml) for the exact CI commands and toolchain matrix.

## Local Development Setup

```bash
# 1. Start development infrastructure (MySQL :13306, Redis :16379, S3 mock :19090)
make infra-up

# 2. Build the Web UI and embed it into server/web/dist
make web-embed

# 3. Build and run the all-in-one server (auto-migrates dev tables)
make run-dev
```

To work on the Web UI with live reload (without needing the Go server):

```bash
cd web
npm ci
npm run mock      # mock API on http://127.0.0.1:8081
npm run dev:mock  # Vite dev server on http://127.0.0.1:5173
```

## Architecture & Coding Rules

1. **DDD Dependency Direction (`make depcheck`)**:
   - Server packages under `server/internal/<context>/` follow `interfaces -> application -> domain <- infrastructure`.
   - `domain/` packages may only import the Go standard library, `pkg/kernel`, `pkg/textindex`, `pkg/fastjson`, and their own context's domain (with `ingestion` and `query` permitted to depend on other contexts' domains).
   - Run `make depcheck` (`scripts/depcheck.sh`) to verify no forbidden imports were introduced.
2. **Mandatory Time Range**:
   - Every query type must require a validated `TimeRange` at construction time (`NewXxxQuery`).
3. **Portable SQL & DDL Sync**:
   - Avoid MySQL-only features incompatible with GoldenDB (no foreign keys, triggers, stored procedures, `FULLTEXT`, or `AUTO_INCREMENT` business IDs).
   - Keep `server/migrations/` and `docs/ddl/` in sync; `server/migrations/sync_test.go` verifies this automatically.
4. **SDK Invariants & Conformance**:
   - SDKs must never block the caller, never throw/panic into application code on logging paths, and never leak credentials (strip URL query strings/userinfo from `http.target` and error messages).
   - Any protocol or serialization change must update [`sdk/testdata/protocol/serialization.json`](sdk/testdata/protocol/serialization.json) and pass conformance tests in **all three SDKs** (Go, Java, Python).
   - In `sdk/java/`, `golog-servlet-jakarta` and `golog-spring-boot3-starter` are generated from their `javax`/Boot 2 counterparts via `generate-from-javax.sh` and `generate-from-boot2.sh`. Edit the source modules and re-run the generator scripts.

## Running Tests

```bash
# Unit tests only (no Docker infrastructure required)
cd server && go test -race ./...
cd sdk/go && go test -race ./...

# Full Go CI sweep (requires `make infra-up` for MySQL/Redis/S3 integration tests)
make ci

# Vet and build all Go modules including examples and e2e harness
make test-all

# Individual component suites
make web          # Web UI build + Vitest
make java         # Java SDK Maven verify (JDK 17)
make python       # Python SDK pytest

# Cross-language end-to-end verification (requires `make infra-up`, Go, JDK 17/8, Python)
make e2e
```

## Pull Request Process

1. Fork the repository and create a topic branch from `main` (or `develop`).
2. Follow [Conventional Commits](https://www.conventionalcommits.org/) for commit messages, e.g.:
   - `feat(query): add trace service-edge aggregation`
   - `fix(chunker): retry dead-letter flush on shutdown`
   - `perf(glseg): optimize block token index decoding`
   - `docs(operations): document hot_split migration runbook`
3. Ensure relevant tests and `make depcheck` pass locally.
4. Update documentation (`docs/`, component `README.md`, `deploy/golog.example.yaml`) when changing configuration, APIs, or storage formats.
5. Open a Pull Request describing the motivation, changes, and verification performed.

## License

By contributing to goLogs, you agree that your contributions will be licensed under the [Apache License 2.0](LICENSE).
