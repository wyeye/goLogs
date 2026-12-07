# Security Policy

## Reporting a Vulnerability

If you discover a security vulnerability in **goLogs** (including the server, Go/Java/Python SDKs, or Web UI), please **do not** open a public GitHub issue.

Instead, please report it privately using **GitHub Security Advisories** ("Security" → "Advisories" → "Report a vulnerability" in this repository). If private reporting is unavailable, please contact the repository maintainers directly.

When reporting, please include:

- A clear description of the vulnerability and its potential impact
- Affected component(s) and version/commit hash
- Reproduction steps or a minimal proof of concept
- Any suggested mitigation or patch (optional)

We will acknowledge receipt within 5 business days and work with you on a coordinated fix and disclosure timeline.

## Security Design Highlights

goLogs is designed with defense-in-depth for production observability deployments (see [`docs/operations.md`](docs/operations.md) §6 for full hardening instructions):

- **Authentication & Secret Handling**:
  - Ingest API keys (`gl_<env>_<random>`) are returned in plaintext only once upon creation and stored solely as SHA-256 hashes.
  - Unknown-key lookups are pre-validated for format, deduplicated via singleflight, and rate-limited per node to prevent database amplification attacks.
  - Console tokens require a minimum length of 12 characters (`http.console_tokens` / `console_tokens_file`), and optional `http.metrics_token` (≥16 characters) protects `/metrics` and detailed `/readyz` diagnostics.
  - Configuration dumps and startup logs automatically redact secrets, passwords, tokens, and DSN credentials.
- **SDK Data Hygiene**:
  - Default field masking redacts sensitive keys (`password`, `passwd`, `secret`, `token`, `authorization`, `card`) case-insensitively, including dotted suffixes.
  - HTTP middleware and client adapters strip query strings, fragments, and userinfo credentials from `http.target` and transport error messages.
- **Input & Resource Limits**:
  - Collector enforces compressed (≤4 MiB) and decompressed (≤16 MiB) body limits to defend against gzip bombs, plus a process-wide in-flight byte admission budget.
  - `glseg` readers strictly validate header/block/footer lengths against hard bounds and verify CRC-32C checksums before allocating memory.
- **Web UI Hardening**:
  - Responses include `Content-Security-Policy`, `X-Content-Type-Options: nosniff`, `X-Frame-Options: DENY`, and `Referrer-Policy: no-referrer`. All UI assets are bundled locally with zero external CDN dependencies.

## Production Hardening Checklist

Before deploying to production, verify that all development switches are disabled (`golog-server config-check` surfaces warnings for insecure defaults):

- Replace example placeholder values for `http.console_tokens`, `query.cursor_secret`, and `s3.secret_key` via environment variables or mounted secret files.
- Never enable `http.auth_disabled`, `--auto-migrate`, `s3.create_bucket`, or `s3.insecure_skip_verify` in production.
- Configure `http.metrics_token` or restrict `/metrics` and `/readyz` at the network layer.
- Enable TLS on the Collector/Query endpoints (either natively via `http.tls_cert`/`http.tls_key` or via a reverse proxy / load balancer).
