# goLogs Web UI (React 18 + TypeScript + Vite)

Log search, live tail, trace waterfall, service overview and admin console for
goLogs. All assets are bundled locally: no UI framework, no CSS framework, no
CDN, no web fonts — it works on an intranet/offline.

## Quick start

```bash
cd web
npm ci                 # or npm install
npm run mock           # mock API on http://127.0.0.1:8081 (any Bearer token works)
npm run dev:mock       # Vite dev server on :5173, proxies /api -> mock
```

Open http://127.0.0.1:5173, then click the token button in the top bar (or just
reload — any non-empty console token is accepted by the mock). The mock is
deterministic (`--seed`, `MOCK_SEED`) and generates ~14k logs over the last
3 days, 36 traces (one ERROR, one incomplete), 31 days of hourly usage and
mutable admin data.

```bash
npm run dev            # dev server; /api proxied to the real backend :8080
GOLOG_API_PROXY=http://other-host:8080 npm run dev
# develop against a sub-path deployment: the dev server serves /gologs/ and
# proxies /gologs/api/... to the backend's /api/...
GOLOG_WEB_BASE=/gologs/ npm run dev
```

## Scripts

| Script | What it does |
|---|---|
| `npm run dev` | Vite dev server, proxies `/api` → `GOLOG_API_PROXY` (default `http://127.0.0.1:8080`) |
| `npm run dev:mock` | Same, but proxied to the mock API on `:8081` |
| `npm run mock` | Starts the dependency-free mock API (`mock/serve.mjs`, port 8081) |
| `npm run build` | Type-checks then builds to `dist/` (or `$GOLOG_WEB_OUTDIR`) |
| `npm run preview` | Serves the built `dist/` on `:4173` (with SPA fallback) |
| `npm test` | Vitest (jsdom + component tests + a Node contract test against the mock) |
| `npm run lint` | ESLint (typescript-eslint + react-hooks) |

## Build & embedding into the Go server

The bundle is served by the Go server (an `http.ServeMux` + SPA fallback to
`index.html`) from the URL prefix it was built for: `/` by default, or the
server's `http.base_path` (e.g. `/gologs/`) so the whole deployment can live
under `https://xxx/gologs/`. Vite `base`, `BrowserRouter`'s `basename` and the
API client's default base all derive from that one value. The production output
directory is configurable, default `web/dist`:

```bash
# default: web/dist, served from the root
npm run build

# emit straight into the Go embed directory
GOLOG_WEB_OUTDIR=../server/web/dist npm run build

# same, built for a sub-path deployment (must match http.base_path)
GOLOG_WEB_BASE=/gologs/ GOLOG_WEB_OUTDIR=../server/web/dist npm run build
```

`VITE_API_BASE` overrides only the API location (useful when a gateway serves
the UI and the API under different paths/hosts); it may be an absolute URL.

Hashed assets under `<base>assets/` are cacheable forever; `index.html` is
`no-store`.

## Console token

The API is authenticated with a deployment console token
(`Authorization: Bearer <console_token>`). The UI stores it in
`localStorage` (`golog.token`) and attaches it to every request. A `401` opens
the token dialog automatically. `EventSource` cannot send headers, so the Live
Tail SSE request also passes the token as `?token=...`; the mock accepts this
for `/logs/stream` (the real backend must do the same, or use a cookie).

## Architecture

```
src/
  api/        typed fetch wrapper (ApiError), URL<->query helpers, React Query hooks
  app/        shell/nav, providers (query/auth/theme), routes, error boundary, token dialog
  components/ time range picker, log table, stats strip, warnings, error panel,
              keyword help, waterfall, span panel, form primitives
  lib/        pure logic: time/format, waterfall layout, trace window math,
              admin validation, SSE hook
  i18n/       in-house dictionary: Chinese labels keyed by English fallback text
  pages/      logs, live tail, traces, trace detail, services, admin, context drawer
  styles/     base.css (theme variables, layout) + components.css
mock/         dependency-free Node mock API implementing docs/api.md v1
```

Query state (filters + **absolute** epoch-ms window) lives in the URL. Cursors
are opaque, kept in React Query state and pinned to the window returned by the
first page, so "load more" never shifts the window.

The mock enforces the api.md contract: required `from`/`to`, window limits per
query type (`TIME_RANGE_TOO_LARGE` + `details.max_window_seconds`), retention
clamping/warnings (`window_clamped`, `recent_gap`, `scan_truncated`),
`SCAN_BUDGET_EXCEEDED`, HMAC-signed 15-minute cursors (`INVALID_CURSOR`),
keyword semantics (AND, phrases, `-neg`, `contains:`), `level_min`, trace/span
filters, point-lookup hint rules, context queries, trace assembly
(`depth/offset_us/self_us/incomplete/orphan_count`), usage stats, admin CRUD
with domain validation, and SSE (`log`/`heartbeat`/`lagged`).

## Tests

```bash
npm test -- --run     # 103 tests, 14 files
npm run lint
npm run build
```

- `src/api/contract.test.ts` boots the mock on a random port and asserts the
  response shapes of every endpoint against `src/api/types.ts` (Node env).
- Component tests cover the time-range picker, keyword help, log table
  expand/virtualization, error panel actions, waterfall render/keyboard, admin
  validation, the SSE hook with a fake `EventSource`, and cursor pagination
  against a stubbed fetch.
