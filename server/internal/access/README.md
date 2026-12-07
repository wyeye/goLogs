# Access context

Applications, API keys and per-application sampling rules — the "who may write
logs" part of goLogs (docs/domain-model.md §2, docs/architecture.md §8).

## Layout

| Package | Contents |
|---|---|
| `domain` | `Application` aggregate (keys, quotas, status), API key hashing/generation, `SamplingPolicy` aggregate with its invariants, repository ports. Pure stdlib + `pkg/kernel`. |
| `application` | `Service` use cases, the ingestion-facing `Authenticator` (`AppAuthenticator`) and `RuleSource` (`SamplingRuleSource`) with their in-process TTL caches. |
| `infrastructure/mysql` | `Store`: `domain.ApplicationRepository` + `domain.SamplingRuleRepository` over `internal/platform/sqldb` (`app`, `app_key`, `sampling_rule`). |
| `infrastructure/memory` | Goroutine-safe in-memory fakes of both ports for unit tests. |
| `interfaces/http` | `Routes(mux, svc)` registering the admin endpoints of docs/api.md §6 with the Web UI JSON shapes (`web/src/api/types.ts`). |

## Endpoints

```
GET    /api/v1/apps
POST   /api/v1/apps
GET    /api/v1/apps/{id}
PATCH  /api/v1/apps/{id}
POST   /api/v1/apps/{id}/keys                    -> plaintext returned once
DELETE /api/v1/apps/{id}/keys/{keyId}
GET    /api/v1/apps/{id}/sampling-rules
PUT    /api/v1/apps/{id}/sampling-rules          -> replace-all
```

Errors use the `{"error":{"code","message","details"}}` envelope with
`INVALID_PARAM` (400), `NOT_FOUND` (404), `CONFLICT` (409) and `INTERNAL` (500).
Request bodies are limited to 1 MiB (`WithMaxBodyBytes`) and unknown JSON fields
are rejected. Console authentication is deliberately not implemented here: a
middleware wraps the mux.

## Secrets

The plaintext key (`gl_<env>_<32 base62>`) exists only in the `POST .../keys`
response. The database stores the SHA-256 hex hash (`app_key.key_hash`) and the
first 12 characters as display prefix (`app_key.key_prefix`). Keys can be
revoked (permanently) and optionally expire; an application may have at most 5
simultaneously valid (non-revoked, non-expired) keys, and a disabled application
has no valid key.

## Caches and consistency

Ingestion must not query MySQL per request, so two bounded caches sit in front of
the repositories:

| Cache | Key | TTL | Bound |
|---|---|---|---|
| `Authenticator` | SHA-256 of the presented key | positive 30s, negative 5s | 10 000 entries |
| `RuleSource` | application id | 10s | 10 000 applications |

* Failed lookups are cached as well, so an invalid key costs at most one query
  per 5s per node.
* Key expiry is enforced exactly on positive cache hits: an expiring key never
  keeps authenticating because of the cache. Application status/quota changes
  made on another node become visible after the positive TTL (≤30s).
* Admin mutations on the same node call `Invalidator.Invalidate(appID)` on both
  caches (wired through `application.ServiceConfig.Invalidators`), so they are
  visible to ingestion immediately.
* Infrastructure errors are never cached.
* `RuleSource` drops rules that would drop WARN or above before handing them to
  the Sampler (defence in depth for rows that bypassed domain validation).
* `Service.SetSamplingRules` validates with the domain invariants and replaces
  the rule set atomically (`DELETE` + `INSERT` in one transaction); a rejected
  replacement leaves the previous rules untouched.
