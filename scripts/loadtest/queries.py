#!/usr/bin/env python3
"""Query-latency probe of the load test (stdlib only).

Runs N samples of each query shape against /api/v1 with the console token and
prints one JSON object with p50/p95/p99 (ms) and the observed result shapes.
"""
import argparse, json, statistics, sys, time, urllib.parse, urllib.request


def get(base, token, path, params):
    q = urllib.parse.urlencode(params, doseq=True)
    req = urllib.request.Request(f"{base}{path}?{q}", headers={"Authorization": f"Bearer {token}"})
    t0 = time.perf_counter()
    try:
        with urllib.request.urlopen(req, timeout=120) as r:
            body = r.read()
            code = r.status
    except urllib.error.HTTPError as e:
        body, code = e.read(), e.code
    except Exception as e:  # noqa: BLE001 - timeouts/network errors are probe failures
        body, code = str(e).encode("utf-8", "replace"), 0
    return (time.perf_counter() - t0) * 1000, code, body


def pct(v, p):
    v = sorted(v)
    return v[min(len(v) - 1, int(len(v) * p))]


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--base-url", required=True)
    ap.add_argument("--token", required=True)
    ap.add_argument("--samples", type=int, default=200)
    ap.add_argument("--services", type=int, default=20)
    ap.add_argument("--run-id", default="")
    a = ap.parse_args()
    now_ms = int(time.time() * 1000)
    hour = 3600 * 1000
    shapes = {}

    def svc(i):
        return f"lt-svc-{i % a.services:02d}"

    # one real trace id to look up
    _, _, body = get(a.base_url, a.token, "/api/v1/traces", {"from": now_ms - 6 * hour, "to": now_ms + 1000, "limit": 20})
    traces = []
    try:
        traces = [t["trace_id"] for t in json.loads(body).get("items", [])]
    except Exception:
        pass

    def hot_warn(i):
        return "/api/v1/logs", {"from": now_ms - hour, "to": now_ms + 1000, "service": svc(i), "level_min": "WARN", "limit": 100}

    def hot_kw(i):
        return "/api/v1/logs", {"from": now_ms - hour, "to": now_ms + 1000, "service": svc(i), "level_min": "WARN", "q": "timeout", "limit": 100}

    def cold_info(i):
        return "/api/v1/logs", {"from": now_ms - hour, "to": now_ms + 1000, "service": svc(i), "level_min": "INFO", "limit": 100}

    def cold_kw(i):
        return "/api/v1/logs", {"from": now_ms - hour, "to": now_ms + 1000, "service": svc(i), "level_min": "INFO", "q": "checkout", "limit": 100}

    def trace_by_id(i):
        if not traces:
            return "/api/v1/traces", {"from": now_ms - hour, "to": now_ms + 1000, "limit": 20}
        return f"/api/v1/traces/{traces[i % len(traces)]}", {"from": now_ms - 6 * hour, "to": now_ms + 1000}

    def services(i):
        return "/api/v1/services", {"from": now_ms - hour, "to": now_ms + 1000}

    out = {}
    failed = False
    for name, fn in [("hot_warn_service_1h", hot_warn), ("hot_keyword_1h", hot_kw), ("cold_info_service_1h", cold_info),
                     ("cold_keyword_1h", cold_kw), ("trace_by_id", trace_by_id), ("services", services)]:
        lat, codes, items = [], {}, []
        for i in range(a.samples):
            path, params = fn(i)
            ms, code, body = get(a.base_url, a.token, path, params)
            lat.append(ms)
            codes[code] = codes.get(code, 0) + 1
            if code != 200:
                failed = True
            if i < 3 and code == 200:
                try:
                    j = json.loads(body)
                    items.append(len(j.get("items", j.get("spans", []))) if isinstance(j, dict) else 0)
                except Exception:
                    pass
        out[name] = {"p50_ms": round(pct(lat, .5), 1), "p95_ms": round(pct(lat, .95), 1), "p99_ms": round(pct(lat, .99), 1),
                     "max_ms": round(max(lat), 1), "codes": codes, "sample_items": items}
    json.dump(out, sys.stdout, indent=2)
    print()
    if failed:
        print("query probe: one or more requests failed (non-200/timeout)", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
