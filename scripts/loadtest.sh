#!/usr/bin/env bash
#
# Capacity / load test of golog-server against the dev infrastructure (T16).
#
#   scripts/loadtest.sh --quick     # warm-up 10s @500/s, 90s @2300/s, peak 20s @12000/s
#   scripts/loadtest.sh             # warm-up 30s, 10min @2300/s, peak 60s @12000/s
#
# Output goes to $OUT (default /tmp/golog-loadtest-<ts>): loadgen reports, server
# resource samples (samples.csv), verification and query-latency JSON.
#
set -euo pipefail
REPO_ROOT=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)
QUICK=0; [[ "${1:-}" == "--quick" ]] && QUICK=1
if (( QUICK )); then WARM=10s; BASE=90s; PEAK=20s; BASE_S=90; else WARM=30s; BASE=10m; PEAK=60s; BASE_S=600; fi
RATE=${RATE:-2300}; PEAK_RATE=${PEAK_RATE:-12000}
OUT=${OUT:-/tmp/golog-loadtest-$(date +%Y%m%d-%H%M%S)}
mkdir -p "$OUT"
TASK=t16
DB_NAME="golog_test_${TASK}"; REDIS_PREFIX="golog:test:${TASK}:"; S3_BUCKET="golog-test-${TASK}"
TOKEN="lt-console-$(head -c 8 /dev/urandom | od -An -tx1 | tr -d ' \n')"
MYSQL_C=golog-dev-mysql-1; REDIS_C=golog-dev-redis-1
# shellcheck disable=SC1091
source "$REPO_ROOT/deploy/test.env"
ADMIN_DSN="${GOLOG_TEST_MYSQL_USER}:${GOLOG_TEST_MYSQL_PASSWORD}@tcp(${GOLOG_TEST_MYSQL_HOST})/"
APP_DSN="${GOLOG_TEST_MYSQL_USER}:${GOLOG_TEST_MYSQL_PASSWORD}@tcp(${GOLOG_TEST_MYSQL_HOST})/${DB_NAME}?parseTime=false"
S3A=${GOLOG_TEST_S3_ACCESS_KEY:-golog}; S3S=${GOLOG_TEST_S3_SECRET_KEY:-gologsecret}; S3R=${GOLOG_TEST_S3_REGION:-us-east-1}
log() { printf '[loadtest %s] %s\n' "$(date +%H:%M:%S)" "$*" | tee -a "$OUT/run.log"; }
PIDS=()
cleanup() {
  for p in "${PIDS[@]:-}"; do [[ -n "$p" ]] && kill -TERM "$p" 2>/dev/null || true; done
  sleep 2
  [[ "${KEEP_ARTIFACTS:-0}" == 1 ]] && { echo "[loadtest] KEEP_ARTIFACTS=1: DB/bucket/redis kept (db=$DB_NAME bucket=$S3_BUCKET)"; return; }
  "$OUT/harness" redis-clean --addr "$GOLOG_TEST_REDIS_ADDR" --prefix "$REDIS_PREFIX" >/dev/null 2>&1 || true
  "$OUT/harness" s3-clean --endpoint "$GOLOG_TEST_S3_ENDPOINT" --access "$S3A" --secret "$S3S" --region "$S3R" --bucket "$S3_BUCKET" >/dev/null 2>&1 || true
  [[ "${KEEP_DB:-0}" == 1 ]] || "$OUT/harness" db-drop --admin-dsn "$ADMIN_DSN" --name "$DB_NAME" >/dev/null 2>&1 || true
}
trap cleanup EXIT
sql() { docker exec "$MYSQL_C" mysql -uroot -pgolog -N -B "$DB_NAME" -e "$1" 2>/dev/null; }

log "building"
( cd "$REPO_ROOT/scripts/e2e/harness" && go build -trimpath -o "$OUT/harness" . )
( cd "$REPO_ROOT/server" && go build -trimpath -o "$OUT/golog-server" ./cmd/golog-server && go build -trimpath -o "$OUT/golog-loadgen" ./cmd/golog-loadgen )
"$OUT/harness" db-drop --admin-dsn "$ADMIN_DSN" --name "$DB_NAME" >/dev/null
"$OUT/harness" db-create --admin-dsn "$ADMIN_DSN" --name "$DB_NAME" >/dev/null
"$OUT/harness" redis-clean --addr "$GOLOG_TEST_REDIS_ADDR" --prefix "$REDIS_PREFIX" >/dev/null || true
"$OUT/harness" s3-clean --endpoint "$GOLOG_TEST_S3_ENDPOINT" --access "$S3A" --secret "$S3S" --region "$S3R" --bucket "$S3_BUCKET" >/dev/null || true

PORT=$(python3 -c 'import socket; s=socket.socket(); s.bind(("127.0.0.1",0)); print(s.getsockname()[1])')
BASE_URL="http://127.0.0.1:$PORT"
cp "$REPO_ROOT/deploy/golog.example.yaml" "$OUT/golog.yaml"
ROLES=${ROLES:-all}
env GOLOG_MYSQL_DSN="$APP_DSN" GOLOG_REDIS_ADDRS="$GOLOG_TEST_REDIS_ADDR" GOLOG_REDIS_PREFIX="$REDIS_PREFIX" \
  GOLOG_S3_ENDPOINT="$GOLOG_TEST_S3_ENDPOINT" GOLOG_S3_ACCESS_KEY="$S3A" GOLOG_S3_SECRET_KEY="$S3S" \
  GOLOG_S3_BUCKET="$S3_BUCKET" GOLOG_S3_REGION="$S3R" GOLOG_CONSOLE_TOKENS="$TOKEN" \
  GOLOG_HTTP_LISTEN="127.0.0.1:$PORT" GOLOG_NODE_ID="lt-$$" GOLOG_LOG_LEVEL=warn \
  "$OUT/golog-server" --config "$OUT/golog.yaml" --roles "$ROLES" --auto-migrate >"$OUT/server.log" 2>&1 &
SERVER_PID=$!; PIDS+=("$SERVER_PID")
READY=0
for _ in $(seq 1 120); do
  if [[ $(curl -s -o /dev/null -w '%{http_code}' "$BASE_URL/readyz" || true) == 200 ]]; then
    READY=1; break
  fi
  sleep 0.5
done
if (( ! READY )); then
  log "ERROR: server did not become ready within 60s on $BASE_URL (pid $SERVER_PID)"
  tail -n 50 "$OUT/server.log" >&2 || true
  exit 1
fi
log "server up on $BASE_URL (pid $SERVER_PID, roles=$ROLES)"

# app + key
APP=$(curl -s -X POST "$BASE_URL/api/v1/apps" -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/json' -d '{"name":"loadtest"}')
APP_ID=$(python3 -c 'import json,sys; print(json.loads(sys.argv[1])["id"])' "$APP")
API_KEY=$(curl -s -X POST "$BASE_URL/api/v1/apps/$APP_ID/keys" -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/json' -d '{"env":"dev"}' \
  | python3 -c 'import json,sys; print(json.load(sys.stdin)["plaintext"])')

# resource sampler
echo "t,rss_kb,cpu_s,buffer_len,buffer_pending,redis_mem_mb,s3_objects_hint,goroutines" >"$OUT/samples.csv"
(
  T0=$(date +%s); CLK=$(getconf CLK_TCK)
  while kill -0 "$SERVER_PID" 2>/dev/null; do
    stat=$(cat /proc/$SERVER_PID/stat 2>/dev/null) || break
    cpu=$(echo "$stat" | awk -v c="$CLK" '{printf "%.1f", ($14+$15)/c}')
    rss=$(awk '/VmRSS/{print $2}' /proc/$SERVER_PID/status)
    m=$(curl -s "$BASE_URL/metrics" -H "Authorization: Bearer ${TOKEN}" || true)
    # An empty /metrics response (server busy / restarting / auth error) must
    # not look like an empty buffer.
    if [[ -n "$m" ]]; then
      blen=$(echo "$m" | awk '/^golog_buffer_len\{/{s+=$2} END{print s+0}')
      bpen=$(echo "$m" | awk '/^golog_buffer_pending\{/{s+=$2} END{print s+0}')
      gor=$(echo "$m" | awk '/^go_goroutines /{print $2}')
    else
      blen=""; bpen=""; gor=""
    fi
    rmem=$(docker exec "$REDIS_C" redis-cli info memory 2>/dev/null | awk -F: '/^used_memory:/{printf "%.0f", $2/1048576}')
    echo "$(( $(date +%s) - T0 )),$rss,$cpu,$blen,$bpen,$rmem,,${gor:-0}" >>"$OUT/samples.csv"
    sleep 10
  done
) &
SAMPLER=$!; PIDS+=("$SAMPLER")

log "warm-up $WARM @500/s"
"$OUT/golog-loadgen" --endpoint "$BASE_URL" --api-key "$API_KEY" --rate 500 --duration "$WARM" --run-id warm --report "$OUT/warmup.json" --progress 0 >/dev/null
log "sustained $BASE @${RATE}/s then peak $PEAK @${PEAK_RATE}/s"
"$OUT/golog-loadgen" --endpoint "$BASE_URL" --api-key "$API_KEY" --rate "$RATE" --peak-rate "$PEAK_RATE" \
  --peak-after "$BASE" --peak-duration "$PEAK" --duration "$(( BASE_S + ${PEAK%s} ))s" --run-id main --concurrency "${CONC:-64}" \
  --report "$OUT/main.json" --progress 30s 2>>"$OUT/run.log" >/dev/null
log "load finished; draining"
DRAINED=0
for _ in $(seq 1 180); do
  pend=$(tail -1 "$OUT/samples.csv" | cut -d, -f4,5); log "buffer len,pending=$pend"
  if [[ "$pend" == "0,0" ]]; then DRAINED=1; break; fi
  sleep 10
done
if (( ! DRAINED )); then
  log "WARN: buffer did not report 0,0 within the drain timeout (last sample: $pend)"
fi
curl -s -X POST "$BASE_URL/api/v1/ops/flush" -H "Authorization: Bearer $TOKEN" >/dev/null || true
sleep 5; curl -s -X POST "$BASE_URL/api/v1/ops/flush" -H "Authorization: Bearer $TOKEN" >/dev/null || true; sleep 5

# verification
ACC_ALL=$(python3 - "$OUT" <<'PY'
import json,sys
o=sys.argv[1]; t={"acc":0,"warn":0,"span":0}
for f in ("warmup","main"):
    r=json.load(open(f"{o}/{f}.json")); t["acc"]+=r["records_accepted"]; t["warn"]+=r["records_warn"]+r["records_error"]; t["span"]+=r["spans_accepted"]
print(t["acc"],t["warn"],t["span"])
PY
)
read -r ACC WARN SPANS <<<"$ACC_ALL"
HOT=0; for t in $(sql "SHOW TABLES LIKE 'log_hot_%'"); do HOT=$(( HOT + $(sql "SELECT COUNT(*) FROM $t") )); done
HOTSPAN=0; for t in $(sql "SHOW TABLES LIKE 'span_hot_%'"); do HOTSPAN=$(( HOTSPAN + $(sql "SELECT COUNT(*) FROM $t") )); done
COLD=$(sql "SELECT COALESCE(SUM(row_count),0) FROM chunk_manifest WHERE kind=1 AND state IN (1)" || echo "?")
SEG=$(sql "SELECT COUNT(*), COALESCE(SUM(raw_bytes),0), COALESCE(SUM(stored_bytes),0) FROM chunk_manifest WHERE kind=1 AND state=1")
STATES=$(sql "SELECT state, COUNT(*) FROM chunk_manifest GROUP BY state" | tr '\n' ' ')
cat >"$OUT/verify.txt" <<V
accepted_logs=$ACC accepted_warn_plus=$WARN accepted_spans=$SPANS
hot_log_rows=$HOT hot_span_rows=$HOTSPAN cold_manifest_rows(COMMITTED kind=1)=$COLD
segments(count raw stored)=$SEG states=$STATES
V
cat "$OUT/verify.txt" | tee -a "$OUT/run.log"
log "query latency probe"
QFAIL=0
if ! python3 "$REPO_ROOT/scripts/loadtest/queries.py" --base-url "$BASE_URL" --token "$TOKEN" --samples "${QSAMPLES:-100}" >"$OUT/queries.json"; then
  log "ERROR: query latency probe failed (timeouts or non-200 responses; see $OUT/queries.json)"
  QFAIL=1
fi
if [[ -s "$OUT/queries.json" ]]; then
  cat "$OUT/queries.json" | tee -a "$OUT/run.log"
fi
if (( QFAIL )); then
  log "results (FAILED) in $OUT"
  exit 1
fi
log "results in $OUT"
