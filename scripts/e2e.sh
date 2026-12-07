#!/usr/bin/env bash
#
# Cross-language end-to-end test of the goLogs platform (T15).
#
#   make e2e            # = ./scripts/e2e.sh
#
# It builds a real golog-server, the three example services (Spring Boot 3 /
# JDK 17, Spring Boot 2 / JDK 8, Go, Python) and then asserts through the public
# query API that
#
#   * one request Gateway -> Inventory -> Pricing produces ONE trace with the
#     CLIENT -> SERVER nesting of all three services (hot span index),
#   * the log records of all services carry the trace id, level, logger and
#     caller, and the error path carries the protocol error stack,
#   * INFO records are served by the cold (S3 segment) path after
#     POST /api/v1/ops/flush and /api/v1/ops/chunks lists the segments,
#   * the service catalog, the usage statistics and Live Tail work,
#   * the legacy Boot 2 / JDK 8 service joins the same trace chain.
#
# Everything runs on random free ports against the shared dev infrastructure of
# deploy/docker-compose.yml with T15's isolated database, Redis prefix and S3
# bucket; all of it is removed again (KEEP_ARTIFACTS=1 keeps the logs only).
#
# Environment:
#   KEEP_ARTIFACTS=1        keep the logs of the run (the workdir is printed)
#   GOLOG_E2E_SDK_INSTALL=1 force `mvn install` of sdk/java, even if present
#   PYTHON=...              Python interpreter with the SDK (default: sdk/python/.venv)
#
set -euo pipefail

REPO_ROOT=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)
TASK=t15
DB_NAME="golog_test_${TASK}"
REDIS_PREFIX="golog:test:${TASK}:"
S3_BUCKET="golog-test-${TASK}"
JDK17=${JDK17:-/usr/lib/jvm/java-17-openjdk-amd64}
JDK8=${JDK8:-/usr/lib/jvm/java-8-openjdk-amd64}
KEEP_ARTIFACTS=${KEEP_ARTIFACTS:-0}
GOLOG_E2E_SDK_INSTALL=${GOLOG_E2E_SDK_INSTALL:-0}
CONSOLE_TOKEN="t15-console-$(head -c 12 /dev/urandom | od -An -tx1 | tr -d ' \n')"

WORKDIR=$(mktemp -d "${TMPDIR:-/tmp}/golog-e2e-${TASK}.XXXXXX")
LOGDIR="$WORKDIR/logs"
mkdir -p "$LOGDIR"
RUN_STARTED=$(date +%s)
PIDS=()
EXIT_STATUS=0

# ---------------------------------------------------------------------------
# helpers
# ---------------------------------------------------------------------------
log() { printf '\033[1;34m[e2e %3ds]\033[0m %s\n' "$(( $(date +%s) - RUN_STARTED ))" "$*"; }
die() { printf '\033[1;31m[e2e] ERROR: %s\033[0m\n' "$*" >&2; exit 1; }

free_port() {
  python3 -c 'import socket; s=socket.socket(); s.bind(("127.0.0.1", 0)); print(s.getsockname()[1]); s.close()'
}

# wait_http <url> <timeout-seconds> <description>
wait_http() {
  local url=$1 timeout=$2 what=$3 started=$SECONDS code
  while true; do
    code=$(curl -s -o /dev/null -m 2 -w '%{http_code}' "$url" || true)
    [[ $code == 200 || $code == 204 ]] && return 0
    if (( SECONDS - started > timeout )); then
      return 1
    fi
    sleep 0.5
  done
}

stop_pid() {
  local pid=$1 name=$2
  kill -0 "$pid" 2>/dev/null || return 0
  log "stopping $name (pid $pid)"
  kill -TERM "$pid" 2>/dev/null || true
  for _ in $(seq 1 60); do
    kill -0 "$pid" 2>/dev/null || return 0
    sleep 0.25
  done
  kill -KILL "$pid" 2>/dev/null || true
}

cleanup() {
  local code=$?
  trap - EXIT INT TERM
  if (( ${#PIDS[@]} > 0 )); then
    for spec in "${PIDS[@]}"; do
      stop_pid "${spec%%:*}" "${spec#*:}"
    done
  fi
  if (( code != 0 )); then
    printf '\033[1;31m[e2e] run failed -- logs are in %s\033[0m\n' "$LOGDIR" >&2
  fi
  if [[ $KEEP_ARTIFACTS != 1 ]]; then
    if [[ -x "$WORKDIR/harness" ]]; then
      local admin_dsn="${MYSQL_USER:-}:${MYSQL_PASSWORD:-}@tcp(${MYSQL_HOST:-127.0.0.1:13306})/"
      "$WORKDIR/harness" redis-clean --addr "${REDIS_ADDR:-127.0.0.1:16379}" \
        --prefix "$REDIS_PREFIX" >/dev/null 2>&1 || true
      "$WORKDIR/harness" s3-clean --endpoint "${S3_ENDPOINT:-127.0.0.1:19090}" \
        --access "${S3_ACCESS_KEY:-golog}" --secret "${S3_SECRET_KEY:-gologsecret}" \
        --region "${S3_REGION:-us-east-1}" --bucket "$S3_BUCKET" >/dev/null 2>&1 || true
      "$WORKDIR/harness" db-drop --admin-dsn "$admin_dsn" --name "$DB_NAME" >/dev/null 2>&1 || true
    fi
    if (( code == 0 )); then
      rm -rf "$WORKDIR"
    else
      printf '[e2e] logs kept in %s\n' "$LOGDIR" >&2
    fi
  else
    printf '[e2e] KEEP_ARTIFACTS=1: logs and infrastructure kept (%s)\n' "$LOGDIR" >&2
  fi
  exit "$code"
}
trap cleanup EXIT INT TERM

# ---------------------------------------------------------------------------
# 0. shared dev infrastructure
# ---------------------------------------------------------------------------
[[ -f "$REPO_ROOT/deploy/test.env" ]] || die "deploy/test.env is missing"
# shellcheck disable=SC1091
source "$REPO_ROOT/deploy/test.env"
: "${GOLOG_TEST_MYSQL_HOST:?source deploy/test.env}"
: "${GOLOG_TEST_MYSQL_USER:?}"
: "${GOLOG_TEST_MYSQL_PASSWORD:?}"
: "${GOLOG_TEST_REDIS_ADDR:?}"
: "${GOLOG_TEST_S3_ENDPOINT:?}"

MYSQL_HOST=$GOLOG_TEST_MYSQL_HOST
MYSQL_USER=$GOLOG_TEST_MYSQL_USER
MYSQL_PASSWORD=$GOLOG_TEST_MYSQL_PASSWORD
REDIS_ADDR=$GOLOG_TEST_REDIS_ADDR
S3_ENDPOINT=$GOLOG_TEST_S3_ENDPOINT
S3_ACCESS_KEY=${GOLOG_TEST_S3_ACCESS_KEY:-golog}
S3_SECRET_KEY=${GOLOG_TEST_S3_SECRET_KEY:-gologsecret}
S3_REGION=${GOLOG_TEST_S3_REGION:-us-east-1}
ADMIN_DSN="${MYSQL_USER}:${MYSQL_PASSWORD}@tcp(${MYSQL_HOST})/"
APP_DSN="${MYSQL_USER}:${MYSQL_PASSWORD}@tcp(${MYSQL_HOST})/${DB_NAME}?parseTime=false"

[[ -x "$JDK17/bin/java" ]] || die "JDK 17 not found at $JDK17"
[[ -x "$JDK8/bin/java" ]] || die "JDK 8 not found at $JDK8 (the legacy example needs it)"

# ---------------------------------------------------------------------------
# 1. build everything
# ---------------------------------------------------------------------------
log "building the infrastructure helper"
( cd "$REPO_ROOT/scripts/e2e/harness" && go build -trimpath -o "$WORKDIR/harness" . )

log "building golog-server (make build-server)"
make -C "$REPO_ROOT" build-server >"$LOGDIR/make-build-server.log" 2>&1 \
  || { tail -20 "$LOGDIR/make-build-server.log" >&2; die "server build failed"; }

log "building examples/go-inventory"
( cd "$REPO_ROOT/examples/go-inventory" && go build -trimpath -o "$WORKDIR/go-inventory" . ) \
  || die "go-inventory build failed"

log "building the Java examples"
SDK_REPO="$HOME/.m2/repository/io/github/wyeye"
if [[ $GOLOG_E2E_SDK_INSTALL == 1 ]] \
   || [[ ! -f "$SDK_REPO/golog-spring-boot3-starter/0.1.0-SNAPSHOT/golog-spring-boot3-starter-0.1.0-SNAPSHOT.jar" ]] \
   || [[ ! -f "$SDK_REPO/golog-spring-boot2-starter/0.1.0-SNAPSHOT/golog-spring-boot2-starter-0.1.0-SNAPSHOT.jar" ]]; then
  log "installing sdk/java into the local Maven repository (mvn install)"
  ( cd "$REPO_ROOT/sdk/java" && JAVA_HOME=$JDK17 mvn -B -q install -DskipTests ) \
    >"$LOGDIR/mvn-sdk-install.log" 2>&1 \
    || { tail -30 "$LOGDIR/mvn-sdk-install.log" >&2; die "sdk/java install failed"; }
fi
for module in java-gateway java-legacy; do
  log "building examples/$module (mvn package)"
  ( cd "$REPO_ROOT/examples/$module" && JAVA_HOME=$JDK17 mvn -B -q -DskipTests package ) \
    >"$LOGDIR/mvn-$module.log" 2>&1 \
    || { tail -30 "$LOGDIR/mvn-$module.log" >&2; die "$module build failed"; }
done
GATEWAY_JAR=$(ls "$REPO_ROOT"/examples/java-gateway/target/java-gateway-*.jar | head -1)
LEGACY_JAR=$(ls "$REPO_ROOT"/examples/java-legacy/target/java-legacy-*.jar | head -1)

log "resolving the Python interpreter of the examples"
if [[ -n "${PYTHON:-}" ]]; then
  PY=$PYTHON
elif [[ -x "$REPO_ROOT/sdk/python/.venv/bin/python" ]] \
     && "$REPO_ROOT/sdk/python/.venv/bin/python" -c 'import flask, golog' >/dev/null 2>&1; then
  PY="$REPO_ROOT/sdk/python/.venv/bin/python"
else
  VENV="$REPO_ROOT/examples/py-pricing/.venv"
  if [[ ! -x "$VENV/bin/python" ]]; then
    log "creating $VENV and installing the SDK with the flask extra"
    python3 -m venv "$VENV"
    "$VENV/bin/pip" install -q -e "$REPO_ROOT/sdk/python[flask]" \
      || die "pip install of the Python SDK failed"
  fi
  "$VENV/bin/python" -c 'import flask, golog' >/dev/null 2>&1 \
    || "$VENV/bin/pip" install -q -e "$REPO_ROOT/sdk/python[flask]" \
    || die "the Python venv lacks flask/golog"
  PY="$VENV/bin/python"
fi
"$PY" -c 'import flask, golog' >/dev/null 2>&1 || die "PYTHON=$PY cannot import flask and golog"

# ---------------------------------------------------------------------------
# 2. isolated infrastructure + server
# ---------------------------------------------------------------------------
log "re-creating the MySQL database $DB_NAME"
"$WORKDIR/harness" db-drop --admin-dsn "$ADMIN_DSN" --name "$DB_NAME" >/dev/null \
  || die "cannot reach MySQL at $MYSQL_HOST (is deploy/docker-compose.yml up?)"
"$WORKDIR/harness" db-create --admin-dsn "$ADMIN_DSN" --name "$DB_NAME" >/dev/null \
  || die "cannot create $DB_NAME"
"$WORKDIR/harness" redis-clean --addr "$REDIS_ADDR" --prefix "$REDIS_PREFIX" >/dev/null || true
"$WORKDIR/harness" s3-clean --endpoint "$S3_ENDPOINT" --access "$S3_ACCESS_KEY" \
  --secret "$S3_SECRET_KEY" --region "$S3_REGION" --bucket "$S3_BUCKET" >/dev/null || true

SERVER_PORT=$(free_port)
BASE_URL="http://127.0.0.1:$SERVER_PORT"

# The development configuration of the repository is the base; everything that
# must be isolated per run is overridden through GOLOG_* environment variables
# (docs/operations.md §2.1).
cp "$REPO_ROOT/deploy/golog.example.yaml" "$WORKDIR/golog.yaml"

log "starting golog-server on $BASE_URL (roles=all, --auto-migrate)"
env \
  GOLOG_MYSQL_DSN="$APP_DSN" \
  GOLOG_REDIS_ADDRS="$REDIS_ADDR" \
  GOLOG_REDIS_PREFIX="$REDIS_PREFIX" \
  GOLOG_S3_ENDPOINT="$S3_ENDPOINT" \
  GOLOG_S3_ACCESS_KEY="$S3_ACCESS_KEY" \
  GOLOG_S3_SECRET_KEY="$S3_SECRET_KEY" \
  GOLOG_S3_BUCKET="$S3_BUCKET" \
  GOLOG_S3_REGION="$S3_REGION" \
  GOLOG_CONSOLE_TOKENS="$CONSOLE_TOKEN" \
  GOLOG_HTTP_LISTEN="127.0.0.1:$SERVER_PORT" \
  GOLOG_NODE_ID="t15-e2e-$$" \
  GOLOG_LOG_LEVEL=info \
  "$REPO_ROOT/bin/golog-server" --config "$WORKDIR/golog.yaml" --roles all --auto-migrate \
  >"$LOGDIR/server.log" 2>&1 &
SERVER_PID=$!
PIDS+=("$SERVER_PID:golog-server")
wait_http "$BASE_URL/readyz" 90 "golog-server" \
  || { tail -40 "$LOGDIR/server.log" >&2; die "golog-server did not become ready"; }

# ---------------------------------------------------------------------------
# 3. application + API key through the admin API
# ---------------------------------------------------------------------------
API_KEY_FILE="$WORKDIR/api-key"
log "creating the application and the ingest key (admin API)"
python3 "$REPO_ROOT/scripts/e2e/check.py" \
  --admin-only \
  --base-url "$BASE_URL" --token "$CONSOLE_TOKEN" --key-file "$API_KEY_FILE" \
  >"$LOGDIR/admin.log" 2>&1 || { cat "$LOGDIR/admin.log" >&2; die "admin API failed"; }
API_KEY=$(cat "$API_KEY_FILE")
[[ ${#API_KEY} -gt 10 ]] || die "the admin API did not return a key"

# ---------------------------------------------------------------------------
# 4. start the example services
# ---------------------------------------------------------------------------
PY_PORT=$(free_port); GO_PORT=$(free_port); GW_PORT=$(free_port); LEG_PORT=$(free_port)
PY_BASE="http://127.0.0.1:$PY_PORT"
GO_BASE="http://127.0.0.1:$GO_PORT"
GW_BASE="http://127.0.0.1:$GW_PORT"
LEG_BASE="http://127.0.0.1:$LEG_PORT"

COMMON_ENV=(
  "GOLOG_ENDPOINT=$BASE_URL"
  "GOLOG_API_KEY=$API_KEY"
  "GOLOG_ENV=dev"
)

log "starting py-pricing on $PY_BASE"
env "${COMMON_ENV[@]}" "PRICING_ADDR=127.0.0.1:$PY_PORT" "GOLOG_SERVICE=py-pricing" \
  "$PY" "$REPO_ROOT/examples/py-pricing/app.py" >"$LOGDIR/py-pricing.log" 2>&1 &
PY_PID=$!
PIDS+=("$PY_PID:py-pricing")
wait_http "$PY_BASE/healthz" 30 "py-pricing" \
  || { tail -30 "$LOGDIR/py-pricing.log" >&2; die "py-pricing did not start"; }

log "starting go-inventory on $GO_BASE"
env "${COMMON_ENV[@]}" "INVENTORY_ADDR=127.0.0.1:$GO_PORT" "PRICING_URL=$PY_BASE" \
  "GOLOG_SERVICE=go-inventory" \
  "$WORKDIR/go-inventory" >"$LOGDIR/go-inventory.log" 2>&1 &
GO_PID=$!
PIDS+=("$GO_PID:go-inventory")
wait_http "$GO_BASE/healthz" 30 "go-inventory" \
  || { tail -30 "$LOGDIR/go-inventory.log" >&2; die "go-inventory did not start"; }

log "starting java-gateway (Spring Boot 3.2 / JDK 17) on $GW_BASE"
env "${COMMON_ENV[@]}" "SERVER_PORT=$GW_PORT" "INVENTORY_URL=$GO_BASE" \
  "$JDK17/bin/java" -jar "$GATEWAY_JAR" >"$LOGDIR/java-gateway.log" 2>&1 &
GW_PID=$!
PIDS+=("$GW_PID:java-gateway")
wait_http "$GW_BASE/healthz" 90 "java-gateway" \
  || { tail -40 "$LOGDIR/java-gateway.log" >&2; die "java-gateway did not start"; }

log "starting java-legacy (Spring Boot 2.7 / JDK 8) on $LEG_BASE"
env "${COMMON_ENV[@]}" "SERVER_PORT=$LEG_PORT" "GATEWAY_URL=$GW_BASE" \
  "$JDK8/bin/java" -jar "$LEGACY_JAR" >"$LOGDIR/java-legacy.log" 2>&1 &
LEG_PID=$!
PIDS+=("$LEG_PID:java-legacy")
wait_http "$LEG_BASE/healthz" 90 "java-legacy" \
  || { tail -40 "$LOGDIR/java-legacy.log" >&2; die "java-legacy did not start"; }

# ---------------------------------------------------------------------------
# 5. assertions through the query API
# ---------------------------------------------------------------------------
log "running the assertions"
set +e
python3 "$REPO_ROOT/scripts/e2e/check.py" \
  --base-url "$BASE_URL" --token "$CONSOLE_TOKEN" \
  --gateway-url "$GW_BASE" --legacy-url "$LEG_BASE" \
  --inventory-url "$GO_BASE" --pricing-url "$PY_BASE" \
  --key-file "$API_KEY_FILE" 2>&1 | tee "$LOGDIR/checks.txt"
CHECK_STATUS=${PIPESTATUS[0]}
set -e

ELAPSED=$(( $(date +%s) - RUN_STARTED ))
if (( CHECK_STATUS != 0 )); then
  printf '\033[1;31m[e2e] FAILED after %ds -- see %s\033[0m\n' "$ELAPSED" "$LOGDIR" >&2
  EXIT_STATUS=1
else
  printf '\033[1;32m[e2e] PASSED in %ds\033[0m\n' "$ELAPSED"
fi

# ---------------------------------------------------------------------------
# 6. shut down (cleanup() removes the database, Redis keys and bucket)
# ---------------------------------------------------------------------------
for spec in "${PIDS[@]}"; do
  stop_pid "${spec%%:*}" "${spec#*:}"
done
PIDS=()
log "done"
exit "$EXIT_STATUS"
