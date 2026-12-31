#!/usr/bin/env bash
# Drive C0–C6 write + query soaks. Does not shorten a 30-minute duration.
# Resume skips a config whose 30-minute write and query artifacts are complete.
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$SCRIPT_DIR"

ENV_FILE="${ENV_FILE:-loadtest.env}"
if [ ! -f "$ENV_FILE" ]; then
  ENV_FILE="loadtest.env.example"
fi

COMPOSE=(docker compose --env-file "$ENV_FILE" -f docker-compose.yml -f docker-compose.query-scale.yml)
REPLICAS="${REST_QUERY_REPLICAS:-3}"
CONFIGS="${MATRIX_CONFIGS:-c0 c1 c2 c3 c4 c5 c6}"
WRITE_DURATION="${LOAD_TEST_DURATION:-30m}"
QUERY_DURATION="${QUERY_TEST_DURATION:-$WRITE_DURATION}"
CUSTOMERS="${SIMULATED_CUSTOMERS:-1000000}"
TARGET_RATE="${TARGET_RATE_ROWS_PER_SEC:-1111}"
REVISION_RATE="${REVISION_RATE:-0.01}"
QUERY_CONCURRENCY="${QUERY_CONCURRENCY:-8}"
SKIP_BUILD="${SKIP_BUILD:-0}"
SMOKE="${SMOKE:-0}"
MATRIX_RESUME="${MATRIX_RESUME:-1}"
FILER_URL="${FILER_URL:-http://127.0.0.1:8888}"

if [ "$SMOKE" = "1" ]; then
  CONFIGS="${MATRIX_CONFIGS:-c0}"
  WRITE_DURATION="${LOAD_TEST_DURATION:-1m}"
  QUERY_DURATION="${QUERY_TEST_DURATION:-1m}"
  CUSTOMERS="${SIMULATED_CUSTOMERS:-10000}"
  MATRIX_RESUME=0
fi

REPORTS_HOST="${LOADTEST_REPORTS_DIR:-$SCRIPT_DIR/matrix-reports}"
mkdir -p "$REPORTS_HOST/matrix"
export LOADTEST_REPORTS_DIR="$REPORTS_HOST"

LOCK_FILE="$REPORTS_HOST/matrix/run-matrix.lock"
STATUS_FILE="$REPORTS_HOST/matrix/status.json"
LOG_FILE="$REPORTS_HOST/matrix/run-matrix.log"

exec 9>"$LOCK_FILE"
if ! flock -n 9; then
  echo "Another run-matrix.sh holds $LOCK_FILE; refusing to start a second matrix." >&2
  exit 1
fi

# Keep a durable log even if the parent terminal or agent disconnects.
exec > >(tee -a "$LOG_FILE") 2>&1

MATRIX_PY=(python3 "$SCRIPT_DIR/runner/matrix.py")

write_status() {
  local cfg="$1"
  local phase="$2"
  "${MATRIX_PY[@]}" write-status "$STATUS_FILE" "$cfg" "$phase"
}

compose_down() {
  "${COMPOSE[@]}" down -v --remove-orphans || true
}

wait_http() {
  local url="$1"
  local n=0
  until curl -fsS "$url" >/dev/null 2>&1; do
    n=$((n + 1))
    if [ "$n" -gt 90 ]; then
      echo "Timed out waiting for $url" >&2
      return 1
    fi
    sleep 2
  done
}

stack_healthy() {
  curl -fsS "http://127.0.0.1:${REST_PORT:-18088}/health" >/dev/null 2>&1
}

start_stack() {
  local cfg="$1"
  export LOADTEST_YAML_PATH="./config/matrix/${cfg}.yaml"
  export LOADTEST_CONFIG_ID="$cfg"
  local build_flag=(--build)
  if [ "$SKIP_BUILD" = "1" ]; then
    build_flag=()
  fi
  "${COMPOSE[@]}" up -d "${build_flag[@]}" --scale "iceberg-rest-query=${REPLICAS}" --scale load-test-runner=0
  wait_http "http://127.0.0.1:${REST_PORT:-18088}/health"
}

latest_write_run() {
  local cfg="$1"
  "${MATRIX_PY[@]}" latest-write-run "$REPORTS_HOST/matrix/${cfg}-write" "$CUSTOMERS" "$WRITE_DURATION"
}

write_complete() {
  local cfg="$1"
  [ -n "$(latest_write_run "$cfg")" ]
}

layout_complete() {
  local cfg="$1"
  local layout="$REPORTS_HOST/matrix/${cfg}-write/layout.json"
  local ended
  ended="$("${MATRIX_PY[@]}" write-ended-at "$REPORTS_HOST/matrix/${cfg}-write" "$CUSTOMERS" "$WRITE_DURATION")"
  [ -n "$ended" ] && "${MATRIX_PY[@]}" layout-post-write "$layout" "$ended"
}

write_ended_recently() {
  local cfg="$1"
  local ended delay
  ended="$("${MATRIX_PY[@]}" write-ended-at "$REPORTS_HOST/matrix/${cfg}-write" "$CUSTOMERS" "$WRITE_DURATION")"
  [ -n "$ended" ] || return 1
  delay="$(python3 -c 'import datetime,sys
ended=datetime.datetime.fromisoformat(sys.argv[1].replace("Z","+00:00"))
print(int(datetime.datetime.now(datetime.timezone.utc).timestamp()-ended.timestamp()))' "$ended")"
  [ "$delay" -ge 0 ] && [ "$delay" -le 900 ]
}

query_complete() {
  local cfg="$1"
  "${MATRIX_PY[@]}" query-complete "$REPORTS_HOST/matrix/${cfg}-query/query_report.json"
}

config_complete() {
  local cfg="$1"
  write_complete "$cfg" && layout_complete "$cfg" && query_complete "$cfg"
}

live_table_matches() {
  local cfg="$1"
  "${MATRIX_PY[@]}" live-table-matches "$cfg" "$SCRIPT_DIR/config/matrix/${cfg}.yaml"
}

run_write() {
  local cfg="$1"
  local reports="/reports/matrix/${cfg}-write"
  mkdir -p "$REPORTS_HOST/matrix/${cfg}-write"
  write_status "$cfg" "write"
  "${COMPOSE[@]}" run --rm --no-deps -T \
    -e REST_SERVER_URL=http://nginx:8080 \
    -e MAINT_SERVER_URL=http://iceberg-rest-maint:8080 \
    -e LOAD_TEST_DURATION="$WRITE_DURATION" \
    -e SIMULATED_CUSTOMERS="$CUSTOMERS" \
    -e TARGET_RATE_ROWS_PER_SEC="$TARGET_RATE" \
    -e REVISION_RATE="$REVISION_RATE" \
    -e LOADTEST_CONFIG_ID="$cfg" \
    -e REPORTS_DIR="$reports" \
    load-test-runner main.py
}

run_layout() {
  local cfg="$1"
  local reports="/reports/matrix/${cfg}-write"
  write_status "$cfg" "layout"
  "${COMPOSE[@]}" run --rm --no-deps -T \
    -e REPORTS_DIR="$reports" \
    -e LOADTEST_CONFIG_ID="$cfg" \
    load-test-runner layout.py
  dump_sidecars "$cfg"
}

dump_sidecars() {
  local cfg="$1"
  local outdir="$REPORTS_HOST/matrix/${cfg}-write"
  local out="$outdir/sidecars.txt"
  # SeaweedFS stores objects in volume .dat files, so a container `find /data`
  # never sees `.sidecar` names. Walk the filer HTTP API instead.
  if "${MATRIX_PY[@]}" dump-sidecars "$FILER_URL" "$outdir/s3-listing.txt" "$out"; then
    wc -l "$out" || true
  else
    echo "filer listing failed" > "$out"
    return 1
  fi
}

run_query() {
  local cfg="$1"
  local reports="/reports/matrix/${cfg}-query"
  mkdir -p "$REPORTS_HOST/matrix/${cfg}-query"
  write_status "$cfg" "query"
  "${COMPOSE[@]}" run --rm --no-deps -T \
    -e REST_SERVER_URL=http://nginx:8080 \
    -e LOAD_TEST_DURATION="$QUERY_DURATION" \
    -e QUERY_CONCURRENCY="$QUERY_CONCURRENCY" \
    -e LOADTEST_CONFIG_ID="$cfg" \
    -e REPORTS_DIR="$reports" \
    -e QUERY_METRICS_URLS="http://iceberg-rest-query:8080" \
    load-test-runner query_main.py
  dump_replica_metrics "$cfg"
}

dump_replica_metrics() {
  local cfg="$1"
  local outdir="$REPORTS_HOST/matrix/${cfg}-query"
  local i=0
  for cid in $("${COMPOSE[@]}" ps -q iceberg-rest-query); do
    i=$((i + 1))
    docker exec "$cid" curl -fsS -H "Authorization: Bearer ${ADMIN_TOKEN:-admin-token-loadtest-999}" \
      http://127.0.0.1:8080/metrics > "${outdir}/prometheus_query_replica_${i}.txt" || true
  done
}

if [ "${MATRIX_DOWN_ONLY:-0}" = "1" ]; then
  compose_down
  exit 0
fi

echo "Matrix configs: $CONFIGS"
echo "Write duration=$WRITE_DURATION query duration=$QUERY_DURATION customers=$CUSTOMERS target_rate=$TARGET_RATE"
echo "Smoke=$SMOKE skip_build=$SKIP_BUILD resume=$MATRIX_RESUME"
echo "Reports: $REPORTS_HOST/matrix log=$LOG_FILE"

first=1
built=0
for cfg in $CONFIGS; do
  echo "======== $cfg ========"
  export LOADTEST_YAML_PATH="./config/matrix/${cfg}.yaml"
  export LOADTEST_CONFIG_ID="$cfg"

  if [ "$MATRIX_RESUME" = "1" ] && config_complete "$cfg"; then
    echo "Skipping $cfg: write, layout, and query artifacts are complete."
    write_status "$cfg" "skipped-complete"
    continue
  fi

  reuse_stack=0
  if [ "$MATRIX_RESUME" = "1" ] && write_complete "$cfg" && stack_healthy && live_table_matches "$cfg"; then
    echo "Resuming $cfg on the live warehouse: write soak already passed."
    reuse_stack=1
  fi

  if [ "$reuse_stack" = "0" ]; then
    compose_down
    if [ "$built" = "0" ] && [ "$first" = "1" ]; then
      start_stack "$cfg"
      SKIP_BUILD=1
      built=1
    else
      SKIP_BUILD=1
      start_stack "$cfg"
    fi
    first=0
    run_write "$cfg"
  else
    first=0
    SKIP_BUILD=1
  fi

  if layout_complete "$cfg"; then
    echo "Keeping post-write layout dump for $cfg."
  elif [ "$reuse_stack" = "0" ] || write_ended_recently "$cfg"; then
    run_layout "$cfg"
  else
    echo "Refusing a hours-later layout dump as the post-write layout for $cfg."
    printf '%s\n' "{\"config_id\":\"$cfg\",\"refused\":true,\"reason\":\"layout dump would not be immediately after write\"}" \
      > "$REPORTS_HOST/matrix/${cfg}-write/layout-refused.json"
  fi

  if [ "$MATRIX_RESUME" != "1" ] || ! query_complete "$cfg"; then
    run_query "$cfg"
  else
    echo "Keeping existing query soak for $cfg."
  fi

  write_status "$cfg" "complete"
done

compose_down
write_status "matrix" "finished"
echo "Matrix finished. Reports under $REPORTS_HOST/matrix/"
