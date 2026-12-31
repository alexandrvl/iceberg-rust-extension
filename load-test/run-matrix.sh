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

write_status() {
  local cfg="$1"
  local phase="$2"
  python3 - "$STATUS_FILE" "$cfg" "$phase" <<'PY'
import json, sys, datetime
path, cfg, phase = sys.argv[1], sys.argv[2], sys.argv[3]
payload = {
    "updated_at": datetime.datetime.now(datetime.timezone.utc).isoformat(),
    "config": cfg,
    "phase": phase,
}
with open(path, "w", encoding="utf-8") as fh:
    json.dump(payload, fh, indent=2)
    fh.write("\n")
PY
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
  python3 - "$REPORTS_HOST/matrix/${cfg}-write" "$CUSTOMERS" "$WRITE_DURATION" <<'PY'
import json, os, sys
root, customers, duration = sys.argv[1], int(sys.argv[2]), sys.argv[3]
best = None
if os.path.isdir(root):
    for name in os.listdir(root):
        path = os.path.join(root, name, "run.json")
        if not os.path.isfile(path):
            continue
        try:
            data = json.load(open(path, encoding="utf-8"))
        except Exception:
            continue
        cfg = data.get("config") or {}
        if data.get("verdict") != "PASSED":
            continue
        if int(cfg.get("simulated_customers") or 0) != customers:
            continue
        if str(cfg.get("duration_str") or "") != duration:
            continue
        ended = data.get("ended_at") or ""
        if best is None or ended > best[0]:
            best = (ended, path)
print(best[1] if best else "")
PY
}

write_complete() {
  local cfg="$1"
  [ -n "$(latest_write_run "$cfg")" ]
}

layout_complete() {
  local cfg="$1"
  [ -f "$REPORTS_HOST/matrix/${cfg}-write/layout.json" ]
}

query_complete() {
  local cfg="$1"
  python3 - "$REPORTS_HOST/matrix/${cfg}-query/query_report.json" <<'PY'
import json, os, sys
path = sys.argv[1]
if not os.path.isfile(path):
    raise SystemExit(1)
data = json.load(open(path, encoding="utf-8"))
ok = (
    float(data.get("duration_sec") or 0) >= 1700
    and int(data.get("fail") or 0) == 0
    and bool((data.get("cross_validation") or {}).get("pass"))
)
raise SystemExit(0 if ok else 1)
PY
}

config_complete() {
  local cfg="$1"
  write_complete "$cfg" && layout_complete "$cfg" && query_complete "$cfg"
}

live_table_matches() {
  local cfg="$1"
  python3 - "$cfg" "$SCRIPT_DIR/config/matrix/${cfg}.yaml" <<'PY'
import json, sys, urllib.request, yaml
cfg, yaml_path = sys.argv[1], sys.argv[2]
spec = yaml.safe_load(open(yaml_path, encoding="utf-8"))
want_indexes = {idx["name"] for idx in spec.get("indexes") or []}
want_props = {k: str(v) for k, v in ((spec.get("table") or {}).get("properties") or {}).items() if str(k).startswith("ext.sidecar.")}
url = "http://127.0.0.1:18088/v1/tables/metering/meter_readings/properties"
req = urllib.request.Request(url, headers={"Authorization": "Bearer admin-token-loadtest-999"})
try:
    with urllib.request.urlopen(req, timeout=10) as resp:
        payload = json.load(resp)
except Exception as exc:
    print(f"live table probe failed: {exc}", file=sys.stderr)
    raise SystemExit(1)
props = payload.get("properties") or payload
got_indexes = {k.split(".", 2)[-1] for k in props if str(k).startswith("ext.index.")}
got_props = {k: str(props[k]) for k in props if str(k).startswith("ext.sidecar.")}
if got_indexes != want_indexes:
    print(f"index mismatch live={sorted(got_indexes)} want={sorted(want_indexes)}", file=sys.stderr)
    raise SystemExit(1)
for key, value in want_props.items():
    if got_props.get(key) != value:
        print(f"sidecar mismatch {key}: live={got_props.get(key)} want={value}", file=sys.stderr)
        raise SystemExit(1)
for key in ("ext.sidecar.index-data", "ext.sidecar.xray", "ext.sidecar.statistics"):
    if key not in want_props and got_props.get(key) in ("true", "True", "1"):
        print(f"unexpected live sidecar {key}={got_props.get(key)}", file=sys.stderr)
        raise SystemExit(1)
print(f"live table matches {cfg}")
PY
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
  if python3 - "$FILER_URL" "$outdir/s3-listing.txt" "$out" <<'PY'
import json, sys, urllib.request
filer, listing_path, sidecar_path = sys.argv[1], sys.argv[2], sys.argv[3]
paths = ["/buckets/warehouse"]
files = []
while paths:
    path = paths.pop()
    req = urllib.request.Request(filer + path + "/?limit=10000", headers={"Accept": "application/json"})
    with urllib.request.urlopen(req, timeout=60) as resp:
        payload = json.load(resp)
    for entry in payload.get("Entries") or []:
        full = entry.get("FullPath") or ""
        name = full.rsplit("/", 1)[-1]
        is_dir = bool(entry.get("IsDirectory"))
        if not is_dir and "." not in name:
            # Filer directories sometimes omit IsDirectory; probe by listing.
            try:
                probe = urllib.request.Request(filer + full + "/?limit=1", headers={"Accept": "application/json"})
                with urllib.request.urlopen(probe, timeout=30) as resp:
                    nested = json.load(resp)
                if nested.get("Entries") is not None and not name.endswith((".json", ".avro", ".parquet", ".puffin", ".sidecar")):
                    is_dir = True
            except Exception:
                is_dir = False
        if is_dir:
            paths.append(full)
        else:
            files.append(full)
files.sort()
with open(listing_path, "w", encoding="utf-8") as fh:
    fh.write("\n".join(files) + ("\n" if files else ""))
sidecars = [p for p in files if p.endswith(".sidecar")]
with open(sidecar_path, "w", encoding="utf-8") as fh:
    fh.write("\n".join(sidecars) + ("\n" if sidecars else ""))
print(f"listed {len(files)} objects, {len(sidecars)} sidecars")
PY
  then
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

  if [ "$MATRIX_RESUME" != "1" ] || ! layout_complete "$cfg"; then
    run_layout "$cfg"
  else
    echo "Keeping existing layout dump for $cfg."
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
