#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$SCRIPT_DIR"

# Split roles (nginx + query replicas + one maintenance process) are the default.
# QUERY_SCALE=0 or --single is the one-process REST server from docker-compose.yml alone.
QUERY_SCALE="${QUERY_SCALE:-1}"
ENV_FILE=""
PASS=()
for arg in "$@"; do
    case "$arg" in
        --query-scale) QUERY_SCALE=1 ;;
        --single) QUERY_SCALE=0 ;;
        --dynamic-indexes) export DYNAMIC_INDEXES=1 ;;
        *.env)
            if [ -z "$ENV_FILE" ]; then
                ENV_FILE="$arg"
            else
                PASS+=("$arg")
            fi
            ;;
        *) PASS+=("$arg") ;;
    esac
done
ENV_FILE="${ENV_FILE:-loadtest.env}"

if [ "${DYNAMIC_INDEXES:-0}" = "1" ] && [ "$QUERY_SCALE" = "1" ]; then
    # Auto-index ticks on the writer from in-process /query history. Nginx query
    # replicas never see that ring, so this soak uses the single REST process.
    echo "Dynamic indexes: query-scale off (auto-index needs POST /query on the writer)."
    QUERY_SCALE=0
fi

FILES=(-f docker-compose.yml)
if [ "$QUERY_SCALE" = "1" ]; then
    FILES+=(-f docker-compose.query-scale.yml)
    REPLICAS="${REST_QUERY_REPLICAS:-3}"
    echo "Split roles: 1 ingest (iceberg-rest-server), 1 maintenance (iceberg-rest-maint), ${REPLICAS} query replica(s), nginx on REST_PORT."
    echo "Teardown: docker compose --env-file ${ENV_FILE} -f docker-compose.yml -f docker-compose.query-scale.yml down -v"
else
    echo "Single REST server (no nginx). Teardown: docker compose --env-file ${ENV_FILE} -f docker-compose.yml down -v"
fi

if [ ! -f "$ENV_FILE" ]; then
    echo "Warning: Env file '$ENV_FILE' not found. Using defaults."
    ENV_FILE="loadtest.env.example"
fi

echo "Starting smart meter load test using config from $ENV_FILE..."
if [ "${DYNAMIC_INDEXES:-0}" = "1" ]; then
    echo "Dynamic indexes: ON (no idx_interval_id; writer ICEBERG_AUTO_INDEX=1)."
fi
cmd=(docker compose --env-file "$ENV_FILE" "${FILES[@]}" up --build)
if [ "$QUERY_SCALE" = "1" ]; then
    cmd+=(--scale "iceberg-rest-query=${REST_QUERY_REPLICAS:-3}")
fi
if [ ${#PASS[@]} -gt 0 ]; then
    cmd+=("${PASS[@]}")
fi
"${cmd[@]}"
