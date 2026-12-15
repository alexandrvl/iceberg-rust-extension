#!/usr/bin/env bash
# Postgres wire soak. Does not start the REST stack. Own compose project and host ports.
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$SCRIPT_DIR"

ENV_FILE=""
PASS=()
for arg in "$@"; do
    case "$arg" in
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
ENV_FILE="${ENV_FILE:-pg.env}"

if [ ! -f "$ENV_FILE" ]; then
    echo "Warning: Env file '$ENV_FILE' not found. Using pg.env.example."
    ENV_FILE="pg.env.example"
fi

echo "Postgres wire load test (iceberg-pg-server only; REST soak is not started)."
echo "Config: $ENV_FILE"
echo "Teardown: docker compose --env-file ${ENV_FILE} -f docker-compose.pg.yml down -v"

cmd=(docker compose --env-file "$ENV_FILE" -f docker-compose.pg.yml up --build)
if [ ${#PASS[@]} -gt 0 ]; then
    cmd+=("${PASS[@]}")
fi
"${cmd[@]}"
