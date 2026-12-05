#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$SCRIPT_DIR"

ENV_FILE="${1:-loadtest.env}"

if [ ! -f "$ENV_FILE" ]; then
    echo "Warning: Env file '$ENV_FILE' not found. Using defaults."
    docker compose --env-file loadtest.env.example -f docker-compose.yml up --build "$@"
else
    echo "Starting smart meter load test using config from $ENV_FILE..."
    docker compose --env-file "$ENV_FILE" -f docker-compose.yml up --build "$@"
fi
