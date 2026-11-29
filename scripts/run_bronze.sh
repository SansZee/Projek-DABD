#!/usr/bin/env bash
# Kafka -> Bronze Delta. Contoh: scripts/run_bronze.sh --once
set -euo pipefail
cd "$(dirname "$0")/.."
exec docker compose run --rm spark platform/spark/bronze_stream.py "$@"
