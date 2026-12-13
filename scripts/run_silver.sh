#!/usr/bin/env bash
# Bronze -> Silver + DLQ. Contoh: scripts/run_silver.sh --once
set -euo pipefail
cd "$(dirname "$0")/.."
exec docker compose run --rm --name traffic-spark-silver spark platform/spark/silver_stream.py "$@"
