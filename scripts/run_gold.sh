#!/usr/bin/env bash
# Build/upsert Gold facts, aggregates, and camera-hourly features.
set -euo pipefail
cd "$(dirname "$0")/.."
exec docker compose run --rm spark platform/spark/build_gold.py "$@"
