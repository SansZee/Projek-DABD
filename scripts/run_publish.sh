#!/usr/bin/env bash
# Publish Gold Delta -> Postgres mart (idempotent upsert).
set -euo pipefail
cd "$(dirname "$0")/.."
exec docker compose run --rm spark platform/spark/publish_marts.py "$@"
