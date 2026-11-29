#!/usr/bin/env bash
# Cek isi tabel Delta.
#   scripts/spark_inspect.sh --path s3a://traffic/bronze --group topic
#   scripts/spark_inspect.sh --path s3a://traffic/silver/traffic.vehicle_seen.v1 --group camera_id,vehicle_class
set -euo pipefail
cd "$(dirname "$0")/.."
exec docker compose run --rm spark platform/spark/show_table.py "$@"
