#!/usr/bin/env bash
# Copy Kayla's read-only Silver dimensions into this platform's MinIO.
# Required env: KAYLA_MINIO_ENDPOINT, KAYLA_MINIO_ACCESS_KEY, KAYLA_MINIO_SECRET_KEY.
set -euo pipefail
cd "$(dirname "$0")/.."

: "${KAYLA_MINIO_ENDPOINT:?set Kayla MinIO endpoint}"
: "${KAYLA_MINIO_ACCESS_KEY:?set Kayla MinIO read-only user}"
: "${KAYLA_MINIO_SECRET_KEY:?set Kayla MinIO read-only password}"

docker compose exec -T \
  -e KAYLA_MINIO_ENDPOINT \
  -e KAYLA_MINIO_ACCESS_KEY \
  -e KAYLA_MINIO_SECRET_KEY \
  minio sh -ceu '
    mc alias set kayla "$KAYLA_MINIO_ENDPOINT" "$KAYLA_MINIO_ACCESS_KEY" "$KAYLA_MINIO_SECRET_KEY" >/dev/null
    mc alias set local http://localhost:9000 "$MINIO_SPARK_ACCESS_KEY" "$MINIO_SPARK_SECRET_KEY" >/dev/null
    for name in dim_camera dim_weather dim_calendar; do
      mc mirror --overwrite "kayla/traffic/silver/$name" "local/traffic/silver/$name"
    done
  '
