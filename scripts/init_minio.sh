#!/usr/bin/env bash
# Buat bucket MinIO yang dipakai Bronze/Silver/Gold. Idempoten.
set -euo pipefail
cd "$(dirname "$0")/.."

docker compose exec -T minio sh -c '
  mc alias set local http://localhost:9000 "$MINIO_ROOT_USER" "$MINIO_ROOT_PASSWORD" >/dev/null
  mc mb --ignore-existing local/traffic
  mc ls local
'
