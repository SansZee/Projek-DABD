#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."

docker compose exec -T minio sh -c '
  set -eu
  : "${MINIO_MONITOR_SECRET_KEY:?set MINIO_MONITOR_SECRET_KEY in root .env}"
  if [ "${#MINIO_MONITOR_SECRET_KEY}" -lt 8 ]; then
    echo "MINIO_MONITOR_SECRET_KEY must be at least 8 characters" >&2
    exit 1
  fi
  mc alias set local http://localhost:9000 "$MINIO_ROOT_USER" "$MINIO_ROOT_PASSWORD" >/dev/null
  if ! mc admin policy info local svc_monitor_checkpoint >/dev/null 2>&1; then
    mc admin policy create local svc_monitor_checkpoint /policies/monitor-checkpoints.json
  fi
  if ! mc admin user info local "$MINIO_MONITOR_ACCESS_KEY" >/dev/null 2>&1; then
    mc admin user add local "$MINIO_MONITOR_ACCESS_KEY" "$MINIO_MONITOR_SECRET_KEY"
  fi
  mc admin policy attach local svc_monitor_checkpoint --user "$MINIO_MONITOR_ACCESS_KEY"
  echo "Checkpoint reader account and policy are ready."
'
