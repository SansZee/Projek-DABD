#!/usr/bin/env bash
# Bootstrap buckets, users, and least-privilege policies using the MinIO root account.
set -euo pipefail
cd "$(dirname "$0")/.."

docker compose exec -T minio sh -c '
  set -eu
  : "${MINIO_WORKER_SECRET_KEY:?set MINIO_WORKER_SECRET_KEY in root .env}"
  : "${MLFLOW_S3_SECRET_KEY:?set MLFLOW_S3_SECRET_KEY in root .env}"
  : "${MINIO_SPARK_SECRET_KEY:?set MINIO_SPARK_SECRET_KEY in root .env}"
  : "${MINIO_MONITOR_SECRET_KEY:?set MINIO_MONITOR_SECRET_KEY in root .env}"
  check_secret_length() {
    if [ "${#2}" -lt 8 ]; then
      echo "$1 secret must be at least 8 characters" >&2
      exit 1
    fi
  }
  check_secret_length MINIO_WORKER "$MINIO_WORKER_SECRET_KEY"
  check_secret_length MLFLOW_S3 "$MLFLOW_S3_SECRET_KEY"
  check_secret_length MINIO_SPARK "$MINIO_SPARK_SECRET_KEY"
  check_secret_length MINIO_MONITOR "$MINIO_MONITOR_SECRET_KEY"
  mc alias set local http://localhost:9000 "$MINIO_ROOT_USER" "$MINIO_ROOT_PASSWORD" >/dev/null
  mc mb --ignore-existing local/traffic
  mc mb --ignore-existing local/mlflow
  mc mb --ignore-existing local/traffic-backup
  mc mb --ignore-existing local/traffic-restore
  mc admin policy create local svc_prefect /policies/prefect.json
  mc admin policy create local svc_mlflow /policies/mlflow.json
  mc admin policy create local svc_spark /policies/spark.json
  if ! mc admin policy info local svc_monitor_checkpoint >/dev/null 2>&1; then
    mc admin policy create local svc_monitor_checkpoint /policies/monitor-checkpoints.json
  fi
  mc admin user add local "$MINIO_WORKER_ACCESS_KEY" "$MINIO_WORKER_SECRET_KEY"
  mc admin user add local "$MLFLOW_S3_ACCESS_KEY" "$MLFLOW_S3_SECRET_KEY"
  mc admin user add local "$MINIO_SPARK_ACCESS_KEY" "$MINIO_SPARK_SECRET_KEY"
  if ! mc admin user info local "$MINIO_MONITOR_ACCESS_KEY" >/dev/null 2>&1; then
    mc admin user add local "$MINIO_MONITOR_ACCESS_KEY" "$MINIO_MONITOR_SECRET_KEY"
  fi
  mc admin policy attach local svc_prefect --user "$MINIO_WORKER_ACCESS_KEY"
  mc admin policy attach local svc_mlflow --user "$MLFLOW_S3_ACCESS_KEY"
  mc admin policy attach local svc_spark --user "$MINIO_SPARK_ACCESS_KEY"
  mc admin policy attach local svc_monitor_checkpoint --user "$MINIO_MONITOR_ACCESS_KEY"
  mc ls local
'
