#!/usr/bin/env bash
# Buat schema MLflow di database PostgreSQL `traffic` (selaras dengan D1). Idempoten.
set -euo pipefail
cd "$(dirname "$0")/.."

DB_NAME="${MLFLOW_DB_NAME:-${POSTGRES_DB:-traffic}}"
SCHEMA_NAME="${MLFLOW_DB_SCHEMA:-mlflow}"

docker compose exec -T -e DB_NAME="$DB_NAME" -e SCHEMA_NAME="$SCHEMA_NAME" postgres sh -c '
  psql -U "$POSTGRES_USER" -d "$DB_NAME" -v ON_ERROR_STOP=1 \
    -c "CREATE SCHEMA IF NOT EXISTS \"$SCHEMA_NAME\";"
  echo "Schema $SCHEMA_NAME di DB $DB_NAME siap."
'
