#!/usr/bin/env bash
# Buat tiga topik Kafka. Idempoten (--if-not-exists).
#
#   scripts/create_topics.sh
#   PARTITIONS=6 RETENTION_MS=2592000000 scripts/create_topics.sh
set -euo pipefail
cd "$(dirname "$0")/.."

PARTITIONS="${PARTITIONS:-3}"
RETENTION_MS="${RETENTION_MS:-604800000}"   # 7 hari
BOOTSTRAP="${KAFKA_INTERNAL:-kafka:29092}"
TOOLS=/opt/kafka/bin/kafka-topics.sh

for topic in traffic.violation.v1 traffic.vehicle_seen.v1 traffic.dlq.v1; do
  docker compose exec -T kafka "$TOOLS" \
    --bootstrap-server "$BOOTSTRAP" \
    --create --if-not-exists \
    --topic "$topic" \
    --partitions "$PARTITIONS" \
    --replication-factor 1 \
    --config retention.ms="$RETENTION_MS"
done

docker compose exec -T kafka "$TOOLS" --bootstrap-server "$BOOTSTRAP" --list
