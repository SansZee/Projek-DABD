#!/usr/bin/env bash
# Benchmark terkontrol: produce klip 30 dtk -> Bronze -> Silver, catat throughput/p50/p95.
set -euo pipefail
cd "$(dirname "$0")/.."
mkdir -p docs/bench

offset() {
  docker compose exec -T kafka /opt/kafka/bin/kafka-get-offsets.sh \
    --bootstrap-server localhost:29092 --topic "$1" 2>/dev/null |
    awk -F: '$2 == 2 {print $3}'
}

START="$(date -u +%Y-%m-%dT%H:%M:%SZ)"
VEH_BEFORE="$(offset traffic.vehicle_seen.v1)"
VIO_BEFORE="$(offset traffic.violation.v1)"

echo "produce 30 dtk..."
PRODUCE_START=$(date +%s)
uv run python edge/pipeline.py \
  --source clips/JGJ-157-day-300s.mp4 --camera JGJ-157 \
  --bootstrap-servers localhost:9092 --duration 30 --stride 6 --imgsz 480 \
  > /tmp/opencode/bench-produce.log 2>&1
PRODUCE_SECONDS=$(( $(date +%s) - PRODUCE_START ))

VEH_AFTER="$(offset traffic.vehicle_seen.v1)"
VIO_AFTER="$(offset traffic.violation.v1)"
START_JSON="{\"traffic.vehicle_seen.v1\":{\"0\":0,\"1\":0,\"2\":${VEH_BEFORE}},\"traffic.violation.v1\":{\"0\":0,\"1\":0,\"2\":${VIO_BEFORE}}}"

echo "bronze..."
BRONZE_START=$(date +%s)
scripts/run_bronze.sh --once --starting-offsets "$START_JSON" \
  --checkpoint s3a://traffic/bench/checkpoints/bronze \
  > /tmp/opencode/bench-bronze.log 2>&1
BRONZE_SECONDS=$(( $(date +%s) - BRONZE_START ))

echo "silver..."
SILVER_START=$(date +%s)
scripts/run_silver.sh --once > /tmp/opencode/bench-silver.log 2>&1
SILVER_SECONDS=$(( $(date +%s) - SILVER_START ))

PRODUCED=$(( (VEH_AFTER - VEH_BEFORE) + (VIO_AFTER - VIO_BEFORE) ))
echo "produced=${PRODUCED} produce=${PRODUCE_SECONDS}s bronze=${BRONZE_SECONDS}s silver=${SILVER_SECONDS}s"

docker compose run --rm spark platform/spark/benchmark.py \
  --since "$START" \
  --bronze-seconds "$BRONZE_SECONDS" \
  --silver-seconds "$SILVER_SECONDS" \
  --produced "$PRODUCED" \
  > docs/bench/stream.csv 2> /tmp/opencode/bench-metrics.log
cat docs/bench/stream.csv
