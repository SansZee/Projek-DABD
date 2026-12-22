"""Prometheus exporter for Kafka offsets recorded in the Spark Bronze checkpoint."""

from __future__ import annotations

import json
import logging
import os
import re
import time
from collections.abc import Mapping
from datetime import datetime, timezone
from typing import Any

import boto3
from botocore.client import BaseClient
from botocore.exceptions import BotoCoreError, ClientError
from confluent_kafka import Consumer, KafkaException, TopicPartition
from prometheus_client import Gauge, start_http_server

from traffic_platform.structured_logging import configure_json_logging

_logger = logging.getLogger(__name__)
_LAG = Gauge(
    "traffic_spark_checkpoint_lag_messages",
    "Kafka messages between the Spark Bronze checkpoint and broker end offset.",
    ("topic", "partition"),
)
_CHECKPOINT_AVAILABLE = Gauge(
    "traffic_spark_checkpoint_available",
    "Whether a readable Spark Bronze offset checkpoint is available.",
)
_CHECKPOINT_AGE = Gauge(
    "traffic_spark_checkpoint_age_seconds",
    "Age of the latest Spark Bronze offset checkpoint.",
)
_SCRAPE_SUCCESS = Gauge(
    "traffic_stream_lag_refresh_success",
    "Whether checkpoint and Kafka offsets were read successfully.",
)
_OFFSET_FILE = re.compile(r"^\d+$")


def parse_spark_offsets(content: str) -> dict[str, dict[int, int]]:
    lines = [line for line in content.splitlines() if line.strip()]
    if lines and lines[0].strip() == "v1":
        lines = lines[1:]
    if not lines:
        raise ValueError("Spark offset checkpoint has no JSON payload")

    # Spark 3.5 writes a metadata JSON line before the source offset JSON line.
    if len(lines) >= 2:
        try:
            meta = json.loads(lines[0])
        except json.JSONDecodeError:
            meta = None
        if isinstance(meta, Mapping) and (
            "batchTimestampMs" in meta or "batchWatermarkMs" in meta or "conf" in meta
        ):
            payload_text = lines[-1]
        else:
            payload_text = "\n".join(lines)
    else:
        payload_text = lines[0]

    payload = json.loads(payload_text)
    if not isinstance(payload, Mapping):
        raise ValueError("Spark offset checkpoint must contain a JSON object")

    offsets: dict[str, dict[int, int]] = {}
    for topic, partitions in payload.items():
        if not isinstance(topic, str) or not topic or not isinstance(partitions, Mapping):
            raise ValueError("Spark offset checkpoint has an invalid topic entry")
        topic_offsets: dict[int, int] = {}
        for partition, offset in partitions.items():
            if isinstance(offset, bool):
                raise ValueError("Spark offset checkpoint has a non-integer offset")
            try:
                partition_id = int(partition)
                next_offset = int(offset)
            except (TypeError, ValueError) as exc:
                raise ValueError("Spark offset checkpoint has a non-integer offset") from exc
            if partition_id < 0 or next_offset < 0:
                raise ValueError("Spark offset checkpoint contains a negative value")
            topic_offsets[partition_id] = next_offset
        offsets[topic] = topic_offsets
    if not any(offsets.values()):
        raise ValueError("Spark offset checkpoint contains no partition offsets")
    return offsets


def lag_messages(checkpoint_offset: int, broker_end_offset: int) -> int:
    return max(0, broker_end_offset - checkpoint_offset)


def latest_offset_object(
    s3_client: BaseClient,
    bucket: str,
    prefix: str,
) -> dict[str, Any] | None:
    paginator = s3_client.get_paginator("list_objects_v2")
    candidates = []
    for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
        candidates.extend(
            item
            for item in page.get("Contents", [])
            if _OFFSET_FILE.fullmatch(item["Key"].rsplit("/", 1)[-1])
        )
    if not candidates:
        return None
    return max(candidates, key=lambda item: int(item["Key"].rsplit("/", 1)[-1]))


def create_s3_client() -> BaseClient:
    return boto3.client(
        "s3",
        endpoint_url=os.getenv("MINIO_ENDPOINT", "http://minio:9000"),
        aws_access_key_id=os.environ["MINIO_MONITOR_ACCESS_KEY"],
        aws_secret_access_key=os.environ["MINIO_MONITOR_SECRET_KEY"],
        region_name=os.getenv("AWS_REGION", "us-east-1"),
    )


def create_kafka_consumer() -> Consumer:
    return Consumer(
        {
            "bootstrap.servers": os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092"),
            "group.id": "traffic-stream-lag-exporter",
            "enable.auto.commit": False,
            "enable.auto.offset.store": False,
        }
    )


def refresh_once(s3_client: BaseClient, consumer: Consumer) -> None:
    _CHECKPOINT_AVAILABLE.set(0)
    _LAG.clear()
    bucket = os.getenv("MINIO_BUCKET", "traffic")
    prefix = os.getenv("SPARK_CHECKPOINT_PREFIX", "checkpoints/bronze/offsets/")
    checkpoint = latest_offset_object(s3_client, bucket, prefix)
    if checkpoint is None:
        _CHECKPOINT_AGE.set(0)
        _SCRAPE_SUCCESS.set(1)
        return

    response = s3_client.get_object(Bucket=bucket, Key=checkpoint["Key"])
    offsets = parse_spark_offsets(response["Body"].read().decode("utf-8"))
    for topic, partitions in offsets.items():
        for partition_id, checkpoint_offset in partitions.items():
            _, broker_end_offset = consumer.get_watermark_offsets(
                TopicPartition(topic, partition_id),
                timeout=5,
            )
            if broker_end_offset < 0:
                raise ValueError(f"Broker end offset unavailable for {topic}:{partition_id}")
            _LAG.labels(topic, str(partition_id)).set(
                lag_messages(checkpoint_offset, broker_end_offset)
            )

    modified = checkpoint.get("LastModified")
    if modified is not None:
        _CHECKPOINT_AGE.set(
            max(0.0, (datetime.now(timezone.utc) - modified).total_seconds())
        )
    _CHECKPOINT_AVAILABLE.set(1)
    _SCRAPE_SUCCESS.set(1)


def main() -> None:
    configure_json_logging("stream-lag-exporter")
    start_http_server(int(os.getenv("METRICS_PORT", "9102")), addr="0.0.0.0")
    s3_client = create_s3_client()
    consumer = create_kafka_consumer()
    try:
        while True:
            try:
                refresh_once(s3_client, consumer)
            except (BotoCoreError, ClientError, KafkaException, ValueError, KeyError):
                _CHECKPOINT_AVAILABLE.set(0)
                _SCRAPE_SUCCESS.set(0)
                _logger.exception(
                    "stream_lag_refresh_failed",
                    extra={"event": "stream_lag_refresh_failed"},
                )
            time.sleep(float(os.getenv("SCRAPE_INTERVAL_SECONDS", "15")))
    finally:
        consumer.close()


if __name__ == "__main__":
    main()
