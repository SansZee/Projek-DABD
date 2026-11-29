"""Konsumsi sampel read-only dari topik Avro dan ringkas isinya.

Topik memakai Avro schemaless: payload mentah tidak bisa dibaca
`kafka-console-consumer`. Dekode memakai `.avsc` di `schema/` repo.
"""

from __future__ import annotations

import json
import time
import uuid
from collections import Counter
from dataclasses import dataclass, field
from datetime import datetime, timezone
from io import BytesIO

from fastavro import schemaless_reader

from .config import Settings

REQUIRED_FIELDS = {
    "violation": ["event_id", "camera_id", "event_ts", "rule", "kind"],
    "vehicle": ["event_id", "camera_id", "first_seen_ts", "vehicle_class"],
}


@dataclass
class ProbeResult:
    topic: str
    received: int = 0
    decoded: int = 0
    decode_errors: int = 0
    last_error: str = ""
    records: list[dict] = field(default_factory=list)


def load_schema(topic: str, settings: Settings | None = None) -> dict | None:
    settings = settings or Settings.from_env()
    path = settings.schema_path(topic)
    if path is None:
        return None
    return json.loads(path.read_text(encoding="utf-8"))


def consume_sample(
    settings: Settings,
    topic: str,
    max_messages: int = 200,
    timeout_s: float = 20.0,
) -> ProbeResult:
    """Baca sampai `max_messages` atau `timeout_s`, tanpa commit offset."""
    from confluent_kafka import Consumer

    result = ProbeResult(topic=topic)
    schema = load_schema(topic, settings)
    consumer = Consumer(
        {
            "bootstrap.servers": settings.kafka_bootstrap,
            "group.id": settings.kafka_group_id or f"kayla-probe-{uuid.uuid4().hex[:8]}",
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
            "session.timeout.ms": 10000,
        }
    )
    consumer.subscribe([topic])
    deadline = time.monotonic() + timeout_s
    try:
        while result.received < max_messages and time.monotonic() < deadline:
            msg = consumer.poll(0.5)
            if msg is None:
                continue
            if msg.error():
                result.last_error = str(msg.error())
                continue
            result.received += 1
            if schema is None:
                continue
            try:
                result.records.append(schemaless_reader(BytesIO(msg.value()), schema))
                result.decoded += 1
            except Exception as exc:  # noqa: BLE001 - laporkan apa adanya
                result.decode_errors += 1
                result.last_error = f"{type(exc).__name__}: {exc}"
    finally:
        consumer.close()
    return result


def _iso(ms_value: int) -> str:
    return datetime.fromtimestamp(ms_value / 1000, tz=timezone.utc).isoformat()


def summarize(topic: str, records: list[dict]) -> dict:
    """Ringkasan untuk baseline DQ: duplikat, null, rentang waktu, distribusi."""
    if not records:
        return {"messages": 0}

    sample = records[0]
    event_ids = [r.get("event_id") for r in records]
    summary: dict = {
        "messages": len(records),
        "unique_event_ids": len(set(event_ids)),
        "duplicate_event_ids": len(event_ids) - len(set(event_ids)),
        "cameras": dict(Counter(r.get("camera_id") for r in records).most_common()),
        "schema_versions": dict(Counter(r.get("schema_version") for r in records)),
    }

    required = REQUIRED_FIELDS["violation"] if "rule" in sample else REQUIRED_FIELDS["vehicle"]
    summary["null_or_empty"] = {
        name: sum(1 for r in records if r.get(name) in (None, "")) for name in required
    }

    ts_field = "event_ts" if "event_ts" in sample else "first_seen_ts"
    stamps = [r[ts_field] for r in records if isinstance(r.get(ts_field), int)]
    if stamps:
        summary["ts_field"] = ts_field
        summary["ts_min"] = _iso(min(stamps))
        summary["ts_max"] = _iso(max(stamps))
        summary["span_hours"] = round((max(stamps) - min(stamps)) / 3_600_000, 2)

    if "rule" in sample:
        summary["rules"] = dict(Counter(r.get("rule") for r in records))
        summary["kinds"] = dict(Counter(r.get("kind") for r in records))
    if "vehicle_class" in sample:
        summary["vehicle_classes"] = dict(
            Counter(r.get("vehicle_class") for r in records)
        )
    summary["sessions"] = len({r.get("session_id") for r in records})
    return summary
