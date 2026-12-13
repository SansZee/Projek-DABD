"""Bangun salinan lokal [LOCAL]: Kafka -> Silver Delta -> fact lokal.

Semua data ditulis ke bucket terpisah `traffic-local` supaya bucket kanonik `traffic`
tidak tersentuh. Dimensi disalin dari `traffic/silver/dim_*` agar DQ lokal bisa join.
"""

from __future__ import annotations

import argparse
import json
import sys
import time
import uuid
from dataclasses import replace
from datetime import datetime, timezone
from io import BytesIO

import pandas as pd
from deltalake import DeltaTable, write_deltalake

from .bronze import s3_client
from .config import PLATFORM_DIR, SCHEMA_DIR, Settings
from .ops import now_iso, record_run
from .storage import delta_uri, storage_options

LOCAL_BUCKET = "traffic-local"
EVIDENCE_DIR = PLATFORM_DIR / "evidence" / "local"
DIMS = ("dim_camera", "dim_weather", "dim_calendar")
TOPICS = {
    "traffic.violation.v1": ("violation.avsc", "event_ts"),
    "traffic.vehicle_seen.v1": ("vehicle_seen.avsc", "first_seen_ts"),
}
CAMERA_COLUMNS = [
    "camera_id",
    "cctv_title",
    "adm4",
    "latitude",
    "longitude",
    "kecamatan_nama",
]


def _stamp() -> str:
    return datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")


def ensure_bucket(client, bucket: str) -> None:
    try:
        client.head_bucket(Bucket=bucket)
    except Exception:  # noqa: BLE001
        client.create_bucket(Bucket=bucket)


def copy_prefix(client, source: str, target: str, prefix: str) -> int:
    paginator = client.get_paginator("list_objects_v2")
    count = 0
    for page in paginator.paginate(Bucket=source, Prefix=prefix):
        for obj in page.get("Contents", []):
            client.copy_object(
                Bucket=target,
                Key=obj["Key"],
                CopySource={"Bucket": source, "Key": obj["Key"]},
            )
            count += 1
    return count


def dedup_records(records: list[dict]) -> list[dict]:
    seen = set()
    unique = []
    for record in records:
        event_id = record.get("event_id")
        if not event_id or event_id in seen:
            continue
        seen.add(event_id)
        unique.append(record)
    return unique


def add_event_time(frame: pd.DataFrame, field: str) -> pd.DataFrame:
    frame = frame.copy()
    frame["event_time"] = pd.to_datetime(frame[field], unit="ms", errors="coerce")
    return frame


def consume_topic(
    settings: Settings,
    topic: str,
    max_messages: int,
    timeout_s: float,
) -> list[dict]:
    from confluent_kafka import Consumer
    from fastavro import schemaless_reader

    schema_file, _ = TOPICS[topic]
    schema = json.loads((SCHEMA_DIR / schema_file).read_text(encoding="utf-8"))
    consumer = Consumer(
        {
            "bootstrap.servers": settings.kafka_bootstrap,
            "group.id": f"local-mirror-{uuid.uuid4().hex[:8]}",
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
            "session.timeout.ms": 10000,
        }
    )
    consumer.subscribe([topic])
    records = []
    deadline = time.monotonic() + timeout_s
    try:
        while len(records) < max_messages and time.monotonic() < deadline:
            msg = consumer.poll(0.5)
            if msg is None or msg.error():
                continue
            record = schemaless_reader(BytesIO(msg.value()), schema)
            record["_topic"] = topic
            record["_partition"] = msg.partition()
            record["_offset"] = msg.offset()
            timestamp_type, timestamp_ms = msg.timestamp()
            record["kafka_ts"] = (
                datetime.fromtimestamp(timestamp_ms / 1000, tz=timezone.utc).isoformat()
                if timestamp_type != 0
                else None
            )
            record["ingest_ts"] = now_iso()
            records.append(record)
    finally:
        consumer.close()
    return dedup_records(records)


def read_delta(settings: Settings, layer: str, name: str) -> pd.DataFrame:
    uri = delta_uri(settings, layer, name)
    options = storage_options(settings)
    if not DeltaTable.is_deltatable(uri, storage_options=options):
        return pd.DataFrame()
    return DeltaTable(uri, storage_options=options).to_pyarrow_table().to_pandas()


def write_delta(settings: Settings, layer: str, name: str, frame: pd.DataFrame) -> None:
    if frame.empty:
        return
    uri = delta_uri(settings, layer, name)
    write_deltalake(
        uri,
        frame,
        mode="overwrite",
        storage_options=storage_options(settings),
        schema_mode="overwrite",
    )


def build_facts_frames(
    vehicles: pd.DataFrame, violations: pd.DataFrame, camera: pd.DataFrame
) -> tuple[pd.DataFrame, pd.DataFrame]:
    camera_cols = [column for column in CAMERA_COLUMNS if column in camera.columns]
    cameras = camera[camera_cols].drop_duplicates("camera_id")

    vehicle_facts = vehicles[vehicles["vehicle_class"] != "person"].copy()
    vehicle_facts = vehicle_facts.merge(cameras, on="camera_id", how="left")
    vehicle_facts["event_time"] = pd.to_datetime(vehicle_facts["event_time"])
    vehicle_facts["event_date"] = vehicle_facts["event_time"].dt.date
    vehicle_facts["hour_start"] = vehicle_facts["event_time"].dt.floor("h")

    violation_facts = violations.copy()
    violation_facts = violation_facts.merge(cameras, on="camera_id", how="left")
    violation_facts["event_time"] = pd.to_datetime(violation_facts["event_time"])
    violation_facts["event_date"] = violation_facts["event_time"].dt.date
    violation_facts["hour_start"] = violation_facts["event_time"].dt.floor("h")
    return vehicle_facts, violation_facts


def local_build(max_messages: int, timeout_s: float, bucket: str = LOCAL_BUCKET) -> dict:
    started = now_iso()
    source = Settings.from_env()
    local = replace(source, minio_bucket=bucket)
    client = s3_client(source)
    ensure_bucket(client, bucket)

    copied = {
        dim: copy_prefix(client, source.minio_bucket, bucket, f"silver/{dim}/")
        for dim in DIMS
    }

    stamp = _stamp()
    EVIDENCE_DIR.mkdir(parents=True, exist_ok=True)
    summary = {
        "marker": "[LOCAL]",
        "stamp": stamp,
        "bucket": bucket,
        "source_bucket": source.minio_bucket,
        "max_messages": max_messages,
        "timeout_s": timeout_s,
        "dim_objects_copied": copied,
        "topics": {},
    }

    for topic, (_schema, time_field) in TOPICS.items():
        records = consume_topic(source, topic, max_messages, timeout_s)
        if not records:
            summary["topics"][topic] = {"records": 0}
            continue
        frame = add_event_time(pd.DataFrame(records), time_field)
        name = topic
        write_delta(local, "silver", name, frame)
        summary["topics"][topic] = {
            "records": len(frame),
            "cameras": sorted(frame["camera_id"].dropna().unique().tolist()),
            "event_time_min": str(frame["event_time"].min()),
            "event_time_max": str(frame["event_time"].max()),
        }

    vehicles = read_delta(local, "silver", "traffic.vehicle_seen.v1")
    violations = read_delta(local, "silver", "traffic.violation.v1")
    camera = read_delta(local, "silver", "dim_camera")
    if vehicles.empty or violations.empty or camera.empty:
        raise RuntimeError(
            "data lokal belum lengkap: butuh vehicle_seen, violation, dan dim_camera"
        )

    vehicle_facts, violation_facts = build_facts_frames(vehicles, violations, camera)
    write_delta(local, "gold", "fact_vehicle_pass", vehicle_facts)
    write_delta(local, "gold", "fact_violation", violation_facts)
    summary["gold"] = {
        "fact_vehicle_pass": len(vehicle_facts),
        "fact_violation": len(violation_facts),
    }

    run_id = f"local-{stamp}-{uuid.uuid4().hex[:6]}"
    record_run(
        local,
        run_id=run_id,
        flow="local_stream_mirror",
        status="success",
        started_at=started,
        ended_at=now_iso(),
        rows_in=sum(item.get("records", 0) for item in summary["topics"].values()),
        rows_out=len(vehicle_facts) + len(violation_facts),
        inputs=[
            {"dataset": f"kafka/{topic}", "rows": item.get("records", 0)}
            for topic, item in summary["topics"].items()
        ],
        outputs=[
            {"dataset": f"{bucket}/silver/traffic.violation.v1", "rows": len(violations)},
            {"dataset": f"{bucket}/silver/traffic.vehicle_seen.v1", "rows": len(vehicles)},
            {"dataset": f"{bucket}/gold/fact_vehicle_pass", "rows": len(vehicle_facts)},
            {"dataset": f"{bucket}/gold/fact_violation", "rows": len(violation_facts)},
        ],
        params={"marker": "[LOCAL]", "max_messages": max_messages, "timeout_s": timeout_s},
    )
    summary["run_id"] = run_id

    path = EVIDENCE_DIR / f"local-build-{stamp}.json"
    path.write_text(json.dumps(summary, indent=2, ensure_ascii=False), encoding="utf-8")
    summary["report"] = str(path)
    return summary


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(
        description="[LOCAL] Mirror Kafka -> traffic-local/silver + fact lokal"
    )
    ap.add_argument("--max-messages", type=int, default=20000)
    ap.add_argument("--timeout", type=float, default=60.0)
    ap.add_argument("--bucket", default=LOCAL_BUCKET)
    ap.add_argument("--json", action="store_true")
    args = ap.parse_args(argv)

    try:
        summary = local_build(args.max_messages, args.timeout, args.bucket)
    except Exception as exc:  # noqa: BLE001
        print(f"GAGAL: {type(exc).__name__}: {exc}", file=sys.stderr)
        return 1

    if args.json:
        print(json.dumps(summary, indent=2, ensure_ascii=False))
        return 0

    print(f"[LOCAL] bucket {summary['bucket']}")
    for topic, item in summary["topics"].items():
        print(f"  {topic:28} records={item.get('records', 0)}")
    for name, rows in summary["gold"].items():
        print(f"  gold/{name:24} rows={rows}")
    print(f"run_id   : {summary['run_id']}")
    print(f"report   : {summary['report']}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
