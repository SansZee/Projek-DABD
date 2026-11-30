"""Tulis snapshot batch ke Bronze + manifest, idempoten per `batch_id`.

Layout:
    s3://<bucket>/bronze/batch/<source>[/<partition>]/dt=<YYYY-MM-DD>/<batch_id>.json
    s3://<bucket>/bronze/batch/<source>[/<partition>]/dt=<YYYY-MM-DD>/<batch_id>.manifest.json

`batch_id = sha256(source|partition|batch_date|payload)`. Menjalankan ulang snapshot
yang sama pada tanggal yang sama hanya membaca manifest lama (`skipped_existing`).
"""

from __future__ import annotations

import argparse
import hashlib
import json
import sys
from datetime import datetime, timezone
from zoneinfo import ZoneInfo

from .config import Settings
from .sources import Fetched

JAKARTA = ZoneInfo("Asia/Jakarta")


def sha256_bytes(payload: bytes) -> str:
    return hashlib.sha256(payload).hexdigest()


def batch_id_for(source: str, partition: str, batch_date: str, payload: bytes) -> str:
    digest = hashlib.sha256()
    digest.update(f"{source}|{partition}|{batch_date}|".encode("utf-8"))
    digest.update(payload)
    return digest.hexdigest()


def snapshot_prefix(source: str, partition: str, batch_date: str) -> str:
    parts = ["bronze", "batch", source]
    if partition:
        parts.append(partition)
    parts.append(f"dt={batch_date}")
    return "/".join(parts)


def snapshot_keys(source: str, partition: str, batch_date: str, batch_id: str) -> tuple[str, str]:
    prefix = snapshot_prefix(source, partition, batch_date)
    return f"{prefix}/{batch_id}.json", f"{prefix}/{batch_id}.manifest.json"


def today_jakarta() -> str:
    return datetime.now(JAKARTA).date().isoformat()


def _s3(settings: Settings):
    import boto3
    from botocore.config import Config

    return boto3.client(
        "s3",
        endpoint_url=settings.minio_endpoint,
        aws_access_key_id=settings.minio_access_key,
        aws_secret_access_key=settings.minio_secret_key,
        region_name="us-east-1",
        config=Config(signature_version="s3v4", connect_timeout=5, retries={"max_attempts": 2}),
    )


def s3_client(settings: Settings):
    """Klien S3 publik untuk modul lain (mis. dimensi)."""
    return _s3(settings)


def _exists(client, bucket: str, key: str) -> bool:
    from botocore.exceptions import ClientError

    try:
        client.head_object(Bucket=bucket, Key=key)
        return True
    except ClientError as exc:
        if exc.response.get("Error", {}).get("Code") in ("404", "NoSuchKey", "NotFound"):
            return False
        raise


def write_snapshot(
    settings: Settings,
    fetched: Fetched,
    run_id: str,
    batch_date: str | None = None,
) -> dict:
    batch_date = batch_date or today_jakarta()
    batch_id = batch_id_for(fetched.source, fetched.partition, batch_date, fetched.payload)
    payload_key, manifest_key = snapshot_keys(
        fetched.source, fetched.partition, batch_date, batch_id
    )
    checksum = sha256_bytes(fetched.payload)

    client = _s3(settings)
    bucket = settings.minio_bucket

    if _exists(client, bucket, manifest_key):
        body = client.get_object(Bucket=bucket, Key=manifest_key)["Body"].read()
        manifest = json.loads(body)
        manifest["status"] = "skipped_existing"
        manifest["checked_at"] = datetime.now(timezone.utc).isoformat()
        return manifest

    manifest = {
        "source": fetched.source,
        "partition": fetched.partition,
        "endpoint": fetched.endpoint,
        "batch_date": batch_date,
        "batch_id": batch_id,
        "checksum": checksum,
        "row_count": fetched.row_count,
        "content_type": fetched.content_type,
        "payload_key": payload_key,
        "manifest_key": manifest_key,
        "ingest_time": datetime.now(timezone.utc).isoformat(),
        "run_id": run_id,
        "extra": fetched.extra,
        "status": "ingested",
    }

    client.put_object(
        Bucket=bucket,
        Key=payload_key,
        Body=fetched.payload,
        ContentType=fetched.content_type,
        Metadata={
            "batch-id": batch_id,
            "checksum": checksum,
            "source": fetched.source,
            "row-count": str(fetched.row_count),
        },
    )
    client.put_object(
        Bucket=bucket,
        Key=manifest_key,
        Body=json.dumps(manifest, indent=2, ensure_ascii=False).encode("utf-8"),
        ContentType="application/json",
    )
    return manifest


def list_snapshots(settings: Settings, source: str | None = None) -> list[dict]:
    client = _s3(settings)
    prefix = "bronze/batch/"
    if source:
        prefix += f"{source}/"
    paginator = client.get_paginator("list_objects_v2")
    manifest_keys = []
    for page in paginator.paginate(Bucket=settings.minio_bucket, Prefix=prefix):
        for obj in page.get("Contents", []):
            if obj["Key"].endswith(".manifest.json"):
                manifest_keys.append(obj["Key"])

    snapshots = []
    for key in sorted(manifest_keys):
        body = client.get_object(Bucket=settings.minio_bucket, Key=key)["Body"].read()
        snapshots.append(json.loads(body))
    return snapshots


def object_counts(settings: Settings, prefix: str = "bronze/batch/") -> dict:
    """Hitung objek di Bronze; dipakai untuk bukti rerun tidak menambah objek."""
    client = _s3(settings)
    paginator = client.get_paginator("list_objects_v2")
    total = payloads = manifests = 0
    for page in paginator.paginate(Bucket=settings.minio_bucket, Prefix=prefix):
        for obj in page.get("Contents", []):
            total += 1
            if obj["Key"].endswith(".manifest.json"):
                manifests += 1
            else:
                payloads += 1
    return {"total": total, "payload": payloads, "manifest": manifests}


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description="Lihat snapshot Bronze beserta manifest")
    ap.add_argument("--source", choices=["registry", "weather", "calendar"])
    ap.add_argument("--json", action="store_true", help="cetak JSON mentah")
    ap.add_argument("--objects", action="store_true", help="hitung objek di Bronze")
    args = ap.parse_args(argv)

    settings = Settings.from_env()
    if args.objects:
        counts = object_counts(settings)
        print(
            f"objek bronze/batch: total={counts['total']} "
            f"payload={counts['payload']} manifest={counts['manifest']}"
        )

    snapshots = list_snapshots(settings, args.source)
    if args.json:
        print(json.dumps(snapshots, indent=2, ensure_ascii=False))
        return 0
    if not snapshots:
        print("belum ada snapshot")
        return 0
    print(f"{'tanggal':10} {'sumber':9} {'rows':>5}  {'status':16} batch_id")
    for item in snapshots:
        print(
            f"{item['batch_date']:10} {item['source']:9} {item['row_count']:5}  "
            f"{item['status']:16} {item['batch_id'][:12]}"
        )
    return 0


if __name__ == "__main__":
    sys.exit(main())
