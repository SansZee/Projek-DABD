"""Backup + restore drill MinIO (B8 / F-17).

Alur:
1. `backup_minio` menyalin seluruh bucket sumber ke bucket cadangan dan menulis
   manifest berisi key, ukuran, ETag, dan sha256 setiap objek.
2. `restore_drill` memulihkan objek ke bucket uji, lalu membandingkan sha256
   sebelum/sesudah.

PostgreSQL memiliki drill terpisah di pg_backup.py.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

from .bronze import s3_client
from .config import PLATFORM_DIR, Settings

BACKUP_BUCKET = "traffic-backup"
RESTORE_BUCKET = "traffic-restore"
EVIDENCE_DIR = PLATFORM_DIR / "evidence" / "b8"


def sha256_bytes(payload: bytes) -> str:
    return hashlib.sha256(payload).hexdigest()


def manifest_totals(objects: list[dict]) -> tuple[int, int]:
    return len(objects), sum(int(item.get("size", 0)) for item in objects)


def _stamp() -> str:
    return datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")


def _ensure_bucket(client, bucket: str) -> None:
    try:
        client.head_bucket(Bucket=bucket)
    except Exception:  # noqa: BLE001 - belum ada
        client.create_bucket(Bucket=bucket)


def _list_objects(client, bucket: str, prefix: str = ""):
    paginator = client.get_paginator("list_objects_v2")
    for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
        yield from page.get("Contents", [])


def _sha256_object(client, bucket: str, key: str) -> str:
    digest = hashlib.sha256()
    body = client.get_object(Bucket=bucket, Key=key)["Body"]
    for chunk in body.iter_chunks(chunk_size=8192):
        digest.update(chunk)
    return digest.hexdigest()


def create_backup(
    settings: Settings,
    source_bucket: str | None = None,
    backup_bucket: str = BACKUP_BUCKET,
) -> dict:
    source = source_bucket or settings.minio_bucket
    if source == backup_bucket:
        raise ValueError("Bucket sumber dan backup harus berbeda")
    client = s3_client(settings)
    _ensure_bucket(client, backup_bucket)
    started = time.monotonic()
    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S%fZ")
    prefix = f"snapshots/{stamp}/"

    entries = []
    for obj in _list_objects(client, source):
        key = obj["Key"]
        checksum = _sha256_object(client, source, key)
        client.copy_object(
            Bucket=backup_bucket,
            Key=prefix + key,
            CopySource={"Bucket": source, "Key": key},
        )
        entries.append(
            {
                "key": key,
                "size": obj["Size"],
                "etag": obj["ETag"].strip('"'),
                "sha256": checksum,
            }
        )

    if not entries:
        raise ValueError("Bucket sumber kosong, backup tidak dapat diverifikasi")
    count, total_bytes = manifest_totals(entries)
    manifest = {
        "created_at": datetime.now(timezone.utc).isoformat(),
        "stamp": stamp,
        "source_bucket": source,
        "backup_prefix": prefix,
        "backup_bucket": backup_bucket,
        "object_count": count,
        "total_bytes": total_bytes,
        "duration_s": round(time.monotonic() - started, 3),
        "objects": entries,
    }

    EVIDENCE_DIR.mkdir(parents=True, exist_ok=True)
    local_path = EVIDENCE_DIR / f"backup-{stamp}.json"
    body = json.dumps(manifest, indent=2, ensure_ascii=False).encode("utf-8")
    local_path.write_bytes(body)
    client.put_object(
        Bucket=backup_bucket,
        Key=f"_manifests/backup-{stamp}.json",
        Body=body,
        ContentType="application/json",
    )
    return {"manifest": manifest, "path": str(local_path)}


def restore_drill(
    settings: Settings,
    manifest: dict,
    target_bucket: str = RESTORE_BUCKET,
    *, isolated: bool = False,
) -> dict:
    if target_bucket in {manifest["source_bucket"], manifest["backup_bucket"]}:
        raise ValueError("Restore drill harus memakai bucket terpisah")
    if not manifest["objects"] or manifest_totals(manifest["objects"]) != (
        manifest["object_count"], manifest["total_bytes"]
    ):
        raise ValueError("Manifest backup kosong atau tidak lengkap")
    client = s3_client(settings)
    _ensure_bucket(client, target_bucket)
    started = time.monotonic()
    mismatches = []
    restored = 0
    restore_prefix = "drills/" + datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S%fZ/") if isolated else ""

    for entry in manifest["objects"]:
        key = entry["key"]
        client.copy_object(
            Bucket=target_bucket,
            Key=restore_prefix + key,
            CopySource={"Bucket": manifest["backup_bucket"], "Key": manifest.get("backup_prefix", "") + key},
        )
        restored += 1
        actual = _sha256_object(client, target_bucket, restore_prefix + key)
        if actual != entry["sha256"]:
            mismatches.append({"key": key, "expected": entry["sha256"], "actual": actual})

    stamp = _stamp()
    report = {
        "restored_at": datetime.now(timezone.utc).isoformat(),
        "stamp": stamp,
        "source_manifest_created_at": manifest["created_at"],
        "backup_bucket": manifest["backup_bucket"],
        "target_bucket": target_bucket,
        "restore_prefix": restore_prefix,
        "backup_prefix": manifest.get("backup_prefix", ""),
        "object_count": restored,
        "total_bytes": manifest["total_bytes"],
        "mismatches": mismatches,
        "verified": not mismatches,
        "duration_s": round(time.monotonic() - started, 3),
    }

    EVIDENCE_DIR.mkdir(parents=True, exist_ok=True)
    path = EVIDENCE_DIR / f"restore-{stamp}.json"
    path.write_text(json.dumps(report, indent=2, ensure_ascii=False), encoding="utf-8")
    return {"report": report, "path": str(path)}


def main_backup(argv=None) -> int:
    ap = argparse.ArgumentParser(description="Backup bucket MinIO + manifest checksum")
    ap.add_argument("--source", help="default: bucket di platform/.env")
    ap.add_argument("--backup", default=BACKUP_BUCKET)
    args = ap.parse_args(argv)

    result = create_backup(Settings.from_env(), args.source, args.backup)
    manifest = result["manifest"]
    print(f"backup    : {manifest['source_bucket']} -> {manifest['backup_bucket']}")
    print(f"objects   : {manifest['object_count']}")
    print(f"bytes     : {manifest['total_bytes']}")
    print(f"duration  : {manifest['duration_s']} s")
    print(f"manifest  : {result['path']}")
    return 0


def main_restore(argv=None) -> int:
    ap = argparse.ArgumentParser(description="Restore drill + verifikasi sha256")
    ap.add_argument("--manifest", required=True, help="path manifest backup-*.json")
    ap.add_argument("--target", default=RESTORE_BUCKET)
    ap.add_argument("--isolated", action="store_true", help="pulihkan ke prefix uji terpisah")
    args = ap.parse_args(argv)

    manifest = json.loads(Path(args.manifest).read_text(encoding="utf-8"))
    result = restore_drill(Settings.from_env(), manifest, args.target, isolated=args.isolated)
    report = result["report"]
    print(f"restore   : {report['backup_bucket']} -> {report['target_bucket']}")
    print(f"objects   : {report['object_count']}")
    print(f"verified  : {report['verified']}")
    print(f"mismatch  : {len(report['mismatches'])}")
    print(f"duration  : {report['duration_s']} s")
    print(f"report    : {result['path']}")
    return 0 if report["verified"] else 1


if __name__ == "__main__":
    sys.exit(main_backup())
