"""Validasi katalog governance + cek keberadaan dataset aktif di MinIO."""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

import yaml

from .bronze import s3_client
from .config import REPO_ROOT, Settings

CATALOG_PATH = REPO_ROOT / "governance" / "catalog.yaml"

REQUIRED_FIELDS = [
    "name",
    "layer",
    "path",
    "format",
    "grain",
    "refresh",
    "retention_days",
    "classification",
    "owner",
    "status",
]
LAYERS = {"bronze", "silver", "gold", "ops", "serving"}
STATUSES = {"active", "planned"}
CLASSIFICATIONS = {"public", "internal"}


def load_catalog(path: Path | None = None) -> dict:
    path = path or CATALOG_PATH
    return yaml.safe_load(path.read_text(encoding="utf-8"))


def validate_catalog(catalog: dict) -> list[str]:
    errors: list[str] = []
    datasets = catalog.get("datasets") or []
    if not datasets:
        return ["catalog: datasets kosong"]

    names: set[str] = set()
    for dataset in datasets:
        name = dataset.get("name", "?")
        missing = [field for field in REQUIRED_FIELDS if field not in dataset]
        if missing:
            errors.append(f"{name}: field kurang {missing}")
        if name in names:
            errors.append(f"{name}: nama duplikat")
        names.add(name)
        if dataset.get("layer") not in LAYERS:
            errors.append(f"{name}: layer tidak dikenal {dataset.get('layer')!r}")
        if dataset.get("status") not in STATUSES:
            errors.append(f"{name}: status tidak dikenal {dataset.get('status')!r}")
        if dataset.get("classification") not in CLASSIFICATIONS:
            errors.append(f"{name}: classification tidak dikenal")
        if not isinstance(dataset.get("retention_days"), int) or dataset["retention_days"] <= 0:
            errors.append(f"{name}: retention_days harus integer > 0")
    return errors


def _parse_s3(path: str) -> tuple[str, str] | None:
    if not path.startswith("s3://"):
        return None
    bucket, _, key = path[5:].partition("/")
    if not bucket or not key:
        return None
    return bucket, key


def check_storage(catalog: dict, settings: Settings, layer: str | None = None) -> list[str]:
    client = s3_client(settings)
    problems: list[str] = []
    for dataset in catalog.get("datasets", []):
        if layer == "batch" and not dataset["name"].startswith(("bronze_batch_", "silver_dim_")):
            continue
        if layer and layer != "batch" and dataset.get("layer") != layer:
            continue
        if dataset.get("status") != "active":
            continue
        parsed = _parse_s3(dataset["path"])
        if parsed is None:
            continue
        bucket, key = parsed
        if key.endswith("*"):
            response = client.list_objects_v2(Bucket=bucket, Prefix=key[:-1], MaxKeys=1)
            exists = response.get("KeyCount", 0) > 0
        else:
            prefix = key.rstrip("/")
            delta = client.list_objects_v2(
                Bucket=bucket, Prefix=f"{prefix}/_delta_log/", MaxKeys=1
            )
            raw = client.list_objects_v2(
                Bucket=bucket, Prefix=f"{prefix}/", MaxKeys=1
            )
            exists = delta.get("KeyCount", 0) > 0
            if dataset.get("format") != "delta":
                exists = exists or raw.get("KeyCount", 0) > 0
        if not exists:
            problems.append(f"{dataset['name']}: tidak ada objek di {dataset['path']}")
    return problems


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description="Validasi governance/catalog.yaml")
    ap.add_argument("--layer", choices=sorted(LAYERS | {"batch"}), help="batasi pemeriksaan storage")
    ap.add_argument("--storage", action="store_true", help="cek dataset aktif ada di MinIO")
    ap.add_argument("--json", action="store_true")
    args = ap.parse_args(argv)

    catalog = load_catalog()
    errors = validate_catalog(catalog)
    storage_problems = []
    if args.storage:
        storage_problems = check_storage(catalog, Settings.from_env(), args.layer)
        errors.extend(storage_problems)

    datasets = catalog.get("datasets", [])
    active = sum(1 for d in datasets if d.get("status") == "active")
    planned = sum(1 for d in datasets if d.get("status") == "planned")

    if args.json:
        print(
            json.dumps(
                {
                    "version": catalog.get("version"),
                    "datasets": len(datasets),
                    "active": active,
                    "planned": planned,
                    "errors": errors,
                },
                indent=2,
            )
        )
    else:
        print(f"catalog v{catalog.get('version')} owner={catalog.get('owner')}")
        print(f"dataset: {len(datasets)} (active={active}, planned={planned})")
        if errors:
            for problem in errors:
                print(f"  ERROR {problem}")
        else:
            print("  semua valid")

    return 1 if errors else 0


if __name__ == "__main__":
    sys.exit(main())
