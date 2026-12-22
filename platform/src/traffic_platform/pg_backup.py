"""Drill lokal pg_dump ke database baru yang unik. Tidak menimpa database lama."""

from __future__ import annotations

import argparse
import hashlib
import json
import subprocess
import sys
import time
from datetime import datetime, timezone
from uuid import uuid4

from .config import PLATFORM_DIR

EVIDENCE_DIR = PLATFORM_DIR / "evidence" / "b8"
CONTAINER = "traffic-postgres"
SOURCE_DB = "traffic"
DB_USER = "traffic"

TABLES = [
    "mart.mart_traffic_hourly",
    "mart.mart_violation_hourly",
    "mart.mart_camera_daily",
    "mart.mart_predictions",
    "mart.mart_freshness",
    "ops.pipeline_runs",
    "ops.dq_report",
    "ops.api_audit",
]


def _stamp() -> str:
    return datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")


def _exec(*args: str, check: bool = True) -> subprocess.CompletedProcess:
    result = subprocess.run(
        ["docker", "exec", CONTAINER, *args], capture_output=True, text=True
    )
    if check and result.returncode:
        raise RuntimeError(result.stderr.strip() or result.stdout.strip())
    return result


def _psql(database: str, sql: str) -> str:
    result = _exec(
        "psql",
        "-U",
        DB_USER,
        "-d",
        database,
        "-At",
        "-c",
        sql,
    )
    return result.stdout.strip()


def _docker_cp(source: str, target: str) -> None:
    result = subprocess.run(
        ["docker", "cp", source, target],
        capture_output=True,
        text=True,
    )
    if result.returncode != 0:
        raise RuntimeError(result.stderr.strip())


def table_stats(database: str, tables=TABLES) -> dict[str, dict]:
    stats = {}
    for table in tables:
        try:
            if not all(part.isidentifier() for part in table.split(".")):
                raise ValueError("Nama tabel tidak standar")
            rows = int(_psql(database, f"SELECT count(*) FROM {table};"))
            checksum = _psql(
                database,
                "SELECT md5(COALESCE(string_agg(x::text, '|' ORDER BY x::text), '')) "
                f"FROM {table} x;",
            )
            stats[table] = {"rows": rows, "checksum": checksum}
        except Exception as exc:  # noqa: BLE001
            stats[table] = {"error": str(exc)}
    return stats


def compare_stats(source: dict[str, dict], restored: dict[str, dict], tables=TABLES) -> dict[str, dict]:
    comparison = {}
    for table in tables:
        before = source.get(table, {})
        after = restored.get(table, {})
        comparison[table] = {
            "source_rows": before.get("rows"),
            "restore_rows": after.get("rows"),
            "source_checksum": before.get("checksum"),
            "restore_checksum": after.get("checksum"),
            "match": before == after and {"rows", "checksum"} <= before.keys() and "error" not in before,
        }
    return comparison


def run_drill(require_live: bool = False) -> dict:
    stamp = _stamp() + "-" + uuid4().hex[:10]
    EVIDENCE_DIR.mkdir(parents=True, exist_ok=True)
    started = time.monotonic()
    dump_container = f"/tmp/traffic-{stamp}.dump"
    dump_local = EVIDENCE_DIR / f"postgres-{stamp}.dump"
    restore_db = "traffic_restore_" + uuid4().hex
    available = set(_psql(SOURCE_DB,
        "SELECT schemaname || '.' || tablename FROM pg_tables "
        "WHERE schemaname IN ('mart','ops')").splitlines())
    tables = sorted(available & set(TABLES + ["ops.alerts"]))
    if not tables:
        raise RuntimeError("Tidak ada tabel mart/ops untuk diperiksa")
    before = table_stats(SOURCE_DB, tables)
    missing = sorted(set(TABLES + ["ops.alerts"]) - available)
    empty = [name for name in TABLES[:4] if not before.get(name, {}).get("rows")]
    created = False
    try:
        _exec("pg_dump", "-U", DB_USER, "-d", SOURCE_DB, "--format=custom",
              f"--file={dump_container}")
        _docker_cp(f"{CONTAINER}:{dump_container}", str(dump_local))
        digest = hashlib.sha256(dump_local.read_bytes()).hexdigest()
        if _exec("sha256sum", dump_container).stdout.split()[0] != digest:
            raise RuntimeError("Checksum dump lokal berbeda dari container")
        _exec("createdb", "-U", DB_USER, restore_db)
        created = True
        _exec("pg_restore", "--exit-on-error", "-U", DB_USER, "-d", restore_db,
              "--no-owner", "--no-privileges", dump_container)
        comparison = compare_stats(before, table_stats(restore_db, tables), tables)
    finally:
        _exec("rm", "-f", dump_container, check=False)
        if created:
            _exec("dropdb", "-U", DB_USER, restore_db)
    report = {
        "marker": "[LOCAL]",
        "created_at": datetime.now(timezone.utc).isoformat(),
        "stamp": stamp,
        "dump": dump_local.name,
        "dump_sha256": digest,
        "dump_bytes": dump_local.stat().st_size,
        "source_db": SOURCE_DB,
        "restore_db": restore_db,
        "missing_tables": missing,
        "empty_or_missing_marts": empty,
        "require_live": require_live,
        "tables": comparison,
        "verified": all(item["match"] for item in comparison.values())
                    and (not require_live or not (empty or missing)),
        "duration_s": round(time.monotonic() - started, 3),
    }
    path = EVIDENCE_DIR / f"postgres-{stamp}.json"
    path.write_text(json.dumps(report, indent=2, ensure_ascii=False), encoding="utf-8")
    report["report_path"] = str(path)
    return report


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(
        description="[LOCAL] pg_dump + restore drill ke traffic_restore"
    )
    ap.add_argument("--json", action="store_true")
    ap.add_argument("--require-live", action="store_true", help="wajib migrasi lengkap dan empat mart terisi")
    args = ap.parse_args(argv)

    try:
        report = run_drill(args.require_live)
    except Exception as exc:  # noqa: BLE001
        print(f"GAGAL: {type(exc).__name__}: {exc}", file=sys.stderr)
        return 1

    if args.json:
        print(json.dumps(report, indent=2, ensure_ascii=False))
        return 0 if report["verified"] else 1

    print("[LOCAL] pg_dump + restore drill")
    print(f"dump     : {report['dump']}")
    print(f"sha256   : {report['dump_sha256'][:16]}...")
    print(f"bytes    : {report['dump_bytes']}")
    print(f"restore  : {report['source_db']} -> {report['restore_db']}")
    for table, item in report["tables"].items():
        status = "OK" if item["match"] else "MISMATCH"
        print(
            f"  {table:30} {item['source_rows']} -> {item['restore_rows']}  {status}"
        )
    print("Tabel belum ada:", report["missing_tables"])
    print("Mart kosong/absen:", report["empty_or_missing_marts"])
    print(f"verified : {report['verified']}")
    print(f"duration : {report['duration_s']} s")
    print(f"report   : {report['report_path']}")
    return 0 if report["verified"] else 1


if __name__ == "__main__":
    sys.exit(main())
