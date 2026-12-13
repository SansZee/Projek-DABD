"""Postgres backup + restore drill — [LOCAL] laptop pengembangan.

Menjalankan `pg_dump` dari container `traffic-postgres`, restore ke database uji
`traffic_restore`, lalu membandingkan jumlah baris dan checksum isi tabel
`mart.*` + `ops.*`.

Ini drill lokal. Untuk laptop data, jalankan perintah yang sama terhadap Postgres
bersama setelah akses `5432`/ACC D1 tersedia. Artifak ditandai `[LOCAL]`.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import subprocess
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

from .config import PLATFORM_DIR, REPO_ROOT

EVIDENCE_DIR = PLATFORM_DIR / "evidence" / "b8"
COMPOSE_FILE = REPO_ROOT / "docker-compose.yml"
CONTAINER = "traffic-postgres"
SERVICE = "postgres"
SOURCE_DB = "traffic"
RESTORE_DB = "traffic_restore"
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


def _compose(*args: str, check: bool = True) -> subprocess.CompletedProcess:
    result = subprocess.run(
        ["docker", "compose", "-f", str(COMPOSE_FILE), *args],
        cwd=REPO_ROOT,
        capture_output=True,
        text=True,
    )
    if check and result.returncode != 0:
        raise RuntimeError(result.stderr.strip() or result.stdout.strip())
    return result


def _psql(database: str, sql: str) -> str:
    result = _compose(
        "exec",
        "-T",
        SERVICE,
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
        cwd=REPO_ROOT,
        capture_output=True,
        text=True,
    )
    if result.returncode != 0:
        raise RuntimeError(result.stderr.strip())


def table_stats(database: str) -> dict[str, dict]:
    stats = {}
    for table in TABLES:
        try:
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


def compare_stats(source: dict[str, dict], restored: dict[str, dict]) -> dict[str, dict]:
    comparison = {}
    for table in TABLES:
        before = source.get(table, {})
        after = restored.get(table, {})
        comparison[table] = {
            "source_rows": before.get("rows"),
            "restore_rows": after.get("rows"),
            "source_checksum": before.get("checksum"),
            "restore_checksum": after.get("checksum"),
            "match": before == after and "error" not in before and "error" not in after,
        }
    return comparison


def run_drill() -> dict:
    stamp = _stamp()
    EVIDENCE_DIR.mkdir(parents=True, exist_ok=True)
    started = time.monotonic()

    dump_container = f"/tmp/traffic-{stamp}.dump"
    dump_local = EVIDENCE_DIR / f"postgres-{stamp}.dump"
    restore_container = "/tmp/traffic-restore.dump"

    _compose(
        "exec",
        "-T",
        SERVICE,
        "pg_dump",
        "-U",
        DB_USER,
        "-d",
        SOURCE_DB,
        "--format=custom",
        f"--file={dump_container}",
    )
    _docker_cp(f"{CONTAINER}:{dump_container}", str(dump_local))
    digest = hashlib.sha256(dump_local.read_bytes()).hexdigest()

    _compose(
        "exec",
        "-T",
        SERVICE,
        "dropdb",
        "-U",
        DB_USER,
        "--if-exists",
        RESTORE_DB,
    )
    _compose("exec", "-T", SERVICE, "createdb", "-U", DB_USER, RESTORE_DB)
    _docker_cp(str(dump_local), f"{CONTAINER}:{restore_container}")
    _compose(
        "exec",
        "-T",
        SERVICE,
        "pg_restore",
        "-U",
        DB_USER,
        "-d",
        RESTORE_DB,
        "--no-owner",
        "--no-privileges",
        restore_container,
    )

    before = table_stats(SOURCE_DB)
    after = table_stats(RESTORE_DB)
    comparison = compare_stats(before, after)
    report = {
        "marker": "[LOCAL]",
        "created_at": datetime.now(timezone.utc).isoformat(),
        "stamp": stamp,
        "dump": str(dump_local),
        "dump_sha256": digest,
        "dump_bytes": dump_local.stat().st_size,
        "source_db": SOURCE_DB,
        "restore_db": RESTORE_DB,
        "tables": comparison,
        "verified": all(item["match"] for item in comparison.values()),
        "duration_s": round(time.monotonic() - started, 3),
    }
    path = EVIDENCE_DIR / f"postgres-{stamp}.json"
    path.write_text(json.dumps(report, indent=2, ensure_ascii=False), encoding="utf-8")
    report["report_path"] = str(path)

    _compose("exec", "-T", SERVICE, "rm", "-f", dump_container, check=False)
    _compose("exec", "-T", SERVICE, "rm", "-f", restore_container, check=False)
    return report


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(
        description="[LOCAL] pg_dump + restore drill ke traffic_restore"
    )
    ap.add_argument("--json", action="store_true")
    args = ap.parse_args(argv)

    try:
        report = run_drill()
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
    print(f"verified : {report['verified']}")
    print(f"duration : {report['duration_s']} s")
    print(f"report   : {report['report_path']}")
    return 0 if report["verified"] else 1


if __name__ == "__main__":
    sys.exit(main())
