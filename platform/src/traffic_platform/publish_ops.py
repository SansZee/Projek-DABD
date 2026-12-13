"""Publish Delta ops tables (`ops/pipeline_runs`, `silver/dq_report`) to Postgres.

Idempoten: upsert berdasarkan primary key masing-masing tabel.
Role yang dipakai: `svc_etl` (insert/update), sesuai migrasi `002_ops_tables.sql`.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
from datetime import datetime

import pandas as pd
from deltalake import DeltaTable

from .config import Settings
from .storage import delta_uri, storage_options

PIPELINE_COLUMNS = [
    "run_id",
    "flow",
    "status",
    "started_at",
    "ended_at",
    "rows_in",
    "rows_out",
    "error",
    "git_commit",
    "inputs",
    "outputs",
    "params",
]

DQ_COLUMNS = [
    "run_id",
    "checked_at",
    "dataset",
    "rule",
    "severity",
    "total",
    "failed",
    "ratio",
    "error_ratio",
    "all_ratio",
    "status",
    "threshold_degraded",
    "threshold_block",
    "note",
]

PIPELINE_JSON = {"inputs", "outputs", "params"}


def _is_na(value) -> bool:
    if value is None:
        return True
    if isinstance(value, (list, dict)):
        return False
    try:
        return bool(pd.isna(value))
    except (TypeError, ValueError):
        return False


def _ts(value):
    if _is_na(value):
        return None
    if isinstance(value, pd.Timestamp):
        return value.to_pydatetime()
    if isinstance(value, datetime):
        return value
    text = str(value)
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    return datetime.fromisoformat(text)


def _json(value, default):
    if _is_na(value) or value == "":
        return default
    if isinstance(value, (dict, list)):
        return value
    if isinstance(value, str):
        try:
            return json.loads(value)
        except json.JSONDecodeError:
            return default
    return default


def _int(value) -> int:
    if _is_na(value):
        return 0
    return int(float(value))


def _float(value) -> float:
    if _is_na(value):
        return 0.0
    return float(value)


def _text(value):
    if _is_na(value):
        return None
    return str(value)


def _read_delta(settings: Settings, layer: str, name: str) -> pd.DataFrame:
    uri = delta_uri(settings, layer, name)
    options = storage_options(settings)
    if not DeltaTable.is_deltatable(uri, storage_options=options):
        return pd.DataFrame()
    return DeltaTable(uri, storage_options=options).to_pyarrow_table().to_pandas()


def read_ops(settings: Settings) -> tuple[pd.DataFrame, pd.DataFrame]:
    return (
        _read_delta(settings, "ops", "pipeline_runs"),
        _read_delta(settings, "silver", "dq_report"),
    )


def pipeline_rows(frame: pd.DataFrame) -> list[tuple]:
    rows = []
    for _, row in frame.iterrows():
        rows.append(
            (
                str(row["run_id"]),
                str(row["flow"]),
                str(row["status"]),
                _ts(row.get("started_at")),
                _ts(row.get("ended_at")),
                _int(row.get("rows_in")),
                _int(row.get("rows_out")),
                _text(row.get("error")),
                _text(row.get("git_commit")),
                _json(row.get("inputs"), []),
                _json(row.get("outputs"), []),
                _json(row.get("params"), {}),
            )
        )
    return rows


def dq_rows(frame: pd.DataFrame) -> list[tuple]:
    rows = []
    for _, row in frame.iterrows():
        rows.append(
            (
                str(row["run_id"]),
                _ts(row.get("checked_at")),
                str(row["dataset"]),
                str(row["rule"]),
                str(row["severity"]),
                _int(row.get("total")),
                _int(row.get("failed")),
                _float(row.get("ratio")),
                _float(row.get("error_ratio")),
                _float(row.get("all_ratio")),
                str(row["status"]),
                _float(row.get("threshold_degraded")),
                _float(row.get("threshold_block")),
                _text(row.get("note")),
            )
        )
    return rows


def upsert(conn, table: str, columns: list[str], rows: list[tuple], keys: list[str]) -> int:
    if not rows:
        return 0
    from psycopg.types.json import Jsonb

    placeholders = ",".join(["%s"] * len(columns))
    updates = ",".join(
        f"{column}=EXCLUDED.{column}" for column in columns if column not in keys
    )
    sql = (
        f"INSERT INTO ops.{table} ({','.join(columns)}) VALUES ({placeholders}) "
        f"ON CONFLICT ({','.join(keys)}) DO UPDATE SET {updates}"
    )
    params = [
        tuple(
            Jsonb(value) if column in PIPELINE_JSON else value
            for column, value in zip(columns, row)
        )
        for row in rows
    ]
    with conn.cursor() as cursor:
        cursor.executemany(sql, params)
    conn.commit()
    return len(params)


def publish(
    settings: Settings,
    host: str,
    port: int,
    dbname: str,
    user: str,
    password: str,
    dry_run: bool = False,
) -> dict:
    runs_frame, dq_frame = read_ops(settings)
    runs = pipeline_rows(runs_frame)
    reports = dq_rows(dq_frame)

    if dry_run:
        return {
            "pipeline_runs": len(runs),
            "dq_report": len(reports),
            "dry_run": True,
        }

    import psycopg

    with psycopg.connect(
        host=host,
        port=port,
        dbname=dbname,
        user=user,
        password=password,
        connect_timeout=5,
    ) as conn:
        published_runs = upsert(
            conn, "pipeline_runs", PIPELINE_COLUMNS, runs, ["run_id"]
        )
        published_reports = upsert(
            conn,
            "dq_report",
            DQ_COLUMNS,
            reports,
            ["run_id", "dataset", "rule"],
        )

    return {
        "pipeline_runs": published_runs,
        "dq_report": published_reports,
        "dry_run": False,
        "host": host,
        "database": dbname,
        "user": user,
    }


def main(argv=None) -> int:
    settings = Settings.from_env()
    ap = argparse.ArgumentParser(
        description="Publish Delta ops tables ke Postgres ops.* (role svc_etl)"
    )
    ap.add_argument("--host", default=settings.postgres_host)
    ap.add_argument("--port", type=int, default=settings.postgres_port)
    ap.add_argument("--db", default=settings.postgres_db)
    ap.add_argument("--user", default=os.getenv("SVC_ETL_USER", "svc_etl"))
    ap.add_argument(
        "--password",
        default=os.getenv("SVC_ETL_PASSWORD") or settings.postgres_password,
    )
    ap.add_argument("--dry-run", action="store_true")
    ap.add_argument("--json", action="store_true")
    args = ap.parse_args(argv)

    if not args.password:
        print("GAGAL: password kosong; set SVC_ETL_PASSWORD atau --password", file=sys.stderr)
        return 2

    try:
        result = publish(
            settings,
            args.host,
            args.port,
            args.db,
            args.user,
            args.password,
            args.dry_run,
        )
    except Exception as exc:  # noqa: BLE001
        print(f"GAGAL: {type(exc).__name__}: {exc}", file=sys.stderr)
        return 1

    if args.json:
        print(json.dumps(result, indent=2))
    else:
        mode = "dry-run" if result["dry_run"] else "upsert"
        print(f"pipeline_runs : {result['pipeline_runs']} ({mode})")
        print(f"dq_report     : {result['dq_report']} ({mode})")
        if not result["dry_run"]:
            print(f"target        : {result['user']}@{result['host']}/{result['database']}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
