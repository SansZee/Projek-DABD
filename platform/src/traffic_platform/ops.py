"""Metadata operasional: `pipeline_runs` + lineage per run.

Setiap flow memanggil `record_run()` di akhir (atau saat gagal). Data ditulis ke:
- Delta `s3://<bucket>/ops/pipeline_runs` (satu baris per run, MERGE by run_id)
- objek `s3://<bucket>/ops/lineage/<run_id>.json`
- file lokal `lineage/<run_id>.json` (ikut repo untuk bukti)

Postgres `pipeline_runs` menyusul setelah D1 (IIM) tersedia; skema kolomnya sama.
"""

from __future__ import annotations

import argparse
import json
import logging
import sys

import pandas as pd
import pyarrow as pa
from deltalake import DeltaTable, write_deltalake

from .bronze import s3_client
from .config import REPO_ROOT, Settings
from .storage import delta_uri, storage_options
from .structured_logging import configure_json_logging

_logger = logging.getLogger(__name__)

RUN_COLUMNS = [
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

# Skema eksplisit: tanpa ini pandas/pyarrow bisa menyimpulkan `error` sebagai
# tipe null saat semua run sukses, lalu merge berikutnya gagal.
PIPELINE_SCHEMA = pa.schema(
    [
        ("run_id", pa.string()),
        ("flow", pa.string()),
        ("status", pa.string()),
        ("started_at", pa.string()),
        ("ended_at", pa.string()),
        ("rows_in", pa.int64()),
        ("rows_out", pa.int64()),
        ("error", pa.string()),
        ("git_commit", pa.string()),
        ("inputs", pa.string()),
        ("outputs", pa.string()),
        ("params", pa.string()),
    ]
)


def now_iso() -> str:
    from datetime import datetime, timezone

    return datetime.now(timezone.utc).isoformat()


def git_commit() -> str:
    """Baca commit dari `.git` tanpa perlu binary git (aman di dalam container)."""
    try:
        head = (REPO_ROOT / ".git" / "HEAD").read_text(encoding="utf-8").strip()
        if head.startswith("ref: "):
            ref = REPO_ROOT / ".git" / head.split(" ", 1)[1]
            return ref.read_text(encoding="utf-8").strip()[:7] if ref.exists() else "unknown"
        return head[:7]
    except Exception:  # noqa: BLE001
        return "unknown"


def _upsert(
    settings: Settings,
    dataset: str,
    frame: pd.DataFrame,
    predicate: str,
    schema: pa.Schema | None = None,
) -> None:
    uri = delta_uri(settings, "ops", dataset)
    options = storage_options(settings)
    if not DeltaTable.is_deltatable(uri, storage_options=options):
        if schema is not None:
            table = pa.Table.from_pandas(frame, schema=schema, preserve_index=False)
            write_deltalake(uri, table, mode="overwrite", storage_options=options)
        else:
            write_deltalake(uri, frame, mode="overwrite", storage_options=options)
    else:
        (
            DeltaTable(uri, storage_options=options)
            .merge(
                frame,
                predicate=predicate,
                source_alias="source",
                target_alias="target",
            )
            .when_matched_update_all()
            .when_not_matched_insert_all()
            .execute()
        )


def record_run(
    settings: Settings,
    *,
    run_id: str,
    flow: str,
    status: str,
    started_at: str,
    ended_at: str,
    rows_in: int,
    rows_out: int,
    inputs: list[dict] | None = None,
    outputs: list[dict] | None = None,
    error: str | None = None,
    params: dict | None = None,
) -> dict:
    payload = {
        "run_id": run_id,
        "flow": flow,
        "status": status,
        "started_at": started_at,
        "ended_at": ended_at,
        "rows_in": int(rows_in),
        "rows_out": int(rows_out),
        "inputs": inputs or [],
        "outputs": outputs or [],
        "params": params or {},
        "error": error,
        "git_commit": git_commit(),
    }

    frame = pd.DataFrame(
        [
            {
                "run_id": payload["run_id"],
                "flow": payload["flow"],
                "status": payload["status"],
                "started_at": payload["started_at"],
                "ended_at": payload["ended_at"],
                "rows_in": payload["rows_in"],
                "rows_out": payload["rows_out"],
                "error": payload["error"],
                "git_commit": payload["git_commit"],
                "inputs": json.dumps(payload["inputs"], ensure_ascii=False),
                "outputs": json.dumps(payload["outputs"], ensure_ascii=False),
                "params": json.dumps(payload["params"], ensure_ascii=False),
            }
        ],
        columns=RUN_COLUMNS,
    )
    _upsert(
        settings,
        "pipeline_runs",
        frame,
        "target.run_id = source.run_id",
        schema=PIPELINE_SCHEMA,
    )
    configure_json_logging()
    _logger.info(
        "pipeline_run_recorded",
        extra={
            "run_id": run_id,
            "event": "pipeline_run_recorded",
            "detail": {
                "flow": flow,
                "status": status,
                "rows_in": int(rows_in),
                "rows_out": int(rows_out),
            },
        },
    )

    body = json.dumps(payload, indent=2, ensure_ascii=False).encode("utf-8")
    client = s3_client(settings)
    client.put_object(
        Bucket=settings.minio_bucket,
        Key=f"ops/lineage/{run_id}.json",
        Body=body,
        ContentType="application/json",
    )

    path = REPO_ROOT / "lineage" / f"{run_id}.json"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(payload, indent=2, ensure_ascii=False), encoding="utf-8")
    return payload


def read_runs(settings: Settings) -> pd.DataFrame:
    uri = delta_uri(settings, "ops", "pipeline_runs")
    options = storage_options(settings)
    if not DeltaTable.is_deltatable(uri, storage_options=options):
        return pd.DataFrame(columns=RUN_COLUMNS)
    return DeltaTable(uri, storage_options=options).to_pyarrow_table().to_pandas()


def main_runs(argv=None) -> int:
    ap = argparse.ArgumentParser(description="Lihat pipeline_runs")
    ap.add_argument("--limit", type=int, default=20)
    ap.add_argument("--flow")
    ap.add_argument("--json", action="store_true")
    args = ap.parse_args(argv)

    runs = read_runs(Settings.from_env())
    if args.flow:
        runs = runs[runs["flow"] == args.flow]
    if runs.empty:
        print("pipeline_runs belum ada")
        return 0
    runs = runs.sort_values("started_at").tail(args.limit)
    if args.json:
        print(runs.to_json(orient="records", indent=2, date_format="iso"))
        return 0
    print(f"{'run_id':8} {'flow':20} {'status':8} {'in':>6} {'out':>6}  started")
    for _, row in runs.iterrows():
        print(
            f"{str(row['run_id'])[:8]:8} {row['flow']:20} {row['status']:8} "
            f"{row['rows_in']:6} {row['rows_out']:6}  {row['started_at']}"
        )
    return 0


def main_lineage(argv=None) -> int:
    ap = argparse.ArgumentParser(description="Tampilkan lineage satu run")
    ap.add_argument("--run-id", required=True)
    args = ap.parse_args(argv)

    path = REPO_ROOT / "lineage" / f"{args.run_id}.json"
    if path.exists():
        print(path.read_text(encoding="utf-8"))
        return 0

    settings = Settings.from_env()
    client = s3_client(settings)
    try:
        body = client.get_object(
            Bucket=settings.minio_bucket, Key=f"ops/lineage/{args.run_id}.json"
        )["Body"].read()
    except Exception as exc:  # noqa: BLE001
        print(f"lineage {args.run_id} tidak ditemukan: {exc}", file=sys.stderr)
        return 1
    print(body.decode("utf-8"))
    return 0


if __name__ == "__main__":
    sys.exit(main_runs())
