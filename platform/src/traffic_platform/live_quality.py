"""Gate dan lineage untuk satu siklus scripts/refresh_live.ps1."""

import argparse
import json
from uuid import UUID

import psycopg
from deltalake import DeltaTable

from .config import REPO_ROOT, Settings
from .dq import DATASET_PATHS, evaluate_gate, run_cross_dataset, run_dataset
from .ops import now_iso, record_run
from .storage import storage_options

SILVER = [f"silver/{path}" for path in DATASET_PATHS.values()]
GOLD = ["gold/" + name for name in (
    "fact_vehicle_pass", "fact_violation", "agg_traffic_15m",
    "agg_violation_hourly", "features_camera_hourly",
)]
MARTS = {
    "mart_traffic_hourly": "/api/v1/traffic",
    "mart_violation_hourly": "/api/v1/violations",
    "mart_camera_daily": "/api/v1/camera-daily",
    "mart_freshness": "/api/v1/quality",
}
STAGES = ("bronze", "silver", "gold", "publish")


def snapshot(settings, paths):
    result = []
    for path in paths:
        table = DeltaTable(f"s3://{settings.minio_bucket}/{path}",
                           storage_options=storage_options(settings))
        result.append({"dataset": path, "version": table.version(), "rows": table.count()})
    return result


def mart_snapshot(settings):
    with psycopg.connect(settings.postgres_dsn, connect_timeout=5) as conn:
        return [
            {"dataset": f"postgres/mart.{name}", "consumer": consumer,
             "rows": conn.execute(f"SELECT count(*) FROM mart.{name}").fetchone()[0]}
            for name, consumer in MARTS.items()
        ]


def previous_run(cycle, stage):
    name = f"{cycle}-{stage}"
    payload = json.loads((REPO_ROOT / "lineage" / f"{name}.json").read_text(encoding="utf-8"))
    if payload["status"] != "success" or payload["run_id"] != name:
        raise RuntimeError(f"Tahap {name} belum lulus")
    if stage == "silver":
        return payload["outputs"] + [
            d for d in payload["inputs"] if d["dataset"].startswith("silver/dim_")
        ]
    return payload["outputs"]


def verify(settings, expected):
    current = snapshot(settings, [d["dataset"] for d in expected])
    if current != expected:
        raise RuntimeError("Versi Delta berubah saat refresh, ulangi dari Silver")


def stage_run(settings, cycle, stage, started_at, checkpoint, failed=False):
    cycle = str(UUID(cycle))
    index = STAGES.index(stage)
    run_id = f"{cycle}-{stage}"
    params = {"cycle": cycle, "checkpoint": checkpoint}
    inputs, outputs, checks = [], [], []
    status, error = "failed", None
    try:
        if index:
            parent = STAGES[index - 1]
            params["parent_run_id"] = f"{cycle}-{parent}"
            inputs = previous_run(cycle, parent)
        else:
            inputs = [{"dataset": f"kafka/{t}"} for t in
                      (settings.topic_violation, settings.topic_vehicle)]
        if failed:
            raise RuntimeError(f"Spark {stage} gagal")
        if stage == "bronze":
            outputs = snapshot(settings, ["bronze"])
        elif stage == "silver":
            verify(settings, inputs)
            silver = snapshot(settings, SILVER)
            inputs += [d for d in silver if d["dataset"].startswith("silver/dim_")]
            outputs = [d for d in silver if not d["dataset"].startswith("silver/dim_")]
            checks = [run_dataset(settings, name, run_id, degraded=0, block=0)
                      for name in DATASET_PATHS]
            verify(settings, silver)
            params["gate"] = evaluate_gate(checks, DATASET_PATHS, block=0)
        elif stage == "gold":
            verify(settings, inputs)
            outputs = snapshot(settings, GOLD)
            checks = [run_cross_dataset(settings, run_id, degraded=0, block=0)]
            verify(settings, outputs)
            params["gate"] = evaluate_gate(checks, ["cross_dataset_facts"], block=0)
        else:
            inputs += [d for d in previous_run(cycle, "silver")
                       if not d["dataset"].startswith("silver/dim_")]
            outputs = mart_snapshot(settings)
        status = "success"
    except Exception as exc:
        error = str(exc) if isinstance(exc, RuntimeError) else type(exc).__name__
        raise
    finally:
        if checks:
            params["checks"] = checks
            if status == "failed":
                params["gate"] = {"status": "blocked"}
        payload = record_run(
            settings, run_id=run_id, flow=f"refresh_{stage}", status=status,
            started_at=started_at, ended_at=now_iso(), inputs=inputs, outputs=outputs,
            rows_in=sum(d.get("rows", 0) for d in inputs),
            rows_out=sum(d["rows"] for d in outputs), params=params, error=error,
        )
        print(json.dumps(payload, ensure_ascii=False))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("stage", choices=STAGES)
    parser.add_argument("--cycle", required=True)
    parser.add_argument("--started", required=True)
    parser.add_argument("--checkpoint", required=True)
    parser.add_argument("--failed", action="store_true")
    args = parser.parse_args()
    stage_run(Settings.from_env(), args.cycle, args.stage, args.started, args.checkpoint, args.failed)


if __name__ == "__main__":
    main()
