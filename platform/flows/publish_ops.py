"""Flow B7: publish Delta ops tables ke Postgres `ops.*`."""

from __future__ import annotations

import json
import os

from prefect import flow, get_run_logger, task
from prefect.context import get_run_context

from traffic_platform.config import Settings
from traffic_platform.ops import now_iso, record_run
from traffic_platform.publish_ops import publish


def current_run_id() -> str:
    try:
        return str(get_run_context().flow_run.id)
    except Exception:  # noqa: BLE001
        return "local"


@task(retries=2, retry_delay_seconds=30, log_prints=True)
def publish_task() -> dict:
    settings = Settings.from_env()
    user = os.getenv("SVC_ETL_USER") or settings.postgres_user
    password = os.getenv("SVC_ETL_PASSWORD") or settings.postgres_password
    if not password:
        raise RuntimeError("password Postgres kosong (SVC_ETL_PASSWORD/POSTGRES_PASSWORD)")
    result = publish(
        settings,
        settings.postgres_host,
        settings.postgres_port,
        settings.postgres_db,
        user,
        password,
    )
    print(
        f"published pipeline_runs={result['pipeline_runs']} "
        f"dq_report={result['dq_report']} -> {result['host']}/{result['database']}"
    )
    return result


@flow(name="publish-ops")
def publish_ops_flow() -> dict:
    settings = Settings.from_env()
    run_id = current_run_id()
    started = now_iso()
    logger = get_run_logger()

    try:
        result = publish_task()
        record_run(
            settings,
            run_id=run_id,
            flow="publish_ops",
            status="success",
            started_at=started,
            ended_at=now_iso(),
            rows_in=result["pipeline_runs"] + result["dq_report"],
            rows_out=result["pipeline_runs"] + result["dq_report"],
            inputs=[
                {"dataset": "ops/pipeline_runs", "rows": result["pipeline_runs"]},
                {"dataset": "silver/dq_report", "rows": result["dq_report"]},
            ],
            outputs=[
                {
                    "dataset": "postgres/ops.pipeline_runs",
                    "rows": result["pipeline_runs"],
                },
                {"dataset": "postgres/ops.dq_report", "rows": result["dq_report"]},
            ],
        )
        logger.info("publish ops selesai")
        return result
    except Exception as exc:  # noqa: BLE001
        record_run(
            settings,
            run_id=run_id,
            flow="publish_ops",
            status="failed",
            started_at=started,
            ended_at=now_iso(),
            rows_in=0,
            rows_out=0,
            error=f"{type(exc).__name__}: {exc}",
        )
        raise


if __name__ == "__main__":
    print(json.dumps(publish_ops_flow(), indent=2, ensure_ascii=False, default=str))
