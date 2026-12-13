"""Flow C5/C6: batch inference per jam -> `gold/prediction` (+ opsional Postgres mart)."""

from __future__ import annotations

import json
import uuid

from prefect import flow, get_run_logger, task
from prefect.context import get_run_context

from traffic_platform.config import Settings
from traffic_platform.features import FEATURES_DATASET
from traffic_platform.ml_inference import run_batch_inference
from traffic_platform.ops import now_iso, record_run


@task(retries=2, retry_delay_seconds=30, log_prints=True)
def batch_inference_task(
    latest_only: bool = True,
    min_history_days: float = 14.0,
    model_name: str = "traffic-forecast",
    publish_postgres: bool = False,
) -> dict:
    result = run_batch_inference(
        Settings.from_env(),
        latest_only=latest_only,
        min_history_days=min_history_days,
        model_name=model_name,
        publish_postgres=publish_postgres,
    )
    if result.get("skipped"):
        print(f"batch_inference dilewati ({result.get('reason')})")
    else:
        print(
            f"prediction rows={result['rows']} ok={result['ok']} "
            f"fallback={result['fallback']} rejected={result['rejected']}"
        )
    return result


@flow(name="batch-inference")
def batch_inference_flow(
    latest_only: bool = True,
    min_history_days: float = 14.0,
    model_name: str = "traffic-forecast",
    publish_postgres: bool = False,
) -> dict:
    settings = Settings.from_env()
    logger = get_run_logger()
    try:
        run_id = str(get_run_context().flow_run.id)
    except Exception:  # noqa: BLE001
        run_id = str(uuid.uuid4())

    started_at = now_iso()
    try:
        result = batch_inference_task(
            latest_only=latest_only,
            min_history_days=min_history_days,
            model_name=model_name,
            publish_postgres=publish_postgres,
        )
        rows_written = result.get("rows_written", 0)
        outputs = (
            []
            if result.get("skipped")
            else [
                {
                    "dataset": "gold/prediction",
                    "rows": result["rows"],
                    "version": result.get("version"),
                }
            ]
        )
        record_run(
            settings,
            run_id=run_id,
            flow="batch_inference",
            status="success",
            started_at=started_at,
            ended_at=now_iso(),
            rows_in=rows_written,
            rows_out=rows_written,
            inputs=[
                {
                    "dataset": f"gold/{FEATURES_DATASET}",
                    "version": result.get("features_version"),
                }
            ],
            outputs=outputs,
            params={
                "latest_only": latest_only,
                "min_history_days": min_history_days,
                "model_name": model_name,
                "publish_postgres": publish_postgres,
            },
        )
        logger.info("batch-inference selesai: rows=%s", result.get("rows", 0))
        return result
    except Exception as exc:  # noqa: BLE001
        record_run(
            settings,
            run_id=run_id,
            flow="batch_inference",
            status="failed",
            started_at=started_at,
            ended_at=now_iso(),
            rows_in=0,
            rows_out=0,
            error=f"{type(exc).__name__}: {exc}",
            params={"model_name": model_name},
        )
        raise


if __name__ == "__main__":
    print(json.dumps(batch_inference_flow(), indent=2, default=str))
