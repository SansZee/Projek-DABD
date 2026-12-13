"""Flow C1: uji MLflow tracking + artifact MinIO lewat Prefect."""

from __future__ import annotations

import uuid

from prefect import flow, get_run_logger, task
from prefect.context import get_run_context

from traffic_platform.config import Settings
from traffic_platform.ml_tracking import run_hello_experiment
from traffic_platform.ops import now_iso, record_run


@task(retries=2, retry_delay_seconds=5, log_prints=True)
def log_hello_run(experiment_name: str, message: str) -> dict:
    result = run_hello_experiment(
        Settings.from_env(),
        experiment_name=experiment_name,
        message=message,
    )
    print(f"MLflow run_id={result['run_id']} artifacts={result['artifacts']}")
    return result


@flow(name="mlflow-hello")
def mlflow_hello(
    experiment_name: str = "traffic-mlflow-hello",
    message: str = "hello-c1",
) -> dict:
    settings = Settings.from_env()
    logger = get_run_logger()
    try:
        run_id = str(get_run_context().flow_run.id)
    except Exception:  # noqa: BLE001
        run_id = str(uuid.uuid4())

    started_at = now_iso()
    try:
        result = log_hello_run(experiment_name, message)
        record_run(
            settings,
            run_id=run_id,
            flow="mlflow_hello",
            status="success",
            started_at=started_at,
            ended_at=now_iso(),
            rows_in=0,
            rows_out=len(result["artifacts"]),
            outputs=[
                {
                    "dataset": "mlflow/artifacts",
                    "run_id": result["run_id"],
                    "artifact_uri": result["artifact_uri"],
                }
            ],
            params={"experiment_name": experiment_name, "message": message},
        )
        logger.info("mlflow-hello selesai: %s", result["run_id"])
        return result
    except Exception as exc:
        record_run(
            settings,
            run_id=run_id,
            flow="mlflow_hello",
            status="failed",
            started_at=started_at,
            ended_at=now_iso(),
            rows_in=0,
            rows_out=0,
            error=str(exc),
            params={"experiment_name": experiment_name, "message": message},
        )
        raise


if __name__ == "__main__":
    print(mlflow_hello())
