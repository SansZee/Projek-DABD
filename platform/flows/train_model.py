"""Flow C3/C4: training baseline vs HistGradientBoostingRegressor + MLflow Registry."""

from __future__ import annotations

import json
import uuid

from prefect import flow, get_run_logger, task
from prefect.context import get_run_context

from traffic_platform.config import Settings
from traffic_platform.features import FEATURES_DATASET
from traffic_platform.ml_train import train_and_register
from traffic_platform.ops import now_iso, record_run


@task(retries=2, retry_delay_seconds=30, log_prints=True)
def train_model_task(model_name: str = "traffic-forecast", seed: int = 42) -> dict:
    result = train_and_register(
        Settings.from_env(),
        model_name=model_name,
        seed=seed,
    )
    print(
        f"baseline_mae={result['baseline']['mae']:.3f} "
        f"candidate_mae={result['candidate']['mae']:.3f} "
        f"registry={result['registry']['model_name']} v{result['registry']['version']} "
        f"({result['registry']['stage']})"
    )
    return result


@flow(name="train-model")
def train_model_flow(model_name: str = "traffic-forecast", seed: int = 42) -> dict:
    settings = Settings.from_env()
    logger = get_run_logger()
    try:
        run_id = str(get_run_context().flow_run.id)
    except Exception:  # noqa: BLE001
        run_id = str(uuid.uuid4())

    started_at = now_iso()
    try:
        result = train_model_task(model_name=model_name, seed=seed)
        record_run(
            settings,
            run_id=run_id,
            flow="train_model",
            status="success",
            started_at=started_at,
            ended_at=now_iso(),
            rows_in=result["train_rows"] + result["test_rows"],
            rows_out=1,
            inputs=[
                {
                    "dataset": f"gold/{FEATURES_DATASET}",
                    "version": result.get("delta_version"),
                    "rows": result["train_rows"] + result["test_rows"],
                }
            ],
            outputs=[
                {
                    "dataset": f"mlflow/{result['registry']['model_name']}",
                    "version": result["registry"]["version"],
                    "stage": result["registry"]["stage"],
                }
            ],
            params={"model_name": model_name, "seed": seed},
        )
        logger.info("train-model selesai: v%s", result["registry"]["version"])
        return result
    except Exception as exc:  # noqa: BLE001
        record_run(
            settings,
            run_id=run_id,
            flow="train_model",
            status="failed",
            started_at=started_at,
            ended_at=now_iso(),
            rows_in=0,
            rows_out=0,
            error=f"{type(exc).__name__}: {exc}",
            params={"model_name": model_name, "seed": seed},
        )
        raise


if __name__ == "__main__":
    print(json.dumps(train_model_flow(), indent=2, default=str))
