"""Flow C2: bangun `gold/features_camera_hourly` dari Gold/Silver + dimensi."""

from __future__ import annotations

import json
import uuid

from prefect import flow, get_run_logger, task
from prefect.context import get_run_context

from traffic_platform.config import Settings
from traffic_platform.features import FEATURES_DATASET, build_features
from traffic_platform.ops import now_iso, record_run


@task(retries=2, retry_delay_seconds=30, log_prints=True)
def build_features_task(source_mode: str = "auto") -> dict:
    result = build_features(Settings.from_env(), source_mode=source_mode)
    if result["skipped"]:
        print(f"{FEATURES_DATASET} dilewati (data traffic kosong)")
    else:
        print(
            f"{FEATURES_DATASET} rows={result['rows']} "
            f"labeled={result['labeled_rows']} source={result['source_used']} "
            f"version={result.get('version')}"
        )
    return result


@flow(name="build-features")
def build_features_flow(source_mode: str = "auto") -> dict:
    settings = Settings.from_env()
    logger = get_run_logger()
    try:
        run_id = str(get_run_context().flow_run.id)
    except Exception:  # noqa: BLE001
        run_id = str(uuid.uuid4())

    started_at = now_iso()
    try:
        result = build_features_task(source_mode=source_mode)
        inputs = result.get("inputs", [])
        outputs = (
            []
            if result["skipped"]
            else [
                {
                    "dataset": f"gold/{FEATURES_DATASET}",
                    "rows": result["rows"],
                    "labeled_rows": result["labeled_rows"],
                    "version": result.get("version"),
                }
            ]
        )
        record_run(
            settings,
            run_id=run_id,
            flow="build_features",
            status="success",
            started_at=started_at,
            ended_at=now_iso(),
            rows_in=sum(item.get("rows", 0) for item in inputs),
            rows_out=result.get("rows", 0),
            inputs=inputs,
            outputs=outputs,
            params={"source_mode": source_mode},
        )
        logger.info("build-features selesai: rows=%s", result.get("rows", 0))
        return result
    except Exception as exc:  # noqa: BLE001
        record_run(
            settings,
            run_id=run_id,
            flow="build_features",
            status="failed",
            started_at=started_at,
            ended_at=now_iso(),
            rows_in=0,
            rows_out=0,
            error=f"{type(exc).__name__}: {exc}",
            params={"source_mode": source_mode},
        )
        raise


if __name__ == "__main__":
    print(json.dumps(build_features_flow(), indent=2, ensure_ascii=False))
