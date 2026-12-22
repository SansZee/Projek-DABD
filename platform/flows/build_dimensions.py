"""Flow B4: bangun dim_camera/weather/calendar di Silver dengan MERGE SCD-1."""

from __future__ import annotations

import json

from prefect import flow, get_run_logger, task
from prefect.context import get_run_context

from traffic_platform.config import Settings
from traffic_platform.dimensions import build_calendar, build_camera, build_weather, latest_manifests
from traffic_platform.ops import now_iso, record_run


def current_run_id() -> str:
    try:
        return str(get_run_context().flow_run.id)
    except Exception:  # noqa: BLE001
        return "local"


def _log(name: str, result: dict) -> dict:
    status = "created" if result["created"] else ("skipped" if result["skipped"] else "merged")
    print(f"{name:13} rows={result['rows']:>5} status={status}")
    return result


@task(retries=2, retry_delay_seconds=30, log_prints=True)
def build_camera_task() -> dict:
    return _log("dim_camera", build_camera(Settings.from_env()))


@task(retries=2, retry_delay_seconds=30, log_prints=True)
def build_weather_task() -> dict:
    return _log("dim_weather", build_weather(Settings.from_env()))


@task(retries=2, retry_delay_seconds=30, log_prints=True)
def build_calendar_task() -> dict:
    return _log("dim_calendar", build_calendar(Settings.from_env()))


@flow(name="build-dimensions")
def build_dimensions() -> dict:
    settings = Settings.from_env()
    run_id = current_run_id()
    started = now_iso()
    logger = get_run_logger()

    try:
        result = {
            "dim_camera": build_camera_task(),
            "dim_weather": build_weather_task(),
            "dim_calendar": build_calendar_task(),
        }
        inputs = []
        for source in ("registry", "weather", "calendar"):
            for snapshot in latest_manifests(settings, source):
                inputs.append(
                    {
                        "dataset": f"bronze/batch/{source}",
                        "partition": snapshot.get("partition", ""),
                        "batch_id": snapshot["batch_id"],
                        "source_run_id": snapshot.get("run_id"),
                        "rows": snapshot["row_count"],
                    }
                )
        outputs = [
            {
                "dataset": f"silver/{name}",
                "rows": info["rows"],
                "version": info.get("version"),
            }
            for name, info in result.items()
        ]
        record_run(
            settings,
            run_id=run_id,
            flow="build_dimensions",
            status="success",
            started_at=started,
            ended_at=now_iso(),
            rows_in=sum(item["rows"] for item in inputs),
            rows_out=sum(item["rows"] for item in outputs),
            inputs=inputs,
            outputs=outputs,
        )
        logger.info(
            "selesai: %s",
            ", ".join(f"{name}={info['rows']}" for name, info in result.items()),
        )
        return result
    except Exception as exc:  # noqa: BLE001
        record_run(
            settings,
            run_id=run_id,
            flow="build_dimensions",
            status="failed",
            started_at=started,
            ended_at=now_iso(),
            rows_in=0,
            rows_out=0,
            error=f"{type(exc).__name__}: {exc}",
        )
        raise


if __name__ == "__main__":
    print(json.dumps(build_dimensions(), indent=2, ensure_ascii=False))
