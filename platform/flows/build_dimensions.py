"""Flow B4: bangun dim_camera/weather/calendar di Silver dengan MERGE SCD-1."""

from __future__ import annotations

import json

from prefect import flow, get_run_logger, task

from traffic_platform.config import Settings
from traffic_platform.dimensions import build_calendar, build_camera, build_weather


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
    logger = get_run_logger()
    result = {
        "dim_camera": build_camera_task(),
        "dim_weather": build_weather_task(),
        "dim_calendar": build_calendar_task(),
    }
    logger.info(
        "selesai: %s",
        ", ".join(f"{name}={info['rows']}" for name, info in result.items()),
    )
    return result


if __name__ == "__main__":
    print(json.dumps(build_dimensions(), indent=2, ensure_ascii=False))
