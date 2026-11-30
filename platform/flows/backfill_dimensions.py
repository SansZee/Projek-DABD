"""Flow B5: backfill dimensi Silver untuk rentang tanggal `start..end`.

Snapshot diambil dari Bronze (bukan fetch ulang), karena API ATCS/BMKG hanya
menyediakan kondisi terkini. Rentang yang sama harus menghasilkan isi yang sama.
"""

from __future__ import annotations

import json

from prefect import flow, get_run_logger, task
from prefect.context import get_run_context

from traffic_platform.config import Settings
from traffic_platform.dimensions import (
    build_calendar,
    build_camera,
    build_weather,
    latest_manifests,
    parse_range,
)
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
def backfill_camera(start: str, end: str) -> dict:
    return _log("dim_camera", build_camera(Settings.from_env(), start, end))


@task(retries=2, retry_delay_seconds=30, log_prints=True)
def backfill_weather(start: str, end: str) -> dict:
    return _log("dim_weather", build_weather(Settings.from_env(), start, end))


@task(retries=2, retry_delay_seconds=30, log_prints=True)
def backfill_calendar(start: str, end: str) -> dict:
    return _log("dim_calendar", build_calendar(Settings.from_env(), start, end))


@flow(name="backfill-dimensions")
def backfill_dimensions(start: str, end: str) -> dict:
    settings = Settings.from_env()
    run_id = current_run_id()
    started = now_iso()
    logger = get_run_logger()
    start, end = parse_range(start, end)
    logger.info("backfill dimensi Silver %s .. %s", start, end)

    try:
        result = {
            "dim_camera": backfill_camera(start, end),
            "dim_weather": backfill_weather(start, end),
            "dim_calendar": backfill_calendar(start, end),
        }
        inputs = []
        for source in ("registry", "weather", "calendar"):
            for snapshot in latest_manifests(settings, source, start, end):
                inputs.append(
                    {
                        "dataset": f"bronze/batch/{source}",
                        "partition": snapshot.get("partition", ""),
                        "batch_id": snapshot["batch_id"],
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
            flow="backfill_dimensions",
            status="success",
            started_at=started,
            ended_at=now_iso(),
            rows_in=sum(item["rows"] for item in inputs),
            rows_out=sum(item["rows"] for item in outputs),
            inputs=inputs,
            outputs=outputs,
            params={"start": start, "end": end},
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
            flow="backfill_dimensions",
            status="failed",
            started_at=started,
            ended_at=now_iso(),
            rows_in=0,
            rows_out=0,
            error=f"{type(exc).__name__}: {exc}",
            params={"start": start, "end": end},
        )
        raise


if __name__ == "__main__":
    import argparse

    ap = argparse.ArgumentParser()
    ap.add_argument("--start", required=True)
    ap.add_argument("--end", required=True)
    args = ap.parse_args()
    print(json.dumps(backfill_dimensions(args.start, args.end), indent=2, ensure_ascii=False))
