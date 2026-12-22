"""Flow B3: ingest 3 sumber batch ke Bronze + manifest.

Deployment dijalankan worker Prefect; lihat platform/prefect.yaml.
Tanpa Prefect server pun bisa: `uv run python flows/ingest_batch.py`.
"""

from __future__ import annotations

import json

from prefect import flow, get_run_logger, task
from prefect.context import get_run_context

from traffic_platform.bronze import write_snapshot
from traffic_platform.config import Settings
from traffic_platform.ops import now_iso, record_run
from traffic_platform.sources import ACTIVE_ADM4, fetch_calendar, fetch_registry, fetch_weather


def current_run_id() -> str:
    try:
        return str(get_run_context().flow_run.id)
    except Exception:  # noqa: BLE001 - di luar konteks Prefect
        return "local"


@task(retries=3, retry_delay_seconds=60, log_prints=True)
def ingest_registry(run_id: str) -> dict:
    manifest = write_snapshot(Settings.from_env(), fetch_registry(), run_id)
    print(
        f"registry  {manifest['status']:16} rows={manifest['row_count']:>4} "
        f"batch={manifest['batch_id'][:12]}"
    )
    return manifest


@task(retries=3, retry_delay_seconds=60, log_prints=True)
def ingest_weather(run_id: str) -> list[dict]:
    settings = Settings.from_env()
    manifests = []
    for adm4 in ACTIVE_ADM4:
        manifest = write_snapshot(settings, fetch_weather(adm4), run_id)
        print(
            f"weather   {manifest['status']:16} rows={manifest['row_count']:>4} "
            f"adm4={adm4} batch={manifest['batch_id'][:12]}"
        )
        manifests.append(manifest)
    return manifests


@task(retries=3, retry_delay_seconds=60, log_prints=True)
def ingest_calendar(run_id: str) -> dict:
    manifest = write_snapshot(Settings.from_env(), fetch_calendar(), run_id)
    print(
        f"calendar  {manifest['status']:16} rows={manifest['row_count']:>4} "
        f"batch={manifest['batch_id'][:12]}"
    )
    return manifest


@flow(name="ingest-batch")
def ingest_batch() -> dict:
    settings = Settings.from_env()
    run_id = current_run_id()
    started = now_iso()
    logger = get_run_logger()
    logger.info("ingest 3 sumber batch, run_id=%s", run_id)

    try:
        result = {
            "registry": ingest_registry(run_id),
            "weather": ingest_weather(run_id),
            "calendar": ingest_calendar(run_id),
        }
        manifests = [result["registry"], *result["weather"], result["calendar"]]
        inputs = [
            {
                "dataset": f"source/{m['source']}",
                "endpoint": m["endpoint"],
                "partition": m.get("partition", ""),
            }
            for m in manifests
        ]
        outputs = [
            {
                "dataset": f"bronze/batch/{m['source']}",
                "partition": m.get("partition", ""),
                "batch_id": m["batch_id"],
                "checksum": m["checksum"],
                "rows": m["row_count"],
                "status": m["status"],
            }
            for m in manifests
        ]
        statuses = [m["status"] for m in manifests]
        totals = sum(m["row_count"] for m in manifests)
        record_run(
            settings,
            run_id=run_id,
            flow="ingest_batch",
            status="success",
            started_at=started,
            ended_at=now_iso(),
            rows_in=totals,
            rows_out=totals,
            inputs=inputs,
            outputs=outputs,
            params={"sources": ["registry", "weather", "calendar"],
                    "new_rows": sum(m["row_count"] for m in manifests if m["status"] == "ingested")},
        )
        logger.info("selesai: %s", ", ".join(statuses))
        return result
    except Exception as exc:  # noqa: BLE001
        record_run(
            settings,
            run_id=run_id,
            flow="ingest_batch",
            status="failed",
            started_at=started,
            ended_at=now_iso(),
            rows_in=0,
            rows_out=0,
            error=f"{type(exc).__name__}: {exc}",
        )
        raise


if __name__ == "__main__":
    print(json.dumps(ingest_batch(), indent=2, ensure_ascii=False))
