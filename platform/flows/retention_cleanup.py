"""Scheduled local cleanup for historical Postgres marts."""

from __future__ import annotations

import json

from prefect import flow, get_run_logger

from traffic_platform.config import Settings
from traffic_platform.retention import cleanup_retention_marts


@flow(name="retention-cleanup")
def retention_cleanup() -> dict[str, object]:
    result = cleanup_retention_marts(Settings.from_env())
    logger = get_run_logger()
    logger.info("retention cleanup selesai: %s", result["deleted_rows"])
    return result


if __name__ == "__main__":
    print(json.dumps(retention_cleanup(), indent=2, ensure_ascii=False))
