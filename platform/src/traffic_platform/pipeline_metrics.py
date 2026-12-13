"""Prometheus exporter for the latest Prefect pipeline run per flow."""

from __future__ import annotations

import logging
import os
import time
from collections.abc import Iterable
from datetime import datetime, timezone

import psycopg
from prometheus_client import Gauge, start_http_server

from traffic_platform.structured_logging import configure_json_logging

_logger = logging.getLogger(__name__)
_RUN_FAILED = Gauge(
    "traffic_pipeline_last_run_failed",
    "Whether the latest recorded run for a flow failed.",
    ("flow",),
)
_RUN_DURATION = Gauge(
    "traffic_pipeline_last_run_duration_seconds",
    "Duration of the latest recorded run for a flow.",
    ("flow",),
)
_RUN_STARTED = Gauge(
    "traffic_pipeline_last_run_started_timestamp_seconds",
    "Start time of the latest recorded run for a flow.",
    ("flow",),
)
_REFRESH_SUCCESS = Gauge(
    "traffic_pipeline_metrics_refresh_success",
    "Whether the pipeline metrics exporter read Postgres successfully.",
)
_REFRESH_TIMESTAMP = Gauge(
    "traffic_pipeline_metrics_refresh_timestamp_seconds",
    "Unix timestamp of the last successful pipeline metrics refresh.",
)


def refresh_pipeline_metrics(rows: Iterable[tuple[str, str, float, datetime]]) -> None:
    _RUN_FAILED.clear()
    _RUN_DURATION.clear()
    _RUN_STARTED.clear()
    for flow, status, duration, started_at in rows:
        _RUN_FAILED.labels(flow).set(1 if status == "failed" else 0)
        _RUN_DURATION.labels(flow).set(max(0.0, duration))
        _RUN_STARTED.labels(flow).set(started_at.timestamp())


def query_latest_runs() -> list[tuple[str, str, float, datetime]]:
    query = """
        SELECT DISTINCT ON (flow)
            flow,
            status,
            GREATEST(
                EXTRACT(EPOCH FROM (COALESCE(ended_at, CURRENT_TIMESTAMP) - started_at)),
                0
            )::double precision AS duration_seconds,
            started_at
        FROM ops.pipeline_runs
        ORDER BY flow, started_at DESC, run_id DESC
    """
    with psycopg.connect(
        host=os.getenv("POSTGRES_HOST", "postgres"),
        port=int(os.getenv("POSTGRES_PORT", "5432")),
        dbname=os.getenv("POSTGRES_DB", "traffic"),
        user=os.getenv("SVC_MONITOR_USER", "svc_monitor"),
        password=os.environ["SVC_MONITOR_PASSWORD"],
        connect_timeout=5,
        application_name="traffic-pipeline-exporter",
    ) as connection:
        with connection.cursor() as cursor:
            cursor.execute(query)
            return cursor.fetchall()


def refresh_once() -> None:
    rows = query_latest_runs()
    refresh_pipeline_metrics(rows)
    _REFRESH_SUCCESS.set(1)
    _REFRESH_TIMESTAMP.set(datetime.now(timezone.utc).timestamp())


def main() -> None:
    configure_json_logging("pipeline-exporter")
    start_http_server(int(os.getenv("METRICS_PORT", "9101")), addr="0.0.0.0")
    while True:
        try:
            refresh_once()
        except psycopg.Error:
            _REFRESH_SUCCESS.set(0)
            _logger.exception(
                "pipeline_metrics_refresh_failed",
                extra={"event": "pipeline_metrics_refresh_failed"},
            )
        time.sleep(float(os.getenv("SCRAPE_INTERVAL_SECONDS", "15")))


if __name__ == "__main__":
    main()
