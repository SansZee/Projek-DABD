"""Read-only FastAPI service for the Postgres marts."""

from __future__ import annotations

import os
import time
from collections.abc import Iterator
from datetime import date, datetime

import psycopg
from fastapi import Depends, FastAPI, HTTPException, Query, Request
from fastapi.exceptions import RequestValidationError
from fastapi.openapi.utils import get_openapi
from fastapi.responses import JSONResponse, Response
from pydantic import BaseModel
from prometheus_client import CONTENT_TYPE_LATEST, CollectorRegistry, Counter, Histogram, generate_latest
from psycopg import Connection
from psycopg.rows import dict_row

from traffic_platform.config import Settings

_METRICS = CollectorRegistry()
_REQUESTS = Counter(
    "traffic_api_requests_total",
    "Number of HTTP requests handled by the traffic API.",
    ("method", "path", "status"),
    registry=_METRICS,
)
_LATENCY = Histogram(
    "traffic_api_request_duration_seconds",
    "HTTP request duration in seconds.",
    ("method", "path"),
    registry=_METRICS,
)


class ErrorResponse(BaseModel):
    detail: str


class TrafficRow(BaseModel):
    camera_id: str
    hour_start: datetime
    vehicle_count: int


class ViolationRow(BaseModel):
    camera_id: str
    hour_start: datetime
    rule: str
    kind: str
    count: int


class PredictionRow(BaseModel):
    camera_id: str
    hour_start: datetime
    model_version: str
    predicted_count: float
    predicted_at: datetime


class DQReportRow(BaseModel):
    run_id: str
    checked_at: datetime
    dataset: str
    rule: str
    severity: str
    total: int
    failed: int
    ratio: float
    error_ratio: float
    all_ratio: float
    status: str
    threshold_degraded: float
    threshold_block: float
    note: str | None


class FreshnessRow(BaseModel):
    dataset: str
    max_event_ts: datetime | None
    updated_at: datetime


class QualityResponse(BaseModel):
    date: date
    dq: list[DQReportRow]
    freshness: list[FreshnessRow]


def get_db() -> Iterator[Connection]:
    settings = Settings.from_env()
    user = os.getenv("SVC_API_USER", "svc_api").strip()
    password = os.getenv("SVC_API_PASSWORD", "").strip()
    if not password:
        raise HTTPException(status_code=503, detail="API database credentials are not configured")
    try:
        conn = psycopg.connect(
            host=settings.postgres_host,
            port=settings.postgres_port,
            dbname=settings.postgres_db,
            user=user,
            password=password,
            connect_timeout=5,
            application_name="traffic-api",
            options="-c timezone=Asia/Jakarta",
            row_factory=dict_row,
        )
    except psycopg.OperationalError as exc:
        raise HTTPException(status_code=503, detail="Postgres is unavailable") from exc
    try:
        yield conn
    finally:
        conn.close()


def validate_time_range(start: datetime, end: datetime) -> None:
    if start.utcoffset() is None or end.utcoffset() is None:
        raise HTTPException(
            status_code=400,
            detail="Parameter 'from' dan 'to' harus memiliki offset zona waktu.",
        )
    if start >= end:
        raise HTTPException(
            status_code=400,
            detail="Parameter 'from' harus lebih awal dari 'to'; 'to' bersifat eksklusif.",
        )


app = FastAPI(
    title="Traffic Mart API",
    version="0.1.0",
    description=(
        "API read-only untuk mart lalu lintas. Rentang waktu menggunakan ISO 8601 "
        "dengan offset; batas `from` inklusif dan `to` eksklusif."
    ),
)


@app.middleware("http")
async def collect_metrics(request: Request, call_next):
    started = time.perf_counter()
    status = "500"
    try:
        response = await call_next(request)
        status = str(response.status_code)
        return response
    finally:
        if request.url.path != "/metrics":
            _REQUESTS.labels(request.method, request.url.path, status).inc()
            _LATENCY.labels(request.method, request.url.path).observe(
                time.perf_counter() - started
            )


@app.exception_handler(RequestValidationError)
async def invalid_request_handler(_request: Request, _exc: RequestValidationError):
    return JSONResponse(
        status_code=400,
        content={"detail": "Format atau parameter request tidak valid."},
    )


@app.get(
    "/api/v1/traffic",
    response_model=list[TrafficRow],
    responses={400: {"model": ErrorResponse, "description": "Rentang waktu tidak valid."}},
    summary="Agregat kendaraan per jam",
)
def get_traffic(
    from_: datetime = Query(alias="from", description="ISO 8601, inklusif, wajib ber-offset."),
    to: datetime = Query(description="ISO 8601, eksklusif, wajib ber-offset."),
    camera_id: str | None = Query(default=None, min_length=1),
    conn: Connection = Depends(get_db),
):
    validate_time_range(from_, to)
    conditions = ["hour_start >= %s", "hour_start < %s"]
    params: list[object] = [from_, to]
    if camera_id is not None:
        conditions.append("camera_id = %s")
        params.append(camera_id)
    query = (
        "SELECT camera_id, hour_start, vehicle_count "
        "FROM mart.mart_traffic_hourly WHERE "
        + " AND ".join(conditions)
        + " ORDER BY hour_start, camera_id"
    )
    return conn.execute(query, params).fetchall()


@app.get(
    "/api/v1/violations",
    response_model=list[ViolationRow],
    responses={400: {"model": ErrorResponse, "description": "Rentang waktu tidak valid."}},
    summary="Agregat pelanggaran per jam",
)
def get_violations(
    from_: datetime = Query(alias="from", description="ISO 8601, inklusif, wajib ber-offset."),
    to: datetime = Query(description="ISO 8601, eksklusif, wajib ber-offset."),
    camera_id: str | None = Query(default=None, min_length=1),
    kind: str | None = Query(default=None, min_length=1),
    conn: Connection = Depends(get_db),
):
    validate_time_range(from_, to)
    conditions = ["hour_start >= %s", "hour_start < %s"]
    params: list[object] = [from_, to]
    if camera_id is not None:
        conditions.append("camera_id = %s")
        params.append(camera_id)
    if kind is not None:
        conditions.append("kind = %s")
        params.append(kind)
    query = (
        "SELECT camera_id, hour_start, rule, kind, count "
        "FROM mart.mart_violation_hourly WHERE "
        + " AND ".join(conditions)
        + " ORDER BY hour_start, camera_id, rule, kind"
    )
    return conn.execute(query, params).fetchall()


@app.get(
    "/api/v1/predictions",
    response_model=list[PredictionRow],
    responses={400: {"model": ErrorResponse, "description": "Rentang waktu tidak valid."}},
    summary="Prediksi per kamera dan jam",
)
def get_predictions(
    from_: datetime = Query(alias="from", description="ISO 8601, inklusif, wajib ber-offset."),
    to: datetime = Query(description="ISO 8601, eksklusif, wajib ber-offset."),
    camera_id: str | None = Query(default=None, min_length=1),
    conn: Connection = Depends(get_db),
):
    validate_time_range(from_, to)
    conditions = ["hour_start >= %s", "hour_start < %s"]
    params: list[object] = [from_, to]
    if camera_id is not None:
        conditions.append("camera_id = %s")
        params.append(camera_id)
    query = (
        "SELECT camera_id, hour_start, model_version, predicted_count, predicted_at "
        "FROM mart.mart_predictions WHERE "
        + " AND ".join(conditions)
        + " ORDER BY hour_start, camera_id, model_version"
    )
    return conn.execute(query, params).fetchall()


@app.get(
    "/api/v1/quality",
    response_model=QualityResponse,
    responses={400: {"model": ErrorResponse, "description": "Tanggal tidak valid."}},
    summary="Laporan DQ harian dan freshness saat ini",
)
def get_quality(
    target_date: date = Query(alias="date"),
    conn: Connection = Depends(get_db),
):
    dq = conn.execute(
        """
        SELECT run_id, checked_at, dataset, rule, severity, total, failed, ratio,
               error_ratio, all_ratio, status, threshold_degraded, threshold_block, note
        FROM (
            SELECT run_id, checked_at, dataset, rule, severity, total, failed, ratio,
                   error_ratio, all_ratio, status, threshold_degraded, threshold_block,
                   note,
                   row_number() OVER (
                       PARTITION BY dataset, rule
                       ORDER BY checked_at DESC, run_id DESC
                   ) AS recency
            FROM ops.dq_report
            WHERE checked_at >= (%s::date::timestamp AT TIME ZONE 'Asia/Jakarta')
              AND checked_at < (((%s::date + 1)::timestamp) AT TIME ZONE 'Asia/Jakarta')
        ) AS daily_dq
        WHERE recency = 1
        ORDER BY dataset, rule
        """,
        (target_date, target_date),
    ).fetchall()
    freshness = conn.execute(
        """
        SELECT dataset, max_event_ts, updated_at
        FROM mart.mart_freshness
        ORDER BY dataset
        """
    ).fetchall()
    return {"date": target_date, "dq": dq, "freshness": freshness}


@app.get("/health", summary="Liveness dan konektivitas Postgres")
def health(conn: Connection = Depends(get_db)):
    conn.execute("SELECT 1")
    return {"status": "ok", "database": "ok"}


@app.get("/metrics", include_in_schema=False)
def metrics():
    return Response(generate_latest(_METRICS), media_type=CONTENT_TYPE_LATEST)


def _openapi():
    if app.openapi_schema:
        return app.openapi_schema
    schema = get_openapi(
        title=app.title,
        version=app.version,
        description=app.description,
        routes=app.routes,
    )
    for path in schema["paths"].values():
        for operation in path.values():
            operation.get("responses", {}).pop("422", None)
    app.openapi_schema = schema
    return schema


app.openapi = _openapi
