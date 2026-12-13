"""Read-only FastAPI service for the Postgres marts."""

from __future__ import annotations

import json
import logging
import os
import time
import uuid
from collections.abc import Iterator
from datetime import date, datetime, time as datetime_time
from urllib.error import HTTPError, URLError
from urllib.parse import quote
from urllib.request import Request as URLRequest, urlopen
from zoneinfo import ZoneInfo

import psycopg
from fastapi import Body, Depends, FastAPI, HTTPException, Query, Request
from fastapi.exceptions import RequestValidationError
from fastapi.openapi.utils import get_openapi
from fastapi.responses import JSONResponse, Response
from pydantic import BaseModel, ConfigDict
from prometheus_client import CONTENT_TYPE_LATEST, CollectorRegistry, Counter, Histogram, generate_latest
from psycopg import Connection
from psycopg.rows import dict_row
from starlette.concurrency import run_in_threadpool

from traffic_platform.auth import Principal, get_current_principal, require_roles
from traffic_platform.config import Settings
from traffic_platform.structured_logging import configure_json_logging

_JAKARTA = ZoneInfo("Asia/Jakarta")
_BASELINE_MODEL_VERSION = "baseline-seasonal-naive"
_ALLOWED_FLOW_DEPLOYMENTS = {
    "ingest-batch": ("ingest-batch", "ingest-batch"),
    "build-dimensions": ("build-dimensions", "build-dimensions"),
    "run-dq": ("run-dq", "run-dq"),
    "publish-ops": ("publish-ops", "publish-ops"),
    "build-features": ("build-features", "build-features"),
    "batch-inference": ("batch-inference", "batch-inference"),
}
_logger = logging.getLogger(__name__)
configure_json_logging("api")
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


class AuditRow(BaseModel):
    audit_id: int
    ts: datetime
    actor: str
    actor_role: str
    method: str
    path: str
    status_code: int
    request_id: uuid.UUID
    detail: dict[str, object]


class FlowTriggerRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")


class FlowTriggerResponse(BaseModel):
    flow_run_id: str
    flow_name: str
    deployment_name: str
    state: str | None


class TrafficRow(BaseModel):
    camera_id: str
    hour_start: datetime
    vehicle_count: int


class CameraDailyRow(BaseModel):
    camera_id: str
    date: date
    vehicles: int
    violations: int
    violation_rate: float | None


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
    is_fallback: bool


class PredictionsResponse(BaseModel):
    items: list[PredictionRow]
    count: int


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


def _write_api_audit(
    *,
    request_id: uuid.UUID,
    actor: str,
    actor_role: str,
    method: str,
    path: str,
    status_code: int,
) -> None:
    settings = Settings.from_env()
    password = os.getenv("SVC_API_PASSWORD", "").strip()
    if not password:
        raise RuntimeError("API database credentials are not configured")
    with psycopg.connect(
        host=settings.postgres_host,
        port=settings.postgres_port,
        dbname=settings.postgres_db,
        user=os.getenv("SVC_API_USER", "svc_api").strip(),
        password=password,
        connect_timeout=5,
        application_name="traffic-api-audit",
    ) as conn:
        conn.execute(
            """
            INSERT INTO ops.api_audit
                (request_id, actor, actor_role, method, path, status_code)
            VALUES (%s, %s, %s, %s, %s, %s)
            """,
            (request_id, actor, actor_role, method, path, status_code),
        )


def _trigger_prefect_deployment(flow_name: str) -> FlowTriggerResponse:
    flow, deployment = _ALLOWED_FLOW_DEPLOYMENTS[flow_name]
    api_url = os.getenv("PREFECT_API_URL", "http://prefect-server:4200/api").rstrip("/")
    deployment_url = (
        f"{api_url}/deployments/name/{quote(flow, safe='')}/"
        f"{quote(deployment, safe='')}"
    )
    try:
        with urlopen(URLRequest(deployment_url, method="GET"), timeout=5) as response:
            deployment_record = json.loads(response.read())
    except HTTPError as exc:
        raise HTTPException(
            status_code=502,
            detail="Prefect menolak permintaan trigger flow.",
        ) from exc
    except (URLError, TimeoutError) as exc:
        raise HTTPException(
            status_code=503,
            detail="Prefect Server tidak tersedia.",
        ) from exc
    except (json.JSONDecodeError, UnicodeDecodeError) as exc:
        raise HTTPException(
            status_code=502,
            detail="Prefect mengembalikan respons deployment yang tidak valid.",
        ) from exc

    deployment_id = (
        deployment_record.get("id") if isinstance(deployment_record, dict) else None
    )
    if not isinstance(deployment_id, str) or not deployment_id:
        raise HTTPException(
            status_code=502,
            detail="Prefect mengembalikan deployment tanpa ID yang valid.",
        )

    url = f"{api_url}/deployments/{quote(deployment_id, safe='')}/create_flow_run"
    request = URLRequest(
        url,
        data=b'{"parameters":{}}',
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    try:
        with urlopen(request, timeout=5) as response:
            flow_run = json.loads(response.read())
    except HTTPError as exc:
        raise HTTPException(
            status_code=502,
            detail="Prefect menolak permintaan trigger flow.",
        ) from exc
    except (URLError, TimeoutError) as exc:
        raise HTTPException(
            status_code=503,
            detail="Prefect Server tidak tersedia.",
        ) from exc
    except (json.JSONDecodeError, UnicodeDecodeError) as exc:
        raise HTTPException(
            status_code=502,
            detail="Prefect mengembalikan respons yang tidak valid.",
        ) from exc

    if not isinstance(flow_run, dict):
        raise HTTPException(
            status_code=502,
            detail="Prefect mengembalikan respons flow run yang tidak valid.",
        )
    flow_run_id = flow_run.get("id")
    if not isinstance(flow_run_id, str):
        raise HTTPException(
            status_code=502,
            detail="Prefect mengembalikan flow run tanpa ID yang valid.",
        )
    state = flow_run.get("state")
    state_type = state.get("type") if isinstance(state, dict) else None
    return FlowTriggerResponse(
        flow_run_id=flow_run_id,
        flow_name=flow,
        deployment_name=deployment,
        state=state_type if isinstance(state_type, str) else None,
    )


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


def parse_prediction_time(value: str | None, name: str) -> datetime | None:
    if value is None:
        return None
    try:
        if len(value) == 10 and value[4] == "-" and value[7] == "-":
            return datetime.combine(date.fromisoformat(value), datetime_time.min, _JAKARTA)
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError as exc:
        raise HTTPException(
            status_code=400,
            detail=f"Parameter '{name}' harus berupa tanggal ISO 8601 atau datetime ber-offset.",
        ) from exc
    if parsed.utcoffset() is None:
        raise HTTPException(
            status_code=400,
            detail=f"Datetime pada parameter '{name}' harus menyertakan offset zona waktu.",
        )
    return parsed


app = FastAPI(
    title="Traffic Mart API",
    version="0.1.0",
    description=(
        "API mart lalu lintas dengan JWT. Rentang waktu menggunakan ISO 8601 "
        "dengan offset; batas `from` inklusif dan `to` eksklusif."
    ),
)


@app.middleware("http")
async def collect_metrics(request: Request, call_next):
    started = time.perf_counter()
    status = "500"
    request_id = uuid.uuid4()
    request.state.actor = "anonymous"
    request.state.actor_role = "anonymous"
    try:
        response = await call_next(request)
        status = str(response.status_code)
        if request.url.path.startswith("/api/v1/"):
            try:
                await run_in_threadpool(
                    _write_api_audit,
                    request_id=request_id,
                    actor=request.state.actor,
                    actor_role=request.state.actor_role,
                    method=request.method,
                    path=request.url.path,
                    status_code=response.status_code,
                )
            except (psycopg.Error, RuntimeError):
                _logger.exception("API audit write failed; failing the request closed")
                response = JSONResponse(
                    status_code=503,
                    content={"detail": "API audit service unavailable"},
                )
                status = "503"
        response.headers["X-Request-ID"] = str(request_id)
        return response
    finally:
        if request.url.path != "/metrics":
            duration = time.perf_counter() - started
            _REQUESTS.labels(request.method, request.url.path, status).inc()
            _LATENCY.labels(request.method, request.url.path).observe(duration)
            _logger.info(
                "http_request_completed",
                extra={
                    "event": "http_request_completed",
                    "detail": {
                        "method": request.method,
                        "path": request.url.path,
                        "status_code": int(status),
                        "duration_seconds": round(duration, 6),
                        "request_id": str(request_id),
                    },
                },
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
    dependencies=[Depends(get_current_principal)],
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
    dependencies=[Depends(get_current_principal)],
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
    "/api/v1/camera-daily",
    response_model=list[CameraDailyRow],
    responses={400: {"model": ErrorResponse, "description": "Rentang tanggal tidak valid."}},
    summary="Agregat kendaraan dan pelanggaran harian per kamera",
    dependencies=[Depends(get_current_principal)],
)
def get_camera_daily(
    from_: date = Query(alias="from", description="Tanggal WIB inklusif, YYYY-MM-DD."),
    to: date = Query(description="Tanggal WIB eksklusif, YYYY-MM-DD."),
    camera_id: str | None = Query(default=None, min_length=1),
    conn: Connection = Depends(get_db),
):
    if from_ >= to:
        raise HTTPException(
            status_code=400,
            detail="'from' harus lebih awal daripada 'to'.",
        )
    conditions = ["date >= %s", "date < %s"]
    params: list[object] = [from_, to]
    if camera_id is not None:
        conditions.append("camera_id = %s")
        params.append(camera_id)
    query = (
        "SELECT camera_id, date, vehicles, violations, violation_rate "
        "FROM mart.mart_camera_daily WHERE "
        + " AND ".join(conditions)
        + " ORDER BY date, camera_id"
    )
    return conn.execute(query, params).fetchall()


@app.get(
    "/api/v1/predictions",
    response_model=PredictionsResponse,
    responses={400: {"model": ErrorResponse, "description": "Filter waktu tidak valid."}},
    summary="Prediksi per kamera dan jam",
    dependencies=[Depends(get_current_principal)],
)
def get_predictions(
    from_: str | None = Query(
        default=None,
        alias="from",
        description="ISO date (WIB) atau datetime ber-offset; inklusif.",
    ),
    to: str | None = Query(
        default=None,
        description="ISO date (WIB) atau datetime ber-offset; eksklusif.",
    ),
    camera_id: str | None = Query(default=None, min_length=1),
    conn: Connection = Depends(get_db),
):
    if (from_ is None) != (to is None):
        raise HTTPException(
            status_code=400,
            detail="Parameter 'from' dan 'to' harus dikirim bersama atau sama-sama dikosongkan.",
        )

    start = parse_prediction_time(from_, "from")
    end = parse_prediction_time(to, "to")
    conditions: list[str] = []
    params: list[object] = []
    if camera_id is not None:
        conditions.append("camera_id = %s")
        params.append(camera_id)
    if start is None and end is None:
        query = (
            "SELECT DISTINCT ON (camera_id) "
            "camera_id, hour_start, model_version, predicted_count, predicted_at "
            "FROM mart.mart_predictions"
        )
        if conditions:
            query += " WHERE " + " AND ".join(conditions)
        query += (
            " ORDER BY camera_id, hour_start DESC, predicted_at DESC, model_version DESC"
        )
    else:
        if start is None or end is None:
            raise HTTPException(
                status_code=400,
                detail="Parameter 'from' dan 'to' harus dikirim bersama atau sama-sama dikosongkan.",
            )
        validate_time_range(start, end)
        conditions.extend(["hour_start >= %s", "hour_start < %s"])
        params.extend([start, end])
        query = (
            "SELECT camera_id, hour_start, model_version, predicted_count, predicted_at "
            "FROM mart.mart_predictions WHERE "
            + " AND ".join(conditions)
            + " ORDER BY hour_start, camera_id, model_version"
        )

    rows = conn.execute(query, params).fetchall()
    items = [
        {
            **row,
            "is_fallback": row["model_version"] == _BASELINE_MODEL_VERSION,
        }
        for row in rows
    ]
    return {"items": items, "count": len(items)}


@app.get(
    "/api/v1/quality",
    response_model=QualityResponse,
    responses={400: {"model": ErrorResponse, "description": "Tanggal tidak valid."}},
    summary="Laporan DQ harian dan freshness saat ini",
    dependencies=[Depends(get_current_principal)],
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


@app.get(
    "/api/v1/admin/audit",
    response_model=list[AuditRow],
    summary="Riwayat audit API (khusus admin)",
)
def get_api_audit(
    limit: int = Query(default=100, ge=1, le=500),
    _principal: Principal = Depends(require_roles("admin")),
    conn: Connection = Depends(get_db),
):
    return conn.execute(
        """
        SELECT audit_id, ts, actor, actor_role, method, path, status_code,
               request_id, detail
        FROM ops.api_audit
        ORDER BY ts DESC, audit_id DESC
        LIMIT %s
        """,
        (limit,),
    ).fetchall()


@app.post(
    "/api/v1/ops/flows/{flow_name}/trigger",
    response_model=FlowTriggerResponse,
    summary="Trigger flow Prefect yang diizinkan",
)
def trigger_flow(
    flow_name: str,
    _body: FlowTriggerRequest | None = Body(default=None),
    _principal: Principal = Depends(require_roles("operator", "admin")),
):
    if flow_name not in _ALLOWED_FLOW_DEPLOYMENTS:
        raise HTTPException(status_code=404, detail="Flow tidak ada dalam allowlist.")
    return _trigger_prefect_deployment(flow_name)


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
    for path_name, path in schema["paths"].items():
        for operation in path.values():
            operation.get("responses", {}).pop("422", None)
            if path_name.startswith("/api/v1/"):
                operation["responses"].setdefault(
                    "401",
                    {"description": "Bearer JWT tidak ada, tidak valid, atau kedaluwarsa."},
                )
                operation["responses"].setdefault(
                    "503",
                    {"description": "Database audit tidak tersedia; request ditolak."},
                )
            if path_name in {
                "/api/v1/admin/audit",
                "/api/v1/ops/flows/{flow_name}/trigger",
            }:
                operation["responses"].setdefault(
                    "403",
                    {"description": "Role tidak memiliki izin untuk operasi ini."},
                )
    app.openapi_schema = schema
    return schema


app.openapi = _openapi
