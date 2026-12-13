"""Internal Alertmanager webhook receiver with an append-only PostgreSQL timeline."""

from __future__ import annotations

import hmac
import logging
import os
from contextlib import asynccontextmanager
from datetime import datetime
from pathlib import Path
from typing import Annotated, Callable, Literal

import psycopg
from fastapi import FastAPI, Header, HTTPException, status
from prometheus_client import make_asgi_app
from pydantic import BaseModel, ConfigDict, Field, field_validator
from psycopg.types.json import Jsonb

from traffic_platform.structured_logging import configure_json_logging

_logger = logging.getLogger(__name__)
_ALLOWED_LABELS = {
    "alertname",
    "severity",
    "owner",
    "flow",
    "topic",
    "job",
    "instance",
}
_ALLOWED_ANNOTATIONS = {"summary", "description", "runbook"}
_INSERT_ALERT = """
    INSERT INTO ops.alerts (
        fingerprint,
        alertname,
        status,
        severity,
        starts_at,
        ends_at,
        labels,
        annotations
    )
    VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
    ON CONFLICT (fingerprint, status, starts_at) DO NOTHING
"""


class AlertmanagerAlert(BaseModel):
    model_config = ConfigDict(extra="ignore", populate_by_name=True)

    status: Literal["firing", "resolved"]
    labels: dict[str, str]
    annotations: dict[str, str] = Field(default_factory=dict)
    starts_at: datetime = Field(alias="startsAt")
    ends_at: datetime | None = Field(default=None, alias="endsAt")
    fingerprint: str = Field(min_length=1)

    @field_validator("labels")
    @classmethod
    def require_alert_name(cls, labels: dict[str, str]) -> dict[str, str]:
        if not labels.get("alertname"):
            raise ValueError("alert labels must include alertname")
        return labels


class AlertmanagerWebhook(BaseModel):
    model_config = ConfigDict(extra="ignore")

    alerts: list[AlertmanagerAlert]


def _read_webhook_token() -> str:
    token_file = os.getenv("ALERT_WEBHOOK_TOKEN_FILE", "/run/secrets/alert_webhook_token")
    try:
        token = Path(token_file).read_text(encoding="utf-8").strip()
    except OSError as exc:
        raise RuntimeError("Alert webhook token file is unavailable") from exc
    if not token:
        raise RuntimeError("Alert webhook token file is empty")
    if len(token) < 32:
        raise RuntimeError("Alert webhook token must be at least 32 characters")
    return token


def _alert_parameters(alert: AlertmanagerAlert) -> tuple[object, ...]:
    labels = {key: value for key, value in alert.labels.items() if key in _ALLOWED_LABELS}
    annotations = {
        key: value
        for key, value in alert.annotations.items()
        if key in _ALLOWED_ANNOTATIONS
    }
    return (
        alert.fingerprint,
        alert.labels["alertname"],
        alert.status,
        alert.labels.get("severity", "unknown"),
        alert.starts_at,
        alert.ends_at if alert.status == "resolved" else None,
        Jsonb(labels),
        Jsonb(annotations),
    )


def persist_alert_events(alerts: list[AlertmanagerAlert]) -> None:
    with psycopg.connect(
        host=os.getenv("POSTGRES_HOST", "postgres"),
        port=int(os.getenv("POSTGRES_PORT", "5432")),
        dbname=os.getenv("POSTGRES_DB", "traffic"),
        user=os.getenv("SVC_ALERT_RECEIVER_USER", "svc_alert_receiver"),
        password=os.environ["SVC_ALERT_RECEIVER_PASSWORD"],
        connect_timeout=5,
        application_name="traffic-alert-receiver",
    ) as connection:
        with connection.cursor() as cursor:
            cursor.executemany(_INSERT_ALERT, [_alert_parameters(alert) for alert in alerts])


def create_app(
    webhook_token: str | None = None,
    persister: Callable[[list[AlertmanagerAlert]], None] = persist_alert_events,
) -> FastAPI:
    @asynccontextmanager
    async def lifespan(app: FastAPI):
        configure_json_logging("alert-receiver")
        app.state.webhook_token = webhook_token or _read_webhook_token()
        yield

    app = FastAPI(
        title="Traffic Alert Receiver",
        docs_url=None,
        redoc_url=None,
        lifespan=lifespan,
    )
    app.mount("/metrics", make_asgi_app())

    @app.get("/health", include_in_schema=False)
    def health() -> dict[str, str]:
        return {"status": "ok"}

    @app.post("/api/v1/alerts", status_code=status.HTTP_202_ACCEPTED)
    def receive_alerts(
        payload: AlertmanagerWebhook,
        authorization: Annotated[str | None, Header()] = None,
    ) -> dict[str, int]:
        scheme, separator, supplied_token = (authorization or "").partition(" ")
        expected_token: str = app.state.webhook_token
        if (
            not separator
            or scheme.lower() != "bearer"
            or not hmac.compare_digest(supplied_token, expected_token)
        ):
            raise HTTPException(
                status_code=status.HTTP_401_UNAUTHORIZED,
                detail="Invalid webhook credentials",
                headers={"WWW-Authenticate": "Bearer"},
            )
        if not payload.alerts:
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail="Webhook payload must contain at least one alert",
            )

        try:
            persister(payload.alerts)
        except psycopg.Error:
            _logger.exception(
                "alert_timeline_persist_failed",
                extra={
                    "event": "alert_timeline_persist_failed",
                    "detail": {"alert_count": len(payload.alerts)},
                },
            )
            raise HTTPException(
                status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
                detail="Alert timeline is temporarily unavailable",
            ) from None

        for alert in payload.alerts:
            _logger.info(
                "alert_lifecycle_event_persisted",
                extra={
                    "event": "alert_lifecycle_event_persisted",
                    "detail": {
                        "alertname": alert.labels["alertname"],
                        "status": alert.status,
                        "severity": alert.labels.get("severity", "unknown"),
                        "fingerprint": alert.fingerprint,
                    },
                },
            )
        return {"accepted": len(payload.alerts)}

    return app


app = create_app()
