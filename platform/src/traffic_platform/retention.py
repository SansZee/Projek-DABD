"""Least-privilege cleanup of historical Postgres marts and API audit events."""

from __future__ import annotations

import os
import re
from pathlib import Path

import psycopg

from traffic_platform.config import Settings

_CLEANUP_SQL = Path(__file__).resolve().parents[2] / "ops" / "retention_cleanup.sql"
_EXPECTED_DELETE_TARGETS = (
    "mart.mart_traffic_hourly",
    "mart.mart_violation_hourly",
    "mart.mart_camera_daily",
    "mart.mart_predictions",
    "ops.api_audit",
)
_DELETE_TARGET = re.compile(r"^DELETE\s+FROM\s+([\w]+\.[\w]+)\b", re.IGNORECASE)


def _load_cleanup_statements(path: Path = _CLEANUP_SQL) -> list[str]:
    lines = [
        line
        for line in path.read_text(encoding="utf-8").splitlines()
        if line.strip() and not line.lstrip().startswith(("--", "\\"))
    ]
    statements = [
        statement.strip()
        for statement in "\n".join(lines).split(";")
        if statement.strip()
    ]
    if (
        len(statements) != 8
        or statements[0].upper() != "BEGIN"
        or statements[-1].upper() != "COMMIT"
    ):
        raise ValueError(
            "Cleanup SQL must contain one transaction with five DELETE statements"
        )
    if statements[1].upper() != "SET LOCAL TIME ZONE 'ASIA/JAKARTA'":
        raise ValueError("Cleanup SQL must use Asia/Jakarta for retention cutoffs")

    delete_targets = []
    for statement in statements[2:-1]:
        match = _DELETE_TARGET.match(statement)
        if not match:
            raise ValueError("Cleanup SQL contains an unexpected statement")
        delete_targets.append(match.group(1).lower())
    if tuple(delete_targets) != _EXPECTED_DELETE_TARGETS:
        raise ValueError("Cleanup SQL targets do not match the approved historical marts")
    return statements


def _validate_local_target(settings: Settings) -> None:
    target = (settings.postgres_host, settings.postgres_port, settings.postgres_db)
    if target != ("postgres", 5432, "traffic"):
        raise RuntimeError(
            "Refusing retention cleanup outside local Compose Postgres "
            "(postgres:5432/traffic)"
        )


def cleanup_retention_marts(settings: Settings) -> dict[str, object]:
    _validate_local_target(settings)
    password = os.getenv("SVC_RETENTION_PASSWORD", "").strip()
    if not password:
        raise RuntimeError("SVC_RETENTION_PASSWORD is required for retention cleanup")

    statements = _load_cleanup_statements()
    deleted_rows: dict[str, int] = {}
    with psycopg.connect(
        host=settings.postgres_host,
        port=settings.postgres_port,
        dbname=settings.postgres_db,
        user="svc_retention",
        password=password,
        connect_timeout=10,
        application_name="prefect-retention-cleanup",
        autocommit=True,
    ) as conn:
        with conn.transaction():
            for statement in statements[1:-1]:
                with conn.cursor() as cur:
                    cur.execute(statement)
                    if statement.upper().startswith("DELETE FROM "):
                        match = _DELETE_TARGET.match(statement)
                        if not match:
                            raise ValueError("Cleanup SQL contains an unexpected DELETE")
                        deleted_rows[match.group(1).lower()] = cur.rowcount

    return {"target": "postgres:5432/traffic", "deleted_rows": deleted_rows}
