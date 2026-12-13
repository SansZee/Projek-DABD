from pathlib import Path

import pytest

from traffic_platform.config import Settings
from traffic_platform.retention import _load_cleanup_statements, _validate_local_target


def test_cleanup_loader_rejects_unapproved_delete_target(tmp_path: Path):
    source = (
        Path(__file__).resolve().parents[1]
        / "ops"
        / "retention_cleanup.sql"
    )
    script = source.read_text(encoding="utf-8").replace(
        "COMMIT;",
        "DELETE FROM mart.mart_freshness;\nCOMMIT;",
    )
    unsafe_script = tmp_path / "unsafe_cleanup.sql"
    unsafe_script.write_text(script, encoding="utf-8")

    with pytest.raises(ValueError, match="five DELETE|approved historical marts"):
        _load_cleanup_statements(unsafe_script)


def test_cleanup_loader_requires_api_audit_retention(tmp_path: Path):
    source = (
        Path(__file__).resolve().parents[1]
        / "ops"
        / "retention_cleanup.sql"
    )
    script = source.read_text(encoding="utf-8").replace(
        "DELETE FROM ops.api_audit\nWHERE ts < now() - INTERVAL '365 days';\n\n",
        "",
    )
    missing_audit_cleanup = tmp_path / "missing_audit_cleanup.sql"
    missing_audit_cleanup.write_text(script, encoding="utf-8")

    with pytest.raises(ValueError, match="five DELETE|approved historical marts"):
        _load_cleanup_statements(missing_audit_cleanup)


def test_retention_flow_refuses_non_local_database_target():
    settings = Settings(
        kafka_bootstrap="",
        topic_violation="",
        topic_vehicle="",
        topic_dlq="",
        kafka_group_id="",
        minio_endpoint="",
        minio_access_key="",
        minio_secret_key="",
        minio_bucket="",
        postgres_host="db.example.internal",
        postgres_port=5432,
        postgres_db="traffic",
        postgres_user="svc_retention",
        postgres_password="",
    )

    with pytest.raises(RuntimeError, match="outside local Compose Postgres"):
        _validate_local_target(settings)
