"""Konfigurasi platform dari environment (`platform/.env`)."""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path

from dotenv import load_dotenv

PLATFORM_DIR = Path(__file__).resolve().parents[2]
REPO_ROOT = PLATFORM_DIR.parent
SCHEMA_DIR = REPO_ROOT / "schema"

load_dotenv(PLATFORM_DIR / ".env")


def _get(name: str, default: str = "") -> str:
    return os.getenv(name, default).strip()


@dataclass(frozen=True)
class Settings:
    kafka_bootstrap: str
    topic_violation: str
    topic_vehicle: str
    topic_dlq: str
    kafka_group_id: str
    minio_endpoint: str
    minio_access_key: str
    minio_secret_key: str
    minio_bucket: str
    postgres_host: str
    postgres_port: int
    postgres_db: str
    postgres_user: str
    postgres_password: str
    mlflow_tracking_uri: str = "http://127.0.0.1:5000"
    mlflow_experiment_name: str = "traffic-forecast"
    ml_output_bucket: str = ""

    @classmethod
    def from_env(cls) -> "Settings":
        minio_bucket = _get("MINIO_BUCKET", "traffic")
        return cls(
            kafka_bootstrap=_get("KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:9092"),
            topic_violation=_get("KAFKA_TOPIC_VIOLATION", "traffic.violation.v1"),
            topic_vehicle=_get("KAFKA_TOPIC_VEHICLE", "traffic.vehicle_seen.v1"),
            topic_dlq=_get("KAFKA_TOPIC_DLQ", "traffic.dlq.v1"),
            kafka_group_id=_get("KAFKA_GROUP_ID"),
            minio_endpoint=_get("MINIO_ENDPOINT", "http://127.0.0.1:9000"),
            minio_access_key=_get("MINIO_ACCESS_KEY", "minioadmin"),
            minio_secret_key=_get("MINIO_SECRET_KEY"),
            minio_bucket=minio_bucket,
            postgres_host=_get("POSTGRES_HOST", "127.0.0.1"),
            postgres_port=int(_get("POSTGRES_PORT", "5432")),
            postgres_db=_get("POSTGRES_DB", "traffic"),
            postgres_user=_get("POSTGRES_USER", "traffic"),
            postgres_password=_get("POSTGRES_PASSWORD"),
            mlflow_tracking_uri=_get("MLFLOW_TRACKING_URI", "http://127.0.0.1:5000"),
            mlflow_experiment_name=_get("MLFLOW_EXPERIMENT_NAME", "traffic-forecast"),
            ml_output_bucket=_get("ML_OUTPUT_BUCKET") or minio_bucket,
        )

    @property
    def postgres_dsn(self) -> str:
        return (
            f"host={self.postgres_host} port={self.postgres_port} "
            f"dbname={self.postgres_db} user={self.postgres_user} "
            f"password={self.postgres_password}"
        )

    def schema_path(self, topic: str) -> Path | None:
        """Path `.avsc` untuk topik Avro; `None` untuk topik tanpa skema (DLQ)."""
        mapping = {
            self.topic_violation: "violation.avsc",
            self.topic_vehicle: "vehicle_seen.avsc",
        }
        name = mapping.get(topic)
        return SCHEMA_DIR / name if name else None
