"""Path dan opsi storage untuk Delta di MinIO/S3-compatible."""

from __future__ import annotations

from .config import Settings

LAYERS = ("bronze", "silver", "gold")


def storage_options(settings: Settings) -> dict[str, str]:
    """Opsi yang dipakai delta-rs (dan nanti Spark) untuk MinIO lokal."""
    return {
        "AWS_ACCESS_KEY_ID": settings.minio_access_key,
        "AWS_SECRET_ACCESS_KEY": settings.minio_secret_key,
        "AWS_ENDPOINT_URL": settings.minio_endpoint,
        "AWS_ALLOW_HTTP": "true",
        "AWS_REGION": "us-east-1",
        # MinIO tidak mendukung conditional put S3 penuh.
        "AWS_S3_ALLOW_UNSAFE_RENAME": "true",
    }


def delta_uri(settings: Settings, layer: str, dataset: str) -> str:
    return f"s3://{settings.minio_bucket}/{layer}/{dataset}"


def ml_delta_uri(settings: Settings, layer: str, dataset: str) -> str:
    bucket = settings.ml_output_bucket or settings.minio_bucket
    return f"s3://{bucket}/{layer}/{dataset}"
