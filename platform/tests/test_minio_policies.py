import json
from pathlib import Path


_POLICY_DIR = Path(__file__).resolve().parents[1] / "minio" / "policies"


def _statements(name):
    policy = json.loads((_POLICY_DIR / name).read_text(encoding="utf-8"))
    return policy["Statement"]


def _allows(statements, action, resource):
    return any(
        statement["Effect"] == "Allow"
        and action in statement["Action"]
        and resource in statement["Resource"]
        for statement in statements
    )


def test_prefect_can_back_up_all_traffic_but_cannot_write_stream_state():
    statements = _statements("prefect.json")

    assert _allows(statements, "s3:ListBucket", "arn:aws:s3:::traffic")
    assert _allows(statements, "s3:GetObject", "arn:aws:s3:::traffic/*")
    assert _allows(
        statements, "s3:PutObject", "arn:aws:s3:::traffic/bronze/batch/*"
    )
    assert not _allows(
        statements, "s3:PutObject", "arn:aws:s3:::traffic/checkpoints/*"
    )
    assert not _allows(statements, "s3:DeleteObject", "arn:aws:s3:::traffic/dlq/*")
    for bucket in ("traffic-backup", "traffic-restore"):
        assert _allows(statements, "s3:GetObject", f"arn:aws:s3:::{bucket}/*")
        assert _allows(statements, "s3:PutObject", f"arn:aws:s3:::{bucket}/*")


def test_mlflow_is_limited_to_its_artifact_prefix():
    statements = _statements("mlflow.json")

    assert _allows(statements, "s3:ListBucket", "arn:aws:s3:::mlflow")
    assert _allows(
        statements, "s3:PutObject", "arn:aws:s3:::mlflow/artifacts/*"
    )
    assert not _allows(statements, "s3:GetObject", "arn:aws:s3:::traffic/*")


def test_spark_policy_covers_stream_paths_without_other_buckets():
    statements = _statements("spark.json")

    for prefix in ("bronze", "silver", "gold", "dlq", "checkpoints"):
        resource = f"arn:aws:s3:::traffic/{prefix}/*"
        assert _allows(statements, "s3:GetObject", resource)
        assert _allows(statements, "s3:PutObject", resource)
    assert not _allows(statements, "s3:PutObject", "arn:aws:s3:::traffic-backup/*")


def test_monitor_policy_is_read_only_on_bronze_offset_checkpoint():
    statements = _statements("monitor-checkpoints.json")

    assert _allows(statements, "s3:ListBucket", "arn:aws:s3:::traffic")
    assert _allows(
        statements,
        "s3:GetObject",
        "arn:aws:s3:::traffic/checkpoints/bronze/offsets/*",
    )
    assert not _allows(
        statements,
        "s3:GetObject",
        "arn:aws:s3:::traffic/checkpoints/silver/offsets/*",
    )
    assert not _allows(
        statements,
        "s3:PutObject",
        "arn:aws:s3:::traffic/checkpoints/bronze/offsets/*",
    )
    assert not _allows(
        statements,
        "s3:DeleteObject",
        "arn:aws:s3:::traffic/checkpoints/bronze/offsets/*",
    )
