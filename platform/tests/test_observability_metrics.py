from datetime import datetime, timezone
import logging

import pytest

from traffic_platform.pipeline_metrics import refresh_pipeline_metrics
from traffic_platform.stream_lag_metrics import (
    lag_messages,
    latest_offset_object,
    parse_spark_offsets,
)
from traffic_platform.structured_logging import JsonFormatter


def test_parse_spark_offset_log_with_version_header():
    offsets = parse_spark_offsets('v1\n{"traffic.violation.v1":{"0":12,"1":19}}')

    assert offsets == {"traffic.violation.v1": {0: 12, 1: 19}}


@pytest.mark.parametrize(
    "content",
    [
        "",
        "v1\n{}",
        "v1\n[]",
        'v1\n{"topic":{"zero":"not-an-offset"}}',
        'v1\n{"topic":{"-1":4}}',
    ],
)
def test_parse_spark_offsets_rejects_invalid_checkpoint(content):
    with pytest.raises(ValueError):
        parse_spark_offsets(content)


def test_lag_uses_exclusive_checkpoint_offset():
    assert lag_messages(checkpoint_offset=12, broker_end_offset=20) == 8
    assert lag_messages(checkpoint_offset=20, broker_end_offset=20) == 0
    assert lag_messages(checkpoint_offset=24, broker_end_offset=20) == 0


def test_latest_offset_object_uses_numeric_batch_order_and_ignores_other_files():
    class Paginator:
        def paginate(self, **_kwargs):
            return [
                {
                    "Contents": [
                        {"Key": "checkpoints/bronze/offsets/9"},
                        {"Key": "checkpoints/bronze/offsets/10"},
                        {"Key": "checkpoints/bronze/offsets/metadata"},
                    ]
                }
            ]

    class S3Client:
        def get_paginator(self, operation):
            assert operation == "list_objects_v2"
            return Paginator()

    latest = latest_offset_object(
        S3Client(),
        "traffic",
        "checkpoints/bronze/offsets/",
    )

    assert latest["Key"] == "checkpoints/bronze/offsets/10"


def test_pipeline_metrics_are_derived_from_latest_run_rows():
    from prometheus_client import generate_latest

    started = datetime(2026, 12, 13, tzinfo=timezone.utc)
    refresh_pipeline_metrics([("ingest-batch", "failed", -1.0, started)])
    output = generate_latest().decode("utf-8")

    assert 'traffic_pipeline_last_run_failed{flow="ingest-batch"} 1.0' in output
    assert 'traffic_pipeline_last_run_duration_seconds{flow="ingest-batch"} 0.0' in output


def test_json_log_formatter_includes_run_id_and_required_fields():
    record = logging.LogRecord(
        name="test",
        level=logging.INFO,
        pathname=__file__,
        lineno=1,
        msg="pipeline_run_recorded",
        args=(),
        exc_info=None,
    )
    record.run_id = "run-123"
    record.event = "pipeline_run_recorded"
    record.detail = {"flow": "ingest-batch"}

    import json

    payload = json.loads(JsonFormatter("prefect-worker").format(record))

    assert payload["service"] == "prefect-worker"
    assert payload["run_id"] == "run-123"
    assert payload["event"] == "pipeline_run_recorded"
    assert payload["detail"]["flow"] == "ingest-batch"
