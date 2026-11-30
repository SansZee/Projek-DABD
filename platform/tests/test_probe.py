from traffic_platform.config import SCHEMA_DIR, Settings
from traffic_platform.kafka_probe import summarize


def test_schema_files_exist():
    assert (SCHEMA_DIR / "violation.avsc").is_file()
    assert (SCHEMA_DIR / "vehicle_seen.avsc").is_file()


def test_settings_defaults():
    settings = Settings.from_env()
    assert settings.topic_violation == "traffic.violation.v1"
    assert settings.schema_path("traffic.dlq.v1") is None
    assert settings.schema_path(settings.topic_vehicle).name == "vehicle_seen.avsc"


def test_summarize_violation_counts_duplicates_and_nulls():
    base = {
        "schema_version": 1,
        "camera_id": "JGJ-157",
        "event_ts": 1_700_000_000_000,
        "rule": "ALLOWED_STOP_ZONE",
        "kind": "stopped",
        "session_id": 1,
        "vehicle_class": "car",
    }
    records = [
        {**base, "event_id": "a"},
        {**base, "event_id": "a"},
        {**base, "event_id": "b", "rule": ""},
    ]
    summary = summarize("traffic.violation.v1", records)
    assert summary["messages"] == 3
    assert summary["duplicate_event_ids"] == 1
    assert summary["cameras"] == {"JGJ-157": 3}
    assert summary["null_or_empty"]["rule"] == 1
    assert summary["ts_field"] == "event_ts"
    assert summary["span_hours"] == 0.0
