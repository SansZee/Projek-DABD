from traffic_platform.bronze import batch_id_for, snapshot_keys, snapshot_prefix


def test_batch_id_is_deterministic_and_date_sensitive():
    first = batch_id_for("registry", "", "2026-11-30", b"[]")
    again = batch_id_for("registry", "", "2026-11-30", b"[]")
    other_date = batch_id_for("registry", "", "2026-12-01", b"[]")
    other_payload = batch_id_for("registry", "", "2026-11-30", b"[1]")

    assert first == again
    assert first != other_date
    assert first != other_payload
    assert len(first) == 64


def test_prefix_and_keys_layout():
    prefix = snapshot_prefix("weather", "adm4=34.71.12.1003", "2026-11-30")
    assert prefix == "bronze/batch/weather/adm4=34.71.12.1003/dt=2026-11-30"

    payload_key, manifest_key = snapshot_keys(
        "weather", "adm4=34.71.12.1003", "2026-11-30", "abc123"
    )
    assert payload_key == f"{prefix}/abc123.json"
    assert manifest_key == f"{prefix}/abc123.manifest.json"


def test_prefix_without_partition():
    assert snapshot_prefix("calendar", "", "2026-11-30") == (
        "bronze/batch/calendar/dt=2026-11-30"
    )
