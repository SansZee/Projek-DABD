import json

from traffic_platform.config import PLATFORM_DIR
from traffic_platform.dimensions import (
    adm4_from_kelurahan,
    calendar_date_keys,
    calendar_rows,
    camera_rows,
    stream_slug,
    weather_rows,
)

B1 = PLATFORM_DIR / "evidence" / "b1"


def _load(name: str):
    # File bukti B1 ditulis PowerShell (UTF-8 + BOM); Bronze asli tanpa BOM.
    return json.loads((B1 / name).read_text(encoding="utf-8-sig"))


def test_camera_rows_from_real_registry():
    payload = _load("atcs_getdata.json")
    frame = camera_rows(payload, "batch-x", "2026-11-30T00:00:00Z")
    assert len(frame) == len(payload) == 151
    assert frame["is_ptz"].sum() == sum(
        1 for row in payload if "PTZ" in str(row.get("cctv_title", ""))
    )
    assert frame["is_active_edge"].sum() == 3

    camera = frame.set_index("camera_id").loc["JGJ-157"]
    assert camera["adm4"] == "34.71.12.1003"
    assert camera["stream_slug"] == "ATCS_jogokaryan"
    assert camera["kecamatan_nama"] == "MERGANGSAN"
    assert camera["source_batch_id"] == "batch-x"


def test_weather_rows_from_real_bmkg():
    payload = _load("bmkg_34.71.01.1001.json")
    expected = sum(len(day) for day in payload["data"][0]["cuaca"])
    snapshot = {"batch_id": "batch-y", "ingest_time": "2026-11-30T00:00:00Z"}
    frame = weather_rows([(snapshot, payload)])
    assert len(frame) == expected >= 10
    assert set(frame["adm4"]) == {"34.71.01.1001"}
    assert frame["local_datetime"].notna().all()
    assert frame["t"].between(-5, 50).all()


def test_calendar_rows_from_real_calendar():
    payload = _load("calendar_raw.json")
    frame = calendar_rows(payload, "batch-z", "2026-11-30T00:00:00Z")
    assert len(frame) == len(calendar_date_keys(payload)) == 55
    assert "info" not in calendar_date_keys(payload)
    assert int(frame["date"].dt.year.eq(2026).sum()) == sum(
        1 for key in payload if key.startswith("2026-")
    )
    new_year = frame.set_index("date").loc["2026-01-01"]
    assert bool(new_year["is_holiday"]) is True
    assert "nasional" in new_year["holiday_type"]
    assert bool(frame.set_index("date").loc["2026-02-19"]["is_holiday"]) is False


def test_helpers():
    assert adm4_from_kelurahan("3471121003") == "34.71.12.1003"
    assert adm4_from_kelurahan("123") is None
    assert stream_slug("https://x/atcs/ATCS_jogokaryan.stream/playlist.m3u8") == "ATCS_jogokaryan"
    assert stream_slug(None) is None
