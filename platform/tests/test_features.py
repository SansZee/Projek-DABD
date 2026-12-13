from __future__ import annotations

import json

import pandas as pd
import pytest

from traffic_platform import features
from traffic_platform.config import Settings


def test_hourly_aggregations_from_gold_and_silver():
    agg_15m = pd.DataFrame(
        [
            {"camera_id": "JGJ-157", "window_start": "2026-12-01T01:00:00Z", "vehicle_count": 10},
            {"camera_id": "JGJ-157", "window_start": "2026-12-01T01:15:00Z", "vehicle_count": 15},
            {"camera_id": "JGJ-157", "window_start": "2026-12-01T02:00:00Z", "vehicle_count": 20},
        ]
    )
    out_gold = features.hourly_from_agg_15m(agg_15m)
    assert list(out_gold["vehicle_count"]) == [25, 20]

    silver_veh = pd.DataFrame(
        [
            {
                "event_id": "e1",
                "camera_id": "JGJ-157",
                "vehicle_class": "car",
                "event_time": "2026-12-01T01:10:00Z",
            },
            {
                "event_id": "e1",  # duplikat harus diabaikan
                "camera_id": "JGJ-157",
                "vehicle_class": "car",
                "event_time": "2026-12-01T01:10:00Z",
            },
            {
                "event_id": "e2",
                "camera_id": "JGJ-157",
                "vehicle_class": "person",  # bukan kendaraan
                "event_time": "2026-12-01T01:20:00Z",
            },
            {
                "event_id": "e3",
                "camera_id": "JGJ-157",
                "vehicle_class": "motorcycle",
                "event_time": "2026-12-01T01:40:00Z",
            },
        ]
    )
    out_silver = features.hourly_from_silver_vehicle(silver_veh)
    assert len(out_silver) == 1
    assert out_silver.loc[0, "vehicle_count"] == 2

    agg_viol = pd.DataFrame(
        [
            {
                "camera_id": "JGJ-157",
                "hour_start": "2026-12-01T01:00:00Z",
                "rule": "NO_STOP_ZONE",
                "kind": "stopped",
                "count": 3,
            },
            {
                "camera_id": "JGJ-157",
                "hour_start": "2026-12-01T01:00:00Z",
                "rule": "ALLOWED_STOP_ZONE",
                "kind": "parked",
                "count": 2,
            },
        ]
    )
    out_viol = features.hourly_from_agg_violation(agg_viol)
    assert out_viol.loc[0, "violation_count"] == 5


def test_build_features_frame_exact_lags_weather_calendar_and_target():
    # 00:00, 01:00, 02:00, lalu loncat ke 04:00 (03:00 kosong untuk uji gap-safe lags & target)
    traffic = pd.DataFrame(
        [
            {"camera_id": "JGJ-157", "hour_start": "2026-12-01T00:00:00Z", "vehicle_count": 10},
            {"camera_id": "JGJ-157", "hour_start": "2026-12-01T01:00:00Z", "vehicle_count": 20},
            {"camera_id": "JGJ-157", "hour_start": "2026-12-01T02:00:00Z", "vehicle_count": 30},
            {"camera_id": "JGJ-157", "hour_start": "2026-12-01T04:00:00Z", "vehicle_count": 40},
        ]
    )
    violations = pd.DataFrame(
        [
            {"camera_id": "JGJ-157", "hour_start": "2026-12-01T01:00:00Z", "violation_count": 4},
        ]
    )
    dim_camera = pd.DataFrame([{"camera_id": "JGJ-157", "adm4": "34.71.01.1001"}])
    # Slot 3 jam BMKG di 00:00 UTC (= 07:00 WIB) -> harus dipakai oleh 00:00, 01:00, 02:00 UTC
    dim_weather = pd.DataFrame(
        [
            {
                "adm4": "34.71.01.1001",
                "utc_datetime": "2026-12-01T00:00:00Z",
                "local_datetime": "2026-12-01 07:00:00",
                "t": 29.5,
                "tp": 0.2,
                "hu": 75.0,
                "ws": 3.4,
            }
        ]
    )
    dim_calendar = pd.DataFrame([{"date": "2026-12-01", "is_holiday": True}])

    df = features.build_features_frame(
        traffic, violations, dim_camera, dim_weather, dim_calendar, updated_at="2026-12-06T00:00:00Z"
    )
    assert list(df.columns) == features.FEATURE_COLUMNS
    assert len(df) == 4

    # Baris 00:00 UTC = 07:00 WIB (Selasa -> day_of_week=1)
    r0 = df.iloc[0]
    assert r0["hour_of_day"] == 7
    assert r0["day_of_week"] == 1
    assert bool(r0["is_holiday"]) is True
    assert bool(r0["is_weekend"]) is False
    assert r0["weather_temp_c"] == pytest.approx(29.5)
    assert pd.isna(r0["lag_1h_vehicle_count"])
    assert r0["target_next_hour_vehicle_count"] == pytest.approx(20.0)

    # Baris 02:00 UTC: lag_1h=20, rolling_mean_3h = mean(30,20,10)=20, prev_viol_rate=4/20=0.2
    # Karena 03:00 UTC kosong, target_next_hour untuk 02:00 harus NaN (bukan meloncat ke 04:00)
    r2 = df.iloc[2]
    assert r2["lag_1h_vehicle_count"] == pytest.approx(20.0)
    assert r2["rolling_mean_3h_vehicle_count"] == pytest.approx(20.0)
    assert r2["prev_hour_violation_rate"] == pytest.approx(0.2)
    assert pd.isna(r2["target_next_hour_vehicle_count"])

    # Baris 04:00 UTC: 03:00 kosong jadi lag_1h harus NaN, lag_3h (01:00)=20, target=NaN (latest row)
    r3 = df.iloc[3]
    assert pd.isna(r3["lag_1h_vehicle_count"])
    assert r3["lag_3h_vehicle_count"] == pytest.approx(20.0)
    assert pd.isna(r3["target_next_hour_vehicle_count"])


def _install_fake_delta(monkeypatch):
    import pyarrow as pa

    store: dict[str, list[pd.DataFrame]] = {}

    class _FakeMerge:
        def __init__(self, uri: str, source: pd.DataFrame):
            self.uri = uri
            self.source = source

        def when_matched_update_all(self):
            return self

        def when_not_matched_insert_all(self):
            return self

        def execute(self):
            current = store[self.uri][-1].copy()
            combined = pd.concat([current, self.source], ignore_index=True)
            combined = combined.drop_duplicates(subset=["camera_id", "hour_start"], keep="last")
            store[self.uri].append(combined.reset_index(drop=True))

    class _FakeDeltaTable:
        def __init__(self, uri: str, storage_options=None):
            self.uri = uri

        @staticmethod
        def is_deltatable(uri: str, storage_options=None) -> bool:
            return uri in store

        def merge(self, source: pd.DataFrame, **_kwargs):
            return _FakeMerge(self.uri, source)

        def to_pyarrow_table(self):
            return pa.Table.from_pandas(store[self.uri][-1], preserve_index=False)

        def version(self) -> int:
            return len(store[self.uri]) - 1

    def _fake_write(uri: str, frame: pd.DataFrame, **_kwargs):
        store[uri] = [frame.reset_index(drop=True)]

    monkeypatch.setattr(features, "DeltaTable", _FakeDeltaTable)
    monkeypatch.setattr(features, "write_deltalake", _fake_write)
    return store


def test_upsert_features_and_cli_fake_delta(monkeypatch, capsys):
    _install_fake_delta(monkeypatch)

    traffic = pd.DataFrame(
        [
            {"camera_id": "JGJ-157", "hour_start": "2026-12-01T00:00:00Z", "vehicle_count": 10},
            {"camera_id": "JGJ-157", "hour_start": "2026-12-01T01:00:00Z", "vehicle_count": 18},
        ]
    )
    frame = features.build_features_frame(
        traffic,
        pd.DataFrame(),
        pd.DataFrame(),
        pd.DataFrame(),
        pd.DataFrame(),
    )

    first = features.upsert_features(Settings.from_env(), frame)
    assert first["created"] is True
    assert first["rows"] == 2
    assert first["version"] == 0

    # Rerun MERGE dengan data sama -> jumlah baris tetap 2 (idempoten), versi naik
    second = features.upsert_features(Settings.from_env(), frame)
    assert second["created"] is False
    assert second["rows"] == 2
    assert second["version"] == 1

    assert features.main_list(["--head", "1"]) == 0
    assert "ml_features_camera_hourly rows=2" in capsys.readouterr().out


def test_build_features_main_cli_auto_with_gold_hourly(monkeypatch, capsys):
    _install_fake_delta(monkeypatch)
    gold_hourly = pd.DataFrame(
        [
            {
                "camera_id": "JGJ-157",
                "hour_start": "2026-12-01T00:00:00Z",
                "vehicle_count": 12,
                "violation_count": 1,
            },
            {
                "camera_id": "JGJ-157",
                "hour_start": "2026-12-01T01:00:00Z",
                "vehicle_count": 16,
                "violation_count": 2,
            },
        ]
    )

    def fake_read(_settings, layer, dataset):
        if (layer, dataset) == ("gold", "features_camera_hourly"):
            return gold_hourly, 5
        return pd.DataFrame(), None

    monkeypatch.setattr(features, "_read_delta", fake_read)

    rc = features.main_build(["--source", "auto", "--json"])
    assert rc == 0
    out = json.loads(capsys.readouterr().out)
    assert out["source_used"] == "gold"
    assert out["dataset"] == "ml_features_camera_hourly"
    assert out["rows"] == 2
    assert out["labeled_rows"] == 1
