import json
from io import BytesIO
from datetime import date, datetime, timedelta, timezone
from urllib.error import HTTPError

import pytest

import traffic_platform.dashboard_data as dashboard_data
from traffic_platform.dashboard_data import (
    DashboardAPIError,
    calculate_metrics,
    fetch_dashboard_data,
    filter_rows,
    jakarta_time_bounds,
    prediction_vs_actual,
    quality_metrics,
)


def _hour(hour: int) -> str:
    return f"2026-12-06T{hour:02d}:00:00+07:00"


def test_jakarta_time_bounds_are_start_inclusive_and_end_exclusive():
    assert jakarta_time_bounds(date(2026, 12, 6), date(2026, 12, 7)) == (
        "2026-12-06T00:00:00+07:00",
        "2026-12-08T00:00:00+07:00",
    )
    with pytest.raises(ValueError, match="Tanggal akhir"):
        jakarta_time_bounds(date(2026, 12, 7), date(2026, 12, 6))


def test_metrics_average_over_observed_vehicle_hours_and_weight_daily_rate():
    metrics = calculate_metrics(
        traffic=[
            {"camera_id": "cam-1", "hour_start": _hour(8), "vehicle_count": 10},
            {"camera_id": "cam-2", "hour_start": _hour(8), "vehicle_count": 5},
            {"camera_id": "cam-1", "hour_start": _hour(9), "vehicle_count": 20},
        ],
        violations=[
            {"camera_id": "cam-1", "hour_start": _hour(8), "count": 3},
        ],
        daily=[
            {"camera_id": "cam-1", "vehicles": 20, "violations": 4},
            {"camera_id": "cam-2", "vehicles": 0, "violations": 0},
        ],
        predictions=[],
    )

    assert metrics.average_vehicles_per_hour == 17.5
    assert metrics.average_violations_per_hour == 1.5
    assert metrics.violation_rate == 0.2
    assert metrics.predicted_count is None


def test_latest_prediction_per_camera_hour_prevents_double_counting_versions():
    traffic = [
        {"camera_id": "cam-1", "hour_start": _hour(8), "vehicle_count": 11},
    ]
    predictions = [
        {
            "camera_id": "cam-1",
            "hour_start": _hour(8),
            "model_version": "v1",
            "predicted_count": 9,
            "predicted_at": "2026-12-06T08:30:00+07:00",
            "is_fallback": True,
        },
        {
            "camera_id": "cam-1",
            "hour_start": _hour(8),
            "model_version": "v2",
            "predicted_count": 12,
            "predicted_at": "2026-12-06T08:31:00+07:00",
            "is_fallback": False,
        },
    ]

    metrics = calculate_metrics(traffic, [], [], predictions)
    comparison = prediction_vs_actual(traffic, predictions)

    assert metrics.predicted_count == 12
    assert metrics.model_version == "v2"
    assert metrics.prediction_mode == "ML"
    assert metrics.target_hour == datetime(2026, 12, 6, 1, tzinfo=timezone.utc)
    assert comparison == [
        {
            "hour_start": "2026-12-06T01:00:00+00:00",
            "actual_count": 11.0,
            "predicted_count": 12.0,
        }
    ]


def test_empty_daily_vehicle_denominator_has_undefined_rate():
    metrics = calculate_metrics([], [], [{"vehicles": 0, "violations": 0}], [])

    assert metrics.violation_rate is None
    assert metrics.average_vehicles_per_hour is None
    assert metrics.average_violations_per_hour is None


def test_filter_rows_applies_camera_and_violation_kind():
    rows = [
        {"camera_id": "cam-1", "kind": "speed"},
        {"camera_id": "cam-1", "kind": "signal"},
        {"camera_id": "cam-2", "kind": "speed"},
    ]

    assert filter_rows(rows, camera_id="cam-1", kind="speed") == [rows[0]]


def test_quality_metrics_use_dataset_summaries_and_explicit_freshness_sets():
    now = datetime(2026, 12, 6, 12, tzinfo=timezone.utc)
    quality = {
        "dq": [
            {"rule": "__dataset__", "status": "pass"},
            {"rule": "__dataset__", "status": "fail"},
            {"rule": "not_null", "status": "pass"},
        ],
        "freshness": [
            {
                "dataset": "gold_fact_vehicle_pass",
                "updated_at": (now - timedelta(minutes=5)).isoformat(),
                "max_event_ts": None,
            },
            {
                "dataset": "gold_features_camera_hourly",
                "updated_at": (now - timedelta(minutes=2)).isoformat(),
                "max_event_ts": None,
            },
            {
                "dataset": "silver_vehicle_seen",
                "updated_at": now.isoformat(),
                "max_event_ts": (now - timedelta(hours=2)).isoformat(),
            },
            {
                "dataset": "silver_violation",
                "updated_at": now.isoformat(),
                "max_event_ts": (now - timedelta(hours=1)).isoformat(),
            },
            {
                "dataset": "unrelated",
                "updated_at": now.isoformat(),
                "max_event_ts": now.isoformat(),
            },
        ],
    }

    metrics = quality_metrics(quality, now=now)

    assert metrics.dq_pass_rate == 0.5
    assert metrics.gold_updated_at == now - timedelta(minutes=2)
    assert metrics.stream_lag_seconds == 3600


def test_fetch_dashboard_data_sends_viewer_token_and_uses_exclusive_jakarta_bounds(
    monkeypatch,
):
    requests = []
    responses = {
        "traffic": [],
        "violations": [],
        "camera-daily": [],
        "predictions": {"items": [], "count": 0},
        "quality": {"date": "2026-12-07", "dq": [], "freshness": []},
    }

    class FakeResponse:
        def __init__(self, value):
            self.value = value

        def __enter__(self):
            return self

        def __exit__(self, *_args):
            return None

        def read(self):
            return json.dumps(self.value).encode()

    def fake_urlopen(request, timeout):
        requests.append((request, timeout))
        endpoint = request.full_url.split("?")[0].rsplit("/", 1)[-1]
        return FakeResponse(responses[endpoint])

    monkeypatch.setattr(dashboard_data, "urlopen", fake_urlopen)
    data = fetch_dashboard_data(
        "http://api:8000",
        "viewer-token",
        date(2026, 12, 6),
        date(2026, 12, 7),
    )

    assert len(requests) == 6
    assert all(request.get_header("Authorization") == "Bearer viewer-token" for request, _ in requests)
    assert all(timeout == 15 for _, timeout in requests)
    assert "from=2026-12-06T00%3A00%3A00%2B07%3A00" in requests[0][0].full_url
    assert "to=2026-12-08T00%3A00%3A00%2B07%3A00" in requests[0][0].full_url
    assert requests[4][0].full_url.endswith("/predictions?")
    assert requests[5][0].full_url.endswith("/quality?date=2026-12-07")
    assert data.latest_predictions == []


def test_dashboard_api_error_does_not_expose_http_error_body(monkeypatch):
    def reject_request(_request, timeout):
        raise HTTPError(
            "http://api:8000/api/v1/traffic",
            401,
            "Unauthorized",
            None,
            BytesIO(b"do-not-show-secret"),
        )

    monkeypatch.setattr(dashboard_data, "urlopen", reject_request)

    with pytest.raises(DashboardAPIError, match="Token tidak valid") as error:
        dashboard_data._api_get("http://api:8000", "traffic", "private-token", {})

    assert "do-not-show-secret" not in str(error.value)
    assert "private-token" not in str(error.value)
