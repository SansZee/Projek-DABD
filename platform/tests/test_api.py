from datetime import datetime, timezone

import pytest
from fastapi.testclient import TestClient

from traffic_platform.api import app, get_db


class FakeCursor:
    def __init__(self, rows):
        self._rows = rows

    def fetchall(self):
        return self._rows


class FakeConnection:
    def __init__(self):
        self.calls = []

    def execute(self, query, params=()):
        self.calls.append((query, params))
        if "FROM mart.mart_traffic_hourly" in query:
            rows = [
                {
                    "camera_id": "cam-1",
                    "hour_start": datetime(2026, 12, 6, 0, tzinfo=timezone.utc),
                    "vehicle_count": 12,
                }
            ]
        elif "FROM mart.mart_violation_hourly" in query:
            rows = [
                {
                    "camera_id": "cam-1",
                    "hour_start": datetime(2026, 12, 6, 0, tzinfo=timezone.utc),
                    "rule": "speed",
                    "kind": "overspeed",
                    "count": 2,
                }
            ]
        elif "FROM mart.mart_predictions" in query:
            rows = [
                {
                    "camera_id": "cam-1",
                    "hour_start": datetime(2026, 12, 6, 0, tzinfo=timezone.utc),
                    "model_version": "v1",
                    "predicted_count": 10.5,
                    "predicted_at": datetime(2026, 12, 5, 23, tzinfo=timezone.utc),
                }
            ]
        elif "FROM ops.dq_report" in query:
            rows = [
                {
                    "run_id": "run-1",
                    "checked_at": datetime(2026, 12, 6, 12, tzinfo=timezone.utc),
                    "dataset": "dim_camera",
                    "rule": "__dataset__",
                    "severity": "error",
                    "total": 10,
                    "failed": 0,
                    "ratio": 0.0,
                    "error_ratio": 0.0,
                    "all_ratio": 0.0,
                    "status": "pass",
                    "threshold_degraded": 0.01,
                    "threshold_block": 0.05,
                    "note": None,
                }
            ]
        elif "FROM mart.mart_freshness" in query:
            rows = [
                {
                    "dataset": "gold_features_camera_hourly",
                    "max_event_ts": None,
                    "updated_at": datetime(2026, 12, 6, 12, tzinfo=timezone.utc),
                }
            ]
        else:
            rows = []
        return FakeCursor(rows)


@pytest.fixture
def api_client():
    connection = FakeConnection()
    app.dependency_overrides[get_db] = lambda: connection
    with TestClient(app) as client:
        yield client, connection
    app.dependency_overrides.clear()


def test_traffic_endpoint_filters_and_serializes_rows(api_client):
    client, connection = api_client
    response = client.get(
        "/api/v1/traffic",
        params={
            "from": "2026-12-06T00:00:00+07:00",
            "to": "2026-12-07T00:00:00+07:00",
            "camera_id": "cam-1",
        },
    )

    assert response.status_code == 200
    assert response.json()[0]["vehicle_count"] == 12
    query, params = connection.calls[-1]
    assert "camera_id = %s" in query
    assert params[-1] == "cam-1"


@pytest.mark.parametrize(
    ("params", "detail"),
    [
        (
            {
                "from": "2026-12-07T00:00:00+07:00",
                "to": "2026-12-06T00:00:00+07:00",
            },
            "'from' harus lebih awal",
        ),
        (
            {
                "from": "2026-12-06T00:00:00",
                "to": "2026-12-07T00:00:00+07:00",
            },
            "offset zona waktu",
        ),
    ],
)
def test_traffic_endpoint_rejects_invalid_time_ranges(api_client, params, detail):
    client, _ = api_client
    response = client.get("/api/v1/traffic", params=params)

    assert response.status_code == 400
    assert detail in response.json()["detail"]


def test_invalid_quality_date_returns_400(api_client):
    client, _ = api_client

    response = client.get("/api/v1/quality", params={"date": "not-a-date"})

    assert response.status_code == 400
    assert response.json()["detail"]


@pytest.mark.parametrize(
    ("endpoint", "expected_key"),
    [
        ("/api/v1/violations", "kind"),
        ("/api/v1/predictions", "model_version"),
    ],
)
def test_read_endpoints_return_expected_contract(api_client, endpoint, expected_key):
    client, _ = api_client
    response = client.get(
        endpoint,
        params={
            "from": "2026-12-06T00:00:00+07:00",
            "to": "2026-12-07T00:00:00+07:00",
        },
    )

    assert response.status_code == 200
    assert expected_key in response.json()[0]


def test_quality_returns_latest_dq_and_current_freshness(api_client):
    client, _ = api_client

    response = client.get("/api/v1/quality", params={"date": "2026-12-06"})

    assert response.status_code == 200
    assert response.json()["date"] == "2026-12-06"
    assert response.json()["dq"][0]["dataset"] == "dim_camera"
    assert response.json()["freshness"][0]["dataset"] == "gold_features_camera_hourly"


def test_health_openapi_and_metrics(api_client):
    client, _ = api_client

    assert client.get("/health").json() == {"status": "ok", "database": "ok"}
    schema = client.get("/openapi.json").json()
    assert "/api/v1/traffic" in schema["paths"]
    assert "400" in schema["paths"]["/api/v1/traffic"]["get"]["responses"]
    assert "422" not in schema["paths"]["/api/v1/traffic"]["get"]["responses"]
    assert "from" in {
        parameter["name"]
        for parameter in schema["paths"]["/api/v1/traffic"]["get"]["parameters"]
    }

    metrics = client.get("/metrics")
    assert metrics.status_code == 200
    assert "traffic_api_requests_total" in metrics.text
