from datetime import datetime, timezone

import jwt
import pytest
import psycopg
from fastapi.testclient import TestClient

import traffic_platform.api as api_module
from traffic_platform.api import app, get_db

_JWT_SECRET = "test-only-signing-secret-with-at-least-32-bytes"


def _token(role: str, subject: str = "test-user") -> str:
    now = int(datetime.now(timezone.utc).timestamp())
    return jwt.encode(
        {
            "sub": subject,
            "role": role,
            "iss": "traffic-mesh",
            "aud": "traffic-api",
            "iat": now,
            "exp": now + 3600,
        },
        _JWT_SECRET,
        algorithm="HS256",
    )


class FakeCursor:
    def __init__(self, rows):
        self._rows = rows

    def fetchall(self):
        return self._rows


class FakeConnection:
    def __init__(self):
        self.calls = []
        self.prediction_rows = [
            {
                "camera_id": "cam-1",
                "hour_start": datetime(2026, 12, 6, 0, tzinfo=timezone.utc),
                "model_version": "baseline-seasonal-naive",
                "predicted_count": 10.5,
                "predicted_at": datetime(2026, 12, 5, 23, tzinfo=timezone.utc),
            }
        ]
        self.daily_rows = [
            {
                "camera_id": "cam-1",
                "date": datetime(2026, 12, 6).date(),
                "vehicles": 20,
                "violations": 4,
                "violation_rate": 0.2,
            }
        ]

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
        elif "FROM mart.mart_camera_daily" in query:
            rows = self.daily_rows
        elif "FROM mart.mart_predictions" in query:
            rows = self.prediction_rows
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
def api_client(monkeypatch):
    connection = FakeConnection()
    audit_events = []

    def write_audit(**event):
        audit_events.append(event)

    monkeypatch.setenv("JWT_SECRET", _JWT_SECRET)
    monkeypatch.setattr(api_module, "_write_api_audit", write_audit)
    app.dependency_overrides[get_db] = lambda: connection
    with TestClient(
        app,
        headers={"Authorization": f"Bearer {_token('viewer')}"},
    ) as client:
        client.app.state.audit_events = audit_events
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


def test_camera_daily_endpoint_filters_and_serializes_rows(api_client):
    client, connection = api_client

    response = client.get(
        "/api/v1/camera-daily",
        params={"from": "2026-12-06", "to": "2026-12-08", "camera_id": "cam-1"},
    )

    assert response.status_code == 200
    assert response.json()[0] == {
        "camera_id": "cam-1",
        "date": "2026-12-06",
        "vehicles": 20,
        "violations": 4,
        "violation_rate": 0.2,
    }
    query, params = connection.calls[-1]
    assert "date >= %s" in query
    assert "date < %s" in query
    assert "camera_id = %s" in query
    assert params == [datetime(2026, 12, 6).date(), datetime(2026, 12, 8).date(), "cam-1"]


def test_camera_daily_endpoint_rejects_empty_or_reversed_ranges(api_client):
    client, connection = api_client

    response = client.get(
        "/api/v1/camera-daily",
        params={"from": "2026-12-06", "to": "2026-12-06"},
    )

    assert response.status_code == 400
    assert "'from' harus lebih awal" in response.json()["detail"]
    assert connection.calls == []


def test_camera_daily_endpoint_requires_jwt(api_client):
    client, _ = api_client

    response = client.get(
        "/api/v1/camera-daily",
        params={"from": "2026-12-06", "to": "2026-12-07"},
        headers={"Authorization": ""},
    )

    assert response.status_code == 401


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
    if endpoint == "/api/v1/predictions":
        payload = response.json()
        assert payload["count"] == len(payload["items"]) == 1
        assert expected_key in payload["items"][0]
        assert payload["items"][0]["is_fallback"] is True
    else:
        assert expected_key in response.json()[0]


def test_predictions_without_time_filters_returns_latest_per_camera(api_client):
    client, connection = api_client

    response = client.get("/api/v1/predictions", params={"camera_id": "cam-1"})

    assert response.status_code == 200
    assert response.json()["count"] == 1
    query, params = connection.calls[-1]
    assert "DISTINCT ON (camera_id)" in query
    assert "ORDER BY camera_id, hour_start DESC, predicted_at DESC" in query
    assert "camera_id = %s" in query
    assert params == ["cam-1"]


def test_predictions_returns_empty_envelope_when_no_rows(api_client):
    client, connection = api_client
    connection.prediction_rows = []

    response = client.get("/api/v1/predictions")

    assert response.status_code == 200
    assert response.json() == {"items": [], "count": 0}


def test_predictions_rejects_a_single_time_bound(api_client):
    client, connection = api_client

    response = client.get(
        "/api/v1/predictions",
        params={"from": "2026-12-06"},
    )

    assert response.status_code == 400
    assert "'from' dan 'to'" in response.json()["detail"]
    assert connection.calls == []


def test_predictions_date_only_filters_use_jakarta_midnight(api_client):
    client, connection = api_client

    response = client.get(
        "/api/v1/predictions",
        params={"from": "2026-12-06", "to": "2026-12-07"},
    )

    assert response.status_code == 200
    query, params = connection.calls[-1]
    assert "hour_start >= %s" in query
    assert "hour_start < %s" in query
    assert params[0].isoformat() == "2026-12-06T00:00:00+07:00"
    assert params[1].isoformat() == "2026-12-07T00:00:00+07:00"


@pytest.mark.parametrize(
    ("params", "detail"),
    [
        (
            {"from": "not-a-date", "to": "2026-12-07"},
            "ISO 8601",
        ),
        (
            {"from": "2026-12-07", "to": "2026-12-06"},
            "'from' harus lebih awal",
        ),
        (
            {"from": "2026-12-06T00:00:00", "to": "2026-12-07T00:00:00+07:00"},
            "offset zona waktu",
        ),
    ],
)
def test_predictions_rejects_invalid_time_filters(api_client, params, detail):
    client, _ = api_client

    response = client.get("/api/v1/predictions", params=params)

    assert response.status_code == 400
    assert detail in response.json()["detail"]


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
    assert "/api/v1/camera-daily" in schema["paths"]
    assert "400" in schema["paths"]["/api/v1/traffic"]["get"]["responses"]
    assert "422" not in schema["paths"]["/api/v1/traffic"]["get"]["responses"]
    assert "from" in {
        parameter["name"]
        for parameter in schema["paths"]["/api/v1/traffic"]["get"]["parameters"]
    }
    predictions_operation = schema["paths"]["/api/v1/predictions"]["get"]
    prediction_parameters = {
        parameter["name"]: parameter
        for parameter in predictions_operation["parameters"]
    }
    assert prediction_parameters["from"]["required"] is False
    assert prediction_parameters["to"]["required"] is False
    prediction_schema = schema["components"]["schemas"]["PredictionsResponse"]
    assert set(prediction_schema["properties"]) == {"items", "count"}
    row_schema = schema["components"]["schemas"]["PredictionRow"]
    assert row_schema["properties"]["is_fallback"]["type"] == "boolean"
    assert "HTTPBearer" in schema["components"]["securitySchemes"]
    assert "401" in schema["paths"]["/api/v1/traffic"]["get"]["responses"]
    assert "403" in schema["paths"]["/api/v1/admin/audit"]["get"]["responses"]
    assert "/api/v1/ops/flows/{flow_name}/trigger" in schema["paths"]

    metrics = client.get("/metrics")
    assert metrics.status_code == 200
    assert "traffic_api_requests_total" in metrics.text
    assert client.app.state.audit_events == []


def test_api_requires_valid_jwt_and_audits_anonymous_request(api_client):
    client, _ = api_client

    response = client.get("/api/v1/traffic", headers={"Authorization": ""})

    assert response.status_code == 401
    assert response.headers["www-authenticate"] == "Bearer"
    event = client.app.state.audit_events[-1]
    assert event["actor"] == "anonymous"
    assert event["actor_role"] == "anonymous"
    assert event["status_code"] == 401
    assert str(event["request_id"]) == response.headers["x-request-id"]


def test_admin_audit_endpoint_denies_viewer_and_allows_admin(api_client):
    client, _ = api_client

    denied = client.get("/api/v1/admin/audit")

    assert denied.status_code == 403
    event = client.app.state.audit_events[-1]
    assert event["actor"] == "test-user"
    assert event["actor_role"] == "viewer"
    assert event["path"] == "/api/v1/admin/audit"
    assert event["status_code"] == 403

    allowed = client.get(
        "/api/v1/admin/audit",
        headers={"Authorization": f"Bearer {_token('admin', 'admin-user')}"},
    )

    assert allowed.status_code == 200
    assert allowed.json() == []


def test_flow_trigger_is_role_limited_and_uses_allowlist(api_client, monkeypatch):
    client, _ = api_client
    triggered = []

    def trigger(flow_name):
        triggered.append(flow_name)
        return api_module.FlowTriggerResponse(
            flow_run_id="run-id",
            flow_name=flow_name,
            deployment_name=flow_name,
            state="PENDING",
        )

    monkeypatch.setattr(api_module, "_trigger_prefect_deployment", trigger)

    denied = client.post("/api/v1/ops/flows/ingest-batch/trigger")
    assert denied.status_code == 403
    assert triggered == []

    accepted = client.post(
        "/api/v1/ops/flows/build-features/trigger",
        headers={"Authorization": f"Bearer {_token('operator', 'operator-user')}"},
    )
    assert accepted.status_code == 200
    assert accepted.json()["flow_run_id"] == "run-id"
    assert triggered == ["build-features"]

    unknown = client.post(
        "/api/v1/ops/flows/not-allowed/trigger",
        headers={"Authorization": f"Bearer {_token('admin', 'admin-user')}"},
    )
    assert unknown.status_code == 404
    assert triggered == ["build-features"]


def test_flow_trigger_rejects_unapproved_request_body(api_client):
    client, _ = api_client

    response = client.post(
        "/api/v1/ops/flows/run-dq/trigger",
        json={"start_date": "2026-12-01"},
        headers={"Authorization": f"Bearer {_token('operator')}"},
    )

    assert response.status_code == 400
    assert "tidak valid" in response.json()["detail"]


def test_prefect_trigger_uses_only_allowlisted_deployment_defaults(monkeypatch):
    class FakeResponse:
        def __init__(self, body):
            self.body = body

        def __enter__(self):
            return self

        def __exit__(self, *_args):
            return None

        def read(self):
            return self.body

    responses = [
        FakeResponse(b'{"id":"deployment-123"}'),
        FakeResponse(b'{"id":"run-123","state":{"type":"PENDING"}}'),
    ]
    requests = []

    def fake_urlopen(request, timeout):
        requests.append((request, timeout))
        return responses.pop(0)

    monkeypatch.setenv("PREFECT_API_URL", "http://prefect-server:4200/api/")
    monkeypatch.setattr(api_module, "urlopen", fake_urlopen)

    result = api_module._trigger_prefect_deployment("ingest-batch")

    deployment_request, deployment_timeout = requests[0]
    assert deployment_request.full_url == (
        "http://prefect-server:4200/api/deployments/name/"
        "ingest-batch/ingest-batch"
    )
    assert deployment_request.method == "GET"
    assert deployment_timeout == 5

    flow_run_request, flow_run_timeout = requests[1]
    assert flow_run_request.full_url == (
        "http://prefect-server:4200/api/deployments/"
        "deployment-123/create_flow_run"
    )
    assert flow_run_request.method == "POST"
    assert flow_run_request.data == b'{"parameters":{}}'
    assert flow_run_timeout == 5
    assert result.flow_run_id == "run-123"
    assert result.state == "PENDING"


def test_audit_failure_fails_protected_request_closed(api_client, monkeypatch):
    client, _ = api_client

    def fail_audit(**_event):
        raise psycopg.OperationalError("database unavailable")

    monkeypatch.setattr(api_module, "_write_api_audit", fail_audit)
    response = client.get("/api/v1/predictions")

    assert response.status_code == 503
    assert response.json() == {"detail": "API audit service unavailable"}


def test_dev_token_has_required_claims_and_eight_hour_ttl():
    from traffic_platform.dev_token import create_dev_token

    token = create_dev_token(_JWT_SECRET, "local-admin", "admin")
    claims = jwt.decode(
        token,
        _JWT_SECRET,
        algorithms=["HS256"],
        issuer="traffic-mesh",
        audience="traffic-api",
    )

    assert claims["sub"] == "local-admin"
    assert claims["role"] == "admin"
    assert claims["exp"] - claims["iat"] == 8 * 60 * 60


def test_dev_token_rejects_weak_secret():
    from traffic_platform.dev_token import create_dev_token

    with pytest.raises(ValueError, match="32 byte"):
        create_dev_token("short", "demo", "viewer")
