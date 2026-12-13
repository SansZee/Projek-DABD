import psycopg
import pytest
from fastapi.testclient import TestClient

from traffic_platform.alert_receiver import (
    AlertmanagerAlert,
    _alert_parameters,
    _read_webhook_token,
    create_app,
)


def _payload(status: str = "firing") -> dict:
    return {
        "version": "4",
        "status": status,
        "alerts": [
            {
                "status": status,
                "labels": {
                    "alertname": "JobFailed",
                    "severity": "critical",
                    "flow": "ingest-batch",
                    "secret": "must-not-be-persisted",
                },
                "annotations": {
                    "summary": "Latest run failed",
                    "runbook": "docs/observability.md",
                    "private": "must-not-be-persisted",
                },
                "startsAt": "2026-12-13T10:00:00Z",
                "endsAt": "2026-12-13T10:05:00Z",
                "fingerprint": "d6-test-fingerprint",
            }
        ],
    }


def test_webhook_rejects_missing_or_invalid_bearer_token():
    persisted: list[list[AlertmanagerAlert]] = []
    app = create_app("expected-token", lambda alerts: persisted.append(alerts))

    with TestClient(app) as client:
        missing = client.post("/api/v1/alerts", json=_payload())
        invalid = client.post(
            "/api/v1/alerts",
            headers={"Authorization": "Bearer wrong-token"},
            json=_payload(),
        )

    assert missing.status_code == 401
    assert invalid.status_code == 401
    assert persisted == []


def test_webhook_accepts_and_persists_alert_lifecycle_events():
    persisted: list[list[AlertmanagerAlert]] = []
    app = create_app("expected-token", lambda alerts: persisted.append(alerts))

    with TestClient(app) as client:
        firing = client.post(
            "/api/v1/alerts",
            headers={"Authorization": "Bearer expected-token"},
            json=_payload("firing"),
        )
        resolved = client.post(
            "/api/v1/alerts",
            headers={"Authorization": "Bearer expected-token"},
            json=_payload("resolved"),
        )

    assert firing.status_code == 202
    assert resolved.status_code == 202
    assert firing.json() == {"accepted": 1}
    assert [alerts[0].status for alerts in persisted] == ["firing", "resolved"]


def test_alert_persistence_filters_unapproved_fields_and_nulls_firing_end_time():
    alert = AlertmanagerAlert.model_validate(_payload()["alerts"][0])

    row = _alert_parameters(alert)

    assert row[5] is None
    assert row[6].obj == {
        "alertname": "JobFailed",
        "severity": "critical",
        "flow": "ingest-batch",
    }
    assert row[7].obj == {
        "summary": "Latest run failed",
        "runbook": "docs/observability.md",
    }


def test_webhook_returns_retryable_error_when_persistence_fails():
    def fail(_alerts: list[AlertmanagerAlert]) -> None:
        raise psycopg.OperationalError("database unavailable")

    app = create_app("expected-token", fail)
    with TestClient(app) as client:
        response = client.post(
            "/api/v1/alerts",
            headers={"Authorization": "Bearer expected-token"},
            json=_payload(),
        )

    assert response.status_code == 503
    assert response.json()["detail"] == "Alert timeline is temporarily unavailable"


@pytest.mark.parametrize("missing", ["alertname", "fingerprint"])
def test_alert_payload_requires_alertname_and_fingerprint(missing):
    payload = _payload()
    if missing == "alertname":
        del payload["alerts"][0]["labels"]["alertname"]
    else:
        del payload["alerts"][0]["fingerprint"]
    app = create_app("expected-token", lambda _alerts: None)

    with TestClient(app) as client:
        response = client.post(
            "/api/v1/alerts",
            headers={"Authorization": "Bearer expected-token"},
            json=payload,
        )

    assert response.status_code == 422


def test_webhook_token_file_requires_a_long_secret(tmp_path, monkeypatch):
    token_file = tmp_path / "webhook-token"
    monkeypatch.setenv("ALERT_WEBHOOK_TOKEN_FILE", str(token_file))
    token_file.write_text("short", encoding="utf-8")

    with pytest.raises(RuntimeError, match="at least 32 characters"):
        _read_webhook_token()
