"""API access and calculations for the D4 business dashboard."""

from __future__ import annotations

import json
from collections import defaultdict
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import date, datetime, time, timedelta, timezone
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import Request, urlopen
from zoneinfo import ZoneInfo

Row = Mapping[str, object]
_JAKARTA = ZoneInfo("Asia/Jakarta")
_GOLD_DATASETS = {
    "gold_fact_vehicle_pass",
    "gold_fact_violation",
    "gold_features_camera_hourly",
}
_STREAM_DATASETS = {"silver_vehicle_seen", "silver_violation"}


class DashboardAPIError(Exception):
    """A safe, user-facing API error without response bodies or credentials."""


@dataclass(frozen=True)
class DashboardData:
    traffic: list[dict[str, object]]
    violations: list[dict[str, object]]
    daily: list[dict[str, object]]
    predictions: list[dict[str, object]]
    latest_predictions: list[dict[str, object]]
    quality: dict[str, object]


@dataclass(frozen=True)
class DashboardMetrics:
    average_vehicles_per_hour: float | None
    average_violations_per_hour: float | None
    violation_rate: float | None
    predicted_count: float | None
    model_version: str | None
    prediction_mode: str | None
    predicted_at: datetime | None
    target_hour: datetime | None


@dataclass(frozen=True)
class QualityMetrics:
    dq_pass_rate: float | None
    gold_updated_at: datetime | None
    stream_lag_seconds: float | None


def jakarta_time_bounds(start: date, end_inclusive: date) -> tuple[str, str]:
    if end_inclusive < start:
        raise ValueError("Tanggal akhir harus sama dengan atau setelah tanggal awal.")
    start_at = datetime.combine(start, time.min, tzinfo=_JAKARTA)
    end_exclusive = datetime.combine(
        end_inclusive + timedelta(days=1),
        time.min,
        tzinfo=_JAKARTA,
    )
    return start_at.isoformat(), end_exclusive.isoformat()


def _api_get(base_url: str, path: str, token: str, params: dict[str, str]) -> object:
    query = urlencode(params)
    request = Request(
        f"{base_url.rstrip('/')}/api/v1/{path}?{query}",
        headers={"Accept": "application/json", "Authorization": f"Bearer {token}"},
    )
    try:
        with urlopen(request, timeout=15) as response:
            body = response.read()
    except HTTPError as exc:
        if exc.code == 401:
            message = "Token tidak valid atau kedaluwarsa. Minta token viewer baru."
        elif exc.code == 403:
            message = "Role token tidak diizinkan untuk membaca data dashboard."
        else:
            message = f"API mengembalikan HTTP {exc.code}."
        raise DashboardAPIError(message) from exc
    except (URLError, TimeoutError) as exc:
        raise DashboardAPIError("API tidak dapat dihubungi. Periksa layanan serving.") from exc

    try:
        return json.loads(body)
    except (json.JSONDecodeError, UnicodeDecodeError) as exc:
        raise DashboardAPIError("API mengembalikan JSON yang tidak valid.") from exc


def fetch_dashboard_data(
    base_url: str,
    token: str,
    start: date,
    end_inclusive: date,
) -> DashboardData:
    from_ts, to_ts = jakarta_time_bounds(start, end_inclusive)
    daily_to = (end_inclusive + timedelta(days=1)).isoformat()
    traffic = _api_get(
        base_url,
        "traffic",
        token,
        {"from": from_ts, "to": to_ts},
    )
    violations = _api_get(
        base_url,
        "violations",
        token,
        {"from": from_ts, "to": to_ts},
    )
    daily = _api_get(
        base_url,
        "camera-daily",
        token,
        {"from": start.isoformat(), "to": daily_to},
    )
    prediction_response = _api_get(
        base_url,
        "predictions",
        token,
        {"from": from_ts, "to": to_ts},
    )
    latest_prediction_response = _api_get(
        base_url,
        "predictions",
        token,
        {},
    )
    quality = _api_get(
        base_url,
        "quality",
        token,
        {"date": end_inclusive.isoformat()},
    )
    if not all(isinstance(rows, list) for rows in (traffic, violations, daily)):
        raise DashboardAPIError("Bentuk respons mart API tidak sesuai kontrak.")
    if not isinstance(prediction_response, dict) or not isinstance(
        prediction_response.get("items"), list
    ):
        raise DashboardAPIError("Bentuk respons prediksi API tidak sesuai kontrak.")
    if not isinstance(latest_prediction_response, dict) or not isinstance(
        latest_prediction_response.get("items"), list
    ):
        raise DashboardAPIError("Bentuk respons prediksi terbaru API tidak sesuai kontrak.")
    if not isinstance(quality, dict):
        raise DashboardAPIError("Bentuk respons quality API tidak sesuai kontrak.")
    return DashboardData(
        traffic=traffic,
        violations=violations,
        daily=daily,
        predictions=prediction_response["items"],
        latest_predictions=latest_prediction_response["items"],
        quality=quality,
    )


def filter_rows(
    rows: list[dict[str, object]],
    camera_id: str | None = None,
    kind: str | None = None,
) -> list[dict[str, object]]:
    return [
        row
        for row in rows
        if (camera_id is None or row.get("camera_id") == camera_id)
        and (kind is None or row.get("kind") == kind)
    ]


def _as_datetime(value: object) -> datetime:
    if isinstance(value, datetime):
        result = value
    elif isinstance(value, str):
        result = datetime.fromisoformat(value.replace("Z", "+00:00"))
    else:
        raise ValueError("Timestamp API harus berupa datetime atau string ISO 8601.")
    if result.utcoffset() is None:
        raise ValueError("Timestamp API harus menyertakan offset zona waktu.")
    return result


def _hour_key(row: Row) -> datetime:
    return _as_datetime(row["hour_start"]).astimezone(timezone.utc).replace(
        minute=0,
        second=0,
        microsecond=0,
    )


def _latest_predictions(
    rows: list[dict[str, object]],
) -> dict[tuple[str, datetime], dict[str, object]]:
    latest: dict[tuple[str, datetime], dict[str, object]] = {}
    for row in rows:
        key = (str(row["camera_id"]), _hour_key(row))
        existing = latest.get(key)
        candidate_order = (
            _as_datetime(row["predicted_at"]),
            str(row["model_version"]),
        )
        existing_order = (
            (_as_datetime(existing["predicted_at"]), str(existing["model_version"]))
            if existing is not None
            else None
        )
        if existing_order is None or candidate_order > existing_order:
            latest[key] = row
    return latest


def calculate_metrics(
    traffic: list[dict[str, object]],
    violations: list[dict[str, object]],
    daily: list[dict[str, object]],
    predictions: list[dict[str, object]],
) -> DashboardMetrics:
    vehicles_by_hour: defaultdict[datetime, float] = defaultdict(float)
    violations_by_hour: defaultdict[datetime, float] = defaultdict(float)
    for row in traffic:
        vehicles_by_hour[_hour_key(row)] += float(row["vehicle_count"])
    for row in violations:
        violations_by_hour[_hour_key(row)] += float(row["count"])

    observed_hours = len(vehicles_by_hour)
    average_vehicles = (
        sum(vehicles_by_hour.values()) / observed_hours if observed_hours else None
    )
    average_violations = (
        sum(violations_by_hour.get(hour, 0.0) for hour in vehicles_by_hour)
        / observed_hours
        if observed_hours
        else None
    )

    daily_vehicles = sum(float(row["vehicles"]) for row in daily)
    daily_violations = sum(float(row["violations"]) for row in daily)
    violation_rate = daily_violations / daily_vehicles if daily_vehicles else None

    latest = _latest_predictions(predictions)
    if not latest:
        return DashboardMetrics(
            average_vehicles,
            average_violations,
            violation_rate,
            None,
            None,
            None,
            None,
            None,
        )
    target_hour = max(hour for _, hour in latest)
    target_predictions = [
        row for (_, hour), row in latest.items() if hour == target_hour
    ]
    versions = {str(row["model_version"]) for row in target_predictions}
    fallback = [bool(row["is_fallback"]) for row in target_predictions]
    if all(fallback):
        mode = "Fallback"
    elif any(fallback):
        mode = "Campuran"
    else:
        mode = "ML"
    return DashboardMetrics(
        average_vehicles,
        average_violations,
        violation_rate,
        sum(float(row["predicted_count"]) for row in target_predictions),
        next(iter(versions)) if len(versions) == 1 else "multiple",
        mode,
        max(_as_datetime(row["predicted_at"]) for row in target_predictions),
        target_hour,
    )


def prediction_vs_actual(
    traffic: list[dict[str, object]],
    predictions: list[dict[str, object]],
) -> list[dict[str, object]]:
    actual_by_hour: defaultdict[datetime, float] = defaultdict(float)
    predicted_by_hour: defaultdict[datetime, float] = defaultdict(float)
    for row in traffic:
        actual_by_hour[_hour_key(row)] += float(row["vehicle_count"])
    for (_, hour), row in _latest_predictions(predictions).items():
        predicted_by_hour[hour] += float(row["predicted_count"])
    hours = sorted(set(actual_by_hour) | set(predicted_by_hour))
    return [
        {
            "hour_start": hour.isoformat(),
            "actual_count": actual_by_hour.get(hour),
            "predicted_count": predicted_by_hour.get(hour),
        }
        for hour in hours
    ]


def quality_metrics(
    quality: dict[str, object],
    now: datetime | None = None,
) -> QualityMetrics:
    dq_rows = quality.get("dq", [])
    summaries = [
        row
        for row in dq_rows
        if isinstance(row, dict) and row.get("rule") == "__dataset__"
    ] if isinstance(dq_rows, list) else []
    dq_pass_rate = (
        sum(str(row.get("status", "")).lower() == "pass" for row in summaries)
        / len(summaries)
        if summaries
        else None
    )

    freshness_rows = quality.get("freshness", [])
    rows = (
        [row for row in freshness_rows if isinstance(row, dict)]
        if isinstance(freshness_rows, list)
        else []
    )
    gold_times = [
        _as_datetime(row["updated_at"])
        for row in rows
        if row.get("dataset") in _GOLD_DATASETS and row.get("updated_at") is not None
    ]
    stream_times = [
        _as_datetime(row["max_event_ts"])
        for row in rows
        if row.get("dataset") in _STREAM_DATASETS and row.get("max_event_ts") is not None
    ]
    reference_time = now or datetime.now(timezone.utc)
    if reference_time.utcoffset() is None:
        raise ValueError("Waktu pembanding harus menyertakan offset zona waktu.")
    stream_lag = (
        (reference_time - max(stream_times)).total_seconds() if stream_times else None
    )
    return QualityMetrics(
        dq_pass_rate=dq_pass_rate,
        gold_updated_at=max(gold_times) if gold_times else None,
        stream_lag_seconds=stream_lag,
    )
