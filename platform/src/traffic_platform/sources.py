"""Ambil snapshot mentah dari 3 sumber batch dan hitung grain-nya."""

from __future__ import annotations

from dataclasses import dataclass, field

import requests

REGISTRY_URL = "https://cctv.jogjakota.go.id/home/getdata"
WEATHER_URL = "https://api.bmkg.go.id/publik/prakiraan-cuaca"
CALENDAR_URL = (
    "https://raw.githubusercontent.com/guangrei/APIHariLibur_V2/main/calendar.json"
)

# adm4 untuk tiga kamera aktif (lihat docs/batch-sources.md).
ACTIVE_ADM4 = ("34.71.12.1003", "34.71.13.1005", "34.71.08.1003")

USER_AGENT = "traffic-mesh-platform/0.1 (DABD)"


@dataclass(frozen=True)
class Fetched:
    source: str
    endpoint: str
    payload: bytes
    content_type: str
    row_count: int
    partition: str = ""
    extra: dict = field(default_factory=dict)


def _json(response: requests.Response):
    response.raise_for_status()
    return response.json()


def fetch_registry(timeout: float = 30.0) -> Fetched:
    response = requests.get(
        REGISTRY_URL,
        headers={"X-Requested-With": "XMLHttpRequest", "User-Agent": USER_AGENT},
        timeout=timeout,
    )
    data = _json(response)
    if not isinstance(data, list):
        raise ValueError(f"registry: respons bukan array ({type(data).__name__})")
    ptz = sum(1 for row in data if "PTZ" in str(row.get("cctv_title", "")))
    return Fetched(
        source="registry",
        endpoint=REGISTRY_URL,
        payload=response.content,
        content_type=response.headers.get("Content-Type", "application/json"),
        row_count=len(data),
        extra={"ptz": ptz, "non_ptz": len(data) - ptz},
    )


def fetch_weather(adm4: str, timeout: float = 30.0) -> Fetched:
    response = requests.get(
        WEATHER_URL,
        params={"adm4": adm4},
        timeout=timeout,
        headers={"User-Agent": USER_AGENT},
    )
    data = _json(response)
    lokasi = data["lokasi"]
    days = data["data"][0]["cuaca"]
    slots = sum(len(day) for day in days)
    return Fetched(
        source="weather",
        endpoint=response.url,
        payload=response.content,
        content_type=response.headers.get("Content-Type", "application/json"),
        row_count=slots,
        partition=f"adm4={adm4}",
        extra={
            "adm4": adm4,
            "desa": lokasi.get("desa"),
            "kecamatan": lokasi.get("kecamatan"),
            "days": len(days),
            "slots_per_day": [len(day) for day in days],
        },
    )


def fetch_calendar(timeout: float = 30.0) -> Fetched:
    response = requests.get(
        CALENDAR_URL, timeout=timeout, headers={"User-Agent": USER_AGENT}
    )
    data = _json(response)
    if not isinstance(data, dict):
        raise ValueError(f"calendar: respons bukan objek ({type(data).__name__})")
    entries_2026 = sum(1 for key in data if key.startswith("2026-"))
    return Fetched(
        source="calendar",
        endpoint=CALENDAR_URL,
        payload=response.content,
        content_type=response.headers.get("Content-Type", "application/json"),
        row_count=len(data),
        extra={"entries_2026": entries_2026},
    )
