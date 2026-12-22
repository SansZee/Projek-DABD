from __future__ import annotations

import html
import json
import os
import sys
from datetime import datetime, timedelta
from pathlib import Path
from urllib.error import URLError
from urllib.request import Request, urlopen
from zoneinfo import ZoneInfo

import altair as alt
import pandas as pd
import streamlit as st
import streamlit.components.v1 as components

_APP_ROOT = Path(__file__).resolve().parents[1]
if str(_APP_ROOT) not in sys.path and (_APP_ROOT / "traffic_platform").is_dir():
    sys.path.insert(0, str(_APP_ROOT))

from traffic_platform.dashboard_data import (
    DashboardAPIError,
    calculate_metrics,
    fetch_dashboard_data,
    filter_rows,
    prediction_vs_actual,
    quality_metrics,
)

_JAKARTA = ZoneInfo("Asia/Jakarta")
_BMKG_URL = "https://api.bmkg.go.id/publik/prakiraan-cuaca"
_USER_AGENT = "traffic-mesh-platform/0.1 (DABD)"
_ACTIVE_CAMERAS: dict[str, dict[str, object]] = {
    "JGJ-157": {
        "title": "Simpang Jogokariyan V. Selatan",
        "kecamatan": "Mergangsan",
        "adm4": "34.71.12.1003",
        "lat": -7.824677,
        "lon": 110.367727,
    },
    "JGJ-167": {
        "title": "Simpang Gambiran 2 - Jl. Veteran",
        "kecamatan": "Umbulharjo",
        "adm4": "34.71.13.1005",
        "lat": -7.814407,
        "lon": 110.391644,
    },
    "JGJ-172": {
        "title": "Simpang Pasar Gading 1 (Timur)",
        "kecamatan": "Mantrijeron",
        "adm4": "34.71.08.1003",
        "lat": -7.813959,
        "lon": 110.362880,
    },
}

_CUSTOM_CSS = """
<style>
    @import url('https://fonts.googleapis.com/css2?family=JetBrains+Mono:wght@500;700&family=Plus+Jakarta+Sans:wght@400;500;600;700;800&display=swap');

    html, body, [class*="css"], .stApp {
        font-family: 'Plus Jakarta Sans', -apple-system, BlinkMacSystemFont, 'Segoe UI', sans-serif;
    }

    .stApp {
        background-color: #060b16;
        background-image:
            radial-gradient(circle at 12% 8%, rgba(56, 189, 248, 0.13), transparent 36%),
            radial-gradient(circle at 88% 12%, rgba(167, 139, 250, 0.10), transparent 34%),
            radial-gradient(circle at 72% 88%, rgba(245, 158, 11, 0.08), transparent 38%),
            radial-gradient(rgba(148, 163, 184, 0.09) 1px, transparent 1px);
        background-size: 100% 100%, 100% 100%, 100% 100%, 24px 24px;
    }

    #MainMenu, footer {
        visibility: hidden;
        height: 0;
    }
    header[data-testid="stHeader"] {
        background: transparent;
        backdrop-filter: none;
    }

    .block-container {
        padding-top: 1.0rem;
        padding-bottom: 2.5rem;
        max-width: 1460px;
    }

    [data-testid="stSidebar"] {
        background: linear-gradient(180deg, rgba(10, 17, 32, 0.96) 0%, rgba(6, 11, 22, 0.98) 100%);
        border-right: 1px solid rgba(56, 189, 248, 0.16);
    }
    [data-testid="stSidebar"] .stButton > button {
        width: 100%;
        border-radius: 10px;
        border: 1px solid rgba(56, 189, 248, 0.4);
        background: linear-gradient(135deg, rgba(14, 116, 144, 0.45), rgba(30, 64, 175, 0.35));
        color: #f8fafc;
        font-weight: 600;
        transition: all 0.18s ease;
    }
    [data-testid="stSidebar"] .stButton > button:hover {
        border-color: #38bdf8;
        box-shadow: 0 0 18px rgba(56, 189, 248, 0.32);
        transform: translateY(-1px);
    }

    .hero-banner {
        position: relative;
        overflow: hidden;
        background:
            radial-gradient(circle at 86% 18%, rgba(56, 189, 248, 0.24), transparent 44%),
            radial-gradient(circle at 14% 84%, rgba(245, 158, 11, 0.13), transparent 40%),
            linear-gradient(135deg, rgba(11, 18, 34, 0.95) 0%, rgba(21, 32, 54, 0.92) 55%, rgba(12, 58, 74, 0.92) 100%);
        border: 1px solid rgba(56, 189, 248, 0.32);
        border-radius: 18px;
        padding: 1.3rem 1.7rem;
        margin-bottom: 0.95rem;
        box-shadow: 0 16px 40px rgba(2, 6, 23, 0.45), inset 0 1px 0 rgba(255, 255, 255, 0.06);
        backdrop-filter: blur(12px);
        color: #f8fafc;
    }
    .hero-top {
        display: flex;
        flex-wrap: wrap;
        align-items: center;
        justify-content: space-between;
        gap: 0.85rem;
    }
    .hero-title {
        font-size: 1.75rem;
        font-weight: 800;
        letter-spacing: -0.03em;
        margin: 0;
        background: linear-gradient(90deg, #f8fafc 0%, #bae6fd 58%, #38bdf8 100%);
        -webkit-background-clip: text;
        -webkit-text-fill-color: transparent;
    }
    .hero-sub {
        margin: 0.35rem 0 0 0;
        color: #cbd5e1;
        font-size: 0.89rem;
    }
    .hero-badges {
        display: flex;
        flex-wrap: wrap;
        align-items: center;
        gap: 0.5rem;
    }
    .status-pill {
        display: inline-flex;
        align-items: center;
        gap: 0.48rem;
        padding: 0.38rem 0.95rem;
        border-radius: 999px;
        font-size: 0.78rem;
        font-weight: 700;
        letter-spacing: 0.02em;
        background: rgba(15, 23, 42, 0.72);
        border: 1px solid rgba(56, 189, 248, 0.45);
        color: #7dd3fc;
        white-space: nowrap;
        backdrop-filter: blur(6px);
    }
    @keyframes pulseDot {
        0%, 100% { opacity: 1; transform: scale(1); }
        50% { opacity: 0.55; transform: scale(1.28); }
    }
    .status-dot {
        width: 8px;
        height: 8px;
        border-radius: 50%;
        background: #22c55e;
        box-shadow: 0 0 10px rgba(34, 197, 94, 0.95);
        animation: pulseDot 1.9s ease-in-out infinite;
    }

    /* Bento KPI cards with distinct top accent colors */
    [data-testid="stMetric"] {
        background: linear-gradient(180deg, rgba(20, 30, 48, 0.84) 0%, rgba(10, 16, 29, 0.94) 100%);
        border: 1px solid rgba(148, 163, 184, 0.18);
        border-top: 3px solid #38bdf8;
        border-radius: 14px;
        padding: 0.95rem 1.1rem;
        box-shadow: 0 8px 24px rgba(2, 6, 23, 0.28), inset 0 1px 0 rgba(255, 255, 255, 0.04);
        backdrop-filter: blur(10px);
        transition: transform 0.18s ease, border-color 0.18s ease, box-shadow 0.18s ease;
    }
    [data-testid="stMetric"]:hover {
        transform: translateY(-3px);
        border-color: rgba(56, 189, 248, 0.48);
        box-shadow: 0 12px 28px rgba(2, 6, 23, 0.42), 0 0 16px rgba(56, 189, 248, 0.14);
    }
    div[data-testid="stHorizontalBlock"] > div[data-testid="stColumn"]:nth-child(2) [data-testid="stMetric"] {
        border-top-color: #fb7185;
    }
    div[data-testid="stHorizontalBlock"] > div[data-testid="stColumn"]:nth-child(3) [data-testid="stMetric"] {
        border-top-color: #a78bfa;
    }
    div[data-testid="stHorizontalBlock"] > div[data-testid="stColumn"]:nth-child(4) [data-testid="stMetric"] {
        border-top-color: #f59e0b;
    }
    [data-testid="stMetricLabel"] {
        font-size: 0.75rem;
        font-weight: 700;
        color: #94a3b8;
        text-transform: uppercase;
        letter-spacing: 0.05em;
    }
    [data-testid="stMetricValue"] {
        font-family: 'JetBrains Mono', 'Plus Jakarta Sans', monospace;
        font-size: 1.52rem;
        font-weight: 700;
        color: #f8fafc;
        font-variant-numeric: tabular-nums;
    }

    /* Glass frame around Altair charts, tables, and expanders */
    [data-testid="stVegaLiteChart"] {
        background: linear-gradient(180deg, rgba(16, 24, 40, 0.76) 0%, rgba(10, 16, 29, 0.88) 100%);
        border: 1px solid rgba(148, 163, 184, 0.18);
        border-radius: 14px;
        padding: 0.7rem 0.75rem 0.3rem 0.55rem;
        box-shadow: 0 8px 24px rgba(2, 6, 23, 0.25);
        backdrop-filter: blur(8px);
    }
    [data-testid="stDataFrame"] {
        border: 1px solid rgba(148, 163, 184, 0.18);
        border-radius: 12px;
        overflow: hidden;
        box-shadow: 0 6px 18px rgba(2, 6, 23, 0.22);
    }
    [data-testid="stExpander"] {
        background: rgba(13, 21, 38, 0.72);
        border: 1px solid rgba(148, 163, 184, 0.2);
        border-radius: 12px;
        backdrop-filter: blur(8px);
    }

    .section-header {
        display: flex;
        flex-wrap: wrap;
        align-items: center;
        justify-content: space-between;
        gap: 0.5rem;
        margin-top: 1.25rem;
        margin-bottom: 0.65rem;
        padding-bottom: 0.42rem;
        border-bottom: 1px solid rgba(148, 163, 184, 0.2);
    }
    .section-title {
        font-size: 1.12rem;
        font-weight: 700;
        letter-spacing: -0.015em;
        margin: 0;
        color: #f1f5f9;
    }
    .panel-label {
        font-size: 0.86rem;
        font-weight: 600;
        color: #cbd5e1;
        margin: 0.15rem 0 0.45rem 0;
    }
    .badge {
        display: inline-block;
        padding: 0.22rem 0.72rem;
        border-radius: 999px;
        font-size: 0.74rem;
        font-weight: 700;
        letter-spacing: 0.015em;
    }
    .badge-ok {
        background: rgba(34, 197, 94, 0.15);
        color: #4ade80;
        border: 1px solid rgba(34, 197, 94, 0.4);
    }
    .badge-warn {
        background: rgba(245, 158, 11, 0.16);
        color: #fbbf24;
        border: 1px solid rgba(245, 158, 11, 0.4);
    }
    .badge-danger {
        background: rgba(244, 63, 94, 0.16);
        color: #fb7185;
        border: 1px solid rgba(244, 63, 94, 0.42);
    }
    .badge-muted {
        background: rgba(148, 163, 184, 0.14);
        color: #cbd5e1;
        border: 1px solid rgba(148, 163, 184, 0.3);
    }

    .weather-card {
        background:
            radial-gradient(circle at 92% 16%, rgba(56, 189, 248, 0.18), transparent 46%),
            linear-gradient(180deg, rgba(20, 30, 48, 0.86) 0%, rgba(10, 16, 29, 0.95) 100%);
        border: 1px solid rgba(56, 189, 248, 0.26);
        border-top: 3px solid #38bdf8;
        border-radius: 14px;
        padding: 1rem 1.15rem;
        box-shadow: 0 8px 22px rgba(2, 6, 23, 0.28);
        backdrop-filter: blur(8px);
        transition: transform 0.18s ease, border-color 0.18s ease;
        height: 100%;
    }
    .weather-card:hover {
        transform: translateY(-2px);
        border-color: rgba(56, 189, 248, 0.5);
    }
    .weather-head {
        display: flex;
        justify-content: space-between;
        align-items: flex-start;
        gap: 0.5rem;
        margin-bottom: 0.55rem;
    }
    .weather-cam {
        font-size: 0.92rem;
        font-weight: 700;
        color: #f8fafc;
        margin: 0;
    }
    .weather-loc {
        font-size: 0.76rem;
        color: #94a3b8;
        margin: 0.12rem 0 0 0;
    }
    .weather-main {
        display: flex;
        align-items: center;
        gap: 0.75rem;
        margin: 0.45rem 0 0.7rem 0;
    }
    .weather-icon {
        font-size: 2.1rem;
        line-height: 1;
    }
    .weather-temp {
        font-family: 'JetBrains Mono', monospace;
        font-size: 1.72rem;
        font-weight: 700;
        color: #f8fafc;
        line-height: 1.05;
    }
    .weather-desc {
        font-size: 0.85rem;
        font-weight: 600;
        color: #7dd3fc;
        margin-top: 0.15rem;
    }
    .weather-chips {
        display: flex;
        flex-wrap: wrap;
        gap: 0.4rem;
        margin-top: 0.45rem;
    }
    .weather-chip {
        font-size: 0.73rem;
        color: #e2e8f0;
        background: rgba(15, 23, 42, 0.76);
        border: 1px solid rgba(148, 163, 184, 0.24);
        border-radius: 999px;
        padding: 0.2rem 0.6rem;
        white-space: nowrap;
    }
    .weather-foot {
        font-size: 0.72rem;
        color: #94a3b8;
        margin-top: 0.65rem;
    }
</style>
"""


def _format_timestamp(value: datetime | None) -> str:
    if value is None:
        return "Belum tersedia"
    return value.astimezone(_JAKARTA).strftime("%d %b %Y, %H:%M WIB")


def _format_count(value: float | None) -> str:
    return "—" if value is None else f"{value:,.1f}"


def _format_integer(value: float | None) -> str:
    return "—" if value is None else f"{value:,.0f}"


def _format_duration(seconds: float | None) -> str:
    if seconds is None:
        return "Belum tersedia"
    if seconds < 0:
        return "Periksa clock skew"
    minutes = int(seconds // 60)
    if minutes < 60:
        return f"{minutes} menit"
    hours, remainder = divmod(minutes, 60)
    if hours < 24:
        return f"{hours} jam {remainder} menit"
    days, remainder = divmod(hours, 24)
    return f"{days} hari {remainder} jam"


def _status_display(status: object) -> str:
    raw = str(status or "").lower()
    icons = {
        "pass": "✅ pass",
        "degraded": "⚠️ degraded",
        "blocked": "🛑 blocked",
        "fail": "❌ fail",
    }
    return icons.get(raw, raw or "—")


def _severity_display(severity: object) -> str:
    raw = str(severity or "").lower()
    if raw == "error":
        return "🛑 error"
    if raw == "warn":
        return "⚠️ warn"
    return raw or "—"


def _weather_icon(desc: str) -> str:
    text = desc.lower()
    if "petir" in text or "thunder" in text:
        return "⛈️"
    if "hujan lebat" in text or "heavy rain" in text:
        return "🌧️"
    if "hujan" in text or "rain" in text or "gerimis" in text:
        return "🌦️"
    if "kabut" in text or "fog" in text or "asap" in text:
        return "🌫️"
    if "berawan" in text or "cloudy" in text:
        return "⛅"
    if "cerah" in text or "clear" in text:
        return "☀️"
    return "🌤️"


def _parse_bmkg_slot_time(slot: dict[str, object]) -> datetime | None:
    raw = slot.get("local_datetime")
    if not isinstance(raw, str) or not raw.strip():
        return None
    try:
        return datetime.strptime(raw.strip(), "%Y-%m-%d %H:%M:%S").replace(tzinfo=_JAKARTA)
    except ValueError:
        return None


@st.cache_data(ttl=900, show_spinner=False)
def fetch_live_weather(adm4: str) -> dict[str, object] | None:
    """Fetch nearest BMKG forecast slot for an active adm4 code (cached 15 min)."""
    request = Request(
        f"{_BMKG_URL}?adm4={adm4}",
        headers={"Accept": "application/json", "User-Agent": _USER_AGENT},
    )
    try:
        with urlopen(request, timeout=6) as response:
            payload = json.loads(response.read())
    except (URLError, TimeoutError, json.JSONDecodeError, ValueError, OSError):
        return None

    data_items = payload.get("data") if isinstance(payload, dict) else None
    if not isinstance(data_items, list) or not data_items:
        return None
    day_groups = data_items[0].get("cuaca") if isinstance(data_items[0], dict) else None
    if not isinstance(day_groups, list):
        return None

    slots: list[tuple[datetime, dict[str, object]]] = []
    for day in day_groups:
        if not isinstance(day, list):
            continue
        for slot in day:
            if not isinstance(slot, dict):
                continue
            slot_dt = _parse_bmkg_slot_time(slot)
            if slot_dt is not None:
                slots.append((slot_dt, slot))
    if not slots:
        return None

    now_wib = datetime.now(_JAKARTA)
    best_dt, best_slot = min(slots, key=lambda item: abs((item[0] - now_wib).total_seconds()))
    lokasi = payload.get("lokasi") if isinstance(payload.get("lokasi"), dict) else {}
    tp_raw = best_slot.get("tp")
    return {
        "adm4": adm4,
        "desa": str(lokasi.get("desa") or ""),
        "kecamatan": str(lokasi.get("kecamatan") or ""),
        "local_time": best_dt.strftime("%d %b %Y, %H:%M WIB"),
        "temp_c": best_slot.get("t"),
        "humidity_pct": best_slot.get("hu"),
        "wind_speed": best_slot.get("ws"),
        "wind_dir": str(best_slot.get("wd") or ""),
        "cloud_pct": best_slot.get("tcc"),
        "precip_mm": float(tp_raw) if isinstance(tp_raw, (int, float)) else None,
        "weather_desc": str(best_slot.get("weather_desc") or "Tidak diketahui"),
    }


def _render_live_clock_bar(last_sync_label: str, auto_label: str) -> None:
    """Render a compact ticking WIB digital clock widget without blocking Streamlit."""
    safe_sync = html.escape(last_sync_label)
    safe_auto = html.escape(auto_label)
    components.html(
        f"""
        <!DOCTYPE html>
        <html>
        <head>
          <meta charset="utf-8" />
          <style>
            @import url('https://fonts.googleapis.com/css2?family=JetBrains+Mono:wght@500;700&family=Plus+Jakarta+Sans:wght@500;600&display=swap');
            html, body {{ margin: 0; padding: 0; background: transparent; overflow: hidden; }}
            .bar {{
              display: flex;
              flex-wrap: wrap;
              align-items: center;
              justify-content: space-between;
              gap: 8px;
              font-family: 'Plus Jakarta Sans', sans-serif;
              font-size: 12.5px;
              color: #cbd5e1;
              padding: 2px 2px 0 2px;
            }}
            .clock-pill {{
              display: inline-flex;
              align-items: center;
              gap: 7px;
              background: rgba(15, 23, 42, 0.8);
              border: 1px solid rgba(56, 189, 248, 0.35);
              border-radius: 999px;
              padding: 4px 12px;
              color: #7dd3fc;
              font-family: 'JetBrains Mono', monospace;
              font-weight: 700;
              font-size: 12px;
              letter-spacing: 0.02em;
            }}
            .dot {{
              width: 7px;
              height: 7px;
              border-radius: 50%;
              background: #38bdf8;
              box-shadow: 0 0 8px rgba(56, 189, 248, 0.9);
            }}
            .meta {{
              display: inline-flex;
              align-items: center;
              gap: 10px;
              color: #94a3b8;
            }}
            .chip {{
              background: rgba(15, 23, 42, 0.72);
              border: 1px solid rgba(148, 163, 184, 0.24);
              border-radius: 999px;
              padding: 3px 10px;
              font-size: 11.5px;
              color: #e2e8f0;
            }}
          </style>
        </head>
        <body>
          <div class="bar">
            <span class="clock-pill"><span class="dot"></span><span id="wib-clock">Memuat jam WIB...</span></span>
            <span class="meta">
              <span>Sinkron terakhir: <strong style="color:#e2e8f0">{safe_sync}</strong></span>
              <span class="chip">{safe_auto}</span>
            </span>
          </div>
          <script>
            const fmt = new Intl.DateTimeFormat('id-ID', {{
              timeZone: 'Asia/Jakarta',
              weekday: 'short',
              day: '2-digit',
              month: 'short',
              year: 'numeric',
              hour: '2-digit',
              minute: '2-digit',
              second: '2-digit',
              hour12: false
            }});
            function tick() {{
              document.getElementById('wib-clock').textContent = fmt.format(new Date()).replace(/\\./g, ':') + ' WIB';
            }}
            tick();
            setInterval(tick, 1000);
          </script>
        </body>
        </html>
        """,
        height=34,
    )


def _render_camera_map(
    daily_rows: list[dict[str, object]],
    weather_map: dict[str, dict[str, object]],
    selected_camera: str | None,
) -> None:
    """Render an interactive Leaflet dark mini-map for the 3 active Yogyakarta CCTV nodes."""
    totals: dict[str, dict[str, float]] = {}
    for row in daily_rows:
        cid = str(row.get("camera_id", ""))
        entry = totals.setdefault(cid, {"vehicles": 0.0, "violations": 0.0})
        entry["vehicles"] += float(row.get("vehicles") or 0.0)
        entry["violations"] += float(row.get("violations") or 0.0)

    markers = []
    for cid, meta in _ACTIVE_CAMERAS.items():
        if selected_camera is not None and cid != selected_camera:
            continue
        stat = totals.get(cid, {"vehicles": 0.0, "violations": 0.0})
        veh = stat["vehicles"]
        vio = stat["violations"]
        rate_pct = (vio / veh * 100.0) if veh > 0 else 0.0
        if rate_pct >= 2.2:
            color = "#fb7185"
        elif rate_pct >= 1.8:
            color = "#f59e0b"
        else:
            color = "#22c55e"
        w = weather_map.get(cid)
        weather_text = (
            f"{_weather_icon(str(w.get('weather_desc', '')))} {w.get('temp_c', '—')}°C · {w.get('weather_desc', '')}"
            if w
            else "Cuaca belum tersedia"
        )
        markers.append(
            {
                "id": cid,
                "title": str(meta["title"]),
                "kecamatan": str(meta["kecamatan"]),
                "adm4": str(meta["adm4"]),
                "lat": float(meta["lat"]),
                "lon": float(meta["lon"]),
                "vehicles": int(veh),
                "violations": int(vio),
                "rate": round(rate_pct, 2),
                "color": color,
                "weather": weather_text,
            }
        )

    payload = json.dumps(markers, ensure_ascii=False).replace("</", "<\\/")
    zoom_level = 15 if len(markers) == 1 else 13
    components.html(
        f"""
        <!DOCTYPE html>
        <html>
        <head>
          <meta charset="utf-8" />
          <link rel="stylesheet" href="https://unpkg.com/leaflet@1.9.4/dist/leaflet.css" />
          <script src="https://unpkg.com/leaflet@1.9.4/dist/leaflet.js"></script>
          <style>
            html, body, #map {{
              margin: 0;
              padding: 0;
              width: 100%;
              height: 100%;
              background: #0a1120;
              font-family: 'Plus Jakarta Sans', -apple-system, sans-serif;
            }}
            .map-wrap {{
              position: relative;
              width: 100%;
              height: 315px;
              border-radius: 14px;
              overflow: hidden;
              border: 1px solid rgba(56, 189, 248, 0.25);
              box-shadow: 0 10px 26px rgba(2, 6, 23, 0.35);
            }}
            .leaflet-popup-content-wrapper {{
              background: #0f172a;
              color: #f8fafc;
              border: 1px solid rgba(56, 189, 248, 0.35);
              border-radius: 12px;
              box-shadow: 0 8px 24px rgba(0, 0, 0, 0.45);
            }}
            .leaflet-popup-tip {{
              background: #0f172a;
            }}
            .leaflet-tile-pane {{
              filter: invert(100%) hue-rotate(180deg) brightness(0.90) contrast(0.94) saturate(0.75);
            }}
            .leaflet-control-attribution {{
              background: rgba(10, 17, 32, 0.78) !important;
              color: #94a3b8 !important;
            }}
            .leaflet-control-attribution a {{
              color: #7dd3fc !important;
            }}
            .cam-dot {{
              position: relative;
              width: 18px;
              height: 18px;
              border-radius: 50%;
              border: 2.5px solid #f8fafc;
              box-shadow: 0 0 14px currentColor;
            }}
            @keyframes ripple {{
              0% {{ transform: scale(1); opacity: 0.7; }}
              100% {{ transform: scale(2.8); opacity: 0; }}
            }}
            .cam-dot::after {{
              content: "";
              position: absolute;
              inset: -3px;
              border-radius: 50%;
              border: 2px solid currentColor;
              animation: ripple 2s ease-out infinite;
            }}
            .cam-label {{
              background: rgba(10, 17, 32, 0.88);
              border: 1px solid rgba(56, 189, 248, 0.45);
              color: #f8fafc;
              font-size: 11px;
              font-weight: 700;
              padding: 2px 7px;
              border-radius: 999px;
              white-space: nowrap;
              box-shadow: 0 4px 12px rgba(0, 0, 0, 0.4);
            }}
            .legend {{
              position: absolute;
              bottom: 10px;
              left: 10px;
              z-index: 900;
              background: rgba(10, 17, 32, 0.86);
              border: 1px solid rgba(148, 163, 184, 0.25);
              border-radius: 10px;
              padding: 6px 10px;
              color: #cbd5e1;
              font-size: 11px;
              display: flex;
              gap: 10px;
              backdrop-filter: blur(6px);
            }}
            .legend span {{ display: inline-flex; align-items: center; gap: 4px; }}
            .sw {{ width: 8px; height: 8px; border-radius: 50%; display: inline-block; }}
            .fallback {{
              display: grid;
              grid-template-columns: repeat(auto-fit, minmax(220px, 1fr));
              gap: 10px;
              padding: 16px;
              color: #e2e8f0;
            }}
            .fb-card {{
              background: #111c33;
              border: 1px solid rgba(56, 189, 248, 0.28);
              border-radius: 10px;
              padding: 12px;
              font-size: 12px;
            }}
          </style>
        </head>
        <body>
          <div class="map-wrap">
            <div id="map"></div>
            <div class="legend">
              <span><i class="sw" style="background:#22c55e"></i>&lt; 1.8%</span>
              <span><i class="sw" style="background:#f59e0b"></i>1.8–2.2%</span>
              <span><i class="sw" style="background:#fb7185"></i>&ge; 2.2%</span>
            </div>
          </div>
          <script>
            const cams = {payload};
            function esc(s) {{
              return String(s).replace(/[&<>"']/g, c => ({{'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}}[c]));
            }}
            if (typeof L === 'undefined') {{
              document.getElementById('map').innerHTML =
                '<div class="fallback">' + cams.map(c =>
                  `<div class="fb-card"><strong>${{esc(c.id)}}</strong> · ${{esc(c.kecamatan)}}<br/>` +
                  `${{esc(c.title)}}<br/>Koordinat: ${{c.lat.toFixed(5)}}, ${{c.lon.toFixed(5)}}<br/>` +
                  `Kendaraan: ${{c.vehicles.toLocaleString('id-ID')}} · Pelanggaran: ${{c.violations}} (${{c.rate}}%)<br/>` +
                  `${{esc(c.weather)}}</div>`
                ).join('') + '</div>';
            }} else {{
              const map = L.map('map', {{ zoomControl: true, attributionControl: true }});
              L.tileLayer('https://tile.openstreetmap.org/{{z}}/{{x}}/{{y}}.png', {{
                attribution: '&copy; OpenStreetMap contributors',
                maxZoom: 19
              }}).addTo(map);
              const bounds = [];
              cams.forEach(c => {{
                bounds.push([c.lat, c.lon]);
                const icon = L.divIcon({{
                  className: '',
                  html: `<div class="cam-dot" style="background:${{c.color}};color:${{c.color}}"></div>`,
                  iconSize: [18, 18],
                  iconAnchor: [9, 9]
                }});
                const marker = L.marker([c.lat, c.lon], {{ icon }}).addTo(map);
                marker.bindTooltip(`<span class="cam-label">${{esc(c.id)}} · ${{c.rate}}%</span>`, {{
                  permanent: true,
                  direction: 'top',
                  offset: [0, -10],
                  opacity: 1,
                  className: 'leaflet-label-clean'
                }});
                marker.bindPopup(`
                  <div style="min-width:210px;font-size:12px;line-height:1.45">
                    <div style="font-weight:700;font-size:13px;color:#38bdf8">${{esc(c.id)}} · ${{esc(c.kecamatan)}}</div>
                    <div style="color:#cbd5e1;margin-bottom:6px">${{esc(c.title)}}</div>
                    <div>Kendaraan: <strong>${{c.vehicles.toLocaleString('id-ID')}}</strong></div>
                    <div>Pelanggaran: <strong>${{c.violations.toLocaleString('id-ID')}}</strong> (<span style="color:${{c.color}};font-weight:700">${{c.rate}}%</span>)</div>
                    <div style="margin-top:4px;color:#7dd3fc">${{esc(c.weather)}}</div>
                    <div style="margin-top:4px;font-size:10.5px;color:#94a3b8">${{c.lat.toFixed(5)}}, ${{c.lon.toFixed(5)}} · ${{esc(c.adm4)}}</div>
                  </div>
                `);
              }});
              if (bounds.length === 1) {{
                map.setView(bounds[0], {zoom_level});
              }} else if (bounds.length > 1) {{
                map.fitBounds(bounds, {{ padding: [52, 52], maxZoom: 14 }});
              }} else {{
                map.setView([-7.817, 110.374], 13);
              }}
            }}
          </script>
        </body>
        </html>
        """,
        height=320,
    )


def _render_weather_card(cam_id: str, meta: dict[str, object], weather: dict[str, object]) -> None:
    desc = str(weather.get("weather_desc") or "Tidak diketahui")
    icon = _weather_icon(desc)
    temp = weather.get("temp_c")
    temp_str = "—" if temp is None else f"{temp}°C"
    humidity = weather.get("humidity_pct")
    wind_speed = weather.get("wind_speed")
    wind_dir = str(weather.get("wind_dir") or "").strip()
    cloud = weather.get("cloud_pct")
    precip = weather.get("precip_mm")

    chips: list[str] = []
    if humidity is not None:
        chips.append(f'<span class="weather-chip">💧 Kelembapan {html.escape(str(humidity))}%</span>')
    if wind_speed is not None:
        dir_suffix = f" ({html.escape(wind_dir)})" if wind_dir else ""
        chips.append(f'<span class="weather-chip">💨 Angin {html.escape(str(wind_speed))} km/j{dir_suffix}</span>')
    if precip is not None:
        chips.append(f'<span class="weather-chip">🌧️ Hujan {precip:.1f} mm</span>')
    if cloud is not None:
        chips.append(f'<span class="weather-chip">☁️ Awan {html.escape(str(cloud))}%</span>')

    st.markdown(
        f"""
        <div class="weather-card">
            <div class="weather-head">
                <div>
                    <p class="weather-cam">{html.escape(cam_id)} · {html.escape(str(meta['kecamatan']))}</p>
                    <p class="weather-loc">{html.escape(str(meta['title']))}</p>
                </div>
                <span class="badge badge-muted">{html.escape(str(meta['adm4']))}</span>
            </div>
            <div class="weather-main">
                <div class="weather-icon">{icon}</div>
                <div>
                    <div class="weather-temp">{html.escape(temp_str)}</div>
                    <div class="weather-desc">{html.escape(desc)}</div>
                </div>
            </div>
            <div class="weather-chips">{"".join(chips)}</div>
            <div class="weather-foot">Prakiraan BMKG: {html.escape(str(weather.get('local_time') or '—'))}</div>
        </div>
        """,
        unsafe_allow_html=True,
    )


def _style_chart(chart: alt.Chart) -> alt.Chart:
    """Apply consistent dark Slate Navy command-center styling to Altair charts."""
    return (
        chart.configure_view(strokeOpacity=0)
        .configure_axis(
            gridColor="rgba(148, 163, 184, 0.12)",
            domainColor="rgba(148, 163, 184, 0.22)",
            tickColor="rgba(148, 163, 184, 0.22)",
            labelColor="#cbd5e1",
            titleColor="#94a3b8",
            labelFontSize=11,
            titleFontSize=12,
        )
        .configure_legend(
            labelColor="#e2e8f0",
            titleColor="#94a3b8",
            labelFontSize=12,
        )
        .properties(background="transparent")
    )


def _build_hourly_area_chart(
    frame: pd.DataFrame,
    value_col: str,
    y_title: str,
    stroke_color: str,
    gradient_top: str,
) -> alt.Chart:
    """Create a sleek Altair area+line chart with vertical linear gradient & WIB tooltips."""
    base = alt.Chart(frame).encode(
        x=alt.X(
            "hour_start:T",
            title="Waktu (WIB)",
            axis=alt.Axis(format="%d %b %H:%M", labelAngle=-18),
        ),
        y=alt.Y(f"{value_col}:Q", title=y_title, scale=alt.Scale(zero=True)),
        tooltip=[
            alt.Tooltip("hour_label:N", title="Jam (WIB)"),
            alt.Tooltip(f"{value_col}:Q", title=y_title, format=",.0f"),
        ],
    )
    gradient = alt.Gradient(
        gradient="linear",
        stops=[
            alt.GradientStop(color=gradient_top, offset=0),
            alt.GradientStop(color="rgba(6, 11, 22, 0.0)", offset=1),
        ],
        x1=1,
        x2=1,
        y1=1,
        y2=0,
    )
    area = base.mark_area(color=gradient, interpolate="monotone")
    line = base.mark_line(color=stroke_color, strokeWidth=2.8, interpolate="monotone")
    points = base.mark_circle(color=stroke_color, size=62, stroke="#0f172a", strokeWidth=1.5)
    return _style_chart((area + line + points).properties(height=275).interactive())


def _build_comparison_chart(frame: pd.DataFrame) -> alt.Chart:
    """Create an interactive actual-vs-predicted comparison chart."""
    melted = frame.melt(
        id_vars=["hour_start", "hour_label"],
        value_vars=["actual_count", "predicted_count"],
        var_name="series",
        value_name="jumlah",
    ).dropna(subset=["jumlah"])
    melted["series_label"] = melted["series"].map(
        {"actual_count": "Aktual", "predicted_count": "Prediksi"}
    )
    chart = (
        alt.Chart(melted)
        .mark_line(point=alt.OverlayMarkDef(size=70), strokeWidth=2.9, interpolate="monotone")
        .encode(
            x=alt.X(
                "hour_start:T",
                title="Jam Target (WIB)",
                axis=alt.Axis(format="%d %b %H:%M", labelAngle=-18),
            ),
            y=alt.Y("jumlah:Q", title="Jumlah Kendaraan", scale=alt.Scale(zero=True)),
            color=alt.Color(
                "series_label:N",
                title="Seri",
                scale=alt.Scale(
                    domain=["Aktual", "Prediksi"],
                    range=["#38bdf8", "#f59e0b"],
                ),
                legend=alt.Legend(orient="top"),
            ),
            strokeDash=alt.StrokeDash(
                "series_label:N",
                scale=alt.Scale(
                    domain=["Aktual", "Prediksi"],
                    range=[[1, 0], [6, 4]],
                ),
                legend=None,
            ),
            tooltip=[
                alt.Tooltip("hour_label:N", title="Jam (WIB)"),
                alt.Tooltip("series_label:N", title="Tipe"),
                alt.Tooltip("jumlah:Q", title="Kendaraan", format=",.1f"),
            ],
        )
        .properties(height=295)
        .interactive()
    )
    return _style_chart(chart)


def _mode_badge_html(mode: str | None) -> str:
    if mode == "ML":
        return '<span class="badge badge-ok">Mode: ML Aktif</span>'
    if mode in ("Fallback", "Campuran"):
        return f'<span class="badge badge-warn">Mode: {html.escape(mode)}</span>'
    return '<span class="badge badge-muted">Mode: Belum tersedia</span>'


def _dq_badge_html(dq_pass_rate: float | None, finding_count: int) -> str:
    if dq_pass_rate is None:
        return '<span class="badge badge-muted">DQ: Belum tersedia</span>'
    if dq_pass_rate < 1.0:
        return '<span class="badge badge-danger">DQ: Perlu Tinjauan</span>'
    if finding_count > 0:
        return f'<span class="badge badge-warn">Pass · {finding_count} Warning</span>'
    return '<span class="badge badge-ok">Semua Dataset Pass</span>'


def _split_dq_rows(
    quality_payload: dict[str, object],
) -> tuple[list[dict[str, object]], list[dict[str, object]], list[dict[str, object]]]:
    """Split /api/v1/quality dq rows into dataset summaries, all rules, and findings."""
    raw = quality_payload.get("dq", [])
    rows = [r for r in raw if isinstance(r, dict)] if isinstance(raw, list) else []
    summaries = sorted(
        [r for r in rows if r.get("rule") == "__dataset__"],
        key=lambda r: str(r.get("dataset", "")),
    )
    rules = sorted(
        [r for r in rows if r.get("rule") != "__dataset__"],
        key=lambda r: (str(r.get("dataset", "")), str(r.get("rule", ""))),
    )
    findings = [
        r
        for r in rules
        if int(r.get("failed") or 0) > 0 or str(r.get("status", "")).lower() != "pass"
    ]
    return summaries, rules, findings


st.set_page_config(
    page_title="Traffic Violation Mesh",
    page_icon="🚦",
    layout="wide",
)
st.markdown(_CUSTOM_CSS, unsafe_allow_html=True)

with st.sidebar:
    st.markdown("### 🚦 Kontrol & Autentikasi")
    today = datetime.now(_JAKARTA).date()
    selected_dates = st.date_input(
        "Rentang tanggal (WIB)",
        value=(today - timedelta(days=6), today),
        max_value=today,
    )
    token = st.text_input(
        "JWT viewer",
        type="password",
        help="Gunakan token viewer yang diterbitkan melalui prosedur lokal. Token tidak dikirim lewat URL.",
    )
    st.caption("Gunakan token role `viewer`, bukan `operator`/`admin`.")

if not isinstance(selected_dates, tuple) or len(selected_dates) != 2:
    st.title("Traffic Violation Mesh")
    st.info("Pilih tanggal awal dan akhir untuk memuat dashboard.")
    st.stop()

start_date, end_date = selected_dates
if start_date > end_date:
    st.title("Traffic Violation Mesh")
    st.error("Tanggal awal harus sama dengan atau sebelum tanggal akhir.")
    st.stop()

if not token.strip():
    st.markdown(
        """
        <div class="hero-banner">
            <div class="hero-top">
                <div>
                    <h1 class="hero-title">🚦 Traffic Violation Mesh</h1>
                    <p class="hero-sub">Yogyakarta ATCS · Monitoring Lalu Lintas, Indikasi Pelanggaran, Kualitas Data &amp; Prediksi ML</p>
                </div>
                <span class="status-pill">Menunggu Autentikasi</span>
            </div>
        </div>
        """,
        unsafe_allow_html=True,
    )
    _render_live_clock_bar("—", "Manual")
    st.info("Masukkan JWT viewer di sidebar untuk membaca data melalui API terautentikasi.")
    st.stop()

api_url = os.getenv("DASHBOARD_API_URL", "http://api:8000")
try:
    data = fetch_dashboard_data(api_url, token.strip(), start_date, end_date)
except DashboardAPIError as exc:
    st.title("Traffic Violation Mesh")
    st.error(str(exc))
    st.stop()

camera_ids = sorted(
    {
        str(row["camera_id"])
        for row in (
            data.traffic
            + data.violations
            + data.daily
            + data.predictions
            + data.latest_predictions
        )
    }
)
violation_kinds = sorted({str(row["kind"]) for row in data.violations})

with st.sidebar:
    st.divider()
    st.markdown("### 🎯 Filter Cakupan")
    selected_camera_label = st.selectbox("Kamera", ["Semua kamera", *camera_ids])
    selected_kind_label = st.selectbox(
        "Jenis pelanggaran",
        ["Semua jenis", *violation_kinds],
    )
    st.divider()
    st.markdown("### 🔄 Pembaruan Data")
    if st.button("🔄 Refresh sekarang", key="btn_manual_refresh"):
        fetch_live_weather.clear()
        st.rerun()
    auto_refresh = st.toggle("Auto-refresh", value=False, key="toggle_auto_refresh")
    refresh_choice = st.radio(
        "Interval auto-refresh",
        ["30 dtk", "60 dtk", "5 mnt"],
        index=1,
        horizontal=True,
        disabled=not auto_refresh,
        key="radio_refresh_interval",
    )
    st.divider()
    st.caption(f"Kamera terdeteksi: **{len(camera_ids)}**")
    st.caption(f"Tanggal DQ aktif: **{end_date:%d %b %Y}**")
    st.caption(f"Endpoint: `{api_url}`")

_INTERVAL_SECONDS = {"30 dtk": 30, "60 dtk": 60, "5 mnt": 300}
auto_label = f"Auto-refresh: {refresh_choice}" if auto_refresh else "Auto-refresh: Off"
if auto_refresh:
    @st.fragment(run_every=timedelta(seconds=_INTERVAL_SECONDS[refresh_choice]))
    def _auto_refresh_tick() -> None:
        st.rerun(scope="app")

    _auto_refresh_tick()

camera_id = None if selected_camera_label == "Semua kamera" else selected_camera_label
kind = None if selected_kind_label == "Semua jenis" else selected_kind_label
traffic = filter_rows(data.traffic, camera_id=camera_id)
violations = filter_rows(data.violations, camera_id=camera_id, kind=kind)
daily = filter_rows(data.daily, camera_id=camera_id)
predictions = filter_rows(data.predictions, camera_id=camera_id)
latest_predictions = filter_rows(data.latest_predictions, camera_id=camera_id)
metrics = calculate_metrics(traffic, violations, daily, latest_predictions)

weather_targets = (
    [(camera_id, _ACTIVE_CAMERAS[camera_id])]
    if camera_id in _ACTIVE_CAMERAS
    else list(_ACTIVE_CAMERAS.items())
)
weather_map: dict[str, dict[str, object]] = {}
weather_results: list[tuple[str, dict[str, object], dict[str, object]]] = []
for w_cam_id, w_meta in weather_targets:
    w_data = fetch_live_weather(str(w_meta["adm4"]))
    if w_data is not None:
        weather_map[w_cam_id] = w_data
        weather_results.append((w_cam_id, w_meta, w_data))

scope_label = html.escape(selected_camera_label)
st.markdown(
    f"""
    <div class="hero-banner">
        <div class="hero-top">
            <div>
                <h1 class="hero-title">🚦 Traffic Violation Mesh</h1>
                <p class="hero-sub">
                    Yogyakarta ATCS Command Center · Periode
                    <strong>{start_date:%d %b %Y} – {end_date:%d %b %Y} WIB</strong>
                    · Cakupan: <strong>{scope_label}</strong>
                </p>
            </div>
            <div class="hero-badges">
                <span class="status-pill"><span class="status-dot"></span>Live Serving · {len(camera_ids)} Kamera</span>
            </div>
        </div>
    </div>
    """,
    unsafe_allow_html=True,
)
_render_live_clock_bar(datetime.now(_JAKARTA).strftime("%H:%M:%S WIB"), auto_label)

metric_columns = st.columns(4)
metric_columns[0].metric("Kendaraan / jam", _format_count(metrics.average_vehicles_per_hour))
metric_columns[1].metric("Pelanggaran / jam", _format_count(metrics.average_violations_per_hour))
rate_value = "n/a" if metrics.violation_rate is None else f"{metrics.violation_rate:.1%}"
metric_columns[2].metric("Violation rate", rate_value)
metric_columns[3].metric("Prediksi jam target", _format_integer(metrics.predicted_count))

info_notes = ["Rata-rata per jam dihitung pada jam yang memiliki data kendaraan."]
if metrics.target_hour is not None:
    info_notes.append(f"Jam target prediksi: **{_format_timestamp(metrics.target_hour)}**")
if kind is not None:
    info_notes.append(
        "Filter jenis diterapkan pada hitungan/grafik pelanggaran; *Violation rate* tetap mencakup semua jenis."
    )
st.caption(" · ".join(info_notes))

st.markdown(
    '<div class="section-header"><h3 class="section-title">📈 Aktivitas Lalu Lintas &amp; Pelanggaran Per Jam</h3></div>',
    unsafe_allow_html=True,
)
traffic_chart, violation_chart = st.columns(2)
with traffic_chart:
    st.markdown('<div class="panel-label">Kendaraan teramati</div>', unsafe_allow_html=True)
    if traffic:
        traffic_frame = pd.DataFrame(traffic)
        traffic_frame["hour_start"] = pd.to_datetime(
            traffic_frame["hour_start"], utc=True
        ).dt.tz_convert(_JAKARTA)
        hourly = (
            traffic_frame.groupby("hour_start", as_index=False)["vehicle_count"]
            .sum()
            .sort_values("hour_start")
        )
        hourly["hour_label"] = hourly["hour_start"].dt.strftime("%d %b %Y, %H:%M WIB")
        st.altair_chart(
            _build_hourly_area_chart(
                hourly,
                "vehicle_count",
                "Jumlah Kendaraan",
                "#38bdf8",
                "rgba(56, 189, 248, 0.42)",
            ),
            width="stretch",
        )
    else:
        st.info("Belum ada data kendaraan pada filter ini.")

with violation_chart:
    st.markdown(
        '<div class="panel-label">Indikasi pelanggaran teramati</div>',
        unsafe_allow_html=True,
    )
    if violations:
        violation_frame = pd.DataFrame(violations)
        violation_frame["hour_start"] = pd.to_datetime(
            violation_frame["hour_start"], utc=True
        ).dt.tz_convert(_JAKARTA)
        hourly_violations = (
            violation_frame.groupby("hour_start", as_index=False)["count"]
            .sum()
            .sort_values("hour_start")
        )
        hourly_violations["hour_label"] = hourly_violations["hour_start"].dt.strftime(
            "%d %b %Y, %H:%M WIB"
        )
        st.altair_chart(
            _build_hourly_area_chart(
                hourly_violations,
                "count",
                "Jumlah Pelanggaran",
                "#fb7185",
                "rgba(251, 113, 133, 0.42)",
            ),
            width="stretch",
        )
    else:
        st.info("Belum ada data pelanggaran pada filter ini.")

st.markdown(
    '<div class="section-header"><h3 class="section-title">🗺️ Peta Sebaran 3 Kamera CCTV ATCS Yogyakarta</h3><span class="badge badge-ok">Koordinat ATCS Resmi</span></div>',
    unsafe_allow_html=True,
)
_render_camera_map(daily, weather_map, camera_id)

if daily or violations:
    st.markdown(
        '<div class="section-header"><h3 class="section-title">📷 Ringkasan Per Kamera &amp; Jenis Pelanggaran</h3></div>',
        unsafe_allow_html=True,
    )
    cam_col, kind_col = st.columns([3, 2])
    with cam_col:
        st.markdown(
            '<div class="panel-label">Rekap Harian Kamera (<code>mart_camera_daily</code>)</div>',
            unsafe_allow_html=True,
        )
        if daily:
            daily_frame = pd.DataFrame(daily)
            grouped_cam = (
                daily_frame.groupby("camera_id", as_index=False)[["vehicles", "violations"]]
                .sum()
                .sort_values("vehicles", ascending=False)
            )
            grouped_cam["violation_rate_pct"] = (
                grouped_cam["violations"]
                / grouped_cam["vehicles"].where(grouped_cam["vehicles"] > 0)
            ) * 100.0
            grouped_cam["violation_rate_pct"] = grouped_cam["violation_rate_pct"].fillna(0.0)
            st.dataframe(
                grouped_cam,
                width="stretch",
                hide_index=True,
                column_config={
                    "camera_id": st.column_config.TextColumn("Kamera"),
                    "vehicles": st.column_config.NumberColumn("Kendaraan", format="%d"),
                    "violations": st.column_config.NumberColumn("Pelanggaran", format="%d"),
                    "violation_rate_pct": st.column_config.ProgressColumn(
                        "Violation Rate (%)",
                        format="%.2f%%",
                        min_value=0.0,
                        max_value=max(float(grouped_cam["violation_rate_pct"].max()), 10.0),
                    ),
                },
            )
        else:
            st.info("Belum ada rekap harian kamera pada filter ini.")

    with kind_col:
        st.markdown(
            '<div class="panel-label">Distribusi Jenis Pelanggaran</div>',
            unsafe_allow_html=True,
        )
        if violations:
            kind_frame = (
                pd.DataFrame(violations)
                .groupby("kind", as_index=False)["count"]
                .sum()
                .sort_values("count", ascending=False)
            )
            total_v = float(kind_frame["count"].sum())
            kind_frame["share_pct"] = (
                (kind_frame["count"] / total_v) * 100.0 if total_v > 0 else 0.0
            )
            st.dataframe(
                kind_frame,
                width="stretch",
                hide_index=True,
                column_config={
                    "kind": st.column_config.TextColumn("Jenis"),
                    "count": st.column_config.NumberColumn("Jumlah", format="%d"),
                    "share_pct": st.column_config.ProgressColumn(
                        "Proporsi",
                        format="%.1f%%",
                        min_value=0.0,
                        max_value=100.0,
                    ),
                },
            )
        else:
            st.info("Belum ada rincian jenis pelanggaran.")

st.markdown(
    f'<div class="section-header"><h3 class="section-title">🤖 Panel Prediksi ML</h3>{_mode_badge_html(metrics.prediction_mode)}</div>',
    unsafe_allow_html=True,
)
prediction_columns = st.columns(3)
prediction_columns[0].metric(
    "Mode prediksi",
    metrics.prediction_mode or "Belum tersedia",
)
prediction_columns[1].metric(
    "Versi model",
    metrics.model_version or "Belum tersedia",
)
prediction_columns[2].metric(
    "Prediksi diperbarui",
    _format_timestamp(metrics.predicted_at),
)

comparison = prediction_vs_actual(traffic, predictions)
if comparison:
    comparison_frame = pd.DataFrame(comparison)
    comparison_frame["hour_start"] = pd.to_datetime(
        comparison_frame["hour_start"],
        utc=True,
    ).dt.tz_convert(_JAKARTA)
    comparison_frame = comparison_frame.sort_values("hour_start")
    comparison_frame["hour_label"] = comparison_frame["hour_start"].dt.strftime(
        "%d %b %Y, %H:%M WIB"
    )
    st.altair_chart(_build_comparison_chart(comparison_frame), width="stretch")
else:
    st.info("Belum ada data prediksi atau aktual pada filter ini.")

weather_badge = (
    '<span class="badge badge-ok">Live BMKG · Cache 15 mnt</span>'
    if weather_results
    else '<span class="badge badge-muted">BMKG Tidak Tersedia</span>'
)
st.markdown(
    f'<div class="section-header"><h3 class="section-title">🌤️ Kondisi Cuaca Terkini (Fitur Prediksi ML)</h3>{weather_badge}</div>',
    unsafe_allow_html=True,
)
if weather_results:
    weather_cols = st.columns(len(weather_results))
    for col, (w_cam_id, w_meta, w_data) in zip(weather_cols, weather_results):
        with col:
            _render_weather_card(w_cam_id, w_meta, w_data)
    st.caption(
        "Sumber: API publik BMKG per kode wilayah `adm4` kamera aktif. "
        "Suhu, kelembapan, curah hujan, dan kecepatan angin digunakan sebagai "
        "fitur cuaca pada `features_camera_hourly` untuk prediksi kondisi lalu lintas."
    )
else:
    st.info("Data cuaca terkini dari BMKG belum dapat dimuat saat ini.")

quality = quality_metrics(data.quality)
dq_summaries, dq_rules, dq_findings = _split_dq_rows(data.quality)
st.markdown(
    f'<div class="section-header"><h3 class="section-title">🛡️ Freshness &amp; Kualitas Data (DQ)</h3>{_dq_badge_html(quality.dq_pass_rate, len(dq_findings))}</div>',
    unsafe_allow_html=True,
)
quality_columns = st.columns(3)
quality_columns[0].metric("Gold terakhir diperbarui", _format_timestamp(quality.gold_updated_at))
dq_rate = "n/a" if quality.dq_pass_rate is None else f"{quality.dq_pass_rate:.1%}"
quality_columns[1].metric("DQ pass rate", dq_rate)
quality_columns[2].metric("Lag stream terbaru", _format_duration(quality.stream_lag_seconds))
st.caption(
    "Freshness Gold memakai `updated_at` terbaru dari tiga mart Gold; "
    "lag memakai event Silver terbaru; DQ dihitung dari ringkasan `__dataset__` "
    f"untuk {end_date.isoformat()}."
)

if dq_summaries:
    dq_summary_col, dq_finding_col = st.columns([3, 2])
    with dq_summary_col:
        st.markdown(
            '<div class="panel-label">Ringkasan DQ per Dataset</div>',
            unsafe_allow_html=True,
        )
        summary_frame = pd.DataFrame(
            [
                {
                    "dataset": str(row.get("dataset", "")),
                    "status": _status_display(row.get("status")),
                    "total": int(row.get("total") or 0),
                    "error_pct": float(row.get("error_ratio") or 0.0) * 100.0,
                    "all_pct": float(row.get("all_ratio") or 0.0) * 100.0,
                }
                for row in dq_summaries
            ]
        )
        st.dataframe(
            summary_frame,
            width="stretch",
            hide_index=True,
            column_config={
                "dataset": st.column_config.TextColumn("Dataset"),
                "status": st.column_config.TextColumn("Status"),
                "total": st.column_config.NumberColumn("Total Baris", format="%d"),
                "error_pct": st.column_config.ProgressColumn(
                    "Error Rate",
                    format="%.2f%%",
                    min_value=0.0,
                    max_value=100.0,
                ),
                "all_pct": st.column_config.ProgressColumn(
                    "Warn/All Rate",
                    format="%.2f%%",
                    min_value=0.0,
                    max_value=100.0,
                ),
            },
        )

    with dq_finding_col:
        st.markdown(
            '<div class="panel-label">Temuan Rule (Warning / Gagal)</div>',
            unsafe_allow_html=True,
        )
        if dq_findings:
            finding_frame = pd.DataFrame(
                [
                    {
                        "dataset": str(row.get("dataset", "")),
                        "rule": str(row.get("rule", "")),
                        "severity": _severity_display(row.get("severity")),
                        "rasio": f"{int(row.get('failed') or 0)}/{int(row.get('total') or 0)}",
                        "note": str(row.get("note") or ""),
                    }
                    for row in dq_findings
                ]
            )
            st.dataframe(
                finding_frame,
                width="stretch",
                hide_index=True,
                column_config={
                    "dataset": st.column_config.TextColumn("Dataset"),
                    "rule": st.column_config.TextColumn("Rule"),
                    "severity": st.column_config.TextColumn("Level"),
                    "rasio": st.column_config.TextColumn("Gagal"),
                    "note": st.column_config.TextColumn("Catatan"),
                },
            )
        else:
            st.success("Semua aturan kualitas data lulus tanpa temuan.")

    if dq_rules:
        with st.expander(f"Lihat seluruh {len(dq_rules)} aturan DQ ({end_date.isoformat()})"):
            all_rules_frame = pd.DataFrame(
                [
                    {
                        "dataset": str(row.get("dataset", "")),
                        "rule": str(row.get("rule", "")),
                        "severity": _severity_display(row.get("severity")),
                        "total": int(row.get("total") or 0),
                        "failed": int(row.get("failed") or 0),
                        "status": _status_display(row.get("status")),
                        "note": str(row.get("note") or ""),
                    }
                    for row in dq_rules
                ]
            )
            st.dataframe(
                all_rules_frame,
                width="stretch",
                hide_index=True,
                column_config={
                    "dataset": st.column_config.TextColumn("Dataset"),
                    "rule": st.column_config.TextColumn("Rule"),
                    "severity": st.column_config.TextColumn("Level"),
                    "total": st.column_config.NumberColumn("Total", format="%d"),
                    "failed": st.column_config.NumberColumn("Gagal", format="%d"),
                    "status": st.column_config.TextColumn("Status"),
                    "note": st.column_config.TextColumn("Catatan"),
                },
            )
