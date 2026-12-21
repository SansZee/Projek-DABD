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
_ACTIVE_CAMERAS: dict[str, dict[str, str]] = {
    "JGJ-157": {
        "title": "Simpang Jogokariyan V. Selatan",
        "kecamatan": "Mergangsan",
        "adm4": "34.71.12.1003",
    },
    "JGJ-167": {
        "title": "Simpang Gambiran 2 - Jl. Veteran",
        "kecamatan": "Umbulharjo",
        "adm4": "34.71.13.1005",
    },
    "JGJ-172": {
        "title": "Simpang Pasar Gading 1 (Timur)",
        "kecamatan": "Mantrijeron",
        "adm4": "34.71.08.1003",
    },
}

_CUSTOM_CSS = """
<style>
    .block-container {
        padding-top: 1.25rem;
        padding-bottom: 2.5rem;
        max-width: 1440px;
    }
    .hero-banner {
        background:
            radial-gradient(circle at 88% 20%, rgba(56, 189, 248, 0.20), transparent 42%),
            radial-gradient(circle at 12% 85%, rgba(245, 158, 11, 0.10), transparent 38%),
            linear-gradient(135deg, #0b1120 0%, #152036 56%, #0f3d4c 100%);
        border: 1px solid rgba(56, 189, 248, 0.28);
        border-radius: 16px;
        padding: 1.35rem 1.75rem;
        margin-bottom: 1.15rem;
        box-shadow: 0 12px 32px rgba(2, 6, 23, 0.34);
        color: #f8fafc;
    }
    .hero-top {
        display: flex;
        flex-wrap: wrap;
        align-items: center;
        justify-content: space-between;
        gap: 0.75rem;
    }
    .hero-title {
        font-size: 1.68rem;
        font-weight: 700;
        letter-spacing: -0.025em;
        margin: 0;
        color: #f8fafc;
    }
    .hero-sub {
        margin: 0.35rem 0 0 0;
        color: #cbd5e1;
        font-size: 0.91rem;
    }
    .status-pill {
        display: inline-flex;
        align-items: center;
        gap: 0.45rem;
        padding: 0.36rem 0.9rem;
        border-radius: 999px;
        font-size: 0.79rem;
        font-weight: 600;
        background: rgba(15, 23, 42, 0.65);
        border: 1px solid rgba(56, 189, 248, 0.42);
        color: #7dd3fc;
        white-space: nowrap;
        backdrop-filter: blur(6px);
    }
    .status-dot {
        width: 8px;
        height: 8px;
        border-radius: 50%;
        background: #22c55e;
        box-shadow: 0 0 9px rgba(34, 197, 94, 0.85);
    }
    [data-testid="stMetric"] {
        background: linear-gradient(180deg, rgba(24, 34, 54, 0.82) 0%, rgba(13, 20, 35, 0.92) 100%);
        border: 1px solid rgba(148, 163, 184, 0.22);
        border-top: 3px solid #38bdf8;
        border-radius: 12px;
        padding: 0.9rem 1.05rem;
        box-shadow: 0 6px 18px rgba(2, 6, 23, 0.22);
        transition: transform 0.14s ease, border-color 0.14s ease;
    }
    [data-testid="stMetric"]:hover {
        transform: translateY(-2px);
        border-color: rgba(56, 189, 248, 0.45);
    }
    [data-testid="stMetricLabel"] {
        font-size: 0.78rem;
        font-weight: 600;
        color: #94a3b8;
        text-transform: uppercase;
        letter-spacing: 0.04em;
    }
    [data-testid="stMetricValue"] {
        font-size: 1.52rem;
        font-weight: 700;
        color: #f8fafc;
    }
    .section-header {
        display: flex;
        flex-wrap: wrap;
        align-items: center;
        justify-content: space-between;
        gap: 0.5rem;
        margin-top: 1.05rem;
        margin-bottom: 0.65rem;
        padding-bottom: 0.38rem;
        border-bottom: 1px solid rgba(148, 163, 184, 0.22);
    }
    .section-title {
        font-size: 1.1rem;
        font-weight: 700;
        letter-spacing: -0.01em;
        margin: 0;
        color: #f1f5f9;
    }
    .panel-label {
        font-size: 0.88rem;
        font-weight: 600;
        color: #cbd5e1;
        margin: 0.15rem 0 0.45rem 0;
    }
    .badge {
        display: inline-block;
        padding: 0.22rem 0.7rem;
        border-radius: 999px;
        font-size: 0.75rem;
        font-weight: 600;
        letter-spacing: 0.01em;
    }
    .badge-ok {
        background: rgba(34, 197, 94, 0.15);
        color: #4ade80;
        border: 1px solid rgba(34, 197, 94, 0.38);
    }
    .badge-warn {
        background: rgba(245, 158, 11, 0.15);
        color: #fbbf24;
        border: 1px solid rgba(245, 158, 11, 0.38);
    }
    .badge-danger {
        background: rgba(244, 63, 94, 0.16);
        color: #fb7185;
        border: 1px solid rgba(244, 63, 94, 0.4);
    }
    .badge-muted {
        background: rgba(148, 163, 184, 0.15);
        color: #cbd5e1;
        border: 1px solid rgba(148, 163, 184, 0.34);
    }
    .weather-card {
        background:
            radial-gradient(circle at 92% 16%, rgba(56, 189, 248, 0.16), transparent 46%),
            linear-gradient(180deg, rgba(24, 34, 54, 0.86) 0%, rgba(13, 20, 35, 0.94) 100%);
        border: 1px solid rgba(56, 189, 248, 0.24);
        border-top: 3px solid #38bdf8;
        border-radius: 14px;
        padding: 1rem 1.15rem;
        box-shadow: 0 6px 18px rgba(2, 6, 23, 0.22);
        height: 100%;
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
        font-size: 2.05rem;
        line-height: 1;
    }
    .weather-temp {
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
        font-size: 0.74rem;
        color: #e2e8f0;
        background: rgba(15, 23, 42, 0.72);
        border: 1px solid rgba(148, 163, 184, 0.24);
        border-radius: 999px;
        padding: 0.2rem 0.58rem;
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


def _render_weather_card(cam_id: str, meta: dict[str, str], weather: dict[str, object]) -> None:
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
                    <p class="weather-cam">{html.escape(cam_id)} · {html.escape(meta['kecamatan'])}</p>
                    <p class="weather-loc">{html.escape(meta['title'])}</p>
                </div>
                <span class="badge badge-muted">{html.escape(meta['adm4'])}</span>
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
            gridColor="rgba(148, 163, 184, 0.14)",
            domainColor="rgba(148, 163, 184, 0.25)",
            tickColor="rgba(148, 163, 184, 0.25)",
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
    fill_color: str,
) -> alt.Chart:
    """Create a sleek Altair area+line chart with WIB tooltips."""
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
    area = base.mark_area(
        color=fill_color,
        opacity=0.24,
        interpolate="monotone",
    )
    line = base.mark_line(
        color=stroke_color,
        strokeWidth=2.6,
        interpolate="monotone",
    )
    points = base.mark_circle(color=stroke_color, size=60)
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
        .mark_line(point=alt.OverlayMarkDef(size=65), strokeWidth=2.8, interpolate="monotone")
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
    st.caption(f"Kamera terdeteksi: **{len(camera_ids)}**")
    st.caption(f"Tanggal DQ aktif: **{end_date:%d %b %Y}**")
    st.caption(f"Endpoint: `{api_url}`")

camera_id = None if selected_camera_label == "Semua kamera" else selected_camera_label
kind = None if selected_kind_label == "Semua jenis" else selected_kind_label
traffic = filter_rows(data.traffic, camera_id=camera_id)
violations = filter_rows(data.violations, camera_id=camera_id, kind=kind)
daily = filter_rows(data.daily, camera_id=camera_id)
predictions = filter_rows(data.predictions, camera_id=camera_id)
latest_predictions = filter_rows(data.latest_predictions, camera_id=camera_id)
metrics = calculate_metrics(traffic, violations, daily, latest_predictions)

scope_label = html.escape(selected_camera_label)
st.markdown(
    f"""
    <div class="hero-banner">
        <div class="hero-top">
            <div>
                <h1 class="hero-title">🚦 Traffic Violation Mesh</h1>
                <p class="hero-sub">
                    Ringkasan Mart Gold &amp; Prediksi Per Jam · Periode
                    <strong>{start_date:%d %b %Y} – {end_date:%d %b %Y} WIB</strong>
                    · Cakupan: <strong>{scope_label}</strong>
                </p>
            </div>
            <span class="status-pill"><span class="status-dot"></span>Live Serving · {len(camera_ids)} Kamera</span>
        </div>
    </div>
    """,
    unsafe_allow_html=True,
)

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
                "#0284c7",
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
                "#e11d48",
            ),
            width="stretch",
        )
    else:
        st.info("Belum ada data pelanggaran pada filter ini.")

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

weather_targets = (
    [(camera_id, _ACTIVE_CAMERAS[camera_id])]
    if camera_id in _ACTIVE_CAMERAS
    else list(_ACTIVE_CAMERAS.items())
)
weather_results: list[tuple[str, dict[str, str], dict[str, object]]] = []
for w_cam_id, w_meta in weather_targets:
    w_data = fetch_live_weather(w_meta["adm4"])
    if w_data is not None:
        weather_results.append((w_cam_id, w_meta, w_data))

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
