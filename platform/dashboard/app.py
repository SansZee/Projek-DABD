from __future__ import annotations

import os
from datetime import date, datetime, timedelta, timezone
from zoneinfo import ZoneInfo

import pandas as pd
import streamlit as st

from traffic_platform.dashboard_data import (
    DashboardAPIError,
    calculate_metrics,
    fetch_dashboard_data,
    filter_rows,
    prediction_vs_actual,
    quality_metrics,
)

_JAKARTA = ZoneInfo("Asia/Jakarta")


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


st.set_page_config(
    page_title="Traffic Violation Mesh",
    page_icon="🚦",
    layout="wide",
)
st.title("Traffic Violation Mesh")
st.caption("Ringkasan bisnis dari mart Gold dan prediksi per jam.")

with st.sidebar:
    st.header("Filter")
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
    st.caption("Gunakan token viewer, bukan token operator/admin.")

if not isinstance(selected_dates, tuple) or len(selected_dates) != 2:
    st.info("Pilih tanggal awal dan akhir untuk memuat dashboard.")
    st.stop()

start_date, end_date = selected_dates
if start_date > end_date:
    st.error("Tanggal awal harus sama dengan atau sebelum tanggal akhir.")
    st.stop()
if not token.strip():
    st.info("Masukkan JWT viewer untuk membaca data melalui API terautentikasi.")
    st.stop()

api_url = os.getenv("DASHBOARD_API_URL", "http://api:8000")
try:
    data = fetch_dashboard_data(api_url, token.strip(), start_date, end_date)
except DashboardAPIError as exc:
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
    selected_camera_label = st.selectbox("Kamera", ["Semua kamera", *camera_ids])
    selected_kind_label = st.selectbox(
        "Jenis pelanggaran",
        ["Semua jenis", *violation_kinds],
    )

camera_id = None if selected_camera_label == "Semua kamera" else selected_camera_label
kind = None if selected_kind_label == "Semua jenis" else selected_kind_label
traffic = filter_rows(data.traffic, camera_id=camera_id)
violations = filter_rows(data.violations, camera_id=camera_id, kind=kind)
daily = filter_rows(data.daily, camera_id=camera_id)
predictions = filter_rows(data.predictions, camera_id=camera_id)
latest_predictions = filter_rows(data.latest_predictions, camera_id=camera_id)
metrics = calculate_metrics(traffic, violations, daily, latest_predictions)

st.caption(
    f"Periode {start_date:%d %b %Y}–{end_date:%d %b %Y} WIB"
    " · Ringkasan per jam adalah rata-rata pada jam yang memiliki data kendaraan."
)
metric_columns = st.columns(4)
metric_columns[0].metric("Kendaraan / jam", _format_count(metrics.average_vehicles_per_hour))
metric_columns[1].metric("Pelanggaran / jam", _format_count(metrics.average_violations_per_hour))
rate_value = "n/a" if metrics.violation_rate is None else f"{metrics.violation_rate:.1%}"
metric_columns[2].metric("Violation rate", rate_value)
metric_columns[3].metric("Prediksi jam target", _format_integer(metrics.predicted_count))
if metrics.target_hour is not None:
    st.caption(f"Jam target: {_format_timestamp(metrics.target_hour)}")
if kind is not None:
    st.caption(
        "Filter jenis diterapkan pada hitungan dan grafik pelanggaran. "
        "Violation rate tetap mencakup semua jenis sesuai definisi mart harian."
    )

st.subheader("Aktivitas per jam")
traffic_chart, violation_chart = st.columns(2)
with traffic_chart:
    st.markdown("**Kendaraan teramati**")
    if traffic:
        traffic_frame = pd.DataFrame(traffic)
        traffic_frame["hour_start"] = pd.to_datetime(traffic_frame["hour_start"], utc=True)
        hourly = traffic_frame.groupby("hour_start", as_index=False)["vehicle_count"].sum()
        hourly["hour_start"] = hourly["hour_start"].dt.tz_convert(_JAKARTA)
        st.line_chart(hourly.set_index("hour_start")["vehicle_count"])
    else:
        st.info("Belum ada data kendaraan pada filter ini.")
with violation_chart:
    st.markdown("**Pelanggaran teramati**")
    if violations:
        violation_frame = pd.DataFrame(violations)
        violation_frame["hour_start"] = pd.to_datetime(
            violation_frame["hour_start"],
            utc=True,
        )
        hourly_violations = (
            violation_frame.groupby("hour_start", as_index=False)["count"].sum()
        )
        hourly_violations["hour_start"] = hourly_violations["hour_start"].dt.tz_convert(
            _JAKARTA
        )
        st.line_chart(hourly_violations.set_index("hour_start")["count"])
    else:
        st.info("Belum ada data pelanggaran pada filter ini.")

st.subheader("Freshness dan kualitas data")
quality = quality_metrics(data.quality)
quality_columns = st.columns(3)
quality_columns[0].metric("Gold terakhir diperbarui", _format_timestamp(quality.gold_updated_at))
dq_rate = "n/a" if quality.dq_pass_rate is None else f"{quality.dq_pass_rate:.1%}"
quality_columns[1].metric("DQ pass rate", dq_rate)
quality_columns[2].metric("Lag stream terbaru", _format_duration(quality.stream_lag_seconds))
st.caption(
    "Freshness Gold memakai updated_at terbaru dari tiga mart Gold; "
    "lag memakai event Silver terbaru; DQ dihitung dari ringkasan __dataset__ "
    f"untuk {end_date.isoformat()}."
)

st.subheader("Panel ML")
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
    comparison_frame = comparison_frame.set_index("hour_start")
    st.line_chart(comparison_frame[["actual_count", "predicted_count"]])
else:
    st.info("Belum ada data prediksi atau aktual pada filter ini.")
