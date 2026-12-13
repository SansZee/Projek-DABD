"""Feature builder C2: `gold/ml_features_camera_hourly` + label jam berikutnya (§10).

Sumber utama:
- Gold A6: `gold/features_camera_hourly` (atau `gold/agg_traffic_15m` +
  `gold/agg_violation_hourly`), maupun fallback ke Silver stream
  `silver/traffic.vehicle_seen.v1` & `silver/traffic.violation.v1` jika Gold belum ada.
- Dimensi B4: `silver/dim_camera`, `silver/dim_weather`, `silver/dim_calendar`.

Target keluaran:
- `s3://<bucket>/gold/ml_features_camera_hourly` (Delta, MERGE by `camera_id, hour_start`).
  Dipisah dari `gold/features_camera_hourly` milik A6/A7 agar tidak bentrok skema saat
  `build_gold.py` dan `publish_marts.py` dijalankan ulang.
"""

from __future__ import annotations

import argparse
import json
import sys
from datetime import datetime, timezone
from typing import Any

import numpy as np
import pandas as pd
from deltalake import DeltaTable, write_deltalake

from .config import Settings
from .storage import delta_uri, ml_delta_uri, storage_options

LOCAL_TZ = "Asia/Jakarta"
FEATURES_DATASET = "ml_features_camera_hourly"

FEATURE_COLUMNS = [
    "camera_id",
    "hour_start",
    "vehicle_count",
    "violation_count",
    "hour_of_day",
    "day_of_week",
    "is_weekend",
    "is_holiday",
    "weather_temp_c",
    "weather_precip_mm",
    "weather_humidity_pct",
    "weather_wind_ms",
    "lag_1h_vehicle_count",
    "lag_3h_vehicle_count",
    "lag_24h_vehicle_count",
    "rolling_mean_3h_vehicle_count",
    "prev_hour_violation_rate",
    "target_next_hour_vehicle_count",
    "feature_updated_at",
]


def _read_delta(settings: Settings, layer: str, dataset: str) -> tuple[pd.DataFrame, int | None]:
    uri = delta_uri(settings, layer, dataset)
    options = storage_options(settings)
    if not DeltaTable.is_deltatable(uri, storage_options=options):
        return pd.DataFrame(), None
    table = DeltaTable(uri, storage_options=options)
    return table.to_pyarrow_table().to_pandas(), table.version()


def _to_utc_hour(series: pd.Series) -> pd.Series:
    dt = pd.to_datetime(series, utc=True, errors="coerce")
    return dt.dt.floor("h")


def _pick_column(frame: pd.DataFrame, candidates: tuple[str, ...]) -> str:
    for col in candidates:
        if col in frame.columns:
            return col
    raise KeyError(f"Tidak ada kolom yang cocok dari {candidates}; tersedia: {list(frame.columns)}")


def hourly_from_agg_15m(agg_15m: pd.DataFrame) -> pd.DataFrame:
    """Agregasi `gold/agg_traffic_15m` ke grain `(camera_id, hour_start)`."""
    if agg_15m.empty:
        return pd.DataFrame(columns=["camera_id", "hour_start", "vehicle_count"])

    time_col = _pick_column(agg_15m, ("window_start", "hour_start", "event_time"))
    count_col = _pick_column(agg_15m, ("vehicle_count", "count", "total_vehicles"))

    df = agg_15m[["camera_id", time_col, count_col]].copy()
    df["hour_start"] = _to_utc_hour(df[time_col])
    df["vehicle_count"] = pd.to_numeric(df[count_col], errors="coerce").fillna(0).astype("int64")
    df = df.dropna(subset=["camera_id", "hour_start"])
    return (
        df.groupby(["camera_id", "hour_start"], as_index=False)["vehicle_count"]
        .sum()
        .sort_values(["camera_id", "hour_start"])
        .reset_index(drop=True)
    )


def hourly_from_silver_vehicle(vehicle_seen: pd.DataFrame) -> pd.DataFrame:
    """Fallback agregasi dari `silver/traffic.vehicle_seen.v1` (non-person)."""
    if vehicle_seen.empty:
        return pd.DataFrame(columns=["camera_id", "hour_start", "vehicle_count"])

    df = vehicle_seen.copy()
    if "vehicle_class" in df.columns:
        df = df[df["vehicle_class"].astype(str).str.lower() != "person"]
    if df.empty:
        return pd.DataFrame(columns=["camera_id", "hour_start", "vehicle_count"])

    if "event_time" in df.columns:
        df["hour_start"] = _to_utc_hour(df["event_time"])
    elif "first_seen_ts" in df.columns:
        df["hour_start"] = pd.to_datetime(df["first_seen_ts"], unit="ms", utc=True, errors="coerce").dt.floor("h")
    else:
        raise KeyError("Kolom waktu tidak ditemukan pada vehicle_seen")

    df = df.dropna(subset=["camera_id", "hour_start"])
    if "event_id" in df.columns:
        df = df.drop_duplicates(subset=["event_id"])
    return (
        df.groupby(["camera_id", "hour_start"], as_index=False)
        .size()
        .rename(columns={"size": "vehicle_count"})
        .astype({"vehicle_count": "int64"})
        .sort_values(["camera_id", "hour_start"])
        .reset_index(drop=True)
    )


def hourly_from_agg_violation(agg_violation: pd.DataFrame) -> pd.DataFrame:
    """Agregasi `gold/agg_violation_hourly` ke grain `(camera_id, hour_start)`."""
    if agg_violation.empty:
        return pd.DataFrame(columns=["camera_id", "hour_start", "violation_count"])

    time_col = _pick_column(agg_violation, ("hour_start", "window_start", "event_time"))
    count_col = _pick_column(agg_violation, ("count", "violation_count", "total_violations"))

    df = agg_violation[["camera_id", time_col, count_col]].copy()
    df["hour_start"] = _to_utc_hour(df[time_col])
    df["violation_count"] = pd.to_numeric(df[count_col], errors="coerce").fillna(0).astype("int64")
    df = df.dropna(subset=["camera_id", "hour_start"])
    return (
        df.groupby(["camera_id", "hour_start"], as_index=False)["violation_count"]
        .sum()
        .sort_values(["camera_id", "hour_start"])
        .reset_index(drop=True)
    )


def hourly_from_silver_violation(violation: pd.DataFrame) -> pd.DataFrame:
    """Fallback agregasi dari `silver/traffic.violation.v1`."""
    if violation.empty:
        return pd.DataFrame(columns=["camera_id", "hour_start", "violation_count"])

    df = violation.copy()
    if "event_time" in df.columns:
        df["hour_start"] = _to_utc_hour(df["event_time"])
    elif "event_ts" in df.columns:
        df["hour_start"] = pd.to_datetime(df["event_ts"], unit="ms", utc=True, errors="coerce").dt.floor("h")
    else:
        raise KeyError("Kolom waktu tidak ditemukan pada violation")

    df = df.dropna(subset=["camera_id", "hour_start"])
    if "event_id" in df.columns:
        df = df.drop_duplicates(subset=["event_id"])
    return (
        df.groupby(["camera_id", "hour_start"], as_index=False)
        .size()
        .rename(columns={"size": "violation_count"})
        .astype({"violation_count": "int64"})
        .sort_values(["camera_id", "hour_start"])
        .reset_index(drop=True)
    )


def _attach_weather(
    base: pd.DataFrame,
    dim_camera: pd.DataFrame,
    dim_weather: pd.DataFrame,
) -> pd.DataFrame:
    df = base.copy()
    weather_cols = ["weather_temp_c", "weather_precip_mm", "weather_humidity_pct", "weather_wind_ms"]
    for col in weather_cols:
        df[col] = np.nan

    if dim_camera.empty or dim_weather.empty:
        return df

    cam_map = dim_camera[["camera_id", "adm4"]].dropna(subset=["camera_id"]).drop_duplicates("camera_id")
    df = df.merge(cam_map, on="camera_id", how="left")

    weather = dim_weather.copy()
    if "utc_datetime" in weather.columns and weather["utc_datetime"].notna().any():
        weather["weather_ts"] = pd.to_datetime(weather["utc_datetime"], utc=True, errors="coerce")
    elif "local_datetime" in weather.columns:
        local_ts = pd.to_datetime(weather["local_datetime"], errors="coerce")
        if local_ts.dt.tz is None:
            local_ts = local_ts.dt.tz_localize(LOCAL_TZ, ambiguous="NaT", nonexistent="NaT")
        weather["weather_ts"] = local_ts.dt.tz_convert("UTC")
    else:
        return df.drop(columns=["adm4"], errors="ignore")

    weather = weather.dropna(subset=["adm4", "weather_ts"]).sort_values("weather_ts")
    if weather.empty:
        return df.drop(columns=["adm4"], errors="ignore")

    weather_renamed = weather[["adm4", "weather_ts", "t", "tp", "hu", "ws"]].rename(
        columns={
            "t": "weather_temp_c",
            "tp": "weather_precip_mm",
            "hu": "weather_humidity_pct",
            "ws": "weather_wind_ms",
        }
    )

    with_adm4 = df[df["adm4"].notna()].drop(columns=weather_cols).sort_values("hour_start")
    without_adm4 = df[df["adm4"].isna()].copy()

    if with_adm4.empty:
        return df.drop(columns=["adm4"], errors="ignore")

    joined = pd.merge_asof(
        with_adm4,
        weather_renamed,
        left_on="hour_start",
        right_on="weather_ts",
        by="adm4",
        direction="backward",
        tolerance=pd.Timedelta(hours=6),
    ).drop(columns=["weather_ts"], errors="ignore")

    combined = pd.concat([joined, without_adm4], ignore_index=True)
    return combined.drop(columns=["adm4"], errors="ignore")


def _attach_calendar(base: pd.DataFrame, dim_calendar: pd.DataFrame) -> pd.DataFrame:
    df = base.copy()
    local_dt = df["hour_start"].dt.tz_convert(LOCAL_TZ)
    df["hour_of_day"] = local_dt.dt.hour.astype("int32")
    df["day_of_week"] = local_dt.dt.dayofweek.astype("int32")
    df["is_weekend"] = df["day_of_week"].isin([5, 6])
    df["_local_date"] = local_dt.dt.strftime("%Y-%m-%d")

    if dim_calendar.empty or "date" not in dim_calendar.columns:
        df["is_holiday"] = False
        return df.drop(columns=["_local_date"])

    cal = dim_calendar[["date", "is_holiday"]].copy()
    cal["_local_date"] = pd.to_datetime(cal["date"], errors="coerce").dt.strftime("%Y-%m-%d")
    cal = cal.dropna(subset=["_local_date"]).drop_duplicates("_local_date")
    cal["is_holiday"] = cal["is_holiday"].astype(bool)

    df = df.merge(cal[["_local_date", "is_holiday"]], on="_local_date", how="left")
    df["is_holiday"] = df["is_holiday"].astype("boolean").fillna(False).astype(bool)
    return df.drop(columns=["_local_date"])


def _add_time_lags_and_target(base: pd.DataFrame) -> pd.DataFrame:
    """Hitung lag 1/2/3/24 jam, rolling mean 3h, violation rate t-1h, dan label t+1h.

    Lookup berbasis timestamp eksak `(camera_id, hour_start ± offset)` agar tidak terjadi
    pergeseran data atau leakage saat ada jam yang kosong.
    """
    df = base.copy()
    lookup_v = df.set_index(["camera_id", "hour_start"])["vehicle_count"]
    lookup_viol = df.set_index(["camera_id", "hour_start"])["violation_count"]

    def _lookup(series: pd.Series, offset_hours: int) -> pd.Series:
        shifted_keys = pd.MultiIndex.from_arrays(
            [df["camera_id"], df["hour_start"] + pd.Timedelta(hours=offset_hours)]
        )
        return pd.Series(series.reindex(shifted_keys).to_numpy(), index=df.index, dtype="float64")

    lag_1 = _lookup(lookup_v, -1)
    lag_2 = _lookup(lookup_v, -2)
    lag_3 = _lookup(lookup_v, -3)
    lag_24 = _lookup(lookup_v, -24)
    viol_prev_1 = _lookup(lookup_viol, -1)

    df["lag_1h_vehicle_count"] = lag_1
    df["lag_3h_vehicle_count"] = lag_3
    df["lag_24h_vehicle_count"] = lag_24

    rolling_window = pd.concat(
        [df["vehicle_count"].astype("float64"), lag_1, lag_2],
        axis=1,
    )
    df["rolling_mean_3h_vehicle_count"] = rolling_window.mean(axis=1, skipna=True)

    df["prev_hour_violation_rate"] = np.where(
        viol_prev_1.isna(),
        np.nan,
        viol_prev_1 / np.maximum(lag_1.fillna(0.0), 1.0),
    )
    df["target_next_hour_vehicle_count"] = _lookup(lookup_v, 1)
    return df


def build_features_frame(
    traffic_hourly: pd.DataFrame,
    violation_hourly: pd.DataFrame,
    dim_camera: pd.DataFrame,
    dim_weather: pd.DataFrame,
    dim_calendar: pd.DataFrame,
    *,
    updated_at: str | None = None,
) -> pd.DataFrame:
    """Bangun DataFrame `features_camera_hourly` dari tabel agregat + dimensi."""
    if traffic_hourly.empty:
        return pd.DataFrame(columns=FEATURE_COLUMNS)

    base = traffic_hourly.copy()
    base["hour_start"] = _to_utc_hour(base["hour_start"])
    base["vehicle_count"] = pd.to_numeric(base["vehicle_count"], errors="coerce").fillna(0).astype("int64")
    base = (
        base.dropna(subset=["camera_id", "hour_start"])
        .groupby(["camera_id", "hour_start"], as_index=False)["vehicle_count"]
        .sum()
    )

    if not violation_hourly.empty:
        viol = violation_hourly.copy()
        viol["hour_start"] = _to_utc_hour(viol["hour_start"])
        viol["violation_count"] = pd.to_numeric(viol["violation_count"], errors="coerce").fillna(0).astype("int64")
        viol = (
            viol.dropna(subset=["camera_id", "hour_start"])
            .groupby(["camera_id", "hour_start"], as_index=False)["violation_count"]
            .sum()
        )
        base = base.merge(viol, on=["camera_id", "hour_start"], how="left")
    else:
        base["violation_count"] = 0

    base["violation_count"] = base["violation_count"].fillna(0).astype("int64")
    base = base.sort_values(["camera_id", "hour_start"]).reset_index(drop=True)

    base = _attach_calendar(base, dim_calendar)
    base = _attach_weather(base, dim_camera, dim_weather)
    base = _add_time_lags_and_target(base)

    base["feature_updated_at"] = updated_at or datetime.now(timezone.utc).isoformat()
    base = base.sort_values(["camera_id", "hour_start"]).reset_index(drop=True)
    return base[FEATURE_COLUMNS]


def load_feature_inputs(
    settings: Settings,
    *,
    source_mode: str = "auto",
) -> dict[str, Any]:
    """Muat tabel input dari MinIO (`gold` atau fallback `silver`)."""
    if source_mode not in {"auto", "gold", "silver"}:
        raise ValueError(f"source_mode tidak valid: {source_mode!r}")

    gold_hourly, gold_hourly_ver = _read_delta(settings, "gold", "features_camera_hourly")
    agg_15m, agg_15m_ver = _read_delta(settings, "gold", "agg_traffic_15m")
    agg_viol, agg_viol_ver = _read_delta(settings, "gold", "agg_violation_hourly")

    has_gold = (not agg_15m.empty) or (not gold_hourly.empty)
    use_gold = source_mode == "gold" or (source_mode == "auto" and has_gold)
    inputs_meta: list[dict[str, Any]] = []

    if use_gold:
        if not agg_15m.empty:
            traffic_hourly = hourly_from_agg_15m(agg_15m)
            inputs_meta.append(
                {"dataset": "gold/agg_traffic_15m", "version": agg_15m_ver, "rows": len(agg_15m)}
            )
        else:
            traffic_hourly = hourly_from_agg_15m(gold_hourly)
            inputs_meta.append(
                {
                    "dataset": "gold/features_camera_hourly",
                    "version": gold_hourly_ver,
                    "rows": len(gold_hourly),
                }
            )
        if not agg_viol.empty:
            violation_hourly = hourly_from_agg_violation(agg_viol)
            inputs_meta.append(
                {"dataset": "gold/agg_violation_hourly", "version": agg_viol_ver, "rows": len(agg_viol)}
            )
        elif not gold_hourly.empty and "violation_count" in gold_hourly.columns:
            violation_hourly = hourly_from_agg_violation(gold_hourly)
        else:
            sil_viol, sil_viol_ver = _read_delta(settings, "silver", "traffic.violation.v1")
            violation_hourly = hourly_from_silver_violation(sil_viol)
            if not sil_viol.empty:
                inputs_meta.append(
                    {"dataset": "silver/traffic.violation.v1", "version": sil_viol_ver, "rows": len(sil_viol)}
                )
    else:
        sil_veh, sil_veh_ver = _read_delta(settings, "silver", "traffic.vehicle_seen.v1")
        sil_viol, sil_viol_ver = _read_delta(settings, "silver", "traffic.violation.v1")
        traffic_hourly = hourly_from_silver_vehicle(sil_veh)
        violation_hourly = hourly_from_silver_violation(sil_viol)
        inputs_meta.append(
            {"dataset": "silver/traffic.vehicle_seen.v1", "version": sil_veh_ver, "rows": len(sil_veh)}
        )
        if not sil_viol.empty:
            inputs_meta.append(
                {"dataset": "silver/traffic.violation.v1", "version": sil_viol_ver, "rows": len(sil_viol)}
            )

    dim_camera, cam_ver = _read_delta(settings, "silver", "dim_camera")
    dim_weather, wea_ver = _read_delta(settings, "silver", "dim_weather")
    dim_calendar, cal_ver = _read_delta(settings, "silver", "dim_calendar")
    for name, df, ver in (
        ("silver/dim_camera", dim_camera, cam_ver),
        ("silver/dim_weather", dim_weather, wea_ver),
        ("silver/dim_calendar", dim_calendar, cal_ver),
    ):
        if not df.empty:
            inputs_meta.append({"dataset": name, "version": ver, "rows": len(df)})

    return {
        "traffic_hourly": traffic_hourly,
        "violation_hourly": violation_hourly,
        "dim_camera": dim_camera,
        "dim_weather": dim_weather,
        "dim_calendar": dim_calendar,
        "source_used": "gold" if use_gold else "silver",
        "inputs_meta": inputs_meta,
    }


def upsert_features(settings: Settings, frame: pd.DataFrame) -> dict[str, Any]:
    """Simpan `gold/ml_features_camera_hourly` dengan Delta MERGE by `(camera_id, hour_start)`."""
    if frame.empty:
        return {"dataset": FEATURES_DATASET, "rows": 0, "created": False, "skipped": True}

    uri = ml_delta_uri(settings, "gold", FEATURES_DATASET)
    options = storage_options(settings)
    if not DeltaTable.is_deltatable(uri, storage_options=options):
        write_deltalake(uri, frame, mode="overwrite", storage_options=options)
        created = True
    else:
        (
            DeltaTable(uri, storage_options=options)
            .merge(
                frame,
                predicate="target.camera_id = source.camera_id AND target.hour_start = source.hour_start",
                source_alias="source",
                target_alias="target",
            )
            .when_matched_update_all()
            .when_not_matched_insert_all()
            .execute()
        )
        created = False

    table = DeltaTable(uri, storage_options=options)
    return {
        "dataset": FEATURES_DATASET,
        "rows": table.to_pyarrow_table().num_rows,
        "rows_written": len(frame),
        "created": created,
        "skipped": False,
        "version": table.version(),
    }


def build_features(settings: Settings, *, source_mode: str = "auto") -> dict[str, Any]:
    """Pipeline lengkap C2: muat sumber -> bangun fitur -> MERGE ke `gold/features_camera_hourly`."""
    loaded = load_feature_inputs(settings, source_mode=source_mode)
    frame = build_features_frame(
        loaded["traffic_hourly"],
        loaded["violation_hourly"],
        loaded["dim_camera"],
        loaded["dim_weather"],
        loaded["dim_calendar"],
    )
    write_info = upsert_features(settings, frame)
    labeled_rows = int(frame["target_next_hour_vehicle_count"].notna().sum()) if not frame.empty else 0
    return {
        **write_info,
        "source_used": loaded["source_used"],
        "labeled_rows": labeled_rows,
        "inputs": loaded["inputs_meta"],
    }


def main_build(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description="Bangun gold/ml_features_camera_hourly (C2)")
    ap.add_argument("--source", choices=("auto", "gold", "silver"), default="auto")
    ap.add_argument("--json", action="store_true")
    args = ap.parse_args(argv)

    result = build_features(Settings.from_env(), source_mode=args.source)
    if args.json:
        print(json.dumps(result, indent=2, ensure_ascii=False))
        return 0
    if result["skipped"]:
        print(f"{FEATURES_DATASET} dilewati (data traffic belum tersedia)")
        return 0
    print(
        f"{FEATURES_DATASET} rows={result['rows']} labeled={result['labeled_rows']} "
        f"version={result.get('version')} source={result['source_used']}"
    )
    return 0


def main_list(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description="Inspeksi gold/ml_features_camera_hourly")
    ap.add_argument("--head", type=int, default=5)
    args = ap.parse_args(argv)

    settings = Settings.from_env()
    uri = ml_delta_uri(settings, "gold", FEATURES_DATASET)
    options = storage_options(settings)
    if not DeltaTable.is_deltatable(uri, storage_options=options):
        print(f"{FEATURES_DATASET} belum ada")
        return 0
    table = DeltaTable(uri, storage_options=options)
    arrow = table.to_pyarrow_table()
    print(f"{FEATURES_DATASET} rows={arrow.num_rows} cols={arrow.num_columns} version={table.version()}")
    if args.head > 0:
        print(arrow.slice(0, args.head).to_pandas().to_string(index=False))
    return 0


if __name__ == "__main__":
    sys.exit(main_build())
