"""Batch inference, validasi input, & fallback baseline C5/C6 (§10, F-12)."""

from __future__ import annotations

import argparse
import json
import math
import sys
from typing import Any

import numpy as np
import pandas as pd
from deltalake import DeltaTable, write_deltalake

from .config import Settings
from .features import FEATURES_DATASET
from .ml_tracking import _mlflow
from .ml_train import _prepare_X, predict_seasonal_naive
from .ops import now_iso
from .storage import ml_delta_uri, storage_options

PREDICTION_COLUMNS = [
    "camera_id",
    "hour_start",
    "input_record_id",
    "model_version",
    "predicted_at",
    "predicted_count",
    "status",
    "reason",
]

NON_NEGATIVE_COLS = (
    "vehicle_count",
    "violation_count",
    "lag_1h_vehicle_count",
    "lag_3h_vehicle_count",
    "lag_24h_vehicle_count",
    "rolling_mean_3h_vehicle_count",
    "prev_hour_violation_rate",
)


def _is_finite_number(val: Any) -> bool:
    if val is None or pd.isna(val):
        return False
    try:
        return math.isfinite(float(val))
    except (TypeError, ValueError):
        return False


def validate_feature_row(row: pd.Series) -> list[str]:
    """Validasi satu baris fitur sebelum inference; kembalikan daftar error (kosong = valid)."""
    errors: list[str] = []

    cam = row.get("camera_id")
    if cam is None or pd.isna(cam) or not str(cam).strip():
        errors.append("camera_id_missing")

    hour_ts = pd.to_datetime(row.get("hour_start"), utc=True, errors="coerce")
    if pd.isna(hour_ts):
        errors.append("hour_start_invalid")

    vc = row.get("vehicle_count")
    if not _is_finite_number(vc) or float(vc) < 0:
        errors.append("vehicle_count_invalid")

    for col in NON_NEGATIVE_COLS:
        if col == "vehicle_count" or col not in row.index:
            continue
        val = row.get(col)
        if val is None or pd.isna(val):
            continue
        if not _is_finite_number(val) or float(val) < 0:
            errors.append(f"{col}_invalid")

    if "hour_of_day" in row.index and pd.notna(row.get("hour_of_day")):
        hod = row.get("hour_of_day")
        if not _is_finite_number(hod) or not (0 <= float(hod) <= 23):
            errors.append("hour_of_day_out_of_range")

    if "day_of_week" in row.index and pd.notna(row.get("day_of_week")):
        dow = row.get("day_of_week")
        if not _is_finite_number(dow) or not (0 <= float(dow) <= 6):
            errors.append("day_of_week_out_of_range")

    if "weather_humidity_pct" in row.index and pd.notna(row.get("weather_humidity_pct")):
        hu = row.get("weather_humidity_pct")
        if not _is_finite_number(hu) or not (0 <= float(hu) <= 100):
            errors.append("weather_humidity_out_of_range")

    return errors


def compute_camera_history_days(features_df: pd.DataFrame) -> dict[str, float]:
    """Hitung rentang riwayat (hari) per `camera_id` dari `features_camera_hourly`."""
    if features_df.empty:
        return {}
    df = features_df[["camera_id", "hour_start"]].copy()
    df["hour_start"] = pd.to_datetime(df["hour_start"], utc=True, errors="coerce")
    df = df.dropna(subset=["camera_id", "hour_start"])
    if df.empty:
        return {}
    spans = df.groupby("camera_id")["hour_start"].agg(["min", "max"])
    return {
        str(cam): float((row["max"] - row["min"]).total_seconds() / 86400.0)
        for cam, row in spans.iterrows()
    }


def load_registered_model(
    settings: Settings,
    *,
    model_name: str = "traffic-forecast",
    stage: str = "Production",
) -> tuple[Any | None, str | None]:
    """Muat model terdaftar dari MLflow Registry; kembalikan `(None, None)` jika belum ada."""
    try:
        mlflow = _mlflow()
        mlflow.set_tracking_uri(settings.mlflow_tracking_uri)
        client = mlflow.tracking.MlflowClient(tracking_uri=settings.mlflow_tracking_uri)
        versions = client.get_latest_versions(model_name, stages=[stage])
        if not versions and stage == "Production":
            versions = client.get_latest_versions(model_name, stages=["Staging"])
        if not versions:
            return None, None
        mv = versions[0]
        model = mlflow.sklearn.load_model(f"models:/{model_name}/{mv.version}")
        return model, f"{model_name}/v{mv.version}"
    except Exception:  # noqa: BLE001
        return None, None


def score_features_frame(
    features_df: pd.DataFrame,
    *,
    history_days_by_camera: dict[str, float],
    model: Any | None = None,
    model_version: str | None = None,
    min_history_days: float = 14.0,
    predicted_at: str | None = None,
) -> pd.DataFrame:
    """Jalankan validasi input, aturan fallback <14 hari, dan prediksi per baris fitur."""
    if features_df.empty:
        return pd.DataFrame(columns=PREDICTION_COLUMNS)

    stamp = predicted_at or now_iso()
    rows_out: list[dict[str, Any]] = []

    for idx, row in features_df.iterrows():
        cam = str(row.get("camera_id") or "").strip()
        raw_hour = pd.to_datetime(row.get("hour_start"), utc=True, errors="coerce")
        errors = validate_feature_row(row)

        if pd.notna(raw_hour):
            input_id = f"{cam or 'unknown'}@{raw_hour.isoformat()}"
            target_hour = raw_hour + pd.Timedelta(hours=1)
        else:
            input_id = f"{cam or 'unknown'}@invalid-{idx}"
            target_hour = pd.NaT

        if errors:
            rows_out.append(
                {
                    "camera_id": cam or "unknown",
                    "hour_start": target_hour,
                    "input_record_id": input_id,
                    "model_version": "rejected",
                    "predicted_at": stamp,
                    "predicted_count": np.nan,
                    "status": "rejected",
                    "reason": "; ".join(errors),
                }
            )
            continue

        hist_days = history_days_by_camera.get(cam, 0.0)
        if hist_days < min_history_days or model is None:
            reason = (
                f"history_days={hist_days:.2f} < {min_history_days:.1f}"
                if hist_days < min_history_days
                else "no_registered_model"
            )
            pred_val = float(predict_seasonal_naive(features_df.loc[[idx]])[0])
            rows_out.append(
                {
                    "camera_id": cam,
                    "hour_start": target_hour,
                    "input_record_id": input_id,
                    "model_version": "baseline-seasonal-naive",
                    "predicted_at": stamp,
                    "predicted_count": pred_val,
                    "status": "fallback",
                    "reason": reason,
                }
            )
            continue

        x_row = _prepare_X(features_df.loc[[idx]])
        pred_val = float(max(0.0, float(model.predict(x_row)[0])))
        rows_out.append(
            {
                "camera_id": cam,
                "hour_start": target_hour,
                "input_record_id": input_id,
                "model_version": model_version or "traffic-forecast",
                "predicted_at": stamp,
                "predicted_count": pred_val,
                "status": "ok",
                "reason": None,
            }
        )

    out = pd.DataFrame(rows_out, columns=PREDICTION_COLUMNS)
    out["hour_start"] = pd.to_datetime(out["hour_start"], utc=True, errors="coerce")
    out["predicted_count"] = pd.to_numeric(out["predicted_count"], errors="coerce").astype("float64")
    return out


def upsert_predictions(settings: Settings, frame: pd.DataFrame) -> dict[str, Any]:
    """Simpan `gold/prediction` dengan Delta MERGE by `(camera_id, hour_start, model_version)`."""
    valid_keys = frame.dropna(subset=["hour_start"]).copy()
    rejected_count = int((frame["status"] == "rejected").sum())
    if valid_keys.empty and frame.empty:
        return {"dataset": "prediction", "rows": 0, "created": False, "skipped": True}

    to_write = frame.copy()
    if to_write["hour_start"].isna().any():
        # Baris dengan hour_start invalid tetap dicatat dengan epoch fallback agar Delta MERGE tidak null-key
        to_write["hour_start"] = to_write["hour_start"].fillna(pd.Timestamp("1970-01-01T00:00:00Z"))

    uri = ml_delta_uri(settings, "gold", "prediction")
    options = storage_options(settings)
    if not DeltaTable.is_deltatable(uri, storage_options=options):
        write_deltalake(uri, to_write, mode="overwrite", storage_options=options)
        created = True
    else:
        (
            DeltaTable(uri, storage_options=options)
            .merge(
                to_write,
                predicate=(
                    "target.camera_id = source.camera_id "
                    "AND target.hour_start = source.hour_start "
                    "AND target.model_version = source.model_version"
                ),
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
        "dataset": "prediction",
        "rows": table.to_pyarrow_table().num_rows,
        "rows_written": len(to_write),
        "rejected": rejected_count,
        "fallback": int((frame["status"] == "fallback").sum()),
        "ok": int((frame["status"] == "ok").sum()),
        "created": created,
        "skipped": False,
        "version": table.version(),
    }


def publish_predictions_postgres(settings: Settings, frame: pd.DataFrame) -> int:
    """Publish prediksi valid ke `mart.mart_predictions` di PostgreSQL (sesuai D1 `001`)."""
    publishable = frame[frame["status"] != "rejected"].dropna(subset=["hour_start", "predicted_count"])
    if publishable.empty:
        return 0

    import psycopg

    sql = """
        INSERT INTO mart.mart_predictions
            (camera_id, hour_start, model_version, predicted_count, predicted_at)
        VALUES (%s, %s, %s, %s, %s)
        ON CONFLICT (camera_id, hour_start, model_version)
        DO UPDATE SET
            predicted_count = EXCLUDED.predicted_count,
            predicted_at = EXCLUDED.predicted_at
    """
    rows = [
        (
            str(r["camera_id"]),
            pd.Timestamp(r["hour_start"]).to_pydatetime(),
            str(r["model_version"]),
            max(0.0, float(r["predicted_count"])),
            pd.Timestamp(r["predicted_at"]).to_pydatetime(),
        )
        for _, r in publishable.iterrows()
    ]
    with psycopg.connect(
        settings.postgres_dsn,
        connect_timeout=5,
        options="-c timezone=Asia/Jakarta",
    ) as conn:
        with conn.cursor() as cur:
            cur.executemany(sql, rows)
        conn.commit()
    return len(rows)


def run_batch_inference(
    settings: Settings,
    *,
    latest_only: bool = True,
    min_history_days: float = 14.0,
    model_name: str = "traffic-forecast",
    publish_postgres: bool = False,
    inject_invalid: bool = False,
) -> dict[str, Any]:
    """Pipeline lengkap C5/C6: baca `ml_features_camera_hourly`, skor, tulis `gold/prediction`."""
    uri = ml_delta_uri(settings, "gold", FEATURES_DATASET)
    options = storage_options(settings)
    if not DeltaTable.is_deltatable(uri, storage_options=options):
        return {"dataset": "prediction", "rows": 0, "skipped": True, "reason": "features_missing"}

    table = DeltaTable(uri, storage_options=options)
    features_df = table.to_pyarrow_table().to_pandas()
    features_version = table.version()
    if features_df.empty:
        return {"dataset": "prediction", "rows": 0, "skipped": True, "reason": "features_empty"}

    features_df["hour_start"] = pd.to_datetime(features_df["hour_start"], utc=True, errors="coerce")
    history_days = compute_camera_history_days(features_df)

    if latest_only:
        idx = features_df.groupby("camera_id")["hour_start"].idxmax()
        target_df = features_df.loc[idx].reset_index(drop=True)
    else:
        target_df = features_df.copy()

    if inject_invalid:
        bad_row = target_df.iloc[0].copy()
        bad_row["vehicle_count"] = -5
        bad_row["weather_humidity_pct"] = 150.0
        target_df = pd.concat([target_df, pd.DataFrame([bad_row])], ignore_index=True)

    model, model_version = load_registered_model(settings, model_name=model_name)
    scored = score_features_frame(
        target_df,
        history_days_by_camera=history_days,
        model=model,
        model_version=model_version,
        min_history_days=min_history_days,
    )
    write_info = upsert_predictions(settings, scored)
    pg_rows = publish_predictions_postgres(settings, scored) if publish_postgres else 0
    return {
        **write_info,
        "features_version": features_version,
        "model_loaded": model_version,
        "postgres_rows": pg_rows,
    }


def main_predict(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description="Batch inference C5/C6 -> gold/prediction")
    ap.add_argument("--all-hours", action="store_true", help="Skor semua baris, bukan hanya jam terbaru")
    ap.add_argument("--min-history-days", type=float, default=14.0)
    ap.add_argument("--model-name", default="traffic-forecast")
    ap.add_argument("--publish-postgres", action="store_true")
    ap.add_argument(
        "--inject-invalid",
        action="store_true",
        help="Suntikkan 1 baris invalid untuk uji pencatatan status=rejected (F-12)",
    )
    ap.add_argument("--json", action="store_true")
    args = ap.parse_args(argv)

    result = run_batch_inference(
        Settings.from_env(),
        latest_only=not args.all_hours,
        min_history_days=args.min_history_days,
        model_name=args.model_name,
        publish_postgres=args.publish_postgres,
        inject_invalid=args.inject_invalid,
    )
    if args.json:
        print(json.dumps(result, indent=2, default=str))
        return 0
    if result.get("skipped"):
        print(f"batch_inference dilewati ({result.get('reason')})")
        return 0
    print(
        f"prediction rows={result['rows']} ok={result['ok']} "
        f"fallback={result['fallback']} rejected={result['rejected']} "
        f"version={result.get('version')}"
    )
    return 0


def main_list(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description="Inspeksi gold/prediction")
    ap.add_argument("--head", type=int, default=10)
    args = ap.parse_args(argv)

    settings = Settings.from_env()
    uri = ml_delta_uri(settings, "gold", "prediction")
    options = storage_options(settings)
    if not DeltaTable.is_deltatable(uri, storage_options=options):
        print("prediction belum ada")
        return 0
    table = DeltaTable(uri, storage_options=options)
    arrow = table.to_pyarrow_table()
    print(f"prediction rows={arrow.num_rows} cols={arrow.num_columns} version={table.version()}")
    if args.head > 0:
        print(arrow.slice(0, args.head).to_pandas().to_string(index=False))
    return 0


if __name__ == "__main__":
    sys.exit(main_predict())
