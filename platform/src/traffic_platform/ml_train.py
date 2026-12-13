"""Training & MLflow Registry C3/C4: baseline seasonal naive vs HistGradientBoostingRegressor (§10, F-11)."""

from __future__ import annotations

import argparse
import json
import sys
import tempfile
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd
from deltalake import DeltaTable
from sklearn.compose import ColumnTransformer
from sklearn.ensemble import HistGradientBoostingRegressor
from sklearn.impute import SimpleImputer
from sklearn.metrics import mean_absolute_error, root_mean_squared_error
from sklearn.model_selection import TimeSeriesSplit
from sklearn.pipeline import Pipeline
from sklearn.preprocessing import OrdinalEncoder

from .config import Settings
from .features import FEATURES_DATASET
from .ml_tracking import _mlflow, configure_mlflow
from .ops import git_commit, now_iso
from .storage import ml_delta_uri, storage_options

TARGET_COL = "target_next_hour_vehicle_count"
NUMERIC_FEATURES = [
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
]
CAT_FEATURES = ["camera_id"]
ALL_FEATURES = CAT_FEATURES + NUMERIC_FEATURES


def compute_metrics(y_true: np.ndarray, y_pred: np.ndarray) -> dict[str, float]:
    """Hitung MAE, RMSE, dan MAPE (aman terhadap nilai aktual 0)."""
    y_t = np.asarray(y_true, dtype=float)
    y_p = np.asarray(y_pred, dtype=float)
    mae = float(mean_absolute_error(y_t, y_p))
    rmse = float(root_mean_squared_error(y_t, y_p))
    denom = np.maximum(np.abs(y_t), 1.0)
    mape = float(np.mean(np.abs(y_t - y_p) / denom) * 100.0)
    return {"mae": mae, "rmse": rmse, "mape": mape}


def time_based_split(
    frame: pd.DataFrame, *, train_ratio: float = 0.8
) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Split 80/20 berbasis timestamp unik tanpa shuffle agar tidak ada kebocoran masa depan."""
    labeled = frame.dropna(subset=[TARGET_COL]).copy()
    if labeled.empty:
        raise ValueError("Tidak ada baris berlabel untuk training")

    labeled["hour_start"] = pd.to_datetime(labeled["hour_start"], utc=True)
    labeled = labeled.sort_values(["hour_start", "camera_id"]).reset_index(drop=True)

    unique_hours = np.sort(labeled["hour_start"].unique())
    if len(unique_hours) < 2:
        raise ValueError("Minimal butuh 2 timestamp jam unik untuk time-based split")

    split_idx = max(1, min(len(unique_hours) - 1, int(np.floor(len(unique_hours) * train_ratio))))
    cutoff = unique_hours[split_idx]

    train_df = labeled[labeled["hour_start"] < cutoff].reset_index(drop=True)
    test_df = labeled[labeled["hour_start"] >= cutoff].reset_index(drop=True)
    return train_df, test_df


def predict_seasonal_naive(df: pd.DataFrame, *, fallback_median: float = 0.0) -> np.ndarray:
    """Prediksi baseline seasonal naive (`t - 24h`), fallback berjenjang jika riwayat < 24h."""
    preds = pd.to_numeric(df.get("lag_24h_vehicle_count"), errors="coerce")
    if "rolling_mean_3h_vehicle_count" in df.columns:
        preds = preds.fillna(pd.to_numeric(df["rolling_mean_3h_vehicle_count"], errors="coerce"))
    if "vehicle_count" in df.columns:
        preds = preds.fillna(pd.to_numeric(df["vehicle_count"], errors="coerce"))
    preds = preds.fillna(float(fallback_median))
    return np.maximum(preds.to_numpy(dtype=float), 0.0)


def build_candidate_pipeline(*, seed: int = 42, train_rows: int = 100) -> Pipeline:
    """Bangun pipeline preprocessing + HistGradientBoostingRegressor dengan seed tetap."""
    min_leaf = max(2, min(20, train_rows // 5))
    pre = ColumnTransformer(
        transformers=[
            (
                "cat",
                OrdinalEncoder(handle_unknown="use_encoded_value", unknown_value=-1),
                CAT_FEATURES,
            ),
            ("num", SimpleImputer(strategy="median", keep_empty_features=True), NUMERIC_FEATURES),
        ],
        remainder="drop",
    )
    reg = HistGradientBoostingRegressor(
        random_state=seed,
        max_iter=100,
        learning_rate=0.05,
        max_leaf_nodes=31,
        min_samples_leaf=min_leaf,
        categorical_features=[0],
    )
    return Pipeline([("prep", pre), ("model", reg)])


def _prepare_X(df: pd.DataFrame) -> pd.DataFrame:
    out = pd.DataFrame(index=df.index)
    out["camera_id"] = df["camera_id"].astype(str)
    for col in NUMERIC_FEATURES:
        if col in df.columns:
            out[col] = pd.to_numeric(df[col], errors="coerce").astype("float64")
        else:
            out[col] = np.nan
    return out[ALL_FEATURES]


def cross_validate_candidate(
    train_df: pd.DataFrame, *, seed: int = 42
) -> dict[str, float]:
    """TimeSeriesSplit CV pada train set untuk memantau stabilitas kandidat."""
    unique_hours = np.sort(train_df["hour_start"].unique())
    n_splits = min(3, len(unique_hours) - 1)
    if n_splits < 2:
        return {"cv_folds": 0, "cv_mae_mean": float("nan"), "cv_rmse_mean": float("nan")}

    tscv = TimeSeriesSplit(n_splits=n_splits)
    maes: list[float] = []
    rmses: list[float] = []

    for tr_h_idx, val_h_idx in tscv.split(unique_hours):
        tr_hours = set(unique_hours[tr_h_idx])
        val_hours = set(unique_hours[val_h_idx])
        tr_sub = train_df[train_df["hour_start"].isin(tr_hours)]
        val_sub = train_df[train_df["hour_start"].isin(val_hours)]
        if tr_sub.empty or val_sub.empty:
            continue
        pipe = build_candidate_pipeline(seed=seed, train_rows=len(tr_sub))
        pipe.fit(_prepare_X(tr_sub), tr_sub[TARGET_COL].to_numpy(dtype=float))
        preds = np.maximum(pipe.predict(_prepare_X(val_sub)), 0.0)
        m = compute_metrics(val_sub[TARGET_COL].to_numpy(dtype=float), preds)
        maes.append(m["mae"])
        rmses.append(m["rmse"])

    if not maes:
        return {"cv_folds": 0, "cv_mae_mean": float("nan"), "cv_rmse_mean": float("nan")}
    return {
        "cv_folds": len(maes),
        "cv_mae_mean": float(np.mean(maes)),
        "cv_rmse_mean": float(np.mean(rmses)),
    }


def _load_features_delta(settings: Settings) -> tuple[pd.DataFrame, int | None]:
    uri = ml_delta_uri(settings, "gold", FEATURES_DATASET)
    options = storage_options(settings)
    if not DeltaTable.is_deltatable(uri, storage_options=options):
        return pd.DataFrame(), None
    table = DeltaTable(uri, storage_options=options)
    return table.to_pyarrow_table().to_pandas(), table.version()


def _register_and_stage(
    mlflow,
    *,
    tracking_uri: str,
    run_id: str,
    model_name: str,
    beats_baseline: bool,
    metadata_tags: dict[str, str],
) -> dict[str, Any]:
    client = mlflow.tracking.MlflowClient(tracking_uri=tracking_uri)
    model_uri = f"runs:/{run_id}/model"
    mv = mlflow.register_model(model_uri=model_uri, name=model_name)
    version = str(mv.version)

    for k, v in metadata_tags.items():
        client.set_model_version_tag(model_name, version, k, str(v))

    target_stage = "Production" if beats_baseline else "Staging"
    if hasattr(client, "transition_model_version_stage"):
        client.transition_model_version_stage(
            name=model_name,
            version=version,
            stage=target_stage,
            archive_existing_versions=beats_baseline,
        )
    if hasattr(client, "set_registered_model_alias"):
        client.set_registered_model_alias(model_name, target_stage.lower(), version)

    return {"model_name": model_name, "version": version, "stage": target_stage}


def train_and_register(
    settings: Settings,
    *,
    features_df: pd.DataFrame | None = None,
    delta_version: int | None = None,
    experiment_name: str | None = None,
    model_name: str = "traffic-forecast",
    seed: int = 42,
    train_ratio: float = 0.8,
) -> dict[str, Any]:
    """Latih baseline + kandidat pada test set sama, log ke MLflow, lalu register model."""
    mlflow = _mlflow()
    if features_df is None:
        features_df, delta_version = _load_features_delta(settings)
    if features_df.empty:
        raise RuntimeError("gold/features_camera_hourly kosong atau belum ada")

    train_df, test_df = time_based_split(features_df, train_ratio=train_ratio)
    y_train = train_df[TARGET_COL].to_numpy(dtype=float)
    y_test = test_df[TARGET_COL].to_numpy(dtype=float)
    train_median = float(np.median(y_train))

    # 1. Evaluasi baseline seasonal naive pada test set
    baseline_pred = predict_seasonal_naive(test_df, fallback_median=train_median)
    baseline_metrics = compute_metrics(y_test, baseline_pred)

    # 2. Time-series CV + fit kandidat HistGradientBoostingRegressor
    cv_summary = cross_validate_candidate(train_df, seed=seed)
    candidate_pipe = build_candidate_pipeline(seed=seed, train_rows=len(train_df))
    candidate_pipe.fit(_prepare_X(train_df), y_train)
    candidate_pred = np.maximum(candidate_pipe.predict(_prepare_X(test_df)), 0.0)
    candidate_metrics = compute_metrics(y_test, candidate_pred)

    beats_baseline = candidate_metrics["mae"] < baseline_metrics["mae"]
    commit = git_commit()
    trained_at = now_iso()
    target_exp = configure_mlflow(settings, experiment_name=experiment_name)

    with tempfile.TemporaryDirectory() as tmpdir:
        tmp = Path(tmpdir)

        # Log Run 1: Baseline
        base_eval_path = tmp / "baseline_eval.json"
        base_eval_path.write_text(
            json.dumps(
                {
                    "model": "baseline-seasonal-naive",
                    "metrics": baseline_metrics,
                    "train_rows": len(train_df),
                    "test_rows": len(test_df),
                    "delta_version": delta_version,
                    "git_commit": commit,
                },
                indent=2,
            ),
            encoding="utf-8",
        )
        base_pred_path = tmp / "baseline_test_predictions.csv"
        pd.DataFrame(
            {
                "camera_id": test_df["camera_id"],
                "hour_start": test_df["hour_start"].astype(str),
                "actual": y_test,
                "predicted": baseline_pred,
            }
        ).to_csv(base_pred_path, index=False)

        with mlflow.start_run(run_name="baseline-seasonal-naive") as base_run:
            mlflow.log_params(
                {
                    "model_type": "seasonal_naive",
                    "lag_hours": 24,
                    "train_rows": len(train_df),
                    "test_rows": len(test_df),
                    "delta_version": str(delta_version),
                    "git_commit": commit,
                }
            )
            mlflow.log_metrics(
                {
                    "test_mae": baseline_metrics["mae"],
                    "test_rmse": baseline_metrics["rmse"],
                    "test_mape": baseline_metrics["mape"],
                }
            )
            mlflow.set_tags(
                {
                    "owner": "bagus",
                    "requirement": "F-11",
                    "model_role": "baseline",
                    "git_commit": commit,
                    "delta_version": str(delta_version),
                }
            )
            mlflow.log_artifact(str(base_eval_path), artifact_path="eval")
            mlflow.log_artifact(str(base_pred_path), artifact_path="eval")
            baseline_run_id = base_run.info.run_id

        # Log Run 2: Kandidat HistGradientBoostingRegressor
        cand_eval_path = tmp / "candidate_eval.json"
        cand_eval_path.write_text(
            json.dumps(
                {
                    "model": "HistGradientBoostingRegressor",
                    "metrics": candidate_metrics,
                    "baseline_metrics": baseline_metrics,
                    "beats_baseline": beats_baseline,
                    "cv": cv_summary,
                    "features": ALL_FEATURES,
                    "train_rows": len(train_df),
                    "test_rows": len(test_df),
                    "delta_version": delta_version,
                    "git_commit": commit,
                    "trained_at": trained_at,
                },
                indent=2,
            ),
            encoding="utf-8",
        )
        cand_pred_path = tmp / "candidate_test_predictions.csv"
        pd.DataFrame(
            {
                "camera_id": test_df["camera_id"],
                "hour_start": test_df["hour_start"].astype(str),
                "actual": y_test,
                "predicted": candidate_pred,
            }
        ).to_csv(cand_pred_path, index=False)

        with mlflow.start_run(run_name="candidate-hist-gbdt") as cand_run:
            mlflow.log_params(
                {
                    "model_type": "HistGradientBoostingRegressor",
                    "seed": seed,
                    "train_rows": len(train_df),
                    "test_rows": len(test_df),
                    "delta_version": str(delta_version),
                    "git_commit": commit,
                }
            )
            cand_metrics_log = {
                "test_mae": candidate_metrics["mae"],
                "test_rmse": candidate_metrics["rmse"],
                "test_mape": candidate_metrics["mape"],
            }
            if not np.isnan(cv_summary["cv_mae_mean"]):
                cand_metrics_log["cv_mae_mean"] = cv_summary["cv_mae_mean"]
                cand_metrics_log["cv_rmse_mean"] = cv_summary["cv_rmse_mean"]
            mlflow.log_metrics(cand_metrics_log)
            mlflow.set_tags(
                {
                    "owner": "bagus",
                    "requirement": "F-11",
                    "model_role": "candidate",
                    "beats_baseline": str(beats_baseline).lower(),
                    "git_commit": commit,
                    "delta_version": str(delta_version),
                }
            )
            mlflow.log_artifact(str(cand_eval_path), artifact_path="eval")
            mlflow.log_artifact(str(cand_pred_path), artifact_path="eval")
            mlflow.sklearn.log_model(candidate_pipe, artifact_path="model")
            candidate_run_id = cand_run.info.run_id

    registry = _register_and_stage(
        mlflow,
        tracking_uri=settings.mlflow_tracking_uri,
        run_id=candidate_run_id,
        model_name=model_name,
        beats_baseline=beats_baseline,
        metadata_tags={
            "git_commit": commit,
            "delta_version": str(delta_version),
            "baseline_mae": f"{baseline_metrics['mae']:.4f}",
            "candidate_mae": f"{candidate_metrics['mae']:.4f}",
            "beats_baseline": str(beats_baseline).lower(),
            "trained_at": trained_at,
        },
    )

    return {
        "experiment_name": target_exp,
        "delta_version": delta_version,
        "git_commit": commit,
        "train_rows": len(train_df),
        "test_rows": len(test_df),
        "baseline": {"run_id": baseline_run_id, **baseline_metrics},
        "candidate": {"run_id": candidate_run_id, **candidate_metrics, **cv_summary},
        "beats_baseline": beats_baseline,
        "registry": registry,
    }


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description="Training & Registry model ML (C3/C4)")
    ap.add_argument("--experiment", default=None)
    ap.add_argument("--model-name", default="traffic-forecast")
    ap.add_argument("--seed", type=int, default=42)
    ap.add_argument("--json", action="store_true")
    args = ap.parse_args(argv)

    result = train_and_register(
        Settings.from_env(),
        experiment_name=args.experiment,
        model_name=args.model_name,
        seed=args.seed,
    )
    if args.json:
        print(json.dumps(result, indent=2, default=str))
    else:
        print(
            f"Baseline MAE={result['baseline']['mae']:.3f} RMSE={result['baseline']['rmse']:.3f} | "
            f"Candidate MAE={result['candidate']['mae']:.3f} RMSE={result['candidate']['rmse']:.3f} | "
            f"Registry {result['registry']['model_name']} v{result['registry']['version']} "
            f"({result['registry']['stage']})"
        )
    return 0


if __name__ == "__main__":
    sys.exit(main())
