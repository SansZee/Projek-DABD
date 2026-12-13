"""Benchmark ML C7 (§18): bandingkan MAE/RMSE/MAPE & latensi inference baseline vs kandidat."""

from __future__ import annotations

import argparse
import json
import sys
import time
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd

from .config import REPO_ROOT, Settings
from .ml_train import (
    TARGET_COL,
    _load_features_delta,
    _prepare_X,
    build_candidate_pipeline,
    compute_metrics,
    predict_seasonal_naive,
    time_based_split,
)
from .ops import git_commit, now_iso

DEFAULT_CSV_PATH = REPO_ROOT / "docs" / "bench" / "ml_benchmark.csv"


def _time_inference(fn, *, repeats: int = 3) -> tuple[np.ndarray, float, float]:
    # 1 warm-up sebelum pengukuran (§18)
    preds = fn()
    durations_ms: list[float] = []
    for _ in range(repeats):
        t0 = time.perf_counter()
        preds = fn()
        durations_ms.append((time.perf_counter() - t0) * 1000.0)
    p50 = float(np.percentile(durations_ms, 50))
    p95 = float(np.percentile(durations_ms, 95))
    return preds, p50, p95


def run_benchmark(
    features_df: pd.DataFrame,
    *,
    repeats: int = 3,
    seed: int = 42,
    train_ratio: float = 0.8,
) -> pd.DataFrame:
    """Jalankan benchmark baseline vs kandidat pada test set yang sama."""
    if features_df.empty:
        raise RuntimeError("features_camera_hourly kosong")

    train_df, test_df = time_based_split(features_df, train_ratio=train_ratio)
    y_train = train_df[TARGET_COL].to_numpy(dtype=float)
    y_test = test_df[TARGET_COL].to_numpy(dtype=float)
    train_median = float(np.median(y_train))

    base_preds, base_p50, base_p95 = _time_inference(
        lambda: predict_seasonal_naive(test_df, fallback_median=train_median),
        repeats=repeats,
    )
    base_metrics = compute_metrics(y_test, base_preds)

    pipe = build_candidate_pipeline(seed=seed, train_rows=len(train_df))
    t_fit0 = time.perf_counter()
    pipe.fit(_prepare_X(train_df), y_train)
    fit_ms = (time.perf_counter() - t_fit0) * 1000.0

    x_test = _prepare_X(test_df)
    cand_preds, cand_p50, cand_p95 = _time_inference(
        lambda: np.maximum(pipe.predict(x_test), 0.0),
        repeats=repeats,
    )
    cand_metrics = compute_metrics(y_test, cand_preds)

    stamp = now_iso()
    commit = git_commit()
    rows: list[dict[str, Any]] = [
        {
            "recorded_at": stamp,
            "git_commit": commit,
            "model": "baseline_seasonal_naive",
            "train_rows": len(train_df),
            "test_rows": len(test_df),
            "repeats": repeats,
            "mae": round(base_metrics["mae"], 4),
            "rmse": round(base_metrics["rmse"], 4),
            "mape": round(base_metrics["mape"], 4),
            "fit_ms": 0.0,
            "infer_p50_ms": round(base_p50, 4),
            "infer_p95_ms": round(base_p95, 4),
        },
        {
            "recorded_at": stamp,
            "git_commit": commit,
            "model": "candidate_hist_gbdt",
            "train_rows": len(train_df),
            "test_rows": len(test_df),
            "repeats": repeats,
            "mae": round(cand_metrics["mae"], 4),
            "rmse": round(cand_metrics["rmse"], 4),
            "mape": round(cand_metrics["mape"], 4),
            "fit_ms": round(fit_ms, 4),
            "infer_p50_ms": round(cand_p50, 4),
            "infer_p95_ms": round(cand_p95, 4),
        },
    ]
    return pd.DataFrame(rows)


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description="Benchmark ML C7 -> CSV")
    ap.add_argument("--repeats", type=int, default=3)
    ap.add_argument("--seed", type=int, default=42)
    ap.add_argument("--out", default=str(DEFAULT_CSV_PATH))
    ap.add_argument("--json", action="store_true")
    args = ap.parse_args(argv)

    features_df, _ = _load_features_delta(Settings.from_env())
    bench_df = run_benchmark(features_df, repeats=args.repeats, seed=args.seed)

    out_path = Path(args.out)
    out_path.parent.mkdir(parents=True, exist_ok=True)
    bench_df.to_csv(out_path, index=False)

    if args.json:
        print(json.dumps({"csv": str(out_path), "rows": bench_df.to_dict(orient="records")}, indent=2))
    else:
        print(f"Benchmark tersimpan di {out_path}")
        print(bench_df[["model", "mae", "rmse", "mape", "infer_p50_ms", "infer_p95_ms"]].to_string(index=False))
    return 0


if __name__ == "__main__":
    sys.exit(main())
