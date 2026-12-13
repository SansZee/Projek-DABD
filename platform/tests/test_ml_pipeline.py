from __future__ import annotations

import json
from dataclasses import dataclass

import numpy as np
import pandas as pd
import pyarrow as pa
import pytest

from traffic_platform import features, ml_benchmark, ml_inference, ml_tracking, ml_train
from traffic_platform.config import Settings


def _sample_features_df(hours: int = 72) -> pd.DataFrame:
    """Bangun dataset fitur deterministik untuk menguji split, train, inference, & benchmark."""
    ts = pd.date_range("2026-11-01T00:00:00Z", periods=hours, freq="1h")
    traffic_rows = []
    for i, t in enumerate(ts):
        # Pola siklik 24 jam + variasi ringan antar jam
        count = 20 + int(10 * np.sin(2 * np.pi * (i % 24) / 24.0)) + (i % 5)
        traffic_rows.append({"camera_id": "JGJ-157", "hour_start": t, "vehicle_count": count})
    return features.build_features_frame(
        pd.DataFrame(traffic_rows),
        pd.DataFrame(),
        pd.DataFrame(),
        pd.DataFrame(),
        pd.DataFrame(),
    )


def _install_fake_delta(monkeypatch, module, key_cols: list[str], initial: dict[str, pd.DataFrame] | None = None):
    store: dict[str, list[pd.DataFrame]] = {
        uri: [df.reset_index(drop=True)] for uri, df in (initial or {}).items()
    }

    class _FakeMerge:
        def __init__(self, uri: str, source: pd.DataFrame):
            self.uri = uri
            self.source = source

        def when_matched_update_all(self):
            return self

        def when_not_matched_insert_all(self):
            return self

        def execute(self):
            current = store[self.uri][-1].copy()
            combined = pd.concat([current, self.source], ignore_index=True)
            combined = combined.drop_duplicates(subset=key_cols, keep="last")
            store[self.uri].append(combined.reset_index(drop=True))

    class _FakeDeltaTable:
        def __init__(self, uri: str, storage_options=None):
            self.uri = uri

        @staticmethod
        def is_deltatable(uri: str, storage_options=None) -> bool:
            return uri in store

        def merge(self, source: pd.DataFrame, **_kwargs):
            return _FakeMerge(self.uri, source)

        def to_pyarrow_table(self):
            return pa.Table.from_pandas(store[self.uri][-1], preserve_index=False)

        def version(self) -> int:
            return len(store[self.uri]) - 1

    def _fake_write(uri: str, frame: pd.DataFrame, **_kwargs):
        store[uri] = [frame.reset_index(drop=True)]

    monkeypatch.setattr(module, "DeltaTable", _FakeDeltaTable)
    monkeypatch.setattr(module, "write_deltalake", _fake_write)
    return store


def test_time_split_and_metrics_and_baseline():
    df = _sample_features_df(48)
    train_df, test_df = ml_train.time_based_split(df, train_ratio=0.8)
    assert not train_df.empty and not test_df.empty
    assert train_df["hour_start"].max() < test_df["hour_start"].min()

    metrics = ml_train.compute_metrics(np.array([0.0, 10.0]), np.array([1.0, 12.0]))
    assert metrics["mae"] == pytest.approx(1.5)
    assert np.isfinite(metrics["mape"])

    preds = ml_train.predict_seasonal_naive(test_df)
    assert len(preds) == len(test_df)
    assert (preds >= 0).all()


def test_train_and_register_logs_two_runs_and_registers_model(monkeypatch):
    @dataclass
    class _RunInfo:
        run_id: str

    @dataclass
    class _ModelVersion:
        version: str

    class _FakeClient:
        def __init__(self, tracking_uri: str = ""):
            self.tags: dict[str, str] = {}
            self.stages: list[tuple[str, str, str]] = []
            self.aliases: list[tuple[str, str, str]] = []

        def set_model_version_tag(self, name: str, version: str, key: str, value: str):
            self.tags[key] = value

        def transition_model_version_stage(self, *, name: str, version: str, stage: str, **_kwargs):
            self.stages.append((name, version, stage))

        def set_registered_model_alias(self, name: str, alias: str, version: str):
            self.aliases.append((name, alias, version))

    client = _FakeClient()

    class _FakeMlflow:
        def __init__(self):
            self.runs: list[dict] = []
            self._idx = 0
            self.registered_models: list[tuple[str, str]] = []

            class _Tracking:
                def MlflowClient(self_inner, tracking_uri: str = ""):
                    return client

            class _Sklearn:
                def __init__(self_inner, outer):
                    self_inner.outer = outer

                def log_model(self_inner, model, artifact_path: str):
                    self_inner.outer.runs[-1]["logged_model"] = model

            self.tracking = _Tracking()
            self.sklearn = _Sklearn(self)

        def set_tracking_uri(self, uri: str):
            self.uri = uri

        def set_experiment(self, name: str):
            self.exp = name
            return name

        def start_run(self, run_name: str = ""):
            self._idx += 1
            rec = {"run_id": f"run-{self._idx}", "run_name": run_name, "params": {}, "metrics": {}, "tags": {}, "artifacts": []}
            self.runs.append(rec)

            class _Ctx:
                info = _RunInfo(run_id=rec["run_id"])

                def __enter__(self_ctx):
                    return self_ctx

                def __exit__(self_ctx, *_args):
                    return False

            return _Ctx()

        def log_params(self, p: dict):
            self.runs[-1]["params"].update(p)

        def log_metrics(self, m: dict):
            self.runs[-1]["metrics"].update(m)

        def set_tags(self, t: dict):
            self.runs[-1]["tags"].update(t)

        def log_artifact(self, path: str, artifact_path: str = ""):
            self.runs[-1]["artifacts"].append((path, artifact_path))

        def register_model(self, *, model_uri: str, name: str):
            self.registered_models.append((model_uri, name))
            return _ModelVersion(version="1")

    fake_ml = _FakeMlflow()
    monkeypatch.setattr(ml_tracking, "_mlflow", lambda: fake_ml)
    monkeypatch.setattr(ml_train, "_mlflow", lambda: fake_ml)

    df = _sample_features_df(72)
    res = ml_train.train_and_register(
        Settings.from_env(),
        features_df=df,
        delta_version=4,
        experiment_name="exp-test",
        model_name="traffic-forecast",
    )
    assert len(fake_ml.runs) == 2
    assert fake_ml.runs[0]["run_name"] == "baseline-seasonal-naive"
    assert fake_ml.runs[1]["run_name"] == "candidate-hist-gbdt"
    assert res["delta_version"] == 4
    assert res["registry"]["model_name"] == "traffic-forecast"
    assert res["registry"]["stage"] in {"Staging", "Production"}
    assert client.tags["delta_version"] == "4"


def test_validate_and_score_ok_fallback_and_rejected():
    df = _sample_features_df(30)
    valid_row = df.iloc[-1].copy()
    assert ml_inference.validate_feature_row(valid_row) == []

    bad_row = valid_row.copy()
    bad_row["vehicle_count"] = -1
    bad_row["weather_humidity_pct"] = 120.0
    errs = ml_inference.validate_feature_row(bad_row)
    assert "vehicle_count_invalid" in errs
    assert "weather_humidity_out_of_range" in errs

    class _DummyModel:
        def predict(self, x):
            return np.array([33.5] * len(x))

    # 1) Riwayat < 14 hari -> fallback baseline
    short_df = pd.DataFrame([valid_row, bad_row]).reset_index(drop=True)
    scored_short = ml_inference.score_features_frame(
        short_df,
        history_days_by_camera={"JGJ-157": 3.0},
        model=_DummyModel(),
        model_version="traffic-forecast/v1",
        min_history_days=14.0,
    )
    assert list(scored_short["status"]) == ["fallback", "rejected"]
    assert scored_short.loc[0, "model_version"] == "baseline-seasonal-naive"
    assert pd.isna(scored_short.loc[1, "predicted_count"])
    assert "vehicle_count_invalid" in scored_short.loc[1, "reason"]

    # 2) Riwayat >= 14 hari + model ada -> status ok
    scored_ok = ml_inference.score_features_frame(
        pd.DataFrame([valid_row]),
        history_days_by_camera={"JGJ-157": 15.0},
        model=_DummyModel(),
        model_version="traffic-forecast/v1",
        min_history_days=14.0,
    )
    assert scored_ok.loc[0, "status"] == "ok"
    assert scored_ok.loc[0, "predicted_count"] == pytest.approx(33.5)


def test_run_batch_inference_with_inject_invalid_and_cli(monkeypatch, capsys):
    df = _sample_features_df(30)
    settings = Settings.from_env()
    out_bucket = settings.ml_output_bucket or settings.minio_bucket
    feat_uri = f"s3://{out_bucket}/gold/{features.FEATURES_DATASET}"
    store = _install_fake_delta(
        monkeypatch,
        ml_inference,
        key_cols=["camera_id", "hour_start", "model_version"],
        initial={feat_uri: df},
    )
    monkeypatch.setattr(ml_inference, "load_registered_model", lambda *_a, **_kw: (None, None))

    rc = ml_inference.main_predict(["--inject-invalid", "--json"])
    assert rc == 0
    out = json.loads(capsys.readouterr().out)
    assert out["rows"] == 2
    assert out["fallback"] == 1
    assert out["rejected"] == 1

    pred_uri = f"s3://{out_bucket}/gold/prediction"
    assert len(store[pred_uri][-1]) == 2
    assert ml_inference.main_list(["--head", "2"]) == 0
    assert "prediction rows=2" in capsys.readouterr().out


def test_publish_predictions_postgres_targets_mart_schema(monkeypatch):
    import psycopg

    executed: list[tuple[str, list]] = []

    class _FakeCursor:
        def __enter__(self):
            return self

        def __exit__(self, *_args):
            return False

        def executemany(self, sql: str, rows: list):
            executed.append((sql, rows))

    class _FakeConn:
        def __enter__(self):
            return self

        def __exit__(self, *_args):
            return False

        def cursor(self):
            return _FakeCursor()

        def commit(self):
            pass

    monkeypatch.setattr(psycopg, "connect", lambda *_a, **_kw: _FakeConn())

    frame = pd.DataFrame(
        [
            {
                "camera_id": "JGJ-157",
                "hour_start": "2026-12-06T08:00:00Z",
                "input_record_id": "JGJ-157@2026-12-06T07:00:00+00:00",
                "model_version": "baseline-seasonal-naive",
                "predicted_at": "2026-12-06T07:05:00Z",
                "predicted_count": 15.0,
                "status": "fallback",
                "reason": "history_days=1.00 < 14.0",
            },
            {
                "camera_id": "JGJ-157",
                "hour_start": "2026-12-06T08:00:00Z",
                "input_record_id": "JGJ-157@bad",
                "model_version": "rejected",
                "predicted_at": "2026-12-06T07:05:00Z",
                "predicted_count": float("nan"),
                "status": "rejected",
                "reason": "vehicle_count_invalid",
            },
        ]
    )
    count = ml_inference.publish_predictions_postgres(Settings.from_env(), frame)
    assert count == 1
    assert "INSERT INTO mart.mart_predictions" in executed[0][0]
    assert len(executed[0][1][0]) == 5


def test_ml_benchmark_exports_csv(tmp_path, monkeypatch, capsys):
    df = _sample_features_df(60)
    monkeypatch.setattr(ml_benchmark, "_load_features_delta", lambda _s: (df, 2))
    out_csv = tmp_path / "ml_benchmark.csv"

    rc = ml_benchmark.main(["--repeats", "3", "--out", str(out_csv), "--json"])
    assert rc == 0
    assert out_csv.exists()
    payload = json.loads(capsys.readouterr().out)
    models = [r["model"] for r in payload["rows"]]
    assert models == ["baseline_seasonal_naive", "candidate_hist_gbdt"]
    for row in payload["rows"]:
        assert row["infer_p50_ms"] >= 0.0
        assert row["infer_p95_ms"] >= row["infer_p50_ms"]
