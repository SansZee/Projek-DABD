from __future__ import annotations

import json
from dataclasses import dataclass, field
from pathlib import Path

import pytest

from traffic_platform import ml_tracking
from traffic_platform.config import Settings


@dataclass
class _FakeArtifactInfo:
    path: str


@dataclass
class _FakeRunInfo:
    run_id: str = "run-c1-123"
    experiment_id: str = "1"
    artifact_uri: str = "s3://traffic/mlflow-artifacts/1/run-c1-123/artifacts"


@dataclass
class _FakeRun:
    info: _FakeRunInfo = field(default_factory=_FakeRunInfo)

    def __enter__(self):
        return self

    def __exit__(self, *_args):
        return False


class _FakeMlflowClient:
    def __init__(self, artifacts_by_run: dict[str, list[str]], tracking_uri: str = ""):
        self.tracking_uri = tracking_uri
        self.artifacts_by_run = artifacts_by_run

    def list_artifacts(self, run_id: str, path: str = ""):
        items = self.artifacts_by_run.get(run_id, [])
        prefix = f"{path}/" if path else ""
        return [_FakeArtifactInfo(path=item) for item in items if item.startswith(prefix)]


class _FakeMlflow:
    def __init__(self, *, store_artifacts: bool = True):
        self.tracking_uri = ""
        self.experiment = ""
        self.params: dict = {}
        self.metrics: dict = {}
        self.tags: dict = {}
        self.logged_files: dict[str, str] = {}
        self.artifacts_by_run: dict[str, list[str]] = {}
        self.store_artifacts = store_artifacts

        class _TrackingModule:
            def __init__(self, outer):
                self._outer = outer

            def MlflowClient(self, tracking_uri: str = ""):
                return _FakeMlflowClient(self._outer.artifacts_by_run, tracking_uri=tracking_uri)

        self.tracking = _TrackingModule(self)

    def set_tracking_uri(self, uri: str):
        self.tracking_uri = uri

    def set_experiment(self, name: str):
        self.experiment = name

    def start_run(self, run_name: str = ""):
        self.run_name = run_name
        return _FakeRun()

    def log_params(self, params: dict):
        self.params.update(params)

    def log_metrics(self, metrics: dict):
        self.metrics.update(metrics)

    def set_tags(self, tags: dict):
        self.tags.update(tags)

    def log_artifact(self, local_path: str, artifact_path: str = ""):
        p = Path(local_path)
        remote_path = f"{artifact_path}/{p.name}" if artifact_path else p.name
        self.logged_files[remote_path] = p.read_text(encoding="utf-8")
        if self.store_artifacts:
            self.artifacts_by_run.setdefault("run-c1-123", []).append(remote_path)


def test_settings_mlflow_env(monkeypatch):
    monkeypatch.setenv("MLFLOW_TRACKING_URI", "http://mlflow:5000")
    monkeypatch.setenv("MLFLOW_EXPERIMENT_NAME", "custom-exp")
    settings = Settings.from_env()
    assert settings.mlflow_tracking_uri == "http://mlflow:5000"
    assert settings.mlflow_experiment_name == "custom-exp"


def test_run_hello_experiment_logs_params_metrics_and_artifacts(monkeypatch, capsys):
    fake = _FakeMlflow(store_artifacts=True)
    monkeypatch.setattr(ml_tracking, "_mlflow", lambda: fake)
    monkeypatch.setenv("MLFLOW_TRACKING_URI", "http://127.0.0.1:5000")

    rc = ml_tracking.main_hello(["--experiment", "hello-test", "--message", "hi-c1", "--json"])
    assert rc == 0

    out = json.loads(capsys.readouterr().out)
    assert out["run_id"] == "run-c1-123"
    assert out["experiment_name"] == "hello-test"
    assert out["artifacts"] == ["smoke/hello_artifact.json", "smoke/hello.txt"]
    assert fake.tracking_uri == "http://127.0.0.1:5000"
    assert fake.params["stage"] == "c1-smoke"
    assert fake.params["message"] == "hi-c1"
    assert fake.metrics == {"mae_dummy": 1.23, "rmse_dummy": 1.45}
    assert fake.tags["task"] == "C1"

    saved_json = json.loads(fake.logged_files["smoke/hello_artifact.json"])
    assert saved_json["message"] == "hi-c1"


def test_run_hello_experiment_raises_when_artifacts_missing(monkeypatch):
    fake = _FakeMlflow(store_artifacts=False)
    monkeypatch.setattr(ml_tracking, "_mlflow", lambda: fake)

    with pytest.raises(RuntimeError, match="tidak ditemukan"):
        ml_tracking.run_hello_experiment(Settings.from_env())
