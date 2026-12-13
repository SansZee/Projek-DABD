"""Helper MLflow tracking & uji koneksi C1 (F-11)."""

from __future__ import annotations

import argparse
import json
import sys
import tempfile
from pathlib import Path
from typing import Any

from .config import Settings
from .ops import git_commit, now_iso


def _mlflow():
    import mlflow

    return mlflow


def configure_mlflow(settings: Settings, experiment_name: str | None = None) -> str:
    """Set tracking URI dan experiment aktif pada MLflow client."""
    mlflow = _mlflow()
    mlflow.set_tracking_uri(settings.mlflow_tracking_uri)
    target_experiment = experiment_name or settings.mlflow_experiment_name
    mlflow.set_experiment(target_experiment)
    return target_experiment


def run_hello_experiment(
    settings: Settings,
    *,
    experiment_name: str = "traffic-mlflow-hello",
    message: str = "hello-c1",
) -> dict[str, Any]:
    """Jalankan satu run uji C1 dan pastikan artifact tersimpan di MLflow/MinIO."""
    mlflow = _mlflow()
    target_experiment = configure_mlflow(settings, experiment_name=experiment_name)
    commit = git_commit()
    logged_at = now_iso()

    with tempfile.TemporaryDirectory() as tmpdir:
        tmp_path = Path(tmpdir)
        payload = {
            "message": message,
            "git_commit": commit,
            "tracking_uri": settings.mlflow_tracking_uri,
            "experiment": target_experiment,
            "logged_at": logged_at,
        }
        json_file = tmp_path / "hello_artifact.json"
        json_file.write_text(json.dumps(payload, indent=2), encoding="utf-8")

        text_file = tmp_path / "hello.txt"
        text_file.write_text(f"{message} ({commit}) @ {logged_at}\n", encoding="utf-8")

        with mlflow.start_run(run_name="c1-hello") as run:
            mlflow.log_params(
                {
                    "stage": "c1-smoke",
                    "git_commit": commit,
                    "message": message,
                }
            )
            mlflow.log_metrics({"mae_dummy": 1.23, "rmse_dummy": 1.45})
            mlflow.set_tags({"owner": "bagus", "requirement": "F-11", "task": "C1"})
            mlflow.log_artifact(str(json_file), artifact_path="smoke")
            mlflow.log_artifact(str(text_file), artifact_path="smoke")
            run_id = run.info.run_id
            experiment_id = run.info.experiment_id
            artifact_uri = run.info.artifact_uri

    client = mlflow.tracking.MlflowClient(tracking_uri=settings.mlflow_tracking_uri)
    artifacts = [item.path for item in client.list_artifacts(run_id, path="smoke")]
    if not artifacts:
        raise RuntimeError(f"artifact run {run_id} tidak ditemukan di MLflow")

    return {
        "run_id": run_id,
        "experiment_id": experiment_id,
        "experiment_name": target_experiment,
        "tracking_uri": settings.mlflow_tracking_uri,
        "artifact_uri": artifact_uri,
        "artifacts": artifacts,
        "git_commit": commit,
    }


def main_hello(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description="Uji C1: kirim run hello + artifact ke MLflow")
    ap.add_argument("--experiment", default="traffic-mlflow-hello")
    ap.add_argument("--message", default="hello-c1")
    ap.add_argument("--json", action="store_true")
    args = ap.parse_args(argv)

    result = run_hello_experiment(
        Settings.from_env(),
        experiment_name=args.experiment,
        message=args.message,
    )
    if args.json:
        print(json.dumps(result, indent=2))
    else:
        print(
            f"MLflow hello OK: run_id={result['run_id']} "
            f"artifact_uri={result['artifact_uri']} files={result['artifacts']}"
        )
    return 0


if __name__ == "__main__":
    sys.exit(main_hello())
