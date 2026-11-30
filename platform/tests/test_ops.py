import re

import pandas as pd

from traffic_platform import backup, ops
from traffic_platform.backup import _stamp, create_backup, restore_drill
from traffic_platform.config import Settings


def test_stamp_format():
    assert re.fullmatch(r"\d{8}T\d{6}Z", _stamp())


def test_backup_and_restore_roundtrip(fake_s3, tmp_path, monkeypatch):
    fake_s3.store["traffic"] = {
        "bronze/a.json": b"hello",
        "silver/dim/x.parquet": b"parquet-bytes",
    }
    monkeypatch.setattr(backup, "s3_client", lambda _settings: fake_s3)
    monkeypatch.setattr(backup, "EVIDENCE_DIR", tmp_path)

    result = create_backup(Settings.from_env(), backup_bucket="traffic-backup")
    manifest = result["manifest"]
    assert manifest["object_count"] == 2
    assert manifest["total_bytes"] == len(b"hello") + len(b"parquet-bytes")
    assert (tmp_path / f"backup-{manifest['stamp']}.json").exists()
    assert len(fake_s3.store["traffic-backup"]) == 3  # 2 objek + manifest

    report = restore_drill(Settings.from_env(), manifest, "traffic-restore")
    assert report["report"]["verified"] is True
    assert report["report"]["object_count"] == 2
    assert set(fake_s3.store["traffic-restore"]) == {
        "bronze/a.json",
        "silver/dim/x.parquet",
    }


def test_restore_detects_mismatch(fake_s3, tmp_path, monkeypatch):
    fake_s3.store["traffic"] = {"a.json": b"hello"}
    monkeypatch.setattr(backup, "s3_client", lambda _settings: fake_s3)
    monkeypatch.setattr(backup, "EVIDENCE_DIR", tmp_path)
    manifest = create_backup(Settings.from_env(), backup_bucket="traffic-backup")["manifest"]

    original = backup._sha256_object

    def tampered(client, bucket, key):
        if bucket == "traffic-restore":
            return "0" * 64
        return original(client, bucket, key)

    monkeypatch.setattr(backup, "_sha256_object", tampered)
    report = restore_drill(Settings.from_env(), manifest, "traffic-restore")["report"]
    assert report["verified"] is False
    assert report["mismatches"][0]["key"] == "a.json"


def test_record_run_writes_lineage(fake_s3, tmp_path, monkeypatch):
    monkeypatch.setattr(ops, "s3_client", lambda _settings: fake_s3)
    monkeypatch.setattr(ops, "REPO_ROOT", tmp_path)
    monkeypatch.setattr(ops, "_upsert", lambda *args, **kwargs: None)

    payload = ops.record_run(
        Settings.from_env(),
        run_id="run-123",
        flow="unit_test",
        status="success",
        started_at="2026-11-30T00:00:00Z",
        ended_at="2026-11-30T00:00:01Z",
        rows_in=3,
        rows_out=2,
        inputs=[{"dataset": "bronze/x", "rows": 3}],
        outputs=[{"dataset": "silver/x", "rows": 2}],
    )
    assert payload["git_commit"] == ops.git_commit()
    lineage_file = tmp_path / "lineage" / "run-123.json"
    assert lineage_file.exists()
    assert "ops/lineage/run-123.json" in fake_s3.store["traffic"]


def test_ops_cli_show(monkeypatch, capsys, tmp_path):
    frame = pd.DataFrame(
        [
            {
                "run_id": "abcdef12",
                "flow": "unit_test",
                "status": "success",
                "rows_in": 1,
                "rows_out": 1,
                "started_at": "2026-11-30T00:00:00Z",
            }
        ]
    )
    monkeypatch.setattr(ops, "read_runs", lambda _settings: frame)
    assert ops.main_runs(["--json"]) == 0
    assert "unit_test" in capsys.readouterr().out

    lineage = tmp_path / "lineage"
    lineage.mkdir()
    (lineage / "run-9.json").write_text('{"run_id": "run-9"}', encoding="utf-8")
    monkeypatch.setattr(ops, "REPO_ROOT", tmp_path)
    assert ops.main_lineage(["--run-id", "run-9"]) == 0
    assert "run-9" in capsys.readouterr().out
