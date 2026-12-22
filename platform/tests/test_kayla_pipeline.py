"""B3-B8. Input ingest berasal dari respons publik yang disimpan di evidence/b1."""
import json
import logging
from uuid import uuid4

import pandas as pd
import pytest
import yaml
from botocore.exceptions import ClientError

from flows import batch_hourly as hourly, ingest_batch as ingest
from traffic_platform import backup, bronze, dimensions, dq, live_quality as live
from traffic_platform.config import PLATFORM_DIR, Settings
from traffic_platform.sources import Fetched


def test_schedule_and_sequence(monkeypatch):
    config = yaml.safe_load((PLATFORM_DIR / "prefect.yaml").read_text(encoding="utf-8"))
    spec = next(d for d in config["deployments"] if d["name"] == "batch-hourly")
    assert spec["concurrency_limit"] == 1
    assert spec["schedules"] == [{"cron": "23 * * * *", "timezone": "Asia/Jakarta", "active": True}]
    calls = []
    manifest = {"batch_id": "test", "row_count": 1}
    monkeypatch.setattr(hourly, "ingest_batch", lambda: calls.append("ingest") or
                        dict(registry=manifest, weather=[manifest], calendar=manifest))
    monkeypatch.setattr(hourly, "build_dimensions", lambda: calls.append("silver") or
                        {"dim_camera": {"skipped": False}})
    monkeypatch.setattr(hourly, "run_dq", lambda dimensions_only: calls.append(dimensions_only))
    hourly.batch_hourly.fn()
    assert calls == ["ingest", "silver", True]


def test_mid_ingest_failure_then_rerun(fake_s3, monkeypatch):
    settings = Settings.from_env()
    fake_s3.create_bucket(Bucket=settings.minio_bucket)
    def head(Bucket, Key):
        if Key not in fake_s3.store[Bucket]:
            raise ClientError({"Error": {"Code": "404"}}, "HeadObject")
        return {}

    def source(name, file, partition=""):
        body = (PLATFORM_DIR / "evidence" / "b1" / file).read_bytes()
        data = json.loads(body)
        count = sum(map(len, data["data"][0]["cuaca"])) if name == "weather" else len(data)
        return Fetched(name, file, body, "application/json", count, partition)

    monkeypatch.setattr(fake_s3, "head_object", head, raising=False)
    monkeypatch.setattr(bronze, "_s3", lambda _: fake_s3)
    monkeypatch.setattr(ingest, "fetch_registry", lambda: source("registry", "atcs_getdata.json"))
    monkeypatch.setattr(ingest, "fetch_calendar", lambda: source("calendar", "calendar_raw.json"))
    monkeypatch.setattr(ingest, "ACTIVE_ADM4", ["34.71.01.1001"])
    monkeypatch.setattr(ingest, "fetch_weather", lambda code: source(
        "weather", f"bmkg_{code}.json", "adm4=" + code))
    assert ingest.ingest_weather.retries == 3
    for name in ("ingest_registry", "ingest_weather", "ingest_calendar"):
        monkeypatch.setattr(ingest, name, getattr(ingest, name).fn)
    records = []
    monkeypatch.setattr(ingest, "record_run", lambda _, **kw: records.append(kw))
    monkeypatch.setattr(ingest, "get_run_logger", lambda: logging.getLogger())
    real_weather = ingest.ingest_weather
    def fail_weather(run_id):
        raise TimeoutError("BMKG timeout")
    monkeypatch.setattr(ingest, "ingest_weather", fail_weather)
    monkeypatch.setattr(hourly, "ingest_batch", ingest.ingest_batch.fn)
    monkeypatch.setattr(hourly, "build_dimensions", lambda: pytest.fail("Silver sesudah gagal"))
    with pytest.raises(TimeoutError):
        hourly.batch_hourly.fn()
    assert records[0]["status"] == "failed"
    assert bronze.object_counts(settings)["manifest"] == 1
    monkeypatch.setattr(ingest, "ingest_weather", real_weather)
    assert ingest.ingest_batch.fn()["registry"]["status"] == "skipped_existing"
    ingest.ingest_batch.fn()
    assert records[-1]["status"] == "success" and records[-1]["params"]["new_rows"] == 0
    assert bronze.object_counts(settings) == {"manifest": 3, "payload": 3, "total": 6}
    key = bronze.list_snapshots(settings, "registry")[0]["payload_key"]
    fake_s3.store[settings.minio_bucket][key] = b"broken"
    with pytest.raises(ValueError, match="Checksum"):
        dimensions.latest_snapshots(settings, "registry")


def test_bmkg_optional_precipitation():
    assert dimensions._precipitation(None) is None
    with pytest.raises(ValueError):
        dimensions._precipitation("unknown")
    rules = {r.name: r for r in dq.RULES["dim_weather"]}
    frame = pd.DataFrame({"tp": [None, 0.0, -1.0, "bad"]})
    assert rules["precip_non_negative"].check(frame, None).tolist() == [True, True, False, False]
    assert rules["precip_available"].check(frame, None).tolist() == [False, True, True, True]


def result(name, ratio=0):
    return dict(dataset=name, rows=10, status="pass", all_ratio=0.2, error_ratio=ratio)


def test_gate_fail_closed():
    for rows in ([], [result("other")], [dict(result("x"), rows=0)],
                 [dict(result("x"), status="missing")], [result("x", 0.06)]):
        with pytest.raises(RuntimeError):
            dq.evaluate_gate(rows, ["x"])
    assert dq.evaluate_gate([result("x", 0.03)], ["x"])["status"] == "degraded"
    with pytest.raises(RuntimeError):
        dq.evaluate_gate([result("x")], ["x"], include_warn=True)
    with pytest.raises(RuntimeError):
        dq.evaluate_gate([result("x", 0.000001)], ["x"], block=0)


@pytest.mark.parametrize("blocked_at", [None, "silver", "gold", "version"])
def test_live_lineage_and_gate(tmp_path, monkeypatch, blocked_at):
    root = tmp_path / "lineage"
    root.mkdir()
    monkeypatch.setattr(live, "REPO_ROOT", tmp_path)
    def record(settings, **payload):
        (root / (payload["run_id"] + ".json")).write_text(json.dumps(payload), encoding="utf-8")
        return payload
    monkeypatch.setattr(live, "record_run", record)
    version = 1
    monkeypatch.setattr(live, "snapshot", lambda settings, paths: [
        dict(dataset=p, rows=9, version=version) for p in paths])
    monkeypatch.setattr(live, "run_dataset", lambda s, name, run_id, **kw:
                        result(name, 0.01 if blocked_at == "silver" else 0))
    monkeypatch.setattr(live, "run_cross_dataset", lambda *args, **kwargs:
                        result("cross_dataset_facts", 1 if blocked_at == "gold" else 0))
    monkeypatch.setattr(live, "mart_snapshot", lambda s: [
        dict(dataset=name, consumer=api, rows=8) for name, api in live.MARTS.items()])
    cycle = str(uuid4())
    def run(stage):
        live.stage_run(Settings.from_env(), cycle, stage, "2026-12-22T00:00:00Z", "checkpoint")
    run("bronze")
    if blocked_at == "silver":
        with pytest.raises(RuntimeError, match="blocked"):
            run("silver")
        with pytest.raises(RuntimeError, match="belum lulus"):
            run("gold")
        return
    run("silver")
    if blocked_at == "version":
        version += 1
    if blocked_at:
        with pytest.raises(RuntimeError, match="blocked|berubah"):
            run("gold")
        with pytest.raises(RuntimeError, match="belum lulus"):
            run("publish")
        return
    run("gold")
    run("publish")
    assert live.previous_run(cycle, "publish")[0]["consumer"] == "/api/v1/traffic"
    assert len(list(root.iterdir())) == 4


def test_backup_two_snapshots_isolated(fake_s3, tmp_path, monkeypatch):
    s = Settings.from_env()
    fake_s3.store[s.minio_bucket] = {"a": b"old"}
    monkeypatch.setattr(backup, "s3_client", lambda _: fake_s3)
    monkeypatch.setattr(backup, "EVIDENCE_DIR", tmp_path)
    old = backup.create_backup(s)["manifest"]
    fake_s3.store[s.minio_bucket]["a"] = b"new"
    latest = backup.create_backup(s)["manifest"]
    assert old["backup_prefix"] != latest["backup_prefix"]
    assert backup.restore_drill(s, old)["report"]["verified"]
    assert fake_s3.store[backup.RESTORE_BUCKET]["a"] == b"old"
    with pytest.raises(ValueError):
        backup.restore_drill(s, old, s.minio_bucket)


def test_benchmark_outputs_both_modes(tmp_path):
    from traffic_platform.batch_benchmark import benchmark
    output = tmp_path / "batch.csv"
    benchmark(output, repeats=2)
    rows = pd.read_csv(output)
    assert len(rows) == 4 and rows.rows_out.eq(225).all()
    assert set(rows["mode"]) == {"parse_and_transform", "transform_only"}


def test_isolated_restore(fake_s3, tmp_path, monkeypatch):
    s = Settings.from_env()
    fake_s3.store[s.minio_bucket] = {"a": b"new"}
    fake_s3.store[backup.RESTORE_BUCKET] = {"a": b"prior"}
    monkeypatch.setattr(backup, "s3_client", lambda _: fake_s3)
    monkeypatch.setattr(backup, "EVIDENCE_DIR", tmp_path)
    manifest = backup.create_backup(s)["manifest"]
    restored = backup.restore_drill(s, manifest, isolated=True)["report"]
    assert restored["verified"]
    assert fake_s3.store[backup.RESTORE_BUCKET]["a"] == b"prior"
    assert fake_s3.store[backup.RESTORE_BUCKET][restored["restore_prefix"] + "a"] == b"new"


def test_catalog_storage_delta_needs_own_log(fake_s3, monkeypatch):
    from traffic_platform import governance
    fake_s3.store["traffic"] = {"bronze/batch/example.json": b"old"}
    monkeypatch.setattr(governance, "s3_client", lambda _: fake_s3)
    catalog = {"datasets": [dict(name="stream", path="s3://traffic/bronze",
                                 format="delta", layer="bronze", status="active")]}
    assert governance.check_storage(catalog, None)
    fake_s3.store["traffic"]["bronze/_delta_log/000.json"] = b"{}"
    assert not governance.check_storage(catalog, None)
