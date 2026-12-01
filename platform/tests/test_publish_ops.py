import pandas as pd

from traffic_platform import publish_ops
from traffic_platform.publish_ops import (
    _json,
    _ts,
    dq_rows,
    pipeline_rows,
    publish,
    upsert,
)
from traffic_platform.config import Settings


def _runs_frame():
    return pd.DataFrame(
        [
            {
                "run_id": "run-1",
                "flow": "ingest_batch",
                "status": "success",
                "started_at": "2026-11-30T00:00:00+00:00",
                "ended_at": "2026-11-30T00:00:05+00:00",
                "rows_in": 10,
                "rows_out": 9,
                "error": None,
                "git_commit": "abc1234",
                "inputs": '[{"dataset": "source"}]',
                "outputs": '[{"dataset": "bronze"}]',
                "params": "{}",
            }
        ]
    )


def _dq_frame():
    return pd.DataFrame(
        [
            {
                "run_id": "run-1",
                "checked_at": "2026-11-30T00:01:00Z",
                "dataset": "dim_camera",
                "rule": "__dataset__",
                "severity": "error",
                "total": 151,
                "failed": 0,
                "ratio": 0.0,
                "error_ratio": 0.0,
                "all_ratio": 0.13,
                "status": "pass",
                "threshold_degraded": 0.01,
                "threshold_block": 0.05,
                "note": "ringkasan",
            }
        ]
    )


def test_ts_and_json_helpers():
    assert _ts("2026-11-30T00:00:00Z").isoformat() == "2026-11-30T00:00:00+00:00"
    assert _ts(None) is None
    assert _json('[1, 2]', []) == [1, 2]
    assert _json("{}", {}) == {}
    assert _json("bukan json", {}) == {}
    assert _json(None, {}) == {}


def test_pipeline_rows_mapping():
    rows = pipeline_rows(_runs_frame())
    assert len(rows) == 1
    row = rows[0]
    assert row[0] == "run-1"
    assert row[2] == "success"
    assert row[5] == 10
    assert row[9] == [{"dataset": "source"}]
    assert row[11] == {}


def test_dq_rows_mapping():
    rows = dq_rows(_dq_frame())
    assert len(rows) == 1
    row = rows[0]
    assert row[2] == "dim_camera"
    assert row[3] == "__dataset__"
    assert row[8] == 0.0
    assert row[9] == 0.13


class FakeCursor:
    def __init__(self):
        self.calls = []

    def __enter__(self):
        return self

    def __exit__(self, *args):
        return False

    def executemany(self, sql, params):
        self.calls.append((sql, params))


class FakeConn:
    def __init__(self):
        self.cursor_obj = FakeCursor()
        self.committed = False

    def cursor(self):
        return self.cursor_obj

    def commit(self):
        self.committed = True


def test_upsert_builds_idempotent_sql_and_json():
    conn = FakeConn()
    count = upsert(
        conn,
        "pipeline_runs",
        publish_ops.PIPELINE_COLUMNS,
        pipeline_rows(_runs_frame()),
        ["run_id"],
    )
    assert count == 1
    assert conn.committed is True
    sql, params = conn.cursor_obj.calls[0]
    assert "ON CONFLICT (run_id)" in sql
    assert "inputs=EXCLUDED.inputs" in sql
    assert params[0][9].obj == [{"dataset": "source"}]
    assert params[0][10].obj == [{"dataset": "bronze"}]


def test_publish_dry_run(monkeypatch):
    monkeypatch.setattr(
        publish_ops, "read_ops", lambda _settings: (_runs_frame(), _dq_frame())
    )
    result = publish(Settings.from_env(), "127.0.0.1", 5432, "traffic", "svc_etl", "x", dry_run=True)
    assert result["pipeline_runs"] == 1
    assert result["dq_report"] == 1
    assert result["dry_run"] is True
