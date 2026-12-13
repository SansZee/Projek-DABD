from traffic_platform.pg_backup import TABLES, compare_stats


def test_backup_table_list_includes_api_audit():
    assert "ops.api_audit" in TABLES


def test_compare_stats_marks_match():
    before = {
        "ops.pipeline_runs": {"rows": 7, "checksum": "abc"},
        "ops.dq_report": {"rows": 76, "checksum": "def"},
    }
    after = {
        "ops.pipeline_runs": {"rows": 7, "checksum": "abc"},
        "ops.dq_report": {"rows": 76, "checksum": "def"},
    }
    result = compare_stats(before, after)
    assert result["ops.pipeline_runs"]["match"] is True
    assert result["ops.dq_report"]["match"] is True


def test_compare_stats_marks_mismatch_and_errors():
    before = {"ops.pipeline_runs": {"rows": 7, "checksum": "abc"}}
    after = {"ops.pipeline_runs": {"rows": 6, "checksum": "abc"}}
    assert compare_stats(before, after)["ops.pipeline_runs"]["match"] is False

    broken = {"ops.dq_report": {"error": "missing"}}
    assert compare_stats({}, broken)["ops.dq_report"]["match"] is False
