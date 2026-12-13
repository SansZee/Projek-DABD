import json

import pandas as pd
import pytest

from traffic_platform import dq
from traffic_platform.dq import (
    RULES,
    Context,
    _active_camera_has_adm4,
    _anchor_range,
    _coord_range,
    _event_window,
    at_least,
    between,
    classify,
    in_set,
    not_null,
    unique,
)


def _frame():
    return pd.DataFrame(
        {
            "camera_id": ["A", "B", "B", "D"],
            "value": [1, 2, 3, 4],
            "note": ["x", None, "z", "w"],
        }
    )


def test_not_null_masks_empty_and_missing():
    assert not_null("camera_id")(_frame(), None).tolist() == [True, True, True, True]
    assert not_null("note")(_frame(), None).tolist() == [True, False, True, True]
    assert not_null("tidak_ada")(_frame(), None).tolist() == [False, False, False, False]


def test_unique_marks_all_duplicates_invalid():
    assert unique(["camera_id"])(_frame(), None).tolist() == [True, False, False, True]


def test_range_helpers():
    frame = _frame()
    assert between("value", 2, 3)(frame, None).tolist() == [False, True, True, False]
    assert at_least("value", 3)(frame, None).tolist() == [False, False, True, True]
    assert between("hilang", 0, 1)(frame, None).tolist() == [False, False, False, False]


@pytest.mark.parametrize(
    ("error_ratio", "all_ratio", "include_warn", "expected"),
    [
        (0.0, 0.13, False, "pass"),
        (0.0, 0.13, True, "blocked"),
        (0.02, 0.02, False, "degraded"),
        (0.06, 0.06, False, "blocked"),
        (0.005, 0.5, False, "pass"),
    ],
)
def test_classify_thresholds(error_ratio, all_ratio, include_warn, expected):
    assert classify(error_ratio, all_ratio, include_warn) == expected


def test_context_is_frozen():
    context = Context(camera_ids={"A"}, camera_adm4={"34.71.12.1003"}, rule_catalog={"X"}, now_ms=0)
    with pytest.raises(Exception):
        context.now_ms = 1  # type: ignore[misc]


def test_coordinate_and_anchor_ranges():
    frame = pd.DataFrame(
        {
            "latitude": [-7.8, 100.0, None],
            "longitude": [110.3, 110.3, 110.3],
            "anchor_x": [0.1, 1.5, 0.5],
            "anchor_y": [0.9, 0.5, 0.5],
        }
    )
    assert _coord_range(frame, None).tolist() == [True, False, False]
    assert _anchor_range(frame, None).tolist() == [True, False, True]


def test_active_camera_requires_adm4():
    frame = pd.DataFrame(
        {
            "is_active_edge": [True, True, False, False],
            "adm4": ["34.71.12.1003", None, None, "34.71.12.1003"],
        }
    )
    assert _active_camera_has_adm4(frame, None).tolist() == [True, False, True, True]


def test_event_window_and_in_set():
    context = Context(
        camera_ids={"JGJ-157"},
        camera_adm4=set(),
        rule_catalog=set(),
        now_ms=1_000_000_000_000,
    )
    frame = pd.DataFrame(
        {
            "event_ts": [context.now_ms, context.now_ms - 8 * 86_400_000, None],
            "camera_id": ["JGJ-157", "JGJ-999", "JGJ-157"],
        }
    )
    assert _event_window(frame, context).tolist() == [True, False, False]
    assert in_set("camera_id", lambda c: c.camera_ids)(frame, context).tolist() == [
        True,
        False,
        True,
    ]


def test_rule_catalog_structure():
    assert set(RULES) == {
        "dim_camera",
        "dim_weather",
        "dim_calendar",
        "violation",
        "vehicle_seen",
    }
    for dataset, rules in RULES.items():
        names = [rule.name for rule in rules]
        assert len(names) == len(set(names)), dataset
        for rule in rules:
            assert rule.severity in {"error", "warn"}
            assert rule.description


def test_main_run_cross_dataset_runs_only_cross_check(monkeypatch, capsys):
    dataset_calls = []
    cross_calls = []

    monkeypatch.setattr(dq.Settings, "from_env", classmethod(lambda cls: object()))
    monkeypatch.setattr(
        dq,
        "run_dataset",
        lambda settings, dataset, run_id, degraded, block: dataset_calls.append(dataset),
    )
    monkeypatch.setattr(
        dq,
        "run_cross_dataset",
        lambda settings, run_id: cross_calls.append(run_id)
        or {"dataset": "cross_dataset_facts", "status": "pass"},
    )

    assert dq.main_run(["--dataset", "cross_dataset_facts", "--json"]) == 0

    result = json.loads(capsys.readouterr().out)
    assert dataset_calls == []
    assert len(cross_calls) == 1
    assert result["results"] == [{"dataset": "cross_dataset_facts", "status": "pass"}]
