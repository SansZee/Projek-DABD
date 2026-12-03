import pandas as pd

from traffic_platform.local_mirror import (
    add_event_time,
    build_facts_frames,
    dedup_records,
)


def test_dedup_records():
    records = [
        {"event_id": "a", "v": 1},
        {"event_id": "a", "v": 2},
        {"event_id": "b", "v": 3},
        {"v": 4},
    ]
    unique = dedup_records(records)
    assert [item["event_id"] for item in unique] == ["a", "b"]
    assert unique[0]["v"] == 1


def test_add_event_time():
    frame = pd.DataFrame({"event_ts": [1_700_000_000_000, None]})
    result = add_event_time(frame, "event_ts")
    assert result["event_time"].notna().tolist() == [True, False]


def test_build_facts_filters_person_and_adds_hour():
    camera = pd.DataFrame(
        [
            {
                "camera_id": "JGJ-157",
                "cctv_title": "Simpang",
                "adm4": "34.71.12.1003",
                "latitude": -7.8,
                "longitude": 110.3,
                "kecamatan_nama": "MERGANGSAN",
            }
        ]
    )
    vehicles = pd.DataFrame(
        [
            {
                "event_id": "v1",
                "camera_id": "JGJ-157",
                "vehicle_class": "car",
                "event_time": pd.Timestamp("2026-11-30T10:15:00"),
            },
            {
                "event_id": "v2",
                "camera_id": "JGJ-157",
                "vehicle_class": "person",
                "event_time": pd.Timestamp("2026-11-30T10:20:00"),
            },
        ]
    )
    violations = pd.DataFrame(
        [
            {
                "event_id": "x1",
                "camera_id": "JGJ-157",
                "event_time": pd.Timestamp("2026-11-30T10:30:00"),
            }
        ]
    )
    vehicle_facts, violation_facts = build_facts_frames(vehicles, violations, camera)
    assert len(vehicle_facts) == 1
    assert vehicle_facts.iloc[0]["event_id"] == "v1"
    assert str(vehicle_facts.iloc[0]["hour_start"]) == "2026-11-30 10:00:00"
    assert len(violation_facts) == 1
    assert violation_facts.iloc[0]["hour_start"].hour == 10
