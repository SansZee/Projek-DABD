#!/usr/bin/env python3
"""Evaluasi aturan pelanggaran dari JSONL `detections.frames` — fokus ALLOWED_STOP_ZONE.

Yang digambar adalah area **boleh berhenti** (jalur antre). Kendaraan jadi indikasi
kalau tiga syarat terpenuhi bersamaan:

1. kurang dari `min_inside_ratio` luas bbox-nya berada di dalam poligon,
2. diam (`move_eps`) selama `stop_after_s`,
3. selama episode itu, minimal `min_moving_neighbors` kendaraan lain bergerak dalam
   radius `neighbor_radius` — dengan kata lain, arus di sekitarnya jalan sementara dia
   tidak. Saat lampu merah semua diam, jadi syarat ini tidak terpenuhi dan antrean
   yang sah tidak dilaporkan.

Contoh:
    # klip 25 fps, stride 3 -> satu frame yang diproses = 0,12 detik sumber
    uv run python edge/rules.py --rules rules.json \
        --input runs/evidence/day/JGJ-157/detections.jsonl --spf 0.12

    uv run python edge/rules.py --self-test
"""

from __future__ import annotations

import argparse
import json
import math
import sys
from collections import Counter, deque
from pathlib import Path

ALLOWED = "ALLOWED_STOP_ZONE"
IGNORE = "IGNORE"
GRID = 5  # sampel 5x5 per bbox untuk mengukur luas yang masuk poligon


def point_in_polygon(x: float, y: float, polygon) -> bool:
    """Ray casting sederhana; cukup untuk poligon zona yang tidak memotong diri."""
    inside = False
    n = len(polygon)
    for i in range(n):
        x1, y1 = polygon[i]
        x2, y2 = polygon[(i + 1) % n]
        if (y1 > y) != (y2 > y):
            x_cross = x1 + (y - y1) * (x2 - x1) / (y2 - y1)
            if x < x_cross:
                inside = not inside
    return inside


def bbox_inside_ratio(bbox, polygon, grid: int = GRID) -> float:
    """Fraksi luas bbox yang jatuh di dalam poligon, disampel grid x grid (resolusi 1/grid²)."""
    x1, y1, x2, y2 = bbox
    hits = 0
    for i in range(grid):
        x = x1 + (x2 - x1) * (i + 0.5) / grid
        for j in range(grid):
            y = y1 + (y2 - y1) * (j + 0.5) / grid
            if point_in_polygon(x, y, polygon):
                hits += 1
    return hits / (grid * grid)


def anchor(bbox):
    """Titik tumpu kendaraan: tengah bawah bbox (bukan pusat, karena perspektif)."""
    x1, _y1, x2, y2 = bbox
    return (x1 + x2) / 2.0, y2


def rule_params(rules: dict) -> dict:
    return rules.get("rules", {}).get(ALLOWED, {}).get("params", {})


def polygons(rules: dict, camera: str, rule: str):
    return [
        z["polygon"]
        for z in rules.get("cameras", {}).get(camera, {}).get("zones", [])
        if z.get("rule") == rule
    ]


def evaluate(messages, rules: dict, spf: float | None = None):
    """Kembalikan (events, ringkasan). `spf` = detik sumber per frame yang diproses."""
    params = rule_params(rules)
    stop_after_s = params.get("stop_after_s", 5)
    parked_after_s = params.get("parked_after_s", 120)
    window_s = params.get("window_s", 3.0)
    move_eps = params.get("move_eps", 0.01)
    grace_s = params.get("grace_s", 1.0)
    min_inside = params.get("min_inside_ratio", 0.5)
    neighbor_radius = params.get("neighbor_radius", 0.25)
    min_movers = params.get("min_moving_neighbors", 2)
    flow_ratio = params.get("flow_ratio", 0.3)
    exclude = set(params.get("exclude_classes", []))

    history: dict[tuple[str, int], deque] = {}
    state: dict[tuple[str, int], dict] = {}
    events: list[dict] = []
    frames = Counter()
    skipped_no_id = 0
    allowed_seen = 0
    ignored_seen = 0

    for msg in messages:
        camera = msg["camera_id"]
        frames[camera] += 1
        allowed = polygons(rules, camera, ALLOWED)
        if not allowed:
            continue
        ignore = polygons(rules, camera, IGNORE)
        t = msg["frame_id"] * spf if spf else msg["frame_ts"] / 1000.0

        # Lewat 1: perbarui riwayat gerak semua kendaraan di frame ini.
        track = {}
        for det in msg["detections"]:
            if det["cls"] in exclude:
                continue
            track_id = det["track_id"]
            if track_id < 0:
                skipped_no_id += 1
                continue
            if any(bbox_inside_ratio(det["bbox"], poly) >= min_inside for poly in ignore):
                ignored_seen += 1
                continue
            ax, ay = anchor(det["bbox"])
            trail = history.setdefault((camera, track_id), deque())
            trail.append((t, ax, ay))
            while trail and t - trail[0][0] > window_s:
                trail.popleft()
            moved = math.hypot(ax - trail[0][1], ay - trail[0][2]) if len(trail) > 1 else None
            track[track_id] = {
                "det": det,
                "anchor": (ax, ay),
                "moving": moved is not None and moved > move_eps,
            }

        movers = [tid for tid, info in track.items() if info["moving"]]

        # Lewat 2: nilai syarat diam + arus di sekitar.
        touched = set()
        for track_id, info in track.items():
            key = (camera, track_id)
            det = info["det"]
            ax, ay = info["anchor"]
            touched.add(key)

            ratio = max(bbox_inside_ratio(det["bbox"], poly) for poly in allowed)
            if ratio >= min_inside:
                allowed_seen += 1
                state.pop(key, None)
                continue
            if info["moving"]:
                state.pop(key, None)
                continue

            st = state.get(key)
            if st is None:
                st = state[key] = {
                    "since": t,
                    "cls": det["cls"],
                    "kinds": set(),
                    "last": t,
                    "frames": 0,
                    "flow_frames": 0,
                    "inside_ratio": ratio,
                }
            st["last"] = t
            st["frames"] += 1

            nearby = sum(
                1
                for tid in movers
                if tid != track_id
                and math.hypot(
                    track[tid]["anchor"][0] - ax, track[tid]["anchor"][1] - ay
                )
                <= neighbor_radius
            )
            if nearby >= min_movers:
                st["flow_frames"] += 1

            duration = t - st["since"]
            if st["flow_frames"] / st["frames"] < flow_ratio:
                continue
            for threshold, kind in ((stop_after_s, "stopped"), (parked_after_s, "parked")):
                if kind in st["kinds"] or duration < threshold:
                    continue
                st["kinds"].add(kind)
                events.append(
                    {
                        "event_id": (
                            f"{camera}/{track_id}/{kind}/{int(st['since'] * 1000)}"
                        ),
                        "camera_id": camera,
                        "zone_id": None,
                        "rule": ALLOWED,
                        "track_id": track_id,
                        "cls": det["cls"],
                        "kind": kind,
                        "ts": int(t * 1000),
                        "started_ts": int(st["since"] * 1000),
                        "duration_s": round(duration, 1),
                        "inside_ratio": round(ratio, 2),
                        "flow_ratio": round(st["flow_frames"] / st["frames"], 2),
                        "anchor": [round(ax, 4), round(ay, 4)],
                        "label": "indikasi",
                    }
                )

        for key, st in list(state.items()):
            if key[0] == camera and key not in touched and t - st["last"] > grace_s:
                del state[key]
        for key, trail in list(history.items()):
            if key[0] == camera and key not in touched:
                if trail and t - trail[-1][0] > grace_s:
                    del history[key]

    summary = {
        "frames_per_camera": dict(frames),
        "events": len(events),
        "by_camera_kind": {
            f"{c}/{k}": n
            for (c, k), n in Counter((e["camera_id"], e["kind"]) for e in events).items()
        },
        "detections_in_allowed_area": allowed_seen,
        "detections_in_ignore_area": ignored_seen,
        "skipped_no_track_id": skipped_no_id,
    }
    return events, summary


def iter_messages(path: Path):
    with path.open(encoding="utf-8") as handle:
        for line in handle:
            line = line.strip()
            if line:
                yield json.loads(line)


def self_test() -> int:
    square = [[0.0, 0.0], [1.0, 0.0], [1.0, 1.0], [0.0, 1.0]]
    assert point_in_polygon(0.5, 0.5, square)
    assert not point_in_polygon(1.5, 0.5, square)
    assert point_in_polygon(0.5, 0.5, [[0.2, 0.2], [0.8, 0.2], [0.5, 0.9]])
    assert not point_in_polygon(0.1, 0.1, [[0.2, 0.2], [0.8, 0.2], [0.5, 0.9]])

    # rasio luas bbox: separuh di dalam -> 0,4 pada grid 5 (2 dari 5 kolom)
    half = [[0.0, 0.0], [0.5, 0.0], [0.5, 1.0], [0.0, 1.0]]
    assert bbox_inside_ratio((0.4, 0.2, 0.6, 0.8), half) == 0.4
    assert bbox_inside_ratio((0.1, 0.2, 0.3, 0.8), half) == 1.0
    assert bbox_inside_ratio((0.6, 0.2, 0.9, 0.8), half) == 0.0

    allowed_zone = {"zone_id": "Z-QUEUE", "rule": ALLOWED, "polygon": [[0, 0], [0.4, 0], [0.4, 1], [0, 1]]}
    rules = {
        "defaults": {"cooldown_s": 5},
        "rules": {
            ALLOWED: {
                "params": {
                    "stop_after_s": 1.0,
                    "parked_after_s": 3.0,
                    "window_s": 0.5,
                    "move_eps": 0.01,
                    "grace_s": 0.5,
                    "min_inside_ratio": 0.5,
                    "neighbor_radius": 0.25,
                    "min_moving_neighbors": 2,
                    "flow_ratio": 0.3,
                    "exclude_classes": ["person", "bicycle", "bus"],
                }
            }
        },
        "cameras": {"X": {"frame": {"width": 1280, "height": 720}, "zones": [allowed_zone]}},
    }

    outside = (0.4, 0.5, 0.6, 0.9)  # rasio 0 terhadap area boleh berhenti
    inside = (0.1, 0.5, 0.3, 0.9)  # rasio 1
    edge = (0.25, 0.5, 0.45, 0.9)  # 0,8 dari bbox di dalam area -> masih dianggap sah

    def msg(frame_id, dets, camera="X"):
        return {
            "camera_id": camera,
            "frame_ts": 0,
            "frame_id": frame_id,
            "model_version": "t",
            "detections": [
                {"track_id": tid, "cls": cls, "bbox": list(bbox), "conf": 0.9}
                for tid, cls, bbox in dets
            ],
        }

    def movers(frame_id, y=0.70):
        d = 0.015 * (frame_id % 7)  # bergerak bolak-balik, tetap di dalam radius
        return [
            (101, "car", (0.45 + d, y, 0.51 + d, y + 0.15)),
            (102, "car", (0.55 + d, y, 0.61 + d, y + 0.15)),
        ]

    # diam di luar area saat arus di sekitarnya jalan -> satu event stopped
    events, _ = evaluate([msg(i, [(7, "car", outside)] + movers(i)) for i in range(10)], rules, spf=0.25)
    assert len(events) == 1, events
    assert events[0]["kind"] == "stopped" and events[0]["rule"] == ALLOWED
    assert events[0]["inside_ratio"] == 0.0 and events[0]["flow_ratio"] >= 0.3

    # episode berlanjut -> parked menyusul, satu per jenis
    events, _ = evaluate([msg(i, [(7, "car", outside)] + movers(i)) for i in range(20)], rules, spf=0.25)
    assert [e["kind"] for e in events] == ["stopped", "parked"], events

    # bbox mayoritas di dalam area (walau tidak seluruhnya) -> bukan pelanggaran
    events, summary = evaluate([msg(i, [(7, "car", inside)]) for i in range(20)], rules, spf=0.25)
    assert events == [] and summary["detections_in_allowed_area"] == 20

    # kendaraan di tepi, sebagian besar masih di dalam -> bukan pelanggaran
    events, _ = evaluate([msg(i, [(7, "car", edge)] + movers(i)) for i in range(20)], rules, spf=0.25)
    assert events == [], events

    # antrean lampu merah: semua diam, tidak ada arus -> tidak ada event
    queue = [(t, "car", outside) for t in (7, 8, 9, 10)]
    events, _ = evaluate([msg(i, queue) for i in range(20)], rules, spf=0.25)
    assert events == [], events

    # bergerak di luar area -> bukan berhenti
    moving = [msg(i, [(7, "car", (0.4 + 0.02 * i, 0.5, 0.6 + 0.02 * i, 0.9))]) for i in range(20)]
    assert evaluate(moving, rules, spf=0.25)[0] == []

    # tetangga bergerak tapi jauh (di luar radius) -> tidak dihitung
    far = [
        msg(i, [(7, "car", outside)] + [(101, "car", (0.02 * i, 0.0, 0.02 * i + 0.05, 0.05)),
                                        (102, "car", (0.02 * i + 0.06, 0.0, 0.02 * i + 0.11, 0.05))])
        for i in range(20)
    ]
    assert evaluate(far, rules, spf=0.25)[0] == []

    # kelas dikecualikan, track tanpa ID, kamera tanpa zona
    assert evaluate([msg(i, [(7, "person", outside)] + movers(i)) for i in range(10)], rules, spf=0.25)[0] == []
    events, summary = evaluate([msg(i, [(-1, "car", outside)]) for i in range(10)], rules, spf=0.25)
    assert events == [] and summary["skipped_no_track_id"] == 10
    assert evaluate([msg(0, [(7, "car", outside)], camera="Y")], rules, spf=0.25)[0] == []

    # area IGNORE (parkiran/trotoar) tidak pernah jadi pelanggaran, walau arus lewat
    rules_ignore = json.loads(json.dumps(rules))
    rules_ignore["cameras"]["X"]["zones"].append(
        {"zone_id": "Z-PARKIR", "rule": IGNORE, "polygon": [[0.35, 0.45], [0.65, 0.45], [0.65, 0.85], [0.35, 0.85]]}
    )
    dets = lambda i: [(7, "car", outside)] + movers(i, y=0.90)
    events, summary = evaluate([msg(i, dets(i)) for i in range(20)], rules_ignore, spf=0.25)
    assert events == [], events
    assert summary["detections_in_ignore_area"] == 20, summary

    print("self-test ok")
    return 0


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--rules", default="rules.json")
    ap.add_argument("--input", help="JSONL detections.frames")
    ap.add_argument("--out", default="-", help="JSONL event pelanggaran (- = stdout)")
    ap.add_argument("--spf", type=float, help="detik sumber per frame diproses (klip: stride/fps)")
    ap.add_argument("--self-test", action="store_true")
    args = ap.parse_args()

    if args.self_test:
        return self_test()
    if not args.input:
        ap.error("--input wajib (atau --self-test)")

    rules = json.loads(Path(args.rules).read_text(encoding="utf-8"))
    events, summary = evaluate(iter_messages(Path(args.input)), rules, args.spf)

    if args.out == "-":
        out = sys.stdout
        close = False
    else:
        out = Path(args.out).open("w", encoding="utf-8")
        close = True
    try:
        for event in events:
            out.write(json.dumps(event, separators=(",", ":")) + "\n")
    finally:
        if close:
            out.close()

    print(json.dumps(summary, indent=2), file=sys.stderr)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
