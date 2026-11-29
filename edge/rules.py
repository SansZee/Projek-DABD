#!/usr/bin/env python3
"""Evaluasi aturan pelanggaran dari JSONL deteksi per frame — fokus ALLOWED_STOP_ZONE.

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
FORBIDDEN = "NO_STOP_ZONE"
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


def polygon_area(polygon) -> float:
    total = 0.0
    for i in range(len(polygon)):
        x1, y1 = polygon[i]
        x2, y2 = polygon[(i + 1) % len(polygon)]
        total += x1 * y2 - x2 * y1
    return abs(total) / 2


def zone_params(rules: dict, rule: str, zone: dict | None = None) -> dict:
    """Parameter global aturan, ditimpa oleh `params` milik zona."""
    params = dict(rules.get("rules", {}).get(rule, {}).get("params", {}))
    if zone:
        params.update(zone.get("params") or {})
    return params


def zones_of(rules: dict, camera: str, rule: str) -> list[dict]:
    return [
        zone
        for zone in rules.get("cameras", {}).get(camera, {}).get("zones", [])
        if zone.get("rule") == rule
    ]


def displacement(trail, t: float, window_s: float) -> float:
    """Perpindahan titik tumpu dalam `window_s` terakhir."""
    recent = [(x, y) for ts, x, y in trail if t - ts <= window_s]
    if len(recent) < 2:
        return 0.0
    (x0, y0), (x1, y1) = recent[0], recent[-1]
    return math.hypot(x1 - x0, y1 - y0)


def make_event(
    camera: str,
    rule: str,
    zone_id: str,
    kind: str,
    det: dict,
    anchor_xy,
    t: float,
    since: float,
    ratio: float,
    flow: float = 1.0,
) -> dict:
    return {
        "event_id": f"{camera}/{det['track_id']}/{kind}/{int(since * 1000)}",
        "camera_id": camera,
        "zone_id": zone_id,
        "rule": rule,
        "track_id": det["track_id"],
        "cls": det["cls"],
        "kind": kind,
        "ts": int(t * 1000),
        "started_ts": int(since * 1000),
        "duration_s": round(t - since, 1),
        "inside_ratio": round(ratio, 2),
        "flow_ratio": round(flow, 2),
        "anchor": [round(anchor_xy[0], 4), round(anchor_xy[1], 4)],
        "label": "indikasi",
    }


def evaluate(messages, rules: dict, spf: float | None = None):
    """Kembalikan (events, ringkasan). `spf` = detik sumber per frame yang diproses.

    Dua jenis aturan:
    - ALLOWED_STOP_ZONE: sah kalau >= `min_inside_ratio` luas bbox di dalam poligon.
      Butuh syarat arus supaya antrean lampu merah tidak ikut dilaporkan.
    - NO_STOP_ZONE: dilarang berhenti. Diuji pakai titik tumpu (anchor), bukan luas
      bbox, supaya sudut kosong bbox miring tidak ikut terhitung.
    """
    history: dict[tuple[str, int], deque] = {}
    state: dict[tuple, dict] = {}
    events: list[dict] = []
    frames = Counter()
    skipped_no_id = 0
    allowed_seen = 0
    ignored_seen = 0
    forbidden_seen = 0

    for msg in messages:
        camera = msg["camera_id"]
        frames[camera] += 1
        allowed_zones = zones_of(rules, camera, ALLOWED)
        forbidden_zones = zones_of(rules, camera, FORBIDDEN)
        if not allowed_zones and not forbidden_zones:
            continue
        ignore_zones = zones_of(rules, camera, IGNORE)
        t = msg["frame_id"] * spf if spf else msg["frame_ts"] / 1000.0

        # Lewat 1: riwayat gerak semua kendaraan di frame ini.
        track = {}
        for det in msg["detections"]:
            tid = det["track_id"]
            if tid < 0:
                skipped_no_id += 1
                continue
            if any(
                bbox_inside_ratio(det["bbox"], zone["polygon"])
                >= zone_params(rules, IGNORE, zone).get("min_inside_ratio", 0.5)
                for zone in ignore_zones
            ):
                ignored_seen += 1
                continue
            ax, ay = anchor(det["bbox"])
            trail = history.setdefault((camera, tid), deque())
            trail.append((t, ax, ay))
            while trail and t - trail[0][0] > 5.0:
                trail.popleft()
            track[tid] = {"det": det, "anchor": (ax, ay), "trail": trail}

        allowed_params = zone_params(
            rules, ALLOWED, allowed_zones[0] if allowed_zones else None
        )
        allowed_exclude = set(allowed_params.get("exclude_classes", []))
        movers = {
            tid
            for tid, info in track.items()
            if info["det"]["cls"] not in allowed_exclude
            and displacement(
                info["trail"],
                t,
                allowed_params.get("window_s", 3.0),
            )
            > allowed_params.get("move_eps", 0.01)
        }

        # Lewat 2: nilai tiap track, zona terlarang lebih dulu.
        touched = set()
        for tid, info in track.items():
            det = info["det"]
            ax, ay = info["anchor"]
            touched.add((camera, tid))

            hits = []
            for zone in forbidden_zones:
                params = zone_params(rules, FORBIDDEN, zone)
                if det["cls"] in params.get("exclude_classes", []):
                    continue
                if point_in_polygon(ax, ay, zone["polygon"]):
                    hits.append((zone, params, polygon_area(zone["polygon"])))
            # zona paling kecil menang: area luas tidak menelan zona spesifik
            if hits:
                zone, params, _ = min(hits, key=lambda item: item[2])
                forbidden_seen += 1
                ratio = bbox_inside_ratio(det["bbox"], zone["polygon"])
                key = (camera, tid, FORBIDDEN, zone["zone_id"])
                if displacement(
                    info["trail"], t, params.get("window_s", 2.0)
                ) > params.get("move_eps", 0.01):
                    state.pop(key, None)
                    continue
                st = state.get(key)
                if st is None:
                    st = state[key] = {
                        "since": t,
                        "last": t,
                        "kinds": set(),
                        "ratio": ratio,
                    }
                st["last"] = t
                st["ratio"] = max(st["ratio"], ratio)
                duration = t - st["since"]
                # "berhenti" = diam lebih dari stop_after_s, bukan tepat sama
                if (
                    "stopped" not in st["kinds"]
                    and duration > params.get("stop_after_s", 5.0)
                ):
                    st["kinds"].add("stopped")
                    events.append(
                        make_event(
                            camera,
                            FORBIDDEN,
                            zone["zone_id"],
                            "stopped",
                            det,
                            (ax, ay),
                            t,
                            st["since"],
                            st["ratio"],
                        )
                    )
                continue

            if not allowed_zones:
                continue
            zone, ratio = max(
                (
                    (zone, bbox_inside_ratio(det["bbox"], zone["polygon"]))
                    for zone in allowed_zones
                ),
                key=lambda item: item[1],
            )
            params = zone_params(rules, ALLOWED, zone)
            if det["cls"] in params.get("exclude_classes", []):
                continue
            min_inside = params.get("min_inside_ratio", 0.5)
            key = (camera, tid, ALLOWED, zone["zone_id"])

            if ratio >= min_inside:
                allowed_seen += 1
                state.pop(key, None)
                continue
            if tid in movers:
                state.pop(key, None)
                continue

            st = state.get(key)
            if st is None:
                st = state[key] = {
                    "since": t,
                    "last": t,
                    "kinds": set(),
                    "frames": 0,
                    "flow_frames": 0,
                    "ratio": ratio,
                }
            st["last"] = t
            st["frames"] += 1
            st["ratio"] = ratio

            nearby = sum(
                1
                for other in movers
                if other != tid
                and math.hypot(
                    track[other]["anchor"][0] - ax,
                    track[other]["anchor"][1] - ay,
                )
                <= params.get("neighbor_radius", 0.25)
            )
            if nearby >= params.get("min_moving_neighbors", 2):
                st["flow_frames"] += 1
            flow = st["flow_frames"] / st["frames"]
            if flow < params.get("flow_ratio", 0.3):
                continue

            duration = t - st["since"]
            for threshold, kind in (
                (params.get("stop_after_s", 5), "stopped"),
                (params.get("parked_after_s", 120), "parked"),
            ):
                if kind in st["kinds"] or duration <= threshold:
                    continue
                st["kinds"].add(kind)
                events.append(
                    make_event(
                        camera,
                        ALLOWED,
                        zone["zone_id"],
                        kind,
                        det,
                        (ax, ay),
                        t,
                        st["since"],
                        st["ratio"],
                        flow,
                    )
                )

        grace = allowed_params.get("grace_s", 1.0)
        for key, st in list(state.items()):
            if key[0] == camera and (key[0], key[1]) not in touched:
                if t - st["last"] > grace:
                    del state[key]
        for key, trail in list(history.items()):
            if key[0] == camera and key not in touched:
                if trail and t - trail[-1][0] > grace:
                    del history[key]

    by_rule = Counter(
        (event["rule"], event["kind"]) for event in events
    )
    summary = {
        "frames_per_camera": dict(frames),
        "events": len(events),
        "by_camera_kind": {
            f"{c}/{k}": n
            for (c, k), n in Counter(
                (e["camera_id"], e["kind"]) for e in events
            ).items()
        },
        "by_rule_kind": {
            f"{r}/{k}": n for (r, k), n in by_rule.items()
        },
        "detections_in_allowed_area": allowed_seen,
        "detections_in_forbidden_area": forbidden_seen,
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
    assert events[0]["zone_id"] == "Z-QUEUE"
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

    # --- zona terlarang: uji titik tumpu, bukan luas bbox ---
    rf = json.loads(json.dumps(rules))
    rf["rules"][FORBIDDEN] = {
        "params": {
            "stop_after_s": 0.5,
            "window_s": 0.5,
            "move_eps": 0.01,
            "exclude_classes": ["person", "bicycle", "bus"],
        }
    }
    rf["cameras"]["X"]["zones"].append(
        {
            "zone_id": "Z-ZEBRA",
            "rule": FORBIDDEN,
            "polygon": [[0.55, 0.7], [0.85, 0.7], [0.85, 0.95], [0.55, 0.95]],
        }
    )

    # hanya 20% luas bbox di zona, tapi titik tumpu (0.65, 0.85) di dalam
    low = (0.55, 0.30, 0.75, 0.85)
    events, summary = evaluate([msg(i, [(9, "car", low)]) for i in range(6)], rf, spf=0.25)
    assert len(events) == 1, events
    assert events[0]["rule"] == FORBIDDEN and events[0]["zone_id"] == "Z-ZEBRA", events
    assert events[0]["inside_ratio"] < 0.5, events
    assert summary["detections_in_forbidden_area"] == 6

    # bergerak melewati zona terlarang -> bukan berhenti
    crossing = [
        msg(i, [(9, "car", (0.55 + 0.02 * i, 0.30, 0.75 + 0.02 * i, 0.85))])
        for i in range(10)
    ]
    assert evaluate(crossing, rf, spf=0.25)[0] == []

    # kelas dikecualikan tidak pernah jadi pelanggaran
    assert evaluate([msg(i, [(9, "person", low)]) for i in range(6)], rf, spf=0.25)[0] == []

    # params per zona menimpa global (0,2 dtk vs 0,5 dtk)
    rf2 = json.loads(json.dumps(rf))
    rf2["cameras"]["X"]["zones"][-1]["params"] = {"stop_after_s": 0.2}
    events, _ = evaluate([msg(i, [(9, "car", low)]) for i in range(2)], rf2, spf=0.25)
    assert len(events) == 1, events

    # zona kecil lebih spesifik daripada zona besar yang menutupi seluruh frame
    rf3 = json.loads(json.dumps(rf))
    rf3["cameras"]["X"]["zones"].insert(
        0, {"zone_id": "Z-BIG", "rule": FORBIDDEN, "polygon": [[0, 0], [1, 0], [1, 1], [0, 1]]}
    )
    events, _ = evaluate([msg(i, [(9, "car", low)]) for i in range(6)], rf3, spf=0.25)
    assert events[0]["zone_id"] == "Z-ZEBRA", events

    # "berhenti" = diam lebih dari 5 detik, bukan tepat 5 detik
    rf5 = json.loads(json.dumps(rf))
    rf5["rules"][FORBIDDEN]["params"]["stop_after_s"] = 5.0
    assert evaluate([msg(i, [(9, "car", low)]) for i in range(21)], rf5, spf=0.25)[0] == []
    events, _ = evaluate([msg(i, [(9, "car", low)]) for i in range(22)], rf5, spf=0.25)
    assert len(events) == 1, events

    print("self-test ok")
    return 0


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--rules", default="rules.json")
    ap.add_argument("--input", help="JSONL deteksi per frame")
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
