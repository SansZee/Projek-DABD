#!/usr/bin/env python3
"""CCTV live -> YOLO + ByteTrack -> aturan zona -> event JSONL.

Mengambil stream HLS CCTV Jogja (atau file/RTSP), menjalankan deteksi per beberapa
frame, lalu menilai aturan di `rules.json` secara bergulir: tiap detik, jendela
frame terakhir dievaluasi ulang dan hanya event baru yang dicetak.

Contoh:
    # kamera dari scripts/cctv_cameras.tsv, jalan terus sampai Ctrl+C
    uv run python scripts/live_rules.py --camera JGJ-157

    # klip lokal, 30 detik, tampilkan jendela
    uv run python scripts/live_rules.py --source clips/JGJ-157-day-raw.mp4 \
        --camera JGJ-157 --duration 30 --show

    # rekam hasil anotasi
    uv run python scripts/live_rules.py --camera JGJ-172 --record runs/live-172.mp4
"""

from __future__ import annotations

import argparse
import json
import signal
import sys
import time
from collections import deque
from pathlib import Path

import cv2

ROOT = Path(__file__).resolve().parent.parent
CLASSES = {"person": 0, "bicycle": 1, "car": 2, "motorcycle": 3, "bus": 5, "truck": 7}
COLORS = {"ALLOWED_STOP_ZONE": (0, 255, 0), "NO_STOP_ZONE": (0, 0, 255), "IGNORE": (0, 140, 255)}


def camera_url(camera_id: str) -> str:
    tsv = ROOT / "scripts" / "cctv_cameras.tsv"
    for line in tsv.read_text().splitlines():
        if not line.strip() or line.lstrip().startswith("#"):
            continue
        parts = line.split("\t")
        if len(parts) >= 3 and parts[0] == camera_id:
            return f"https://cctvjss.jogjakota.go.id/atcs/{parts[2]}.stream/playlist.m3u8"
    raise SystemExit(f"kamera {camera_id!r} tidak ada di {tsv}")


def draw_zones(img, rules: dict, camera: str):
    h, w = img.shape[:2]
    for zone in rules.get("cameras", {}).get(camera, {}).get("zones", []):
        pts = [[int(x * w), int(y * h)] for x, y in zone["polygon"]]
        color = COLORS.get(zone["rule"], (255, 0, 255))
        overlay = img.copy()
        cv2.fillPoly(overlay, [__import__("numpy").array(pts)], color)
        cv2.addWeighted(overlay, 0.18, img, 0.82, 0, img)
        cv2.polylines(img, [__import__("numpy").array(pts)], True, color, 2)
        cv2.putText(img, f"{zone['zone_id']} {zone['rule'][:7]}", (pts[0][0], max(18, pts[0][1] - 6)),
                    cv2.FONT_HERSHEY_SIMPLEX, 0.6, color, 2)
    return img


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--camera", default="JGJ-157", help="ID kamera (dipakai juga di event)")
    ap.add_argument("--source", help="override: file/RTSP/HLS; default stream kamera")
    ap.add_argument("--model", default="yolo11l.pt")
    ap.add_argument("--rules", default="rules.json")
    ap.add_argument("--stride", type=int, default=3, help="proses tiap N frame")
    ap.add_argument("--imgsz", type=int, default=640)
    ap.add_argument("--conf", type=float, default=0.25)
    ap.add_argument("--duration", type=float, default=0, help="detik; 0 = terus")
    ap.add_argument("--buffer", type=float, default=40, help="detik frame yang disimpan untuk evaluasi")
    ap.add_argument("--interval", type=float, default=1.0, help="detik antar evaluasi")
    ap.add_argument("--out", default="-", help="JSONL event (- = stdout)")
    ap.add_argument("--show", action="store_true")
    ap.add_argument("--record", help="simpan video anotasi ke file ini")
    args = ap.parse_args()

    sys.path.insert(0, str(ROOT / "edge"))
    from rules import evaluate  # noqa: E402

    rules = json.loads(Path(args.rules).read_text(encoding="utf-8"))
    source = args.source or camera_url(args.camera)
    live = source.startswith(("http://", "https://", "rtsp://"))
    from ultralytics import YOLO

    model = YOLO(args.model)
    cap = cv2.VideoCapture(source)
    if not cap.isOpened():
        raise SystemExit(f"tidak bisa membuka {source}")

    writer = None
    buffer: deque = deque()
    seen: set = set()
    frames = 0
    processed = 0
    events_total = 0
    last_eval = 0.0
    started = time.time()
    stop = {"flag": False}

    def on_signal(_signum, _frame):
        stop["flag"] = True

    signal.signal(signal.SIGINT, on_signal)
    signal.signal(signal.SIGTERM, on_signal)

    out = sys.stdout if args.out == "-" else open(args.out, "w", encoding="utf-8")
    try:
        while not stop["flag"]:
            if args.duration and time.time() - started > args.duration:
                break
            ok, frame = cap.read()
            if not ok and not live:
                break  # file sudah habis
            if not ok:
                # stream HLS putus: coba buka ulang sekali
                cap.release()
                time.sleep(1.0)
                cap = cv2.VideoCapture(source)
                if not cap.isOpened():
                    print("stream terputus", file=sys.stderr)
                    break
                continue

            frames += 1
            if not live:
                # ikuti waktu sumber, kalau tidak klip 90 detik habis dalam 1 detik
                delay = cap.get(cv2.CAP_PROP_POS_MSEC) / 1000 - (time.time() - started)
                if delay > 0:
                    time.sleep(min(delay, 0.5))
            if frames % args.stride:
                continue
            processed += 1

            result = model.track(
                frame, persist=True, tracker="bytetrack.yaml",
                classes=list(CLASSES.values()), conf=args.conf, imgsz=args.imgsz, verbose=False,
            )[0]

            h, w = frame.shape[:2]
            detections = []
            boxes = result.boxes
            if boxes is not None and len(boxes):
                ids = boxes.id.int().tolist() if boxes.id is not None else [-1] * len(boxes)
                for xyxy, conf, cls, tid in zip(boxes.xyxy.tolist(), boxes.conf.tolist(),
                                                boxes.cls.tolist(), ids):
                    x1, y1, x2, y2 = xyxy
                    detections.append({
                        "track_id": int(tid),
                        "cls": list(CLASSES)[list(CLASSES.values()).index(int(cls))],
                        "bbox": [round(x1 / w, 4), round(y1 / h, 4), round(x2 / w, 4), round(y2 / h, 4)],
                        "conf": round(float(conf), 3),
                    })

            msg = {
                "camera_id": args.camera,
                # live: jam dinding; file: waktu sumber (POS_MSEC) supaya durasi benar
                "frame_ts": int(time.time() * 1000) if live else int(cap.get(cv2.CAP_PROP_POS_MSEC)),
                "frame_id": processed,
                "model_version": args.model,
                "detections": detections,
            }
            buffer.append(msg)
            horizon = int(args.buffer * 25 / args.stride)
            while len(buffer) > horizon:
                buffer.popleft()

            now = time.time()
            if now - last_eval >= args.interval and len(buffer) > 2:
                last_eval = now
                events, _ = evaluate(list(buffer), rules)
                for event in events:
                    # tracker sering memberi ID baru untuk objek yang sama (track pecah),
                    # jadi dedupe pakai posisi kasar 10% frame, bukan track_id.
                    key = (event["camera_id"], event["rule"], event["kind"],
                           round(event["anchor"][0], 1), round(event["anchor"][1], 1))
                    if key in seen:
                        continue
                    seen.add(key)
                    events_total += 1
                    out.write(json.dumps(event, separators=(",", ":")) + "\n")
                    out.flush()
                    print(f"[{event['kind']:8}] {event['rule'][:7]} {event['cls']:10} "
                          f"id={event['track_id']} {event['duration_s']}s", file=sys.stderr)

            if args.show or args.record:
                img = draw_zones(frame.copy(), rules, args.camera) if rules.get("cameras", {}).get(args.camera, {}).get("zones") else frame.copy()
                if boxes is not None and len(boxes):
                    for xyxy in boxes.xyxy.tolist():
                        x1, y1, x2, y2 = [int(v) for v in xyxy]
                        cv2.rectangle(img, (x1, y1), (x2, y2), (255, 200, 0), 1)
                if args.record:
                    if writer is None:
                        writer = cv2.VideoWriter(args.record, cv2.VideoWriter_fourcc(*"mp4v"), 8, (w, h))
                    writer.write(img)
                if args.show:
                    cv2.imshow(f"{args.camera} - q untuk keluar", img)
                    if cv2.waitKey(1) & 0xFF == ord("q"):
                        break
    finally:
        cap.release()
        if writer is not None:
            writer.release()
        if args.show:
            cv2.destroyAllWindows()
        if out is not sys.stdout:
            out.close()
        elapsed = max(time.time() - started, 1e-6)
        print(json.dumps({
            "camera_id": args.camera,
            "frames_read": frames,
            "frames_processed": processed,
            "process_fps": round(processed / elapsed, 2),
            "events": events_total,
        }, indent=2), file=sys.stderr)

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
