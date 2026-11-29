#!/usr/bin/env python3
"""Preview tiga kamera sekaligus: zona + bbox + event, satu jendela.

Menjalankan YOLO + ByteTrack per kamera di thread masing-masing, mengevaluasi
aturan bergulir seperti `live_rules.py`, lalu menyusun satu kanvas 2x2.

Contoh:
    # klip lokal (default), loop, jalan sampai q
    uv run python scripts/preview.py

    # siaran CCTV live untuk ketiga kamera
    uv run python scripts/preview.py --live

    # uji tanpa jendela (untuk memastikan pipeline jalan)
    uv run python scripts/preview.py --headless --seconds 8 --imgsz 320
"""

from __future__ import annotations

import argparse
import json
import sys
import threading
import time
from collections import deque
from pathlib import Path

import cv2
import numpy as np

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "edge"))

from rules import evaluate  # noqa: E402

CLASSES = {"person": 0, "bicycle": 1, "car": 2, "motorcycle": 3, "bus": 5, "truck": 7}
COLORS = {
    "ALLOWED_STOP_ZONE": (0, 200, 0),
    "NO_STOP_ZONE": (0, 0, 255),
    "IGNORE": (0, 140, 255),
}
DEFAULT_CAMERAS = "JGJ-157,JGJ-167,JGJ-172"
DEFAULT_CLIPS = {
    "JGJ-157": "clips/JGJ-157-day-raw.mp4",
    "JGJ-167": "clips/JGJ-167-draw.mp4",
    "JGJ-172": "clips/JGJ-172-draw.mp4",
}
TILE_W, TILE_H = 640, 360
EVENT_TTL_S = 4.0
EVENT_DEDUP_S = 30.0


def camera_url(camera_id: str) -> str:
    tsv = ROOT / "scripts" / "cctv_cameras.tsv"
    for line in tsv.read_text().splitlines():
        if not line.strip() or line.lstrip().startswith("#"):
            continue
        parts = line.split("\t")
        if len(parts) >= 3 and parts[0] == camera_id:
            return f"https://cctvjss.jogjakota.go.id/atcs/{parts[2]}.stream/playlist.m3u8"
    raise SystemExit(f"kamera {camera_id!r} tidak ada di {tsv}")


def parse_source(raw: str):
    if raw.startswith(("rtsp://", "http://", "https://")):
        return raw, True
    return raw, False


def build_detections(result, width: int, height: int) -> list[dict]:
    boxes = result.boxes
    if boxes is None or len(boxes) == 0:
        return []
    ids = boxes.id
    out = []
    for i, (xyxy, conf, cls) in enumerate(zip(boxes.xyxy, boxes.conf, boxes.cls)):
        x1, y1, x2, y2 = (float(v) for v in xyxy)
        out.append(
            {
                "track_id": int(ids[i]) if ids is not None else -1,
                "cls": result.names[int(cls)],
                "bbox": [
                    round(max(0.0, min(1.0, x1 / width)), 4),
                    round(max(0.0, min(1.0, y1 / height)), 4),
                    round(max(0.0, min(1.0, x2 / width)), 4),
                    round(max(0.0, min(1.0, y2 / height)), 4),
                ],
                "conf": round(float(conf), 3),
            }
        )
    return out


def draw_zones(img, zones):
    h, w = img.shape[:2]
    for zone in zones:
        pts = np.array([[int(x * w), int(y * h)] for x, y in zone["polygon"]], np.int32)
        color = COLORS.get(zone["rule"], (255, 0, 255))
        overlay = img.copy()
        cv2.fillPoly(overlay, [pts], color)
        cv2.addWeighted(overlay, 0.18, img, 0.82, 0, img)
        cv2.polylines(img, [pts], True, color, 2)
        cv2.putText(
            img,
            zone["zone_id"],
            (int(pts[0][0]) + 4, max(18, int(pts[0][1]) + 18)),
            cv2.FONT_HERSHEY_SIMPLEX,
            0.5,
            (0, 0, 0),
            3,
        )
        cv2.putText(
            img,
            zone["zone_id"],
            (int(pts[0][0]) + 4, max(18, int(pts[0][1]) + 18)),
            cv2.FONT_HERSHEY_SIMPLEX,
            0.5,
            (255, 255, 255),
            1,
        )
    return img


class CameraWorker(threading.Thread):
    def __init__(self, camera, source, zones, rules, args, stop):
        super().__init__(daemon=True)
        self.camera = camera
        self.source = source
        self.zones = zones
        self.rules = rules
        self.args = args
        self.stop = stop
        self.latest = None
        self.lock = threading.Lock()
        self.processed = 0
        self.detections = 0
        self.error = ""
        self.started = time.time()
        self.times = deque(maxlen=30)
        self.events = deque(maxlen=6)
        self.seen = {}
        self.event_count = 0

    def fps(self) -> float:
        if len(self.times) < 2:
            return 0.0
        span = self.times[-1] - self.times[0]
        return (len(self.times) - 1) / span if span > 0 else 0.0

    def _remember(self, event):
        key = (
            event["rule"],
            event["kind"],
            round(event["anchor"][0], 1),
            round(event["anchor"][1], 1),
        )
        now = time.time()
        last = self.seen.get(key)
        if last is not None and now - last < EVENT_DEDUP_S:
            return
        self.seen[key] = now
        self.event_count += 1
        self.events.append({**event, "shown_at": now})
        print(
            f"[{self.camera}] {event['rule']}/{event['kind']} "
            f"{event['cls']}#{event['track_id']} {event['duration_s']}s "
            f"zone={event.get('zone_id')}",
            file=sys.stderr,
        )

    def run(self):
        cap = None
        try:
            from ultralytics import YOLO

            model = YOLO(self.args.model)
            source, is_live = parse_source(self.source)
            cap = cv2.VideoCapture(source)
            if not cap.isOpened():
                self.error = f"gagal membuka {self.source}"
                return
            width = int(cap.get(cv2.CAP_PROP_FRAME_WIDTH)) or 0
            height = int(cap.get(cv2.CAP_PROP_FRAME_HEIGHT)) or 0
            src_fps = cap.get(cv2.CAP_PROP_FPS) or 25.0
            if width <= 0 or height <= 0:
                self.error = "resolusi tidak terbaca"
                return

            track_kwargs = dict(
                persist=True,
                tracker="bytetrack.yaml",
                classes=list(CLASSES.values()),
                conf=self.args.conf,
                imgsz=self.args.imgsz,
                verbose=False,
            )
            if self.args.device:
                track_kwargs["device"] = self.args.device
            if self.args.half:
                track_kwargs["half"] = True

            stride = max(self.args.stride, 1)
            buffer = deque(maxlen=max(30, int(40 * src_fps / stride)))
            frame_id = 0
            source_frame = 0
            t_next = time.perf_counter()
            last_eval = 0.0
            started = time.time()

            while not self.stop.is_set():
                grabbed = cap.grab()
                if not grabbed:
                    if is_live:
                        cap.release()
                        time.sleep(1.0)
                        cap = cv2.VideoCapture(source)
                        continue
                    if self.args.no_loop:
                        break
                    cap.set(cv2.CAP_PROP_POS_FRAMES, 0)
                    source_frame = 0
                    t_next = time.perf_counter()
                    continue

                source_frame += 1
                if source_frame % stride:
                    continue

                ok, frame = cap.retrieve()
                if not ok:
                    continue

                if not is_live:
                    t_next += stride / src_fps
                    delay = t_next - time.perf_counter()
                    if delay > 0:
                        time.sleep(delay)
                    else:
                        t_next = time.perf_counter()

                frame_id += 1
                result = model.track(frame, **track_kwargs)[0]
                detections = build_detections(result, width, height)

                buffer.append(
                    {
                        "camera_id": self.camera,
                        "frame_ts": int(time.time() * 1000),
                        "frame_id": frame_id,
                        "model_version": self.args.model,
                        "detections": detections,
                    }
                )

                now = time.time()
                if now - last_eval >= self.args.interval and len(buffer) > 2:
                    last_eval = now
                    events, _ = evaluate(list(buffer), self.rules)
                    for event in events:
                        self._remember(event)

                img = draw_zones(frame.copy(), self.zones)
                for det in detections:
                    x1, y1, x2, y2 = det["bbox"]
                    p1 = (int(x1 * width), int(y1 * height))
                    p2 = (int(x2 * width), int(y2 * height))
                    cv2.rectangle(img, p1, p2, (0, 255, 255), 1)
                    cv2.putText(
                        img,
                        f"{det['cls']}#{det['track_id']} {det['conf']:.2f}",
                        (p1[0], max(14, p1[1] - 4)),
                        cv2.FONT_HERSHEY_SIMPLEX,
                        0.45,
                        (0, 0, 0),
                        3,
                    )
                    cv2.putText(
                        img,
                        f"{det['cls']}#{det['track_id']} {det['conf']:.2f}",
                        (p1[0], max(14, p1[1] - 4)),
                        cv2.FONT_HERSHEY_SIMPLEX,
                        0.45,
                        (0, 255, 255),
                        1,
                    )

                for event in self.events:
                    if now - event["shown_at"] > EVENT_TTL_S:
                        continue
                    ax, ay = event["anchor"]
                    center = (int(ax * width), int(ay * height))
                    cv2.circle(img, center, 14, (0, 0, 255), 2)
                    cv2.putText(
                        img,
                        f"{event['rule']} {event['kind']}",
                        (max(4, center[0] - 90), max(18, center[1] - 20)),
                        cv2.FONT_HERSHEY_SIMPLEX,
                        0.5,
                        (0, 0, 255),
                        2,
                    )

                cv2.putText(
                    img,
                    f"{self.camera}  {self.fps():.1f} fps  "
                    f"det={len(detections)}  evt={self.event_count}",
                    (8, height - 10),
                    cv2.FONT_HERSHEY_SIMPLEX,
                    0.55,
                    (0, 0, 0),
                    3,
                )
                cv2.putText(
                    img,
                    f"{self.camera}  {self.fps():.1f} fps  "
                    f"det={len(detections)}  evt={self.event_count}",
                    (8, height - 10),
                    cv2.FONT_HERSHEY_SIMPLEX,
                    0.55,
                    (255, 255, 255),
                    1,
                )

                with self.lock:
                    self.latest = img
                self.processed += 1
                self.detections += len(detections)
                self.times.append(now)
        except Exception as exc:  # noqa: BLE001 - tampilkan error di tile
            self.error = f"{type(exc).__name__}: {exc}"
            print(f"[{self.camera}] {self.error}", file=sys.stderr)
        finally:
            if cap is not None:
                try:
                    cap.release()
                except Exception:  # noqa: BLE001
                    pass


def status_panel(workers) -> np.ndarray:
    panel = np.zeros((TILE_H, TILE_W, 3), np.uint8)
    lines = [
        ("PREVIEW 3 KAMERA", (255, 255, 255), 0.7),
        ("q / Esc = keluar", (180, 180, 180), 0.5),
        ("", (0, 0, 0), 0.5),
        ("ZONA", (255, 255, 255), 0.55),
        ("ALLOWED_STOP_ZONE", COLORS["ALLOWED_STOP_ZONE"], 0.5),
        ("NO_STOP_ZONE", COLORS["NO_STOP_ZONE"], 0.5),
        ("IGNORE", COLORS["IGNORE"], 0.5),
        ("", (0, 0, 0), 0.5),
        ("STATUS", (255, 255, 255), 0.55),
    ]
    y = 26
    for text, color, scale in lines:
        if text:
            cv2.putText(panel, text, (14, y), cv2.FONT_HERSHEY_SIMPLEX, scale, color, 1)
        y += 22
    for worker in workers:
        text = f"{worker.camera}: {worker.fps():4.1f} fps  det={worker.detections}  evt={worker.event_count}"
        cv2.putText(panel, text, (14, y), cv2.FONT_HERSHEY_SIMPLEX, 0.45, (200, 220, 255), 1)
        y += 20
        if worker.error:
            cv2.putText(panel, worker.error[:60], (14, y), cv2.FONT_HERSHEY_SIMPLEX, 0.42, (0, 80, 255), 1)
            y += 20
    return panel


def compose(workers) -> np.ndarray:
    canvas = np.zeros((TILE_H * 2, TILE_W * 2, 3), np.uint8)
    for i, worker in enumerate(workers[:3]):
        row, col = divmod(i, 2)
        tile = np.zeros((TILE_H, TILE_W, 3), np.uint8)
        with worker.lock:
            frame = worker.latest
        if frame is not None:
            tile = cv2.resize(frame, (TILE_W, TILE_H))
        else:
            cv2.putText(tile, worker.camera, (16, 36), cv2.FONT_HERSHEY_SIMPLEX, 0.8, (120, 120, 120), 2)
            cv2.putText(tile, "menunggu frame...", (16, 68), cv2.FONT_HERSHEY_SIMPLEX, 0.6, (90, 90, 90), 1)
        canvas[row * TILE_H : (row + 1) * TILE_H, col * TILE_W : (col + 1) * TILE_W] = tile
    canvas[TILE_H:, TILE_W:] = status_panel(workers)
    return canvas


def parse_args(argv=None):
    ap = argparse.ArgumentParser(description="Preview 3 kamera: zona + bbox + event")
    ap.add_argument("--cameras", default=DEFAULT_CAMERAS, help="daftar kamera dipisah koma")
    ap.add_argument("--sources", help="override sumber, dipisah koma (urut sama dengan --cameras)")
    ap.add_argument("--live", action="store_true", help="pakai siaran CCTV, bukan klip lokal")
    ap.add_argument("--model", default="yolo11l.pt")
    ap.add_argument("--stride", type=int, default=3)
    ap.add_argument("--imgsz", type=int, default=640)
    ap.add_argument("--conf", type=float, default=0.25)
    ap.add_argument("--interval", type=float, default=1.0, help="detik antar evaluasi aturan")
    ap.add_argument("--rules", default="rules.json")
    ap.add_argument("--device", default=None)
    ap.add_argument("--half", action="store_true")
    ap.add_argument("--no-loop", action="store_true", help="klip berhenti di akhir, bukan diulang")
    ap.add_argument("--headless", action="store_true", help="tanpa jendela, untuk uji cepat")
    ap.add_argument("--seconds", type=float, default=8.0, help="durasi headless")
    return ap.parse_args(argv)


def main(argv=None) -> int:
    args = parse_args(argv)
    cameras = [c.strip() for c in args.cameras.split(",") if c.strip()]
    if args.sources:
        sources = [s.strip() for s in args.sources.split(",")]
        if len(sources) != len(cameras):
            raise SystemExit("--sources harus sama jumlahnya dengan --cameras")
    else:
        sources = [camera_url(c) if args.live else DEFAULT_CLIPS.get(c, camera_url(c)) for c in cameras]

    rules = json.loads((ROOT / args.rules).read_text(encoding="utf-8"))
    stop = threading.Event()
    workers = []
    for camera, source in zip(cameras, sources):
        zones = rules.get("cameras", {}).get(camera, {}).get("zones", [])
        worker = CameraWorker(camera, source, zones, rules, args, stop)
        workers.append(worker)
        print(f"[{camera}] {source} ({len(zones)} zona)")

    for worker in workers:
        worker.start()

    if args.headless:
        time.sleep(args.seconds)
        stop.set()
        for worker in workers:
            worker.join(timeout=5)
        print("\nhasil:")
        for worker in workers:
            print(f"  {worker.camera}: {worker.processed} frame, {worker.detections} deteksi, "
                  f"{worker.event_count} event {worker.error or ''}")
        return 0

    try:
        cv2.namedWindow("preview", cv2.WINDOW_NORMAL)
        while not stop.is_set():
            cv2.imshow("preview", compose(workers))
            key = cv2.waitKey(1) & 0xFF
            if key in (27, ord("q")):
                stop.set()
    except cv2.error as exc:
        raise SystemExit(f"jendela OpenCV gagal ({exc}); coba --headless") from exc
    finally:
        stop.set()
        for worker in workers:
            worker.join(timeout=5)
        cv2.destroyAllWindows()

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
