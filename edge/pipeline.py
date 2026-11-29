#!/usr/bin/env python3
"""Edge pipeline: CCTV/klip -> YOLO + ByteTrack -> aturan -> Avro -> Kafka.

Menggantikan `scripts/live_rules.py`: loop deteksi sama, tetapi keluaran
diserialisasi sebagai Avro dan dikirim ke dua topik:

    traffic.violation.v1     satu pesan per event pelanggaran
    traffic.vehicle_seen.v1  satu pesan per kendaraan unik (track >= 1 detik)

Contoh:
    # kirim ke Kafka lokal
    uv run python edge/pipeline.py --source clips/JGJ-157-day-raw.mp4 \
        --camera JGJ-157 --duration 60

    # tanpa Kafka: tulis JSONL yang bentuknya sama dengan record Avro
    uv run python edge/pipeline.py --source clips/JGJ-157-day-raw.mp4 \
        --camera JGJ-157 --dry-run --out runs/157-events.jsonl \
        --counts-out runs/157.counts.jsonl

    # laptop edge, broker di laptop data
    KAFKA_BOOTSTRAP_SERVERS=192.168.1.20:9092 uv run python edge/pipeline.py \
        --camera JGJ-157
"""

from __future__ import annotations

import argparse
import io
import json
import signal
import sys
import time
from collections import Counter, deque
from pathlib import Path

import cv2

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "edge"))

from rules import evaluate  # noqa: E402

CLASSES = {"person": 0, "bicycle": 1, "car": 2, "motorcycle": 3, "bus": 5, "truck": 7}
COLORS = {
    "ALLOWED_STOP_ZONE": (0, 255, 0),
    "NO_STOP_ZONE": (0, 0, 255),
    "IGNORE": (0, 140, 255),
}
SCHEMA_VERSION = 1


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
    import numpy as np

    h, w = img.shape[:2]
    for zone in rules.get("cameras", {}).get(camera, {}).get("zones", []):
        pts = np.array([[int(x * w), int(y * h)] for x, y in zone["polygon"]], np.int32)
        color = COLORS.get(zone["rule"], (255, 0, 255))
        overlay = img.copy()
        cv2.fillPoly(overlay, [pts], color)
        cv2.addWeighted(overlay, 0.18, img, 0.82, 0, img)
        cv2.polylines(img, [pts], True, color, 2)
        cv2.putText(
            img,
            f"{zone['zone_id']} {zone['rule'][:7]}",
            (int(pts[0][0]), max(18, int(pts[0][1]) - 6)),
            cv2.FONT_HERSHEY_SIMPLEX,
            0.6,
            color,
            2,
        )
    return img


def violation_record(event: dict, session_id: int) -> dict:
    ax, ay = event.get("anchor") or (0.0, 0.0)
    return {
        "schema_version": SCHEMA_VERSION,
        "event_id": event["event_id"],
        "session_id": session_id,
        "camera_id": event["camera_id"],
        "zone_id": event.get("zone_id") or "",
        "rule": event["rule"],
        "kind": event["kind"],
        "vehicle_class": event["cls"],
        "track_id": int(event["track_id"]),
        "event_ts": int(event["ts"]),
        "started_ts": int(event["started_ts"]),
        "duration_s": float(event["duration_s"]),
        "inside_ratio": float(event["inside_ratio"]),
        "flow_ratio": float(event["flow_ratio"]),
        "anchor_x": float(ax),
        "anchor_y": float(ay),
        "label": event.get("label", "indikasi"),
    }


def vehicle_record(
    camera: str, session_id: int, track_id: int, st: dict, model: str
) -> dict:
    return {
        "schema_version": SCHEMA_VERSION,
        "event_id": f"{session_id}/{camera}/{track_id}",
        "session_id": session_id,
        "camera_id": camera,
        "track_id": int(track_id),
        "vehicle_class": st["cls"],
        "first_seen_ts": int(st["first_ts"]),
        "last_seen_ts": int(st["last_ts"]),
        "frames": int(st["frames"]),
        "conf_max": float(round(st["conf_max"], 3)),
        "anchor_x": float(st["ax"]),
        "anchor_y": float(st["ay"]),
        "model_version": model,
    }


def parse_args(argv=None):
    ap = argparse.ArgumentParser(description="Edge CCTV -> aturan -> Avro -> Kafka")
    ap.add_argument("--camera", default="JGJ-157", help="ID kamera (juga key Kafka)")
    ap.add_argument("--source", help="override: file/RTSP/HLS; default stream kamera")
    ap.add_argument("--model", default="yolo11l.pt")
    ap.add_argument("--rules", default="rules.json")
    ap.add_argument("--schema-dir", default="schema")
    ap.add_argument("--stride", type=int, default=3)
    ap.add_argument("--imgsz", type=int, default=640)
    ap.add_argument("--conf", type=float, default=0.25)
    ap.add_argument("--duration", type=float, default=0, help="detik; 0 = terus")
    ap.add_argument("--buffer", type=float, default=40)
    ap.add_argument("--interval", type=float, default=1.0)
    ap.add_argument("--bootstrap-servers", default=None,
                    help="default env KAFKA_BOOTSTRAP_SERVERS atau localhost:9092")
    ap.add_argument("--topic-violation", default="traffic.violation.v1")
    ap.add_argument("--topic-vehicle", default="traffic.vehicle_seen.v1")
    ap.add_argument("--dry-run", action="store_true", help="tanpa Kafka, tulis JSONL")
    ap.add_argument("--out", default="-", help="JSONL event (dry-run; - = stdout)")
    ap.add_argument("--counts-out", help="JSONL vehicle_seen (opsional)")
    ap.add_argument("--show", action="store_true")
    ap.add_argument("--record", help="simpan video anotasi ke file ini")
    ap.add_argument("--device", default=None)
    ap.add_argument("--half", action="store_true")
    return ap.parse_args(argv)


def main(argv=None) -> int:
    args = parse_args(argv)
    rules = json.loads((ROOT / args.rules).read_text(encoding="utf-8"))
    source = args.source or camera_url(args.camera)
    live = source.startswith(("http://", "https://", "rtsp://"))
    bootstrap = args.bootstrap_servers or "localhost:9092"

    producer = None
    violation_schema = vehicle_schema = None
    if not args.dry_run:
        from confluent_kafka import Producer
        from fastavro import schemaless_writer

        schema_dir = ROOT / args.schema_dir
        violation_schema = json.loads((schema_dir / "violation.avsc").read_text())
        vehicle_schema = json.loads((schema_dir / "vehicle_seen.avsc").read_text())
        producer = Producer(
            {
                "bootstrap.servers": bootstrap,
                "enable.idempotence": True,
                "acks": "all",
                "compression.type": "zstd",
                "linger.ms": 20,
                "message.timeout.ms": 10000,
            }
        )

        def encode(schema, record) -> bytes:
            buf = io.BytesIO()
            schemaless_writer(buf, schema, record)
            return buf.getvalue()
    else:
        encode = None

    delivery = {"ok": 0, "failed": 0}

    def on_delivery(err, _msg):
        if err is not None:
            delivery["failed"] += 1
            print(f"kafka gagal: {err}", file=sys.stderr)
        else:
            delivery["ok"] += 1

    from ultralytics import YOLO

    model = YOLO(args.model)
    cap = cv2.VideoCapture(source)
    if not cap.isOpened():
        raise SystemExit(f"tidak bisa membuka {source}")

    writer = None
    buffer: deque = deque()
    # shortcut: `seen` hanya tumbuh; run > sehari perlu TTL.
    seen: set = set()
    frames = 0
    processed = 0
    events_total = 0
    last_eval = 0.0
    started = time.time()
    started_ms = int(started * 1000)
    session_id = started_ms
    min_lifetime_ms = int(
        rules.get("defaults", {}).get("min_track_lifetime_s", 1.0) * 1000
    )
    tracks: dict[int, dict] = {}
    emitted: set[int] = set()
    counts_total = 0
    counts_by_class: Counter = Counter()
    stop = {"flag": False}

    def on_signal(_signum, _frame):
        stop["flag"] = True

    signal.signal(signal.SIGINT, on_signal)
    signal.signal(signal.SIGTERM, on_signal)

    out = sys.stdout
    if args.dry_run and args.out != "-":
        out = Path(args.out).open("w", encoding="utf-8")
    counts_file = None
    if args.counts_out:
        p = Path(args.counts_out)
        p.parent.mkdir(parents=True, exist_ok=True)
        counts_file = p.open("w", encoding="utf-8")

    def send_event(event: dict) -> None:
        record = violation_record(event, session_id)
        if producer is None:
            out.write(json.dumps(record, separators=(",", ":")) + "\n")
            out.flush()
        else:
            producer.produce(
                args.topic_violation,
                key=args.camera.encode(),
                value=encode(violation_schema, record),
                on_delivery=on_delivery,
            )

    def send_vehicle(track_id: int, st: dict) -> None:
        record = vehicle_record(args.camera, session_id, track_id, st, args.model)
        if counts_file is not None:
            counts_file.write(json.dumps(record, separators=(",", ":")) + "\n")
            counts_file.flush()
        if producer is not None:
            producer.produce(
                args.topic_vehicle,
                key=args.camera.encode(),
                value=encode(vehicle_schema, record),
                on_delivery=on_delivery,
            )

    try:
        while not stop["flag"]:
            if args.duration and time.time() - started > args.duration:
                break
            ok, frame = cap.read()
            if not ok and not live:
                break
            if not ok:
                cap.release()
                time.sleep(1.0)
                cap = cv2.VideoCapture(source)
                if not cap.isOpened():
                    print("stream terputus", file=sys.stderr)
                    break
                continue

            frames += 1
            if not live:
                delay = cap.get(cv2.CAP_PROP_POS_MSEC) / 1000 - (time.time() - started)
                if delay > 0:
                    time.sleep(min(delay, 0.5))
            if frames % args.stride:
                continue
            processed += 1

            track_kwargs = dict(
                persist=True,
                tracker="bytetrack.yaml",
                classes=list(CLASSES.values()),
                conf=args.conf,
                imgsz=args.imgsz,
                verbose=False,
            )
            if args.device:
                track_kwargs["device"] = args.device
            if args.half:
                track_kwargs["half"] = True
            result = model.track(frame, **track_kwargs)[0]

            h, w = frame.shape[:2]
            detections = []
            boxes = result.boxes
            if boxes is not None and len(boxes):
                ids = boxes.id.int().tolist() if boxes.id is not None else [-1] * len(boxes)
                for xyxy, conf, cls, tid in zip(
                    boxes.xyxy.tolist(), boxes.conf.tolist(), boxes.cls.tolist(), ids
                ):
                    x1, y1, x2, y2 = xyxy
                    detections.append(
                        {
                            "track_id": int(tid),
                            "cls": list(CLASSES)[list(CLASSES.values()).index(int(cls))],
                            "bbox": [
                                round(x1 / w, 4),
                                round(y1 / h, 4),
                                round(x2 / w, 4),
                                round(y2 / h, 4),
                            ],
                            "conf": round(float(conf), 3),
                        }
                    )

            msg = {
                "camera_id": args.camera,
                "frame_ts": int(time.time() * 1000)
                if live
                else started_ms + int(cap.get(cv2.CAP_PROP_POS_MSEC)),
                "frame_id": processed,
                "model_version": args.model,
                "detections": detections,
            }
            buffer.append(msg)
            horizon = int(args.buffer * 25 / args.stride)
            while len(buffer) > horizon:
                buffer.popleft()

            ts = msg["frame_ts"]
            for det in detections:
                tid = det["track_id"]
                if tid < 0:
                    continue
                ax = round((det["bbox"][0] + det["bbox"][2]) / 2, 4)
                ay = det["bbox"][3]
                st = tracks.get(tid)
                if st is None:
                    st = tracks[tid] = {
                        "cls": det["cls"],
                        "first_ts": ts,
                        "last_ts": ts,
                        "frames": 0,
                        "conf_max": det["conf"],
                        "ax": ax,
                        "ay": ay,
                    }
                st["last_ts"] = max(st["last_ts"], ts)
                st["frames"] += 1
                st["conf_max"] = max(st["conf_max"], det["conf"])
                st["ax"], st["ay"] = ax, ay
                if tid not in emitted and st["last_ts"] - st["first_ts"] >= min_lifetime_ms:
                    emitted.add(tid)
                    counts_total += 1
                    counts_by_class[st["cls"]] += 1
                    send_vehicle(tid, st)

            now = time.time()
            if now - last_eval >= args.interval and len(buffer) > 2:
                last_eval = now
                events, _ = evaluate(list(buffer), rules)
                for event in events:
                    key = (
                        event["camera_id"],
                        event["rule"],
                        event["kind"],
                        round(event["anchor"][0], 1),
                        round(event["anchor"][1], 1),
                    )
                    if key in seen:
                        continue
                    seen.add(key)
                    events_total += 1
                    send_event(event)
                    print(
                        f"[{event['kind']:8}] {event['rule'][:7]} {event['cls']:10} "
                        f"id={event['track_id']} {event['duration_s']}s "
                        f"zone={event.get('zone_id')}",
                        file=sys.stderr,
                    )

            if args.show or args.record:
                img = (
                    draw_zones(frame.copy(), rules, args.camera)
                    if rules.get("cameras", {}).get(args.camera, {}).get("zones")
                    else frame.copy()
                )
                if boxes is not None and len(boxes):
                    for xyxy in boxes.xyxy.tolist():
                        x1, y1, x2, y2 = [int(v) for v in xyxy]
                        cv2.rectangle(img, (x1, y1), (x2, y2), (255, 200, 0), 1)
                if args.record:
                    if writer is None:
                        writer = cv2.VideoWriter(
                            args.record,
                            cv2.VideoWriter_fourcc(*"mp4v"),
                            8,
                            (w, h),
                        )
                    writer.write(img)
                if args.show:
                    cv2.imshow(f"{args.camera} - q untuk keluar", img)
                    if cv2.waitKey(1) & 0xFF == ord("q"):
                        break

            if producer is not None:
                producer.poll(0)
    finally:
        cap.release()
        if writer is not None:
            writer.release()
        if args.show:
            cv2.destroyAllWindows()
        if out is not sys.stdout:
            out.close()
        if counts_file is not None:
            counts_file.close()
        if producer is not None:
            remaining = producer.flush(10)
            if remaining:
                print(f"{remaining} pesan belum terkirim saat flush", file=sys.stderr)
        dropped_short = sum(
            1
            for tid, st in tracks.items()
            if tid not in emitted and st["last_ts"] - st["first_ts"] < min_lifetime_ms
        )
        elapsed = max(time.time() - started, 1e-6)
        print(
            json.dumps(
                {
                    "camera_id": args.camera,
                    "session_id": session_id,
                    "mode": "dry-run" if args.dry_run else f"kafka {bootstrap}",
                    "frames_read": frames,
                    "frames_processed": processed,
                    "process_fps": round(processed / elapsed, 2),
                    "events": events_total,
                    "vehicle_seen": counts_total,
                    "vehicle_seen_by_class": dict(sorted(counts_by_class.items())),
                    "tracks_seen": len(tracks),
                    "tracks_dropped_short": dropped_short,
                    "kafka_delivered": delivery["ok"],
                    "kafka_failed": delivery["failed"],
                },
                indent=2,
            ),
            file=sys.stderr,
        )

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
