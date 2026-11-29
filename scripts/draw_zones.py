#!/usr/bin/env python3
"""Gambar zona (poligon atau kotak) di atas frame kamera, simpan ke rules.json (versi 2).

Untuk `ALLOWED_STOP_ZONE`, yang digambar adalah area **boleh berhenti** (jalur antre);
berhenti di luar area itu yang jadi indikasi pelanggaran. `NO_STOP_ZONE` menandai area
terlarang (zebra, garis stop, kotak hijau) dan diuji pakai titik tumpu, bukan luas bbox.
`IGNORE` menutup area yang tidak pernah dinilai (parkiran, trotoar, bahu jalan).

Aturan (`rules`) berlaku global untuk semua kamera; yang per kamera hanya geometri
zona. Kamera tanpa zona untuk suatu aturan tidak akan memicunya.

Alat ini juga bisa menggambar `WRONG_WAY` (poligon + panah arah), tetapi evaluator
`edge/rules.py` belum mengimplementasikannya; yang aktif `ALLOWED_STOP_ZONE`,
`NO_STOP_ZONE`, dan `IGNORE`.

Mode poligon: klik kiri menambah titik, `u` membatalkan titik terakhir, Enter/klik
kanan menutup poligon, `r` mengulang, `q`/Esc membatalkan. Mode `--rect`: cukup klik
dua sudut berlawanan. Koordinat disimpan ternormalisasi 0-1.

Contoh:
    # zona antre JGJ-157 dari klip lokal, ambil frame detik ke-10
    uv run python scripts/draw_zones.py --camera JGJ-157 --rule ALLOWED_STOP_ZONE \\
        --zone-id Z-QUEUE --source clips/JGJ-157-day-raw.mp4 --at 10

    # area parkir toko yang diabaikan
    uv run python scripts/draw_zones.py --camera JGJ-157 --rule IGNORE --zone-id Z-TOKO

    # kotak terlarang (zebra/garis stop), cukup dua sudut berlawanan
    uv run python scripts/draw_zones.py --camera JGJ-172 --rule NO_STOP_ZONE \\
        --zone-id Z-ZEBRA --source clips/JGJ-172-draw.mp4 --at 5 --rect

    # frame langsung dari stream CCTV (butuh jaringan, ±5-10 dtk)
    uv run python scripts/draw_zones.py --camera JGJ-167 --rule ALLOWED_STOP_ZONE --zone-id Z-QUEUE

    # periksa rules.json yang diedit manual
    uv run python scripts/draw_zones.py --check rules.json

    # cek logika tanpa membuka jendela
    uv run python scripts/draw_zones.py --self-test
"""

from __future__ import annotations

import argparse
import contextlib
import io
import json
import math
import os
import sys
import tempfile
import time
from pathlib import Path

import cv2
import numpy as np

ROOT = Path(__file__).resolve().parent.parent
IMAGE_SUFFIXES = {".jpg", ".jpeg", ".png", ".bmp"}
BASE_DOC = {
    "version": 2,
    "note": (
        "Aturan berlaku untuk semua kamera. Yang per kamera hanya geometri zona; "
        "kamera tanpa zona untuk suatu aturan tidak akan memicunya. Polygon dinormalisasi 0-1."
    ),
    "rule_version": 1,
    "defaults": {"cooldown_s": 5, "min_track_lifetime_s": 1.0, "dedup_window_s": 5},
    "rules": {
        "ALLOWED_STOP_ZONE": {
            "params": {
                "stop_after_s": 5,
                "parked_after_s": 120,
                # Pejalan kaki dan sepeda berhak di zebra; bus sering berhenti di halte.
                "exclude_classes": ["person", "bicycle", "bus"],
                "window_s": 3.0,
                "move_eps": 0.01,
                "grace_s": 1.0,
                # Bbox dianggap "di dalam" kalau minimal separuh luasnya masuk poligon.
                "min_inside_ratio": 0.5,
                # Syarat arus: minimal 2 kendaraan lain bergerak dalam radius 0,25 frame,
                # pada minimal 30% frame selama episode. Ini yang mematikan FP antrean merah.
                "neighbor_radius": 0.25,
                "min_moving_neighbors": 2,
                "flow_ratio": 0.3,
            }
        },
        "NO_STOP_ZONE": {
            "params": {
                # Berhenti di zebra/garis stop/kotak hijau. Diuji pakai titik tumpu;
                # baru dianggap berhenti setelah diam lebih dari 5 detik.
                "stop_after_s": 5,
                "exclude_classes": ["person", "bicycle", "bus"],
                "window_s": 2.0,
                "move_eps": 0.01,
                "grace_s": 1.0,
            }
        },
        "WRONG_WAY": {
            "params": {
                "max_cos": -0.5,
                "min_displacement_ratio": 0.05,
                "min_duration_s": 1.5,
            }
        },
        # Area yang diabaikan: parkiran, trotoar, pedagang. Bukan aturan, hanya topeng.
        "IGNORE": {"params": {}},
    },
    "cameras": {},
}


def camera_url(camera_id: str) -> str:
    # Dibaca langsung dari TSV agar tidak perlu memuat torch.
    tsv = ROOT / "scripts" / "cctv_cameras.tsv"
    for line in tsv.read_text().splitlines():
        if not line.strip() or line.lstrip().startswith("#"):
            continue
        parts = line.split("\t")
        if len(parts) >= 3 and parts[0] == camera_id:
            return f"https://cctvjss.jogjakota.go.id/atcs/{parts[2]}.stream/playlist.m3u8"
    raise SystemExit(f"kamera {camera_id!r} tidak ada di {tsv}")


def grab_frame(source: str, at_s: float, timeout_s: float = 25.0):
    """Ambil satu frame dari gambar, file video (pada detik at_s), atau stream."""
    if Path(source).suffix.lower() in IMAGE_SUFFIXES:
        frame = cv2.imread(source)
        if frame is None:
            raise SystemExit(f"tidak bisa membaca gambar {source}")
        return frame

    cap = cv2.VideoCapture(source)
    if not cap.isOpened():
        raise SystemExit(f"tidak bisa membuka {source}")
    if at_s > 0 and not source.startswith(("http://", "https://", "rtsp://")):
        cap.set(cv2.CAP_PROP_POS_MSEC, at_s * 1000)
    deadline = time.time() + timeout_s
    frame = None
    while time.time() < deadline:
        ok, candidate = cap.read()
        if ok and candidate is not None:
            frame = candidate
            break
        time.sleep(0.1)
    cap.release()
    if frame is None:
        raise SystemExit(f"tidak ada frame terbaca dari {source} ({timeout_s:.0f} dtk)")
    return frame


def normalize(points, width: int, height: int):
    return [
        [round(min(max(x / width, 0.0), 1.0), 4), round(min(max(y / height, 0.0), 1.0), 4)]
        for x, y in points
    ]


def parse_points(text: str):
    """'640,300;900,300' -> [(640.0, 300.0), (900.0, 300.0)] (piksel)."""
    points = []
    for chunk in text.split(";"):
        chunk = chunk.strip()
        if chunk:
            x, y = chunk.split(",")
            points.append((float(x), float(y)))
    return points


def rect_points(a, b):
    """Dua sudut berlawanan -> empat titik poligon (kotak sejajar sumbu)."""
    x1, x2 = sorted((a[0], b[0]))
    y1, y2 = sorted((a[1], b[1]))
    return [(x1, y1), (x2, y1), (x2, y2), (x1, y2)]


def unit_vector(tail, head, width: int, height: int):
    """Vektor satuan dari dua klik; dihitung di ruang ternormalisasi karena x/y beda skala."""
    dx = (head[0] - tail[0]) / width
    dy = (head[1] - tail[1]) / height
    length = math.hypot(dx, dy)
    if length < 1e-6:
        raise SystemExit("panah terlalu pendek; klik dua titik yang berjauhan")
    return [round(dx / length, 4), round(dy / length, 4)]


def load_doc(path: Path) -> dict:
    if not path.exists():
        return json.loads(json.dumps(BASE_DOC))
    return json.loads(path.read_text(encoding="utf-8"))


def save_doc(doc: dict, path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(path.name + ".tmp")
    tmp.write_text(json.dumps(doc, indent=2) + "\n", encoding="utf-8")
    os.replace(tmp, path)


def merge_zone(doc: dict, camera: str, size, zone: dict) -> str:
    """Tambahkan zona ke kamera; zone_id yang sama menimpa, bukan menduplikasi."""
    cam = doc.setdefault("cameras", {}).setdefault(camera, {})
    cam["frame"] = {"width": size[0], "height": size[1]}
    zones = cam.setdefault("zones", [])
    for i, existing in enumerate(zones):
        if existing.get("zone_id") == zone["zone_id"]:
            zones[i] = zone
            return "diganti"
    zones.append(zone)
    return "ditambah"


def validate_doc(doc: dict) -> list[str]:
    """Aturan harus dikenal, zona harus punya geometri sah, arah wajib untuk WRONG_WAY."""
    errors: list[str] = []
    rules = doc.get("rules", {})
    if not rules:
        errors.append("katalog `rules` kosong")
    for camera, cam in doc.get("cameras", {}).items():
        zones = cam.get("zones", [])
        if zones and "frame" not in cam:
            errors.append(f"{camera}: ada zona tapi `frame` tidak diset")
        seen: set[str] = set()
        for zone in zones:
            zone_id = zone.get("zone_id", "?")
            where = f"{camera}/{zone_id}"
            if zone_id in seen:
                errors.append(f"{where}: zone_id duplikat")
            seen.add(zone_id)
            rule = zone.get("rule")
            if rule not in rules:
                errors.append(f"{where}: rule {rule!r} tidak ada di katalog")
            else:
                known = rules[rule].get("params", {})
                unknown = set(zone.get("params", {})) - set(known)
                if unknown:
                    errors.append(f"{where}: parameter tidak dikenal {sorted(unknown)}")
            if rule == "WRONG_WAY":
                vector = zone.get("allowed_vector")
                if not (isinstance(vector, list) and len(vector) == 2):
                    errors.append(f"{where}: WRONG_WAY butuh allowed_vector [x, y]")
                elif math.hypot(*vector) < 1e-6:
                    errors.append(f"{where}: allowed_vector tidak boleh [0, 0]")
            polygon = zone.get("polygon", [])
            if len(polygon) < 3:
                errors.append(f"{where}: poligon butuh minimal 3 titik")
            for point in polygon:
                if len(point) != 2 or not all(0.0 <= v <= 1.0 for v in point):
                    errors.append(f"{where}: titik {point} di luar 0-1")
    return errors


def annotate(
    frame,
    points,
    hint: str,
    arrow=(),
    phase: str = "polygon",
    rect: bool = False,
    cursor=None,
):
    img = frame.copy()
    if rect and len(points) == 2:
        x1, y1 = (int(v) for v in points[0])
        x2, y2 = (int(v) for v in points[1])
        overlay = img.copy()
        cv2.rectangle(overlay, (x1, y1), (x2, y2), (0, 255, 255), -1)
        cv2.addWeighted(overlay, 0.25, img, 0.75, 0, img)
        cv2.rectangle(img, (x1, y1), (x2, y2), (0, 255, 255), 2)
    else:
        if len(points) >= 3:
            overlay = img.copy()
            cv2.fillPoly(overlay, [np.array(points, dtype=np.int32)], (0, 255, 255))
            cv2.addWeighted(overlay, 0.25, img, 0.75, 0, img)
        if len(points) > 1:
            cv2.polylines(
                img,
                [np.array(points, dtype=np.int32)],
                phase != "polygon",
                (0, 255, 255),
                2,
            )
        if phase == "polygon" and points and cursor is not None:
            # garis bantu dari sudut terakhir ke kursor
            cv2.line(img, points[-1], cursor, (0, 255, 255), 1)
    for i, p in enumerate(points):
        cv2.circle(img, p, 5, (0, 255, 255), -1)
        cv2.putText(
            img,
            str(i + 1),
            (p[0] + 7, max(14, p[1] - 7)),
            cv2.FONT_HERSHEY_SIMPLEX,
            0.5,
            (0, 0, 0),
            2,
        )
        cv2.putText(
            img,
            str(i + 1),
            (p[0] + 7, max(14, p[1] - 7)),
            cv2.FONT_HERSHEY_SIMPLEX,
            0.5,
            (255, 255, 255),
            1,
        )
    if len(arrow) == 2:
        cv2.arrowedLine(img, arrow[0], arrow[1], (0, 140, 255), 4, tipLength=0.06)
    elif len(arrow) == 1:
        cv2.circle(img, arrow[0], 7, (0, 140, 255), -1)
    cv2.putText(img, hint, (16, 30), cv2.FONT_HERSHEY_SIMPLEX, 0.7, (255, 255, 255), 3)
    cv2.putText(img, hint, (16, 30), cv2.FONT_HERSHEY_SIMPLEX, 0.7, (0, 0, 0), 1)
    return img


def draw_interactive(frame, zone_id: str, rule: str, need_arrow: bool, rect: bool = False):
    """Fase 1 geometri (poligon, atau kotak 2 klik), fase 2 panah (khusus WRONG_WAY)."""
    points: list[tuple[int, int]] = []
    arrow: list[tuple[int, int]] = []
    cursor: list = [None]
    state = {"close": False, "cancel": False, "phase": "polygon"}
    mode = "2 sudut kotak" if rect else "tipe poligon"
    window = f"zona {zone_id} ({rule}) - klik kiri: {mode} | Enter: tutup | u: undo | r: reset | q: batal"

    if rect:
        print("mode kotak: klik 2 sudut berlawanan, langsung tersimpan.")
    else:
        print(
            "mode poligon: klik tiap sudut (minimal 3), Enter atau klik kanan untuk menutup; "
            "u undo, r reset, q batal."
        )

    def on_mouse(event, x, y, _flags, _param):
        if event == cv2.EVENT_MOUSEMOVE:
            cursor[0] = (x, y)
        elif event == cv2.EVENT_LBUTTONDOWN:
            if state["phase"] == "polygon":
                points.append((x, y))
                if rect and len(points) == 2:
                    state["close"] = True
            elif len(arrow) < 2:
                arrow.append((x, y))
                state["close"] = len(arrow) == 2
        elif event == cv2.EVENT_RBUTTONDOWN:
            if state["phase"] == "polygon" and len(points) >= (2 if rect else 3):
                state["close"] = True

    try:
        cv2.namedWindow(window, cv2.WINDOW_AUTOSIZE)
        cv2.setMouseCallback(window, on_mouse)
    except cv2.error as exc:
        raise SystemExit(
            f"jendela OpenCV tidak bisa dibuka ({exc}). Jalankan di sesi desktop."
        )

    try:
        while True:
            if state["phase"] == "polygon":
                hint = (
                    f"{len(points)} sudut - klik 2 sudut kotak, u undo, q batal"
                    if rect
                    else f"{len(points)} titik - klik sudut berikutnya | Enter/klik kanan tutup | u undo"
                )
            else:
                hint = "klik EKOR lalu KEPALA panah = arah arus yang benar (u ulang, q batal)"
            cv2.imshow(
                window,
                annotate(frame, points, hint, arrow, state["phase"], rect, cursor[0]),
            )
            key = cv2.waitKey(20) & 0xFF

            if state["phase"] == "polygon":
                if state["close"] or key in (13, 10, 32):
                    if len(points) >= (2 if rect else 3):
                        if need_arrow:
                            state.update(phase="arrow", close=False)
                            continue
                        break
                elif key == ord("u") and points:
                    points.pop()
                elif key == ord("r"):
                    points.clear()
                elif key in (27, ord("q")):
                    state["cancel"] = True
                    break
            else:
                if state["close"] and len(arrow) == 2:
                    break
                if key == ord("u") and arrow:
                    arrow.pop()
                    state["close"] = False
                elif key == ord("r"):
                    arrow.clear()
                    state["close"] = False
                elif key in (27, ord("q")):
                    state["cancel"] = True
                    break
    finally:
        cv2.destroyAllWindows()
    if state["cancel"]:
        raise SystemExit("dibatalkan, tidak ada yang ditulis")
    return points, arrow


def build_zone(doc: dict, args, polygon, vector=None) -> dict:
    """Buat zona; `params` hanya ditulis kalau di-override, sisanya mewarisi katalog."""
    if len(polygon) < 3:
        raise SystemExit("poligon butuh minimal 3 titik")
    rules = doc.get("rules", {})
    if args.rule not in rules:
        raise SystemExit(f"aturan {args.rule!r} tidak ada di katalog {sorted(rules)}")

    zone = {"zone_id": args.zone_id, "rule": args.rule, "polygon": polygon}
    if args.rule == "WRONG_WAY":
        allowed = vector
        if allowed is None:
            if not args.allowed_vector:
                raise SystemExit(
                    "WRONG_WAY butuh panah di jendela atau --allowed-vector X,Y "
                    "(misal 1,0 untuk kiri->kanan)"
                )
            allowed = [float(v) for v in args.allowed_vector.split(",")]
        zone["allowed_vector"] = allowed
    if args.params:
        override = json.loads(args.params)
        unknown = set(override) - set(rules[args.rule].get("params", {}))
        if unknown:
            raise SystemExit(f"parameter tidak dikenal untuk {args.rule}: {sorted(unknown)}")
        zone["params"] = override
    return zone


def self_test() -> int:
    assert normalize([(640, 360)], 1280, 720) == [[0.5, 0.5]]
    assert normalize([(-5, 800)], 1280, 720) == [[0.0, 1.0]]
    assert normalize([(1279, 1)], 1280, 720) == [[0.9992, 0.0014]]
    assert rect_points((200, 100), (10, 20)) == [
        (10, 20),
        (200, 20),
        (200, 100),
        (10, 100),
    ]

    # panah: arah dasar + penolakan vektor nol
    assert unit_vector((100, 360), (1100, 360), 1280, 720) == [1.0, 0.0]
    assert unit_vector((1100, 360), (100, 360), 1280, 720) == [-1.0, 0.0]
    assert unit_vector((640, 100), (640, 620), 1280, 720) == [0.0, 1.0]
    assert unit_vector((640, 620), (640, 100), 1280, 720) == [0.0, -1.0]
    diag = unit_vector((0, 0), (1280, 720), 1280, 720)
    assert diag == [0.7071, 0.7071], diag
    try:
        unit_vector((500, 500), (500, 500), 1280, 720)
        raise AssertionError("panah nol seharusnya gagal")
    except SystemExit:
        pass

    def args(**kw):
        base = {"rule": "ALLOWED_STOP_ZONE", "zone_id": "Z-A", "allowed_vector": None, "params": None}
        return argparse.Namespace(**{**base, **kw})

    with tempfile.TemporaryDirectory() as tmp:
        path = Path(tmp) / "rules.json"
        doc = load_doc(path)
        assert doc["version"] == 2 and "ALLOWED_STOP_ZONE" in doc["rules"]

        # params tidak ditulis kalau tidak di-override
        z1 = build_zone(doc, args(), [[0, 0], [1, 0], [1, 1]])
        assert "params" not in z1
        assert merge_zone(doc, "JGJ-157", (1280, 720), z1) == "ditambah"
        assert validate_doc(doc) == [], validate_doc(doc)
        save_doc(doc, path)

        # zone_id sama menimpa, bukan menduplikasi
        doc = load_doc(path)
        z1b = build_zone(doc, args(params='{"stop_after_s": 10}'), [[0.1, 0.1], [0.9, 0.1], [0.9, 0.9]])
        assert z1b["params"] == {"stop_after_s": 10}
        assert merge_zone(doc, "JGJ-157", (1280, 720), z1b) == "diganti"
        save_doc(doc, path)

        doc = load_doc(path)
        assert len(doc["cameras"]["JGJ-157"]["zones"]) == 1, doc
        assert doc["cameras"]["JGJ-157"]["frame"] == {"width": 1280, "height": 720}
        assert validate_doc(doc) == []

        # WRONG_WAY wajib vektor; katalog menolak aturan asing
        try:
            build_zone(doc, args(rule="WRONG_WAY", zone_id="Z-W"), [[0, 0], [1, 0], [1, 1]])
            raise AssertionError("WRONG_WAY tanpa vektor seharusnya gagal")
        except SystemExit:
            pass
        z_w = build_zone(
            doc, args(rule="WRONG_WAY", zone_id="Z-W"), [[0, 0], [1, 0], [1, 1]], [-1.0, 0.0]
        )
        assert z_w["allowed_vector"] == [-1.0, 0.0]
        try:
            build_zone(doc, args(rule="ZEBRA_STOP", zone_id="Z-X"), [[0, 0], [1, 0], [1, 1]])
            raise AssertionError("aturan asing seharusnya gagal")
        except SystemExit:
            pass
        try:
            build_zone(doc, args(params='{"stop_aftere_s": 10}'), [[0, 0], [1, 0], [1, 1]])
            raise AssertionError("parameter typo seharusnya gagal")
        except SystemExit:
            pass

        # validator menangkap file yang diedit manual
        bad = load_doc(path)
        bad["cameras"]["JGJ-167"] = {
            "frame": {"width": 1280, "height": 720},
            "zones": [
                {"zone_id": "Z1", "rule": "WRONG_WAY", "polygon": [[0, 0], [1.5, 0], [1, 1]]},
                {"zone_id": "Z1", "rule": "NGARANG", "polygon": [[0, 0], [1, 0], [1, 1]]},
            ],
        }
        found = " | ".join(validate_doc(bad))
        for expected in ("allowed_vector", "duplikat", "tidak ada di katalog", "di luar 0-1"):
            assert expected in found, (expected, found)

    # jalur CLI (argumen -> zona -> simpan) tanpa membuka jendela
    with tempfile.TemporaryDirectory() as tmp:
        img_path = Path(tmp) / "frame.png"
        assert cv2.imwrite(str(img_path), np.zeros((240, 320, 3), np.uint8))
        out_path = Path(tmp) / "rules.json"
        saved_argv = sys.argv
        quiet = contextlib.redirect_stdout(io.StringIO())
        try:
            sys.argv = [
                "draw_zones.py", "--camera", "JGJ-157", "--zone-id", "Z-QUEUE",
                "--rule", "ALLOWED_STOP_ZONE", "--source", str(img_path), "--at", "0",
                "--points", "32,48;288,48;288,192;32,192", "--out", str(out_path),
            ]
            with quiet:
                assert main() == 0
            doc = json.loads(out_path.read_text())
            zone = doc["cameras"]["JGJ-157"]["zones"][0]
            assert zone["polygon"][0] == [0.1, 0.2], zone["polygon"]
            assert doc["cameras"]["JGJ-157"]["frame"] == {"width": 320, "height": 240}
            assert "params" not in zone and validate_doc(doc) == []

            sys.argv = [
                "draw_zones.py", "--camera", "JGJ-157", "--zone-id", "Z-ARUS",
                "--rule", "WRONG_WAY", "--source", str(img_path), "--at", "0",
                "--points", "32,48;288,48;288,192;32,192",
                "--allowed-vector=-1,0", "--out", str(out_path),
            ]
            with quiet:
                assert main() == 0
            doc = json.loads(out_path.read_text())
            zones = doc["cameras"]["JGJ-157"]["zones"]
            assert len(zones) == 2, zones
            assert zones[1]["allowed_vector"] == [-1.0, 0.0], zones[1]
            assert validate_doc(doc) == []
        finally:
            sys.argv = saved_argv

    print("self-test ok")
    return 0


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--camera", help="ID kamera, misal JGJ-157")
    ap.add_argument("--zone-id", help="ID zona, misal Z-ZEBRA")
    ap.add_argument(
        "--rule",
        default="ALLOWED_STOP_ZONE",
        help="nama aturan dari katalog (ALLOWED_STOP_ZONE, NO_STOP_ZONE, WRONG_WAY, IGNORE)",
    )
    ap.add_argument("--source", help="file video/gambar atau URL; kosong = stream CCTV kamera")
    ap.add_argument("--at", type=float, default=5.0, help="detik frame yang diambil (file video)")
    ap.add_argument(
        "--allowed-vector",
        help="lompati fase panah: isi arah langsung, misal --allowed-vector=1,0 "
        "(pakai '=' kalau nilainya negatif)",
    )
    ap.add_argument("--params", help="override parameter sebagai JSON, misal '{\"stop_after_s\":10}'")
    ap.add_argument(
        "--points",
        help="lewati jendela: titik poligon dalam piksel, dipisah ';' (misal '640,300;900,300;900,500')",
    )
    ap.add_argument(
        "--rect",
        action="store_true",
        help="opsional: gambar kotak 2 sudut; tanpa ini mode poligon bebas (klik tiap sudut)",
    )
    ap.add_argument("--out", default="rules.json", help="file rules tujuan (digabung, bukan ditimpa)")
    ap.add_argument("--check", metavar="FILE", help="validasi file rules lalu keluar")
    ap.add_argument("--self-test", action="store_true")
    args = ap.parse_args()

    if args.rect and args.rule == "WRONG_WAY":
        ap.error("--rect tidak bisa dipakai untuk WRONG_WAY (butuh panah arah)")

    if args.self_test:
        return self_test()
    if args.check:
        doc = load_doc(Path(args.check))
        errors = validate_doc(doc)
        if errors:
            print("\n".join(errors))
            return 1
        zones_total = 0
        for camera, cam in doc.get("cameras", {}).items():
            zones = cam.get("zones", [])
            zones_total += len(zones)
            print(f"{camera}: {len(zones)} zona")
            for zone in zones:
                vector = zone.get("allowed_vector")
                extra = f" arah={vector}" if vector else ""
                print(
                    f"   {zone['zone_id']:18} {zone['rule']:20} "
                    f"{len(zone['polygon'])} titik{extra}"
                )
        print(
            f"valid: {len(doc.get('cameras', {}))} kamera, {zones_total} zona, "
            f"{len(doc['rules'])} aturan"
        )
        return 0
    if not args.camera or not args.zone_id:
        ap.error("--camera dan --zone-id wajib (atau --check/--self-test)")

    out = Path(args.out)
    doc = load_doc(out)
    if args.rule not in doc.get("rules", {}):
        raise SystemExit(f"aturan {args.rule!r} tidak ada di katalog {sorted(doc['rules'])}")

    source = args.source or camera_url(args.camera)
    frame = grab_frame(source, args.at)
    height, width = frame.shape[:2]
    print(f"frame {width}x{height} dari {source}")

    vector = None
    if args.points:
        points = parse_points(args.points)
        print(f"{len(points)} titik dari --points")
        if args.rect:
            if len(points) != 2:
                raise SystemExit("--rect butuh tepat 2 titik sudut (misal '640,300;900,500')")
            points = rect_points(*points)
    else:
        need_arrow = args.rule == "WRONG_WAY" and not args.allowed_vector
        points, arrow = draw_interactive(
            frame, args.zone_id, args.rule, need_arrow, args.rect
        )
        if need_arrow:
            vector = unit_vector(arrow[0], arrow[1], width, height)
        if args.rect:
            points = rect_points(points[0], points[1])

    zone = build_zone(doc, args, normalize(points, width, height), vector)
    action = merge_zone(doc, args.camera, (width, height), zone)

    errors = validate_doc(doc)
    if errors:
        print("\n".join(errors))
        raise SystemExit("tidak disimpan; perbaiki dulu")
    save_doc(doc, out)

    print(f"zona {args.zone_id} {action} untuk {args.camera}: {zone['polygon']}")
    print(f"tersimpan di {out}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
