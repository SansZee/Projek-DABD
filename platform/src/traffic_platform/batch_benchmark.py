"""Profil transformasi B4 dari snapshot B1 tetap, tanpa mengubah tabel aktif."""

import csv
import hashlib
import json
from pathlib import Path
from time import perf_counter

from .config import PLATFORM_DIR, REPO_ROOT
from .dimensions import calendar_rows, camera_rows, weather_rows


def benchmark(output: Path, repeats=5):
    path = PLATFORM_DIR / "evidence" / "b1"
    sources = [path / name for name in (
        "atcs_getdata.json", "bmkg_34.71.01.1001.json", "calendar_raw.json")]
    raw = [p.read_bytes() for p in sources]
    inputs = [json.loads(data) for data in raw]
    ids = [hashlib.sha256(data).hexdigest() for data in raw]
    manifest = json.loads((PLATFORM_DIR / "evidence/b3/manifests.json").read_bytes())
    stamp = manifest[0]["ingest_time"]  # metadata tetap, keluaran hanya di memori
    snap = dict(batch_id=ids[1], ingest_time=stamp)
    def transform(data):
        cameras, weather, calendar = data
        return (camera_rows(cameras, ids[0], stamp), weather_rows([(snap, weather)]),
                calendar_rows(calendar, ids[2], stamp))

    reference = transform(inputs)
    rows = sum(map(len, reference))
    output.parent.mkdir(parents=True, exist_ok=True)
    with output.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.writer(handle, lineterminator="\n")
        writer.writerow(["mode", "sample", "bytes_in", "rows_out", "seconds", "rows_per_s"])
        for i in range(repeats + 1):
            for mode in ("parse_and_transform", "transform_only"):
                start = perf_counter()
                data = [json.loads(b) for b in raw] if mode == "parse_and_transform" else inputs
                result = transform(data)
                seconds = perf_counter() - start
                if not all(a.equals(b) for a, b in zip(reference, result)):
                    raise RuntimeError("Output berbeda dari pemanasan")
                if i:
                    writer.writerow([mode, i, sum(map(len, raw)), rows, round(seconds, 8),
                                     round(rows / seconds, 2)])
    print(f"{rows} baris per sampel, {repeats} pengulangan per mode")


if __name__ == "__main__":
    benchmark(REPO_ROOT / "docs" / "bench" / "batch.csv")
