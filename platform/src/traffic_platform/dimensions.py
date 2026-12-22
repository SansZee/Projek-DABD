"""Bangun dimensi Silver dari snapshot Bronze dengan Delta MERGE (SCD-1).

Sumber: manifest + payload di `s3://<bucket>/bronze/batch/`.
Target: `s3://<bucket>/silver/dim_{camera,weather,calendar}`.

Natural key:
- `dim_camera`: `camera_id`
- `dim_weather`: (`adm4`, `local_datetime`)
- `dim_calendar`: `date`

Menjalankan ulang dengan snapshot yang sama hanya meng-update baris yang berubah
dan menambah baris baru; tidak menggandakan.
"""

from __future__ import annotations

import argparse
import hashlib
import math
import json
import re
import sys
from datetime import date as date_type
from datetime import datetime, timezone

import pandas as pd
from deltalake import DeltaTable, write_deltalake

from .bronze import list_snapshots, s3_client
from .config import Settings
from .storage import delta_uri, storage_options

ACTIVE_CAMERAS = {"JGJ-157", "JGJ-167", "JGJ-172"}
DATE_KEY = re.compile(r"^\d{4}-\d{2}-\d{2}$")

CAMERA_COLUMNS = [
    "camera_id",
    "cctv_id",
    "cctv_title",
    "stream_url",
    "stream_slug",
    "latitude",
    "longitude",
    "kecamatan_id",
    "kecamatan_nama",
    "kelurahan_id",
    "kelurahan_nama",
    "adm4",
    "is_ptz",
    "is_active_edge",
    "source_batch_id",
    "updated_at",
]

WEATHER_COLUMNS = [
    "adm4",
    "desa",
    "kecamatan",
    "kotkab",
    "provinsi",
    "local_datetime",
    "utc_datetime",
    "t",
    "tp",
    "hu",
    "ws",
    "wd",
    "wd_deg",
    "weather_desc",
    "source_batch_id",
    "updated_at",
]

CALENDAR_COLUMNS = [
    "date",
    "is_holiday",
    "holiday_type",
    "summary",
    "source_batch_id",
    "updated_at",
]

DATASETS = ("dim_camera", "dim_weather", "dim_calendar")


def _text(value) -> str | None:
    return None if value is None else str(value)


def _number(value) -> float | None:
    try:
        return float(value)
    except (TypeError, ValueError):
        return None


def adm4_from_kelurahan(kelurahan_id) -> str | None:
    code = str(kelurahan_id or "")
    if len(code) == 10 and code.isdigit():
        return f"{code[0:2]}.{code[2:4]}.{code[4:6]}.{code[6:10]}"
    return None


def stream_slug(link: str | None) -> str | None:
    match = re.search(r"/([^/]+)\.stream", link or "")
    return match.group(1) if match else None


def _stamp() -> str:
    return datetime.now(timezone.utc).isoformat()


def in_range(batch_date: str, start: str | None, end: str | None) -> bool:
    if start and batch_date < start:
        return False
    if end and batch_date > end:
        return False
    return True


def parse_range(start: str, end: str) -> tuple[str, str]:
    """Validasi `YYYY-MM-DD` dan urutannya."""
    first = date_type.fromisoformat(start).isoformat()
    last = date_type.fromisoformat(end).isoformat()
    if first > last:
        raise ValueError(f"start {first} > end {last}")
    return first, last


def camera_rows(payload: list[dict], batch_id: str, updated_at: str) -> pd.DataFrame:
    rows = []
    for item in payload:
        cctv_id = _text(item.get("cctv_id"))
        title = _text(item.get("cctv_title")) or ""
        camera_id = f"JGJ-{cctv_id}"
        rows.append(
            {
                "camera_id": camera_id,
                "cctv_id": cctv_id,
                "cctv_title": title,
                "stream_url": _text(item.get("cctv_link")),
                "stream_slug": stream_slug(item.get("cctv_link")),
                "latitude": _number(item.get("cctv_latitude")),
                "longitude": _number(item.get("cctv_longitude")),
                "kecamatan_id": _text(item.get("kecamatan_id")),
                "kecamatan_nama": _text(item.get("kecamatan_nama")),
                "kelurahan_id": _text(item.get("kelurahan_id")),
                "kelurahan_nama": _text(item.get("kelurahan_nama")),
                "adm4": adm4_from_kelurahan(item.get("kelurahan_id")),
                "is_ptz": "PTZ" in title.upper(),
                "is_active_edge": camera_id in ACTIVE_CAMERAS,
                "source_batch_id": batch_id,
                "updated_at": updated_at,
            }
        )
    frame = pd.DataFrame(rows, columns=CAMERA_COLUMNS)
    for column in ("latitude", "longitude"):
        frame[column] = pd.to_numeric(frame[column], errors="coerce")
    frame["is_ptz"] = frame["is_ptz"].astype(bool)
    frame["is_active_edge"] = frame["is_active_edge"].astype(bool)
    return frame


def _precipitation(value) -> float | None:
    if value is None:
        return None
    number = _number(value)
    if isinstance(value, bool) or number is None or not math.isfinite(number):
        raise ValueError("Format curah hujan BMKG tidak valid")
    return number


def weather_rows(snapshots: list[tuple[dict, dict]]) -> pd.DataFrame:
    rows = []
    for snapshot, payload in snapshots:
        lokasi = payload["lokasi"]
        for day in payload["data"][0]["cuaca"]:
            for slot in day:
                rows.append(
                    {
                        "adm4": lokasi.get("adm4"),
                        "desa": lokasi.get("desa"),
                        "kecamatan": lokasi.get("kecamatan"),
                        "kotkab": lokasi.get("kotkab"),
                        "provinsi": lokasi.get("provinsi"),
                        "local_datetime": slot.get("local_datetime"),
                        "utc_datetime": slot.get("utc_datetime"),
                        "t": _number(slot.get("t")),
                        "tp": _precipitation(slot.get("tp")),
                        "hu": _number(slot.get("hu")),
                        "ws": _number(slot.get("ws")),
                        "wd": slot.get("wd"),
                        "wd_deg": _number(slot.get("wd_deg")),
                        "weather_desc": slot.get("weather_desc"),
                        "source_batch_id": snapshot["batch_id"],
                        "updated_at": snapshot["ingest_time"],
                    }
                )
    frame = pd.DataFrame(rows, columns=WEATHER_COLUMNS)
    for column in ("local_datetime", "utc_datetime"):
        frame[column] = pd.to_datetime(frame[column], errors="coerce")
    for column in ("t", "tp", "hu", "ws", "wd_deg"):
        frame[column] = pd.to_numeric(frame[column], errors="coerce")
    return frame


def calendar_date_keys(payload: dict) -> list[str]:
    """Hanya key berbentuk YYYY-MM-DD; JSON kalender juga punya key `info`."""
    return [str(key) for key in payload if DATE_KEY.match(str(key))]


def calendar_rows(payload: dict, batch_id: str, updated_at: str) -> pd.DataFrame:
    rows = []
    for date_key in calendar_date_keys(payload):
        item = payload[date_key]
        rows.append(
            {
                "date": date_key,
                "is_holiday": bool(item.get("holiday")),
                "holiday_type": ", ".join(item.get("description") or []),
                "summary": ", ".join(item.get("summary") or []),
                "source_batch_id": batch_id,
                "updated_at": updated_at,
            }
        )
    frame = pd.DataFrame(rows, columns=CALENDAR_COLUMNS)
    frame["date"] = pd.to_datetime(frame["date"], errors="coerce")
    frame["is_holiday"] = frame["is_holiday"].astype(bool)
    return frame


def latest_manifests(
    settings: Settings,
    source: str,
    start: str | None = None,
    end: str | None = None,
) -> list[dict]:
    """Manifest terbaru per partisi dalam rentang, tanpa mengunduh payload."""
    best: dict[str, dict] = {}
    for snapshot in list_snapshots(settings, source):
        if not in_range(snapshot["batch_date"], start, end):
            continue
        key = snapshot.get("partition") or ""
        current = best.get(key)
        if current is None or (snapshot["batch_date"], snapshot["ingest_time"]) > (
            current["batch_date"],
            current["ingest_time"],
        ):
            best[key] = snapshot
    return [best[key] for key in sorted(best)]


def latest_snapshots(
    settings: Settings,
    source: str,
    start: str | None = None,
    end: str | None = None,
) -> list[tuple[dict, dict]]:
    """Ambil manifest terbaru per partisi dalam rentang tanggal, lalu payload-nya."""
    client = s3_client(settings)
    out = []
    for snapshot in latest_manifests(settings, source, start, end):
        body = client.get_object(
            Bucket=settings.minio_bucket, Key=snapshot["payload_key"]
        )["Body"].read()
        if hashlib.sha256(body).hexdigest() != snapshot["checksum"]:
            raise ValueError(f"Checksum Bronze tidak cocok: {snapshot['batch_id']}")
        out.append((snapshot, json.loads(body)))
    return out


def upsert(settings: Settings, dataset: str, frame: pd.DataFrame, predicate: str) -> dict:
    if frame.empty:
        return {"dataset": dataset, "rows": 0, "created": False, "skipped": True}

    uri = delta_uri(settings, "silver", dataset)
    options = storage_options(settings)
    deltas = DeltaTable.is_deltatable(uri, storage_options=options)
    if not deltas:
        write_deltalake(uri, frame, mode="overwrite", storage_options=options)
        created = True
    else:
        (
            DeltaTable(uri, storage_options=options)
            .merge(
                frame,
                predicate=predicate,
                source_alias="source",
                target_alias="target",
            )
            .when_matched_update_all()
            .when_not_matched_insert_all()
            .execute()
        )
        created = False

    rows = DeltaTable(uri, storage_options=options).to_pyarrow_table().num_rows
    version = DeltaTable(uri, storage_options=options).version()
    return {
        "dataset": dataset,
        "rows": rows,
        "created": created,
        "skipped": False,
        "version": version,
    }


def build_camera(
    settings: Settings, start: str | None = None, end: str | None = None
) -> dict:
    snapshots = latest_snapshots(settings, "registry", start, end)
    if not snapshots:
        return {"dataset": "dim_camera", "rows": 0, "created": False, "skipped": True}
    snapshot, payload = snapshots[-1]
    frame = camera_rows(payload, snapshot["batch_id"], snapshot["ingest_time"])
    return upsert(settings, "dim_camera", frame, "target.camera_id = source.camera_id")


def build_weather(
    settings: Settings, start: str | None = None, end: str | None = None
) -> dict:
    snapshots = latest_snapshots(settings, "weather", start, end)
    if not snapshots:
        return {"dataset": "dim_weather", "rows": 0, "created": False, "skipped": True}
    frame = weather_rows(snapshots)
    return upsert(
        settings,
        "dim_weather",
        frame,
        "target.adm4 = source.adm4 AND target.local_datetime = source.local_datetime",
    )


def build_calendar(
    settings: Settings, start: str | None = None, end: str | None = None
) -> dict:
    snapshots = latest_snapshots(settings, "calendar", start, end)
    if not snapshots:
        return {"dataset": "dim_calendar", "rows": 0, "created": False, "skipped": True}
    snapshot, payload = snapshots[-1]
    frame = calendar_rows(payload, snapshot["batch_id"], snapshot["ingest_time"])
    return upsert(settings, "dim_calendar", frame, "target.date = source.date")


def build_all(
    settings: Settings, start: str | None = None, end: str | None = None
) -> dict:
    return {
        "dim_camera": build_camera(settings, start, end),
        "dim_weather": build_weather(settings, start, end),
        "dim_calendar": build_calendar(settings, start, end),
    }


KEY_COLUMNS = {
    "dim_camera": ["camera_id"],
    "dim_weather": ["adm4", "local_datetime"],
    "dim_calendar": ["date"],
}


def fingerprint(settings: Settings, dataset: str) -> dict:
    """Hash isi tabel (baris diurut natural key) untuk bukti kesamaan semantik."""
    uri = delta_uri(settings, "silver", dataset)
    options = storage_options(settings)
    if not DeltaTable.is_deltatable(uri, storage_options=options):
        return {"dataset": dataset, "exists": False}
    frame = DeltaTable(uri, storage_options=options).to_pyarrow_table().to_pandas()
    frame = frame.sort_values(KEY_COLUMNS[dataset]).reset_index(drop=True)
    digest = hashlib.sha256(frame.to_csv(index=False).encode("utf-8")).hexdigest()
    return {
        "dataset": dataset,
        "exists": True,
        "rows": len(frame),
        "sha256": digest,
    }


def plan_backfill(settings: Settings, start: str, end: str) -> dict:
    plan = {}
    for source in ("registry", "weather", "calendar"):
        plan[source] = [
            {
                "partition": snapshot.get("partition") or "",
                "batch_date": snapshot["batch_date"],
                "batch_id": snapshot["batch_id"],
                "row_count": snapshot["row_count"],
            }
            for snapshot, _ in latest_snapshots(settings, source, start, end)
        ]
    return plan


def main_build(argv=None) -> int:
    ap = argparse.ArgumentParser(description="Bangun dimensi Silver dari Bronze")
    ap.add_argument("--start", help="YYYY-MM-DD (opsional)")
    ap.add_argument("--end", help="YYYY-MM-DD (opsional)")
    ap.add_argument("--json", action="store_true")
    args = ap.parse_args(argv)

    start, end = (None, None)
    if args.start or args.end:
        if not (args.start and args.end):
            ap.error("--start dan --end harus dipakai bersamaan")
        try:
            start, end = parse_range(args.start, args.end)
        except ValueError as exc:
            print(f"rentang tidak valid: {exc}", file=sys.stderr)
            return 2

    result = build_all(Settings.from_env(), start, end)
    if args.json:
        print(json.dumps(result, indent=2, ensure_ascii=False))
        return 0
    print(f"{'dataset':13} {'rows':>6}  status")
    for name, info in result.items():
        status = "created" if info["created"] else ("skipped" if info["skipped"] else "merged")
        print(f"{name:13} {info['rows']:6}  {status}")
    return 0


def main_list(argv=None) -> int:
    ap = argparse.ArgumentParser(description="Lihat isi dimensi Silver")
    ap.add_argument("--head", type=int, default=0, help="cetak N baris pertama")
    ap.add_argument("--fingerprint", action="store_true", help="hash isi tabel")
    args = ap.parse_args(argv)

    settings = Settings.from_env()
    options = storage_options(settings)
    for dataset in DATASETS:
        uri = delta_uri(settings, "silver", dataset)
        if not DeltaTable.is_deltatable(uri, storage_options=options):
            print(f"{dataset:13} belum ada")
            continue
        table = DeltaTable(uri, storage_options=options)
        arrow = table.to_pyarrow_table()
        line = f"{dataset:13} rows={arrow.num_rows} cols={arrow.num_columns} version={table.version()}"
        if args.fingerprint:
            info = fingerprint(settings, dataset)
            line += f" sha256={info['sha256'][:16]}"
        print(line)
        if args.head:
            print(arrow.slice(0, args.head).to_pandas().to_string(index=False))
    return 0


def main_backfill(argv=None) -> int:
    ap = argparse.ArgumentParser(
        description="Backfill dimensi Silver untuk --start..--end dari snapshot Bronze"
    )
    ap.add_argument("--start", required=True, help="YYYY-MM-DD")
    ap.add_argument("--end", required=True, help="YYYY-MM-DD")
    ap.add_argument("--dry-run", action="store_true", help="hanya tampilkan snapshot yang masuk rentang")
    ap.add_argument("--json", action="store_true")
    args = ap.parse_args(argv)

    try:
        start, end = parse_range(args.start, args.end)
    except ValueError as exc:
        print(f"rentang tidak valid: {exc}", file=sys.stderr)
        return 2

    settings = Settings.from_env()
    if args.dry_run:
        plan = plan_backfill(settings, start, end)
        if args.json:
            print(json.dumps(plan, indent=2, ensure_ascii=False))
            return 0
        for source, items in plan.items():
            print(f"{source}: {len(items)} snapshot dalam rentang")
            for item in items:
                print(
                    f"  {item['batch_date']} {item['partition']:20} "
                    f"rows={item['row_count']:>4} {item['batch_id'][:12]}"
                )
        return 0

    result = build_all(settings, start, end)
    if args.json:
        print(
            json.dumps(
                {"range": {"start": start, "end": end}, "datasets": result},
                indent=2,
                ensure_ascii=False,
            )
        )
        return 0
    print(f"backfill {start} .. {end}")
    for name, info in result.items():
        status = "created" if info["created"] else ("skipped" if info["skipped"] else "merged")
        print(f"{name:13} {info['rows']:6}  {status}")
    return 0


if __name__ == "__main__":
    sys.exit(main_build())
