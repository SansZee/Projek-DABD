"""Generate `docs/data_dictionary.md` dari katalog + skema Delta + schema Avro."""

from __future__ import annotations

import argparse
import json
import re
import sys
from datetime import date
from pathlib import Path

from deltalake import DeltaTable

from .config import REPO_ROOT, SCHEMA_DIR, Settings
from .governance import load_catalog
from .storage import delta_uri, storage_options

OUT_PATH = REPO_ROOT / "docs" / "data_dictionary.md"

FIELD_DOCS = {
    "camera_id": "ID kamera; batch = `JGJ-<cctv_id>`, stream = key Kafka",
    "cctv_id": "ID numerik kamera pada registry ATCS",
    "cctv_title": "Nama/lokasi kamera",
    "stream_url": "URL stream HLS dari registry",
    "stream_slug": "Slug stream (atcs/bpbd/malioboro)",
    "latitude": "Koordinat lintang",
    "longitude": "Koordinat bujur",
    "kecamatan_id": "Kode kecamatan",
    "kecamatan_nama": "Nama kecamatan",
    "kelurahan_id": "Kode kelurahan (10 digit, dasar adm4)",
    "kelurahan_nama": "Nama kelurahan",
    "adm4": "Kode wilayah BMKG `prov.kab.kec.kel`",
    "is_ptz": "True jika kamera PTZ (zona statis tidak valid)",
    "is_active_edge": "True untuk tiga kamera aktif edge (JGJ-157/167/172)",
    "source_batch_id": "`batch_id` snapshot Bronze asal",
    "updated_at": "Waktu ingest snapshot asal (UTC ISO)",
    "desa": "Desa/kelurahan menurut BMKG",
    "kotkab": "Kota/kabupaten menurut BMKG",
    "provinsi": "Provinsi menurut BMKG",
    "local_datetime": "Waktu lokal slot prakiraan (Asia/Jakarta)",
    "utc_datetime": "Waktu UTC slot prakiraan",
    "t": "Suhu udara (C)",
    "tp": "Presipitasi (mm), NULL bila BMKG tidak menyediakan",
    "event_time": "Timestamp event pada kamera",
    "hour_start": "Awal jam observasi atau target prediksi",
    "offset": "Posisi pesan dalam partisi Kafka",
    "ingest_ts": "Waktu penulisan ke Bronze",
    "vehicle_count": "Jumlah event kendaraan unik",
    "violation_count": "Jumlah indikasi pelanggaran",
    "input_record_id": "Kunci kamera dan waktu untuk menghubungkan prediksi ke fitur",
    "predicted_count": "Perkiraan jumlah kendaraan satu jam ke depan",
    "weather_missing": "True bila tidak ada prakiraan dalam jendela tiga jam",
    "hu": "Kelembapan relatif (%)",
    "ws": "Kecepatan angin",
    "wd": "Arah angin (mata angin)",
    "wd_deg": "Arah angin (derajat)",
    "weather_desc": "Deskripsi cuaca BMKG",
    "date": "Tanggal kalender",
    "is_holiday": "True untuk libur nasional/cuti bersama",
    "holiday_type": "Jenis dari `description`: libur nasional / cuti bersama / perayaan",
    "summary": "Nama hari libur/perayaan",
    "run_id": "ID flow run Prefect atau ID run DQ",
    "checked_at": "Waktu pemeriksaan DQ (UTC)",
    "dataset": "Nama dataset yang diperiksa",
    "rule": "Nama aturan DQ (`__dataset__` = ringkasan) atau aturan yang terpicu di stream",
    "severity": "`error` (menghitung gate) atau `warn`",
    "total": "Jumlah baris yang diperiksa",
    "failed": "Jumlah baris gagal aturan",
    "ratio": "`failed / total`",
    "error_ratio": "Rasio baris gagal minimal satu aturan `error`",
    "all_ratio": "Rasio baris gagal aturan apa pun (termasuk `warn`)",
    "status": "Status aturan/ringkasan: pass/fail/degraded/blocked",
    "threshold_degraded": "Ambang degraded (default 0.01)",
    "threshold_block": "Ambang blocked (default 0.05)",
    "note": "Keterangan tambahan",
    "flow": "Nama flow Prefect",
    "started_at": "Waktu mulai run (UTC)",
    "ended_at": "Waktu selesai run (UTC)",
    "rows_in": "Jumlah baris/objek masukan",
    "rows_out": "Jumlah baris/objek keluaran",
    "error": "Pesan error jika run gagal",
    "git_commit": "Commit git saat run",
    "inputs": "JSON daftar input (dataset + batch_id/partition)",
    "outputs": "JSON daftar output (dataset + rows/version)",
    "params": "JSON parameter flow",
    "batch_id": "sha256(source|partition|tanggal|payload)",
    "checksum": "sha256 payload mentah",
    "row_count": "Jumlah baris logis pada payload",
    "endpoint": "URL sumber saat snapshot diambil",
    "ingest_time": "Waktu snapshot ditulis ke Bronze (UTC)",
    "payload_key": "Lokasi payload di MinIO",
    "manifest_key": "Lokasi manifest di MinIO",
    "content_type": "MIME payload",
    "partition": "Partisi logis (mis. `adm4=...`)",
    "event_id": "ID unik event; violation = `camera/track/kind/started_ts`",
    "session_id": "epoch ms saat worker edge mulai (unik antar restart)",
    "zone_id": "Zona yang memicu aturan",
    "kind": "`stopped` atau `parked`",
    "vehicle_class": "Kelas kendaraan COCO (car/motorcycle/truck/bus/person)",
    "track_id": "ID track ByteTrack (unik per sesi kamera)",
    "event_ts": "Waktu event (epoch ms)",
    "started_ts": "Awal episode berhenti (epoch ms)",
    "duration_s": "Durasi episode (detik)",
    "inside_ratio": "Fraksi bbox di dalam poligon",
    "flow_ratio": "Fraksi frame dengan arus di sekitar",
    "anchor_x": "Titik tumpu X (0-1)",
    "anchor_y": "Titik tumpu Y (0-1)",
    "label": "Selalu `indikasi`",
    "first_seen_ts": "Kemunculan pertama track (epoch ms)",
    "last_seen_ts": "Kemunculan terakhir track (epoch ms)",
    "frames": "Jumlah frame track terlihat",
    "conf_max": "Confidence maksimum deteksi",
    "model_version": "Model deteksi pada event atau versi model prediksi pada Gold",
    "schema_version": "Versi skema Avro",
}


def _cell(value) -> str:
    """Escape `|` supaya tidak memecah tabel Markdown."""
    return str(value).replace("|", "\\|")


_PRIMITIVE = re.compile(r'PrimitiveType\("([^"]+)"\)')


def _type_name(dtype) -> str:
    text = str(dtype)
    text = _PRIMITIVE.sub(lambda match: match.group(1), text)
    return text.replace("TimestampType", "timestamp")


def _avro_type(spec) -> str:
    if isinstance(spec, str):
        return spec
    if isinstance(spec, list):
        return " | ".join(_avro_type(item) for item in spec)
    if isinstance(spec, dict):
        logical = spec.get("logicalType")
        base = _avro_type(spec.get("type"))
        return f"{base} ({logical})" if logical else base
    return str(spec)


def load_avro_schemas() -> list[dict]:
    schemas = []
    for path in sorted(SCHEMA_DIR.glob("*.avsc")):
        doc = json.loads(path.read_text(encoding="utf-8"))
        schemas.append(
            {
                "file": path.name,
                "name": doc.get("name"),
                "namespace": doc.get("namespace"),
                "doc": doc.get("doc"),
                "fields": [
                    (field["name"], _avro_type(field["type"]))
                    for field in doc.get("fields", [])
                ],
            }
        )
    return schemas


def _delta_fields(settings: Settings, path: str) -> list[tuple[str, str, bool]] | None:
    if not path.startswith("s3://") or path.endswith("*"):
        return None
    bucket, _, key = path[5:].partition("/")
    uri = f"s3://{bucket}/{key}"
    try:
        schema = DeltaTable(uri, storage_options=storage_options(settings)).schema()
    except Exception:  # noqa: BLE001
        return None
    return [
        (field.name, _type_name(field.type), bool(field.nullable))
        for field in schema.fields
    ]


def render_markdown(
    catalog: dict,
    avro_schemas: list[dict],
    delta_schemas: dict[str, list[tuple[str, str, bool]]] | None = None,
) -> str:
    delta_schemas = delta_schemas or {}
    lines = [
        "# Data Dictionary — Traffic Violation Mesh",
        "",
        f"Dibuat: {date.today().isoformat()}. Sumber: `governance/catalog.yaml`, "
        "skema Delta di MinIO, dan `schema/*.avsc`.",
        "",
        "Status aktif mengacu pada bukti tim. Tabel yang tersedia dapat berbeda per laptop. Kolom tanpa tipe berasal dari katalog.",
        "",
        "## Ringkasan dataset",
        "",
        "| Dataset | Layer | Status | Path | Grain | Refresh | Retensi | Klasifikasi | Owner |",
        "|---|---|---|---|---|---|---:|---|---|",
    ]
    for item in catalog["datasets"]:
        retention = item.get("retention_note", f"{item['retention_days']} hari")
        lines.append(
            f"| `{item['name']}` | {item['layer']} | {item['status']} | "
            f"`{_cell(item['path'])}` | {_cell(item['grain'])} | {_cell(item['refresh'])} | "
            f"{_cell(retention)} | {item['classification']} | {item['owner']} |"
        )

    lines += ["", "## Dataset aktif", ""]
    active = [item for item in catalog["datasets"] if item["status"] == "active"]
    for item in active:
        retention = item.get("retention_note", f"{item['retention_days']} hari")
        lines += [
            f"### `{item['name']}`",
            "",
            f"- Path: `{item['path']}`",
            f"- Format: {item['format']} · Grain: {item['grain']} · Owner: {item['owner']}",
            f"- Refresh: {item['refresh']} · Retensi: {retention} · "
            f"Klasifikasi: {item['classification']}",
            f"- Lisensi: {item.get('license', '—')}",
        ]
        if item.get("note"):
            lines.append(f"- Catatan: {item['note']}")
        if item.get("dq_rules"):
            lines.append(f"- Aturan DQ: {', '.join(f'`{r}`' for r in item['dq_rules'])}")
        lines += ["", "| Field | Tipe | Nullable | Keterangan |", "|---|---|---|---|"]
        fields = delta_schemas.get(item["name"])
        if fields:
            for name, type_name, nullable in fields:
                lines.append(
                    f"| `{name}` | `{type_name}` | {'ya' if nullable else 'tidak'} | "
                    f"{_cell(FIELD_DOCS.get(name, '—'))} |"
                )
        else:
            for name in item.get("schema", []):
                lines.append(
                    f"| `{name}` | — | — | {_cell(FIELD_DOCS.get(name, 'Lihat manifest/payload'))} |"
                )
        lines.append("")

    planned = [item for item in catalog["datasets"] if item["status"] == "planned"]
    lines += ["## Dataset terencana", "", "| Dataset | Layer | Owner | Path | Grain | Catatan |", "|---|---|---|---|---|---|"]
    if not planned:
        lines.append("| — | — | — | — | — | Tidak ada dataset terencana |")
    for item in planned:
        lines.append(
            f"| `{item['name']}` | {item['layer']} | {item['owner']} | "
            f"`{_cell(item['path'])}` | {_cell(item['grain'])} | {_cell(item.get('note', '—'))} |"
        )

    lines += [
        '',
        '## Gold A6',
        '',
        '| Dataset | Grain / key | Field utama | Catatan |',
        '|---|---|---|---|',
        '| `fact_vehicle_pass` | `event_id` | `camera_id`, `session_id`, `track_id`, `vehicle_class`, `first_seen_ts`, `event_time`, `hour_start`, lokasi kamera | Satu track per sesi; `person` dikecualikan, bicycle tetap dihitung sebagai kendaraan |',
        '| `fact_violation` | `event_id` | `camera_id`, `zone_id`, `rule`, `kind`, `vehicle_class`, `duration_s`, `event_time`, `hour_start`, lokasi kamera | Satu indikasi per event |',
        '| `agg_traffic_15m` | `camera_id` + `window_start` | total kendaraan dan hitungan per kelas | Grain 15 menit |',
        '| `agg_violation_hourly` | `camera_id` + `hour_start` + `rule` + `kind` | `violation_count` | Grain per jam |',
        '| `features_camera_hourly` | `camera_id` + `hour_start` | hitungan kendaraan/pelanggaran, rate, kamera/adm4, cuaca, hari libur, `weather_missing` | Cuaca slot terbaru ≤3 jam; replay lama tanpa forecast menghasilkan `weather_missing=true` |',
    ]
    lines += ["", "## Skema stream (Avro)", ""]
    for schema in avro_schemas:
        lines += [
            f"### `{schema['file']}`",
            "",
            f"{schema.get('doc') or ''}".strip(),
            "",
            f"Record: `{schema.get('namespace')}.{schema.get('name')}`",
            "",
            "| Field | Tipe | Keterangan |",
            "|---|---|---|",
        ]
        for name, type_name in schema["fields"]:
            lines.append(f"| `{name}` | `{type_name}` | {_cell(FIELD_DOCS.get(name, '—'))} |")
        lines.append("")

    lines += [
        "## Catatan",
        "",
        "- Dataset `planned` belum punya data; jangan diklaim sebagai bukti.",
        "- Skema Delta dibaca langsung dari MinIO saat dokumen dibuat; jika tabel belum ada, "
        "daftar field diambil dari `catalog.yaml`.",
        "- Perubahan skema harus disertai kenaikan `schema_version` pada Avro dan "
        "pembaruan katalog.",
        "- `dq_report` memakai format long: satu baris per aturan + satu baris `__dataset__`.",
        "",
    ]
    return "\n".join(lines)


def build_markdown(settings: Settings | None = None) -> str:
    catalog = load_catalog()
    avro = load_avro_schemas()
    delta_schemas: dict[str, list[tuple[str, str, bool]]] = {}
    if settings is not None:
        for item in catalog["datasets"]:
            if item["status"] != "active":
                continue
            fields = _delta_fields(settings, item["path"])
            if fields:
                delta_schemas[item["name"]] = fields
    return render_markdown(catalog, avro, delta_schemas)


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description="Generate docs/data_dictionary.md")
    ap.add_argument("--out", default=str(OUT_PATH))
    ap.add_argument("--no-storage", action="store_true", help="jangan baca skema Delta")
    args = ap.parse_args(argv)

    settings = None if args.no_storage else Settings.from_env()
    markdown = build_markdown(settings)
    path = Path(args.out)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(markdown, encoding="utf-8")
    print(f"ditulis: {path} ({len(markdown)} byte)")
    return 0


if __name__ == "__main__":
    sys.exit(main())
