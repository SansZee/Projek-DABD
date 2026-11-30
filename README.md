# Traffic Violation Mesh — edge CCTV

Ekstraksi **indikasi pelanggaran** dari CCTV ATCS Kota Yogyakarta:
stream HLS → YOLO11 + ByteTrack → evaluasi zona → event JSONL.

Tahap berikutnya: event yang sama dikirim sebagai **Avro ke Kafka**, lalu di-stream
dan di-batch di laptop lain untuk insight (jumlah kendaraan, pelanggaran, jenisnya).

## Struktur

```
edge/
  rules.py              # evaluator aturan (ALLOWED_STOP_ZONE, NO_STOP_ZONE, IGNORE) + self-test
  pipeline.py           # CCTV/klip → aturan → Avro → Kafka
scripts/
  preview.py            # preview 3 kamera: zona + bbox + event
  draw_zones.py         # gambar poligon/kotak zona, gabung ke rules.json
  create_topics.sh      # buat 3 topik Kafka
  cctv_cameras.tsv      # kamera yang dipakai
schema/
  violation.avsc
  vehicle_seen.avsc
docker-compose.yml      # Kafka KRaft + MinIO + Postgres (+ service Spark)
platform/spark/         # job Bronze/Silver + Dockerfile Spark
rules.json              # katalog aturan + geometri zona per kamera
laporan/                # laporan progres + bukti (PNG)
```

`clips/`, `runs/`, dan `*.pt` tidak masuk git (lihat `.gitignore`). Klip bukti dan
output hanya ada di mesin lokal.

## Instalasi

Butuh Python 3.11–3.12 (torch belum mendukung 3.14).

```bash
uv sync          # ~2 GB pertama kali (torch + opencv + ultralytics)
```

Bobot model tidak di-commit. Letakkan `yolo11l.pt` di root repo (default semua
perintah). `yolo11l` dipilih karena jauh lebih baik dari `n` untuk motor malam hari;
tiga worker paralel masih 5,5–6,4 fps di RTX 4050.

Aktifkan filter file besar (sekali per clone):

```bash
git config core.hooksPath .githooks     # tolak file > 5 MB saat commit
```

## Kamera

| ID | Lokasi | Zona |
|---|---|---|
| JGJ-157 | Simpang Jogokariyan V. Selatan | `Z-QUEUE`, `Z-PINGGIR-KIRI`, `Z-TOKO`, `Z-MARKA`, `Z-BIKE-ZONE` |
| JGJ-172 | Simpang Pasar Gading 1 (Timur) | `Z-QUEUE`, `Z-BAHU`, `Z-ZEBRA`, `Z-BELOK-KIRI` |
| JGJ-167 | Simpang Gambiran 2 – Jl. Veteran | `Z-QUEUE`, `Z-BIKE-ZONE`, `Z-PINGGIR-KIRI` |

Semua kamera statis 1280×720 @ 25 fps (bukan PTZ, supaya poligon tetap valid).
Daftar lengkap ada di `scripts/cctv_cameras.tsv`; URL stream dibentuk dari slug Wowza.

## Aturan

- **`ALLOWED_STOP_ZONE`** — poligon area yang **boleh** berhenti (jalur antre).
  Kendaraan jadi indikasi kalau tiga syarat terpenuhi bersamaan: (1) kurang dari 50%
  luas bbox di dalam poligon, (2) diam ≥ 5 detik, (3) ada ≥ 2 kendaraan lain bergerak
  dalam radius 0,25 frame. Syarat ketiga mematikan false positive antrean lampu merah.
- **`NO_STOP_ZONE`** — area terlarang (zebra, garis stop, kotak hijau). Diuji pakai
  **titik tumpu** (tengah-bawah bbox), bukan luas bbox, jadi sudut kosong bbox yang
  miring tidak ikut dihitung. Diam **lebih dari 5 detik** baru dianggap berhenti;
  tanpa syarat arus.
- `Z-BIKE-ZONE` (tempat sepeda berhenti) memakai `NO_STOP_ZONE` dengan
  `exclude_classes: ["person", "bicycle"]`: sepeda/pejalan kaki boleh berhenti,
  motor/mobil/truk/bus yang berhenti di situ melanggar. Kalau beberapa zona
  `NO_STOP_ZONE` bertumpuk, zona **paling kecil** yang dipakai.
- **`IGNORE`** — area yang tidak pernah dinilai (parkiran, trotoar, bahu jalan).
- Semua keluaran berlabel **indikasi**, bukan putusan. Status lampu tidak ada di
  stream, jadi "menerobos merah" tidak bisa dibuktikan.
- `WRONG_WAY` masih todo di evaluator; `draw_zones.py` sudah bisa menggambar panahnya.

Parameter dan zona ada di `rules.json`. Kamera tanpa zona untuk suatu aturan tidak
akan memicunya.

## Menjalankan

```bash
# tanpa Kafka: JSONL yang bentuknya sama dengan record Avro
uv run python edge/pipeline.py --source clips/JGJ-157-day-raw.mp4 \
  --camera JGJ-157 --duration 30 --stride 6 --dry-run \
  --out runs/157-events.jsonl --counts-out runs/157.counts.jsonl

# kirim ke Kafka lokal
uv run python edge/pipeline.py --camera JGJ-157

# laptop edge → broker di laptop data
KAFKA_BOOTSTRAP_SERVERS=192.168.1.20:9092 uv run python edge/pipeline.py --camera JGJ-157
```

Opsi berguna: `--stride 3` (proses tiap frame ke-3), `--conf 0.25`, `--buffer 40`
(detik frame yang disimpan untuk evaluasi), `--interval 1` (detik antar evaluasi).

## Pipeline Kafka + storage

```bash
cp .env.example .env        # ganti password; set HOST_IP ke IP laptop data
docker compose up -d        # Kafka KRaft, MinIO, Postgres
scripts/create_topics.sh    # traffic.violation.v1, traffic.vehicle_seen.v1, traffic.dlq.v1
```

`HOST_IP` dipakai sebagai alamat listener Kafka eksternal, jadi harus IP yang bisa
diakses laptop edge (bukan `127.0.0.1` kalau beda mesin). Untuk pengembangan lokal,
`127.0.0.1` cukup.

MinIO memakai image `bitnamilegacy/minio` karena image resmi MinIO tidak lagi bisa
ditarik publik dari Docker Hub/Quay. Data disimpan di volume `minio-data`
(`/bitnami/minio/data`), API di `127.0.0.1:9000`, konsol di `127.0.0.1:9001`.

## Spark (Bronze/Silver/Gold)

```bash
docker compose build spark      # sekali; jar Delta/Kafka/Avro sudah di-bake
scripts/init_minio.sh
scripts/run_bronze.sh --once    # Kafka -> s3a://traffic/bronze
scripts/run_silver.sh --once    # Bronze -> Silver + DLQ
scripts/import_dimensions.sh    # mirror dimensi B4 dari MinIO Kayla (butuh env read-only)
scripts/run_gold.sh             # Silver + dim_* -> Gold (MERGE, aman rerun)
scripts/run_publish.sh          # Gold -> Postgres mart (upsert idempoten)
scripts/spark_inspect.sh --path s3a://traffic/bronze --group topic
scripts/spark_inspect.sh --path s3a://traffic/gold/agg_traffic_15m --group camera_id
```

Gold A6: `fact_vehicle_pass`, `fact_violation`, `agg_traffic_15m`,
`agg_violation_hourly`, dan `features_camera_hourly`. Join cuaca hanya tersedia
untuk waktu yang tercakup prakiraan BMKG; replay historis yang lebih tua tetap
disimpan dengan `weather_missing=true`.

A7 mempublikasikan mart ke Postgres (`mart.mart_traffic_hourly`,
`mart_violation_hourly`, `mart_camera_daily`, `mart_freshness`) memakai role
`svc_etl`. Isi `SVC_ETL_PASSWORD` di `.env` sebelum menjalankan publish.

Untuk laptop data — alamat internal (`kafka:29092`, `minio:9000`), firewall, dan
aturan lain — baca [`docs/untuk-laptop-data.md`](docs/untuk-laptop-data.md).

## Akses HTTPS lokal (Caddy)

```bash
docker compose up -d caddy
```

- `https://localhost/` — halaman status
- `https://localhost/prefect/` — Prefect UI
- `https://localhost/minio/` — MinIO console

Sertifikat self-signed; gunakan `curl -k` atau terima peringatan browser.

## Preview tiga kamera

Satu jendela 2×2: tiap kamera punya thread dan model sendiri (YOLO + ByteTrack),
zona digambar berwarna, bbox deteksi diberi kelas/`track_id`/confidence, dan event
yang terpicu ditandai lingkaran merah.

```bash
uv run python scripts/preview.py                 # klip lokal, loop, sampai q
uv run python scripts/preview.py --live          # siaran CCTV (butuh jaringan)
uv run python scripts/preview.py --headless --seconds 20   # uji tanpa jendela
```

`q`/Esc keluar. Kalau berat, naikkan `--stride` atau turunkan `--imgsz`; tiga model
`yolo11l` paralel di 640 memang lebih lambat daripada satu kamera.

Catatan: jangan tarik HLS langsung di worker. Terukur `VideoCapture` butuh 4,2 detik
membuka HLS lalu mengeluarkan burst dari buffer; `pipeline.py` menangani reconnect,
tapi MediaMTX tetap lebih stabil untuk produksi.

## Event yang dihasilkan

Satu baris JSON per event (stderr hanya ringkasan):

```json
{"event_id":"JGJ-157/42/stopped/1700000000000","camera_id":"JGJ-157","zone_id":"Z-QUEUE",
 "rule":"ALLOWED_STOP_ZONE","track_id":42,"cls":"car","kind":"stopped",
 "ts":1700000005000,"started_ts":1700000000000,"duration_s":5.0,
 "inside_ratio":0.0,"flow_ratio":0.6,"anchor":[0.51,0.83],"label":"indikasi"}
```

`kind` = `stopped` atau `parked`; `zone_id` menunjukkan zona yang memicu. Zona
`NO_STOP_ZONE` memakai `kind` `stopped` dengan ambang diam > 5 detik.
`track_id` hanya unik dalam satu sesi kamera; restart worker mengulang ID.

## Hitung kendaraan (`vehicle_seen`)

`pipeline.py` mengirim satu pesan `vehicle_seen` per track yang hidup ≥
`defaults.min_track_lifetime_s` (1 detik). Dengan `--dry-run` pesan itu ditulis ke
`--counts-out`:

```bash
uv run python edge/pipeline.py --source clips/JGJ-157-day-raw.mp4 \
  --camera JGJ-157 --dry-run \
  --out runs/157-events.jsonl --counts-out runs/157.counts.jsonl
```

Satu baris = satu track: `session_id`, `track_id`, `vehicle_class`, `first_seen_ts`,
`last_seen_ts`, `frames`, `conf_max`, `anchor_x/y`. `person` ikut tercatat; untuk
hitungan kendaraan filter `vehicle_class != "person"`. Track yang lebih pendek dari
1 detik dibuang dan jumlahnya dilaporkan sebagai `tracks_dropped_short`.

## Menggambar zona

```bash
uv run python scripts/draw_zones.py --camera JGJ-157 --rule ALLOWED_STOP_ZONE \
  --zone-id Z-QUEUE --source clips/JGJ-157-day-raw.mp4 --at 10

uv run python scripts/draw_zones.py --camera JGJ-157 --rule IGNORE --zone-id Z-TOKO

# area terlarang cukup dua sudut (kotak), bukan poligon bebas
uv run python scripts/draw_zones.py --camera JGJ-172 --rule NO_STOP_ZONE \
  --zone-id Z-ZEBRA --source clips/JGJ-172-draw.mp4 --at 5 --rect

uv run python scripts/draw_zones.py --check rules.json   # validasi
uv run python scripts/draw_zones.py --self-test          # tanpa jendela
```

Default adalah **poligon bebas**: klik tiap sudut, `u` membatalkan sudut terakhir,
Enter/klik kanan menutup (minimal 3 titik). `--rect` hanya pintasan kalau memang
mau kotak dua sudut.
`q`/Esc membatalkan. Koordinat disimpan ternormalisasi 0–1.

## Evaluasi offline

```bash
# detections JSONL hasil rekaman lama; --spf = detik sumber per frame diproses
uv run python edge/rules.py --input runs/evidence/day/JGJ-157/detections.jsonl --spf 0.12

uv run python edge/rules.py --self-test
```

## Berikutnya

Output JSONL akan diganti sink Kafka: satu event = satu nilai Avro, key `camera_id`,
skema di `schema/*.avsc` (menyusul bersama `edge/pipeline.py`).

## Laporan

- [Laporan Progres 1 — edge (9 Nov 2026)](laporan/LAPORAN-PROGRESS-1.md)
- [Progres 22 November 2026](laporan/PROGRESS-2026-11-22.md)
