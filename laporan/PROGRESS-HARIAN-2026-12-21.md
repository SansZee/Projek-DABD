# Progres Projek DABD — 21 Desember 2026

## Ringkasan

Hari ini alur *end-to-end* live berhasil disambungkan lintas laptop melalui
Tailscale dengan topologi:
- **Laptop Kesan (`100.102.224.96:9092`)** — streaming edge CCTV & Kafka broker.
- **Laptop IIM (`100.88.120.107`)** — MinIO, Spark jobs, PostgreSQL mart/ops,
  FastAPI, Dashboard Streamlit **Dark Command Center**, dan stack observability.
- **Laptop Bagus (`100.112.209.9`)** — ML pipeline & publisher prediksi ke
  `mart.mart_predictions`.

Semua perubahan kode dashboard dan binding port Postgres telah di-commit ke
`dev` dan dipush ke `origin/dev` serta `origin/main` (commit `5dd0078`).

## Pekerjaan dan hasil

### 1. Pipeline live Kafka Kesan → Gold → Postgres mart (IIM)

- Koneksi broker Kafka Kesan (`100.102.224.96:9092`) terverifikasi aktif dan
  mengalirkan event real-time dari kamera `JGJ-157`, `JGJ-167`, dan `JGJ-172`.
- Spark Bronze (`--checkpoint s3a://traffic/checkpoints/bronze_kesan`) menarik
  backlog hingga offset `91019` (`traffic.vehicle_seen.v1`) dan `1743`
  (`traffic.violation.v1`), `maxOffsetsBehindLatest=0`.
- Spark Silver memproses `26.222` baris `vehicle_seen` dan `348` baris
  `violation`.
- Spark Gold menghasilkan `fact_vehicle_pass` (`17.630`), `fact_violation`
  (`349`), `agg_traffic_15m` (`43`), `agg_violation_hourly` (`25`), dan
  `features_camera_hourly` (`13`).
- `publish_marts.py` mengisi Postgres lokal IIM: `mart_traffic_hourly` (`13`),
  `mart_violation_hourly` (`25`), `mart_camera_daily` (`4`), dan
  `mart_freshness` (`5`).
- Rekap harian 21 Desember 2026:
  - `JGJ-172`: `7.554` kendaraan · `144` pelanggaran (`1,91%`)
  - `JGJ-157`: `6.091` kendaraan · `114` pelanggaran (`1,87%`)
  - `JGJ-167`: `3.977` kendaraan · `90` pelanggaran (`2,26%`)

### 2. Akses Postgres Tailscale & Integrasi ML Bagus (`C2`–`C7`, `F-12`, `F-19`)

- `docker-compose.yml` diperbarui memakai `${POSTGRES_HOST_IP:-127.0.0.1}:5432:5432`,
  dengan `POSTGRES_HOST_IP=100.88.120.107` di `.env` (gitignored).
- Dibuat role *least-privilege* `svc_ml_publish` (tanpa superuser/inherit);
  uji TCP membuktikan `SELECT/INSERT/UPDATE` diizinkan hanya pada
  `mart.mart_predictions`, sedangkan `SELECT` `mart_traffic_hourly` dan `DELETE`
  `mart_predictions` ditolak.
- Bagus berhasil mem-publish **15 baris prediksi nyata** (`JGJ-157`, `JGJ-167`,
  `JGJ-172`, `10:00–14:00 WIB`, model `baseline-seasonal-naive`,
  `is_fallback=true`) ke `mart.mart_predictions` di `100.88.120.107:5432`.
- `GET /api/v1/predictions` mengembalikan HTTP 200 (`count=3` terbaru /
  `count=15` rentang 15–21 Des). Target terbaru `14:00 WIB`:
  `JGJ-157=1.055,33`, `JGJ-167=662,67`, `JGJ-172=1.256,67`.
- Bukti ML live Bagus dan `docs/bench/ml_benchmark.csv` sudah ditarik dari
  `origin/dev` (commit `4b2c131`).

### 3. Data Quality live & `publish-ops` (`B6`, `B7`, `F-08`, `F-09`)

- `python -m traffic_platform.dq` (`run dq-20261221T062338634693`) lulus **6/6
  dataset `pass`** dengan 0 kegagalan aturan `error`:
  - `dim_camera` (`152`): `pass` *(warn: `adm4_coverage` 20/152)*
  - `dim_weather` (`54`): `pass`
  - `dim_calendar` (`55`): `pass`
  - `violation` (`349`): `pass` *(warn: `event_time_window` 1/349 dari 13 Des)*
  - `vehicle_seen` (`26.232`): `pass`
  - `cross_dataset_facts` (`13`): `pass`
- `python -m traffic_platform.publish_ops` mem-publish `ops.pipeline_runs` (`4`
  baris) dan `ops.dq_report` (`101` baris total; `40` baris pada 21 Des).
- `GET /api/v1/quality?date=2026-12-21` mengembalikan HTTP 200 (`6/6` pass,
  `5` baris freshness).

### 4. Desain Ulang Dashboard Dark Command Center (`D4`, `F-13`)

- [platform/dashboard/app.py](../platform/dashboard/app.py) dirancang ulang
  dengan tema Slate Navy + Cyan / Coral / Amber: hero banner, kartu KPI elevated,
  3 grafik Altair interaktif transparan, tabel rekap kamera (`mart_camera_daily`),
  distribusi jenis pelanggaran, Panel Prediksi ML, serta rincian DQ per dataset,
  temuan rule warning/gagal, dan expander 34 aturan DQ.
- Perbaikan `sys.path` untuk menjalankan `streamlit run dashboard/app.py` di
  dalam container `traffic-dashboard` dan penggantian `use_container_width=True`
  ke `width="stretch"`.
- Seluruh panel live sudah diverifikasi langsung di browser user pada
  `https://localhost/`.

### 5. Observability (`F-14`)

- Stack observability lokal (`traffic-grafana` `127.0.0.1:3000`, Prometheus
  `127.0.0.1:9090`, Loki, Promtail, Alertmanager, cAdvisor, exporters) sudah
  dinyalakan ulang dengan `--no-build`.
- Port exporter pada mesin Kesan (`9100`, `9182`, `9308`, `8080`) terdeteksi
  masih tertutup sehingga monitoring hardware Kesan belum ditambahkan agar tidak
  memicu alert `ServiceDown`.

## Validasi

- `pytest --cov=traffic_platform`: **134 passed, 55 warnings, coverage 64%**
  (`3336` stmts, `1196` miss) — `platform/evidence/f18/coverage-20261221.txt`.
- `dashboard/ui_check.py` (AppTest di `traffic-dashboard:local`): **2/2 OK**
  tanpa warning.
- Seluruh endpoint API (`/health`, `/traffic`, `/violations`, `/camera-daily`,
  `/predictions`, `/quality`) mengembalikan **HTTP 200**.

## Commit dan kondisi repository

- Commit: `5dd0078` — `feat(dashboard): redesign dark command center UI with DQ breakdown and configurable Postgres bind` (`docker-compose.yml`, `platform/dashboard/app.py`).
- Branch `dev`, `origin/dev`, `main`, dan `origin/main` sinkron di `5dd0078`
  sebelum pembaruan dokumen/bukti ini.

## Hal yang masih tertunda

- Skrip & rekaman video demo 10 menit (`F-20`).
- Bukti `DESCRIBE HISTORY`/schema evolution (`F-07`), log uji restart Kafka
  penuh (`F-04`), dan snapshot `pg-backup` terbaru pasca data live 21 Des (`F-17`).
- Opsional: monitoring `kafka-exporter` ke broker Kesan (`100.102.224.96:9092`)
  dan `node_exporter` di mesin Kesan (`100.102.224.96:9100`).
- Opsional lanjutan: re-run tracking MLflow ke server bersama setelah data
  observasi lintas jam ≥14 hari.

## Bukti terkait

- [Live E2E 21 Des](../platform/evidence/live-e2e-20261221.txt)
- [ML live C2–C7](../platform/evidence/ml-live-20261221.txt)
- [ML benchmark CSV](../docs/bench/ml_benchmark.csv)
- [Coverage terbaru 21 Des](../platform/evidence/f18/coverage-20261221.txt)
- [Peta requirement](../docs/coverage.md)
- [Indeks bukti](../docs/evidence.md)
- [Testing & coverage](../docs/testing.md)
- [Daftar pending](../docs/pending.md)
