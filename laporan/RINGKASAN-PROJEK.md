# Ringkasan Projek — Traffic Violation Mesh (DABD)

Diperbarui: **21 Desember 2026** (WIB)

Dokumen ini merangkum arsitektur, progres yang sudah dikerjakan tim (Kesan, Kayla, Bagus, IIM), *tech stack* yang digunakan, serta evaluasi pemenuhan requirement **`F-01` sampai `F-10`** *(dilengkapi ringkasan `F-11`–`F-20` sebagai pelengkap)*.

---

## 1. Gambaran Umum

**Traffic Violation Mesh** adalah platform data *end-to-end* untuk mendeteksi **indikasi pelanggaran lalu lintas** dan menghitung volume kendaraan secara *near real-time* dari siaran CCTV ATCS Kota Yogyakarta (`JGJ-157`, `JGJ-167`, `JGJ-172`), menggabungkannya dengan data batch eksternal (registry kamera ATCS, prakiraan cuaca BMKG, kalender libur), lalu menyajikannya melalui:
- Arsitektur **Medallion Lakehouse** (*Bronze → Silver → Gold*) berbasis Delta Lake & MinIO,
- **Serving Mart** PostgreSQL + **FastAPI** berautentikasi JWT/RBAC,
- **Dashboard Streamlit** (*Dark Command Center*) + cuaca real-time BMKG,
- **Machine Learning Pipeline** (MLflow, *baseline* vs *HistGradientBoosting*, *batch inference*), dan
- **Observability Stack** (Prometheus, Alertmanager, Loki, Promtail, Grafana).

### Topologi Live Lintas Laptop (Tailscale)

```mermaid
flowchart LR
    CCTV["CCTV ATCS Yogyakarta\n(JGJ-157 / JGJ-167 / JGJ-172)"] --> EDGE["Edge YOLO11 + ByteTrack\n(edge/pipeline.py)"]
    EDGE -->|Avro| KAFKA["Laptop Kesan\n100.102.224.96:9092\nKafka KRaft"]
    KAFKA --> SPARK["Spark Streaming & Batch\n(Bronze -> Silver -> Gold)"]
    BATCH["Batch Sources\n(ATCS, BMKG, Kalender)"] --> PREFECT["Prefect Flows\n(dim_* & DQ)"]
    PREFECT --> MINIO["MinIO Lakehouse\n(Delta Lake)"]
    SPARK --> MINIO
    MINIO --> PG["Laptop IIM\n100.88.120.107:5432\nPostgreSQL 16 (mart & ops)"]
    ML["Laptop Bagus\n100.112.209.9\nML Batch Inference"] -->|svc_ml_publish| PG
    PG --> API["FastAPI + JWT/RBAC\n(Caddy HTTPS :443)"]
    API --> DASH["Streamlit Dashboard\nDark Command Center"]
    BMKG["BMKG Public API"] --> DASH
```

---

## 2. Ringkasan Apa Saja yang Sudah Dikerjakan

### A. Edge & Streaming (Kesan — `A1`–`A9`)
- Pipeline deteksi kendaraan & aturan zona (`ALLOWED_STOP_ZONE`, `NO_STOP_ZONE`, `IGNORE`) dengan **YOLO11l + ByteTrack** di `edge/pipeline.py` dan `edge/rules.py`.
- Skema **Avro** (`schema/violation.avsc`, `schema/vehicle_seen.avsc`) & 3 topik Kafka berpartisi 3 (`traffic.vehicle_seen.v1`, `traffic.violation.v1`, `traffic.dlq.v1`) berjalan *live* di laptop Kesan (`100.102.224.96:9092`).
- Job Spark Lakehouse: `bronze_stream.py`, `silver_stream.py` (watermark, dedup `event_id`, DLQ), `build_gold.py` (`fact_*`, `agg_*`, `features_camera_hourly`), dan `publish_marts.py` (upsert idempoten ke PostgreSQL).
- Benchmark stream (`docs/bench/stream.csv`) serta `ADR-01` & `ADR-03`.

### B. Batch, Orkestrasi, DQ & Governance (Kayla — `B1`–`B9`)
- Verifikasi & ingest 3 sumber batch nyata (ATCS 152 kamera, cuaca BMKG, kalender) beserta manifest checksum & uji rerun idempoten (`B1`, `B3`).
- Prefect server + worker & flow dimensi Silver SCD-1 (`dim_camera`, `dim_weather`, `dim_calendar`) serta backfill `--start/--end` (`B2`, `B4`, `B5`).
- Engine **Data Quality (DQ)** dengan 34 aturan di 6 dataset, quarantine, threshold gate, serta `publish_ops.py` ke `ops.dq_report` & `ops.pipeline_runs` (`B6`, `B7`).
- Katalog dataset (`governance/catalog.yaml`), lineage JSON per `run_id`, kamus data (`docs/data_dictionary.md`), backup & restore drill MinIO/Postgres (`B8`, `B9`), `ADR-02` & `ADR-05`.

### C. Machine Learning (Bagus — `C1`–`C9`)
- MLflow tracking server (`2.22.0`) dengan backend PostgreSQL schema `mlflow` & artifact MinIO (`C1`).
- Feature builder `ml_features_camera_hourly`, eksperimen *baseline* (`baseline-seasonal-naive`, MAE `323,17`) vs kandidat (`HistGradientBoostingRegressor`, MAE `592,00`) pada data Kafka live, registrasi model `traffic-forecast` v1 `Staging`, serta uji validasi/fallback/rejected (`C2`–`C6`).
- Benchmark ML (`docs/bench/ml_benchmark.csv`) & `ADR-04`.
- **Integrasi live 21 Des:** 15 baris prediksi nyata (`JGJ-157`, `JGJ-167`, `JGJ-172`, `10:00–14:00 WIB`, mode `fallback`) berhasil di-publish langsung ke `mart.mart_predictions` di Postgres IIM (`100.88.120.107:5432`) melalui role terbatas `svc_ml_publish`.

### D. Serving, Dashboard, Security & Observability (IIM — `D1`–`D7`)
- DDL & ACL PostgreSQL (`platform/migrations/001`–`007`): schema `mart` & `ops`, role terisolasi (`svc_etl`, `svc_api`, `svc_mlflow`, `svc_prefect`, `svc_retention`, `svc_monitor`, `svc_alert_receiver`, dan role khusus **`svc_ml_publish`**).
- **FastAPI** (`/api/v1/traffic`, `/violations`, `/camera-daily`, `/predictions`, `/quality`, `/health`, `/metrics`, OpenAPI) dengan autentikasi **JWT HS256 RBAC** (`admin`, `operator`, `viewer`) + audit fail-closed `ops.api_audit`.
- **Caddy** reverse proxy HTTPS (`443`, TLS internal) dengan port map & access matrix.
- **Dashboard Streamlit (*Dark Command Center*)** di `platform/dashboard/app.py`:
  - Hero banner, 4 KPI utama, grafik area interaktif Altair (kendaraan & indikasi pelanggaran per jam),
  - Tabel **Rekap Harian Kamera (`mart_camera_daily`)** & **Distribusi Jenis Pelanggaran**,
  - **Panel Prediksi ML** (badge mode, KPI prediksi jam target, perbandingan Aktual vs Prediksi),
  - **Kondisi Cuaca Terkini (BMKG live)** per kode `adm4` kamera aktif (cache 15 menit),
  - **Freshness & Kualitas Data (DQ)** (ringkasan per dataset, temuan warning/gagal, expander 34 aturan DQ).
- **Observability Stack**: Prometheus, Alertmanager + webhook `alert-receiver`, Loki, Promtail, Grafana (`127.0.0.1:3000`), cAdvisor, serta exporter Kafka/Postgres/Pipeline/Stream-lag/Node.
- **Script Operasional Harian**: `scripts/refresh_live.ps1` (tarik data baru → Silver → Gold → Publish Mart, opsi `-IncludeDQ`) dan `scripts/refresh_dq.ps1` (DQ + `publish_ops`).

### Hasil Data Live Terbaru (per `21 Desember 2026`, `14:06 WIB`)
- **`mart.mart_traffic_hourly`**: **19 baris** *(terbaru `2026-12-21 14:00 WIB`)*
- **`mart.mart_violation_hourly`**: **33 baris** *(terbaru `2026-12-21 14:00 WIB`)*
- **`mart.mart_camera_daily`**: **4 baris** (3 kamera hari ini + 1 sampel lama 13 Des)
- **`mart.mart_predictions`**: **15 baris** *(3 kamera × 5 jam `10:00–14:00 WIB`, model `baseline-seasonal-naive`)*
- **DQ terbaru (`dq-20261221T070649230345`)**: **`6/6` dataset `pass`** (`vehicle_seen` **39.371**, `violation` **567**, `cross_dataset_facts` **19**, `dim_camera` **152**, `dim_weather` **54**, `dim_calendar` **55**); 2 temuan `warn` non-blocking (`adm4_coverage` 20/152 & `event_time_window` 1/567).
- **Testing & Coverage**: **`134 passed`, 55 warnings, coverage `64%`** (`docs/testing.md`); `ui_check.py` **`2/2 OK`** tanpa warning.

---

## 3. Tech Stack yang Digunakan

| Kategori | Teknologi / Versi | Peran |
|---|---|---|
| **Bahasa & Package** | Python `3.11–3.12`, `uv` | Runtime edge, platform, ML, dashboard, & manajemen dependensi |
| **Edge & Computer Vision** | `ultralytics` (YOLO11l), ByteTrack, `opencv-python` | Deteksi objek, tracking kendaraan, & evaluasi zona CCTV |
| **Streaming & Serialisasi** | Apache Kafka KRaft `3.9.0`, Avro (`fastavro`, `confluent-kafka`) | Broker event streaming & skema event schemaless |
| **Lakehouse & Processing** | Apache Spark `3.5.1`, Delta Lake `3.2`, MinIO (`bitnamilegacy/minio`), Hadoop-AWS (`s3a://`), `deltalake` | Penyimpanan Bronze/Silver/Gold, streaming dedup/DLQ, MERGE ACID |
| **Orkestrasi & Governance** | Prefect `3.9.5`, YAML catalog, JSON Lineage, `pg_dump`, `mc mirror` | Flow batch, retry, DQ, katalog, lineage, backup & restore |
| **Machine Learning** | MLflow `2.22.0`, `scikit-learn` (`HistGradientBoostingRegressor`), `pandas`, `numpy` | Tracking eksperimen, registry model, *feature engineering*, & *batch inference* |
| **Database & Serving** | PostgreSQL `16`, FastAPI, JWT HS256 (`PyJWT`), `psycopg` | Mart serving, tabel `ops`, API terautentikasi RBAC & audit |
| **Dashboard & Reverse Proxy** | Streamlit (`>=1.42,<2`), Altair, Caddy `2-alpine` | UI analitik *Dark Command Center*, cuaca BMKG, & TLS HTTPS (`443`) |
| **Observability** | Prometheus `v3.2.1`, Alertmanager `v0.28.1`, Grafana `11.5.2`, Loki `3.4.2`, Promtail `3.4.2`, cAdvisor `v0.52.1`, Node/Kafka/Postgres Exporter | Metrik, log JSON terstruktur (`run_id`), alerting, & dashboard operasi |
| **Jaringan & Testing** | Tailscale, `pytest`, `pytest-cov`, Streamlit `AppTest` | Jaringan privat lintas laptop, unit test, coverage, & UI check |

---

## 4. Evaluasi Pemenuhan Requirement **`F-01` – `F-10`**

Status jujur mengikuti [docs/coverage.md](file:///d:/A%20iim/KULIAH/SEM%205/DABD/Tugas/Projek/Projek-DABD/docs/coverage.md): **`7 selesai`, `3 sebagian`, `0 belum`**.

| Req | Deskripsi Singkat | Owner | Status | Alasan & Bukti Utama |
|---|---|---|---|---|
| **F-01** | Compose + inventory port/volume + log deploy + healthcheck | Kesan | **sebagian** | Compose multi-profile sehat (`kafka`, `minio`, `postgres`, `prefect`, `mlflow`, `api`, `dashboard`, `caddy`, `observability`) + healthcheck aktif. **Yang kurang:** dokumentasi inventory volume formal masih pending. |
| **F-02** | Flow ingest batch + manifest checksum + rerun snapshot | Kayla | **selesai** | Ingest 3 sumber nyata (ATCS, BMKG, kalender) dengan manifest checksum & rerun `skipped_existing`. Bukti: `docs/batch-sources.md`, `platform/evidence/b1/`, `platform/evidence/b3/`. |
| **F-03** | Kode transform + uji rerun/backfill | Kayla | **selesai** | Dimensi Silver SCD-1 (`dim_camera`, `dim_weather`, `dim_calendar`) & backfill 2× identik (`sha256` sama). Bukti: `platform/evidence/b4/`, `platform/evidence/b5/`. |
| **F-04** | Producer/consumer + config topik + lag + log restart | Kesan | **sebagian** | Topik 3 partisi & producer Avro aktif *live* di `100.102.224.96:9092` (lag catch-up `0`). **Yang kurang:** rekaman log uji restart broker/consumer Kafka penuh belum dihimpun. |
| **F-05** | Watermark/dedup/DLQ + query before/after | Kesan | **selesai** | Uji duplikat `event_id` & record Avro rusak ke DLQ lulus; live Silver 21 Des memproses `39.371` `vehicle_seen` & `567` `violation`. Bukti: `platform/spark/silver_stream.py`, `platform/evidence/live-e2e-20261221.txt`. |
| **F-06** | Struktur Delta 3 layer (`Bronze`/`Silver`/`Gold`) + query per layer | Kesan | **selesai** | Seluruh layer terisi nyata dari Kafka Kesan di MinIO lokal IIM (`fact_vehicle_pass`, `fact_violation`, `agg_traffic_15m`, `agg_violation_hourly`, `features_camera_hourly`). Bukti: `platform/evidence/live-e2e-20261221.txt`. |
| **F-07** | `DESCRIBE HISTORY` + demo `MERGE` + schema evolution | Kesan/IIM | **sebagian** | `MERGE` idempoten sudah berjalan pada `dim_*` dan Gold. **Yang kurang:** artefak output `DESCRIBE HISTORY` dan demo *schema evolution* belum dihimpun. |
| **F-08** | Report DQ + quarantine + threshold | Kayla | **selesai** | DQ live `dq-20261221T070649230345`: **6/6 dataset `pass`**, 34 aturan, 2 temuan `warn` non-blocking, quarantine 20 baris, `cross_dataset_facts` 19/19 pass. Bukti: `docs/dq.md`, `platform/evidence/b6/`, `platform/evidence/live-e2e-20261221.txt`. |
| **F-09** | `catalog.yaml` + `lineage/{run_id}.json` + `publish-ops` | Kayla | **selesai** | `governance/catalog.yaml` valid, lineage JSON per run tersedia, `publish_ops` mem-publish `ops.pipeline_runs` (`4`) & `ops.dq_report` (`141`). Bukti: `platform/evidence/b7/`, `lineage/`. |
| **F-10** | DDL mart + OpenAPI + contoh 200/400/401/403 | IIM | **selesai** | Seluruh tabel `mart.*` terisi data live 21 Des + 15 prediksi ML Bagus; `/health`, `/traffic`, `/violations`, `/camera-daily`, `/predictions`, `/quality` HTTP 200 & smoke 401/403/200 lulus; role `svc_ml_publish` teruji least-privilege. Bukti: `platform/evidence/live-e2e-20261221.txt`, `platform/evidence/f16/`. |

### Ringkasan Singkat `F-11` – `F-20` (Pelengkap)
- **Sudah `selesai`:** `F-12` (batch inference + 15 baris `mart_predictions` nyata), `F-13` (dashboard live + AppTest 2/2 OK), `F-14` (observability stack), `F-15` (alert firing→resolved), `F-16` (JWT/RBAC/audit/access matrix/`svc_ml_publish`), `F-18` (134 passed / 64% coverage), `F-19` (benchmark stream & ML CSV + ADR).
- **Masih `sebagian`:** `F-11` (tracking MLflow pada data 3 jam lokal Bagus), `F-17` (backup/restore MinIO & Postgres lama sudah lulus; disarankan ulangi `pg-backup` pasca data 21 Des), `F-20` (skrip & video demo 10 menit belum dibuat).

---

## 5. Checklist Terakhir Sebelum Submit / Demo

1. **Tutup 3 item `sebagian` di `F-01`–`F-10`:**
   - **`F-01`:** tambahkan daftar/inventory volume Docker Compose (`docker volume ls`).
   - **`F-04`:** rekam log singkat uji restart consumer/broker Kafka.
   - **`F-07`:** simpan output `DESCRIBE HISTORY` dari salah satu tabel Delta & contoh *schema evolution*.
2. **Penutup `F-17` & `F-20`:** jalankan `pg-backup` terbaru pasca data live 21 Des, lalu rekam video demo 10 menit menggunakan dashboard live `https://localhost/` dan Grafana `http://127.0.0.1:3000`.
3. **Catatan opsional observability:** bila ingin memantau CPU/RAM/Disk laptop Kesan di Grafana, minta Kesan menjalankan `node_exporter` pada `100.102.224.96:9100` (saat ini port tersebut masih tertutup).

---

## Tautan Referensi
- [Peta Requirement (`docs/coverage.md`)](../docs/coverage.md)
- [Indeks Bukti (`docs/evidence.md`)](../docs/evidence.md)
- [Testing & Coverage (`docs/testing.md`)](../docs/testing.md)
- [Bukti Live E2E 21 Des](../platform/evidence/live-e2e-20261221.txt)
- [Bukti ML Live C2–C7](../platform/evidence/ml-live-20261221.txt)
- [Laporan Harian 21 Des](PROGRESS-HARIAN-2026-12-21.md)
