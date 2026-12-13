# Progres ML Engineer (C1–C8) — 7 Desember 2026

**Peran:** Bagus (C — ML Engineer)  
**Rujukan:** [`docs/rancangan-pipeline/pembagian-tugas.md`](../docs/rancangan-pipeline/pembagian-tugas.md) · [`docs/rancangan-pipeline/pipeline-end-to-end.md`](../docs/rancangan-pipeline/pipeline-end-to-end.md) · [`docs/d1-decisions.md`](../docs/d1-decisions.md)

---

## 1. Ringkasan Status Tugas (C1–C9)

| ID | Tugas | Status Kode & Dokumen | Status Eksekusi Live |
|---|---|---|---|
| **C1** | MLflow server (Postgres schema `mlflow` + MinIO artifact proxy) | **Selesai** | Menunggu container `mlflow` dijalankan di Compose / run `mlflow-hello` |
| **C2** | Feature builder `ml_features_camera_hourly` + label `t+1h` | **Selesai** | Sudah diuji baca A6 + B4 dari MinIO tim (`rows=1, labeled=0`) |
| **C3** | Eksperimen baseline (`seasonal naive t-24h`) vs `HistGradientBoostingRegressor` | **Selesai** | Menunggu minimal 2 jam unik berlabel (≥ 3 jam data traffic) |
| **C4** | MLflow Model Registry `traffic-forecast` (`Staging`/`Production` + git SHA + versi Delta) | **Selesai** | Berjalan otomatis bersama `ml-train` |
| **C5** | Batch inference → Delta `gold/prediction` + sink Postgres `mart.mart_predictions` | **Selesai** | Siap jalan di Delta; sink Postgres menunggu DDL D1 diterapkan |
| **C6** | Validasi input (`status=rejected`) + fallback `< 14 hari` (`status=fallback`) | **Selesai** | Siap diuji dengan `predict-batch --inject-invalid` |
| **C7** | Benchmark ML (`ml-benchmark` → CSV) + `ADR-04-inference.md` | **Selesai** | Menunggu data ≥ 3 jam untuk generate CSV benchmark nyata |
| **C8** | Kontrak serving `mart.mart_predictions`, API `/api/v1/predictions`, & spek panel Streamlit | **Selesai** | Disiapkan di `docs/ml-serving-contract.md` untuk tim serving (IIM) |
| **C9** | Integrasi panel ML di Streamlit & uji alert | **Belum** | Menunggu `D4` (dashboard) dan `D6` (alert) dari IIM |

---

## 2. Rincian yang Sudah Dikerjakan

### 2.1 Infrastruktur & Konfigurasi MLflow (C1)
- Menambahkan service **`mlflow`** (`mlflow==2.22.0`) ke `docker-compose.yml` dengan limit `0.5 CPU / 768M RAM`:
  - **Backend store:** PostgreSQL database `traffic` dengan `?options=-csearch_path%3Dmlflow` (selaras dengan `D1-6` di `001_d1_marts_roles.sql`, mendukung `SVC_MLFLOW_USER` / `SVC_MLFLOW_PASSWORD`).
  - **Artifact store:** MinIO menggunakan mode `--serve-artifacts` ke `s3://${MLFLOW_ARTIFACT_BUCKET}/artifacts` (default `mlflow`).
  - Menyuntikkan `MLFLOW_TRACKING_URI=http://mlflow:5000` ke `prefect-worker`.
- Membuat image MLflow (`platform/mlflow/Dockerfile`), inisialisasi schema idempoten (`platform/mlflow/init_db.py`, `scripts/init_mlflow_db.sh`), serta modul uji koneksi `ml_tracking.py` + flow `mlflow_hello.py` (`mlflow-hello`).

### 2.2 Feature Engineering Anti-Leakage (C2)
- Modul `traffic_platform.features` + flow `build-features` + CLI `features-build` & `features-ls`:
  - **Sumber fleksibel (`--source auto|gold|silver`):** membaca `gold/features_camera_hourly` atau `gold/agg_traffic_15m` + `gold/agg_violation_hourly` (A6 Kesan), atau fallback ke `silver/traffic.vehicle_seen.v1` (filter `vehicle_class != 'person'`, dedup `event_id`) & `silver/traffic.violation.v1`.
  - **Join 3 dimensi (B4 Kayla):** `silver/dim_camera` (`adm4`), `silver/dim_weather` (`merge_asof` ke belakang `tolerance=6h` untuk slot 3 jam BMKG), dan `silver/dim_calendar` (`is_holiday` zona `Asia/Jakarta`).
  - **Lag & label eksak:** `lag_1h_vehicle_count`, `lag_3h_vehicle_count`, `lag_24h_vehicle_count`, `rolling_mean_3h_vehicle_count`, `prev_hour_violation_rate`, dan label **`target_next_hour_vehicle_count`** (`t + 1 jam`) dihitung berbasis lookup timestamp eksak `(camera_id, hour_start ± offset)` agar tidak bergeser saat ada jam kosong.
  - **Anti-bentrok skema A6/A7:** output fitur ber-lag ditulis ke Delta **`gold/ml_features_camera_hourly`** (MERGE by `camera_id, hour_start`) sehingga tidak menimpa `gold/features_camera_hourly` yang dipakai `publish_marts.py`.

### 2.3 Training, Evaluasi Time-Series, & Model Registry (C3 & C4)
- Modul `traffic_platform.ml_train` + flow `train-model` + CLI `ml-train`:
  - **Time-based split 80/20 tanpa shuffle** (berdasarkan timestamp unik `hour_start`) + `TimeSeriesSplit` CV pada data latih.
  - **Baseline vs Kandidat:** membandingkan **Seasonal Naive (`t - 24h`)** dengan **`HistGradientBoostingRegressor`** (`seed=42`, `OrdinalEncoder` untuk `camera_id`, `SimpleImputer(strategy="median", keep_empty_features=True)` agar aman ketika ada kolom cuaca/lag yang seluruhnya `NaN`).
  - Evaluasi pada test set yang sama memakai **MAE, RMSE, dan MAPE** (aman terhadap nilai aktual `0`).
  - Logging 2 run berdampingan ke MLflow beserta parameter, metrik, artifact evaluasi JSON/CSV, `git_commit`, dan versi tabel Delta fitur.
  - Registrasi model ke **`traffic-forecast`** (`Staging` → promosi ke `Production` bila MAE kandidat lebih kecil dari baseline).

### 2.4 Batch Inference, Validasi Input, & Fallback (C5 & C6)
- Modul `traffic_platform.ml_inference` + flow `batch-inference` + CLI `predict-batch` & `predict-ls`:
  - **Validasi input per baris:** mengecek `camera_id`, `hour_start`, `vehicle_count >= 0`, fitur lag non-negatif/finite, rentang `hour_of_day` (`0..23`), `day_of_week` (`0..6`), dan `weather_humidity_pct` (`0..100`). Input invalid tidak menyebabkan crash, melainkan dicatat ke Delta `gold/prediction` dengan **`status = 'rejected'`**, `predicted_count = NULL`, dan `reason`. Flag `--inject-invalid` disediakan untuk uji bukti F-12.
  - **Fallback `< 14 hari`:** jika riwayat kamera kurang dari 14 hari atau belum ada model terdaftar, otomatis memakai baseline seasonal naive dan mencatat **`status = 'fallback'`**.
  - **Keselarasan Postgres D1:** fungsi `publish_predictions_postgres()` menyaring baris valid (`status != 'rejected'`) dan melakukan upsert ke **`mart.mart_predictions`** (`camera_id, hour_start, model_version, predicted_count, predicted_at`) dengan zona waktu `Asia/Jakarta` untuk role `svc_etl`.

### 2.5 Benchmark, ADR-04, & Kontrak Serving (C7 & C8)
- `traffic_platform.ml_benchmark` (`ml-benchmark`): 1 warm-up + 3 pengulangan (§18), menghitung MAE, RMSE, MAPE, serta latensi inference (`infer_p50_ms`, `infer_p95_ms`), ekspor CSV ke `docs/bench/ml_benchmark.csv`.
- [`docs/adr/ADR-04-inference.md`](../docs/adr/ADR-04-inference.md): keputusan arsitektur batch inference per jam, pemilihan model vs baseline, validasi input, dan fallback `< 14 hari`.
- [`docs/ml-serving-contract.md`](../docs/ml-serving-contract.md): kontrak DDL `mart.mart_predictions`, endpoint `GET /api/v1/predictions`, dan spesifikasi 4 elemen panel ML Streamlit untuk IIM.

---

## 3. Penyelarasan Keputusan Teknis Tim (D1 & MinIO)

Selama koordinasi dengan tim (branch `dev` / `001_d1_marts_roles.sql` / `docs/d1-decisions.md`), disepakati:
- **Kolom prediksi:** memakai **`predicted_count`** secara konsisten di Delta `gold/prediction` maupun Postgres `mart.mart_predictions`.
- **Hak akses Postgres:** `svc_mlflow` memiliki schema `mlflow` di database `traffic`; `svc_etl` melakukan upsert ke `mart.mart_predictions` tanpa hak `DELETE` (cleanup retensi oleh akun maintenance terpisah).
- **Retensi `mart.mart_predictions`:** disepakati **180 hari** (mengikuti retensi `gold/prediction` di §5 & `ADR-02`).
- **Akses MinIO (`bagus-rw`):** bucket `traffic` dibaca untuk input A6 + B4, sedangkan output ML dapat diarahkan via `ML_OUTPUT_BUCKET` (`bagus` / `mlflow` sesuai policy MinIO).

---

## 4. Daftar File yang Dibuat / Diubah

**File Baru:**
- `platform/mlflow/Dockerfile` & `platform/mlflow/init_db.py`
- `scripts/init_mlflow_db.sh`
- `platform/src/traffic_platform/ml_tracking.py`
- `platform/src/traffic_platform/features.py`
- `platform/src/traffic_platform/ml_train.py`
- `platform/src/traffic_platform/ml_inference.py`
- `platform/src/traffic_platform/ml_benchmark.py`
- `platform/flows/mlflow_hello.py`
- `platform/flows/build_features.py`
- `platform/flows/train_model.py`
- `platform/flows/batch_inference.py`
- `platform/tests/test_ml_tracking.py`
- `platform/tests/test_features.py`
- `platform/tests/test_ml_pipeline.py`
- `docs/adr/ADR-04-inference.md`
- `docs/ml-serving-contract.md`

**File Diperbarui:**
- `docker-compose.yml`, `.env.example`, `platform/.env.example`
- `platform/pyproject.toml`, `platform/prefect.yaml`, `platform/prefect/Dockerfile`
- `platform/src/traffic_platform/config.py`, `platform/src/traffic_platform/storage.py`

---

## 5. Hasil Verifikasi Sejauh Ini

1. **Unit test lokal (`pytest`):** seluruh test suite platform (`73 passed in 5.45s`) lulus tanpa error, termasuk test split waktu, imputer kolom `NaN`, registrasi MLflow stub, validasi/fallback/rejected inference, sink `mart.mart_predictions`, dan benchmark CSV.
2. **Koneksi & pembacaan MinIO tim (`100.102.224.96:9000`):**
   - `dim-ls.exe` membaca `dim_camera` (`152` baris), `dim_weather` (`111` baris), dan `dim_calendar` (`55` baris).
   - `features-build.exe --source auto` berhasil membaca data Gold A6 (`JGJ-157`, `2026-11-29 15:00 UTC`, `vehicle_count=501`, `violation_count=7`) dan menulis `ml_features_camera_hourly` (`rows=1, labeled=0, version=0`).

---

## 6. Langkah Selanjutnya untuk Penyelesaian Bukti

1. Pastikan `.env` (`ML_OUTPUT_BUCKET=bagus` sesuai policy `bagus-rw`) terhubung ke MinIO & MLflow, lalu jalankan `predict-batch.exe --inject-invalid` dan `mlflow-hello.exe --json`.
2. Setelah data rekaman/stream di A6 bertambah minimal **3 jam berurutan** (≥ 2 jam berlabel), jalankan `features-build.exe`, `ml-train.exe`, dan `ml-benchmark.exe` untuk menghasilkan run MLflow nyata, model `traffic-forecast`, dan `docs/bench/ml_benchmark.csv`.
3. Perbarui `governance/catalog.yaml` dan `docs/evidence.md` (bukti F-11 & F-12), lalu selesaikan **C9** bersama IIM saat dashboard Streamlit (`D4`) & alert (`D6`) siap.
