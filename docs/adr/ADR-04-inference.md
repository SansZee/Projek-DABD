# ADR-04 — Metode Inference, Baseline, dan Strategi Fallback ML

- Status: **Accepted**
- Tanggal: 6 Desember 2026
- Pemilik: Bagus (C)
- Rujukan: rencana §10, §18, F-11/F-12, `platform/src/traffic_platform/{features,ml_train,ml_inference}.py`

## Konteks

Komponen ML memprediksi **jumlah kendaraan 60 menit ke depan per kamera** (`target_next_hour_vehicle_count`)
dari data lalu lintas CCTV yang diolah menjadi tabel fitur per jam (`gold/features_camera_hourly`).
Batasan lingkungan yang harus dipenuhi:

1. **Data awal pendek:** kamera CCTV baru merekam secara bertahap dan di-replay; saat awal sistem berjalan, riwayat historis masih jauh di bawah beberapa minggu.
2. **Resource laptop data terbatas:** seluruh platform berjalan di satu mesin Docker Compose (8 vCPU / 16 GB RAM), sehingga model dan inference tidak boleh menuntut GPU atau memory besar.
3. **Kualitas & keamanan keluaran:** input rusak atau tidak masuk akal tidak boleh membuat job gagal diam-diam ataupun menghasilkan angka prediksi palsu.

## Keputusan

### 1. Batch inference per jam, bukan online/real-time inference per frame

Prediksi dijalankan sebagai **batch job per jam** (`batch-inference` di Prefect) yang membaca
`s3://traffic/gold/ml_features_camera_hourly` (diturunkan dari `gold/features_camera_hourly` / `gold/agg_traffic_15m` + dimensi `silver/dim_*`), lalu menulis hasil ke `s3://traffic/gold/prediction`
(Delta Lake) dan `mart.mart_predictions` (Postgres via `svc_etl`). Alasan:

- Horizon prediksi adalah **60 menit ke depan** pada grain `(camera_id, hour_start)`, selaras dengan refresh `dim_weather` BMKG dan `agg_violation_hourly`.
- Tidak menambah beban CPU/latency ke jalur stream Kafka → Spark dan mudah di-rerun/idempoten melalui Delta `MERGE` pada `(camera_id, hour_start, model_version)`.
- Memudahkan audit karena setiap prediksi menyimpan `input_record_id`, `model_version`, `predicted_at`, dan `status`.

### 2. Baseline Seasonal Naive (`t - 24h`) vs Kandidat `HistGradientBoostingRegressor`

- **Baseline:** *seasonal naive* (`lag_24h_vehicle_count`, dengan fallback berjenjang ke `rolling_mean_3h_vehicle_count` → `vehicle_count` jika riwayat < 24 jam). Sederhana, cepat, tanpa training parameter, dan mencerminkan pola harian lalu lintas kota.
- **Kandidat:** `HistGradientBoostingRegressor` (`scikit-learn`) dengan `random_state` tetap dan fitur kalender (`hour_of_day`, `day_of_week`, `is_weekend`, `is_holiday`), cuaca BMKG (`t`, `tp`, `hu`, `ws`), lag `1/3/24` jam, `rolling_mean_3h`, serta `prev_hour_violation_rate`.
- **Alasan memilih `HistGradientBoostingRegressor`:**
  - Menangani `NaN` secara native (penting ketika slot cuaca atau lag awal kosong).
  - Jauh lebih ringan dan cepat untuk data tabular ratusan–puluhan ribu baris dibanding deep learning/LSTM.
- **Evaluasi & promosi:** split berbasis waktu **80/20 tanpa shuffle** plus `TimeSeriesSplit` pada train set. Model kandidat didaftarkan ke MLflow Model Registry (`traffic-forecast`) di stage `Staging`, dan dipromosikan ke `Production` hanya jika `test_mae` mengalahkan baseline pada test set yang sama.

### 3. Validasi Input & Fallback Riwayat < 14 Hari

Setiap baris fitur yang masuk ke `batch_inference` melewati dua gerbang eksplisit:

1. **Validasi input (`status = "rejected"`):** menolak baris jika `camera_id` kosong, `hour_start` invalid, `vehicle_count < 0` / non-finite, `hour_of_day` di luar `0..23`, `day_of_week` di luar `0..6`, `weather_humidity_pct` di luar `0..100`, atau fitur lag bernilai negatif. Baris tetap dicatat ke `gold/prediction` dengan `predicted_count = NULL` dan `reason` agar jejak audit F-12 terjaga.
2. **Fallback riwayat (`status = "fallback"`):** jika rentang riwayat kamera `< 14 hari` atau belum ada model terdaftar di MLflow, inference otomatis memakai **baseline seasonal naive** (`model_version = "baseline-seasonal-naive"`) dan mencatat alasannya.
3. **Normal (`status = "ok"`):** input valid + riwayat `>= 14 hari` + model kandidat tersedia.

## Alternatif yang Ditolak

| Alternatif | Alasan tidak dipakai |
|---|---|
| Online inference REST per event di FastAPI | Overkill untuk horizon 1 jam; menambah latency serving dan duplikasi komputasi lag |
| LSTM / Transformer time-series | Data awal terlalu pendek, butuh GPU/RAM lebih besar, dan rawan overfit |
| Membuang baris invalid diam-diam | Melanggar F-12; kegagalan input harus teramati lewat `status = 'rejected'` |
| Selalu memakai model ML tanpa ambang 14 hari | Saat data baru 1–3 hari, model gradient boosting tidak punya pola musiman cukup stabil |

## Konsekuensi

**Positif**
- Pipeline ML ringan (CPU-only, milidetik per batch), deterministik, dan mudah diulang.
- Selalu ada prediksi aman bahkan di hari pertama deployment berkat fallback baseline.
- Auditabilitas penuh: git SHA, versi Delta `features_camera_hourly`, MLflow `run_id`, dan status baris tersimpan.

**Negatif / risiko**
- Pada 14 hari pertama, dashboard menampilkan `status = 'fallback'` dengan akurasi sebatas baseline (didokumentasikan jujur di laporan ML; replay klip nyata dipakai untuk memperkaya histori).
- Model perlu retrain mingguan (`train_model`) seiring bertambahnya rekaman kamera baru.

## Hal yang Masih Terbuka

1. Penambahan kamera edge baru selain `JGJ-157`, `JGJ-167`, `JGJ-172` akan memanfaatkan `OrdinalEncoder` unknown handling hingga retrain berikutnya.
2. Threshold alert untuk rasio `rejected` tinggi di tabel `prediction` dapat disinkronkan dengan Prometheus/Alertmanager pada fase integrasi ops (`C9`).
