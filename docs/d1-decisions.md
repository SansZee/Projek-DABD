# D1 — Lembar Keputusan

Status: **kontrak teknis disepakati tim per 6 Desember 2026**. Persetujuan dosen
untuk batas penerimaan F-07/F-10 masih perlu dikonfirmasi.
Tanggal usulan awal: 1 Desember 2026; keputusan diperbarui 6 Desember 2026.
Rujukan: `platform/migrations/README.md` baris 34–45, `001_d1_marts_roles.sql`,
`002_ops_tables.sql`, `platform/spark/build_gold.py`, `platform/spark/publish_marts.py`.

Tujuan: mencatat keputusan kontrak, migrasi, role/ACL, dan retensi D1 yang menjadi
dasar implementasi. Jangan menerapkan migrasi ke Postgres bersama sebelum target
database, backup, dan akses privatnya disetujui.

| ID | Keputusan | Hasil yang disepakati | Status |
|---|---|---|---|
| D1-1 | Mart source mapping, grain, kolom | lihat §1 | Disepakati Kesan, Kayla, Bagus, IIM |
| D1-2 | Timezone `hour_start`/`date` | `Asia/Jakarta` | Disepakati |
| D1-3 | Arti `violation_rate` | rasio 0–1; `NULL` saat penyebut nol di mart | Disepakati |
| D1-4 | `mart_predictions`: histori vs terbaru | terbaru per PK; histori lengkap di Gold | Disepakati Bagus + IIM |
| D1-5 | Kontrak prediction C5 | `predicted_count`; Bagus menulis Gold, `svc_etl` publish mart | Disepakati |
| D1-6 | Skema `mlflow`/`prefect` | MLflow memakai schema `mlflow` di Compose; Prefect tetap SQLite untuk demo | Disepakati |
| D1-7 | `pipeline_runs` + `dq_report` | owner Kayla; migrasi `002`; schema `ops` | Disepakati; validasi lokal sebelumnya lulus |
| D1-8 | Definisi F-07 | F-07 = bukti Delta; DDL Postgres = F-10 | Disepakati tim; konfirmasi dosen masih pending |
| D1-9 | `dim_camera` di Postgres + FK | tidak; dimensi tetap di Delta, tanpa FK | Disepakati |
| D1-10 | Refresh dan retensi | publish 15 menit; maintenance bulanan; retensi per mart di §10 | Disepakati |
| D1-11 | Role cleanup | `svc_retention` non-superuser; tanpa DELETE untuk `svc_etl` | Disepakati |

## 1. D1-1 — Mart source mapping dan grain

Empat mart pertama sesuai implementasi A7. `mart_predictions` menunggu Gold C5 dari
Bagus; kontrak kolom prediksinya sudah disepakati.

| Mart | Sumber | Grain | Kolom |
|---|---|---|---|
| `mart.mart_traffic_hourly` | `gold/features_camera_hourly` | `camera_id`, `hour_start` | `camera_id`, `hour_start`, `vehicle_count` |
| `mart.mart_violation_hourly` | `gold/agg_violation_hourly` | `camera_id`, `hour_start`, `rule`, `kind` | + `count` (dari `violation_count`) |
| `mart.mart_camera_daily` | agregasi `gold/fact_vehicle_pass` + `gold/fact_violation` per `camera_id`, `event_date` | `camera_id`, `date` | `vehicles`, `violations`, `violation_rate` |
| `mart.mart_predictions` | `gold/prediction` (C5, belum ada) | `camera_id`, `hour_start`, `model_version` | `predicted_count`, `predicted_at` |
| `mart.mart_freshness` | `max(event_time)` Silver/Gold + `max(hour_start)` fitur | `dataset` | `max_event_ts`, `updated_at` |

Bukti: `publish_marts.py` (`build_frames`, baris 45–110) dan `001_d1_marts_roles.sql`
(baris 78–118) sudah cocok. A7 saat ini menulis 4 mart; `mart_predictions` menyusul C5.

## 2. D1-2 — Timezone

Keputusan: **`Asia/Jakarta`** untuk `hour_start` dan penentuan `date`.

- A6: `spark.sql.session.timeZone = Asia/Jakarta` (`build_gold.py` baris 218).
- A7: koneksi Postgres memakai `options=-c timezone=Asia/Jakarta` (baris 138).
- Nilai `datetime` dari Spark yang dikumpulkan ke Python diberi timezone UTC
  sebelum di-bind ke `TIMESTAMPTZ`, agar Postgres tidak menafsirkan datetime
  naive sebagai WIB dan menggeser instan 7 jam.
- Dimensi: `dim_weather.local_datetime` disimpan sebagai timestamp lokal WIB;
  `dim_calendar.date` adalah tanggal kalender lokal.
- `hour_start` disimpan `TIMESTAMPTZ` (instan), `date` disimpan `DATE` (tanggal WIB).
- Jakarta tidak memakai DST, jadi tidak ada ambiguitas.

## 3. D1-3 — Arti `violation_rate`

Keputusan:

- Nilai berupa **rasio 0–1**, bukan persen.
- Di `mart_camera_daily`: `NULL` jika `vehicles = 0` (tidak terdefinisi).
- Di fitur ML `features_camera_hourly`: tetap `0.0` jika `vehicle_count = 0`, karena model
  butuh angka; perbedaan ini dicatat di data dictionary.
- API/dashboard menampilkan `NULL` sebagai “n/a”, bukan 0.

Perbedaan dengan fitur ML disengaja: fitur memakai `0.0` agar input model numerik,
sedangkan mart memakai `NULL` agar “tidak ada kendaraan” tidak disamakan dengan
“tidak ada pelanggaran”. Constraint Postgres membatasi rate mart ke rentang 0–1.

## 4. D1-4 — `mart_predictions`: histori atau terbaru

Keputusan: **terbaru saja per (`camera_id`, `hour_start`, `model_version`)**, sesuai PK
D1. Setiap publish meng-update `predicted_count`/`predicted_at`.

Histori lengkap tetap tersimpan di `gold/prediction` (append) dan MLflow. Jika nanti
dashboard butuh riwayat, buat tabel terpisah, bukan mengubah PK D1.

## 5. D1-5 — Penulis `prediction` C5

Keputusan:

- **Bagus** memiliki logika training + batch inference dan menulis `gold/prediction`.
- Publish ke `mart.mart_predictions` memakai pola A7 dengan role **`svc_etl`**
  (insert/update mart), bukan `svc_mlflow` (yang hanya untuk artifact MLflow).
- Kolom prediksi akhir adalah `predicted_count` di Gold dan mart. Baris `rejected`,
  `reason`, status, serta histori tetap berada di Delta; mart hanya berisi prediksi valid.
- `svc_api` tetap read-only.

Ini menjaga pemisahan: MLflow menyimpan model/artifact, mart menyimpan angka siap saji.

## 6. D1-6 — Skema `mlflow` dan `prefect`

Keputusan:

- MLflow dijalankan di Compose laptop data dan memakai schema `mlflow` milik
  `svc_mlflow`; backend/artifact diakses lewat service MLflow/MinIO.
- Prefect tetap memakai SQLite untuk demo. Role/schema `svc_prefect` tetap dibuat
  sesuai requirement D1, tetapi tidak dipakai oleh Prefect saat ini.
- Port Postgres tidak dibuka ke jaringan luar hanya untuk MLflow/Prefect; service
  yang memerlukan Postgres berjalan di network internal Compose.

## 7. D1-7 — `pipeline_runs` dan `dq_report`

Keputusan:

- Owner: **Kayla**. Migrasi terpisah: `platform/migrations/002_ops_tables.sql`.
- Schema `ops`; tabel `ops.pipeline_runs` (PK `run_id`) dan `ops.dq_report`
  (PK `run_id, dataset, rule`).
- ACL: `svc_etl` select/insert/update; `svc_api` select; `svc_mlflow`/`svc_prefect`
  tanpa akses; tidak ada `DELETE` untuk role layanan.
- Migrasi `002` dan `test_002_acl.sql` sudah diterapkan/dijalankan pada database
  Postgres Compose aktif setelah koordinasi dengan Kayla pada 6 Desember 2026.
- `publish-ops` sebelumnya diuji lokal: 7 baris `pipeline_runs` + 76 baris
  `dq_report`, upsert idempoten, flow Prefect Completed. Belum dijalankan ulang pada
  database Compose aktif setelah `002` diterapkan.
- Terapkan `001` lalu `002` pada target yang disetujui. Migrasi `002` tetap milik
  Kayla dan terpisah dari DDL mart D1.

## 8. D1-8 — Definisi F-07

Keputusan tim: pisahkan dua hal.

- **F-07** = bukti Delta: `DESCRIBE HISTORY`, demo `MERGE` (dimensi SCD-1), dan
  schema evolution. Ini yang tertulis di rencana §22.
- **F-10** = DDL mart + OpenAPI + contoh 200/400/401/403.
- D1 (DDL Postgres) **bukan** bukti F-07; D1 masuk F-10.

Konfirmasi dosen untuk kriteria penilaian masih diminta; jangan menggabungkan bukti
Delta dengan DDL Postgres tanpa persetujuan.

## 9. D1-9 — `dim_camera` di Postgres dan FK

Usulan: **tidak** membuat tabel dimensi kamera di Postgres sekarang.

- `dim_camera` tetap di Delta (`silver/dim_camera`), dipakai A6.
- Mart menyimpan `camera_id` sebagai `TEXT`, tanpa FK.
- Jika API/dashboard butuh nama kamera, tambahkan kolom denormalisasi
  (`cctv_title`, `adm4`) ke mart pada iterasi berikutnya, bukan FK ke Delta.
- FK ke Delta memang tidak mungkin; menyalin dimensi ke Postgres menambah sinkronisasi
  yang belum perlu untuk volume ini.

## 10. D1-10 — Refresh dan retensi

Keputusan:

- Publish mart dijadwalkan tiap 15 menit lewat Prefect. Kesan menyiapkan flow publish
  Gold/mart; Kayla mendaftarkan deployment dan schedule. Sampai schedule dibuktikan,
  publish dianggap manual.
- Retensi dijalankan oleh job maintenance bulanan milik IIM melalui script
  `platform/ops/retention_cleanup.sql`, memakai role `svc_retention`.
- Untuk validasi lokal, deployment Prefect `retention-cleanup` aktif pada tanggal 1
  setiap bulan pukul 03.00 WIB (`0 3 1 * *`, `Asia/Jakarta`) dan hanya menerima
  target Compose lokal `postgres:5432/traffic`. Jadwal database bersama belum
  disetujui atau dibuat.
- Empat mart historis dibersihkan: traffic, violation, daily, dan predictions.
  `mart_freshness` tidak dibersihkan.
- Batas berdasarkan WIB; baris tepat pada batas umur masih disimpan. Retensi:
  365 hari untuk traffic hourly, violation hourly, dan camera daily; 180 hari untuk
  `mart_predictions`, mengikuti Gold `prediction`.
- `svc_etl` tidak diberi `DELETE`. `svc_retention` hanya memiliki `SELECT`/`DELETE`
  pada empat mart historis. Tidak memakai superuser untuk job terjadwal.
- Tidak ada `VACUUM` manual untuk skala demo; autovacuum digunakan. Partisi ditunda.

## 11. D1-11 — Matriks role dan ACL

| Role | Hak akses yang disepakati |
|---|---|
| `svc_etl` | `SELECT`, `INSERT`, `UPDATE` pada mart; tanpa `DELETE` |
| `svc_api` | `SELECT` pada mart |
| `svc_mlflow` | schema `mlflow`; tidak punya akses mart |
| `svc_prefect` | schema `prefect`; tidak punya akses mart |
| `svc_retention` | `SELECT`, `DELETE` pada empat mart historis; tidak punya akses freshness, `INSERT`, atau `UPDATE` |

Password dibuat di luar migrasi dan tidak disimpan di Git. Uji ACL harus membuktikan
izin yang dibolehkan dan penolakan izin yang dilarang.

## 12. Dampak ke pekerjaan Kayla

| Setelah ACC | Kayla bisa lanjut |
|---|---|
| D1-7 | `publish-ops` (Delta → `ops.*`) |
| D1-3 | menyamakan definisi `violation_rate` di DQ/docs |
| D1-9 | memastikan mart tidak butuh join dimensi |
| D1-2 | dokumentasi timezone di data dictionary |

## 13. Ringkasan implementasi

- DDL awal: `platform/migrations/001_d1_marts_roles.sql`.
- Ops milik Kayla: `platform/migrations/002_ops_tables.sql`.
- Role retensi: `platform/migrations/003_retention_role.sql`.
- Constraint rasio 0–1 untuk database yang sudah memakai `001`:
  `platform/migrations/004_mart_contract_constraints.sql`.
- ACL retensi: `platform/migrations/test_retention_acl.sql`.
- Cleanup bulanan: `platform/ops/retention_cleanup.sql`.
- Migrasi `003`/`004` serta ACL lulus di Postgres lokal; cleanup lulus pada
  PostgreSQL sementara/terisolasi dan smoke test Prefect lokal berstatus Completed.
  Login TCP/ACL `svc_retention` juga terverifikasi. Shared Postgres belum boleh
  diubah atau dijadwalkan tanpa persetujuan akses, backup, dan target database.

## 14. Pesan singkat untuk grup

> Kontrak D1 sudah disepakati tim: WIB, rate 0–1/NULL bila kendaraan nol, mart
> predictions terbaru per PK dengan retensi 180 hari, tanpa FK kamera, dan cleanup
> memakai `svc_retention` (bukan `svc_etl`). F-07 tetap bukti Delta dan F-10 DDL/API;
> konfirmasi dosen untuk penilaian masih pending.
