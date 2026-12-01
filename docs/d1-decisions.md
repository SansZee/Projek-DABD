# D1 — Lembar Keputusan (Usulan Kayla)

Status: **usulan, menunggu ACC IIM/Kesan**. Bukan keputusan final.
Tanggal: 1 Desember 2026.
Rujukan: `platform/migrations/README.md` baris 34–45, `001_d1_marts_roles.sql`,
`002_ops_tables.sql`, `platform/spark/build_gold.py`, `platform/spark/publish_marts.py`.

Tujuan: mempersempit 10 keputusan terbuka D1 menjadi jawaban yang bisa disetujui
atau dikoreksi, tanpa perlu rapat dari nol.

| ID | Keputusan | Usulan | ACC |
|---|---|---|---|
| D1-1 | Mart source mapping, grain, kolom | lihat §1 | Kesan + IIM |
| D1-2 | Timezone `hour_start`/`date` | `Asia/Jakarta` | IIM |
| D1-3 | Arti `violation_rate` | rasio 0–1; `NULL` saat penyebut 0 di mart | IIM + Kayla |
| D1-4 | `mart_predictions`: histori vs terbaru | terbaru per PK; histori di Gold/MLflow | Bagus + IIM |
| D1-5 | Penulis tabel `prediction` C5 | Bagus (Gold); publish mart oleh `svc_etl` | Bagus + IIM |
| D1-6 | Skema `mlflow`/`prefect` | pakai skema khusus yang sudah dibuat | IIM + Bagus |
| D1-7 | `pipeline_runs` + `dq_report` | owner Kayla; migrasi `002`; schema `ops` | IIM |
| D1-8 | Definisi F-07 | Delta history/MERGE/schema evolution; DDL PG = F-10 | Kesan + IIM |
| D1-9 | `dim_camera` di Postgres + FK | tidak; dimensi tetap di Delta, tanpa FK | IIM |
| D1-10 | Refresh 15 menit + retensi 365 hari | di luar DDL; Prefect/cron + job maintenance | IIM |

## 1. D1-1 — Mart source mapping dan grain

Semua sumber sudah ada di kode A6/A7; usulan ini hanya menuliskannya.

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

Usulan: **`Asia/Jakarta`** untuk `hour_start` dan penentuan `date`.

- A6: `spark.sql.session.timeZone = Asia/Jakarta` (`build_gold.py` baris 218).
- A7: koneksi Postgres memakai `options=-c timezone=Asia/Jakarta` (baris 138).
- Dimensi: `dim_weather.local_datetime` disimpan sebagai timestamp lokal WIB;
  `dim_calendar.date` adalah tanggal kalender lokal.
- `hour_start` disimpan `TIMESTAMPTZ` (instan), `date` disimpan `DATE` (tanggal WIB).
- Jakarta tidak memakai DST, jadi tidak ada ambiguitas.

## 3. D1-3 — Arti `violation_rate`

Usulan:

- Nilai berupa **rasio 0–1**, bukan persen.
- Di `mart_camera_daily`: `NULL` jika `vehicles = 0` (tidak terdefinisi).
- Di fitur ML `features_camera_hourly`: tetap `0.0` jika `vehicle_count = 0`, karena model
  butuh angka; perbedaan ini dicatat di data dictionary.
- API/dashboard menampilkan `NULL` sebagai “n/a”, bukan 0.

Alasan: saat ini ada dua perilaku berbeda — A6 memakai `0.0`, A7 memakai `NULL`
(`build_gold.py` baris 173–177; `publish_marts.py` baris 66–71). Harus dipilih satu
arti dan didokumentasikan.

Jika IIM ingin satu nilai saja, alternatifnya `0.0` di semua tempat, tetapi itu
menyembunyikan “tidak ada kendaraan” menjadi “tidak ada pelanggaran”.

## 4. D1-4 — `mart_predictions`: histori atau terbaru

Usulan: **terbaru saja per (`camera_id`, `hour_start`, `model_version`)**, sesuai PK
D1. Setiap publish meng-update `predicted_count`/`predicted_at`.

Histori lengkap tetap tersimpan di `gold/prediction` (append) dan MLflow. Jika nanti
dashboard butuh riwayat, buat tabel terpisah, bukan mengubah PK D1.

## 5. D1-5 — Penulis `prediction` C5

Usulan:

- **Bagus** memilik logika training + batch inference dan menulis `gold/prediction`.
- Publish ke `mart.mart_predictions` memakai pola A7 dengan role **`svc_etl`**
  (insert/update mart), bukan `svc_mlflow` (yang hanya untuk artifact MLflow).
- `svc_api` tetap read-only.

Ini menjaga pemisahan: MLflow menyimpan model/artifact, mart menyimpan angka siap saji.

## 6. D1-6 — Skema `mlflow` dan `prefect`

Usulan: **pakai skema khusus** yang sudah dibuat D1 (`mlflow` milik `svc_mlflow`,
`prefect` milik `svc_prefect`). Konfigurasi backend MLflow/Prefect diarahkan ke sana;
tidak perlu schema `public`.

Yang perlu dikonfirmasi IIM/Bagus: connection string dan apakah Prefect tetap SQLite
untuk demo atau pindah ke Postgres. Tidak menghalangi mart.

## 7. D1-7 — `pipeline_runs` dan `dq_report`

Usulan (sudah dikerjakan, menunggu ACC):

- Owner: **Kayla**. Migrasi terpisah: `platform/migrations/002_ops_tables.sql`.
- Schema `ops`; tabel `ops.pipeline_runs` (PK `run_id`) dan `ops.dq_report`
  (PK `run_id, dataset, rule`).
- ACL: `svc_etl` select/insert/update; `svc_api` select; `svc_mlflow`/`svc_prefect`
  tanpa akses; tidak ada `DELETE` untuk role layanan.
- Sudah diuji lokal: `test_002_acl.sql` PASS untuk semua batas akses.
- `publish-ops` sudah diuji lokal: 7 baris `pipeline_runs` + 76 baris `dq_report`
  masuk `ops.*`, upsert idempoten, flow Prefect Completed.
- IIM cukup menerapkan `001` lalu `002`; tidak perlu mengubah D1.

## 8. D1-8 — Definisi F-07

Usulan: pisahkan dua hal.

- **F-07** = bukti Delta: `DESCRIBE HISTORY`, demo `MERGE` (dimensi SCD-1), dan
  schema evolution. Ini yang tertulis di rencana §22.
- **F-10** = DDL mart + OpenAPI + contoh 200/400/401/403.
- D1 (DDL Postgres) **bukan** bukti F-07; D1 masuk F-10.

Kalau IIM/Kesan setuju, `docs/coverage.md` tidak perlu diubah artinya, hanya
penjelasan batas bukti.

## 9. D1-9 — `dim_camera` di Postgres dan FK

Usulan: **tidak** membuat tabel dimensi kamera di Postgres sekarang.

- `dim_camera` tetap di Delta (`silver/dim_camera`), dipakai A6.
- Mart menyimpan `camera_id` sebagai `TEXT`, tanpa FK.
- Jika API/dashboard butuh nama kamera, tambahkan kolom denormalisasi
  (`cctv_title`, `adm4`) ke mart pada iterasi berikutnya, bukan FK ke Delta.
- FK ke Delta memang tidak mungkin; menyalin dimensi ke Postgres menambah sinkronisasi
  yang belum perlu untuk volume ini.

## 10. D1-10 — Refresh 15 menit dan retensi 365 hari

Usulan: keduanya **di luar DDL D1**.

- Refresh: Prefect/cron menjalankan `run_gold.sh` lalu `run_publish.sh` tiap 15 menit.
  Saat ini masih manual; jadwal menyusul di Prefect.
- Retensi: job maintenance (admin) menghapus baris lebih tua dari 365 hari; role
  layanan tidak diberi `DELETE`.
- Partisi tabel: ditunda sampai volume naik; volume demo belum membutuhkan.

## 11. Dampak ke pekerjaan Kayla

| Setelah ACC | Kayla bisa lanjut |
|---|---|
| D1-7 | `publish-ops` (Delta → `ops.*`) |
| D1-3 | menyamakan definisi `violation_rate` di DQ/docs |
| D1-9 | memastikan mart tidak butuh join dimensi |
| D1-2 | dokumentasi timezone di data dictionary |

## 12. Pesan singkat untuk grup

> Saya sudah menyusun usulan jawaban D1 di `docs/d1-decisions.md` (10 item).
> Ringkasnya: timezone Asia/Jakarta; `violation_rate` rasio 0–1 dengan `NULL` saat
> penyebut 0 di mart; `dim_camera` tetap di Delta tanpa FK; refresh/retensi di luar DDL;
> `pipeline_runs` + `dq_report` owner Kayla lewat migrasi `002` (sudah diuji lokal).
> Mohon ACC atau koreksi, terutama untuk `violation_rate` dan F-07. Setelah ACC, IIM
> bisa apply `001` + `002`, lalu saya lanjut `publish-ops`.
