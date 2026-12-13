# D1 — Migrasi Postgres dan Retensi Mart

Status kontrak: **disepakati tim per 6 Desember 2026**. DDL inti D1 mencakup lima
mart dan empat service role. `pipeline_runs` dan `dq_report` tetap dipisah ke
migrasi `002_ops_tables.sql` milik Kayla.

Persetujuan dosen untuk pemetaan F-07/F-10 masih perlu dikonfirmasi; hal tersebut
tidak mengubah batas teknis D1 yang disepakati tim.

## Kontrak mart

| Tabel | Sumber dan grain | Kolom/kebijakan |
|---|---|---|
| `mart.mart_traffic_hourly` | `gold/features_camera_hourly`; `(camera_id, hour_start)` | `vehicle_count` menghitung kendaraan unik per jam, semua kelas |
| `mart.mart_violation_hourly` | `gold/agg_violation_hourly`; `(camera_id, hour_start, rule, kind)` | `count` berasal dari `violation_count` |
| `mart.mart_camera_daily` | Agregasi fakta Gold; `(camera_id, date)` | `countDistinct(event_id)` untuk kendaraan/pelanggaran; rasio 0–1, `NULL` jika `vehicles = 0` |
| `mart.mart_predictions` | `gold/prediction` C5; `(camera_id, hour_start, model_version)` | prediksi valid terbaru; `predicted_count`; Gold menyimpan histori lengkap |
| `mart.mart_freshness` | Maksimum waktu event/fitur per dataset; `dataset` | state terbaru, tidak ikut retensi |

Waktu menggunakan `Asia/Jakarta`: `hour_start` adalah instant awal jam WIB yang
disimpan sebagai `TIMESTAMPTZ`; `date` adalah tanggal kalender WIB. API menyajikan
timestamp dengan offset `+07:00`. Dimensi kamera tetap di Delta, tanpa foreign key
Postgres.

Retensi mart: 365 hari untuk `mart_traffic_hourly`, `mart_violation_hourly`, dan
`mart_camera_daily`; 180 hari untuk `mart_predictions` sesuai retensi Gold. Batas
dibandingkan dengan `<`, jadi baris tepat pada batas umur masih disimpan.

## Matriks role dan ACL

| Role | Hak akses |
|---|---|
| `svc_etl` | `SELECT`, `INSERT`, `UPDATE` pada mart; tanpa `DELETE` |
| `svc_api` | `SELECT` pada mart; `SELECT`/`INSERT` hanya pada `ops.api_audit`, tanpa update/delete |
| `svc_mlflow` | memiliki schema `mlflow`; tidak punya akses mart |
| `svc_prefect` | memiliki schema `prefect`; tidak punya akses mart; Prefect demo tetap SQLite |
| `svc_retention` | role tambahan non-superuser; `SELECT`/`DELETE` pada empat mart historis dan `ops.api_audit` (365 hari), tanpa `INSERT`/`UPDATE`, tanpa akses `mart_freshness` |
| `svc_monitor` | `pg_monitor`, `SELECT` hanya pada `ops.pipeline_runs`; tanpa akses mart atau `ops.dq_report` |
| `svc_alert_receiver` | `INSERT` pada `ops.alerts` dan `SELECT` hanya pada kolom deduplikasi; tanpa baca isi timeline atau perubahan/penghapusan |
| `svc_etl`, `PUBLIC` | tidak memiliki akses ke `ops.api_audit` |

`svc_retention` menjalankan cleanup bulanan. Jangan memakai akun bootstrap/superuser
di aplikasi. Password semua role diatur terpisah melalui `\password` atau secret
store; jangan simpan password di migrasi, dokumentasi, atau Git.

## File dan urutan

1. `001_d1_marts_roles.sql` — lima mart dan empat role sesuai tugas D1.
2. `002_ops_tables.sql` — `ops.pipeline_runs` dan `ops.dq_report` (owner Kayla).
3. `003_retention_role.sql` — role maintenance least-privilege.
4. `004_mart_contract_constraints.sql` — batas atas `violation_rate` 1. Migrasi ini
   sengaja forward-only karena `001` sudah pernah diterapkan pada Postgres lokal.
5. `005_api_audit.sql` — tabel audit API, indeks, dan ACL terbatas.
6. `006_observability_monitor.sql` — role monitoring Postgres dengan hak baca
   terbatas pada `ops.pipeline_runs`.
7. `007_alert_timeline.sql` — tabel timeline Alertmanager dan role receiver dengan
   akses insert-only serta baca kolom deduplikasi minimum.
8. `test_d1_acl.sql`, `test_002_acl.sql`, `test_retention_acl.sql`,
   `test_005_api_audit_acl.sql`, `test_006_observability_monitor_acl.sql` — uji ACL
   transaksional; fixture test di-rollback.
9. `test_007_alert_timeline_acl.sql` — uji ownership, ACL insert-only, dan deduplikasi
   timeline; fixture test di-rollback.
10. `platform/ops/retention_cleanup.sql` — cleanup mart dan audit yang dijalankan
   sebagai `svc_retention`; bukan migrasi skema.

`CREATE TABLE IF NOT EXISTS` tidak menyamakan struktur tabel lama. Setelah migrasi
diterapkan pada database bersama, jangan mengubah migrasi yang sudah dipakai; buat
migrasi baru.

## Validasi pada Postgres lokal

Jalankan perintah dari root proyek. Mulai Postgres lokal terlebih dahulu:

```powershell
docker compose up -d postgres
docker compose ps postgres
```

Database baru: apply migrasi berurutan. Jika `001`/`002` sudah pernah diterapkan,
jangan ulangi tanpa memeriksa status dan cukup jalankan migrasi yang belum diterapkan.

```powershell
Get-Content .\platform\migrations\001_d1_marts_roles.sql -Raw |
  docker compose exec -T postgres psql -U traffic -d traffic -v ON_ERROR_STOP=1
Get-Content .\platform\migrations\002_ops_tables.sql -Raw |
  docker compose exec -T postgres psql -U traffic -d traffic -v ON_ERROR_STOP=1
Get-Content .\platform\migrations\003_retention_role.sql -Raw |
  docker compose exec -T postgres psql -U traffic -d traffic -v ON_ERROR_STOP=1
Get-Content .\platform\migrations\004_mart_contract_constraints.sql -Raw |
  docker compose exec -T postgres psql -U traffic -d traffic -v ON_ERROR_STOP=1
Get-Content .\platform\migrations\005_api_audit.sql -Raw |
  docker compose exec -T postgres psql -U traffic -d traffic -v ON_ERROR_STOP=1
Get-Content .\platform\migrations\006_observability_monitor.sql -Raw |
  docker compose exec -T postgres psql -U traffic -d traffic -v ON_ERROR_STOP=1
Get-Content .\platform\migrations\007_alert_timeline.sql -Raw |
  docker compose exec -T postgres psql -U traffic -d traffic -v ON_ERROR_STOP=1
```

Jalankan test setelah migrasi:

```powershell
Get-Content .\platform\migrations\test_d1_acl.sql -Raw |
  docker compose exec -T postgres psql -U traffic -d traffic -v ON_ERROR_STOP=1
Get-Content .\platform\migrations\test_002_acl.sql -Raw |
  docker compose exec -T postgres psql -U traffic -d traffic -v ON_ERROR_STOP=1
Get-Content .\platform\migrations\test_retention_acl.sql -Raw |
  docker compose exec -T postgres psql -U traffic -d traffic -v ON_ERROR_STOP=1
Get-Content .\platform\migrations\test_005_api_audit_acl.sql -Raw |
  docker compose exec -T postgres psql -U traffic -d traffic -v ON_ERROR_STOP=1
Get-Content .\platform\migrations\test_006_observability_monitor_acl.sql -Raw |
  docker compose exec -T postgres psql -U traffic -d traffic -v ON_ERROR_STOP=1
Get-Content .\platform\migrations\test_007_alert_timeline_acl.sql -Raw |
  docker compose exec -T postgres psql -U traffic -d traffic -v ON_ERROR_STOP=1
```

Semua test memakai transaksi dan `ROLLBACK`; migrasi sendiri melakukan perubahan
DDL/role. Test ACL `SET ROLE` membuktikan privilege, bukan autentikasi password.
Atur password secara interaktif, lalu coba koneksi aktual role sebelum menyatakan
D1 lulus. Jangan tempel password ke command history atau chat:

```powershell
docker compose exec postgres psql -U traffic -d traffic
# Di prompt psql:
\password svc_retention
```

## Menjalankan cleanup

Setelah migrasi `003`–`005` dan ACL test lulus, atur password `svc_retention`
secara aman, lalu jalankan script berikut melalui `psql` sebagai role itu:

```powershell
Get-Content .\platform\ops\retention_cleanup.sql -Raw |
  docker compose exec -T postgres psql -U svc_retention -d traffic -v ON_ERROR_STOP=1
```

Script menghapus data lama pada empat mart historis dan `ops.api_audit` dalam satu
transaksi. Jangan menjalankannya
ke database bersama sebelum IIM dan pemilik database menyepakati target dan backup.
Scheduling bulanan belum termasuk dalam DDL/script ini dan harus dicatat terpisah.

## Validasi dan status deployment

- `001`, `002`, `003`, dan `004` serta test ACL terkait sudah lulus pada Postgres
  lokal 16.16. `002` milik Kayla diterapkan ke database Compose aktif setelah
  koordinasi pada 6 Desember. `publish-ops` kemudian dijalankan ke database Compose
  lokal: 3 `pipeline_runs` dan 19 `dq_report`; publish ulang mempertahankan jumlah
  3/19. Perintah dijalankan dari host ke `127.0.0.1` dengan role `svc_etl`.
- Cleanup SQL lulus uji pada Postgres sementara: baris expired terhapus, baris
  dalam retensi tetap, dan freshness tidak tersentuh.
- Login TCP/password `svc_retention` dan ACL aktual lulus di Postgres Compose lokal:
  SELECT/DELETE hanya pada empat mart historis; INSERT/UPDATE dan SELECT freshness
  ditolak. Password disimpan di `platform/.env` yang di-gitignore.
- Cleanup aktual dijalankan via TCP sebagai `svc_retention`: preflight menemukan
  0 baris expired, 0 baris terhapus pada tiap mart, dan `mart_freshness` tetap 0/0.
- Deployment Prefect lokal `retention-cleanup` aktif pada tanggal 1 pukul 03.00 WIB
  (`0 3 1 * *`, `Asia/Jakarta`); smoke test Completed dengan 0 baris terhapus.
- Schedule untuk database bersama belum dibuat.
- `001`–`004` belum boleh diterapkan ke Postgres bersama sampai target database,
  backup, dan akses terbatas Tailscale disetujui. Jangan membuka port Postgres ke
  jaringan publik.
- `005_api_audit.sql` beserta test ACL dan `006_observability_monitor.sql`
  beserta test ACL telah diterapkan/berhasil di Postgres Compose lokal. Jangan
  terapkan ke database bersama sebelum migrasi, backup, dan kredensial role
  disetujui pemilik database.
- F-10 masih mencakup API/OpenAPI di luar DDL D1; F-07 Delta adalah bukti terpisah.
