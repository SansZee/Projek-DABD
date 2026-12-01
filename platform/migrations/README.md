# Draf Migrasi Postgres D1

**Status:** draf; jangan terapkan ke database bersama sebelum seluruh keputusan yang masih terbuka di bawah ini dikonfirmasi.

Draf ini hanya mencakup lima tabel mart dan empat peran layanan (*service roles*). Draf ini tidak membuat tabel `pipeline_runs`, `dq_report`, maupun tabel `prediction` untuk inferensi ML.

Migrasi lanjutan `002_ops_tables.sql` (owner: Kayla) menambahkan `ops.pipeline_runs` dan
`ops.dq_report`; lihat `002_ops_tables.md`. Tabel `prediction` tetap di luar cakupan.

## File

- `001_d1_marts_roles.sql`: skema mart, tabel, peran layanan, dan ACL awal.
- `test_d1_acl.sql`: pengujian singkat ACL secara transaksional (*transactional ACL smoke test*); seluruh data pengujian akan di-*rollback*.
- `002_ops_tables.sql` (Kayla): schema `ops`, `pipeline_runs`, `dq_report`, index, dan ACL.
- `test_002_acl.sql` (Kayla): uji ACL `ops` secara transaksional.
- `002_ops_tables.md` (Kayla): alasan, kolom, dan cara apply/test.

Migrasi ini sengaja tidak mengatur kata sandi. Jalankan migrasi menggunakan administrator bootstrap Postgres, kemudian atur kata sandi setiap layanan melalui mekanisme aman di luar proses migrasi (*secure, out-of-band mechanism*).

**Jangan pernah menggunakan akun bootstrap di dalam aplikasi.**

## Validasi Lokal

Dari direktori utama project, pastikan layanan Postgres lokal melalui Docker Compose sedang berjalan. Sesuaikan nama database dan pengguna bootstrap apabila berbeda dari nilai default berikut:

```powershell
Get-Content .\platform\migrations\001_d1_marts_roles.sql -Raw |
  docker compose exec -T postgres psql -U traffic -d traffic -v ON_ERROR_STOP=1

Get-Content .\platform\migrations\test_d1_acl.sql -Raw |
  docker compose exec -T postgres psql -U traffic -d traffic -v ON_ERROR_STOP=1
```

Pengujian ACL menggunakan `SET ROLE`, sehingga pengujian ini memeriksa hak akses (*privileges*), tetapi tidak menguji autentikasi menggunakan kata sandi.

Setelah kata sandi dikonfigurasi, lakukan pengujian koneksi secara terpisah menggunakan masing-masing peran layanan.

Transaksi pengujian akan melakukan *rollback* terhadap baris data uji dan tabel sementara yang dibuat selama pengujian.

## Keputusan yang Masih Perlu Dikonfirmasi

- [ ] Konfirmasikan pemetaan sumber data mart (*mart source mapping*), tingkat granularitas data (*grain*), dan kolom akhir bersama Kesan dan Kayla.
- [ ] Konfirmasikan zona waktu (`timezone`) untuk `hour_start` dan zona waktu yang digunakan dalam menentukan nilai `date`.
- [ ] Tentukan apakah `violation_rate` direpresentasikan sebagai rasio atau persentase, serta nilai yang digunakan ketika `vehicles` bernilai nol. Draf ini mengizinkan nilai `NULL` dan nilai non-negatif.
- [ ] Konfirmasikan apakah `mart_predictions` hanya menyimpan nilai terbaru untuk setiap kombinasi kamera/jam/model (sesuai primary key saat ini) atau menyimpan seluruh riwayat prediksi.
- [ ] Sepakati proses mana yang bertanggung jawab menulis tabel `prediction` C5 yang terpisah dan peran layanan mana yang akan digunakan.
- [ ] Konfirmasikan apakah pengaturan koneksi MLflow dan Prefect mendukung skema khusus `mlflow` dan `prefect`. Skema tersebut dibuat untuk masing-masing peran layanan.
- [ ] Untuk sementara, jangan masukkan `pipeline_runs` dan `dq_report` Postgres ke dalam migrasi ini. Sepakati penanggung jawab (*owner*) dan migrasi lanjutan untuk keduanya bersama Kayla.
  - Usulan Kayla: owner Kayla, schema `ops`, migrasi `002_ops_tables.sql` (sudah diuji lokal). Lihat `docs/d1-decisions.md` D1-7. Menunggu ACC IIM.
- [ ] Konfirmasikan kriteria penerimaan resmi F-07. Tabel tugas merujuk pada F-07, sedangkan `docs/coverage.md` menjelaskan F-07 sebagai riwayat Delta/*MERGE*/evolusi skema (*schema evolution*), yang terpisah dari DDL mart Postgres.
- [ ] Konfirmasikan apakah dimensi kamera (*camera dimension*) di Postgres diperlukan sebelum menambahkan *foreign key*. Draf ini tidak menambahkannya karena dimensi tersebut saat ini berada di Delta.
- [ ] Konfirmasikan bagaimana mekanisme pembaruan setiap 15 menit dan retensi data selama 365 hari yang telah didokumentasikan akan diterapkan. DDL ini tidak mengimplementasikan penjadwal (*scheduler*), partisi (*partitioning*), maupun pembersihan data (*cleanup*).

`CREATE TABLE IF NOT EXISTS` tidak akan menyelaraskan struktur tabel yang sudah ada apabila definisinya berbeda.

Tinjau database tujuan sebelum menerapkan draf ini ke lingkungan bersama (*shared environment*) atau lingkungan persisten (*persistent environment*).