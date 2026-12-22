# Pending — menunggu Kesan / IIM

## Status Kayla per 22 Desember

- [x] B1–B5 dan B9. [Run manual, jadwal otomatis, retry, rerun, dokumentasi dan bukti](kayla-batch.md).
- [x] B6 lokal. Tiga dimensi lulus. Gate terintegrasi dengan `refresh_live.ps1` dan pengujian terisolasi.
- [x] B7 lokal. 23 dataset terdaftar, enam lokasi batch diperiksa, 19 run dan 154 hasil DQ dipublikasikan.
- [x] B8 lokal. Verifikasi 271 objek MinIO dan tujuh tabel Postgres.
- [ ] B6–B7 di laptop Spark. Jalankan siklus yang lulus dan satu siklus uji diblokir. Simpan empat berkas lineage siklus sukses dan perbandingan mart sebelum/sesudah kegagalan.
- [ ] B8 di laptop tim. Verifikasi `pg-backup --require-live`, backup checkpoint Spark serta pemulihan offset dan model. Hindari penulisan selama snapshot diambil.

## Catatan historis sampai 21 Desember

Sebagian catatan berikut menggambarkan lingkungan uji yang lebih lama.

## D1 — kontrak disepakati; validasi lokal lulus, operasional masih pending

- [x] Kontrak mart, timezone WIB, `violation_rate` 0–1/NULL saat nol, kontrak
      prediksi, matriks role, pemisahan DDL/ops, dan retensi disepakati tim;
      lihat `docs/d1-decisions.md`.
- [x] `001_d1_marts_roles.sql`, `003_retention_role.sql`, dan
      `004_mart_contract_constraints.sql` diterapkan pada Postgres lokal. ACL dasar
      dan `test_retention_acl.sql` lulus; semua fixture test di-rollback.
- [x] `platform/ops/retention_cleanup.sql` diuji pada Postgres sementara: expired
      rows terhapus (365 hari/180 hari), rows yang masih dalam retensi dan
      `mart_freshness` tetap.
- [x] Password acak `svc_retention` disimpan di `platform/.env` yang di-gitignore;
      password role pada Postgres Compose lokal disetel melalui admin lokal.
      Login TCP berhasil; ACL terverifikasi untuk empat mart historis (SELECT/DELETE
      saja), INSERT/UPDATE ditolak, dan `mart_freshness` tidak dapat dibaca.
- [x] Cleanup aktual pada Postgres Compose lokal dijalankan via TCP sebagai
      `svc_retention`: preflight 0 expired pada keempat mart, 0 baris terhapus,
      dan `mart_freshness` tetap 0/0.
- [x] Deployment Prefect lokal `retention-cleanup` aktif dengan jadwal tanggal 1
      pukul 03.00 WIB (`0 3 1 * *`, `Asia/Jakarta`); target dijaga tetap
      `postgres:5432/traffic`. Smoke test run
      `2e992765-597f-47f5-ae28-be2d82a90a6c` Completed, menghapus 0 baris.
- [ ] Jadwal publish mart 15 menit dimiliki Kesan/Kayla dan masih perlu dibuktikan
      terjadwal. Jadwal cleanup database bersama belum dibuat.
- [x] Setelah koordinasi dengan Kayla, `002_ops_tables.sql` diterapkan pada database
      Compose aktif; `test_002_acl.sql` lulus dan schema `ops` sekarang tersedia.
- [x] Jalankan `publish-ops` pada database Compose lokal: bucket `traffic` lokal
      diverifikasi, ingest batch dan dimensi berhasil, DQ dimensi pass, lalu dry-run
      menunjukkan 3 run + 19 DQ. Publish dari host ke `127.0.0.1:5432/traffic`
      sebagai `svc_etl` berhasil; hitungan Postgres berubah dari baseline 0/0 ke
      3/19 dan tetap       3/19 setelah publish ulang. Password role `svc_etl` pada
      Postgres lokal disetel ulang agar cocok dengan `platform/.env`; rahasia tidak
      dicatat di repo. Deployment Prefect `publish-ops` belum diuji, dan tidak ada
      publish ke Postgres bersama.
- [ ] Terapkan migrasi berurutan pada Postgres bersama setelah target, backup, serta
      akses privat Tailscale disetujui; kemudian jalankan `publish-ops`.
- [ ] Konfirmasi ke dosen kriteria F-07; kesepakatan tim memisahkan bukti Delta F-07
      dari DDL mart D1/F-10.

## D2 / F-10 — API lokal

- [x] Implementasi lokal `/api/v1/traffic`, `/api/v1/violations`,
      `/api/v1/predictions`, `/api/v1/quality`, `/health`, `/metrics`, dan OpenAPI.
      Tes API D2 15/15 lulus; container API pernah tersambung ke Postgres Compose
      lokal. Tes D3 sekarang juga tercakup dalam suite penuh 104/104.
- [x] Kredensial `svc_api` hanya disetel untuk Postgres lokal dan disimpan di root
      `.env` yang di-ignore Git. Service hanya bind ke loopback.
- [x] Postgres Compose lokal berisi mart traffic/violations/camera-day/freshness
      dari follow-up Gold live JGJ-167; traffic dan violations viewer API memberi
      200 dengan data non-empty yang cocok dengan SQL.
- [ ] Data tersebut hanya sampel lokal; mart predictions masih 0 dan Gold kanonik
      Kesan/C5 belum tersedia.
- [x] Audit read-only Gate 0 pada 13 Desember 2026: kelima mart (`traffic`,
      `violations`, `camera_daily`, `freshness`, `predictions`) masing-masing 0.
      Bucket `traffic` hanya memiliki Bronze batch dan dimensi/DQ Silver; event
      Silver dan seluruh Gold tidak ditemukan. Topik Kafka belum ada saat audit;
      setelah pilihan live edge dikonfirmasi, tiga topik lokal dibuat.
      `JGJ-157` sempat lolos dry-run 30 detik (360 frame, 62 deteksi kendaraan,
      1 indikasi pelanggaran), tetapi proses producer berikutnya gagal membuka HLS
      dan GET playlist mengembalikan 404; offset kedua topik event tetap 0. Ini
      adalah snapshot Gate 0 awal.
      Follow-up setelah persetujuan live edge menggunakan kamera resmi JGJ-167
      berhasil mengirim 10 vehicle + 1 violation event; alur Bronze/Silver/Gold,
      DQ, mart, dan API lokal tervalidasi. Rincian serta batas lokal ada di
      `platform/evidence/f10-gate0-runtime-20261213.txt`.
- [x] **A7 lokal dari Gold live JGJ-167** — mart traffic/violation/camera-day/
      freshness 1/1/1/5; publish ulang mempertahankan jumlah. Timestamp diperbaiki
      menjadi `13:00 UTC` = `20:00 WIB`; viewer API traffic/violations HTTP 200
      cocok dengan SQL. Database bersama tidak disentuh.
- [ ] **F-11/F-12 data cukup** — fitur saat ini 1 baris, `labeled_rows=0`,
      predictions 0. Tunggu observasi CCTV nyata lintas jam sebelum training atau
      inference; jangan membuat timestamp atau label sintetis.
- [x] **F-13 live AppTest** — dashboard membaca API lokal dengan viewer JWT;
      KPI, freshness/lag, tiga chart, filter kamera, dan actual-only comparison
      tervalidasi. Detail `platform/evidence/f13-live-dashboard-20261213.txt`.
- [ ] **F-13 walkthrough browser** — integrated browser menolak CA lokal Caddy
      (`ERR_CERT_AUTHORITY_INVALID`). Jangan ubah trust store tanpa persetujuan;
      browser demo/rekaman dan prediksi aktual masih pending.
- [x] D3 diterapkan pada Compose lokal: JWT HS256, admin audit, trigger Prefect
      berbasis allowlist, audit fail-closed, dan Caddy HTTPS. Tidak ada endpoint
      login publik; token demo hanya diterbitkan oleh signer lokal.
- [x] Backup lokal dibuat sebelum `005_api_audit.sql`; migrasi dan
      `test_005_api_audit_acl.sql` lulus pada Postgres Compose aktif. API berjalan
      dengan `svc_api`; role `svc_retention` mengakses cleanup tanpa password
      dicatat di repo.
- [x] Bootstrap MinIO lokal membuat akun `svc_prefect`, `svc_mlflow`, dan
      `svc_spark`. Uji izin aktual membuktikan Prefect dapat membaca
      `checkpoints/`/`dlq/` tetapi tidak dapat menulis/menghapusnya, dan akun
      MLflow terbatas pada bucket artifact.
- [x] Smoke test HTTPS: anonymous `401`, viewer GET mart `200`, viewer admin/trigger
      `403`, admin audit `200`; satu run `publish-ops` berhasil dipicu sebagai
      operator dan selesai `COMPLETED`. Audit tersimpan di `ops.api_audit`.
- [x] Cleanup audit dijalankan sebagai `svc_retention` (0 baris expired); backup
      Postgres pasca-migrasi dipulihkan ke database sementara dan checksum seluruh
      8 tabel mart/ops, termasuk `ops.api_audit`, cocok. Lihat
      `platform/evidence/f16/runtime-20261213.txt`.
- [ ] Penerapan ke Postgres/MinIO laptop data bersama tetap menunggu persetujuan
      pemilik dan tidak dilakukan pada sesi ini.

## Keputusan yang harus disepakati

- [ ] **Path Bronze stream**: `s3a://traffic/bronze` (sekarang di kode A4) vs
      `s3a://traffic/bronze/stream`. Batch ada di `bronze/batch/`; `VACUUM` pada
      tabel Delta di `bronze/` berisiko menghapus file batch yang tidak tercatat.
- [x] **Path final `dim_*`**: dipertahankan di `silver/dim_*`, sesuai output B4 dan kontrak A6.
- [x] **Skema `pipeline_runs` di Postgres** — disamakan lewat `002_ops_tables.sql`
      (schema `ops`), sudah diuji ACL lokal.

## Dokumen yang belum (F-20)

- [x] **ADR-02** (storage/format/partisi/retensi) — `docs/adr/ADR-02-storage.md`.
- [x] **ADR-05** (recovery/backup) — `docs/adr/ADR-05-recovery.md`.
- [x] **Runbook** — `docs/runbook.md`.
- [x] **F-18 coverage** — **64%**, **134 tes** (21 Des 2026); `docs/testing.md` dan
      `platform/evidence/f18/coverage-20261221.txt`.
- [ ] Video demo + skrip demo 10 menit.
- [x] Benchmark F-19 — stream (`docs/bench/stream.csv`, Kesan) dan ML (`docs/bench/ml_benchmark.csv`, Bagus).
- [x] Bukti runtime/access matrix F-16 (IIM), ditambah role `svc_ml_publish` dan live E2E 21 Des (`platform/evidence/live-e2e-20261221.txt`).
