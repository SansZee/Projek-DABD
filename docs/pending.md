# Pending — menunggu Kesan / IIM

Diperbarui: 6 Desember 2026. Dokumen ini pengingat, bukan klaim selesai.

## B6 yang belum lengkap

- [x] **`[LOCAL]` DQ stream** `violation` & `vehicle_seen` — replay penuh Kafka
      (1.233 + 42.645 pesan) ke `traffic-local`; semua aturan pass.
- [x] **`[LOCAL]` cross-dataset** `fact_vehicle_pass >= fact_violation` — 16/16
      kamera-jam pass setelah semua pesan diambil.
- [ ] **Rerun pada Silver/Gold kanonik** milik Kesan; hasil lokal bukan pengganti.
- [ ] **Publikasi `dq_report` ke Postgres bersama** untuk `/api/v1/quality` — lokal
      sudah, bersama menunggu ACC/apply.

Tindakan kanonik: jalankan `dq-run` di platform setelah Silver/Gold Kesan tersedia.

## B7 yang belum lengkap

- [x] **`[LOCAL]` Lineage stream + Gold** — run `local-20261202T053548Z-e31262`
      mencatat input Kafka dan output Silver/Gold lokal, marker `[LOCAL]`.
- [ ] **Lineage stream + Gold kanonik** (`bronze stream → silver stream → gold`) —
      hubungkan `run_id` A4/A5/A6/A7 milik Kesan.
- [x] **`pipeline_runs` di Postgres (lokal)** — ditulis ke Delta `ops/pipeline_runs`,
      lalu dipublikasikan ke `ops.pipeline_runs` lewat `publish-ops`; sudah diuji
      7 run + 76 baris `dq_report` pada validasi lokal sebelumnya. Database Compose
      aktif sekarang juga terisi 3 run + 19 DQ; upsert kedua mempertahankan jumlah
      3/19. ACL `svc_etl`/`svc_api` PASS pada validasi lokal sebelumnya.
- [ ] **`pipeline_runs` di Postgres bersama** — apply `001`+`002` dan jalankan
      `publish-ops` setelah ACC IIM.

## B8

- [x] Backup + restore **MinIO** — 128 objek / 806.263 byte, restore `verified=true`,
      `mismatch=0`. Lihat `docs/backup.md`.
- [x] `pg_dump` + restore Postgres **lokal** — 7 run + 76 DQ match, `verified=true`;
      mart 0 karena A7 belum jalan lokal. Lihat `docs/backup.md` `[LOCAL]`.
- [ ] `pg_dump` + restore Postgres **bersama** — ulangi setelah A7 + akses `5432`/ACC D1.
- [ ] Backup checkpoint Spark/Kafka — butuh job stream berjalan.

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
      Tes terarah 8/8 lulus; container API tersambung ke Postgres Compose lokal.
- [x] Kredensial `svc_api` hanya disetel untuk Postgres lokal dan disimpan di root
      `.env` yang di-ignore Git. Service hanya bind ke loopback.
- [ ] Postgres lokal belum memiliki baris mart traffic/violations/predictions;
      endpoint terkait merespons 200 dengan daftar kosong. Isi setelah output Gold
      kanonik A6/C5 tersedia dan A7 dipublish.
- [ ] JWT/RBAC dan contoh respons 401/403 bukan bagian implementasi ini; tetap
      menunggu F-16 (access matrix, audit, serta persetujuan scope).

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
- [x] **F-18 coverage** — 49%, `docs/testing.md`.
- [ ] Video demo + skrip demo 10 menit.
- [ ] Benchmark F-19 (Kesan) dan access matrix F-16 (IIM).
