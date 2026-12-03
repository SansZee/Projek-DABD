# Pending — menunggu Kesan / IIM

Diperbarui: 2 Desember 2026. Dokumen ini pengingat, bukan klaim selesai.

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
      7 run + 76 baris `dq_report`, upsert idempoten, ACL `svc_etl`/`svc_api` PASS.
- [ ] **`pipeline_runs` di Postgres bersama** — apply `001`+`002` dan jalankan
      `publish-ops` setelah ACC IIM.

## B8

- [x] Backup + restore **MinIO** — 128 objek / 806.263 byte, restore `verified=true`,
      `mismatch=0`. Lihat `docs/backup.md`.
- [x] `pg_dump` + restore Postgres **lokal** — 7 run + 76 DQ match, `verified=true`;
      mart 0 karena A7 belum jalan lokal. Lihat `docs/backup.md` `[LOCAL]`.
- [ ] `pg_dump` + restore Postgres **bersama** — ulangi setelah A7 + akses `5432`/ACC D1.
- [ ] Backup checkpoint Spark/Kafka — butuh job stream berjalan.

## D1 — menunggu ACC

- [ ] IIM/Kesan ACC `docs/d1-decisions.md` (10 keputusan; terutama `violation_rate` dan F-07).
- [ ] IIM apply `001_d1_marts_roles.sql` + `002_ops_tables.sql` di Postgres bersama.
- [x] `002` + `publish-ops` diuji di Postgres lokal (7 run, 76 DQ).
- [ ] Setelah ACC + apply: jalankan `publish-ops` ke Postgres bersama.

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
