# Pending — menunggu Kesan / IIM

Diperbarui: 30 November 2026. Dokumen ini pengingat, bukan klaim selesai.

## B6 yang belum lengkap

- [ ] **DQ stream** `violation` dan `vehicle_seen` — aturan sudah ada di
      `traffic_platform/dq.py`, tetapi datasetnya `missing` karena Silver stream
      (A4/A5) belum ada di MinIO lokal dan MinIO Kesan masih tertutup.
- [ ] **Cross-dataset** `fact_vehicle_pass >= fact_violation` per kamera/jam —
      butuh A6 (Gold). Saat ini dilaporkan `missing`, bukan `pass`.
- [ ] **Publikasi `dq_report` ke Postgres** untuk `/api/v1/quality` — butuh D1
      (IIM) dan akses Postgres.

Tindakan saat data tersedia: jalankan `uv run dq-run` lagi. Tidak perlu ubah kode.
Kalau Silver stream hanya ada di MinIO Kesan, minta akses `9000` read-only.

## B7 yang belum lengkap

- [ ] **Lineage stream + Gold** (`bronze stream → silver stream → gold`) — butuh
      A4/A5/A6.
- [ ] **`pipeline_runs` di Postgres** — sekarang ditulis ke Delta
      `ops/pipeline_runs`; kolomnya sudah mengikuti rencana (run_id, flow, status,
      started_at, ended_at, rows_in, rows_out, error, git_commit) + inputs/outputs/params.
      Publish ke Postgres setelah D1.

## B8

- [x] Backup + restore **MinIO** — 128 objek / 806.263 byte, restore `verified=true`,
      `mismatch=0`. Lihat `docs/backup.md`.
- [ ] `pg_dump` + restore Postgres — butuh A7 (publish mart) + D1 + akses `5432`.
- [ ] Backup checkpoint Spark/Kafka — butuh job stream berjalan.

## Keputusan yang harus disepakati

- [ ] **Path Bronze stream**: `s3a://traffic/bronze` (sekarang di kode A4) vs
      `s3a://traffic/bronze/stream`. Batch ada di `bronze/batch/`; `VACUUM` pada
      tabel Delta di `bronze/` berisiko menghapus file batch yang tidak tercatat.
- [ ] **Path final `dim_*`**: `silver/dim_*` (dipakai sekarang) atau `gold/`.
- [ ] **Skema `pipeline_runs` di Postgres** — samakan dengan Delta di atas.

## Dokumen yang belum (F-20)

- [x] **ADR-02** (storage/format/partisi/retensi) — `docs/adr/ADR-02-storage.md`.
- [x] **ADR-05** (recovery/backup) — `docs/adr/ADR-05-recovery.md`.
- [x] **Runbook** — `docs/runbook.md`.
- [x] **F-18 coverage** — 49%, `docs/testing.md`.
- [ ] Video demo + skrip demo 10 menit.
- [ ] Benchmark F-19 (Kesan) dan access matrix F-16 (IIM).
