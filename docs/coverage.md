# Peta Requirement → Bukti (F-01..F-20)

Diperbarui: 30 November 2026. Status jujur: `selesai`, `sebagian`, `belum`.
Jangan menaikkan status tanpa artefak yang bisa dibuka orang lain.

| Req | Requirement (ringkas) | Owner | Status | Bukti / lokasi |
|---|---|---|---|---|
| F-01 | Compose + inventory port/volume + log deploy + healthcheck | Kesan | sebagian | `docker-compose.yml`, healthcheck service; inventory port/volume & log deploy belum |
| F-02 | Flow ingest + manifest checksum + rerun snapshot | Kayla | **selesai** | `docs/batch-sources.md`, `docs/evidence.md` (B1, B3), `platform/evidence/b1/`, `platform/evidence/b3/` |
| F-03 | Kode transform + uji rerun/backfill | Kayla | **selesai** | `docs/evidence.md` (B4, B5), `platform/evidence/b4/`, `platform/evidence/b5/` |
| F-04 | Producer/consumer + config topik + lag + log restart | Kesan | sebagian | topik 3 partisi + producer Avro ada; lag & log restart belum |
| F-05 | Watermark/dedup/DLQ + query before/after | Kesan | sebagian | `platform/spark/silver_stream.py`; bukti before/after & DLQ belum |
| F-06 | Struktur Delta 3 layer + query per layer | Kesan | sebagian | Bronze stream, Silver stream/dimensi, dan 5 Gold A6 tables ada; batch Bronze Kayla belum disalin ke MinIO platform |
| F-07 | `DESCRIBE HISTORY` + demo MERGE + schema evolution | Kesan/IIM | sebagian | MERGE `dim_*` dan Gold rerun ada; bukti `DESCRIBE HISTORY`/schema evolution belum dihimpun |
| F-08 | Report DQ + quarantine + threshold | Kayla | sebagian | aturan B6 ada; rerun report terhadap Silver stream + Gold lokal dan bukti threshold masih perlu |
| F-09 | `catalog.yaml` + `lineage/{run_id}.json` | Kayla | **selesai** | `governance/catalog.yaml`, `lineage/*.json`, `docs/evidence.md` (B7) |
| F-10 | DDL mart + OpenAPI + contoh 200/400/401/403 | IIM | sebagian | D1 lima mart + role/ACL diterapkan; A7 mengisi 4 mart (traffic, violation, daily, freshness); OpenAPI/API dan contoh respons belum |
| F-11 | MLflow 2 run + laporan test set | Bagus | belum | — |
| F-12 | Tabel `prediction` + log inference + input ditolak | Bagus | belum | — |
| F-13 | Walkthrough Streamlit + query pembanding | IIM/Bagus | belum | — |
| F-14 | Export metrik + log JSON + dashboard ops | IIM | belum | — |
| F-15 | Config alert + log notifikasi + timeline | IIM | belum | — |
| F-16 | Access matrix + tes 401/403 + audit log | IIM | belum | — |
| F-17 | Manifest backup + perintah restore + checksum | Kayla | sebagian | `docs/backup.md`, `platform/evidence/b8/`; MinIO selesai, Postgres menunggu A7/D1 |
| F-18 | Laporan pytest + coverage | semua | **selesai** | 49 test pass, coverage **49%**; `docs/testing.md`, `platform/evidence/f18/` |
| F-19 | CSV/grafik benchmark + analisis | Kesan | belum | — |
| F-20 | README, ADR-01..05, runbook, evidence index, demo | semua | sebagian | `docs/README.md`, `docs/evidence.md`, `docs/data_dictionary.md`, `docs/coverage.md`, `docs/adr/ADR-02-storage.md`, `docs/adr/ADR-05-recovery.md`, `docs/runbook.md`; demo/video belum |

## Cara membaca status

- **selesai**: artefak ada dan bisa dijalankan ulang sesuai kolom "cara mengulang" di `docs/evidence.md`.
- **sebagian**: sebagian artefak ada, tetapi acceptance belum terpenuhi atau menunggu komponen lain.
- **belum**: belum ada artefak.

## Yang paling dekat selesai

1. **F-08** — jalankan `uv run dq-run` terhadap Silver stream + Gold yang sekarang tersedia dan simpan hasil integrasi.
2. **F-17** — begitu Postgres/mart tersedia, tambahkan `pg_dump`/`pg_restore` ke `docs/backup.md`.
3. **F-20** — tinggal video demo; ADR-02/05, runbook, data dictionary, dan evidence index sudah ada.
4. **F-16/F-19** — menunggu IIM (access matrix) dan Kesan (benchmark).
