# Peta Requirement → Bukti (F-01..F-20)

Diperbarui: 30 November 2026. Status jujur: `selesai`, `sebagian`, `belum`.
Jangan menaikkan status tanpa artefak yang bisa dibuka orang lain.

| Req | Requirement (ringkas) | Owner | Status | Bukti / lokasi |
|---|---|---|---|---|
| F-01 | Compose + inventory port/volume + log deploy + healthcheck | Kesan | sebagian | `docker-compose.yml`, healthcheck, Caddy TLS; inventory port/volume & log deploy belum |
| F-02 | Flow ingest + manifest checksum + rerun snapshot | Kayla | **selesai** | `docs/batch-sources.md`, `docs/evidence.md` (B1, B3), `platform/evidence/b1/`, `platform/evidence/b3/` |
| F-03 | Kode transform + uji rerun/backfill | Kayla | **selesai** | `docs/evidence.md` (B4, B5), `platform/evidence/b4/`, `platform/evidence/b5/` |
| F-04 | Producer/consumer + config topik + lag + log restart | Kesan | sebagian | topik 3 partisi + producer Avro + offset; lag/restart Kafka belum direkam penuh |
| F-05 | Watermark/dedup/DLQ + query before/after | Kesan | **selesai** | duplikat tetap 849; record rusak DLQ 0→1; `platform/spark/silver_stream.py` |
| F-06 | Struktur Delta 3 layer + query per layer | Kesan | sebagian | Bronze 1.241, Silver stream/dimensi, 5 Gold A6 tables ada; batch Bronze Kayla belum disalin ke MinIO platform |
| F-07 | `DESCRIBE HISTORY` + demo MERGE + schema evolution | Kesan/IIM | sebagian | MERGE `dim_*` dan Gold rerun ada; bukti `DESCRIBE HISTORY`/schema evolution belum dihimpun |
| F-08 | Report DQ + quarantine + threshold | Kayla | sebagian | `[LOCAL]` stream 1.233 violation + 42.645 vehicle pass; cross 16/16 pass; gate default PASS, include-warn BLOCKED; kanonik menunggu Silver/Gold Kesan |
| F-09 | `catalog.yaml` + `lineage/{run_id}.json` + `publish-ops` | Kayla | **selesai** | `governance/catalog.yaml`, `lineage/*.json`, `docs/evidence.md` (B7); `publish-ops` 7 run/76 DQ lokal; `[LOCAL]` lineage stream/Gold |
| F-10 | DDL mart + OpenAPI + contoh 200/400/401/403 | IIM | sebagian | API FastAPI lokal: 4 endpoint baca, OpenAPI, `/health`, `/metrics`; tes API 8/8 dan smoke container lulus (`platform/tests/test_api.py`, `docs/runbook.md`). Mart traffic/violations/predictions masih kosong di Postgres lokal; contoh 200/400 diuji, sedangkan 401/403 menunggu auth F-16. |
| F-11 | MLflow 2 run + laporan test set | Bagus | belum | — |
| F-12 | Tabel `prediction` + log inference + input ditolak | Bagus | belum | — |
| F-13 | Walkthrough Streamlit + query pembanding | IIM/Bagus | belum | — |
| F-14 | Export metrik + log JSON + dashboard ops | IIM | belum | — |
| F-15 | Config alert + log notifikasi + timeline | IIM | belum | — |
| F-16 | Access matrix + tes 401/403 + audit log | IIM | belum | Caddy TLS self-signed ada; auth API/role test belum |
| F-17 | Manifest backup + perintah restore + checksum | Kayla | sebagian | `docs/backup.md`, `platform/evidence/b8/`; MinIO selesai; Postgres lokal `[LOCAL]` 7 run/76 DQ verified, bersama menunggu A7/D1/5432 |
| F-18 | Laporan pytest + coverage | semua | **selesai** | 60 test pass, coverage **48%**; `docs/testing.md`, `platform/evidence/f18/` |
| F-19 | CSV/grafik benchmark + analisis | Kesan | sebagian | `docs/bench/stream.csv` + ADR-01/03; grafik dan analisis tertulis belum |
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
