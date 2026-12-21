# Peta Requirement → Bukti (F-01..F-20)

Diperbarui: 21 Desember 2026 (14:15 WIB). Status jujur: `selesai`, `sebagian`, `belum`.
Jangan menaikkan status tanpa artefak yang bisa dibuka orang lain.

Ringkasan naratif & *tech stack* lengkap: [`laporan/RINGKASAN-PROJEK.md`](../laporan/RINGKASAN-PROJEK.md).

| Req | Requirement (ringkas) | Owner | Status | Bukti / lokasi |
|---|---|---|---|---|
| F-01 | Compose + inventory port/volume + log deploy + healthcheck | Kesan | sebagian | `docker-compose.yml`, healthcheck; Caddy HTTPS 443 sebagai ingress, API/Streamlit internal, Postgres lokal IIM bind `${POSTGRES_HOST_IP:-127.0.0.1}:5432` (`100.88.120.107` via Tailscale), observability loopback. **Belum lengkap:** inventory volume formal belum didokumentasikan. |
| F-02 | Flow ingest + manifest checksum + rerun snapshot | Kayla | **selesai** | `docs/batch-sources.md`, `docs/evidence.md` (B1, B3), `platform/evidence/b1/`, `platform/evidence/b3/`. |
| F-03 | Kode transform + uji rerun/backfill | Kayla | **selesai** | `docs/evidence.md` (B4, B5), `platform/evidence/b4/`, `platform/evidence/b5/`. |
| F-04 | Producer/consumer + config topik + lag + log restart | Kesan | sebagian | Topik 3 partisi + producer Avro aktif live di Kesan (`100.102.224.96:9092`); refresh inkremental via `scripts/refresh_live.ps1` (`checkpoints/bronze_kesan`) menarik data baru hingga `2026-12-21 14:00 WIB` (`maxOffsetsBehindLatest=0`). **Belum lengkap:** log uji restart Kafka penuh belum dihimpun. |
| F-05 | Watermark/dedup/DLQ + query before/after | Kesan | **selesai** | Uji dedup/DLQ historis + live E2E 21 Des (refresh `14:06 WIB`): Silver memproses **`39.371` `vehicle_seen`** dan **`567` `violation`** dari stream live Kesan tanpa error schema. Bukti: `platform/spark/silver_stream.py`, `platform/evidence/live-e2e-20261221.txt`. |
| F-06 | Struktur Delta 3 layer + query per layer | Kesan | **selesai** | Live E2E 21 Des dari Kafka Kesan (`100.102.224.96:9092`) ke MinIO lokal IIM: Bronze (`checkpoints/bronze_kesan`), Silver (`39.371` vehicle / `567` violation), Gold (`fact_vehicle_pass`, `fact_violation`, `agg_traffic_15m`, `agg_violation_hourly`, `features_camera_hourly`) — direproduksi lewat `scripts/refresh_live.ps1`. Bukti: `platform/evidence/live-e2e-20261221.txt`. |
| F-07 | `DESCRIBE HISTORY` + demo MERGE + schema evolution | Kesan/IIM | sebagian | MERGE `dim_*` dan Gold rerun berjalan idempoten. **Belum lengkap:** artefak output `DESCRIBE HISTORY` & demo *schema evolution* belum dihimpun. |
| F-08 | Report DQ + quarantine + threshold | Kayla | **selesai** | Live DQ 21 Des (`run dq-20261221T070649230345` via `scripts/refresh_dq.ps1`): **6/6 dataset `pass`**, 34 aturan, `vehicle_seen` `39.371`, `violation` `567`, `cross_dataset_facts` `19/19`, `dim_camera` `152`, `dim_weather` `54`, `dim_calendar` `55`. Dua temuan `warn` non-blocking (`dim_camera.adm4_coverage` 20/152 & `violation.event_time_window` 1/567 dari 13 Des). Bukti: `docs/dq.md`, `platform/evidence/b6/`, `platform/evidence/live-e2e-20261221.txt`. |
| F-09 | `catalog.yaml` + `lineage/{run_id}.json` + `publish-ops` | Kayla | **selesai** | `governance/catalog.yaml`, `lineage/*.json`, `docs/evidence.md` (B7); `publish-ops` 21 Des (`14:06 WIB`) meng-upsert `ops.pipeline_runs` `4` baris dan `ops.dq_report` **`141` baris total** (`80` pada 21 Des; API otomatis mengembalikan run terbaru `40` baris / `6` summary). |
| F-10 | DDL mart + OpenAPI + contoh 200/400/401/403 | IIM | **selesai** | Postgres lokal IIM (`100.88.120.107:5432`) terisi penuh s.d. **`2026-12-21 14:00 WIB`**: `mart_traffic_hourly` **`19`**, `mart_violation_hourly` **`33`**, `mart_camera_daily` **`4`**, `mart_freshness` **`5`**, `mart_predictions` **`15`**. Seluruh endpoint `/health`, `/api/v1/traffic`, `/violations`, `/camera-daily`, `/predictions` (latest `3` / range `15`), dan `/quality` (run terbaru `40` baris, `6/6` pass) HTTP 200; smoke 401/403/200 lulus; role `svc_ml_publish` teruji *least-privilege*. Bukti: `platform/evidence/live-e2e-20261221.txt`, `platform/evidence/f16/`. |
| F-11 | MLflow 2 run + laporan test set | Bagus | sebagian | C1 tervalidasi (`platform/evidence/c1/runtime-20261213.txt`). Live run C2–C4 (`platform/evidence/ml-live-20261221.txt`) pada SQLite/Delta lokal Bagus: 2 run (`baseline-seasonal-naive` MAE `323,17` vs `HistGradientBoosting` MAE `592,00`), model `traffic-forecast` v1 `Staging`. Masih memakai data 3 jam (`train=3`, `test=3`) dan belum di-rerun ke MLflow/MinIO pusat. |
| F-12 | Tabel `prediction` + log inference + input ditolak | Bagus | **selesai** | Live run C5/C6 (`platform/evidence/ml-live-20261221.txt`): 9 baris fallback + 1 injected invalid row `rejected`. Pada 21 Des, Bagus mem-publish **15 baris prediksi nyata** (`JGJ-157`, `JGJ-167`, `JGJ-172`, `10:00–14:00 WIB`, `baseline-seasonal-naive`, `is_fallback=true`) ke `mart.mart_predictions` di Postgres IIM (`100.88.120.107:5432`) via role `svc_ml_publish`; terverifikasi SQL & `GET /api/v1/predictions` HTTP 200 (`platform/evidence/live-e2e-20261221.txt`). |
| F-13 | Walkthrough Streamlit + query pembanding | IIM/Bagus | **selesai** | Dashboard **Dark Command Center** (`platform/dashboard/app.py`, commit `5dd0078` + update cuaca BMKG live) menampilkan hero banner, 4 KPI utama, grafik area Altair (kendaraan & pelanggaran s.d. `14:00 WIB`), rekap kamera, distribusi pelanggaran, Panel Prediksi ML (15 baris nyata Bagus), **3 kartu kondisi cuaca terkini BMKG** per `adm4` kamera aktif (cache 15 mnt), serta Freshness & tabel DQ 6/6 pass + expander 34 aturan. `ui_check.py` lulus **2/2 OK** tanpa warning (`2.898s`), dan browser user sudah memverifikasi `https://localhost/` dengan data live. |
| F-14 | Export metrik + log JSON + dashboard ops | IIM | **selesai** | Stack observability lokal tervalidasi (`platform/evidence/f14/runtime-20261213.txt`, `docs/observability.md`). Pada 21 Des Grafana (`127.0.0.1:3000`), Prometheus (`127.0.0.1:9090`), Loki, Promtail, Alertmanager, cAdvisor, dan exporters aktif kembali (`--no-build`). *(Opsional: port exporter `9100`/`9182`/`9308`/`8080` di laptop Kesan masih tertutup.)* |
| F-15 | Config alert + log notifikasi + timeline | IIM | **selesai** | Tiga rule lulus `promtool`; Alertmanager/webhook berautentikasi mengirim firing/resolved; simulasi `ServiceDown` nyata firing→resolved tercatat di `ops.alerts` & Loki. Bukti: `platform/evidence/f15/runtime-20261213.txt`, `docs/observability.md`. |
| F-16 | Access matrix + tes 401/403 + audit log | IIM | **selesai** | Runtime lokal: viewer GET mart 200, anonymous 401, viewer admin/trigger 403, admin audit 200, operator trigger `publish-ops` Completed; MinIO service accounts & D7 port map lulus; role Postgres least-privilege `svc_ml_publish` (hanya `SELECT/INSERT/UPDATE` pada `mart.mart_predictions`) teruji allow/deny via TCP. Bukti: `platform/evidence/f16/runtime-20261213.txt`, `platform/evidence/f16/d7-runtime-20261213.txt`, `platform/evidence/live-e2e-20261221.txt`. |
| F-17 | Manifest backup + perintah restore + checksum | Kayla | sebagian | `docs/backup.md`, `platform/evidence/b8/`; MinIO selesai; drill Postgres lokal pasca-D3 memulihkan 8 tabel mart/ops termasuk 13 baris `ops.api_audit` (`platform/evidence/f16/runtime-20261213.txt`). **Belum lengkap:** ulangi `pg-backup` pasca data live 21 Des untuk snapshot final. |
| F-18 | Laporan pytest + coverage | semua | **selesai** | Suite terbaru 21 Des: **134 passed**, 55 warnings, coverage **64%** (`3336` stmts, `1196` miss, target ≥40%). Ditambah `ui_check.py` **2/2 OK** tanpa warning di container `traffic-dashboard:local`. Bukti: `docs/testing.md`, `platform/evidence/f18/coverage-20261221.txt`. |
| F-19 | CSV/grafik benchmark + analisis | Kesan/Bagus | **selesai** | Benchmark stream: `docs/bench/stream.csv` + ADR-01/03. Benchmark ML: `docs/bench/ml_benchmark.csv` (`baseline_seasonal_naive` vs `candidate_hist_gbdt`, fit/infer p50/p95, MAE/RMSE/MAPE) + `docs/adr/ADR-04-inference.md` + `platform/evidence/ml-live-20261221.txt`. |
| F-20 | README, ADR-01..05, runbook, evidence index, demo | semua | sebagian | ADR-01..05, runbook, data dictionary, evidence index, coverage map, `laporan/RINGKASAN-PROJEK.md`, `laporan/PROGRESS-HARIAN-2026-12-21.md`, dan script `scripts/refresh_{live,dq}.ps1` tersedia. **Belum lengkap:** skrip & rekaman video demo 10 menit belum selesai. |

## Ringkasan Skor Pemenuhan

- **`F-01` – `F-10`:** **7 `selesai`**, **3 `sebagian`** (`F-01`, `F-04`, `F-07`), **0 `belum`**.
- **`F-11` – `F-20`:** **7 `selesai`**, **3 `sebagian`** (`F-11`, `F-17`, `F-20`), **0 `belum`**.
- **Total `F-01` – `F-20`:** **14 `selesai`**, **6 `sebagian`**, **0 `belum`**.

## Cara membaca status

- **selesai**: artefak ada dan bisa dijalankan ulang sesuai kolom "cara mengulang" di `docs/evidence.md`.
- **sebagian**: sebagian artefak ada, tetapi acceptance belum terpenuhi atau menunggu komponen lain.
- **belum**: belum ada artefak.

## Yang masih perlu dirampungkan sebelum submit/demo

1. **F-01 / F-04 / F-07** — dokumentasikan inventory volume (`docker volume ls`), rekam log singkat uji restart Kafka, dan simpan contoh `DESCRIBE HISTORY` / *schema evolution* Delta.
2. **F-17** — ulangi `pg-backup` setelah data live 21 Des (`14:06 WIB`) untuk snapshot cadangan final.
3. **F-20** — siapkan skrip & rekaman video demo 10 menit menggunakan dashboard live `https://localhost/` dan Grafana `http://127.0.0.1:3000`.
4. **F-11 (opsional lanjutan)** — jalankan ulang tracking MLflow ke server MLflow/MinIO bersama setelah riwayat observasi lintas jam ≥14 hari.
5. **F-14 (opsional)** — tambahkan `kafka-exporter` mengarah ke broker Kesan (`100.102.224.96:9092`) dan `node_exporter` di mesin Kesan (`100.102.224.96:9100`) jika ingin memantau hardware Kesan di Grafana.
