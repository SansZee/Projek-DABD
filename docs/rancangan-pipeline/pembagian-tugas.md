# Pembagian Tugas — Traffic Violation Mesh

Deadline: **21 Desember 2026** · 4 orang · 21 hari kalender (28 Nov – 18 Des)
Rujukan rencana: [`pipeline-end-to-end.md`](pipeline-end-to-end.md)

Dokumen ini memecah rencana end-to-end menjadi tugas yang bisa dikerjakan paralel.
Setiap tugas menyebut bagian rencana yang dirujuk (`§`) dan bukti yang harus ada.
Kode A–D dipakai di seluruh dokumen; nama pelaksana ada di tabel beban.

---

## 1. Ringkasan beban

| Kode | Nama | Peran | Estimasi | Status |
|---|---|---|---:|---|
| A | **Kesan** | Platform & stream lead | ±17 pd | kritis (jalur utama) |
| B | **Kayla** | Batch, DQ & governance | ±16 pd | kritis (data batch) |
| C | **Bagus** | ML engineer | ±15 pd | menunggu Gold |
| D | **IIM** | Serving, ops & security | ±16,5 pd | menunggu mart |

Total ±64,5 person-day. Kapasitas 4 × 15 hari = 60 pd, jadi ada defisit ±4,5 pd.
Defisit ditutup dengan 2–3 malam di minggu 16–18 Des, bukan dengan menambah fitur.

**Pembagian ADR** (wajib, TBP §3.3):
**Kesan** (A) = ADR-01 (broker) + ADR-03 (processor) ·
**Kayla** (B) = ADR-02 (storage) + ADR-05 (recovery) ·
**Bagus** (C) = ADR-04 (inference) ·
**IIM** (D) = keamanan + threat checklist.
Setiap orang juga memilik satu bagian demo, karena penilaian menuntut tiap anggota
bisa menjelaskan komponennya.

---

## 2. Timeline dan gerbang

Kolom berisi **ID tugas yang harus selesai** pada periode itu.

| Periode | Kesan (A) | Kayla (B) | Bagus (C) | IIM (D) | Gerbang |
|---|---|---|---|---|---|
| 28 Nov – 2 Des | A1, A2, A3, A9 | B1, B2 | C1, C2 (mulai tulis) | D1, D5 (mulai) | compose sehat + event nyata masuk topik |
| 3 – 8 Des | A4, A5 | B3, B4 | C2 (kode + uji data awal) | D2, D5 | Silver stream + `dim_*` siap |
| 9 – 15 Des | A6, A7 | B5, B6, B7 | C2 selesai, C3, C4, C5, C8 | D3, D4, D6 | Gold → Postgres (12 Des); API + dashboard + `prediction` (15 Des) |
| 16 – 18 Des | A8 | B8, B9 | C6, C7, C9 | D7 + hardening | semua bukti F-01..F-20 terkumpul |
| 19 – 20 Des | demo + video | runbook + evidence | laporan ML | access matrix + audit | demo 10 menit lancar tanpa perbaikan |
| 21 Des | deadline | — | — | — | submit/demo |

Gerbang keras: **2 Des** compose + event; **8 Des** Silver + dimensi; **12 Des**
Gold → Postgres; **15 Des** API + dashboard + prediction; **18 Des** semua bukti.
Kalau gerbang 12 Des tidak lulus, **pangkas benchmark dan kedalaman dokumentasi**,
bukan fitur WAJIB.

---

## 3. Detail tugas

Format: `ID · tugas · ref · estimasi · prasyarat · bukti selesai`.
Centang di kolom Status saat selesai dan tambahkan satu baris di `docs/evidence.md`.

### A — Kesan · Platform & stream lead

| Status | ID | Tugas | Ref | pd | Prasyarat | Bukti selesai |
|---|---|---|---|---|---|---|
| ☑ | A1 | Compose inti: Kafka KRaft, MinIO, Postgres, network, volume, healthcheck | §3, §19, F-01 | 2 | — | `compose ps` sehat; volume bertahan setelah restart |
| ☑ | A2 | `schema/violation.avsc`, `schema/vehicle_seen.avsc`, `edge/pipeline.py` (producer Avro) | §4.1, F-04 | 2 | A1 | 2 topik terisi event dari CCTV/klip nyata |
| ☑ | A3 | Konfigurasi topik: 3 partisi, key `camera_id`, retention 7 hari, acks/idempotence | §4.1 | 0,5 | A2 | `kafka-topics --describe` + contoh key/offset |
| ☑ | A4 | Spark streaming Kafka → Bronze Delta + checkpoint MinIO | §7.1 | 2 | A2 | payload + offset tersimpan, bisa replay |
| ☑ | A5 | Silver: parse Avro, `withWatermark`, dedup `event_id`, DLQ | §7.2, F-05 | 3 | A4 | duplikat jadi 1 baris; event telat masuk DLQ |
| ☑ | A6 | Gold: agregat 15 menit/1 jam + join `dim_*` | §5, §7.3, F-06 | 3 | A5, B4 | Delta Gold idempoten; agregat direkonsiliasi ke fakta |
| ☑ | A7 | `foreachBatch` → MERGE Postgres + uji restart konsumen | §7.4, F-04 | 2 | A6, D1 | konsumen mati → pending diproses setelah hidup |
| ☑ | A8 | Benchmark stream + ADR-01/03 | §18, §21 | 2 | A7 | CSV p50/p95 latency, throughput, analisis |
| ☑ | A9 | Service Caddy di compose (routing + TLS) | §14 | 0,5 | A1 | `https://localhost` membuka service |

### B — Kayla · Batch, DQ & governance

[Hasil uji 22 Desember dan bukti per task](../kayla-batch.md). B1 mencakup dokumentasi sumber, batas pemakaian ulang perlu dikonfirmasi. B6–B8 sudah diuji untuk cakupan batch lokal. Kotak tetap terbuka sampai tersedia rekaman gate, lineage Spark dan restore mart berisi data di laptop tim.

| Status | ID | Tugas | Ref | pd | Prasyarat | Bukti selesai |
|---|---|---|---|---|---|---|
| ☑ | B1 | Verifikasi 3 sumber batch (registry ATCS, BMKG, kalender) + catat lisensi | §4.2, F-02 | 1 | — | contoh respons nyata + catatan legal |
| ☑ | B2 | Prefect server+worker di compose, flow skeleton + retry | §9 | 1,5 | A1 | flow hello sukses, run history terlihat |
| ☑ | B3 | Ingest 3 sumber → Bronze + manifest (`batch_id`, checksum, row count) | F-02 | 2 | B1, B2 | dua run snapshot sama tidak dobel |
| ☑ | B4 | Silver dimensi + Delta MERGE (SCD-1) | §6, F-03 | 2 | B3 | `dim_camera/weather/calendar` terisi |
| ☑ | B5 | Backfill `--start/--end` + bukti rerun | F-03 | 1,5 | B4 | rentang sama 2× → hasil semantik sama |
| ☐ | B6 | DQ: not-null, range, unique, cross-dataset + quarantine + `dq_report` + gate | §8, F-08 | 2,5 | A6, B4 | report pass/fail + threshold memblokir publish |
| ☐ | B7 | `catalog.yaml`, lineage JSON per run, `pipeline_runs` | §15, F-09 | 1,5 | B4 | satu rantai bronze→silver→gold dengan `run_id` |
| ☐ | B8 | Backup + restore drill (`pg_dump`, `mc mirror`) | §16, F-17 | 2 | A7, B4 | checksum before/after + timeline |
| ☑ | B9 | Data dictionary + evidence index | §15, F-20 | 1,5 | B4 | semua dataset & bukti F tertaut |

### C — Bagus · ML engineer

| Status | ID | Tugas | Ref | pd | Prasyarat | Bukti selesai |
|---|---|---|---|---|---|---|
| ☑ | C1 | MLflow (backend Postgres, artifact MinIO) | F-11 | 1,5 | A1 | `mlflow-hello` tersimpan di Postgres dan artifact diverifikasi di MinIO; `platform/evidence/c1/runtime-20261213.txt` |
| ☐ | C2 | Feature builder `features_camera_hourly` + label jam berikutnya (kode bisa ditulis sejak 28 Nov, data menunggu A6+B4) | §10 | 2,5 | A6, B4 | tabel fitur + definisi label |
| ☐ | C3 | Eksperimen baseline (seasonal naive) vs kandidat (HistGradientBoosting) | F-11 | 3 | C2 | 2 run di test set sama, MAE/RMSE |
| ☐ | C4 | Registry + versioning (git SHA, versi dataset Delta, stage) | F-11 | 1 | C3 | model Staging, metadata lengkap |
| ☐ | C5 | Batch inference → tabel `prediction` | F-12 | 2,5 | C4, D1 | `input_record_id`, `model_version`, `predicted_at` |
| ☐ | C6 | Validasi input + fallback baseline + status rejected/fallback | F-12 | 1 | C5 | satu input invalid tercatat |
| ☐ | C7 | Benchmark ML + ADR-04 | §18 | 1,5 | C5 | CSV metrik vs baseline |
| ☐ | C8 | Spek panel ML untuk dashboard (diserahkan ke D) | §12, F-13 | 0,5 | C5 | daftar metrik/kolom |
| ☑ | C9 | Bantu D: panel ML Streamlit dan uji alert | §12–13 | 1,5 | D4, D6 | AppTest panel dengan fixture dan revalidasi alert D6; `platform/evidence/c9/runtime-20261213.txt` |

### D — IIM · Serving, ops & security

| Status | ID | Tugas | Ref | pd | Prasyarat | Bukti selesai |
|---|---|---|---|---|---|---|
| ☐ | D1 | DDL mart + role Postgres (`svc_etl`, `svc_api`, `svc_mlflow`, `svc_prefect`) | §5, §11, F-07 | 2 | — | mart + ACL diuji |
| ☐ | D2 | FastAPI: 3 endpoint baca + `/health` + `/metrics` + OpenAPI | F-10 | 3 | D1 | contoh 200/400 + OpenAPI |
| ☐ | D3 | JWT role admin/operator/viewer + `api_audit` + uji 401/403 | F-16 | 2 | D2 | viewer ditolak di aksi admin, audit tercatat |
| ☐ | D4 | Streamlit: 4 metrik, filter tanggal+kamera, freshness, panel ML | §12, F-13 | 3,5 | D1, C8 | dashboard konsisten dengan SQL |
| ☑ | D5 | Prometheus + Loki + Promtail + exporter + dashboard ops | §13, F-14 | 3 | A1 | metrik & log JSON dengan `run_id`; validasi runtime di `platform/evidence/f14/runtime-20261213.txt` |
| ☑ | D6 | 3 alert + webhook receiver + uji trigger→kirim→clear | F-15 | 2 | D5 | firing→resolved `ServiceDown` terekam di `ops.alerts`/Loki; `platform/evidence/f15/runtime-20261213.txt` |
| ☑ | D7 | Caddy: routing, TLS self-signed, port map, access matrix, threat checklist | §14, F-16 | 1,5 | A9, D2 | HTTPS routing/401/403 dan port map tervalidasi; `platform/evidence/f16/d7-runtime-20261213.txt` |

---

## 4. Kontrak serah-terima

| Dari | Ke | Kapan | Isi |
|---|---|---|---|
| Kesan (A) | Kayla, Bagus, IIM | 1 Des | skema Avro, nama topik, path Delta, `docker-compose.yml` |
| IIM (D) | Kesan (A) | 1 Des | nama tabel/kolom mart, `.env.example`, token 3 role |
| Kayla (B) | Kesan, Bagus | 9 Des | `dim_camera`, `dim_weather`, `dim_calendar` di Gold |
| Kesan (A) | Bagus, IIM | 10 Des | `gold/features_camera_hourly` + `fact_*` + `agg_*` |
| Kesan (A), Kayla (B) | IIM (D) | 10 Des | definisi mart final (kolom + grain) |
| Bagus (C) | IIM (D) | 13 Des | tabel `prediction` + kontrak endpoint |
| IIM (D) | semua | 15 Des | API + dashboard siap demo, link akses |
| semua | Kayla (B) | 18 Des | bukti per F untuk `docs/evidence.md` |

Aturan: penyerah wajib menulis satu paragraf di `docs/evidence.md` (apa, di mana,
cara mengulang). Penerima wajib menjalankan minimal sekali sebelum menandai selesai.

---

## 5. Bukti per orang (untuk rubrik)

| Orang | Bukti yang harus ia bisa tunjukkan |
|---|---|
| Kesan (A) | compose + healthcheck, `kafka-topics --describe`, grafik lag, log restart/replay, checkpoint |
| Kayla (B) | manifest + checksum, log rerun/backfill, `dq_report`, `catalog.yaml`, `lineage/*.json`, log restore |
| Bagus (C) | 2 run MLflow berdampingan, artifact + versi dataset, tabel prediction, uji input invalid |
| IIM (D) | OpenAPI + 401/403, dashboard walkthrough, contoh log JSON, alert timeline, access matrix |

---

## 6. Aturan kerja

- Sinkron 30 menit tiap Senin dan Kamis; status per tugas (selesai/macet) bukan cerita.
- Macet > 2 jam: tulis di grup + tag pemilik kontrak; jangan diam sampai gerbang.
- Tidak merge ke `main` tanpa test/bukti dan satu baris evidence.
- Data sintetis dilarang; `runs/*-synthetic.jsonl` lama tidak boleh dipakai.
- Jangan menunggu data lengkap untuk membangun UI/API: pakai data nyata yang sudah ada
  (rekaman) dan tandai `freshness` apa adanya.

---

## 7. Daftar pangkas kalau tertinggal (urutan dari paling aman)

1. Kedalaman benchmark (F-19): cukup satu skenario per komponen.
2. Panel ops Grafana tambahan; sisakan 3 alert + 4 panel inti (F-14/F-15).
3. Data dictionary diringkas ke tabel 1 halaman.
4. Video demo dipendekkan; pastikan tetap menunjukkan trigger alert dan restore.

Yang **tidak boleh** dipangkas: DQ gate, dedup/watermark/DLQ, auth 401/403,
backup+restore, lineage, dan tiga alert.
