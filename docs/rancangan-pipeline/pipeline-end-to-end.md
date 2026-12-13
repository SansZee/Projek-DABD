# Traffic Violation Mesh — Rencana Pipeline End-to-End

TBP: Advanced Data Platform Engineering · status: rencana, belum diimplementasi
Sumber requirement: `TBP_Advanced_Data_Platform.pdf` (F-01 s.d. F-20, rubrik 11 aspek)
Pembagian tugas 4 orang: [`pembagian-tugas.md`](pembagian-tugas.md)

---

## 0. Tujuan

Membangun satu use case terjadi: **pelanggaran lalu lintas dari CCTV kota**.
Edge mengekstrak event dari kamera, platform memproses stream + batch, menyimpan
medallion, melatih model, menyajikan mart dan API, dengan monitoring, alert,
keamanan, dan governance. Semua berjalan lokal/on-premise.

---

## 1. Ruang lingkup dan batasan

- **Wajib lokal**: Docker Compose di laptop data. Tanpa managed cloud.
- **Tanpa data sintetis**. Output `runs/*-synthetic.jsonl` lama tidak dipakai sebagai
  bukti apa pun.
- **Dua mesin**:
  - laptop edge (GPU, RTX 4050): CCTV → YOLO11l + ByteTrack → Avro → Kafka.
  - laptop data (Docker): Kafka, Spark, MinIO, Postgres, ML, dashboard, observability.
- Satu repositori, dua folder peran: `edge/` dan `platform/`.
- Label keluaran tetap **indikasi**, bukan putusan hukum.

---

## 2. Topologi

```
laptop edge (GPU)                          laptop data (Docker Compose)
┌──────────────────────────┐               ┌──────────────────────────────────────────────┐
│ CCTV HLS                 │               │ Kafka KRaft ── Spark Structured Streaming     │
│  └ YOLO11l + ByteTrack   │  Avro/TCP     │      │              │                       │
│  └ rules.py              │ ────────────► │      │              ▼                       │
│  └ pipeline.py (producer)│   :9092       │      │        MinIO + Delta (bronze/silver/gold)
└──────────────────────────┘               │      │              │                       │
                                           │  Kafka topic      Postgres ◄── Spark batch  │
├─ BMKG / registry / kalender ─ Prefect ──►│                      │                       │
                                           │            FastAPI + Streamlit               │
                                           │  Prometheus/Loki/Grafana/Alertmanager/Caddy  │
                                           └──────────────────────────────────────────────┘
```

Port publik hanya lewat Caddy (443, TLS self-signed). Sisanya bind `127.0.0.1`
atau network internal Compose.

---

## 3. Tech stack tetap

| Lapisan | Pilihan | Versi | Alasan singkat |
|---|---|---|---|
| Deployment | Docker Compose | v2 | Profil A, healthcheck, volume, restart |
| Broker | Apache Kafka KRaft | 3.9.x | Tanpa ZooKeeper; lag/offset terbaca |
| Serialisasi | Avro schemaless (`fastavro`) + `.avsc` di repo | 1.11.x | Spark `from_avro` langsung, tanpa SR |
| Batch + Stream | Apache Spark (PySpark) | 3.5.x | Satu engine, satu set jar |
| Table format | Delta Lake | 3.2.x | MERGE, time travel, schema evolution |
| Object store | MinIO | RELEASE terbaru | S3-compatible, lokal |
| Orkestrasi | Prefect | 3.x | Retry, backfill, riwayat run |
| Serving DB | PostgreSQL | 16 | Mart, role, backend MLflow/Prefect |
| API | FastAPI + Uvicorn | terbaru | OpenAPI, JWT, `/metrics` |
| ML | scikit-learn + MLflow | terbaru | Baseline vs kandidat, registry |
| Dashboard | Streamlit (bisnis) + Grafana (ops) | terbaru | Cepat, dua audiens |
| Metrik | Prometheus + node/cAdvisor/kafka/postgres exporter | terbaru | F-14 |
| Log | Loki + Promtail (JSON) | terbaru | Korelasi `run_id` |
| Alert | Alertmanager + webhook receiver | terbaru | 3 alert teruji |
| TLS/proxy | Caddy | 2.x | Sertifikat self-signed otomatis |
| Test | pytest + pytest-cov | terbaru | Coverage ≥ 40% |

**Sengaja tidak dipakai** (masuk ADR sebagai trade-off): Schema Registry, Airflow,
Flink, Iceberg, Trino, Kubernetes, DataHub/OpenMetadata, Kafka Connect, Grafana Alloy.

---

## 4. Kontrak data

### 4.1 Stream (Avro, value)

`schema/violation.avsc`

```
schema_version int      event_id string        session_id string
camera_id string        rule string            kind string
vehicle_class string    track_id int           event_ts long (ms)
started_ts long         duration_s double      inside_ratio double
flow_ratio double       anchor_x double        anchor_y double
label string
```

`schema/vehicle_seen.avsc`

```
schema_version int      event_id string        session_id string
camera_id string        track_id int           vehicle_class string
first_seen_ts long      conf double            anchor_x double
anchor_y double
```

Aturan:
- `event_id` unik: violation `camera/track/kind/started_ts`; vehicle `session/camera/track`.
- `session_id` = epoch ms saat worker mulai; membuat `track_id` unik antar-restart.
- `schema_version` naik saat field berubah; konsumen memilih `.avsc` sesuai versi.
- Topik: `traffic.violation.v1`, `traffic.vehicle_seen.v1`, `traffic.dlq.v1`.
- Key `camera_id`, 3 partisi, replication 1, retention 7 hari.
- Producer: `acks=all`, idempotence on, kompresi zstd. Delivery at-least-once,
  duplikat dibuang di Silver.

### 4.2 Batch (terstruktur/semi-terstruktur, nyata)

| Sumber | Format | Grain | Refresh | Lisensi |
|---|---|---|---|---|
| Registry kamera ATCS (`/home/getdata`) | JSON | kamera | harian | publik pemerintah |
| Prakiraan cuaca BMKG per `adm4` | JSON | jam | per jam | publik |
| Kalender libur nasional | CSV | tanggal | bulanan | publik |

Batch dipakai sebagai dimensi/fitur, bukan tempelan: `dim_camera`, `dim_weather`,
`dim_calendar` ikut di Gold dan fitur model.

Opsional (bonus): replay klip CCTV yang sudah direkam sebagai batch historis —
sumber sama, jalur terpisah, bisa diverifikasi.

---

## 5. Medallion (Delta di MinIO)

| Layer | Dataset | Grain / business key | Retensi |
|---|---|---|---|
| Bronze | `stream/violation_raw` | topic+partition+offset | 30 hari |
| Bronze | `stream/vehicle_raw` | topic+partition+offset | 30 hari |
| Bronze | `batch/{registry,weather,calendar}` | `batch_id` + file | 90 hari |
| Silver | `violation` | `event_id` (dedup) | 90 hari |
| Silver | `vehicle_seen` | `event_id` | 90 hari |
| Silver | `dim_camera`, `dim_weather`, `dim_calendar` | natural key | 365 hari |
| Silver | `quarantine_*` | `event_id` + alasan | 90 hari |
| Gold | `fact_violation` | `event_id` | 365 hari |
| Gold | `fact_vehicle_pass` | `event_id` | 365 hari |
| Gold | `agg_traffic_15m` | `camera_id, window_start` | 365 hari |
| Gold | `agg_violation_hourly` | `camera_id, hour_start, rule, kind` | 365 hari |
| Gold | `features_camera_hourly` | `camera_id, hour_start` | 365 hari |
| Gold | `prediction` | `camera_id, hour_start, model_version` | 180 hari |

Partisi Delta: `date(event_ts)` untuk fakta, `date` untuk dimensi.
Bronze wajib menyimpan payload asli + metadata ingest supaya bisa replay.

---

## 6. Batch pipeline

Alur per sumber: **fetch → bronze (raw + manifest) → silver (validasi/normalisasi) → gold (dimensi/agregat) → Postgres mart**.

- `batch_id = sha256(source|tanggal|isi)`; manifest berisi source, row count, checksum,
  `ingest_time`, `run_id`.
- Idempotensi: Delta `MERGE` pada natural key; menjalankan dua kali untuk snapshot yang
  sama tidak menambah baris.
- Retry: Prefect `retries=3`, `retry_delay_seconds=60`; kegagalan dicatat di
  `pipeline_runs(status='failed')`.
- Backfill: setiap flow menerima `--start/--end`; CLI Prefect menjalankan rentang itu
  ulang. Hasil semantik harus sama (dibuktikan dengan query pembanding).
- Update policy: dimensi `MERGE` (SCD-1); fakta append + dedup.

---

## 7. Stream pipeline

1. **Bronze**: `readStream` Kafka, simpan `key`, `value` (binary), `topic`, `partition`,
   `offset`, `ingest_ts` ke Delta. Checkpoint di MinIO. Bahan replay.
2. **Silver**: `from_avro(value, schema_json)` → cast tipe → `withWatermark(event_ts,
   "2 minutes")` → `dropDuplicates(["event_id"])` → DQ flag → valid/quarantine.
3. **Gold**: agregasi window 15 menit dan 1 jam (watermark), plus join dimensi.
4. **Serve**: `foreachBatch` → JDBC `MERGE` ke Postgres (`mart_*`) tiap micro-batch.
5. **DLQ**: parse error, `schema_version` tak dikenal, `event_ts` di luar
   `[now-7d, now+5m]`, atau DQ kritis → `traffic.dlq.v1` + tabel `quarantine`.

Policy waktu: `event_time` = `event_ts` dari edge; `processing_time` = `ingest_ts`.
Allowed lateness 5 menit. Event lebih lambat masuk DLQ (bukan dibuang diam-diam).

Uji: matikan konsumen saat producer jalan → backlog naik → hidupkan → semua pending
diproses dari checkpoint.

---

## 8. Data quality

Aturan minimum:

| Aturan | Contoh |
|---|---|
| Not null | `event_id`, `camera_id`, `event_ts`, `rule`, `kind` |
| Type/range | `0 ≤ anchor ≤ 1`, `duration_s > 0`, `conf ∈ [0,1]` |
| Unique | `event_id` unik per window |
| Business rule | `rule` ada di katalog, `camera_id` ada di `dim_camera` |
| Cross-dataset | jumlah `fact_vehicle_pass` ≥ jumlah `fact_violation` per jam |
| Freshness | `max(event_ts)` ≤ 10 menit dari sekarang |

Keluaran: `dq_report` (pass/fail count, rasio per aturan) + tabel quarantine.
Threshold: rasio invalid > 1% dalam 1 jam → status `degraded`; > 5% → blok publish Gold
dan kirim alert.

---

## 9. Orkestrasi (Prefect)

| Flow | Jadwal | Idempotensi |
|---|---|---|
| `ingest_registry` | harian 02:00 | MERGE by camera_id |
| `ingest_weather` | per jam :05 | MERGE by adm4+valid_at |
| `ingest_calendar` | bulanan | MERGE by date |
| `build_dimensions` | setelah ingest | MERGE |
| `publish_marts` | tiap 15 menit | MERGE staging→mart |
| `train_model` | mingguan | MLflow run baru |
| `batch_inference` | per jam | MERGE by camera+hour+model |
| `backup` | harian 03:00 | manifest + checksum |

Setiap run menulis `pipeline_runs(run_id, flow, status, started_at, ended_at, rows_in,
rows_out, error, git_commit)` dan `lineage/{run_id}.json`.

---

## 10. ML

- **Masalah**: forecast jumlah kendaraan 60 menit ke depan per kamera.
- **Label**: `vehicle_count` jam berikutnya dari `agg_traffic_15m`.
- **Fitur**: jam, hari, hari libur, cuaca (suhu/hujan/angin), lag 1/3/24 jam,
  rolling mean 3 jam, violation rate jam sebelumnya.
- **Split**: berbasis waktu (80/20, tanpa shuffle); CV time-series di train.
- **Baseline**: seasonal naive (`t-24h`) → MAE.
- **Kandidat**: `HistGradientBoostingRegressor` (seed tetap).
- **Tracking**: MLflow — params, MAE/RMSE/MAPE, artifact, git SHA, versi dataset Delta.
- **Registry**: `traffic-forecast`, stage Staging → Production setelah menang baseline.
- **Inference**: batch per jam; tulis `prediction(input_record_id, model_version,
  predicted_at, predicted_value, status)`; input invalid → `status=rejected`.
- **Fallback**: riwayat < 14 hari → pakai baseline, `status=fallback`, dicatat.

Batasan jujur: rekaman awal pendek, jadi model pertama lemah. Replay klip nyata dipakai
untuk menambah riwayat, dan itu dinyatakan di laporan.

---

## 11. Serving dan API

Postgres mart:
- `mart_traffic_hourly(camera_id, hour_start, vehicle_count)`
- `mart_violation_hourly(camera_id, hour_start, rule, kind, count)`
- `mart_camera_daily(camera_id, date, vehicles, violations, violation_rate)`
- `mart_predictions(camera_id, hour_start, model_version, predicted_count, predicted_at)`
- `mart_freshness(dataset, max_event_ts, updated_at)`

Lima query terdokumentasi (volume/jam, pelanggaran per jenis, rate harian, top kamera,
prediksi vs aktual). API read-only minimal 3:

| Endpoint | Param | Respons |
|---|---|---|
| `GET /api/v1/traffic` | `camera_id`, `from`, `to` | agregat per jam |
| `GET /api/v1/violations` | `camera_id`, `from`, `to`, `kind` | agregat pelanggaran |
| `GET /api/v1/predictions` | `camera_id`, `from`, `to` | prediksi + model_version |
| `GET /api/v1/quality` | `date` | DQ + freshness |
| `GET /health`, `GET /metrics` | — | liveness, Prometheus |

Error: tanggal invalid → 400 dengan pesan; tanpa token → 401; role salah → 403.

---

## 12. Dashboard

**Streamlit (bisnis)**:
- 4 metrik: kendaraan/jam, pelanggaran/jam, violation rate, prediksi jam depan.
- Filter: rentang tanggal + kamera (+ jenis pelanggaran).
- Panel freshness: update Gold terakhir, lag stream, DQ pass rate.
- Panel ML: prediksi vs aktual, versi model.

**Grafana (ops)**: lag Kafka, durasi job, p95 API, CPU/RAM container, status alert.

---

## 13. Observability dan alert

- Metrik: FastAPI `/metrics`, Spark Prometheus sink, kafka-exporter, postgres-exporter,
  cAdvisor, node-exporter.
- Log JSON: `{"ts","level","service","run_id","event","detail"}` → Promtail → Loki.
- D5 lokal dijalankan melalui profil Compose `observability`; Grafana/Prometheus
  hanya bind ke loopback. Langkah bootstrap, query `run_id`, dan batasan Docker
  Desktop dijelaskan di [`docs/observability.md`](../observability.md).
- Kafka tidak menunjukkan consumer group Spark yang berkomitmen. Karena itu
  metrik lag pipeline dibaca dari offset checkpoint Bronze dan dibandingkan
  dengan end offset broker; sebelum checkpoint tersedia, statusnya ditandai
  unavailable, bukan lag nol.
- Tiga alert (Alertmanager, threshold + window + severity + owner + runbook):

| Alert | Rule | Window | Severity |
|---|---|---|---|
| `JobFailed` | status run terakhir = failed | 5 m | critical |
| `StreamLagHigh` | consumer lag > 5000 | 5 m | warning |
| `ServiceDown` | `up{job!="spark"} == 0` | 2 m | critical |

Notifikasi: Alertmanager mengirim webhook internal berautentikasi; receiver
append-only menyimpan firing/resolved ke `ops.alerts` dan JSON log Loki. Tidak
ada Telegram. Spark dikecualikan dari `ServiceDown` karena job-nya on-demand.
Uji: matikan exporter permanen terpilih atau buat flow gagal lokal, lalu pulihkan
dan buktikan event firing→resolved tercatat.

---

## 14. Keamanan

- Caddy TLS self-signed menjadi satu-satunya ingress aplikasi publik pada port 443;
  port broker hanya bind ke IP privat/Tailscale, sementara Postgres, MinIO, MLflow,
  dan Prefect host ports loopback/Tailscale sesuai konfigurasi. API tidak punya host
  port langsung. Caddy tidak memproxy Prefect UI atau MinIO console; keduanya hanya
  tersedia lokal/privat. `/api/*` diteruskan tanpa memotong prefix.
- JWT HS256 dengan `sub`, `role`, `iss=traffic-mesh`, `aud=traffic-api`, `iat`,
  `exp`; secret di `.env` gitignored untuk demo lokal (atau Docker secret saat deploy).
  Semua role boleh GET mart, viewer tidak boleh trigger flow, operator/admin boleh
  trigger enam flow allowlist, dan admin boleh GET audit. User/token diterbitkan oleh
  identity issuer/script lokal; tidak ada endpoint CRUD user atau login publik.
- Postgres role terpisah: `svc_etl` (write Gold), `svc_api` (read mart), `svc_mlflow`,
  `svc_prefect`. Tidak ada aplikasi memakai superuser.
- MinIO private bucket + service account terpisah untuk Prefect, MLflow, dan Spark;
  backup worker dapat membaca seluruh bucket `traffic`, tetapi write/delete source
  dibatasi prefix batch/silver/gold/ops dan full R/W hanya bucket backup/restore.
- Secret di `.env` (gitignored) atau Docker secrets; ada test `grep` yang memastikan
  tidak ada kredensial di repo.
- Audit: `ops.api_audit` mencatat actor/role, method/path/status/request_id dan detail
  kosong; tidak menyimpan token, body, query string, atau IP. Retensi 365 hari.
  Jika audit gagal, request API gagal tertutup.

---

## 15. Governance

- `governance/catalog.yaml`: owner, schema, klasifikasi (public/internal), retensi,
  jadwal refresh, lokasi, aturan DQ per dataset.
- Lineage per run: input dataset+versi → job/run_id → output dataset+versi → consumer.
- Data dictionary di `docs/data_dictionary.md`.
- Retensi sesuai tabel di bagian 5.

---

## 16. Recovery dan backup

State yang harus dipertahankan: MinIO (Delta + artifact), Kafka offsets/checkpoint,
Postgres (mart, runs, MLflow, Prefect), model registry, config/secret.

- Backup harian: `pg_dump`, `mc mirror` bucket ke disk cadangan, manifest + checksum.
- Restore drill: volume baru → restore → bandingkan row count/checksum → konsumen
  melanjutkan dari checkpoint.
- Uji restart satu komponen (Kafka, Spark, API) dan catat timeline.

---

## 17. Testing

- Unit: mapping Avro, DQ, dedup, watermark, MERGE idempotent, auth 401/403, validasi API.
- Integration: compose profil `it` → produce 100 event → assert Silver/Gold/Postgres.
- `pytest --cov` ≥ 40%, `make test`; laporan PASS/FAIL.
- Reproducibility: image dipin, `uv.lock`, git SHA dicatat di setiap run.

---

## 18. Benchmark (F-19)

- Batch: rows/detik ingest→Gold.
- Stream: p50/p95 latency `event_ts`→Gold, throughput event/detik.
- Serving: p95 API (wrk/hey).
- Resource: `docker stats` sampler per service.
- Metode: warm-up, input sama, 3 pengulangan, hardware dicatat; CSV + grafik di
  `docs/bench/`.

---

## 19. Resource budget (profil A: 8 vCPU / 16 GB / 120 GB)

| Service | CPU | RAM | Disk |
|---|---|---|---|
| Kafka | 1.0 | 1.5 GB | 10 GB |
| Spark (on-demand) | 2.0 | 4.0 GB | 5 GB |
| MinIO | 0.5 | 0.5 GB | 20 GB |
| Postgres | 0.5 | 0.5 GB | 5 GB |
| MLflow | 0.5 | 0.6 GB | 2 GB |
| Prefect server+worker | 0.5 | 0.8 GB | 1 GB |
| FastAPI | 0.3 | 0.3 GB | — |
| Streamlit | 0.3 | 0.3 GB | — |
| Prometheus | 0.5 | 0.5 GB | 10 GB |
| Loki | 0.5 | 0.4 GB | 10 GB |
| Grafana | 0.3 | 0.3 GB | 1 GB |
| Alertmanager | 0.1 | 0.1 GB | — |
| Exporters | 0.5 | 0.5 GB | — |
| Caddy | 0.2 | 0.1 GB | — |
| **Total selalu-hidup** | **~5.7** | **~6.6 GB** | **~59 GB** |
| **+ Spark** | **7.7** | **10.6 GB** | **64 GB** |

Profil B (dua VM) hanya jika Spark dan observability dipisah.

---

## 20. Milestone

| # | Durasi | Isi | Acceptance |
|---|---|---|---|
| M0 | 2–3 hari | Compose inti, schema Avro, `edge/pipeline.py`, topik | `compose ps` sehat, event masuk topik |
| M1 | 5–7 hari | Spark stream bronze→gold→Postgres, dedup/watermark/DLQ | restart konsumen memproses pending |
| M2 | 4–5 hari | Prefect + 3 sumber batch, backfill, lineage | snapshot sama 2× tidak dobel |
| M3 | 4–5 hari | MLflow, 2 eksperimen, inference | 2 run sebanding + tabel prediction |
| M4 | 4–5 hari | FastAPI + JWT, Streamlit, DQ gate | 401/403 + dashboard cocok SQL |
| M5 | 4–5 hari | Prometheus/Loki/Grafana, 3 alert, TLS, backup | alert trigger→clear, restore drill |
| M6 | 3–4 hari | Test ≥40%, benchmark, ADR/runbook/demo | semua bukti F-01..F-20 terkumpul |

Total 1 orang ±5–6 minggu; 3–4 orang ±2–3 minggu.

---

## 21. Risiko

| Risiko | Mitigasi |
|---|---|
| Konflik versi Spark/Delta/Hadoop-AWS | Pin satu matrix, image builder sendiri, uji di M0 |
| CCTV putus / HLS tidak stabil | MediaMTX di edge, reconnect, buffer; rekaman sebagai fallback |
| Data ML terlalu sedikit | replay klip nyata + fallback baseline |
| RAM 16 GB kurang | Spark on-demand, Loki/Prometheus retention pendek |
| Prefect 3 berubah API | pin versi, flow sederhana |
| TLS self-signed ditolak browser | dokumentasikan impor sertifikat |
| Waktu habis | M0–M2 dulu (stream+batch inti), ML/ops setelahnya |

---

## 22. Peta requirement → bukti

| Req | Bukti utama |
|---|---|
| F-01 | compose + inventory port/volume + log deploy + healthcheck |
| F-02 | flow ingest + manifest checksum + rerun snapshot |
| F-03 | kode transform + uji rerun/backfill |
| F-04 | producer/consumer + config topik + lag + log restart |
| F-05 | konfigurasi watermark + query before/after + DLQ |
| F-06 | struktur Delta 3 layer + query per layer |
| F-07 | `DESCRIBE HISTORY`, demo MERGE + schema evolution |
| F-08 | report DQ + tabel quarantine + threshold |
| F-09 | `catalog.yaml` + `lineage/{run_id}.json` |
| F-10 | DDL mart + OpenAPI + contoh 200/400/401/403 |
| F-11 | MLflow 2 run + laporan test set |
| F-12 | tabel prediction + log inference + input ditolak |
| F-13 | walkthrough Streamlit + query pembanding |
| F-14 | export metrik + contoh log JSON + dashboard ops |
| F-15 | config alert + log notifikasi + timeline |
| F-16 | access matrix + tes 401/403 + audit log |
| F-17 | manifest backup + perintah restore + checksum |
| F-18 | laporan pytest + coverage |
| F-19 | CSV/grafik benchmark + analisis |
| F-20 | README, ADR-01..05, runbook, evidence index, demo |

ADR wajib: 01 broker/ack/partisi/delivery, 02 format/storage/partisi/retensi,
03 batch/stream processor, 04 metode inference + baseline, 05 recovery/backup.

---

## 23. Keputusan yang masih terbuka

1. Spesifikasi laptop data (vCPU/RAM/disk) — menentukan profil A atau B.
2. Batas waktu dan jumlah anggota — menentukan urutan M3/M5.
3. Kanal notifikasi: webhook saja atau Telegram.
4. Apakah replay klip nyata dipakai untuk menambah riwayat ML sejak awal.
