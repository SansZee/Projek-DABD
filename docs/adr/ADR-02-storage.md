# ADR-02 — Format, Storage, Partisi, dan Retensi

- Status: **Accepted**
- Tanggal: 30 November 2026
- Pemilik: Kayla (B)
- Rujukan: rencana §5–§6, F-06/F-07, `governance/catalog.yaml`, `docs/batch-sources.md`

## Konteks

Pipeline memakai satu laptop data dengan Docker Compose, tanpa managed cloud.
Data datang dari dua jalur:

- **Stream**: event Avro dari edge (Kafka) → Spark → Bronze/Silver/Gold.
- **Batch**: registry kamera ATCS, cuaca BMKG, kalender libur → Prefect → Bronze → Silver.

Yang harus diputuskan: format tabel, object storage, layout path, partisi, retensi,
dan kebijakan update (append/merge). Kebutuhan utama: bisa replay, idempoten,
mendukung `MERGE`, time travel, dan tetap muat di laptop (8 vCPU/16 GB, disk ±120 GB).

## Keputusan

### 1. Delta Lake di MinIO untuk layer terkurasi

Semua layer terkurasi (Bronze stream, Silver, Gold, ops) disimpan sebagai **Delta Lake**
di MinIO (`s3://traffic/...`). Alasan:

- `MERGE` untuk SCD-1 (`dim_*`) dan dedup fakta.
- Time travel/version untuk audit dan perbandingan backfill.
- Native di Spark 3.5 + Delta 3.2, dan bisa dibaca `delta-rs` untuk sisi batch Python.
- Satu object store lokal, tanpa layanan tambahan.

### 2. Payload batch mentah disimpan sebagai file + manifest, bukan Delta

Bronze batch menyimpan **payload asli** (JSON) dan **manifest** JSON, bukan tabel Delta:

```
s3://traffic/bronze/batch/<source>[/adm4=<kode>]/dt=<YYYY-MM-DD>/<batch_id>.json
s3://traffic/bronze/batch/<source>[/adm4=<kode>]/dt=<YYYY-MM-DD>/<batch_id>.manifest.json
```

`batch_id = sha256(source|partition|tanggal|payload)`, manifest memuat `checksum`,
`row_count`, `endpoint`, `ingest_time`, dan `run_id`. Ini memenuhi syarat "Bronze wajib
menyimpan payload asli + metadata ingest supaya bisa replay" dan membuat rerun snapshot
yang sama tidak menambah objek.

### 3. Layout dan partisi

| Layer | Path | Format | Partisi | Grain |
|---|---|---|---|---|
| Bronze batch | `bronze/batch/<source>[/adm4=…]/dt=…/` | JSON + manifest | `dt` (dan `adm4` untuk cuaca) | `batch_id` + file |
| Bronze stream | `bronze/stream/` *(usulan)* | Delta | tanggal event | topic + partition + offset |
| Silver stream | `silver/traffic.<topic>.v1` | Delta | tanggal event | `event_id` |
| Silver dimensi | `silver/dim_camera`, `dim_weather`, `dim_calendar` | Delta | **tanpa partisi** | natural key |
| Silver DQ | `silver/dq_report`, `silver/quarantine_*` | Delta | tanpa partisi | `run_id`/natural key + aturan |
| Gold | `gold/fact_*`, `gold/agg_*`, `gold/features_*`, `gold/prediction` | Delta | `date(event_ts)`/`hour_start` | sesuai rencana §5 |
| Ops | `ops/pipeline_runs`, `ops/lineage` | Delta / JSON | tanpa partisi | `run_id` |

Dimensi sengaja **tidak dipartisi**: ukurannya kecil (151/54/55 baris) dan selalu dibaca
utuh untuk join. Partisi baru dipertimbangkan jika melewati ±1 juta baris.

### 4. Kebijakan update

- Dimensi: `MERGE` SCD-1 pada natural key (`camera_id`, `adm4+local_datetime`, `date`).
- Fakta Gold: append + dedup pada `event_id`.
- Bronze batch: idempoten per `batch_id`; snapshot sama pada tanggal sama = `skipped_existing`.
- Backfill: rebuild dari snapshot Bronze, bukan fetch ulang (API ATCS/BMKG hanya kondisi terkini).

### 5. Retensi

| Dataset | Retensi | Alasan |
|---|---:|---|
| Bronze stream | 30 hari | cukup untuk replay insiden |
| Bronze batch | 90 hari | satu kuartal snapshot |
| Silver stream | 90 hari | dedup + audit |
| Dimensi Silver | 365 hari | dimensi kecil, histori panjang |
| Quarantine | 90 hari | investigasi kualitas |
| Gold fakta/agregat | 365 hari | kebutuhan laporan tahunan |
| `gold_prediction` | 180 hari | prediksi cepat usang |
| `ops/pipeline_runs`, lineage | 365 hari | audit run |

Retensi diterapkan lewat `VACUUM`/lifecycle MinIO, **bukan** dengan menghapus file manual.

## Alternatif yang ditolak

| Alternatif | Alasan tidak dipakai |
|---|---|
| Parquet + folder biasa | tidak ada `MERGE`, time travel, atau transaksi; dedup harus manual |
| Apache Iceberg | butuh katalog (REST/Hive) dan konfigurasi lebih berat untuk laptop tunggal |
| Postgres untuk semua layer | tidak cocok untuk payload mentah besar dan replay |
| CSV | tidak menjaga tipe, null, dan nested payload |
| Tanpa object store (filesystem lokal) | tidak mencerminkan arsitektur S3 dan menyulitkan Spark/MinIO |

## Konsekuensi

**Positif**

- Satu format untuk batch dan stream; `MERGE` dan time travel tersedia.
- Replay dan idempoten bisa dibuktikan (`batch_id`, `skipped_existing`).
- `delta-rs` memungkinkan flow batch Python tanpa Spark.

**Negatif / risiko**

- Delta menghasilkan banyak file kecil; perlu `OPTIMIZE`/compaction setelah volume naik.
- `VACUUM` pada tabel Delta akan menghapus file yang tidak tercatat di `_delta_log`.
  Karena itu **file batch tidak boleh berada di dalam root tabel Delta stream**.
  Path stream diusulkan `bronze/stream`, terpisah dari `bronze/batch`.
- MinIO satu host = satu titik kegagalan; mitigasi di ADR-05.
- Tanpa Schema Registry: versi skema Avro dikelola manual (`schema_version`).

## Hal yang masih terbuka

1. Path final Bronze stream: `bronze/` (kode A4 sekarang) vs `bronze/stream` (usulan).
2. Jadwal compaction dan ambang jumlah file.
3. Apakah `dim_*` final di `silver/` atau dipindah ke `gold/` (kontrak dengan Kesan).
