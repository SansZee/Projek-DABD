# Platform — batch, DQ & governance (Kayla)

Perkakas sisi platform untuk tugas B1–B9. Edge (`edge/`) tetap memakai
`pyproject.toml` root; folder ini punya environment sendiri supaya tidak
menginstall torch 2 GB.

## Status environment

| Komponen | Status | Catatan |
|---|---|---|
| Kafka `100.102.224.96:9092` | **setengah siap** | TCP + metadata OK, 3 topik 3 partisi; tetapi advertised listener = `127.0.0.1:9092` sehingga consume/produce remote gagal |
| MinIO `100.102.224.96:9000` | **tertutup** | di compose Kesan hanya bind `127.0.0.1` |
| Postgres `100.102.224.96:5432` | **tertutup** | idem |
| Spark | **belum** | butuh JDK 17; masuk extra `spark` |
| Delta (batch) | siap | `deltalake` (delta-rs) sementara, menunggu ADR-03 |

Yang perlu diminta ke Kesan agar B3–B8 bisa jalan: bind MinIO & Postgres ke IP
Tailscale, misalnya `ports: ["100.102.224.96:9000:9000"]` dan
`["100.102.224.96:5432:5432"]`, plus pastikan firewall mengizinkan.

## Setup

```bash
cd platform
cp .env.example .env      # isi kredensial
uv sync --extra dev       # env platform + pytest (tanpa torch)
```

Untuk Spark nanti (butuh Java 17):

```bash
uv sync --extra spark
```

## Cek koneksi

```bash
uv run check-env --skip-minio --skip-postgres   # yang bisa sekarang
uv run check-env                                # semua (MinIO/PG masih gagal)
```

`check-env` membaca sampel read-only dari `traffic.violation.v1` dan
`traffic.vehicle_seen.v1` (group unik, `auto.offset.reset=earliest`, tanpa commit
offset), mendekode dengan `.avsc` di `../schema/`, lalu mencetak ringkasan:
jumlah pesan, duplikat `event_id`, field null, rentang `event_ts`, distribusi
`rule`/`kind`/`vehicle_class`. Ini sekaligus baseline DQ (B6) dan bukti F-08.

## Test

```bash
uv run pytest -q
```

## B3 — ingest batch ke Bronze

Flow: `flows/ingest_batch.py`. Modul: `traffic_platform.sources` (fetch + hitung grain)
dan `traffic_platform.bronze` (tulis + manifest).

Layout objek:

```
bronze/batch/<source>[/adm4=<kode>]/dt=<YYYY-MM-DD>/<batch_id>.json
bronze/batch/<source>[/adm4=<kode>]/dt=<YYYY-MM-DD>/<batch_id>.manifest.json
```

`batch_id = sha256(source|partition|batch_date|payload)`. Manifest memuat
`checksum`, `row_count`, `endpoint`, `ingest_time`, `run_id`, dan `extra`.

Deploy dan jalankan lewat worker (path Linux, bukan `D:\`):

```bash
docker compose exec -T -w /opt/app/platform prefect-worker prefect deploy --all --no-prompt
docker compose exec -T -w /opt/app/platform prefect-worker prefect deployment run 'ingest-batch/ingest-batch'
```

Cek hasil dari host:

```bash
uv run bronze-ls
uv run bronze-ls --objects
```

Run kedua pada snapshot yang sama mencatat `skipped_existing` dan tidak menambah objek.

## B4 — dimensi Silver (MERGE SCD-1)

Flow: `flows/build_dimensions.py`. Modul: `traffic_platform.dimensions`.

| Dataset | Natural key | Sumber |
|---|---|---|
| `silver/dim_camera` | `camera_id` | snapshot registry |
| `silver/dim_weather` | (`adm4`, `local_datetime`) | snapshot weather per `adm4` |
| `silver/dim_calendar` | `date` | snapshot kalender (key `info` diabaikan) |

```bash
docker compose exec -T -w /opt/app/platform prefect-worker prefect deploy --all --no-prompt
docker compose exec -T -w /opt/app/platform prefect-worker prefect deployment run 'build-dimensions/build-dimensions'
uv run dim-ls
uv run dim-ls --head 2
```

Run kedua memakai `MERGE` (update baris berubah + insert baris baru), bukan menimpa tabel.

## B5 — backfill rentang tanggal

Flow: `flows/backfill_dimensions.py`. CLI: `dim-backfill`.

```bash
uv run dim-backfill --start 2026-11-01 --end 2026-12-31 --dry-run
uv run dim-backfill --start 2026-11-01 --end 2026-12-31
uv run dim-ls --fingerprint
```

- Rentang inklusif berdasarkan `batch_date` snapshot.
- Sumber: snapshot Bronze yang sudah tersimpan, **bukan fetch ulang**. ATCS/BMKG hanya
  menyediakan kondisi terkini, jadi backfill historis tidak boleh mengarang tanggal.
- Bukti semantik: `dim-ls --fingerprint` harus memberi `sha256` yang sama sebelum dan
  sesudah backfill diulang; `version` Delta tetap naik karena commit baru.

## B6 — data quality, quarantine, gate

Flow: `flows/run_dq.py`. Modul: `traffic_platform.dq`. Detail aturan: `docs/dq.md`.

```bash
uv run dq-run
uv run dq-report --all-rules
uv run dq-quarantine --dataset dim_camera --head 5
uv run dq-gate
uv run dq-gate --include-warn
```

- `silver/dq_report`: riwayat pass/fail per aturan dan ringkasan dataset.
- `silver/quarantine_<dataset>`: baris yang gagal, MERGE per natural key + aturan.
- Threshold: >1% error -> degraded, >5% -> blocked. `dq-gate` exit 2 saat blocked.
- Dataset stream (`violation`, `vehicle_seen`) dan cross-dataset `fact_*` dilaporkan
  `missing` sampai Silver stream/Gold tersedia; bukan `pass` palsu.

## B7 — catalog, lineage, pipeline_runs

| Komponen | Isi |
|---|---|
| `governance/catalog.yaml` | 20 dataset: 10 `active` (milik Kayla) + 10 `planned` (Kesan/Bagus/IIM), owner, retensi, klasifikasi, lisensi, DQ |
| `traffic_platform.ops` | `record_run()` → Delta `ops/pipeline_runs` + `ops/lineage/<run_id>.json` + `lineage/<run_id>.json` |
| `traffic_platform.publish_ops` | `publish-ops`: Delta ops → Postgres `ops.pipeline_runs`/`ops.dq_report` (upsert, role `svc_etl`) |
| `traffic_platform.governance` | validasi katalog + cek dataset aktif ada di MinIO |

Setiap flow (`ingest-batch`, `build-dimensions`, `backfill-dimensions`, `run-dq`)
mencatat run: inputs (batch_id Bronze), outputs (dataset + version + rows),
`rows_in/out`, `git_commit`, status, error.

```bash
uv run catalog-check
uv run catalog-check --storage
uv run ops-runs
uv run lineage-show --run-id <run_id>

# publish ke Postgres ops.* (lokal)
uv run publish-ops --dry-run
uv run publish-ops --host 127.0.0.1 --user svc_etl --password <password>
```

`pipeline_runs`/`dq_report` disimpan di Delta dan dipublikasikan ke Postgres `ops.*`
lewat `publish-ops`. Lokal sudah diuji: 7 run + 76 baris DQ, `svc_etl` upsert,
`svc_api` read-only. Postgres bersama menunggu ACC/apply IIM. Detail di
`docs/pending.md`.

## [LOCAL] mirror stream + DQ

Membuat salinan kerja di bucket `traffic-local` dari Kafka nyata, tanpa menyentuh
bucket kanonik `traffic`:

```bash
uv run local-build --max-messages 100000 --timeout 180
```

PowerShell untuk DQ lokal:

```powershell
$env:MINIO_BUCKET = 'traffic-local'
uv run dq-run
uv run dq-report --all-rules
uv run dq-gate
```

Hasil terakhir: 1.233 violation + 42.645 vehicle_seen, cross-dataset 16/16 pass.
Semua artefak diberi tanda `[LOCAL]`; detail `docs/local-only.md`.

## B8 - backup + restore drill (MinIO)

```bash
uv run backup-minio
uv run restore-minio --manifest evidence/b8/backup-<stamp>.json --target traffic-restore
```

- Backup menyalin bucket `traffic` ke `traffic-backup` + manifest sha256 per objek.
- Restore drill ke `traffic-restore` memverifikasi sha256; gagal kalau ada mismatch.
- Flow `backup-minio` mencatat run ke `ops/pipeline_runs` + lineage.
- Detail dan timeline: `docs/backup.md`.
- `pg_dump` Postgres menunggu A7/D1 dan akses `5432`.

Drill Postgres **lokal** sudah tersedia:

```bash
uv run pg-backup
```

Menghasilkan dump + report `[LOCAL]` di `platform/evidence/b8/` dan membandingkan
jumlah baris/checksum `mart.*` + `ops.*` ke database `traffic_restore`.

## Struktur

```
platform/
  flows/                # flow Prefect (hello, ingest_batch)
  prefect/              # Dockerfile worker
  src/traffic_platform/
    config.py           # Settings dari platform/.env
    kafka_probe.py      # konsumsi + decode Avro + ringkasan
    checks.py           # CLI check-env (Kafka/MinIO/Postgres)
    sources.py          # fetch 3 sumber batch
    bronze.py           # tulis snapshot + manifest, CLI bronze-ls
    storage.py          # opsi Delta/MinIO
    delta_smoke.py      # CLI delta-smoke
  tests/
```
