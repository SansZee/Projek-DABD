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
