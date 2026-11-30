# Catatan untuk laptop data

Dokumen ini khusus untuk mesin yang menjalankan **platform** (Kafka, MinIO, Postgres,
Spark). Laptop edge hanya mengirim data; jangan menjalankan producer di sini.

## Alamat yang benar tergantung dari mana diakses

| Dari | Kafka | MinIO |
|---|---|---|
| Laptop edge (di luar Docker) | `100.102.224.96:9092` | `100.102.224.96:9000` (kalau dibuka) |
| Di dalam container (Spark, dsb.) | **`kafka:29092`** | **`http://minio:9000`** |
| Dari laptop data sendiri (host) | `localhost:9092` | `http://localhost:9000` |

Jangan memakai IP Tailscale di dalam container. `100.102.224.96` hanya untuk
producer dari laptop edge, karena itu alamat listener eksternal Kafka.

## Setup awal

```bash
cp .env.example .env        # isi HOST_IP=100.102.224.96 dan password
docker compose up -d        # kafka, minio, postgres
scripts/create_topics.sh    # traffic.violation.v1, traffic.vehicle_seen.v1, traffic.dlq.v1
scripts/init_minio.sh       # bucket traffic
```

Dimensi batch B4 saat ini dibuat di MinIO Kayla. Salin snapshot-nya ke MinIO platform
sebelum Gold A6:

```bash
export KAYLA_MINIO_ENDPOINT=http://100.112.53.44:9000
export KAYLA_MINIO_ACCESS_KEY=kayla-read
read -rsp 'Kayla MinIO read-only password: ' KAYLA_MINIO_SECRET_KEY; echo
export KAYLA_MINIO_SECRET_KEY
scripts/import_dimensions.sh
unset KAYLA_MINIO_SECRET_KEY
```

Script hanya mirror `dim_camera`, `dim_weather`, dan `dim_calendar` satu arah ke
MinIO platform; tidak menghapus atau mengubah sumber Kayla.

`HOST_IP` adalah IP Tailscale laptop ini. Kalau berubah, `docker compose up -d kafka`
lagi. Port `9092` harus terbuka di firewall untuk interface `tailscale0`.

## Spark

Image Spark sudah berisiDelta 3.2, Kafka connector, Avro, dan Hadoop-AWS. Build sekali:

```bash
docker compose build spark      # ±1 GB, mengunduh jar dari Maven Central
```

Job:

```bash
scripts/run_bronze.sh --once    # Kafka -> s3a://traffic/bronze
scripts/run_silver.sh --once    # Bronze -> Silver + DLQ
scripts/run_gold.sh             # Silver + dim_* -> Gold (MERGE, aman rerun)
scripts/run_publish.sh          # Gold -> Postgres mart (upsert idempoten)
```

Gold A6 aktif: `fact_vehicle_pass`, `fact_violation`, `agg_traffic_15m`,
`agg_violation_hourly`, dan `features_camera_hourly`. Fitur per kamera-jam
memakai dimensi kamera, slot cuaca BMKG terbaru yang tidak lebih tua dari 3 jam,
dan kalender. Kalau timestamp replay tidak tercakup prakiraan, cuaca bernilai
null dan `weather_missing=true`; jangan isi cuaca historis dengan nilai rekaan.
Untuk menguji tanpa menulis:

```bash
scripts/run_gold.sh --dry-run
scripts/run_publish.sh --dry-run
```

Publish memakai role `svc_etl`; isi `SVC_ETL_PASSWORD` di `.env`. Mart Postgres
(`mart.mart_*`) sudah diterapkan lewat `platform/migrations/001_d1_marts_roles.sql`.

Cek isi:

```bash
scripts/spark_inspect.sh --path s3a://traffic/bronze --group topic
scripts/spark_inspect.sh --path s3a://traffic/silver/traffic.vehicle_seen.v1 \
  --group camera_id,vehicle_class
```

Tanpa `--once`, job berjalan terus (`processingTime=15 seconds`). Hentikan dengan
`Ctrl+C`; `docker compose run` akan membersihkan container.

## Data yang masuk

- Satu pesan = satu event/kendaraan; Avro *schemaless*, skema di `schema/`.
- **Jumlah kendaraan** dihitung per `session_id`, bukan total seluruh pesan: klip
  edge di-loop, jadi kendaraan yang sama muncul lagi di sesi berikutnya.
- `person` ikut terkirim; filter `vehicle_class <> 'person'` untuk kendaraan.
- Semua pesan saat ini masuk **partisi 2** (hash key kamera), jadi satu consumer
  group efektif hanya punya satu consumer aktif. Ini cukup untuk volume sekarang,
  tetapi membatasi paralelisme.
- Event pelanggaran berlabel **indikasi**, ambang berhenti > 5 detik.

## Jangan dilakukan

- Jangan menjalankan `edge/pipeline.py` di laptop ini (tidak ada GPU; akan dobel).
- Jangan mengubah `HOST_IP` menjadi `127.0.0.1` lalu berharap edge bisa connect.
- Jangan memakai `--packages` saat `spark-submit`; jar sudah di-bake di image.
- Jangan menghapus volume `kafka-data`/`minio-data` untuk “membersihkan” — itu
  menghapus topik dan seluruh layer.
