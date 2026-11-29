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
```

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
