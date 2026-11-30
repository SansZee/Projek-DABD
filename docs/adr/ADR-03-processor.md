# ADR-03 — Batch/stream processor

Status: diterima · 30 November 2026

## Keputusan

**Apache Spark 3.5 (PySpark) + Delta Lake** untuk batch dan stream.

- Structured Streaming membaca Kafka, menulis Bronze/Silver/Gold ke Delta.
- Batch yang sama membaca Delta untuk dimensi dan agregat.
- `spark.master=local[2]`, driver 2 GB, `processingTime=15 seconds`, watermark 5 menit.
- Checkpoint di `s3a://traffic/checkpoints/`.
- Job dijalankan sebagai container `spark` (profil `jobs`) di Compose.

## Alasan

- Satu engine untuk batch dan stream: satu set jar, satu cara debug, satu format (Delta).
- Delta memberi MERGE, time travel, dan schema evolution yang dibutuhkan F-07/F-03.
- Tim sudah memakai PySpark; tidak perlu menambah JVM job terpisah.
- Volume data kecil (ratusan event/menit), jadi `local[2]` cukup.

## Trade-off

- Flink lebih kuat untuk event-time/state dan latensi rendah; tetapi menambah satu runtime, satu set checkpoint, dan satu cara operasi.
- Spark micro-batch menambah latensi minimal 15 detik. Untuk use case pelanggaran, ini dapat diterima.
- `local[2]` membatasi paralelisme; semua data saat ini juga masuk satu partisi Kafka, sehingga penambahan executor tidak banyak membantu.
- Delta memerlukan jar Hadoop-AWS dan konfigurasi S3A path-style; ini sudah di-bake di image Spark.
