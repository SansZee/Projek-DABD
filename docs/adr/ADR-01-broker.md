# ADR-01 — Broker, partisi, dan delivery semantics

Status: diterima · 30 November 2026

## Keputusan

- **Apache Kafka 3.9 KRaft**, satu node, tanpa ZooKeeper.
- Tiga topik: `traffic.violation.v1`, `traffic.vehicle_seen.v1`, `traffic.dlq.v1`.
- **3 partisi**, key `camera_id`, replication factor 1, retensi 7 hari.
- Producer: `acks=all`, `enable.idempotence=true`, kompresi `zstd`.
- Delivery efektif **at-least-once**; duplikat dibuang di Silver dengan `dropDuplicates(event_id)`.
- Listener: `INTERNAL://kafka:29092` untuk Spark, `EXTERNAL://<HOST_IP>:9092` untuk laptop edge.

## Alasan

- KRaft menghapus ZooKeeper; satu container lebih sedikit dan Lebih mudah diuji ulang.
- Key `camera_id` menjamin urutan per kamera. Konsekuensinya, kamera yang hash-nya sama masuk partisi yang sama; saat ini semua data masuk partisi 2.
- `acks=all` + idempotence mencegah kehilangan/duplikasi akibat retry producer. Dedup tetap dilakukan di hilir karena producer bisa restart dan mengulang `session_id`.
- Replication 1 karena hanya satu broker; proyek **tidak mengeklaim HA**.

## Trade-off

- Redpanda lebih ringan dan punya Schema Registry bawaan, tetapi menambah ketergantungan image/kompatibilitas. Kafka dipilih karena jalur Spark-Kafka paling umum.
- Tanpa Schema Registry, skema Avro hidup di repo (`schema/*.avsc`). Konsumen wajib memakai versi yang sama; `schema_version` disertakan di setiap record.
- Satu broker berarti broker mati = stream berhenti. Ini dibatasi sebagai risiko demo, bukan sistem produksi.
