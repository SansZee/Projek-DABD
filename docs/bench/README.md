# Benchmark Stream (A8)

Dijalankan: 30 November 2026, laptop platform (Docker Compose, Spark `local[2]`).

Metode: `scripts/bench_stream.sh` memotong offset Kafka, memproduksi klip 30 detik
(JGJ-157), menjalankan Bronze dan Silver `--once` dengan checkpoint benchmark,
lalu menghitung latency `ingest_ts - event_time` dari Silver.

| Dataset | Baris jendela | Produced | Bronze (s) | Silver (s) | Bronze rows/s | Silver rows/s | p50 (s) | p95 (s) |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| `traffic.vehicle_seen.v1` | 270 | 70 | 27 | 53 | 10,00 | 5,09 | 88 | 216 |
| `traffic.violation.v1` | 9 | 70 | 27 | 53 | 0,33 | 0,17 | 170 | 197 |

Berkas mentah: `docs/bench/stream.csv`.

## Batasan

- Jendela benchmark tidak terisolasi: producer lain dan sisa run sebelumnya ikut
  menambah baris di Silver, sehingga `rows` lebih besar daripada `produced` (270 vs 70).
  Angka throughput karena itu menggambarkan beban yang teramati, bukan batch murni.
- Hanya satu kamera (JGJ-157) dan satu kali run; belum diulang 3× seperti rencana.
- Spark berjalan `local[2]` dan semua data masuk partisi Kafka 2, jadi paralelisme
  terbatas.
- Latency p95 ratusan detik didominasi startup Spark + trigger batch, bukan waktu
  inferensi edge.
- Grafik belum dibuat; CSV ini bahan grafiknya.

## Kesimpulan

Pipeline berjalan end-to-end dan dapat diukur, tetapi belum layak diklaim sebagai
benchmark produksi. Untuk angka yang lebih bersih: hentikan producer lain, pakai
checkpoint/topik khusus benchmark, ulangi minimal 3×, lalu catat resource
`docker stats` pada saat yang sama.

## Batch B4 di laptop Kayla, 22 Desember 2026

[CSV mentah](batch.csv) memuat lima sampel sesudah satu pemanasan per mode.
Dari folder platform, jalankan perintah berikut.

~~~powershell
.\.venv\Scripts\python.exe -m traffic_platform.batch_benchmark
~~~

Tiga respons nyata B1 (196.143 byte) menghasilkan 151 kamera, 19 slot BMKG
dan 55 tanggal. Setiap pengulangan memeriksa kesamaan 225 baris dengan hasil
pemanasan. Mode pertama melakukan parsing JSON dan transformasi dengan median
23.281 baris/detik. Mode kedua menerima objek yang sudah diurai dan mencapai
30.869 baris/detik. Pengujian ini mengukur waktu berlalu secara lokal
dengan perf_counter pada Windows dan Python 3.12, tanpa HTTP, Spark, MinIO
atau penulisan Delta. Hasil tersebut hanya berlaku untuk transformasi batch
pada sampel B1.
