# Kayla — bukti batch dan governance

**Uji lokal 22 Desember 2026, WIB** · [Jadwal](../platform/prefect.yaml) · [Status Prefect](../platform/evidence/b6/prefect-20261222.json) · [Hasil per aturan](../platform/evidence/b6/dq-20261222.csv)

## B1–B5 · Ingest, transformasi, retry dan backfill

Satu [flow induk](../platform/flows/batch_hourly.py) bernama `batch-hourly` berjalan tiap jam pada menit ke-23, zona Asia/Jakarta. Batas satu run aktif per deployment mencegah dua siklus terjadwal berjalan bersamaan. Subflow harus selesai sebelum tahap berikutnya dimulai. Deployment manual per tahap tetap tersedia.

| Waktu mulai | Pemicu | Run | Hasil |
|---|---|---|---|
| 12.11.47 | Manual | fast-dalmatian | Koneksi sumber kamera sempat gagal. [Prefect mengulang permintaan dua kali](../platform/evidence/b3/retry-20261222.md), lalu lima manifest terbuat. DQ menghentikan tahap akhir. |
| 12.14.13 | Jadwal awal 12.13 | ingenious-stoat | Lima snapshot dikenali kembali. DQ memblokir 60 dari 171 slot cuaca. |
| 12.18.03 | Manual | wondrous-mamba | Tiga dimensi lulus sesudah perbaikan validasi curah hujan. |
| 12.23.00 | Jadwal aktif | daft-goshawk | `auto_scheduled=true` dan `Completed` pada 12.23.25. |

1. [Ingest awal](../lineage/53b25fff-5a75-4279-87b4-ef15dad82569.json) menerima 153 kamera, tiga respons BMKG masing-masing 20 slot dan 56 entri kalender. Total input 269, termasuk entri metadata kalender.
2. [Ingest otomatis](../lineage/11bbe982-9920-4f2c-bbf7-38b9538a7ba0.json) mencatat lima `skipped_existing` dengan `new_rows=0`. `rows_out` menyatakan jumlah baris dalam snapshot yang tersedia bagi tahap berikutnya.
3. [Build dimensi](../lineage/6c65edd8-f314-4b36-a260-e0ce0b0b4a5d.json) memeriksa checksum sebelum parsing. Setiap input menyimpan `batch_id` dan ID run yang pertama kali menulis manifest. MERGE menghasilkan 157 kamera, 171 slot cuaca dan 55 tanggal pada Delta v14. Jumlah Silver mencakup kunci historis.
4. [DQ terjadwal](../lineage/e10fda77-cb25-4efe-82d4-91226befd2a0.json) memeriksa 383 baris. Tiga ringkasan lulus dan 17 aturan tercatat. Peringatan mencakup 20 kamera tanpa kode wilayah serta 60 slot tanpa curah hujan. [Bukti backfill](../platform/evidence/b5/fingerprint.txt) mencatat hasil pengulangan untuk rentang lama.

[Uji kegagalan tengah ingest](../platform/tests/test_kayla_pipeline.py) memakai respons tersimpan B1 dan penyimpanan tiruan. Timeout BMKG terjadi setelah registry tersimpan. Uji memastikan status gagal, transformasi tidak berjalan, dan rerun melewati registry yang sama. Ini simulasi terpisah dari riwayat Prefect.

## B6–B7 · Gate dan lineage

Pada 22 Desember, 60 slot BMKG baru tidak menyertakan `tp`. [Pemeriksaan awal](../lineage/07e289c3-b223-4ea8-ac6b-3da4dd1ff639.json) menyamakan data kosong dengan pelanggaran batas. Kini kolom yang tidak tersedia tetap NULL, tercatat pada `precip_available` dan masuk karantina sebagai warning. Angka negatif gagal `precip_non_negative`. Nilai nonnumerik yang dikirim sumber menghentikan transformasi. Untuk menolak warning juga, jalankan `run-dq` dengan `dimensions_only=true` dan `include_warn=true`.

- Mode batch hanya mengevaluasi ketiga dimensi dalam run yang sama. Ambang error di atas 1% menghasilkan degraded dan di atas 5% memblokir. Dataset wajib yang hilang atau kosong menghentikan proses.
- Di laptop Spark, [refresh_live.ps1](../scripts/refresh_live.ps1) menjalankan [pemeriksaan live](../platform/src/traffic_platform/live_quality.py) setelah Silver dan sesudah Gold. Error sekecil apa pun memblokir tahap berikutnya. Nol pelanggaran sah bila tabelnya ada. Flag lama `-IncludeDQ` masih diterima. Pemeriksaan selalu aktif.
- Tiap siklus mencatat `lineage/<cycle>-bronze.json`, `-silver.json`, `-gold.json` dan `-publish.json`. Lihat `params.parent_run_id`, versi Delta, jumlah baris snapshot dan konsumen API. Metadata ops tetap dicoba saat gate gagal. Entri consumer menunjukkan tujuan data, bukan log akses API.
- Gunakan skrip terpadu untuk demo. Skrip terpisah `run_gold.sh` dan `run_publish.sh` memanggil Spark langsung dan tidak menjalankan gate ini. Hindari menjalankan penulis lain bersamaan. Sesudah kegagalan, perbaiki sumber lalu jalankan ulang siklus.
- [Katalog](../governance/catalog.yaml) mencatat 23 dataset aktif berdasarkan bukti beberapa laptop. Enam lokasi sumber dan dimensi lolos pemeriksaan storage di laptop Kayla. [Kamus data](data_dictionary.md) memuat tipe hasil inspeksi jika tabel tersedia.

## B8 · Pemulihan lokal

| Pemeriksaan | Hasil |
|---|---|
| [Manifest MinIO](../platform/evidence/b8/backup-20261222T052336156921Z.json) dan [restore](../platform/evidence/b8/restore-20261222T052342Z.json) | 271 objek, 1.431.464 byte, 0 mismatch. Setiap backup memakai prefix terpisah. |
| [PostgreSQL sebelum publish ops](../platform/evidence/b8/postgres-20261222T051511Z-d7c084eedc.json) | 7 run dan 76 hasil DQ. |
| [PostgreSQL sesudah publish ops](../platform/evidence/b8/postgres-20261222T052343Z-cf5da2b415.json) | 19 run dan 154 hasil DQ. Jumlah serta checksum 7 tabel cocok setelah restore ke database uji baru. |

Kelima mart lokal kosong. `ops.api_audit` dan `ops.alerts` belum tersedia di sini. Dump biner baru diabaikan Git. Gunakan `pg-backup --require-live` pada host dengan migrasi lengkap dan data mart aktual. Hentikan penulis selama pengambilan snapshot agar perbandingan konsisten.

## B9 · Cara mengulang

Jalankan dari root repo dengan layanan lokal yang aktif. Deployment pertama dan pembaruan jadwal dilakukan dari dalam worker. Perintah kedua menjalankan siklus manual, sehingga tidak perlu menunggu jadwal untuk memeriksa koneksi.

```powershell
docker exec -w /opt/app/platform traffic-prefect-worker prefect deploy --name batch-hourly --no-prompt
docker exec -w /opt/app/platform traffic-prefect-worker prefect deployment run batch-hourly/batch-hourly
docker exec -w /opt/app/platform traffic-prefect-worker python -m traffic_platform.governance --storage --layer batch
docker exec -w /opt/app/platform traffic-prefect-worker python -m traffic_platform.batch_evidence --date 2026-12-22
```

Ekspor menggunakan tanggal UTC dan membaca hingga 100 run terbaru. Ganti tanggal untuk menyimpan bukti hari lain. Kode keluar 1 menandakan belum ditemukan run otomatis sukses untuk tanggal itu. [Tes](testing.md) dan [benchmark transformasi](bench/README.md) menggunakan lingkungan lokal.

**Setelah Docker Desktop dimulai ulang**, jalankan `.\scripts\start_batch_local.ps1` dari root repo untuk menyambungkan lagi container lokal lama tanpa mengubah file .env. Script ini khusus laptop dengan volume dan container yang sudah tersedia. Untuk clone bersih gunakan runbook.

**Catatan laptop Kayla.** Saat uji, IP Tailscale lama tidak aktif dan port 9000 host terpakai. Container sementara `traffic-batch-minio` menggunakan volume lama `traffic-mesh_minio-data` dan alias internal `minio` tanpa port host. Jangan menjalankan dua MinIO dengan volume ini bersamaan. Bila beralih kembali ke Compose, hentikan container sementara dahulu, pastikan IP dan port host tersedia, lalu ikuti [runbook](runbook.md). Prefect membutuhkan server, worker dan MinIO berjalan saat jadwal jatuh tempo.

**Yang perlu dibuktikan di laptop data.** Rekam satu siklus Spark lengkap beserta empat JSON, satu siklus diblokir tanpa perubahan mart, dan restore dengan mart berisi data. Bukti lokal di atas hanya mencakup batch, dimensi dan ops. Metadata `git_commit` menyimpan HEAD saat eksekusi. Perbaikan saat pengujian masih berada di working tree.
