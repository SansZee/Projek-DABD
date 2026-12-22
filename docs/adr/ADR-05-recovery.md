# ADR-05 — Recovery dan Backup

- Status: **Accepted (sebagian diimplementasikan)**
- Tanggal: 30 November 2026
- Pemilik: Kayla (B)
- Rujukan: rencana §16, F-17, `docs/backup.md`, `platform/src/traffic_platform/backup.py`

## Konteks

Seluruh platform berjalan di satu laptop data dengan Docker Compose. State yang harus
dipertahankan:

| State | Lokasi | Status backup |
|---|---|---|
| Delta (Bronze/Silver/Gold) + artifact | MinIO `traffic` | **sudah** |
| Manifest + lineage + `dq_report` | MinIO `traffic` | **sudah** (ikut bucket) |
| `pipeline_runs` | Delta `ops/pipeline_runs` | **sudah** |
| Postgres | container Postgres | [Drill traffic lokal](../kayla-batch.md) berhasil. MLflow dan Prefect terpisah |
| Kafka offset + checkpoint Spark | volume Kafka/MinIO | **belum** |
| Config/secret (`.env`, token) | file lokal | **tidak di repo** (harus disimpan terpisah) |

Risiko utama: satu disk/host rusak, salah `VACUUM`/hapus volume, atau restore yang
tidak pernah diuji.

## Keputusan

### 1. Backup MinIO harian + manifest checksum

- Sumber: bucket `traffic`. Tujuan: `traffic-backup` (MinIO yang sama).
- Setiap objek disalin dan dihitung **sha256**; manifest `backup-<stamp>.json`
  mencatat `key`, `size`, `etag`, `sha256`, waktu, dan total byte.
- Manifest disimpan di tiga tempat: `platform/evidence/b8/`, bucket
  `traffic-backup/_manifests/`, dan lineage run Prefect.

### 2. Restore drill wajib, bukan sekadar backup

- Restore dilakukan ke bucket **terpisah** `traffic-restore`.
- Setiap objek hasil restore dibandingkan sha256 dengan manifest.
- Drill dianggap gagal jika ada satu `mismatch`; flow Prefect ikut gagal.
- Bukti terakhir: run `c6a66ed6` — 128 objek / 806.263 byte, `verified=true`,
  `mismatch=0`, 2,273 detik.

### 3. RPO/RTO

| Aspek | Target | Realisasi saat ini |
|---|---|---|
| RPO MinIO | ≤ 24 jam (backup harian) | manual; belum dijadwalkan cron |
| RTO MinIO | ≤ 30 menit | drill 128 objek: 2,3 detik restore + verifikasi |
| RPO Postgres | ≤ 24 jam | Manual, 22 Desember 2026 |
| RTO Postgres | ≤ 60 menit | 9,6 detik untuk uji tujuh tabel lokal |

Angka RTO di atas hanya untuk volume uji. Volume produksi lebih besar dan perlu diukur ulang.

### 4. Retensi backup

- Simpan **7 backup harian** terakhir + 1 backup sebelum demo.
- Hapus backup lama hanya setelah ada backup baru yang lolos verifikasi.
- Jangan menghapus volume `kafka-data`/`minio-data` untuk "membersihkan".

### 5. Prosedur restore

1. Pastikan bucket tujuan ada (dibuat otomatis oleh tool).
2. `uv run restore-minio --manifest <manifest> --target traffic-restore --isolated` untuk drill pada prefix terpisah.
3. Wajib `verified=true` dan `mismatches` kosong.
4. Jalankan `uv run check-env --skip-kafka --skip-postgres` dan `uv run dim-ls`
   untuk memastikan Delta terbaca.
5. Catat waktu mulai/selesai di `docs/backup.md`.

## Alternatif yang ditolak

| Alternatif | Alasan |
|---|---|
| `mc mirror` ke disk eksternal saja | tidak menghasilkan manifest sha256 per objek; verifikasi manual |
| Snapshot volume Docker | cepat, tetapi tidak portabel dan tidak bisa diverifikasi per objek |
| Hanya `pg_dump` | tidak mencakup Delta/artifact yang justru paling besar |
| Backup ke bucket yang sama tanpa bucket terpisah | restore drill berisiko menimpa data asli |

## Konsekuensi

**Positif**

- Backup dan restore dapat diverifikasi per objek, bukan hanya "file ada".
- Drill otomatis lewat Prefect; kegagalan terlihat di UI dan `pipeline_runs`.
- Lineage run menyimpan lokasi manifest.

**Negatif / risiko**

- Backup berada di **host yang sama**; jika disk/host hilang, backup ikut hilang.
  Mitigasi: salin `traffic-backup` ke disk eksternal/laptop lain minimal sekali sebelum demo.
- Menyalin Delta saat job menulis bisa menghasilkan snapshot tidak konsisten.
  Mitigasi: jalankan backup setelah flow berhenti; untuk produksi, quiesce writer.
- Postgres tim dan checkpoint Kafka belum tercakup; restore belum lengkap untuk bencana penuh.

## Yang belum (jujur)

- Ulangi `pg-backup --require-live` di laptop data dengan mart terisi.
- Backup checkpoint Spark/Kafka — menunggu job stream berjalan.
- Penjadwalan backup harian (cron/Prefect schedule) — sekarang manual.
