# Backup & Restore (B8 / F-17)

## Cakupan

| State | Status |
|---|---|
| MinIO (Delta + artifact + ops) | **selesai**, drill tervalidasi |
| Postgres (mart, runs, MLflow, Prefect) | **belum** — menunggu A7/D1 dan akses `5432` |
| Kafka offsets / checkpoint Spark | **belum** — Spark belum dijalankan lokal |

## Desain

- Bucket sumber: `traffic`
- Bucket cadangan: `traffic-backup`
- Bucket uji restore: `traffic-restore`
- Setiap backup menulis manifest `backup-<stamp>.json` berisi per objek:
  `key`, `size`, `etag`, `sha256`.
- Manifest disimpan di tiga tempat: `platform/evidence/b8/`, bucket
  `traffic-backup/_manifests/`, dan lineage run (`ops/lineage/<run_id>.json`).
- Restore drill menyalin manifest ke bucket uji lalu **membandingkan sha256**
  objek hasil restore dengan manifest. `verified=false` jika ada satu saja yang beda.

## Hasil drill 30 November 2026

Run Prefect: `c6a66ed6-958a-4a5a-a45e-0011c4244901` (`backup_minio`).

| Waktu (UTC) | Kejadian |
|---|---|
| 07:24:03 | flow mulai |
| 07:24:06 | backup selesai: **128 objek, 806.263 byte**, manifest ditulis |
| 07:24:09 | restore ke `traffic-restore` selesai: 128 objek, `verified=true`, `mismatch=0`, 2,273 detik |

Objek setelah drill: `traffic` 131, `traffic-backup` 129 (128 + manifest),
`traffic-restore` 128.

## Perintah

```powershell
cd platform

# backup + manifest checksum
uv run backup-minio

# restore drill ke bucket uji + verifikasi sha256
uv run restore-minio --manifest evidence\b8\backup-<stamp>.json --target traffic-restore
```

Lewat Prefect (backup + restore + verifikasi sekaligus):

```powershell
docker compose exec -T -w /opt/app/platform prefect-worker prefect deployment run 'backup-minio/backup-minio'
```

## Prosedur restore bencana

1. Pastikan bucket tujuan ada (dibuat otomatis).
2. Jalankan `restore-minio --manifest <manifest> --target traffic`.
3. Cek `verified=true` dan `mismatches` kosong.
4. Jalankan `uv run check-env --skip-kafka --skip-postgres` dan `uv run dim-ls`
   untuk memastikan Delta bisa dibaca setelah restore.
5. Catat waktu mulai/selesai di tabel timeline.

## Bukti

- `platform/evidence/b8/backup-20261130T072404Z.json` (33.568 byte)
- `platform/evidence/b8/restore-20261130T072409Z.json`
- `lineage/c6a66ed6-958a-4a5a-a45e-0011c4244901.json`
- `platform/evidence/b8/pipeline-runs.txt`

## Yang belum

- `pg_dump` + restore Postgres: butuh A7 (mart), D1 (role/DDL), dan akses `5432`.
  Setelah tersedia, tambahkan langkah `pg_dump --format=custom` + `pg_restore`
  dan checksum dump ke manifest yang sama.
- Backup checkpoint Spark/Kafka: butuh job stream berjalan.
