# Backup & Restore (B8 / F-17)

## Hasil 22 Desember 2026

[MinIO](../platform/evidence/b8/restore-20261222T052342Z.json) memulihkan 271 objek dengan nol mismatch. [PostgreSQL lokal](../platform/evidence/b8/postgres-20261222T052343Z-cf5da2b415.json) memulihkan 19 run dan 154 hasil DQ. Lima mart lokal kosong. Pada host tim, jalankan `uv run pg-backup --require-live` agar verifikasi juga mensyaratkan tabel audit, alert dan empat mart berisi data. Script membuat database sementara unik, lalu menghapus database buatannya setelah pemeriksaan. Dump tetap lokal dan diabaikan Git.

## Cakupan

| State | Status |
|---|---|
| MinIO (Delta + artifact + ops) | **selesai**, drill tervalidasi |
| PostgreSQL traffic | [Drill lokal 22 Desember](kayla-batch.md) lolos untuk tujuh tabel. MLflow dan Prefect perlu backup terpisah. |
| Kafka offsets / checkpoint Spark | **belum** — Spark belum dijalankan lokal |

## Desain

- Bucket sumber: `traffic`
- Bucket cadangan: `traffic-backup/snapshots/<stamp>/`. Manifest lama tetap terbaca.
- Bucket uji restore: `traffic-restore`
- Setiap backup menulis manifest `backup-<stamp>.json` berisi per objek:
  `key`, `size`, `etag`, `sha256`.
- Manifest disimpan di tiga tempat: `platform/evidence/b8/`, bucket
  `traffic-backup/_manifests/`, dan lineage run (`ops/lineage/<run_id>.json`).
- Restore drill menyalin manifest ke bucket uji lalu **membandingkan sha256**
  objek hasil restore dengan manifest. `verified=false` jika ada satu saja yang beda.
- `platform/src/traffic_platform/pg_backup.py` memasukkan `ops.api_audit` ke
  statistik/checksum setelah migrasi D3 diterapkan di Postgres lokal.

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
uv run restore-minio --manifest evidence\b8\backup-<stamp>.json --target traffic-restore --isolated
```

Lewat Prefect (backup + restore + verifikasi sekaligus):

```powershell
docker compose exec -T -w /opt/app/platform prefect-worker prefect deployment run 'backup-minio/backup-minio'
```

## [LOCAL] Postgres drill — 1 Des 2026

> **LOCAL ONLY.** Dijalankan terhadap Postgres lokal di laptop pengembangan, bukan
> Postgres bersama laptop data. `mart.*` masih kosong karena A7 belum dijalankan lokal.

```powershell
cd platform
uv run pg-backup
```

Hasil:

| Item | Nilai |
|---|---|
| Dump | `platform/evidence/b8/postgres-20261201T160209Z.dump` |
| Ukuran / sha256 | 19.385 byte / `1f96267876949c83…` |
| Restore | `traffic` → `traffic_restore` |
| `ops.pipeline_runs` | 7 → 7, checksum sama |
| `ops.dq_report` | 76 → 76, checksum sama |
| `mart.*` | 0 → 0 (lokal belum diisi A7) |
| `verified` | **true** (7/7 tabel) |
| Durasi | 20,25 detik |

Report: `platform/evidence/b8/postgres-20261201T160209Z.json`.

## Pemulihan dan batas cakupan

1. Jeda writer dan identifikasi snapshot terakhir dengan manifest serta checksum yang valid.
2. Untuk pengujian pilih `--target traffic-restore --isolated`. Untuk pemulihan gunakan bucket pemulihan baru yang kosong dan sesuaikan izin akun. Drill menolak bucket sumber dan backup sebagai tujuan.
3. Cocokkan checksum dan jumlah objek. Pastikan log Delta dan file data dapat dibaca dari lokasi hasil restore sebelum mengalihkan pembaca.
4. Untuk Spark, cocokkan versi tabel dan checkpoint dengan offset Kafka yang masih tersedia. Bila checkpoint tidak tersedia, replay pada lokasi terpisah dan periksa deduplikasi sebelum publikasi.
5. Pulihkan registry MLflow beserta bucket artefaknya dan konfigurasi akun dari cadangan terpisah. Catat waktu gangguan, pemulihan dan verifikasi. Simpan rahasia di luar Git.

## Bukti

- `platform/evidence/b8/backup-20261130T072404Z.json` (33.568 byte)
- `platform/evidence/b8/restore-20261130T072409Z.json`
- `lineage/c6a66ed6-958a-4a5a-a45e-0011c4244901.json`
- `platform/evidence/b8/pipeline-runs.txt`
- `[LOCAL]` `platform/evidence/b8/postgres-20261201T160209Z.dump` + `.json`

## Yang belum

- `pg_dump` + restore Postgres **bersama**: drill lokal sudah lulus (7 run/76 DQ),
  tetapi mart masih kosong dan Postgres laptop data belum diakses. Ulangi perintah
  yang sama setelah A7 + akses `5432`/ACC D1.
- Backup checkpoint Spark/Kafka: butuh job stream berjalan.
