# Runbook Operasional

Untuk mesin platform (laptop data / laptop pengembangan Kayla). Semua perintah dari root repo
kecuali disebut lain.

## 1. Prasyarat

- Docker Desktop hidup: `docker info --format "{{.ServerVersion}}"`.
- `uv` terpasang; environment platform: `cd platform && uv sync --extra dev`.
- `.env` root (MinIO/Postgres) dan `platform/.env` (Kafka + MinIO) sudah diisi.
- Kafka dibaca dari laptop data (`100.102.224.96:9092`); MinIO lokal (`127.0.0.1:9000`).

## 2. Start / stop stack

```powershell
# start yang dipakai Kayla
docker compose up -d minio prefect-server prefect-worker
docker compose ps

# stop tanpa menghapus data
docker compose stop prefect-worker prefect-server minio

# JANGAN: docker compose down -v  (menghapus volume)
```

Kafka/Postgres lokal tidak dijalankan di laptop ini; Kafka memakai broker laptop data.

## 3. Cek kesehatan

| Cek | Perintah | Harapan |
|---|---|---|
| Container | `docker compose ps` | minio `healthy`, prefect-server `healthy`, worker `Up` |
| MinIO API | `Invoke-WebRequest http://127.0.0.1:9000/minio/health/live -UseBasicParsing` | 200 |
| Prefect API | `Invoke-WebRequest http://127.0.0.1:4200/api/health -UseBasicParsing` | `true` |
| Kafka | `cd platform; uv run check-env --skip-minio --skip-postgres` | PASS + ringkasan pesan |
| MinIO + bucket | `uv run check-env --skip-kafka --skip-postgres` | PASS `bucket terlihat` |
| Dimensi | `uv run dim-ls` | 151 / 54 / 55 |
| Bronze | `uv run bronze-ls --objects` | 5 manifest, 10 objek |

## 4. Deploy flow (wajib dari container)

```powershell
docker compose exec -T -w /opt/app/platform prefect-worker prefect deploy --all --no-prompt
```

Jangan deploy dari PowerShell Windows: entrypoint akan tersimpan sebagai path `D:\...`
dan gagal di container Linux.

## 5. Urutan flow harian

```powershell
# 1) ingest 3 sumber -> Bronze + manifest
docker compose exec -T -w /opt/app/platform prefect-worker prefect deployment run 'ingest-batch/ingest-batch'

# 2) bangun dimensi Silver (MERGE SCD-1)
docker compose exec -T -w /opt/app/platform prefect-worker prefect deployment run 'build-dimensions/build-dimensions'

# 3) DQ report + quarantine + gate
docker compose exec -T -w /opt/app/platform prefect-worker prefect deployment run 'run-dq/run-dq'

# 4) publish ops -> Postgres ops.*
docker compose exec -T -w /opt/app/platform prefect-worker prefect deployment run 'publish-ops/publish-ops'

# 5) backup + restore drill
docker compose exec -T -w /opt/app/platform prefect-worker prefect deployment run 'backup-minio/backup-minio'
```

Cek hasil:

```powershell
cd platform
uv run ops-runs --limit 10
uv run dim-ls
uv run dq-report
```

## 6. Pemeriksaan DQ

```powershell
cd platform
uv run dq-run                 # jalankan aturan
uv run dq-report --all-rules  # ringkasan + aturan gagal
uv run dq-quarantine --dataset dim_camera --head 5
uv run dq-gate                # exit 0 = boleh publish
uv run dq-gate --include-warn --max-invalid-ratio 0.05
```

- Gate `exit 2` = **blocked**, bukan crash. Jangan di-bypass tanpa catatan.
- Dataset `missing` = belum ada (bukan lulus). Cek `docs/pending.md`.

## 6b. Publish ops ke Postgres

```powershell
cd platform
uv run publish-ops --dry-run
uv run publish-ops --host 127.0.0.1 --user svc_etl --password <password>

# atau lewat Prefect
docker compose exec -T -w /opt/app/platform prefect-worker prefect deployment run 'publish-ops/publish-ops'
```

Target: tabel `ops.pipeline_runs` dan `ops.dq_report` di Postgres. Upsert idempoten
berdasarkan `run_id` / (`run_id`,`dataset`,`rule`). Butuh `001` + `002` sudah diterapkan.

## 7. Backup dan restore

```powershell
cd platform
uv run backup-minio
uv run restore-minio --manifest evidence\b8\backup-<stamp>.json --target traffic-restore
```

- `verified=true` dan `mismatch=0` wajib.
- Restore ke `traffic` hanya saat bencana; ke `traffic-restore` untuk drill.
- Detail: `docs/backup.md`.

Postgres lokal:

```powershell
cd platform
uv run pg-backup
```

Menghasilkan dump + restore ke `traffic_restore` dan membandingkan checksum
`mart.*` + `ops.*`. Semua artefak ditandai `[LOCAL]`.

## 8. Backfill dan governance

```powershell
cd platform
uv run dim-backfill --start 2026-11-01 --end 2026-12-31 --dry-run
uv run dim-backfill --start 2026-11-01 --end 2026-12-31
uv run dim-ls --fingerprint
uv run catalog-check --storage
uv run data-dictionary
```

## 8c. `[LOCAL]` mirror stream + DQ

Hanya untuk laptop pengembangan; tidak menyentuh bucket kanonik.

```powershell
cd platform
uv run local-build --max-messages 100000 --timeout 180

$env:MINIO_BUCKET = 'traffic-local'
uv run dq-run
uv run dq-report --all-rules
uv run dq-gate
```

Target: Silver `traffic-local/silver/traffic.*`, Gold `traffic-local/gold/fact_*`,
report `traffic-local/silver/dq_report`. Semua `[LOCAL]`.

## 9. Troubleshooting

| Gejala | Penyebab | Solusi |
|---|---|---|
| `failed to connect ... dockerDesktopLinuxEngine` | Docker Desktop mati | jalankan Docker Desktop, tunggu `docker info` |
| Worker restart terus | pool/server belum siap | `docker compose logs prefect-worker`; cek `prefect-server` healthy |
| `Deployment not found` | belum `prefect deploy` | jalankan langkah 4 |
| Flow gagal `FileNotFound flows/...` | deploy dari Windows | deploy dari container (langkah 4) |
| DQ flow `Failed` | gate memblokir | normal; cek `dq-report`, jangan bypass |
| `AccessDenied` MinIO | kredensial `.env` beda | samakan root `.env` dan `platform/.env` |
| Port 9000 menampilkan `AccessDenied` | itu API S3, bukan UI | buka console `http://127.0.0.1:9001` |
| UI Prefect kosong | API URL salah | `PREFECT_API_URL=http://127.0.0.1:4200/api` |
| `dim-ls` bilang belum ada | flow dims belum jalan | jalankan `build-dimensions` |

## 10. Batasan saat ini

- Silver stream dan Gold A6 sekarang ada di MinIO Kesan; jalankan ulang `run-dq`
  untuk mengganti status lama `missing` dengan hasil validasi aktual.
- Backup Postgres (`pg_dump`) belum; Postgres lokal + `001`/`002` sudah siap untuk drill,
  remote menunggu akses `5432`/A7.
- Flow belum dijadwalkan (cron); masih dijalankan manual.
- Kalender/weather memakai snapshot terakhir; backfill historis hanya dari Bronze.

## 11. Sebelum demo

1. `docker compose ps` semua sehat.
2. `uv run dim-ls` menampilkan 151/54/55.
3. `uv run dq-report` punya run terbaru.
4. `uv run dq-gate --include-warn` menunjukkan `BLOCKED` (bukti gate).
5. `uv run publish-ops` sukses; `ops.pipeline_runs`/`ops.dq_report` terisi.
6. `uv run backup-minio` sukses dan `verified=true`.
6. Buka `http://127.0.0.1:4200` untuk run history.
