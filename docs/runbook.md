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
# Isi root .env: kredensial root, svc_prefect, svc_mlflow, svc_spark.
# Bootstrap bucket dan policy dengan root sebelum worker/service dimulai.
docker compose up -d minio
bash scripts/init_minio.sh
docker compose up -d prefect-server prefect-worker
docker compose ps

# stop tanpa menghapus data
docker compose stop prefect-worker prefect-server minio

# JANGAN: docker compose down -v  (menghapus volume)
```

Batch B3–B6 hanya memerlukan Prefect dan MinIO. Untuk publish ops dan restore nyalakan PostgreSQL lokal. Stream memakai broker laptop data.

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

Untuk B3–B6 gunakan [batch-hourly](kayla-batch.md) yang menjalankan ingest, transformasi dan DQ dimensi setiap jam menit ke-23 WIB. Perintah per tahap di bawah untuk diagnosis atau rerun manual. Flow `run-dq` lengkap membutuhkan Silver stream dan Gold. Untuk batch saja, tambahkan `--param dimensions_only=true`.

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

Uji dahulu ke Postgres Docker lokal, bukan database bersama. Jalankan pemeriksaan
awal dari root proyek:

```powershell
docker compose ps postgres minio
docker compose exec -T postgres pg_isready -U traffic -d traffic
docker compose exec -T postgres psql -U traffic -d traffic -v ON_ERROR_STOP=1 `
  -c "SELECT to_regclass('ops.pipeline_runs'), to_regclass('ops.dq_report');"
```

Pastikan kedua tabel ada. Jika `platform/.env` belum ada, salin
`platform/.env.example` lalu isi nilainya secara lokal. Template itu menunjuk ke
layanan tim melalui Tailscale; untuk tes ini, set Postgres lokal ke
`POSTGRES_HOST=127.0.0.1`, `POSTGRES_PORT=5432`, `POSTGRES_DB=traffic`. Atur
`SVC_ETL_USER=svc_etl` dan `SVC_ETL_PASSWORD` dengan kredensial role `svc_etl`
(bukan password akun admin Postgres). Pastikan `MINIO_ENDPOINT` dan `MINIO_BUCKET`
menunjuk ke sumber Delta yang memang ingin dipublish; jangan mengasumsikan bucket
`traffic-local` berisi tabel ops.

Dry-run membaca Delta, tetapi tidak menulis ke Postgres:

```powershell
Push-Location .\platform
uv run publish-ops --dry-run --json
Pop-Location
```

Output `pipeline_runs` dan `dq_report` harus sesuai dengan jumlah data sumber yang
diharapkan. Jika salah satu bernilai 0 atau jumlahnya tidak masuk akal, berhenti dan
periksa endpoint/bucket MinIO sebelum melakukan publish.
Jika muncul `NoSuchBucket`, bucket yang dikonfigurasi belum ada di MinIO lokal.
Jangan sekadar membuat bucket kosong: pastikan ada data Delta pada
`ops/pipeline_runs` dan `silver/dq_report`, atau gunakan sumber MinIO lain yang
disetujui dan kredensialnya tersedia.

Catat jumlah awal di Postgres, lalu jalankan publish dengan host lokal eksplisit.
Password dibaca dari `platform/.env`; jangan masukkan password sebagai argumen CLI
karena dapat tersimpan di command history:

```powershell
docker compose exec -T postgres psql -U traffic -d traffic -c `
  "SELECT (SELECT count(*) FROM ops.pipeline_runs) AS pipeline_runs,
          (SELECT count(*) FROM ops.dq_report) AS dq_report;"

Push-Location .\platform
uv run publish-ops --host 127.0.0.1 --port 5432 --db traffic --user svc_etl --json
Pop-Location

docker compose exec -T postgres psql -U traffic -d traffic -c `
  "SELECT (SELECT count(*) FROM ops.pipeline_runs) AS pipeline_runs,
          (SELECT count(*) FROM ops.dq_report) AS dq_report;"
```

Output publish melaporkan jumlah baris dari Delta yang di-upsert. Periksa beberapa
baris terbaru:

```powershell
docker compose exec -T postgres psql -U traffic -d traffic -c `
  "SELECT run_id, flow, status, rows_in, rows_out
   FROM ops.pipeline_runs ORDER BY started_at DESC LIMIT 10;"
```

Jalankan perintah publish sekali lagi. Jumlah baris tabel seharusnya tetap sama
karena upsert idempoten berdasarkan `run_id` dan (`run_id`,`dataset`,`rule`).
Jumlah tabel dapat lebih besar dari dry-run jika sebelumnya sudah berisi data.
Untuk pengujian Prefect, gunakan deployment hanya setelah target dan kredensial
worker dipastikan menunjuk ke Postgres lokal yang sama.

## 6c. D1 mart retention

Kontrak D1 dan matriks role ada di `docs/d1-decisions.md` dan
`platform/migrations/README.md`. Untuk database lokal yang sudah menerapkan `001`,
jalankan hanya migrasi lanjutan yang belum diterapkan. Migrasi `002` (schema `ops`)
terpisah dan bukan prasyarat untuk retensi mart:

```powershell
Get-Content .\platform\migrations\003_retention_role.sql -Raw |
  docker compose exec -T postgres psql -U traffic -d traffic -v ON_ERROR_STOP=1

Get-Content .\platform\migrations\004_mart_contract_constraints.sql -Raw |
  docker compose exec -T postgres psql -U traffic -d traffic -v ON_ERROR_STOP=1

Get-Content .\platform\migrations\005_api_audit.sql -Raw |
  docker compose exec -T postgres psql -U traffic -d traffic -v ON_ERROR_STOP=1

Get-Content .\platform\migrations\test_retention_acl.sql -Raw |
  docker compose exec -T postgres psql -U traffic -d traffic -v ON_ERROR_STOP=1

Get-Content .\platform\migrations\test_005_api_audit_acl.sql -Raw |
  docker compose exec -T postgres psql -U traffic -d traffic -v ON_ERROR_STOP=1
```

Uji retention menggunakan fixture dalam transaksi yang di-rollback. Setelah migrasi
`005_api_audit.sql`/ACL test lulus dan password `svc_retention` dibuat secara aman,
cleanup manual dapat dijalankan:

```powershell
Get-Content .\platform\ops\retention_cleanup.sql -Raw |
  docker compose exec -T postgres psql -U svc_retention -d traffic -v ON_ERROR_STOP=1
```

Cleanup menghapus traffic/violation/daily lebih tua dari 365 hari dan predictions
lebih tua dari 180 hari (WIB), serta `ops.api_audit` lebih tua dari 365 hari;
`mart_freshness` tidak disentuh. Deployment Prefect
`retention-cleanup` terdaftar untuk tanggal 1 setiap bulan pukul 03.00 WIB
(`0 3 1 * *`, `Asia/Jakarta`), hanya ke `postgres:5432/traffic` lokal. Secret
dibaca dari `platform/.env` yang di-gitignore dan tidak disimpan di YAML/Compose.
Flow menolak target selain database Compose lokal.

Untuk mendaftarkan ulang deployment setelah perubahan YAML:

```powershell
docker compose exec -T -w /opt/app/platform prefect-worker prefect deploy --name retention-cleanup --no-prompt
```

Smoke test manual (menghapus hanya baris yang sudah melewati retensi):

```powershell
docker compose exec -T -w /opt/app/platform prefect-worker prefect deployment run 'retention-cleanup/retention-cleanup'
```

Periksa status dan log dengan UUID run yang dihasilkan:

```powershell
docker compose exec -T -w /opt/app/platform prefect-worker prefect flow-run inspect <flow-run-id>
docker compose exec -T -w /opt/app/platform prefect-worker prefect flow-run logs <flow-run-id>
```

Worker harus memakai `POSTGRES_HOST=postgres`; jika konfigurasi Compose berubah,
pastikan tidak ada flow aktif sebelum recreate worker. Uji lokal 6 Desember selesai
`Completed` dengan 0 baris terhapus pada tiap mart dan `mart_freshness` tetap 0/0.
Jadwal untuk Postgres bersama belum dibuat. Migrasi `002` dan ACL-nya telah
diterapkan/diuji; `publish-ops` lokal menghasilkan 3 run + 19 DQ dan tetap sama
setelah publish ulang. Jangan jalankan cleanup di Postgres bersama sebelum target
dan backup disetujui. Tidak perlu menjalankan `VACUUM` manual untuk volume demo.

## 6d. API, JWT, audit, dan trigger Prefect (D2/D3 / F-10/F-16)

API berjalan pada network internal Compose di belakang Caddy HTTPS (`443`); port
`80` dan publikasi port API langsung ke host ditutup. Pastikan Postgres Compose
lokal sehat, migrasi `001`–`005` sudah diterapkan, password role `svc_api` cocok
dengan `SVC_API_PASSWORD`, dan `JWT_SECRET` memiliki setidaknya 32 byte. Semua
nilai rahasia hanya disimpan di root `.env` yang di-ignore Git.

```powershell
docker compose --profile serving up -d --build api dashboard caddy

# Caddy memakai CA internal; -k hanya untuk smoke test lokal.
curl.exe -k https://localhost/health

# Token demo 8 jam, hanya dibuat dari CLI lokal; tidak ada endpoint login.
Push-Location .\platform
$env:DEV_TOKEN_SIGNING_ENABLED = 'true'
$viewerToken = (uv run python -m traffic_platform.dev_token --sub demo-viewer --role viewer).Trim()
$operatorToken = (uv run python -m traffic_platform.dev_token --sub demo-operator --role operator).Trim()
$adminToken = (uv run python -m traffic_platform.dev_token --sub demo-admin --role admin).Trim()
Remove-Item Env:\DEV_TOKEN_SIGNING_ENABLED
Pop-Location

# Buka https://localhost/ dan masukkan $viewerToken pada field JWT viewer.
# Dashboard hanya memakai token tersebut untuk GET API; token tidak ada di URL.

curl.exe -k -H "Authorization: Bearer $viewerToken" https://localhost/api/v1/predictions
# Viewer boleh GET mart; gunakan filter waktu jika dibutuhkan.
curl.exe -k -i -H "Authorization: Bearer $viewerToken" https://localhost/api/v1/admin/audit
# Harus 403; response tercatat di ops.api_audit.
# Admin dapat membaca audit.
curl.exe -k -H "Authorization: Bearer $adminToken" https://localhost/api/v1/admin/audit
# Operator/admin dapat trigger deployment allowlist dengan parameter default.
curl.exe -k -X POST -H "Authorization: Bearer $operatorToken" `
  https://localhost/api/v1/ops/flows/ingest-batch/trigger
```

Traffic dan violations memakai ISO 8601 dengan offset (`from` inklusif, `to`
eksklusif). Predictions juga menerima tanggal `YYYY-MM-DD` sebagai batas kalender
WIB; `from` dan `to` harus dikirim berpasangan. Jika keduanya tidak diberikan,
predictions mengembalikan baris terbaru per kamera. Contoh query melalui Caddy:

```powershell
$from = [uri]::EscapeDataString('2026-12-06T00:00:00+07:00')
$to = [uri]::EscapeDataString('2026-12-07T00:00:00+07:00')
curl.exe -k -H "Authorization: Bearer $viewerToken" "https://localhost/api/v1/traffic?from=$from&to=$to"
curl.exe -k -H "Authorization: Bearer $viewerToken" "https://localhost/api/v1/violations?from=$from&to=$to"
curl.exe -k -H "Authorization: Bearer $viewerToken" "https://localhost/api/v1/predictions?from=$from&to=$to"
curl.exe -k -H "Authorization: Bearer $viewerToken" "https://localhost/api/v1/quality?date=2026-12-06"
curl.exe -k -H "Authorization: Bearer $viewerToken" `
  "https://localhost/api/v1/camera-daily?from=2026-12-06&to=2026-12-07"

# Tanpa rentang waktu: prediksi terbaru per kamera.
curl.exe -k -H "Authorization: Bearer $viewerToken" "https://localhost/api/v1/predictions"
```

Semua endpoint `/api/v1/*` mensyaratkan Bearer JWT HS256 dengan `iss=traffic-mesh`,
`aud=traffic-api`, `sub`, `role`, `iat`, dan `exp`. Semua role boleh GET mart;
operator/admin boleh trigger enam deployment allowlist; admin saja boleh membaca
audit. Trigger memakai parameter deployment default dan menolak body input. Jika
audit gagal ditulis, request API gagal tertutup dengan 503. Query string, body,
token, dan IP tidak disimpan dalam audit. `/health` dan `/metrics` tidak diaudit;
metrics tidak diproxy Caddy.

Rentang waktu/tanggal tidak valid menghasilkan 400. Predictions mengembalikan
`{items, count}` dan setiap item memiliki `is_fallback`. Jika tabel mart belum
terisi, endpoint tetap 200 dengan `items: []` dan `count: 0`; ini bukan bukti
integrasi Gold. Matikan API dengan `docker compose --profile serving stop api`.

### Walkthrough dashboard D4

1. Jalankan service serving seperti di atas; dashboard tidak membuka port host
   sendiri dan hanya dapat diakses melalui Caddy HTTPS pada port 443.
2. Terbitkan JWT role `viewer` dengan signer lokal, lalu tempelkan di field
   tersembunyi **JWT viewer** pada sidebar. Dashboard tidak menerbitkan atau
   menyimpan token di URL. Token berlaku sesuai `exp`; terbitkan ulang jika API
   membalas 401.
3. Pilih rentang kalender WIB, kamera, dan jenis pelanggaran. Rata-rata kendaraan
   dan pelanggaran memakai jam yang memiliki data kendaraan; jam tanpa pelanggaran
   dihitung nol. Filter jenis memengaruhi jumlah/grafik pelanggaran, sedangkan
   violation rate tetap memakai seluruh jenis sesuai `mart_camera_daily`.
4. Freshness Gold mengambil `max(updated_at)` dari `gold_fact_vehicle_pass`,
   `gold_fact_violation`, dan `gold_features_camera_hourly`. Lag stream adalah
   selisih terhadap `max(max_event_ts)` dari `silver_vehicle_seen` dan
   `silver_violation`. DQ pass rate menggunakan baris ringkasan `__dataset__`
   untuk tanggal akhir yang dipilih.
5. KPI prediksi menampilkan jumlah dan jam target dari baris terbaru per kamera
   pada API tanpa batas tanggal;
   grafik prediksi-vs-aktual memakai rentang tanggal terpilih dan memilih
   `predicted_at` terbaru per kamera/jam. Bandingkan angka grafik dengan query
   pembanding di `docs/ml-serving-contract.md` §3.

Jika mart belum berisi Gold/prediksi, dashboard menampilkan empty state; jangan
mengisi data mock. Untuk mematikan ingress serving lokal:

```powershell
docker compose --profile serving stop api dashboard caddy
```

## 7. Backup dan restore

```powershell
cd platform
uv run backup-minio
uv run restore-minio --manifest evidence\b8\backup-<stamp>.json --target traffic-restore --isolated
```

- `verified=true` dan `mismatch=0` wajib.
- Gunakan `--target traffic-restore --isolated` untuk drill. Bucket sumber ditolak.
- Detail: `docs/backup.md`.

Postgres lokal:

```powershell
cd platform
uv run pg-backup
```

Menghasilkan dump + restore ke database baru `traffic_restore_<uuid>` dan membandingkan checksum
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
- Backup/restore Postgres lokal sudah diuji `[LOCAL]`; backup/restore bersama menunggu
  D1/A7 dan akses privat yang disetujui.
- Jadwal batch-hourly aktif pada menit ke-23 WIB. Backup tetap manual.
- Kalender/weather memakai snapshot terakhir; backfill historis hanya dari Bronze.

## 11. Sebelum demo

1. `docker compose ps` semua sehat.
2. `uv run dim-ls` menampilkan 151/54/55.
3. `uv run dq-report` punya run terbaru.
4. `uv run dq-gate --include-warn` menunjukkan `BLOCKED` (bukti gate).
5. `uv run publish-ops` sukses; `ops.pipeline_runs`/`ops.dq_report` terisi.
6. `uv run backup-minio` sukses dan `verified=true`.
6. Buka `http://127.0.0.1:4200` untuk run history.
