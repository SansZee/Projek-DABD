# D5–D6 — Observability dan alert lokal

Stack ini menambahkan Prometheus, Alertmanager, internal webhook receiver,
Grafana, Loki, Promtail, kafka-exporter, postgres-exporter, cAdvisor,
node-exporter, dan dua exporter khusus aplikasi.
Grafana hanya dipublikasikan di `127.0.0.1:3000`; Prometheus hanya di
`127.0.0.1:9090`. Alertmanager, receiver, exporter, dan Loki tidak
mempublikasikan port ke host.

## Persiapan satu kali

Isi nilai baru di root `.env` (jangan commit file ini):

- `SVC_MONITOR_PASSWORD`: password Postgres acak untuk role `svc_monitor`.
- `MINIO_MONITOR_SECRET_KEY`: secret acak untuk akun baca checkpoint MinIO.
- `GRAFANA_ADMIN_PASSWORD`: password Grafana lokal.
- `SVC_ALERT_RECEIVER_PASSWORD`: password Postgres lokal khusus receiver.
- `ALERT_WEBHOOK_TOKEN`: token acak minimal 32 karakter; dipasang sebagai Compose secret.

Lanjutkan setelah migrasi `001`–`007` dan MinIO tersedia:

```powershell
Get-Content .\platform\migrations\006_observability_monitor.sql -Raw |
  docker compose exec -T postgres psql -U traffic -d traffic -v ON_ERROR_STOP=1
Get-Content .\platform\migrations\test_006_observability_monitor_acl.sql -Raw |
  docker compose exec -T postgres psql -U traffic -d traffic -v ON_ERROR_STOP=1
Get-Content .\platform\migrations\007_alert_timeline.sql -Raw |
  docker compose exec -T postgres psql -U traffic -d traffic -v ON_ERROR_STOP=1
Get-Content .\platform\migrations\test_007_alert_timeline_acl.sql -Raw |
  docker compose exec -T postgres psql -U traffic -d traffic -v ON_ERROR_STOP=1
$monitorLine = Get-Content .\.env | Where-Object { $_ -match '^SVC_MONITOR_PASSWORD=' } | Select-Object -First 1
$monitorPassword = $monitorLine.Substring('SVC_MONITOR_PASSWORD='.Length).Replace("'", "''")
("ALTER ROLE svc_monitor WITH PASSWORD '" + $monitorPassword + "';") |
  docker compose exec -T postgres psql -U traffic -d traffic -v ON_ERROR_STOP=1
Remove-Variable monitorPassword, monitorLine
$alertPasswordLine = Get-Content .\.env | Where-Object { $_ -match '^SVC_ALERT_RECEIVER_PASSWORD=' } | Select-Object -First 1
$alertPassword = $alertPasswordLine.Substring('SVC_ALERT_RECEIVER_PASSWORD='.Length).Replace("'", "''")
("ALTER ROLE svc_alert_receiver WITH PASSWORD '" + $alertPassword + "';") |
  docker compose exec -T postgres psql -U traffic -d traffic -v ON_ERROR_STOP=1
Remove-Variable alertPassword, alertPasswordLine
docker compose up -d minio
bash scripts/init_minio_monitor.sh
```

Migrasi memberi `svc_monitor` keanggotaan `pg_monitor`, hak baca hanya pada
`ops.pipeline_runs`, dan hak koneksi database. Akun MinIO hanya dapat membaca
offset checkpoint Bronze; tidak ada izin tulis/hapus atau akses ke checkpoint
Silver.

## Menjalankan

```powershell
docker compose --profile serving --profile observability up -d --build
docker compose ps
```

Profil `serving` diperlukan agar Prometheus dapat meng-scrape FastAPI. Buka
Grafana di `http://127.0.0.1:3000` dengan admin lokal yang diatur di `.env`.
Dashboard **Traffic Operations** diprovisikan otomatis. Prometheus tersedia di
`http://127.0.0.1:9090`.

Untuk mengaktifkan target metrik Spark, jalankan stream Spark seperti biasa:

```powershell
bash scripts/run_bronze.sh
```

Spark UI hanya berada di jaringan Docker pada port 4040. Script Bronze/Silver
memberi container nama stabil agar Prometheus dapat membaca
`/metrics/executors/prometheus` selama driver aktif; UI tidak dipublikasikan ke
host. Jalankan stream melalui `scripts/run_bronze.sh` atau
`scripts/run_silver.sh` agar target scrape dapat ditemukan.

## Arti metrik lag

Kafka tidak menunjukkan consumer group Spark yang berkomitmen, sehingga
`kafka-exporter` tidak dapat dipakai sebagai sumber lag pipeline. `stream-lag-exporter`
membaca offset batch terbaru pada `traffic/checkpoints/bronze/offsets/` dan
membandingkannya dengan end offset broker. Nilai lag adalah
`broker_end_offset - checkpoint_next_offset`, dibatasi minimum nol. Sampai Spark
membuat checkpoint, `traffic_spark_checkpoint_available` bernilai `0` dan
metrik lag tidak dipalsukan menjadi nol.

## Log JSON

FastAPI dan pipeline mencatat JSONL dengan field `ts`, `level`, `service`,
`run_id`, `event`, dan `detail`. File dibatasi rotasi lokal; Promtail membacanya
melalui volume read-only dan mengirimkannya ke Loki. `run_id` tetap sebagai field
log (bukan label Loki) agar cardinality tidak bertambah. Cari log per run di
Explore Grafana dengan query seperti:

```logql
{job="traffic"} | json | run_id="RUN_ID"
```

Jangan masukkan token JWT, request body, IP client, atau PII ke `detail`.

## Validasi dan batasan lokal

- `docker compose config` memvalidasi konfigurasi tanpa menjalankan service.
- Status target dapat dilihat di Prometheus `/targets`.
- cAdvisor dan node-exporter di Docker Desktop dapat melihat Linux VM Docker,
  bukan metrik host Windows.
- Target Spark hanya `UP` selama driver Spark berjalan. Checkpoint lag baru
  tersedia setelah Bronze berjalan dan membuat offset checkpoint.
- Grafana/Prometheus tetap loopback; Loki dan exporter hanya dapat diakses dari
  jaringan internal Compose.

## Alert D6

Rules in `platform/observability/alert_rules.yml`:

| Alert | Condition | `for` | Severity |
|---|---|---:|---|
| `JobFailed` | latest recorded run for a flow failed | 5m | critical |
| `StreamLagHigh` | checkpoint-backed lag over 5000 messages | 5m | warning |
| `ServiceDown` | a non-Spark Prometheus target is down | 2m | critical |

`StreamLagHigh` requires both a readable Bronze checkpoint and a successful
lag refresh. Missing checkpoint data never becomes a zero-lag signal. Spark
targets are excluded from `ServiceDown` because streaming jobs are on-demand.
Each Alertmanager firing/resolved event is appended to `ops.alerts` and emitted
as JSON to Loki; duplicate deliveries of the same lifecycle event are ignored.

The `svc_alert_receiver` account can append alert events and read only the
fingerprint/status/start-time columns needed for idempotent delivery. It cannot
read timeline content or update/delete events. Alertmanager authenticates its
internal webhook with `ALERT_WEBHOOK_TOKEN`. Do not expose Alertmanager or the
receiver through Caddy or host ports.

Inspect the timeline locally:

```powershell
docker compose exec -T postgres psql -U traffic -d traffic -c `
  "SELECT event_id, received_at, alertname, status, severity, fingerprint
   FROM ops.alerts ORDER BY event_id DESC LIMIT 20;"
```

Validate Prometheus rule behavior without inducing service failures:

```powershell
docker compose exec -T prometheus promtool check rules /etc/prometheus/alert_rules.yml
docker compose exec -T prometheus promtool test rules /etc/prometheus/test_alert_rules.yml
docker compose exec -T alertmanager amtool check-config /etc/alertmanager/alertmanager.yml
```

For an end-to-end local test, stop a permanently scraped exporter such as
`pipeline-exporter`, wait for `ServiceDown` to fire, then start it again and
confirm a `resolved` row with the same fingerprint in `ops.alerts`. Do not use
Spark as the test target. Keep the test local and restore the service afterward.
