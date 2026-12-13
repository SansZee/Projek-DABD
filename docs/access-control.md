# D3 — Access control, API audit, dan service accounts

Implementasi ini mengikuti keputusan grup: token diterbitkan oleh identity issuer
di luar API; tidak ada login publik atau API CRUD user. Script signer di repo hanya
untuk demo lokal dan mati secara default.

## JWT dan matriks akses

API menerima Bearer JWT beralgoritma HS256. Claims wajib: `sub`, `role`
(`viewer`, `operator`, `admin`), `iss=traffic-mesh`, `aud=traffic-api`, `iat`,
dan `exp`. Secret minimal 32 byte berasal dari root `.env` yang di-ignore Git
(atau Docker secret saat deployment). Token demo berlaku 8 jam.

| Aksi | Anonymous | Viewer | Operator | Admin |
|---|---:|---:|---:|---:|
| `GET /api/v1/traffic`, `/violations`, `/camera-daily`, `/predictions`, `/quality` | 401 | allow | allow | allow |
| `GET /api/v1/admin/audit` | 401 | 403 | 403 | allow |
| `POST /api/v1/ops/flows/{flow_name}/trigger` | 401 | 403 | allow | allow |
| `/health` | allow | allow | allow | allow |
| `/metrics` | internal API only; not routed through Caddy | — | — | — |

Flow yang dapat dipicu: `ingest-batch`, `build-dimensions`, `run-dq`,
`publish-ops`, `build-features`, dan `batch-inference`. Trigger menjalankan
deployment Prefect dengan parameter default, tanpa body. Nama lain ditolak.
API tidak menerima URL, deployment ID, atau parameter flow bebas dari pemanggil.

Contoh token demo lokal (dijalankan dari root repo):

```powershell
Push-Location .\platform
$env:DEV_TOKEN_SIGNING_ENABLED = 'true'
uv run python -m traffic_platform.dev_token --sub demo-viewer --role viewer
Remove-Item Env:\DEV_TOKEN_SIGNING_ENABLED
Pop-Location
```

Jangan simpan atau kirim token/secret di Git, chat, issue, atau log. Rotasi secret
membutuhkan restart API dan penerbitan token baru. Jangan gunakan signer dev untuk
identitas produksi.

## Audit

`ops.api_audit` dibuat oleh `005_api_audit.sql`, dimiliki role migration/bootstrap,
dan hanya menyimpan `audit_id`, timestamp database, actor/role, method, path,
HTTP status, request ID, dan `detail` kosong. IP, query string, request body,
response body, serta token tidak dicatat.

- `svc_api`: `USAGE` pada schema `ops`, `SELECT` + `INSERT` pada `ops.api_audit`;
  tidak boleh `UPDATE`, `DELETE`, atau `TRUNCATE`. Mart tetap SELECT-only.
- `svc_retention`: `USAGE` pada `ops`, `SELECT` + `DELETE` audit; cleanup menghapus
  baris yang lebih tua dari 365 hari.
- `svc_etl` dan `PUBLIC`: tidak punya privilege pada tabel audit.
- GET API, termasuk request 401/403, dicatat. Jika penulisan audit gagal, API
  mengembalikan 503. `/health` dan `/metrics` dikecualikan.
- Dashboard Streamlit hanya meminta JWT viewer untuk sesi pengguna dan meneruskan
  request GET ke API melalui network internal Compose. Port `8501` tidak
  dipublikasikan ke host; token tidak disimpan di URL atau diterbitkan oleh dashboard.

Jalankan migration `005` hanya setelah `001`–`004` dan backup lokal diperiksa.
Semua test ACL pada `test_005_api_audit_acl.sql` memakai transaksi `ROLLBACK`.
Jangan terapkan migration atau cleanup ke database bersama tanpa persetujuan
pemilik database.

## MinIO dan network ingress

`scripts/init_minio.sh` membuat bucket `traffic`, `mlflow`, `traffic-backup`,
`traffic-restore`, serta akun service lokal:

- `svc_prefect`: read/list seluruh `traffic` agar full-bucket backup menyertakan
  `checkpoints/` dan `dlq/`; write/delete hanya `bronze/batch/*`, `silver/*`,
  `gold/*`, `ops/*`. Bucket backup/restore mendapat full read/write.
- `svc_mlflow`: akses bucket `mlflow`, hanya prefix `artifacts/*`.
- `svc_spark`: akses bucket `traffic` untuk Bronze/Silver/Gold/DLQ/checkpoint dan
  benchmark. Tidak mendapat akses ke bucket backup atau MLflow.

Root MinIO hanya dipakai bootstrap; service worker tidak menggunakan root.
Secret service account minimal 8 karakter (MinIO membatasi panjang minimal).
Contoh policy ada di `platform/minio/policies/`; unit tests memeriksa batas
resource/action, sedangkan bootstrap dan izin aktual harus diuji pada MinIO lokal.

Caddy hanya menerbitkan HTTPS pada host port 443 dan memproxy `/api/*` tanpa
memotong prefix. API tidak mempublikasikan port langsung ke host. Kafka bind ke
`HOST_IP` privat/Tailscale; Postgres dan UI Prefect/MLflow bind ke loopback.
MinIO bind ke `MINIO_HOST_IP` yang harus loopback atau IP privat yang disetujui.
Prefect UI dan MinIO console tidak diproxy oleh Caddy.

## D7 — Threat checklist

| Ancaman / permukaan | Kontrol yang diterapkan | Status / batasan |
|---|---|---|
| Trafik aplikasi tanpa enkripsi | Caddy melayani HTTPS dengan CA internal; port host 80 tidak dipublikasikan. | Validasi lokal lulus. Klien harus memercayai CA internal; `curl -k` hanya untuk smoke test. |
| Akses API melewati proxy | API dan dashboard tidak memiliki port host langsung; `/api/*` mempertahankan prefix dan hanya diteruskan ke FastAPI. | Pemetaan port Compose dan smoke test HTTPS lulus. |
| Akses data/aksi istimewa tanpa otorisasi | Validasi claim/role JWT dan matriks D3 melindungi mart, audit, serta route trigger flow. | Anonymous GET 401; viewer GET 200; viewer ke audit dan POST trigger 403 melalui Caddy. |
| Endpoint admin/observability terekspos | Prefect, MinIO, MLflow, Grafana, Prometheus, dan Postgres bind ke loopback; Alertmanager dan receiver tidak punya port host. Kafka hanya bind ke interface privat/Tailscale yang dikonfigurasi. | Pemetaan efektif Compose diperiksa lokal. |
| Kebocoran kredensial/data sensitif | `.env` di-ignore Git; JWT tidak diletakkan di URL; payload audit/log tidak berisi token atau request body; webhook Alertmanager memakai Compose secret. | Konfigurasi lokal diperiksa; rahasia tidak boleh masuk screenshot atau transkrip shell. |
| Kompromi/lateral access antarservice | Akun service dan ACL least-privilege terpisah digunakan untuk Postgres/MinIO; receiver alert hanya internal dan hak tulisnya dibatasi. | Tes ACL D3/D5/D6 lulus lokal. |

Pemeriksaan deployment yang tersisa: Windows Firewall dan perilaku Tailscale ACL
belum diuji dari mesin kedua. Sebelum host dibagikan, verifikasi kontrol tersebut
hanya mengizinkan ingress yang dimaksud (HTTPS 443 secara publik dan service
privat/Tailscale yang disetujui, seperti Kafka). WAF/rate limit belum dikonfigurasi;
CA internal/self-signed ini untuk demo lokal, bukan PKI produksi publik.

## D7 — Gateway validation

Jalankan dari root repository dengan profile serving dan observability aktif:

```powershell
docker compose --profile serving --profile observability config -q
docker compose exec -T caddy caddy validate --config /etc/caddy/Caddyfile --adapter caddyfile
docker compose ps caddy api dashboard prometheus grafana alertmanager alert-receiver
```

Gunakan token viewer lokal yang dibuat pada bagian API/D3 runbook. Respons HTTPS
yang diharapkan: dashboard `/` = 200, `/health` = 200, mart GET anonim = 401,
mart GET viewer = 200, audit GET viewer = 403, dan flow-trigger POST viewer = 403.
Pastikan pemetaan port host efektif: Caddy 443 adalah satu-satunya ingress aplikasi
publik; API 8000, dashboard 8501, Alertmanager 9093, dan receiver 8000 tidak
dipublikasikan. Bind loopback dan interface privat/Tailscale yang disetujui bukan
ingress publik.

## Validasi runtime lokal

Pada 13 Desember 2026, Compose lokal lulus migrasi `005` dan ACL test. Smoke test
melalui HTTPS mencatat `/health` 200, anonymous GET mart 401, viewer GET lima
endpoint mart 200 (termasuk `camera-daily` pada smoke D4), viewer GET admin audit 403,
admin GET audit 200, dan viewer
trigger 403. Operator berhasil memicu `publish-ops`; flow selesai `COMPLETED` dan
jumlah `ops.pipeline_runs`/`ops.dq_report` tetap 3/19. Audit mencatat status
request tanpa query string, body, token, atau IP mentah.

Uji izin MinIO lokal mengonfirmasi Prefect dapat membaca `checkpoints/` dan `dlq/`
tetapi tidak dapat menulis/menghapusnya; `traffic-backup`/`traffic-restore` dapat
ditulis dan dibersihkan. `svc_mlflow` hanya dapat menulis pada `mlflow/artifacts/`.
Cleanup sebagai `svc_retention` menghapus 0 baris expired. Drill backup/restore
pasca-migrasi mencocokkan checksum seluruh 8 tabel; rincian tanpa secret/token ada
di `platform/evidence/f16/runtime-20261213.txt`. Validasi ini hanya untuk Compose
lokal; database bersama tidak disentuh.
