# Testing dan Coverage (F-18)

Diperbarui: 13 Desember 2026.

## Perintah

```bash
cd platform
uv run pytest -q
uv run pytest --cov=traffic_platform --cov-report=term-missing
```

## Hasil

```
133 passed in 9.63s
TOTAL  3335 stmts  1211 miss  64%
```

Target rencana: **coverage ≥ 40%** — terpenuhi (64%). Suite ini mencakup tes
JWT/RBAC, audit fail-closed, trigger Prefect allowlist, ACL migration `005`,
policy MinIO, endpoint `camera-daily`, kalkulasi dashboard D4, dan receiver
Alertmanager D6. Output terbaru: `platform/evidence/f18/coverage-20261213-d6.txt`.

UI Streamlit diuji terpisah di container dashboard dengan fixture HTTP lokal
(bukan data produksi dan tidak menulis ke mart):

```powershell
# Jalankan dari root repository
docker compose --profile serving up -d --build dashboard
docker compose exec -T dashboard python -m unittest dashboard.ui_check -v
```

AppTest memeriksa panel ML berisi data, grafik, filter kamera, dan empty state.
Hasil C9 serta batasan data fixture dicatat di
`platform/evidence/c9/runtime-20261213.txt`; tes UI ini tidak termasuk angka
133 test pada suite platform.

| Modul | Cover | Catatan |
|---|---:|---|
| `alert_receiver.py` | 89% | autentikasi webhook, validasi payload, filter data timeline, dan kegagalan DB |
| `api.py` | 87% | auth routes, API audit, OpenAPI, endpoint camera-daily; koneksi Prefect/DB diuji terpisah |
| `dashboard_data.py` | 89% | fetch API bearer, KPI, filter, freshness/DQ, prediksi-vs-aktual |
| `auth.py` | 90% | validasi claim JWT dan role |
| `dev_token.py` | 54% | claim/TTL/secret; CLI guard |
| `config.py` | 100% | pembacaan env |
| `governance.py` | 82% | validasi katalog + fake S3 |
| `backup.py` | 74% | roundtrip backup/restore dengan fake S3 |
| `dictionary.py` | 69% | render kamus + Avro |
| `ops.py` | 65% | `record_run`, schema eksplisit, CLI runs/lineage |
| `publish_ops.py` | 62% | mapping Delta→Postgres, upsert, dry-run |
| `pg_backup.py` | 33% | perbandingan checksum; drill butuh Docker |
| `local_mirror.py` | 36% | dedup, event_time, fact lokal; consume Kafka diuji manual |
| `kafka_probe.py` | 59% | ringkasan sampel Avro |
| `sources.py` | 51% | parsing sumber (fetch nyata tidak di-unit-test) |
| `dimensions.py` | 47% | transform + filter manifest |
| `storage.py` | 90% | opsi Delta/MinIO |
| `retention.py` | 40% | parser target cleanup dan guard target lokal |
| `bronze.py` | 41% | `batch_id`, layout, hitung objek |
| `dq.py` | 33% | aturan & threshold; eksekusi butuh Delta |
| `checks.py` | 25% | pengecekan jaringan diuji manual |
| `delta_smoke.py` | 0% | diuji manual lewat CLI |

## Yang diuji vs tidak

**Diuji otomatis (tanpa jaringan):**

- `batch_id`, layout key Bronze, checksum, idempotensi manifest (unit).
- Transform registry/BMKG/kalender memakai data B1 asli.
- `MERGE`/fingerprint diuji manual lewat CLI (`dim-build`, `dim-ls`).
- Aturan DQ, klasifikasi threshold, gate.
- Backup/restore roundtrip + deteksi mismatch memakai fake S3.
- Katalog governance dan render data dictionary.
- Mapping `publish_ops`, upsert idempoten (fake cursor), dan dry-run.
- Perbandingan checksum `pg_backup` (match/mismatch).
- `[LOCAL]` dedup event, konversi `event_time`, dan pembentukan fact lokal.
- Skema eksplisit `ops/pipeline_runs` (`error` bertipe string).
- API `camera-daily` termasuk filter, rentang tanggal, dan JWT; kalkulasi dashboard
  untuk WIB, rate berbobot, jam nol pelanggaran, prediksi terbaru, dan freshness/DQ.

**Tidak diuji otomatis (integration/manual):**

- Koneksi Kafka nyata (`check-env`), MinIO nyata (`bronze-ls`, `dim-ls`),
  Prefect server/worker (`prefect deployment run`).
- Fetch ATCS/BMKG/kalender via jaringan.
- Spark Bronze/Silver (milik Kesan, butuh Kafka + image Spark).

Migration dan ACL D1/D3 diuji pada PostgreSQL disposable; tidak diterapkan ke
database shared. Caddy, MinIO service accounts, API audit, trigger Prefect, dan
dashboard telah diuji pada Compose lokal. Dashboard container healthy, Caddy
melayani halaman `200`, dan endpoint `camera-daily` memberi `401` tanpa token serta
`200` dengan viewer token sementara. Data Gold/prediksi aktual belum tersedia untuk
walkthrough interaktif; database shared tidak disentuh.

## Reproduksi bukti

```powershell
cd platform
uv run pytest --cov=traffic_platform --cov-report=term-missing 2>&1 |
  Out-File -Encoding utf8 .\evidence\f18\coverage-latest.txt
```

Simpan juga output `uv run pytest -q` di file yang sama atau terpisah.
