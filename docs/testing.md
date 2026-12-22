# Testing dan Coverage (F-18)

## Pengujian 22 Desember 2026

[Hasil terbaru](../platform/evidence/f18/coverage-20261222-kayla.txt) mencatat 150 tes lulus, 55 peringatan, coverage 65% pada paket `traffic_platform`. [Tes B3–B8](../platform/tests/test_kayla_pipeline.py) mencakup kegagalan ingest, rerun, validasi checksum, aturan BMKG, gate, perubahan versi Delta dan restore terisolasi. Uji integrasi Prefect, MinIO dan PostgreSQL lokal dirangkum di [jalur B](kayla-batch.md).

## Arsip 21 Desember 2026

## Perintah

```bash
cd platform
uv run pytest -q
uv run pytest --cov=traffic_platform --cov-report=term-missing
```

## Hasil

```
134 passed, 55 warnings in 18.85s
TOTAL  3336 stmts  1196 miss  64%
```

Target rencana: **coverage ≥ 40%** — terpenuhi (64%). Suite ini mencakup tes
JWT/RBAC, audit fail-closed, trigger Prefect allowlist, ACL migration `005`,
policy MinIO, endpoint `camera-daily`, kalkulasi dashboard D4, receiver
Alertmanager D6, serta pipeline ML (`features`, `ml_tracking`, `ml_train`,
`ml_inference`, `ml_benchmark`). Output terbaru:
`platform/evidence/f18/coverage-20261221.txt`.

UI Streamlit diuji terpisah di container dashboard dengan fixture HTTP lokal
(bukan data produksi dan tidak menulis ke mart):

```powershell
# Jalankan dari root repository (pakai image lokal tanpa build ulang)
docker run --rm -v "${PWD}\platform\dashboard:/app/dashboard:ro" --entrypoint python traffic-dashboard:local -m unittest /app/dashboard/ui_check.py
```

Hasil terbaru (21 Des 2026): **`Ran 2 tests in 1.586s - OK`** (tanpa warning
deprecation setelah mengganti `use_container_width=True` menjadi
`width="stretch"`). AppTest memeriksa panel ML berisi data, grafik Altair (3),
filter kamera, dan empty state. Tes UI ini tidak termasuk angka 134 test pada
suite platform.

| Modul | Cover | Catatan |
|---|---:|---|
| `alert_receiver.py` | 89% | autentikasi webhook, validasi payload, filter data timeline, dan kegagalan DB |
| `api.py` | 87% | auth routes, API audit, OpenAPI, endpoint camera-daily; koneksi Prefect/DB diuji terpisah |
| `dashboard_data.py` | 89% | fetch API bearer, KPI, filter, freshness/DQ, prediksi-vs-aktual |
| `auth.py` | 90% | validasi claim JWT dan role |
| `dev_token.py` | 54% | claim/TTL/secret; CLI guard |
| `config.py` | 100% | pembacaan env |
| `ml_benchmark.py` | 94% | benchmark latency & metrik baseline vs kandidat |
| `ml_tracking.py` | 93% | helper tracking MLflow |
| `ml_train.py` | 85% | split time-based, baseline seasonal naive, HistGradientBoosting |
| `ml_inference.py` | 78% | validasi input, fallback/rejected, upsert prediksi |
| `features.py` | 76% | lag, rolling mean, weather/calendar join, target t+1h |
| `structured_logging.py` | 81% | formatter JSON dengan `run_id` |
| `governance.py` | 82% | validasi katalog + fake S3 |
| `backup.py` | 74% | roundtrip backup/restore dengan fake S3 |
| `dictionary.py` | 69% | render kamus + Avro |
| `ops.py` | 67% | `record_run`, schema eksplisit, CLI runs/lineage |
| `publish_ops.py` | 62% | mapping Delta→Postgres, upsert, dry-run |
| `stream_lag_metrics.py` | 60% | perhitungan lag checkpoint Spark/Kafka |
| `pipeline_metrics.py` | 59% | exporter metrik pipeline_runs & DQ |
| `kafka_probe.py` | 59% | ringkasan sampel Avro |
| `sources.py` | 51% | parsing sumber (fetch nyata tidak di-unit-test) |
| `dimensions.py` | 47% | transform + filter manifest |
| `storage.py` | 90% | opsi Delta/MinIO |
| `retention.py` | 40% | parser target cleanup dan guard target lokal |
| `bronze.py` | 41% | `batch_id`, layout, hitung objek |
| `dq.py` | 39% | aturan & threshold; eksekusi nyata diuji di `traffic-prefect-worker` |
| `pg_backup.py` | 33% | perbandingan checksum; drill butuh Docker |
| `local_mirror.py` | 36% | dedup, event_time, fact lokal; consume Kafka diuji manual |
| `checks.py` | 25% | pengecekan jaringan diuji manual |
| `delta_smoke.py` | 0% | diuji manual lewat CLI |

## Yang diuji vs tidak

**Diuji otomatis (tanpa jaringan):**

- `batch_id`, layout key Bronze, checksum, idempotensi manifest (unit).
- Transform registry/BMKG/kalender memakai data B1 asli.
- Aturan DQ, klasifikasi threshold, gate.
- Backup/restore roundtrip + deteksi mismatch memakai fake S3.
- Katalog governance dan render data dictionary.
- Mapping `publish_ops`, upsert idempoten (fake cursor), dan dry-run.
- Perbandingan checksum `pg_backup` (match/mismatch).
- `[LOCAL]` dedup event, konversi `event_time`, dan pembentukan fact lokal.
- Skema eksplisit `ops/pipeline_runs` (`error` bertipe string).
- API `camera-daily` termasuk filter, rentang tanggal, dan JWT; kalkulasi dashboard
  untuk WIB, rate berbobot, jam nol pelanggaran, prediksi terbaru, dan freshness/DQ.
- Pipeline ML (`features`, `ml_tracking`, `ml_train`, `ml_inference`, `ml_benchmark`).
- Alert receiver D6 dan observability metrics.

**Diuji end-to-end (live runtime, 21 Desember 2026):**

- Alur live Kafka Kesan (`100.102.224.96:9092`) → Bronze → Silver → Gold →
  Postgres mart lokal IIM (`100.88.120.107:5432`).
- Publish 15 baris prediksi nyata Bagus ke `mart.mart_predictions` via role
  least-privilege `svc_ml_publish` (diuji allow/deny ACL via TCP).
- DQ live 6/6 dataset pass (`dq-20261221T062338634693`) & `publish-ops`
  (`ops.pipeline_runs` 4, `ops.dq_report` 101).
- Seluruh endpoint API (`/health`, `/traffic`, `/violations`, `/camera-daily`,
  `/predictions`, `/quality`) HTTP 200 & dashboard Streamlit `https://localhost/`
  tampil penuh dengan data nyata. Detail: `platform/evidence/live-e2e-20261221.txt`.

## Reproduksi bukti

```powershell
cd platform
$env:PYTHONPATH = "src"
.\.venv\Scripts\python.exe -m pytest --cov=traffic_platform --cov-report=term-missing -q 2>&1 |
  Out-File -Encoding utf8 .\evidence\f18\coverage-20261221.txt
```
