# Testing dan Coverage (F-18)

Diperbarui: 1 Desember 2026.

## Perintah

```bash
cd platform
uv run pytest -q
uv run pytest --cov=traffic_platform --cov-report=term-missing
```

## Hasil

```
60 passed in 4.81s
TOTAL  1724 stmts  893 miss  48%
```

Target rencana: **coverage ≥ 40%** — terpenuhi (48%).

| Modul | Cover | Catatan |
|---|---:|---|
| `config.py` | 97% | pembacaan env |
| `governance.py` | 82% | validasi katalog + fake S3 |
| `backup.py` | 74% | roundtrip backup/restore dengan fake S3 |
| `dictionary.py` | 68% | render kamus + Avro |
| `ops.py` | 65% | `record_run`, schema eksplisit, CLI runs/lineage |
| `publish_ops.py` | 62% | mapping Delta→Postgres, upsert, dry-run |
| `pg_backup.py` | 33% | perbandingan checksum; drill butuh Docker |
| `local_mirror.py` | 36% | dedup, event_time, fact lokal; consume Kafka diuji manual |
| `kafka_probe.py` | 59% | ringkasan sampel Avro |
| `sources.py` | 51% | parsing sumber (fetch nyata tidak di-unit-test) |
| `dimensions.py` | 47% | transform + filter manifest |
| `storage.py` | 71% | opsi Delta/MinIO |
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

**Tidak diuji otomatis (integration/manual):**

- Koneksi Kafka nyata (`check-env`), MinIO nyata (`bronze-ls`, `dim-ls`),
  Prefect server/worker (`prefect deployment run`).
- Fetch ATCS/BMKG/kalender via jaringan.
- Spark Bronze/Silver (milik Kesan, butuh Kafka + image Spark).

Integration manual tetap punya bukti di `docs/evidence.md` (B1–B8), termasuk
`publish-ops` ke Postgres lokal (7 run + 76 baris DQ).

## Reproduksi bukti

```powershell
cd platform
uv run pytest --cov=traffic_platform --cov-report=term-missing 2>&1 |
  Out-File -Encoding utf8 ..\platform\evidence\f18\coverage.txt
```

Simpan juga output `uv run pytest -q` di file yang sama atau terpisah.
