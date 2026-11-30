# Testing dan Coverage (F-18)

Diperbarui: 30 November 2026.

## Perintah

```bash
cd platform
uv run pytest -q
uv run pytest --cov=traffic_platform --cov-report=term-missing
```

## Hasil

```
49 passed in 2.82s
TOTAL  1336 stmts  675 miss  49%
```

Target rencana: **coverage ≥ 40%** — terpenuhi (49%).

| Modul | Cover | Catatan |
|---|---:|---|
| `config.py` | 97% | pembacaan env |
| `governance.py` | 82% | validasi katalog + fake S3 |
| `backup.py` | 74% | roundtrip backup/restore dengan fake S3 |
| `dictionary.py` | 68% | render kamus + Avro |
| `ops.py` | 64% | `record_run`, CLI runs/lineage |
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

**Tidak diuji otomatis (integration/manual):**

- Koneksi Kafka nyata (`check-env`), MinIO nyata (`bronze-ls`, `dim-ls`),
  Prefect server/worker (`prefect deployment run`).
- Fetch ATCS/BMKG/kalender via jaringan.
- Spark Bronze/Silver (milik Kesan, butuh Kafka + image Spark).

Integration manual tetap punya bukti di `docs/evidence.md` (B1–B8).

## Reproduksi bukti

```powershell
cd platform
uv run pytest --cov=traffic_platform --cov-report=term-missing 2>&1 |
  Out-File -Encoding utf8 ..\platform\evidence\f18\coverage.txt
```

Simpan juga output `uv run pytest -q` di file yang sama atau terpisah.
