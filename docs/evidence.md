# Evidence Index

Indeks bukti per requirement (F-01..F-20). Satu baris per tugas yang selesai.
Format: requirement, tugas, bukti, lokasi, cara mengulang.

Lihat juga: [peta F-01..F-20](coverage.md) · [data dictionary](data_dictionary.md) · [pending](pending.md).

| Req | Tugas | Bukti | Lokasi | Cara mengulang |
|---|---|---|---|---|
| F-02 | B1 — verifikasi 3 sumber batch + lisensi | contoh respons nyata ATCS (151 kamera), BMKG (`adm4` 34.71.01.1001), kalender (28 entri 2026) + catatan lisensi dan batasan | `docs/batch-sources.md`, `platform/evidence/b1/` | jalankan perintah di §6 `docs/batch-sources.md`, bandingkan jumlah record |
| §9 | B2 — Prefect server+worker + flow hello retry | run `vague-beetle` Completed; task `flaky_step` 3 percobaan (2 retry) terlihat di log<br />![B2](image/evidence/1795973120573.png) | `platform/evidence/b2/worker-log.txt`, `platform/flows/hello.py`, `platform/prefect.yaml` | `docker compose exec -T -w /opt/app/platform prefect-worker prefect deployment run 'hello-traffic/hello'` |
| F-02 | B3 — ingest 3 sumber ke Bronze + manifest | 5 manifest (registry 151, weather 3×18, calendar 56) + rerun `skipped_existing`, objek tetap 10<br />![B3](image/evidence/1796017815047.png) | `platform/evidence/b3/`, `platform/flows/ingest_batch.py`, `platform/src/traffic_platform/{sources,bronze}.py` | `docker compose exec -T -w /opt/app/platform prefect-worker prefect deployment run 'ingest-batch/ingest-batch'`, lalu `uv run bronze-ls --objects` |
| F-03 | B4 — dimensi Silver MERGE SCD-1 | `dim_camera` 151, `dim_weather` 54, `dim_calendar` 55; run kedua `merged`, jumlah baris tetap, `version` naik<br />![B4](image/evidence/1796017866447.png) | `platform/evidence/b4/`, `platform/flows/build_dimensions.py`, `platform/src/traffic_platform/dimensions.py` | `docker compose exec -T -w /opt/app/platform prefect-worker prefect deployment run 'build-dimensions/build-dimensions'`, lalu `uv run dim-ls` |
| F-03 | B5 — backfill `--start/--end` | rentang 2026-11-01..2026-12-31 dijalankan 2×; row count tetap 151/54/55 dan `sha256` ketiga tabel identik, `version` Delta naik<br />![B5](image/evidence/1796017955178.png) | `platform/evidence/b5/`, `platform/flows/backfill_dimensions.py` | `uv run dim-backfill --start 2026-11-01 --end 2026-12-31`, lalu `uv run dim-ls --fingerprint` |
| F-06 | A6 — Gold facts, agregat, dan fitur kamera-jam | 501 vehicle facts, 7 violation facts, 3 traffic windows, 1 violation-hour, 1 feature-hour; dua MERGE berulang mempertahankan jumlah baris; invariant agregat=fakta lulus | `platform/spark/build_gold.py`, `scripts/run_gold.sh`, `s3a://traffic/gold/*` | `scripts/import_dimensions.sh`, lalu `scripts/run_gold.sh --dry-run` dan `scripts/run_gold.sh` |
| F-08 | B6 — DQ report + quarantine + gate | `dim_camera` 151 (0 error, 20 warning `adm4_coverage` = 13,25%), `dim_weather` 54, `dim_calendar` 55; gate default PASS, `--include-warn` BLOCKED exit 2; quarantine 20 baris | `platform/evidence/b6/`, `platform/src/traffic_platform/dq.py`, `platform/flows/run_dq.py`, `docs/dq.md` | `uv run dq-run`, `uv run dq-report --all-rules`, `uv run dq-gate --include-warn` |
| F-09 | B7 — catalog + lineage + pipeline_runs | `catalog.yaml` 20 dataset (10 active, 10 planned) valid dan 10 active ada di MinIO; 5 run tercatat (`ingest_batch`, `build_dimensions` ×2, `run_dq`, `backup_minio`); lineage memuat `batch_id` Bronze → tabel Silver + `version` + `git_commit` | `governance/catalog.yaml`, `lineage/*.json`, `platform/src/traffic_platform/{ops,governance}.py` | `uv run catalog-check --storage`, `uv run ops-runs`, `uv run lineage-show --run-id <id>` |
| F-17 | B8 — backup + restore drill MinIO | run `c6a66ed6` (`backup_minio`): 128 objek / 806.263 byte, manifest sha256 per objek; restore ke `traffic-restore` `verified=true`, `mismatch=0` dalam 2,273 detik. Postgres pending A7/D1 | `platform/evidence/b8/`, `docs/backup.md`, `platform/src/traffic_platform/backup.py`, `platform/flows/backup_minio.py` | `uv run backup-minio`, lalu `uv run restore-minio --manifest <manifest> --target traffic-restore`; atau `prefect deployment run 'backup-minio/backup-minio'` |
| F-20 | B9 — data dictionary + evidence index + peta F | `data_dictionary.md` memuat 20 dataset katalog + 2 skema Avro (field & tipe dari Delta/MinIO); `coverage.md` memetakan F-01..F-20; evidence index berisi B1–B9 | `docs/data_dictionary.md`, `docs/coverage.md`, `docs/evidence.md`, `docs/README.md` | `uv run data-dictionary`, `uv run catalog-check --storage` |
| F-18 | F-18 — laporan pytest + coverage | 49 test pass; coverage **49%** (target ≥40%); modul utama 41–97% | `docs/testing.md`, `platform/evidence/f18/` | `cd platform; uv run pytest --cov=traffic_platform --cov-report=term-missing` |
| F-20 | ADR-02 + ADR-05 + runbook | ADR-02 (Delta/MinIO, layout, partisi, retensi 30/90/365); ADR-05 (backup MinIO, RPO/RTO, batasan Postgres/Kafka); runbook start/stop/flow/DQ/restore | `docs/adr/ADR-02-storage.md`, `docs/adr/ADR-05-recovery.md`, `docs/runbook.md` | baca dan ikuti langkah restore di `docs/runbook.md` §7 |

## Cara menambah entri

1. Selesaikan satu ID tugas (mis. B8).
2. Simpan artefaknya di `platform/evidence/<b1|b3|...>/` atau `docs/`.
3. Tambahkan satu baris ke tabel di atas (jangan menambah baris pemisah baru).
4. Tulis cara mengulang yang bisa dijalankan orang lain tanpa bertanya.
