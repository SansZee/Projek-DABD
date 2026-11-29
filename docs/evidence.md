# Evidence Index

Indeks bukti per requirement (F-01..F-20). Satu baris per tugas yang selesai.
Format: requirement, tugas, bukti, lokasi, cara mengulang.

| Req | Tugas | Bukti | Lokasi | Cara mengulang |
|---|---|---|---|---|
| F-02 | B1 — verifikasi 3 sumber batch + lisensi | contoh respons nyata ATCS (151 kamera), BMKG (`adm4` 34.71.01.1001), kalender (28 entri 2026) + catatan lisensi dan batasan | `docs/batch-sources.md`, `platform/evidence/b1/` | jalankan perintah di §6 `docs/batch-sources.md`, bandingkan jumlah record |
| §9 | B2 — Prefect server+worker + flow hello retry | run `vague-beetle` Completed; task `flaky_step` 3 percobaan (2 retry) terlihat di log | `platform/evidence/b2/worker-log.txt`, `platform/flows/hello.py`, `platform/prefect.yaml` | `docker compose exec -T -w /opt/app/platform prefect-worker prefect deployment run 'hello-traffic/hello'` |
| F-02 | B3 — ingest 3 sumber ke Bronze + manifest | run 17:31 `ingested` 5 snapshot (registry 151, weather 3×18, calendar 56); run 17:33 semua `skipped_existing` dengan batch_id sama; objek tetap 10 | `platform/evidence/b3/`, `platform/flows/ingest_batch.py`, `platform/src/traffic_platform/{sources,bronze}.py` | `docker compose exec -T -w /opt/app/platform prefect-worker prefect deployment run 'ingest-batch/ingest-batch'`, lalu `uv run bronze-ls --objects` |

## Cara menambah entri

1. Selesaikan satu ID tugas (mis. B3).
2. Simpan artefaknya di `platform/evidence/<b1|b3|...>/` atau `docs/`.
3. Tambahkan satu baris ke tabel di atas.
4. Tulis cara mengulang yang bisa dijalankan orang lain tanpa bertanya.
| B3 | ingest 3 sumber ke Bronze | manifest + checksum | `platform/evidence/b3/` | ... |
