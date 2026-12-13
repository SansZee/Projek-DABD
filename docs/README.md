# Dokumentasi

Indeks dokumen proyek. Mulai dari sini kalau bingung harus buka yang mana.

| Dokumen | Isi |
|---|---|
| [`rancangan-pipeline/pipeline-end-to-end.md`](rancangan-pipeline/pipeline-end-to-end.md) | rencana pipeline lengkap |
| [`rancangan-pipeline/pembagian-tugas.md`](rancangan-pipeline/pembagian-tugas.md) | pembagian tugas A–D |
| [`batch-sources.md`](batch-sources.md) | B1 — verifikasi 3 sumber batch + lisensi |
| [`dq.md`](dq.md) | B6 — aturan DQ, threshold, gate, temuan |
| [`backup.md`](backup.md) | B8 — backup + restore MinIO dan prosedur restore |
| [`data_dictionary.md`](data_dictionary.md) | B9 — kamus data semua dataset + skema Avro |
| [`testing.md`](testing.md) | F-18 — hasil test + coverage |
| [`runbook.md`](runbook.md) | operasional: start/stop, urutan flow, DQ, restore |
| [`access-control.md`](access-control.md) | D3/F-16 — access matrix, JWT, audit, dan service accounts MinIO |
| [`adr/ADR-02-storage.md`](adr/ADR-02-storage.md) | keputusan storage/format/partisi/retensi |
| [`adr/ADR-05-recovery.md`](adr/ADR-05-recovery.md) | keputusan backup/recovery, RPO/RTO |
| [`evidence.md`](evidence.md) | indeks bukti per tugas (B1–B9) |
| [`coverage.md`](coverage.md) | peta F-01..F-20 → bukti dan status jujur |
| [`pending.md`](pending.md) | daftar yang menunggu Kesan/IIM |
| [`local-only.md`](local-only.md) | konvensi `[LOCAL]` untuk hasil di laptop pengembangan |
| [`d1-decisions.md`](d1-decisions.md) | usulan jawaban keputusan D1 (menunggu ACC) |
| [`untuk-laptop-data.md`](untuk-laptop-data.md) | catatan mesin platform (dari Kesan) |

## Aturan singkat

- Data sintetis tidak dipakai sebagai bukti.
- Dataset `planned` di katalog bukan bukti; jangan diklaim selesai.
- Setiap tugas selesai menambah satu baris di `evidence.md` + artefak yang bisa diulang.
