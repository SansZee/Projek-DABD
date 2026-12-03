# Penanda `[LOCAL]`

Dokumen ini menjelaskan konvensi untuk membedakan **hasil lokal** (laptop pengembangan)
dari **output kanonik** (laptop data / platform bersama).

## Aturan

1. Setiap artefak yang dibuat dari salinan/replay lokal diberi awalan **`[LOCAL]`** di
   `docs/evidence.md`, judul dokumen, dan nama file bila memungkinkan (`*-local.*`).
2. Laporan boleh memakai artefak lokal, tetapi harus menyebut statusnya. Jangan menulis
   seolah-olah itu output A4/A5/A6/A7 kanonik.
3. Sebelum penilaian/demo, ganti artefak `[LOCAL]` dengan hasil dari laptop data, atau
   pertahankan labelnya secara eksplisit.
4. Data sintetis tetap dilarang. `[LOCAL]` hanya untuk **data nyata** yang diproses di
   mesin berbeda.

## Artefak lokal saat ini

| Artefak | Status | Cara mengganti dengan kanonik |
|---|---|---|
| `[LOCAL]` B8 `pg_dump` + restore Postgres (`platform/evidence/b8/postgres-*.json/.dump`) | drill di Postgres lokal; `mart.*` kosong karena A7 belum jalan lokal | jalankan `uv run pg-backup` di laptop data setelah A7 + akses `5432`; ganti baris evidence |
| B8 MinIO backup/restore | **kanonik** (MinIO lokal Kayla, data nyata) | tetap; tambahkan backup Postgres kanonik |
| `[LOCAL]` B6 stream DQ (`platform/evidence/local/`) | **selesai lokal**: 1.233 violation + 42.645 vehicle, stream & cross 16/16 pass, gate default PASS | jalankan `dq-run` di platform setelah Silver stream kanonik tersedia |
| `[LOCAL]` B7 lineage stream/Gold (`lineage/local-*.json`) | **selesai lokal**: run `local-20261202T053548Z-e31262` dengan input/output + marker `[LOCAL]` | hubungkan `run_id` A4/A5/A6/A7 kanonik |

## Cek sebelum submit

- [ ] Cari `[LOCAL]` di `docs/` dan `platform/evidence/`.
- [ ] Pastikan setiap `[LOCAL]` punya penjelasan kenapa belum kanonik.
- [ ] Ganti yang sudah bisa dijalankan di laptop data.
- [ ] Jangan hapus label hanya agar terlihat selesai.
