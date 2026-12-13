# 002 — Ops Tables (`pipeline_runs`, `dq_report`)

Owner: **Kayla**. Rujukan: `README.md` baris 42 (D1 sengaja tidak memuat dua tabel ini).

## Kenapa terpisah dari 001

`001_d1_marts_roles.sql` hanya membuat schema `mart`, lima tabel mart, dan empat role
layanan. `pipeline_runs` dan `dq_report` adalah metadata operasional/data quality yang
dimiliki Kayla, sehingga dipisahkan ke migrasi `002` agar:

- IIM tetap bisa menerapkan `001` tanpa menunggu detail DQ;
- perubahan kolom DQ tidak mengubah DDL mart;
- ACL bisa dibatasi: `svc_etl` tulis, `svc_api` baca, `svc_mlflow`/`svc_prefect` tidak.

## Isi

| Tabel | Grain | Keterangan |
|---|---|---|
| `ops.pipeline_runs` | `run_id` | satu baris per flow run; `inputs`/`outputs`/`params` JSONB |
| `ops.dq_report` | `run_id, dataset, rule` | long format; `__dataset__` = ringkasan |

Kolom mengikuti penulisnya:

- `traffic_platform.ops.record_run` → `pipeline_runs`
- `traffic_platform.dq.run_dataset` → `dq_report`

## Catatan waktu

Tidak ada constraint `ended_at >= started_at`. Jam dinding bisa mundur karena sinkronisasi
NTP; data audit disimpan apa adanya. Durasi dihitung sebagai
`greatest(ended_at - started_at, 0)` di sisi pembaca/laporan.

- `svc_etl`: `SELECT, INSERT, UPDATE` pada kedua tabel (untuk `publish-ops`).
- `svc_api`: `SELECT` (untuk `/health`, `/api/v1/quality`, audit).
- `svc_mlflow`, `svc_prefect`: tidak diberi akses ke schema `ops`.

Tidak ada `DELETE` untuk aplikasi. Pembersihan retensi dilakukan job maintenance dengan
role admin, bukan role layanan.

`publish-ops` sudah diuji lokal: 7 baris `pipeline_runs` dan 76 baris `dq_report`
masuk `ops.*`, upsert idempoten, flow Prefect Completed.

## Cara apply + test (lokal)

```powershell
cd D:\UNS\SMT_5\DABD\PROJECTT\Projek-DABD
docker compose up -d postgres

Get-Content .\platform\migrations\001_d1_marts_roles.sql -Raw |
  docker compose exec -T postgres psql -U traffic -d traffic -v ON_ERROR_STOP=1

Get-Content .\platform\migrations\002_ops_tables.sql -Raw |
  docker compose exec -T postgres psql -U traffic -d traffic -v ON_ERROR_STOP=1

Get-Content .\platform\migrations\test_002_acl.sql -Raw |
  docker compose exec -T postgres psql -U traffic -d traffic -v ON_ERROR_STOP=1
```

`test_002_acl.sql` berjalan dalam satu transaksi dan `ROLLBACK`, jadi tidak meninggalkan
baris uji.

## Yang masih perlu ACC

- IIM: setuju struktur/ACL dan menerapkan `002` setelah `001` di Postgres bersama.
- Tidak ada password di file ini; set `SVC_ETL_PASSWORD`/`SVC_API_PASSWORD` di luar migrasi.
