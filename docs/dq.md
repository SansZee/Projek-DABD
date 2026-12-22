# Data Quality (B6)

Implementasi: `platform/src/traffic_platform/dq.py`, flow `platform/flows/run_dq.py`.
Bukti: **F-08** (report DQ + quarantine + threshold).

## Cakupan dan status

| Dataset | Sumber | Status |
|---|---|---|
| `dim_camera` | `silver/dim_camera` | **aktif**, data nyata |
| `dim_weather` | `silver/dim_weather` | **aktif**, data nyata |
| `dim_calendar` | `silver/dim_calendar` | **aktif**, data nyata |
| `violation` | `silver/traffic.violation.v1` | tersedia di MinIO Kesan; report B6 lokal belum dijalankan ulang |
| `vehicle_seen` | `silver/traffic.vehicle_seen.v1` | tersedia di MinIO Kesan; report B6 lokal belum dijalankan ulang |
| `cross_dataset_facts` | `gold/fact_vehicle_pass` + `gold/fact_violation` | tabel tersedia setelah A6; gate integrasi belum dijalankan ulang |

Dataset yang tidak ada dilaporkan `missing`, bukan `pass`, supaya tidak ada klaim palsu.

## Aturan

### `dim_camera`

| Aturan | Severity | Isi |
|---|---|---|
| `camera_id_not_null` | error | `camera_id` wajib |
| `camera_id_unique` | error | `camera_id` unik |
| `coord_range` | error | lat -90..90, lon -180..180 |
| `active_camera_has_adm4` | error | 3 kamera aktif wajib punya `adm4` |
| `adm4_coverage` | warn | semua kamera punya `adm4` |
| `stream_slug_not_null` | warn | `stream_slug` terisi |

### `dim_weather`

| Aturan | Severity | Isi |
|---|---|---|
| `adm4_not_null` | error | `adm4` wajib |
| `local_datetime_not_null` | error | waktu lokal wajib |
| `weather_unique` | error | unik per (`adm4`, `local_datetime`) |
| `humidity_range` | error | `hu` 0..100 |
| `precip_non_negative` | error | Curah hujan terisi harus bernilai >= 0 |
| `precip_available` | warn | Curah hujan tanpa nilai dipertahankan sebagai NULL |
| `temp_range` | error | `t` -10..50 |
| `adm4_in_dim_camera` | error | `adm4` ada di `dim_camera` |

### `dim_calendar`

| Aturan | Severity | Isi |
|---|---|---|
| `date_not_null` | error | `date` wajib |
| `date_unique` | error | `date` unik |
| `holiday_type_not_null` | warn | `holiday_type` terisi |

### `violation` (aturan siap; validasi terintegrasi pending)

`event_id_not_null`, `event_id_unique`, `camera_not_null`, `event_ts_not_null`,
`rule_not_null`, `kind_not_null`, `anchor_range` (0..1), `duration_positive`,
`camera_in_dim`, `rule_in_catalog`, `event_time_window` (warn: `event_ts` dalam
[now-7d, now+5m]).

### `vehicle_seen` (aturan siap; validasi terintegrasi pending)

`event_id_not_null`, `event_id_unique`, `camera_not_null`, `first_seen_not_null`,
`conf_range` (0..1), `camera_in_dim`.

### `cross_dataset_facts` (menunggu rerun B6)

`vehicles_ge_violations`: jumlah `fact_vehicle_pass` >= `fact_violation` per
(`camera_id`, `hour_start`). A6 kini menyediakan kedua fakta dan `hour_start`;
jalankan ulang DQ untuk memastikan status pass/fail aktual.

## Keluaran

| Tabel | Isi |
|---|---|
| `silver/dq_report` | append; satu baris per aturan + satu ringkasan `__dataset__` per run |
| `silver/quarantine_<dataset>` | MERGE per natural key + `_rule`; kolom kunci, `_rule`, `_severity`, `_dataset`, `_checked_at`, `_run_id` |

Kolom penting `dq_report`: `run_id`, `checked_at`, `dataset`, `rule`, `severity`,
`total`, `failed`, `ratio`, `error_ratio`, `all_ratio`, `status`, threshold.

## Threshold dan gate

- `error_ratio` > **1%** -> `degraded`
- `error_ratio` > **5%** -> `blocked` (publish ditolak)
- Gate default hanya menghitung severity `error`; `--include-warn` ikut `warn`.
- `dq-gate` exit **2** saat blocked, sehingga pipeline publish berhenti.

## Temuan pada data nyata (30 Nov 2026)

| Dataset | Rows | Error | Warn | Catatan |
|---|---:|---:|---:|---|
| `dim_camera` | 151 | 0 | 20 | 20 kamera tanpa `adm4` (13,25%) -> `adm4_coverage` |
| `dim_weather` | 54 | 0 | 0 | 3 `adm4` aktif semuanya cocok dengan `dim_camera` |
| `dim_calendar` | 55 | 0 | 0 | key `info` sudah difilter |

Demonstrasi gate memakai data nyata yang sama:

```
dq-gate                    -> PUBLISH DIIZINKAN (exit 0)
dq-gate --include-warn     -> PUBLISH DIBLOKIR: dim_camera 13,25% > 5% (exit 2)
```

## Perintah

```bash
uv run dq-run
uv run dq-report --all-rules
uv run dq-quarantine --dataset dim_camera --head 5
uv run dq-gate
uv run dq-gate --include-warn

# lewat Prefect
docker compose exec -T -w /opt/app/platform prefect-worker prefect deployment run 'run-dq/run-dq'
docker compose exec -T -w /opt/app/platform prefect-worker prefect deployment run 'run-dq/run-dq' --param include_warn=true
```

## Uji lokal `[LOCAL]`

Replay penuh Kafka nyata ke bucket `traffic-local` (tanpa menyentuh kanonik):

- `violation`: 1.233 baris, semua aturan pass.
- `vehicle_seen`: 42.645 baris, semua aturan pass.
- `cross_dataset_facts`: 16/16 kamera-jam pass.
- `dim_camera`: 20 warning `adm4_coverage` (13,16%); bukan error.
- Gate default: **PASS**; `--include-warn`: **BLOCKED** karena warning `dim_camera`.

Bukti: `platform/evidence/local/`. Label `[LOCAL]` wajib dipertahankan sampai
dijalankan pada Silver/Gold kanonik.

## Batasan pengujian terdahulu

- Hasil `[LOCAL]` berasal dari replay Kafka ke `traffic-local`, bukan Silver/Gold kanonik.
- `dq_report` disimpan di Delta. Publikasi ke Postgres untuk `/api/v1/quality`
  diserahkan ke D (IIM) setelah mart tersedia.


## Penerapan 22 Desember 2026

Lihat [hasil per aturan](../platform/evidence/b6/dq-20261222.csv) dan [bukti batch](kayla-batch.md). Gate Prefect memakai hasil run saat ini. Jalur live menerapkan ambang nol error sebelum Gold dan sebelum mart. CLI `dq-run` hanya membuat laporan. CLI `dq-gate` memeriksa ringkasan terbaru untuk diagnosis manual.
