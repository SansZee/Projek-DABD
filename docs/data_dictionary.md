# Data Dictionary — Traffic Violation Mesh

Dibuat: 2026-12-06. Sumber: `governance/catalog.yaml`, skema Delta di MinIO, dan `schema/*.avsc`.

Legenda: `status=active` berarti dataset sudah ada; `planned` berarti belum.

## Ringkasan dataset

| Dataset | Layer | Status | Path | Grain | Refresh | Retensi | Klasifikasi | Owner |
|---|---|---|---|---|---|---:|---|---|
| `bronze_batch_registry` | bronze | active | `s3://traffic/bronze/batch/registry` | kamera (cctv_id) | harian | 90 hari | public | kayla |
| `bronze_batch_weather` | bronze | active | `s3://traffic/bronze/batch/weather` | adm4 + slot 3 jam | per jam | 90 hari | public | kayla |
| `bronze_batch_calendar` | bronze | active | `s3://traffic/bronze/batch/calendar` | tanggal | bulanan | 90 hari | public | kayla |
| `silver_dim_camera` | silver | active | `s3://traffic/silver/dim_camera` | camera_id (JGJ-<cctv_id>) | harian (mengikuti ingest registry) | 365 hari | internal | kayla |
| `silver_dim_weather` | silver | active | `s3://traffic/silver/dim_weather` | adm4 + local_datetime | per jam | 365 hari | internal | kayla |
| `silver_dim_calendar` | silver | active | `s3://traffic/silver/dim_calendar` | tanggal | bulanan | 365 hari | internal | kayla |
| `silver_dq_report` | silver | active | `s3://traffic/silver/dq_report` | run_id + dataset + rule | setiap run DQ | 365 hari | internal | kayla |
| `silver_quarantine` | silver | active | `s3://traffic/silver/quarantine_*` | natural key + aturan | setiap run DQ | 90 hari | internal | kayla |
| `ops_pipeline_runs` | ops | active | `s3://traffic/ops/pipeline_runs` | run_id | setiap flow run | 365 hari | internal | kayla |
| `ops_lineage` | ops | active | `s3://traffic/ops/lineage` | run_id | setiap flow run | 365 hari | internal | kayla |
| `bronze_stream` | bronze | planned | `s3://traffic/bronze/stream` | topic + partition + offset | streaming | 30 hari | internal | kesan |
| `silver_violation` | silver | planned | `s3://traffic/silver/traffic.violation.v1` | event_id | streaming | 90 hari | internal | kesan |
| `silver_vehicle_seen` | silver | active | `s3://traffic/silver/traffic.vehicle_seen.v1` | event_id | streaming | 90 hari | internal | kesan |
| `gold_fact_violation` | gold | active | `s3://traffic/gold/fact_violation` | event_id | per run Gold | 365 hari | internal | kesan |
| `gold_fact_vehicle_pass` | gold | active | `s3://traffic/gold/fact_vehicle_pass` | event_id | per run Gold | 365 hari | internal | kesan |
| `gold_agg_traffic_15m` | gold | active | `s3://traffic/gold/agg_traffic_15m` | camera_id + window_start | per run Gold | 365 hari | internal | kesan |
| `gold_agg_violation_hourly` | gold | active | `s3://traffic/gold/agg_violation_hourly` | camera_id + hour_start + rule + kind | per run Gold | 365 hari | internal | kesan |
| `gold_features_camera_hourly` | gold | active | `s3://traffic/gold/features_camera_hourly` | camera_id + hour_start | per run Gold | 365 hari | internal | bagus |
| `gold_prediction` | gold | planned | `s3://traffic/gold/prediction` | camera_id + hour_start + model_version | per jam | 180 hari | internal | bagus |
| `postgres_mart` | serving | active | `postgres://traffic/mart_*` | bervariasi per mart | 15 menit | 365 hari untuk mart traffic/violation/daily; 180 hari untuk mart_predictions; mart_freshness adalah state terbaru | internal | iim |

## Dataset aktif

### `bronze_batch_registry`

- Path: `s3://traffic/bronze/batch/registry`
- Format: json + manifest · Grain: kamera (cctv_id) · Owner: kayla
- Refresh: harian · Retensi: 90 hari · Klasifikasi: public
- Lisensi: data publik Pemkot Yogyakarta (ATCS)
- Aturan DQ: `cctv_id unik`, `cctv_link wajib`

| Field | Tipe | Nullable | Keterangan |
|---|---|---|---|
| `batch_id` | — | — | sha256(source\|partition\|tanggal\|payload) |
| `checksum` | — | — | sha256 payload mentah |
| `row_count` | — | — | Jumlah baris logis pada payload |
| `endpoint` | — | — | URL sumber saat snapshot diambil |
| `ingest_time` | — | — | Waktu snapshot ditulis ke Bronze (UTC) |
| `run_id` | — | — | ID flow run Prefect atau ID run DQ |

### `bronze_batch_weather`

- Path: `s3://traffic/bronze/batch/weather`
- Format: json + manifest · Grain: adm4 + slot 3 jam · Owner: kayla
- Refresh: per jam · Retensi: 90 hari · Klasifikasi: public
- Lisensi: data publik BMKG
- Aturan DQ: `adm4 wajib`, `slot 3 jam`

| Field | Tipe | Nullable | Keterangan |
|---|---|---|---|
| `batch_id` | — | — | sha256(source\|partition\|tanggal\|payload) |
| `checksum` | — | — | sha256 payload mentah |
| `row_count` | — | — | Jumlah baris logis pada payload |
| `adm4` | — | — | Kode wilayah BMKG `prov.kab.kec.kel` |
| `ingest_time` | — | — | Waktu snapshot ditulis ke Bronze (UTC) |
| `run_id` | — | — | ID flow run Prefect atau ID run DQ |

### `bronze_batch_calendar`

- Path: `s3://traffic/bronze/batch/calendar`
- Format: json + manifest · Grain: tanggal · Owner: kayla
- Refresh: bulanan · Retensi: 90 hari · Klasifikasi: public
- Lisensi: GPL-3.0 (guangrei/APIHariLibur_V2); otoritatif SKB 3 Menteri
- Aturan DQ: `tanggal valid`, `key info diabaikan`

| Field | Tipe | Nullable | Keterangan |
|---|---|---|---|
| `batch_id` | — | — | sha256(source\|partition\|tanggal\|payload) |
| `checksum` | — | — | sha256 payload mentah |
| `row_count` | — | — | Jumlah baris logis pada payload |
| `ingest_time` | — | — | Waktu snapshot ditulis ke Bronze (UTC) |
| `run_id` | — | — | ID flow run Prefect atau ID run DQ |

### `silver_dim_camera`

- Path: `s3://traffic/silver/dim_camera`
- Format: delta · Grain: camera_id (JGJ-<cctv_id>) · Owner: kayla
- Refresh: harian (mengikuti ingest registry) · Retensi: 365 hari · Klasifikasi: internal
- Lisensi: turunan data publik ATCS
- Aturan DQ: `camera_id_not_null`, `camera_id_unique`, `coord_range`, `active_camera_has_adm4`, `adm4_coverage`

| Field | Tipe | Nullable | Keterangan |
|---|---|---|---|
| `camera_id` | `string` | ya | ID kamera; batch = `JGJ-<cctv_id>`, stream = key Kafka |
| `cctv_id` | `string` | ya | ID numerik kamera pada registry ATCS |
| `cctv_title` | `string` | ya | Nama/lokasi kamera |
| `stream_url` | `string` | ya | URL stream HLS dari registry |
| `stream_slug` | `string` | ya | Slug stream (atcs/bpbd/malioboro) |
| `latitude` | `double` | ya | Koordinat lintang |
| `longitude` | `double` | ya | Koordinat bujur |
| `kecamatan_id` | `string` | ya | Kode kecamatan |
| `kecamatan_nama` | `string` | ya | Nama kecamatan |
| `kelurahan_id` | `string` | ya | Kode kelurahan (10 digit, dasar adm4) |
| `kelurahan_nama` | `string` | ya | Nama kelurahan |
| `adm4` | `string` | ya | Kode wilayah BMKG `prov.kab.kec.kel` |
| `is_ptz` | `boolean` | ya | True jika kamera PTZ (zona statis tidak valid) |
| `is_active_edge` | `boolean` | ya | True untuk tiga kamera aktif edge (JGJ-157/167/172) |
| `source_batch_id` | `string` | ya | `batch_id` snapshot Bronze asal |
| `updated_at` | `string` | ya | Waktu ingest snapshot asal (UTC ISO) |

### `silver_dim_weather`

- Path: `s3://traffic/silver/dim_weather`
- Format: delta · Grain: adm4 + local_datetime · Owner: kayla
- Refresh: per jam · Retensi: 365 hari · Klasifikasi: internal
- Lisensi: turunan data publik BMKG
- Aturan DQ: `weather_unique`, `humidity_range`, `precip_non_negative`, `temp_range`, `adm4_in_dim_camera`

| Field | Tipe | Nullable | Keterangan |
|---|---|---|---|
| `adm4` | `string` | ya | Kode wilayah BMKG `prov.kab.kec.kel` |
| `desa` | `string` | ya | Desa/kelurahan menurut BMKG |
| `kecamatan` | `string` | ya | — |
| `kotkab` | `string` | ya | Kota/kabupaten menurut BMKG |
| `provinsi` | `string` | ya | Provinsi menurut BMKG |
| `local_datetime` | `timestamp_ntz` | ya | Waktu lokal slot prakiraan (Asia/Jakarta) |
| `utc_datetime` | `timestamp_ntz` | ya | Waktu UTC slot prakiraan |
| `t` | `double` | ya | Suhu udara (C) |
| `tp` | `double` | ya | Presipitasi (mm) |
| `hu` | `double` | ya | Kelembapan relatif (%) |
| `ws` | `double` | ya | Kecepatan angin |
| `wd` | `string` | ya | Arah angin (mata angin) |
| `wd_deg` | `double` | ya | Arah angin (derajat) |
| `weather_desc` | `string` | ya | Deskripsi cuaca BMKG |
| `source_batch_id` | `string` | ya | `batch_id` snapshot Bronze asal |
| `updated_at` | `string` | ya | Waktu ingest snapshot asal (UTC ISO) |

### `silver_dim_calendar`

- Path: `s3://traffic/silver/dim_calendar`
- Format: delta · Grain: tanggal · Owner: kayla
- Refresh: bulanan · Retensi: 365 hari · Klasifikasi: internal
- Lisensi: turunan GPL-3.0 + SKB 3 Menteri
- Aturan DQ: `date_not_null`, `date_unique`, `holiday_type_not_null`

| Field | Tipe | Nullable | Keterangan |
|---|---|---|---|
| `date` | `timestamp_ntz` | ya | Tanggal kalender |
| `is_holiday` | `boolean` | ya | True untuk libur nasional/cuti bersama |
| `holiday_type` | `string` | ya | Jenis dari `description`: libur nasional / cuti bersama / perayaan |
| `summary` | `string` | ya | Nama hari libur/perayaan |
| `source_batch_id` | `string` | ya | `batch_id` snapshot Bronze asal |
| `updated_at` | `string` | ya | Waktu ingest snapshot asal (UTC ISO) |

### `silver_dq_report`

- Path: `s3://traffic/silver/dq_report`
- Format: delta · Grain: run_id + dataset + rule · Owner: kayla
- Refresh: setiap run DQ · Retensi: 365 hari · Klasifikasi: internal
- Lisensi: —

| Field | Tipe | Nullable | Keterangan |
|---|---|---|---|
| `run_id` | `string` | ya | ID flow run Prefect atau ID run DQ |
| `checked_at` | `string` | ya | Waktu pemeriksaan DQ (UTC) |
| `dataset` | `string` | ya | Nama dataset yang diperiksa |
| `rule` | `string` | ya | Nama aturan DQ (`__dataset__` = ringkasan) atau aturan yang terpicu di stream |
| `severity` | `string` | ya | `error` (menghitung gate) atau `warn` |
| `total` | `long` | ya | Jumlah baris yang diperiksa |
| `failed` | `long` | ya | Jumlah baris gagal aturan |
| `ratio` | `double` | ya | `failed / total` |
| `error_ratio` | `double` | ya | Rasio baris gagal minimal satu aturan `error` |
| `all_ratio` | `double` | ya | Rasio baris gagal aturan apa pun (termasuk `warn`) |
| `status` | `string` | ya | Status aturan/ringkasan: pass/fail/degraded/blocked |
| `threshold_degraded` | `double` | ya | Ambang degraded (default 0.01) |
| `threshold_block` | `double` | ya | Ambang blocked (default 0.05) |
| `note` | `string` | ya | Keterangan tambahan |

### `silver_quarantine`

- Path: `s3://traffic/silver/quarantine_*`
- Format: delta · Grain: natural key + aturan · Owner: kayla
- Refresh: setiap run DQ · Retensi: 90 hari · Klasifikasi: internal
- Lisensi: —

| Field | Tipe | Nullable | Keterangan |
|---|---|---|---|
| `natural_key` | — | — | Lihat manifest/payload |
| `_rule` | — | — | Lihat manifest/payload |
| `_severity` | — | — | Lihat manifest/payload |
| `_dataset` | — | — | Lihat manifest/payload |
| `_checked_at` | — | — | Lihat manifest/payload |
| `_run_id` | — | — | Lihat manifest/payload |

### `ops_pipeline_runs`

- Path: `s3://traffic/ops/pipeline_runs`
- Format: delta · Grain: run_id · Owner: kayla
- Refresh: setiap flow run · Retensi: 365 hari · Klasifikasi: internal
- Lisensi: —
- Aturan DQ: `run_id_unik`

| Field | Tipe | Nullable | Keterangan |
|---|---|---|---|
| `run_id` | `string` | ya | ID flow run Prefect atau ID run DQ |
| `flow` | `string` | ya | Nama flow Prefect |
| `status` | `string` | ya | Status aturan/ringkasan: pass/fail/degraded/blocked |
| `started_at` | `string` | ya | Waktu mulai run (UTC) |
| `ended_at` | `string` | ya | Waktu selesai run (UTC) |
| `rows_in` | `long` | ya | Jumlah baris/objek masukan |
| `rows_out` | `long` | ya | Jumlah baris/objek keluaran |
| `error` | `void` | ya | Pesan error jika run gagal |
| `git_commit` | `string` | ya | Commit git saat run |
| `inputs` | `string` | ya | JSON daftar input (dataset + batch_id/partition) |
| `outputs` | `string` | ya | JSON daftar output (dataset + rows/version) |
| `params` | `string` | ya | JSON parameter flow |

### `ops_lineage`

- Path: `s3://traffic/ops/lineage`
- Format: json · Grain: run_id · Owner: kayla
- Refresh: setiap flow run · Retensi: 365 hari · Klasifikasi: internal
- Lisensi: —

| Field | Tipe | Nullable | Keterangan |
|---|---|---|---|
| `run_id` | — | — | ID flow run Prefect atau ID run DQ |
| `inputs` | — | — | JSON daftar input (dataset + batch_id/partition) |
| `outputs` | — | — | JSON daftar output (dataset + rows/version) |
| `params` | — | — | JSON parameter flow |
| `git_commit` | — | — | Commit git saat run |

## Gold A6

| Dataset | Grain / key | Field utama | Catatan |
|---|---|---|---|
| `fact_vehicle_pass` | `event_id` | `camera_id`, `session_id`, `track_id`, `vehicle_class`, `first_seen_ts`, `event_time`, `hour_start`, lokasi kamera | Satu track per sesi; `person` dikecualikan, bicycle tetap dihitung sebagai kendaraan |
| `fact_violation` | `event_id` | `camera_id`, `zone_id`, `rule`, `kind`, `vehicle_class`, `duration_s`, `event_time`, `hour_start`, lokasi kamera | Satu indikasi per event |
| `agg_traffic_15m` | `camera_id` + `window_start` | total kendaraan dan hitungan per kelas | Grain 15 menit |
| `agg_violation_hourly` | `camera_id` + `hour_start` + `rule` + `kind` | `violation_count` | Grain per jam |
| `features_camera_hourly` | `camera_id` + `hour_start` | hitungan kendaraan/pelanggaran, rate, kamera/adm4, cuaca, hari libur, `weather_missing` | Cuaca slot terbaru ≤3 jam; replay lama tanpa forecast menghasilkan `weather_missing=true` |

## Dataset terencana

| Dataset | Layer | Owner | Path | Grain | Catatan |
|---|---|---|---|---|---|
| `bronze_stream` | bronze | kesan | `s3://traffic/bronze/stream` | topic + partition + offset | path final masih dibahas; saat ini kode A4 menulis ke s3a://traffic/bronze |
| `silver_violation` | silver | kesan | `s3://traffic/silver/traffic.violation.v1` | event_id | — |
| `silver_vehicle_seen` | silver | kesan | `s3://traffic/silver/traffic.vehicle_seen.v1` | event_id | — |
| `gold_prediction` | gold | bagus | `s3://traffic/gold/prediction` | camera_id + hour_start + model_version | — |
| `postgres_mart` | serving | iim | `postgres://traffic/mart_*` | bervariasi per mart | — |

## Skema stream (Avro)

### `vehicle_seen.avsc`

Satu kendaraan unik per sesi kamera. Dipakai untuk menghitung jumlah kendaraan.

Record: `id.dabd.traffic.VehicleSeen`

| Field | Tipe | Keterangan |
|---|---|---|
| `schema_version` | `int` | Versi skema Avro |
| `event_id` | `string` | ID unik event; violation = `camera/track/kind/started_ts` |
| `session_id` | `long` | epoch ms saat worker edge mulai (unik antar restart) |
| `camera_id` | `string` | ID kamera; batch = `JGJ-<cctv_id>`, stream = key Kafka |
| `track_id` | `int` | ID track ByteTrack (unik per sesi kamera) |
| `vehicle_class` | `string` | Kelas kendaraan COCO (car/motorcycle/truck/bus/person) |
| `first_seen_ts` | `long` | Kemunculan pertama track (epoch ms) |
| `last_seen_ts` | `long` | Kemunculan terakhir track (epoch ms) |
| `frames` | `int` | Jumlah frame track terlihat |
| `conf_max` | `double` | Confidence maksimum deteksi |
| `anchor_x` | `double` | Titik tumpu X (0-1) |
| `anchor_y` | `double` | Titik tumpu Y (0-1) |
| `model_version` | `string` | Nama file model YOLO |

### `violation.avsc`

Satu indikasi pelanggaran dari edge. event_ts dan started_ts dalam epoch milidetik.

Record: `id.dabd.traffic.Violation`

| Field | Tipe | Keterangan |
|---|---|---|
| `schema_version` | `int` | Versi skema Avro |
| `event_id` | `string` | ID unik event; violation = `camera/track/kind/started_ts` |
| `session_id` | `long` | epoch ms saat worker edge mulai (unik antar restart) |
| `camera_id` | `string` | ID kamera; batch = `JGJ-<cctv_id>`, stream = key Kafka |
| `zone_id` | `string` | Zona yang memicu aturan |
| `rule` | `string` | Nama aturan DQ (`__dataset__` = ringkasan) atau aturan yang terpicu di stream |
| `kind` | `string` | `stopped` atau `parked` |
| `vehicle_class` | `string` | Kelas kendaraan COCO (car/motorcycle/truck/bus/person) |
| `track_id` | `int` | ID track ByteTrack (unik per sesi kamera) |
| `event_ts` | `long` | Waktu event (epoch ms) |
| `started_ts` | `long` | Awal episode berhenti (epoch ms) |
| `duration_s` | `double` | Durasi episode (detik) |
| `inside_ratio` | `double` | Fraksi bbox di dalam poligon |
| `flow_ratio` | `double` | Fraksi frame dengan arus di sekitar |
| `anchor_x` | `double` | Titik tumpu X (0-1) |
| `anchor_y` | `double` | Titik tumpu Y (0-1) |
| `label` | `string` | Selalu `indikasi` |

## Catatan

- Dataset `planned` belum punya data; jangan diklaim sebagai bukti.
- Skema Delta dibaca langsung dari MinIO saat dokumen dibuat; jika tabel belum ada, daftar field diambil dari `catalog.yaml`.
- Perubahan skema harus disertai kenaikan `schema_version` pada Avro dan pembaruan katalog.
- `dq_report` memakai format long: satu baris per aturan + satu baris `__dataset__`.
