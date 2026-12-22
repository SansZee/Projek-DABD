# Data Dictionary — Traffic Violation Mesh

Dibuat: 2026-12-22. Sumber: `governance/catalog.yaml`, skema Delta di MinIO, dan `schema/*.avsc`.

Status aktif mengacu pada bukti tim. Tabel yang tersedia dapat berbeda per laptop. Kolom tanpa tipe berasal dari katalog.

## Ringkasan dataset

| Dataset | Layer | Status | Path | Grain | Refresh | Retensi | Klasifikasi | Owner |
|---|---|---|---|---|---|---:|---|---|
| `bronze_batch_registry` | bronze | active | `s3://traffic/bronze/batch/registry` | kamera (cctv_id) | batch-hourly setiap jam menit 23 WIB | 90 hari | public | kayla |
| `bronze_batch_weather` | bronze | active | `s3://traffic/bronze/batch/weather` | adm4 + slot 3 jam | batch-hourly setiap jam menit 23 WIB | 90 hari | public | kayla |
| `bronze_batch_calendar` | bronze | active | `s3://traffic/bronze/batch/calendar` | tanggal | batch-hourly setiap jam menit 23 WIB | 90 hari | public | kayla |
| `silver_dim_camera` | silver | active | `s3://traffic/silver/dim_camera` | camera_id (JGJ-<cctv_id>) | batch-hourly setiap jam menit 23 WIB | 365 hari | internal | kayla |
| `silver_dim_weather` | silver | active | `s3://traffic/silver/dim_weather` | adm4 + local_datetime | batch-hourly setiap jam menit 23 WIB | 365 hari | internal | kayla |
| `silver_dim_calendar` | silver | active | `s3://traffic/silver/dim_calendar` | tanggal | batch-hourly setiap jam menit 23 WIB | 365 hari | internal | kayla |
| `silver_dq_report` | silver | active | `s3://traffic/silver/dq_report` | run_id + dataset + rule | setiap run DQ | 365 hari | internal | kayla |
| `silver_quarantine` | silver | active | `s3://traffic/silver/quarantine_*` | natural key + aturan | setiap run DQ | 90 hari | internal | kayla |
| `ops_pipeline_runs` | ops | active | `s3://traffic/ops/pipeline_runs` | run_id | setiap flow run | 365 hari | internal | kayla |
| `ops_api_audit` | ops | active | `postgres://traffic/ops.api_audit` | satu request API per request_id | setiap request API | 365 hari | internal | iim |
| `ops_lineage` | ops | active | `s3://traffic/ops/lineage` | run_id | setiap flow run | 365 hari | internal | kayla |
| `bronze_stream` | bronze | active | `s3://traffic/bronze` | topic + partition + offset | streaming | 30 hari | internal | kesan |
| `silver_violation` | silver | active | `s3://traffic/silver/traffic.violation.v1` | event_id | streaming | 90 hari | internal | kesan |
| `silver_vehicle_seen` | silver | active | `s3://traffic/silver/traffic.vehicle_seen.v1` | event_id | streaming | 90 hari | internal | kesan |
| `gold_fact_violation` | gold | active | `s3://traffic/gold/fact_violation` | event_id | setiap refresh Spark Gold | 365 hari | internal | kesan |
| `gold_fact_vehicle_pass` | gold | active | `s3://traffic/gold/fact_vehicle_pass` | event_id | setiap refresh Spark Gold | 365 hari | internal | kesan |
| `gold_agg_traffic_15m` | gold | active | `s3://traffic/gold/agg_traffic_15m` | camera_id + window_start | setiap refresh Spark Gold | 365 hari | internal | kesan |
| `gold_agg_violation_hourly` | gold | active | `s3://traffic/gold/agg_violation_hourly` | camera_id + hour_start + rule + kind | setiap refresh Spark Gold | 365 hari | internal | kesan |
| `gold_features_camera_hourly` | gold | active | `s3://traffic/gold/features_camera_hourly` | camera_id + hour_start | setiap refresh Spark Gold | 365 hari | internal | bagus |
| `gold_ml_features_camera_hourly` | gold | active | `s3://traffic/gold/ml_features_camera_hourly` | camera_id + hour_start | per jam pada menit 02 | 365 hari | internal | bagus |
| `gold_prediction` | gold | active | `s3://traffic/gold/prediction` | camera_id + hour_start + model_version | per jam | 180 hari | internal | bagus |
| `postgres_mart` | serving | active | `postgres://traffic/mart.mart_*` | bervariasi per mart | per publish mart, prediksi dari batch inference | 365 hari untuk mart traffic/violation/daily; 180 hari untuk mart_predictions; mart_freshness adalah state terbaru | internal | iim |
| `ops_alerts` | ops | active | `postgres://traffic/ops.alerts` | fingerprint + status + starts_at | setiap notifikasi | 365 hari | internal | iim |

## Dataset aktif

### `bronze_batch_registry`

- Path: `s3://traffic/bronze/batch/registry`
- Format: json + manifest · Grain: kamera (cctv_id) · Owner: kayla
- Refresh: batch-hourly setiap jam menit 23 WIB · Retensi: 90 hari · Klasifikasi: public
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
- Refresh: batch-hourly setiap jam menit 23 WIB · Retensi: 90 hari · Klasifikasi: public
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
- Refresh: batch-hourly setiap jam menit 23 WIB · Retensi: 90 hari · Klasifikasi: public
- Lisensi: GPL-3.0 untuk kode APIHariLibur_V2, izin distribusi data perlu dikonfirmasi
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
- Refresh: batch-hourly setiap jam menit 23 WIB · Retensi: 365 hari · Klasifikasi: internal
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
- Refresh: batch-hourly setiap jam menit 23 WIB · Retensi: 365 hari · Klasifikasi: internal
- Lisensi: turunan data publik BMKG
- Aturan DQ: `weather_unique`, `humidity_range`, `precip_non_negative`, `precip_available`, `temp_range`, `adm4_in_dim_camera`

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
| `tp` | `double` | ya | Presipitasi (mm), NULL bila BMKG tidak menyediakan |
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
- Refresh: batch-hourly setiap jam menit 23 WIB · Retensi: 365 hari · Klasifikasi: internal
- Lisensi: mengikuti izin data kalender sumber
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
| `error` | `string` | ya | Pesan error jika run gagal |
| `git_commit` | `string` | ya | Commit git saat run |
| `inputs` | `string` | ya | JSON daftar input (dataset + batch_id/partition) |
| `outputs` | `string` | ya | JSON daftar output (dataset + rows/version) |
| `params` | `string` | ya | JSON parameter flow |

### `ops_api_audit`

- Path: `postgres://traffic/ops.api_audit`
- Format: postgres · Grain: satu request API per request_id · Owner: iim
- Refresh: setiap request API · Retensi: 365 hari · Klasifikasi: internal
- Lisensi: —
- Aturan DQ: `request_id_unik`, `actor_role_valid`, `status_code_http`

| Field | Tipe | Nullable | Keterangan |
|---|---|---|---|
| `audit_id` | — | — | Lihat manifest/payload |
| `ts` | — | — | Lihat manifest/payload |
| `actor` | — | — | Lihat manifest/payload |
| `actor_role` | — | — | Lihat manifest/payload |
| `method` | — | — | Lihat manifest/payload |
| `path` | — | — | Lihat manifest/payload |
| `status_code` | — | — | Lihat manifest/payload |
| `request_id` | — | — | Lihat manifest/payload |
| `detail` | — | — | Lihat manifest/payload |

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

### `bronze_stream`

- Path: `s3://traffic/bronze`
- Format: delta · Grain: topic + partition + offset · Owner: kesan
- Refresh: streaming · Retensi: 30 hari · Klasifikasi: internal
- Lisensi: —
- Catatan: Delta di root bronze. Jangan VACUUM selama snapshot batch masih berbagi prefix.

| Field | Tipe | Nullable | Keterangan |
|---|---|---|---|
| `kafka_key` | — | — | Lihat manifest/payload |
| `value` | — | — | Lihat manifest/payload |
| `topic` | — | — | Lihat manifest/payload |
| `partition` | — | — | Partisi logis (mis. `adm4=...`) |
| `offset` | — | — | Posisi pesan dalam partisi Kafka |
| `kafka_ts` | — | — | Lihat manifest/payload |
| `ingest_ts` | — | — | Waktu penulisan ke Bronze |

### `silver_violation`

- Path: `s3://traffic/silver/traffic.violation.v1`
- Format: delta · Grain: event_id · Owner: kesan
- Refresh: streaming · Retensi: 90 hari · Klasifikasi: internal
- Lisensi: —

| Field | Tipe | Nullable | Keterangan |
|---|---|---|---|
| `schema_version` | — | — | Versi skema Avro |
| `event_id` | — | — | ID unik event; violation = `camera/track/kind/started_ts` |
| `session_id` | — | — | epoch ms saat worker edge mulai (unik antar restart) |
| `camera_id` | — | — | ID kamera; batch = `JGJ-<cctv_id>`, stream = key Kafka |
| `zone_id` | — | — | Zona yang memicu aturan |
| `rule` | — | — | Nama aturan DQ (`__dataset__` = ringkasan) atau aturan yang terpicu di stream |
| `kind` | — | — | `stopped` atau `parked` |
| `vehicle_class` | — | — | Kelas kendaraan COCO (car/motorcycle/truck/bus/person) |
| `track_id` | — | — | ID track ByteTrack (unik per sesi kamera) |
| `event_ts` | — | — | Waktu event (epoch ms) |
| `started_ts` | — | — | Awal episode berhenti (epoch ms) |
| `duration_s` | — | — | Durasi episode (detik) |
| `inside_ratio` | — | — | Fraksi bbox di dalam poligon |
| `flow_ratio` | — | — | Fraksi frame dengan arus di sekitar |
| `anchor_x` | — | — | Titik tumpu X (0-1) |
| `anchor_y` | — | — | Titik tumpu Y (0-1) |
| `label` | — | — | Selalu `indikasi` |
| `topic` | — | — | Lihat manifest/payload |
| `partition` | — | — | Partisi logis (mis. `adm4=...`) |
| `offset` | — | — | Posisi pesan dalam partisi Kafka |
| `kafka_ts` | — | — | Lihat manifest/payload |
| `ingest_ts` | — | — | Waktu penulisan ke Bronze |
| `event_time` | — | — | Timestamp event pada kamera |

### `silver_vehicle_seen`

- Path: `s3://traffic/silver/traffic.vehicle_seen.v1`
- Format: delta · Grain: event_id · Owner: kesan
- Refresh: streaming · Retensi: 90 hari · Klasifikasi: internal
- Lisensi: —

| Field | Tipe | Nullable | Keterangan |
|---|---|---|---|
| `schema_version` | — | — | Versi skema Avro |
| `event_id` | — | — | ID unik event; violation = `camera/track/kind/started_ts` |
| `session_id` | — | — | epoch ms saat worker edge mulai (unik antar restart) |
| `camera_id` | — | — | ID kamera; batch = `JGJ-<cctv_id>`, stream = key Kafka |
| `track_id` | — | — | ID track ByteTrack (unik per sesi kamera) |
| `vehicle_class` | — | — | Kelas kendaraan COCO (car/motorcycle/truck/bus/person) |
| `first_seen_ts` | — | — | Kemunculan pertama track (epoch ms) |
| `last_seen_ts` | — | — | Kemunculan terakhir track (epoch ms) |
| `frames` | — | — | Jumlah frame track terlihat |
| `conf_max` | — | — | Confidence maksimum deteksi |
| `anchor_x` | — | — | Titik tumpu X (0-1) |
| `anchor_y` | — | — | Titik tumpu Y (0-1) |
| `model_version` | — | — | Model deteksi pada event atau versi model prediksi pada Gold |
| `topic` | — | — | Lihat manifest/payload |
| `partition` | — | — | Partisi logis (mis. `adm4=...`) |
| `offset` | — | — | Posisi pesan dalam partisi Kafka |
| `kafka_ts` | — | — | Lihat manifest/payload |
| `ingest_ts` | — | — | Waktu penulisan ke Bronze |
| `event_time` | — | — | Timestamp event pada kamera |

### `gold_fact_violation`

- Path: `s3://traffic/gold/fact_violation`
- Format: delta · Grain: event_id · Owner: kesan
- Refresh: setiap refresh Spark Gold · Retensi: 365 hari · Klasifikasi: internal
- Lisensi: —

| Field | Tipe | Nullable | Keterangan |
|---|---|---|---|
| `schema_version` | — | — | Versi skema Avro |
| `event_id` | — | — | ID unik event; violation = `camera/track/kind/started_ts` |
| `session_id` | — | — | epoch ms saat worker edge mulai (unik antar restart) |
| `camera_id` | — | — | ID kamera; batch = `JGJ-<cctv_id>`, stream = key Kafka |
| `zone_id` | — | — | Zona yang memicu aturan |
| `rule` | — | — | Nama aturan DQ (`__dataset__` = ringkasan) atau aturan yang terpicu di stream |
| `kind` | — | — | `stopped` atau `parked` |
| `vehicle_class` | — | — | Kelas kendaraan COCO (car/motorcycle/truck/bus/person) |
| `track_id` | — | — | ID track ByteTrack (unik per sesi kamera) |
| `event_ts` | — | — | Waktu event (epoch ms) |
| `started_ts` | — | — | Awal episode berhenti (epoch ms) |
| `duration_s` | — | — | Durasi episode (detik) |
| `inside_ratio` | — | — | Fraksi bbox di dalam poligon |
| `flow_ratio` | — | — | Fraksi frame dengan arus di sekitar |
| `anchor_x` | — | — | Titik tumpu X (0-1) |
| `anchor_y` | — | — | Titik tumpu Y (0-1) |
| `label` | — | — | Selalu `indikasi` |
| `topic` | — | — | Lihat manifest/payload |
| `partition` | — | — | Partisi logis (mis. `adm4=...`) |
| `offset` | — | — | Posisi pesan dalam partisi Kafka |
| `kafka_ts` | — | — | Lihat manifest/payload |
| `ingest_ts` | — | — | Waktu penulisan ke Bronze |
| `event_time` | — | — | Timestamp event pada kamera |
| `cctv_title` | — | — | Nama/lokasi kamera |
| `camera_adm4` | — | — | Lihat manifest/payload |
| `latitude` | — | — | Koordinat lintang |
| `longitude` | — | — | Koordinat bujur |
| `kecamatan_nama` | — | — | Nama kecamatan |
| `event_date` | — | — | Lihat manifest/payload |
| `hour_start` | — | — | Awal jam observasi atau target prediksi |

### `gold_fact_vehicle_pass`

- Path: `s3://traffic/gold/fact_vehicle_pass`
- Format: delta · Grain: event_id · Owner: kesan
- Refresh: setiap refresh Spark Gold · Retensi: 365 hari · Klasifikasi: internal
- Lisensi: —

| Field | Tipe | Nullable | Keterangan |
|---|---|---|---|
| `schema_version` | — | — | Versi skema Avro |
| `event_id` | — | — | ID unik event; violation = `camera/track/kind/started_ts` |
| `session_id` | — | — | epoch ms saat worker edge mulai (unik antar restart) |
| `camera_id` | — | — | ID kamera; batch = `JGJ-<cctv_id>`, stream = key Kafka |
| `track_id` | — | — | ID track ByteTrack (unik per sesi kamera) |
| `vehicle_class` | — | — | Kelas kendaraan COCO (car/motorcycle/truck/bus/person) |
| `first_seen_ts` | — | — | Kemunculan pertama track (epoch ms) |
| `last_seen_ts` | — | — | Kemunculan terakhir track (epoch ms) |
| `frames` | — | — | Jumlah frame track terlihat |
| `conf_max` | — | — | Confidence maksimum deteksi |
| `anchor_x` | — | — | Titik tumpu X (0-1) |
| `anchor_y` | — | — | Titik tumpu Y (0-1) |
| `model_version` | — | — | Model deteksi pada event atau versi model prediksi pada Gold |
| `topic` | — | — | Lihat manifest/payload |
| `partition` | — | — | Partisi logis (mis. `adm4=...`) |
| `offset` | — | — | Posisi pesan dalam partisi Kafka |
| `kafka_ts` | — | — | Lihat manifest/payload |
| `ingest_ts` | — | — | Waktu penulisan ke Bronze |
| `event_time` | — | — | Timestamp event pada kamera |
| `cctv_title` | — | — | Nama/lokasi kamera |
| `camera_adm4` | — | — | Lihat manifest/payload |
| `latitude` | — | — | Koordinat lintang |
| `longitude` | — | — | Koordinat bujur |
| `kecamatan_nama` | — | — | Nama kecamatan |
| `event_date` | — | — | Lihat manifest/payload |
| `hour_start` | — | — | Awal jam observasi atau target prediksi |

### `gold_agg_traffic_15m`

- Path: `s3://traffic/gold/agg_traffic_15m`
- Format: delta · Grain: camera_id + window_start · Owner: kesan
- Refresh: setiap refresh Spark Gold · Retensi: 365 hari · Klasifikasi: internal
- Lisensi: —

| Field | Tipe | Nullable | Keterangan |
|---|---|---|---|
| `camera_id` | — | — | ID kamera; batch = `JGJ-<cctv_id>`, stream = key Kafka |
| `cctv_title` | — | — | Nama/lokasi kamera |
| `camera_adm4` | — | — | Lihat manifest/payload |
| `latitude` | — | — | Koordinat lintang |
| `longitude` | — | — | Koordinat bujur |
| `kecamatan_nama` | — | — | Nama kecamatan |
| `window_start` | — | — | Lihat manifest/payload |
| `window_end` | — | — | Lihat manifest/payload |
| `vehicle_count` | — | — | Jumlah event kendaraan unik |
| `car_count` | — | — | Lihat manifest/payload |
| `motorcycle_count` | — | — | Lihat manifest/payload |
| `bicycle_count` | — | — | Lihat manifest/payload |
| `bus_count` | — | — | Lihat manifest/payload |
| `truck_count` | — | — | Lihat manifest/payload |

### `gold_agg_violation_hourly`

- Path: `s3://traffic/gold/agg_violation_hourly`
- Format: delta · Grain: camera_id + hour_start + rule + kind · Owner: kesan
- Refresh: setiap refresh Spark Gold · Retensi: 365 hari · Klasifikasi: internal
- Lisensi: —

| Field | Tipe | Nullable | Keterangan |
|---|---|---|---|
| `camera_id` | — | — | ID kamera; batch = `JGJ-<cctv_id>`, stream = key Kafka |
| `hour_start` | — | — | Awal jam observasi atau target prediksi |
| `rule` | — | — | Nama aturan DQ (`__dataset__` = ringkasan) atau aturan yang terpicu di stream |
| `kind` | — | — | `stopped` atau `parked` |
| `violation_count` | — | — | Jumlah indikasi pelanggaran |

### `gold_features_camera_hourly`

- Path: `s3://traffic/gold/features_camera_hourly`
- Format: delta · Grain: camera_id + hour_start · Owner: bagus
- Refresh: setiap refresh Spark Gold · Retensi: 365 hari · Klasifikasi: internal
- Lisensi: —

| Field | Tipe | Nullable | Keterangan |
|---|---|---|---|
| `camera_id` | — | — | ID kamera; batch = `JGJ-<cctv_id>`, stream = key Kafka |
| `cctv_title` | — | — | Nama/lokasi kamera |
| `camera_adm4` | — | — | Lihat manifest/payload |
| `latitude` | — | — | Koordinat lintang |
| `longitude` | — | — | Koordinat bujur |
| `kecamatan_nama` | — | — | Nama kecamatan |
| `vehicle_count` | — | — | Jumlah event kendaraan unik |
| `car_count` | — | — | Lihat manifest/payload |
| `motorcycle_count` | — | — | Lihat manifest/payload |
| `bicycle_count` | — | — | Lihat manifest/payload |
| `bus_count` | — | — | Lihat manifest/payload |
| `truck_count` | — | — | Lihat manifest/payload |
| `hour_start` | — | — | Awal jam observasi atau target prediksi |
| `violation_count` | — | — | Jumlah indikasi pelanggaran |
| `temperature_c` | — | — | Lihat manifest/payload |
| `precipitation_mm` | — | — | Lihat manifest/payload |
| `humidity_pct` | — | — | Lihat manifest/payload |
| `wind_speed` | — | — | Lihat manifest/payload |
| `weather_desc` | — | — | Deskripsi cuaca BMKG |
| `is_holiday` | — | — | True untuk libur nasional/cuti bersama |
| `weather_missing` | — | — | True bila tidak ada prakiraan dalam jendela tiga jam |

### `gold_ml_features_camera_hourly`

- Path: `s3://traffic/gold/ml_features_camera_hourly`
- Format: delta · Grain: camera_id + hour_start · Owner: bagus
- Refresh: per jam pada menit 02 · Retensi: 365 hari · Klasifikasi: internal
- Lisensi: —
- Catatan: Bukti 21 Des memakai Delta lokal platform/runs/delta. Lokasi S3 adalah target deployment ML.

| Field | Tipe | Nullable | Keterangan |
|---|---|---|---|
| `camera_id` | — | — | ID kamera; batch = `JGJ-<cctv_id>`, stream = key Kafka |
| `hour_start` | — | — | Awal jam observasi atau target prediksi |
| `vehicle_count` | — | — | Jumlah event kendaraan unik |
| `violation_count` | — | — | Jumlah indikasi pelanggaran |
| `hour_of_day` | — | — | Lihat manifest/payload |
| `day_of_week` | — | — | Lihat manifest/payload |
| `is_weekend` | — | — | Lihat manifest/payload |
| `is_holiday` | — | — | True untuk libur nasional/cuti bersama |
| `weather_temp_c` | — | — | Lihat manifest/payload |
| `weather_precip_mm` | — | — | Lihat manifest/payload |
| `weather_humidity_pct` | — | — | Lihat manifest/payload |
| `weather_wind_ms` | — | — | Lihat manifest/payload |
| `lag_1h_vehicle_count` | — | — | Lihat manifest/payload |
| `lag_3h_vehicle_count` | — | — | Lihat manifest/payload |
| `lag_24h_vehicle_count` | — | — | Lihat manifest/payload |
| `rolling_mean_3h_vehicle_count` | — | — | Lihat manifest/payload |
| `prev_hour_violation_rate` | — | — | Lihat manifest/payload |
| `target_next_hour_vehicle_count` | — | — | Lihat manifest/payload |
| `feature_updated_at` | — | — | Lihat manifest/payload |

### `gold_prediction`

- Path: `s3://traffic/gold/prediction`
- Format: delta · Grain: camera_id + hour_start + model_version · Owner: bagus
- Refresh: per jam · Retensi: 180 hari · Klasifikasi: internal
- Lisensi: —
- Catatan: Bukti 21 Des memakai Delta lokal platform/runs/delta. Lokasi S3 adalah target deployment ML.

| Field | Tipe | Nullable | Keterangan |
|---|---|---|---|
| `camera_id` | — | — | ID kamera; batch = `JGJ-<cctv_id>`, stream = key Kafka |
| `hour_start` | — | — | Awal jam observasi atau target prediksi |
| `input_record_id` | — | — | Kunci kamera dan waktu untuk menghubungkan prediksi ke fitur |
| `model_version` | — | — | Model deteksi pada event atau versi model prediksi pada Gold |
| `predicted_at` | — | — | Lihat manifest/payload |
| `predicted_count` | — | — | Perkiraan jumlah kendaraan satu jam ke depan |
| `status` | — | — | Status aturan/ringkasan: pass/fail/degraded/blocked |
| `reason` | — | — | Lihat manifest/payload |

### `postgres_mart`

- Path: `postgres://traffic/mart.mart_*`
- Format: postgres · Grain: bervariasi per mart · Owner: iim
- Refresh: per publish mart, prediksi dari batch inference · Retensi: 365 hari untuk mart traffic/violation/daily; 180 hari untuk mart_predictions; mart_freshness adalah state terbaru · Klasifikasi: internal
- Lisensi: —

| Field | Tipe | Nullable | Keterangan |
|---|---|---|---|
| `mart_traffic_hourly` | — | — | Lihat manifest/payload |
| `mart_violation_hourly` | — | — | Lihat manifest/payload |
| `mart_camera_daily` | — | — | Lihat manifest/payload |
| `mart_predictions` | — | — | Lihat manifest/payload |
| `mart_freshness` | — | — | Lihat manifest/payload |

### `ops_alerts`

- Path: `postgres://traffic/ops.alerts`
- Format: postgres · Grain: fingerprint + status + starts_at · Owner: iim
- Refresh: setiap notifikasi · Retensi: 365 hari · Klasifikasi: internal
- Lisensi: —

| Field | Tipe | Nullable | Keterangan |
|---|---|---|---|
| `event_id` | — | — | ID unik event; violation = `camera/track/kind/started_ts` |
| `fingerprint` | — | — | Lihat manifest/payload |
| `alertname` | — | — | Lihat manifest/payload |
| `status` | — | — | Status aturan/ringkasan: pass/fail/degraded/blocked |
| `severity` | — | — | `error` (menghitung gate) atau `warn` |
| `starts_at` | — | — | Lihat manifest/payload |
| `ends_at` | — | — | Lihat manifest/payload |
| `received_at` | — | — | Lihat manifest/payload |
| `labels` | — | — | Lihat manifest/payload |
| `annotations` | — | — | Lihat manifest/payload |

## Dataset terencana

| Dataset | Layer | Owner | Path | Grain | Catatan |
|---|---|---|---|---|---|
| — | — | — | — | — | Tidak ada dataset terencana |

## Gold A6

| Dataset | Grain / key | Field utama | Catatan |
|---|---|---|---|
| `fact_vehicle_pass` | `event_id` | `camera_id`, `session_id`, `track_id`, `vehicle_class`, `first_seen_ts`, `event_time`, `hour_start`, lokasi kamera | Satu track per sesi; `person` dikecualikan, bicycle tetap dihitung sebagai kendaraan |
| `fact_violation` | `event_id` | `camera_id`, `zone_id`, `rule`, `kind`, `vehicle_class`, `duration_s`, `event_time`, `hour_start`, lokasi kamera | Satu indikasi per event |
| `agg_traffic_15m` | `camera_id` + `window_start` | total kendaraan dan hitungan per kelas | Grain 15 menit |
| `agg_violation_hourly` | `camera_id` + `hour_start` + `rule` + `kind` | `violation_count` | Grain per jam |
| `features_camera_hourly` | `camera_id` + `hour_start` | hitungan kendaraan/pelanggaran, rate, kamera/adm4, cuaca, hari libur, `weather_missing` | Cuaca slot terbaru ≤3 jam; replay lama tanpa forecast menghasilkan `weather_missing=true` |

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
| `model_version` | `string` | Model deteksi pada event atau versi model prediksi pada Gold |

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
