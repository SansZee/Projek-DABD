# Kontrak Serving ML & Spesifikasi Panel Dashboard (C8)

Dokumen serah-terima dari **Bagus (C — ML Engineer)** ke **IIM (D — Serving, Ops & Security)**
untuk integrasi **D1** (`mart.mart_predictions`), **D2** (`GET /api/v1/predictions`), dan **D4** (panel ML Streamlit).

Rujukan: `pipeline-end-to-end.md` §10–§12, `pembagian-tugas.md` §4 (kontrak C8),
`platform/migrations/001_d1_marts_roles.sql`, dan `docs/d1-decisions.md` (`D1-4`, `D1-5`, `D1-6`).

---

## 1. Sumber Data & Keselarasan DDL PostgreSQL (`mart.mart_predictions`)

Sumber lengkap di MinIO: `s3://traffic/gold/prediction` (Delta Lake; menyimpan semua baris
termasuk `status = ok | fallback | rejected` dan `reason` untuk audit F-12).

Publish ke Postgres memakai role **`svc_etl`** (`D1-5`) ke tabel `mart.mart_predictions`
yang sudah didefinisikan pada `platform/migrations/001_d1_marts_roles.sql`:

```sql
CREATE TABLE IF NOT EXISTS mart.mart_predictions (
    camera_id       TEXT NOT NULL CHECK (btrim(camera_id) <> ''),
    hour_start      TIMESTAMPTZ NOT NULL,
    model_version   TEXT NOT NULL CHECK (btrim(model_version) <> ''),
    predicted_count NUMERIC(18, 6) NOT NULL CHECK (predicted_count >= 0),
    predicted_at    TIMESTAMPTZ NOT NULL,
    CONSTRAINT mart_predictions_pkey
        PRIMARY KEY (camera_id, hour_start, model_version)
);
```

Catatan penting:
- `hour_start` adalah **jam target yang diprediksi** (`feature_hour_start + 1 jam`, zona `Asia/Jakarta`).
- Baris `rejected` (`predicted_count = NULL`) tetap diaudit di Delta `s3://traffic/gold/prediction`,
  dan **tidak** dimasukkan ke `mart.mart_predictions` karena `predicted_count` bernilai `NOT NULL CHECK (>= 0)`.
- `svc_api` hanya memiliki `SELECT` pada schema `mart`; `svc_mlflow` memiliki schema khusus `mlflow` di DB `traffic`.

---

## 2. Kontrak Endpoint API (`GET /api/v1/predictions`)

- **Query parameters:**
  - `camera_id` (opsional, string, mis. `JGJ-157`; jika kosong kembalikan semua kamera aktif)
  - `from` (opsional, ISO-8601 datetime/date; tanggal invalid → HTTP `400`)
  - `to` (opsional, ISO-8601 datetime/date; tanggal invalid → HTTP `400`)
- **Auth:** JWT (`viewer`, `operator`, `admin` diperbolehkan `GET`; tanpa token → `401`).
- **Contoh respons `200 OK`:**

```json
{
  "items": [
    {
      "camera_id": "JGJ-157",
      "hour_start": "2026-12-06T08:00:00+07:00",
      "model_version": "baseline-seasonal-naive",
      "predicted_count": 42.0,
      "predicted_at": "2026-12-06T07:05:12+07:00",
      "is_fallback": true
    }
  ],
  "count": 1
}
```

*(Flag `is_fallback` di API/dashboard diturunkan langsung dari `model_version == 'baseline-seasonal-naive'` tanpa perlu mengubah DDL `001`.)*

---

## 3. Spesifikasi Panel ML di Dashboard Streamlit (D4 / F-13)

Panel ML menampilkan 4 elemen utama sesuai filter `camera_id` dan rentang tanggal yang dipilih:

| Elemen Panel | Sumber Kolom | Keterangan Tampilan |
|---|---|---|
| **1. KPI Prediksi Jam Depan** | `mart.mart_predictions.predicted_count` (baris `hour_start` terbaru) | Angka bulat kendaraan/jam + badge mode (`ML` vs `Fallback < 14 hari` jika `model_version = 'baseline-seasonal-naive'`) |
| **2. Grafik Prediksi vs Aktual** | Join `mart.mart_predictions` (`hour_start`, `predicted_count`) dengan `mart.mart_traffic_hourly` (`hour_start`, `vehicle_count`) | Line chart dua seri (`Actual` vs `Predicted`) per jam |
| **3. Versi & Status Model Aktif** | `mart.mart_predictions.model_version` | Tampilkan versi model (`traffic-forecast/vX` atau `baseline-seasonal-naive`) |
| **4. Freshness Prediksi** | `max(mart.mart_predictions.predicted_at)` | Timestamp update terakhir `batch_inference` |

Query SQL pembanding (prediksi vs aktual):

```sql
SELECT
    p.camera_id,
    p.hour_start,
    p.predicted_count,
    t.vehicle_count AS actual_count,
    p.model_version,
    (p.model_version = 'baseline-seasonal-naive') AS is_fallback,
    p.predicted_at
FROM mart.mart_predictions p
LEFT JOIN mart.mart_traffic_hourly t
    ON t.camera_id = p.camera_id
   AND t.hour_start = p.hour_start
WHERE p.camera_id = :camera_id
  AND p.hour_start BETWEEN :from_ts AND :to_ts
ORDER BY p.hour_start ASC;
```
