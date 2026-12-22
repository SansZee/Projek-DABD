# Sumber Batch (B1)

Verifikasi 3 sumber batch untuk dimensi dan fitur. Semua contoh respons nyata
disimpan di `platform/evidence/b1/` dan diambil dari layanan publik.

- Diverifikasi: **29 November 2026, 23:56–23:59 WIB** dari laptop Kayla.
- Cek ulang `adm4` ketiga kamera aktif: **30 November 2026**.
- Prasyarat B1: tidak ada. Bukti untuk **F-02**.

## Pembaruan 22 Desember 2026

Flow `batch-hourly` memeriksa ketiga sumber setiap jam pada menit ke-23 WIB. Snapshot identik pada hari yang sama dipakai ulang. Tabel berikut menjelaskan frekuensi sumber yang direncanakan pada B1. Pada respons BMKG terbaru, 60 slot tidak memuat `tp`. Simpan NULL dan catat warning, jangan menyimpulkan curah hujan nol.

Akses publik dan lisensi kode kalender belum membuktikan izin distribusi ulang data atau rekaman. Catat atribusi Pemkot Yogyakarta, BMKG dan sumber kalender. Konfirmasi ketentuan masing-masing penyedia sebelum membagikan dataset atau cuplikan CCTV. Gunakan agregat tanpa identitas pada demonstrasi.

## 1. Ringkasan

| Sumber | Endpoint | Format | Grain | Refresh | Lisensi | Status |
|---|---|---|---|---|---|---|
| Registry kamera ATCS | `GET https://cctv.jogjakota.go.id/home/getdata` + header `X-Requested-With: XMLHttpRequest` | JSON array | kamera (`cctv_id`) | harian | publik pemerintah, atribusi | terverifikasi |
| Cuaca BMKG | `GET https://api.bmkg.go.id/publik/prakiraan-cuaca?adm4=<adm4>` | JSON | slot 3 jam per `adm4` | per jam | publik, atribusi BMKG | terverifikasi |
| Kalender libur | `https://raw.githubusercontent.com/guangrei/APIHariLibur_V2/main/calendar.json` | JSON per tanggal | tanggal | bulanan | GPL-3.0 | terverifikasi |

## 2. Registry kamera ATCS

**Bukti:** `platform/evidence/b1/atcs_getdata.json` (146.901 byte, 151 record).

Struktur: JSON array; satu record = satu kamera. Field yang dipakai:

| Field | Contoh | Kegunaan |
|---|---|---|
| `cctv_id` | `157` | natural key; cocok dengan `camera_id` edge (`JGJ-157`) |
| `cctv_title` | `Simpang Jogokariyan V. Selatan` | nama lokasi |
| `cctv_link` | `.../atcs/ATCS_jogokaryan.stream/playlist.m3u8` | slug stream |
| `cctv_latitude`, `cctv_longitude` | `-7.79...`, `110.39...` | koordinat |
| `kecamatan_id`, `kecamatan_nama` | `347112`, `MERGANGSAN` | wilayah |
| `kelurahan_id`, `kelurahan_nama` | `3471121003`, `BRONTOKUSUMAN` | dasar `adm4` BMKG |

Hasil hitung:

| Metrik | Nilai |
|---|---:|
| Total kamera | 151 |
| PTZ (`cctv_title` mengandung "PTZ") | 35 |
| Non-PTZ | 116 |
| `cctv_status` | semua `0` |
| `cctv_category` | 89/3/21/13/3/6/10/3/3 untuk nilai 1,2,3,9,12,33,34,35,195 |

Kamera aktif dan pemetaannya:

| camera_id | cctv_id | Lokasi | kelurahan_id | adm4 BMKG |
|---|---|---|---|---|
| JGJ-157 | 157 | Simpang Jogokariyan V. Selatan (Mergangsan) | 3471121003 | 34.71.12.1003 |
| JGJ-167 | 167 | Simpang Gambiran 2 – Jl. Veteran (Umbulharjo) | 3471131005 | 34.71.13.1005 |
| JGJ-172 | 172 | Simpang Pasar Gading 1 Timur (Mantrijeron) | 3471081003 | 34.71.08.1003 |

Batasan:

- `cctv_status` bernilai `0` untuk **semua** kamera, jadi nilainya belum bisa
  dipakai sebagai penanda aktif/mati sampai maknanya dikonfirmasi.
- Filter PTZ memakai heuristik judul ("PTZ"), bukan field eksplisit.
- Jumlah kamera berubah dari waktu ke waktu: laporan edge 9 November mencatat 153,
  pengambilan 29 November menghasilkan 151. Karena itu `dim_camera` harus di-refresh,
  bukan diasumsikan statis.
- Endpoint menolak request tanpa `X-Requested-With: XMLHttpRequest` dan membalas
  `"No direct script access allowed"`. Header ini wajib ada di flow ingest.
- Lisensi tidak dinyatakan eksplisit di endpoint. Diperlakukan sebagai data publik
  pemerintah dengan atribusi ke Pemerintah Kota Yogyakarta.

## 3. Cuaca BMKG

**Bukti:** `platform/evidence/b1/bmkg_34.71.01.1001.json` (28.150 byte).
File ini memakai `adm4=34.71.01.1001` (Kricak, Tegalrejo) sebagai contoh verifikasi
API. Ketiga `adm4` kamera aktif sudah diuji terpisah dan mengembalikan lokasi yang cocok.

Struktur respons:

```
lokasi            -> adm1..adm4, desa, kecamatan, kotkab, provinsi, lat, lon, timezone
data[0].cuaca     -> array 3 hari; tiap hari berisi array slot
slot              -> datetime, local_datetime, t, tp, hu, ws, wd, weather_desc, ...
```

Temuan:

| Hal | Nilai |
|---|---|
| Grain | **3 jam** per slot |
| Cakupan | 3 hari ke depan |
| Jumlah slot | 17–19, tergantung jam pengambilan (hari berjalan tinggal sebagian) |
| Timezone | `Asia/Jakarta` (respons memuat `local_datetime` dan `utc_datetime`) |
| Field fitur | `t` (suhu), `tp` (presipitasi mm), `hu` (kelembapan), `ws` (angin), `weather_desc` |

Batasan:

- Rencana pipeline menyebut refresh "per jam", tetapi **grain datanya 3 jam**. Untuk
  `features_camera_hourly` (C2) perlu keputusan forward-fill atau interpolasi; jangan
  mengklaim data per jam kalau sumbernya 3 jam.
- Jumlah slot tidak tetap, jadi ingest harus idempoten per (`adm4`, `local_datetime`),
  bukan berdasarkan jumlah baris.
- `adm4` diturunkan dari `kelurahan_id` ATCS: `3471121003` → `34.71.12.1003`.
  Untuk kamera di luar Kota Yogyakarta, pola ini perlu dicek ulang.
- Lisensi/syarat penggunaan tidak dicantumkan di respons; diperlakukan sebagai data
  publik dengan atribusi BMKG.

## 4. Kalender libur nasional

**Bukti:** `platform/evidence/b1/calendar_raw.json` (21.092 byte).

Sumber dipilih setelah membandingkan dua kandidat:

| Sumber | Entri 2026 | Cuti bersama | Catatan |
|---|---:|---|---|
| `date.nager.at/api/v3/PublicHolidays/2026/ID` | 8 | tidak ada | tidak lengkap untuk Indonesia |
| `guangrei/APIHariLibur_V2` (`calendar.json`) | 28 | ada | dipakai |

Struktur: objek dengan key tanggal `YYYY-MM-DD`, nilai:

```json
{"description": ["Hari libur nasional"], "holiday": true, "summary": ["Hari Tahun Baru"]}
```

- `holiday = true` → libur/cuti bersama; `holiday = false` → hari perayaan
  (mis. 1 Ramadan, Malam Tahun Baru) yang bukan libur.
- `description` membedakan "Hari libur nasional", "Cuti bersama", dan "Perayaan".

Batasan:

- **Lisensi GPL-3.0** (dicek lewat GitHub API). Ini lisensi kode, bukan lisensi data;
  untuk proyek kelas diperbolehkan dengan atribusi, tetapi kalau repo dipublikasikan
  sebaiknya tidak menyalin seluruh dataset tanpa catatan lisensi.
- Sumber otoritatif tetap **SKB 3 Menteri** (PDF, tidak machine-readable). Dataset ini
  dipakai sebagai representasi machine-readable dan harus di-cross-check dengan SKB
  untuk tahun yang dipakai.
- Kalender berubah (cuti bersama bisa ditetapkan belakangan), jadi refresh bulanan
  dan bandingkan jumlah entri per tahun.

## 5. Pemetaan ke dimensi (untuk B4)

| Dimensi | Natural key | Sumber | Catatan |
|---|---|---|---|
| `dim_camera` | `camera_id = "JGJ-" + cctv_id` | ATCS | simpan juga `cctv_link` (slug), lat/lon, kecamatan, kelurahan, `adm4` |
| `dim_weather` | `adm4` + `local_datetime` | BMKG | grain 3 jam; putuskan forward-fill ke per jam |
| `dim_calendar` | `date` | kalender | `is_holiday` dari `holiday`; `holiday_type` dari `description` |

## 6. Reproduksi

```powershell
# ATCS (header wajib)
$headers = @{ 'X-Requested-With' = 'XMLHttpRequest'; 'User-Agent' = 'Mozilla/5.0' }
$atcs = Invoke-RestMethod 'https://cctv.jogjakota.go.id/home/getdata' -Headers $headers -TimeoutSec 30
$atcs.Count   # 151 saat verifikasi

# BMKG
$bmkg = Invoke-RestMethod 'https://api.bmkg.go.id/publik/prakiraan-cuaca?adm4=34.71.12.1003' -TimeoutSec 30
@($bmkg.data[0].cuaca | ForEach-Object { $_ }).Count

# Kalender
$cal = Invoke-RestMethod 'https://raw.githubusercontent.com/guangrei/APIHariLibur_V2/main/calendar.json' -TimeoutSec 30
($cal.PSObject.Properties.Name | Where-Object { $_ -like '2026-*' }).Count   # 28 saat verifikasi
```

Angka bisa berubah karena sumber hidup; yang penting struktur dan lisensinya sama.
