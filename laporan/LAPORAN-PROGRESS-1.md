# Laporan Progres 1 — Traffic Violation Mesh

**Fase 0–1: edge (video → deteksi), sebelum Kafka/Flink/ClickHouse**

| | |
|---|---|
| Tanggal | 9 November 2026 |
| Mata kuliah | Big Data — Tugas 2 |
| Status | Fase 0–1 selesai; siap masuk Fase 2 (aturan pelanggaran) |
| Repo | `~/Projects/kuliah/dabd/Projek-DABD` |
| Model | `yolo11n.pt`, `imgsz=640`, `conf=0.35`, ByteTrack |
| Perangkat | RTX 4050 Laptop 6 GB, torch 2.15 + CUDA 13.2 |
| Sumber data | CCTV ATCS Kota Yogyakarta (publik) |

## 1. Ringkasan

Sisi *edge* sudah berjalan end-to-end dengan video nyata: tiga kamera CCTV publik
Yogyakarta ditarik lewat MediaMTX, diproses YOLO11n + ByteTrack, lalu ditulis sebagai
**satu pesan `detections.frames` per frame** sesuai kontrak proposal bagian 7.1.

Hasil dua sesi rekaman pada kamera yang sama:

| Sesi | Waktu | Durasi | Pesan | Deteksi | Track unik | Error skema |
|---|---|---|---:|---:|---:|---:|
| Malam | 8 Nov 2026, 22:22–22:28 WIB | 60 dtk | 1.236 | 2.953 | 100 | 0 |
| Siang | 9 Nov 2026, 08:21–08:23 WIB | 90 dtk | 1.648 | 9.509 | 320 | 0 |

- **6,2–7,5 fps** per kamera, latensi **p50 15–27 ms**, **0 read error**, **0 error skema**.
- Cahaya siang menaikkan deteksi/frame **1,4–5,2×** dan menurunkan frame kosong
  (JGJ-159: 36,7% → 8,7%); track yang cuma muncul satu frame juga turun.
- Bukti video: 6 klip asli + 6 klip beranotasi + GIF pratinjau, tersimpan di `clips/`.

Yang **belum** ada di fase ini: Kafka, Flink, ClickHouse, aturan pelanggaran, dan dashboard.
Laporan ini fokus pada bukti bahwa pipa deteksi dan kontrak datanya sudah valid.

## 2. Yang sudah dikerjakan

| # | Pekerjaan | Bukti |
|---|---|---|
| 1 | Kontrak data `detections.frames` (JSON Schema) + validator | `edge/schema/detections.frames.json`, `edge/metrics.py` |
| 2 | Worker video/RTSP → YOLO + ByteTrack → JSONL, dengan warmup split, pacing, dan metrik per stage | `edge/worker.py` |
| 3 | Generator deteksi sintetis untuk demo tanpa GPU | `edge/fake_detections.py` |
| 4 | Ingest CCTV Jogja: daftar 153 kamera, filter 118 statis (35 PTZ dibuang) | `scripts/cctv_cameras.tsv` |
| 5 | Relay HLS → MediaMTX → RTSP agar worker membaca stream real-time | `scripts/record_cctv.sh` |
| 6 | Perekam sekali jalan: raw + anotasi + banner atribusi + GIF + metrik | `scripts/record_cctv.sh` |
| 7 | Rekaman malam (8 Nov) + siang (9 Nov) pada 3 kamera, evidence JSONL per label | `clips/`, `runs/evidence/` |
| 8 | Dokumentasi cara pakai, angka terukur, dan catatan etis | `README.md`, `clips/README.md` |

## 3. Arsitektur yang sudah berjalan

![Alur edge](bukti/00-alur-edge.png)

Alur: HLS Wowza → MediaMTX (RTSP lokal) → worker (YOLO11n + ByteTrack, stride 3) →
JSONL satu pesan per frame → validator skema + metrik. Jalur file dan RTSP virtual tetap
tersedia untuk demo tanpa jaringan (proposal 12.4).

## 4. Bukti

### 4.1 Sumber data

![Sumber CCTV Jogja](bukti/01-sumber-cctv-jogja.png)

Daftar kamera diambil dari `GET https://cctv.jogjakota.go.id/home/getdata` dengan header
`X-Requested-With: XMLHttpRequest`. Hasil: **153 kamera**, **118 statis**, **51 simpul
lampu merah statis**, **35 PTZ**. Kamera PTZ tidak dipakai karena berputar sehingga poligon
zona tidak valid.

### 4.2 Frame malam: asli vs hasil deteksi

Tiga kamera dipilih setelah membandingkan frame malam dari 10 kandidat: arus terlihat,
marka jalan jelas, dan kamera statis.

**JGJ-163 — Simpang Pingit 1, Jl. Tentara Pelajar** (aturan yang disiapkan: `NO_STOP_ZONE`)

![JGJ-163](bukti/02-bukti-jgj-163.png)

**JGJ-157 — Simpang Jogokariyan V. Selatan** (zebra crosswalk + jalur sepeda, `ZEBRA_STOP`)

![JGJ-157](bukti/03-bukti-jgj-157.png)

**JGJ-159 — Simpang APPI, Jl. Mentri Supeno** (`WRONG_WAY`)

![JGJ-159](bukti/04-bukti-jgj-159.png)

Kotak berisi `track_id`, kelas, dan confidence. Semua keluaran berlabel **INDIKASI** dan
diberi banner atribusi; tidak ada pembacaan plat nomor atau pengenalan wajah.

### 4.3 Metrik malam

![Metrik](bukti/05-metrik.png)

**Agregat sesi (3 klip × 60 detik):**

| Metrik | Nilai |
|---|---|
| Pesan `detections.frames` | 1.236 |
| Deteksi | 2.953 |
| Track unik | 100 |
| Error validasi skema | **0** |
| Read error | **0** |
| `frame_ts` tidak monoton | **0** |

**Per kamera:**

| Kamera | Aturan | Frame | fps steady | p50 | p95 | Deteksi/frame | Track | Error |
|---|---|---:|---:|---:|---:|---:|---:|---:|
| JGJ-163 | `NO_STOP_ZONE` | 411 | 6,21 | 17,0 ms | 39,1 ms | 4,55 | 36 | 0 |
| JGJ-157 | `ZEBRA_STOP` | 414 | 7,14 | 26,5 ms | 27,4 ms | 1,46 | 20 | 0 |
| JGJ-159 | `WRONG_WAY` | 411 | 6,91 | 15,3 ms | 27,8 ms | 1,16 | 44 | 0 |

Beban: 1280×720 @ 25 fps, `stride=3` (target 8,3 fps), tiga worker di satu GPU.
Untuk perbandingan, uji satu kamera pada file yang sama mencapai 8,6 fps.

Komposisi kelas:

- JGJ-163: car 1.344, person 515, bus 9, truck 3, motorcycle 1
- JGJ-157: car 468, motorcycle 87, person 48, truck 1
- JGJ-159: car 311, person 164, motorcycle 2

**Catatan kejujuran:** JGJ-163 dan JGJ-159 mulai 22:22:51 dan selesai ±22:24:00;
JGJ-157 terekam pada 22:27:14–22:28:15. Jadi angka fps JGJ-157 tidak sepenuhnya
sebanding karena beban GPU-nya tidak identik. Pengukuran ulang dengan start serentak
masuk agenda P2.

### 4.4 Frame siang (pembanding)

Rekaman 9 November 2026 pukul 08:21–08:23 WIB, 90 detik, tiga worker mulai **serentak**
08:21:55. Frame di bawah diambil dari momen yang sama antara video raw dan anotasi.

**JGJ-163 — Simpang Pingit 1**

![JGJ-163 siang](bukti/06-bukti-day-jgj-163.png)

**JGJ-157 — Simpang Jogokariyan V. Selatan**

![JGJ-157 siang](bukti/07-bukti-day-jgj-157.png)

**JGJ-159 — Simpang APPI**

![JGJ-159 siang](bukti/08-bukti-day-jgj-159.png)

### 4.5 Perbandingan siang vs malam

![Siang vs malam](bukti/09-siang-vs-malam.png)

| Metrik | JGJ-163 | JGJ-157 | JGJ-159 |
|---|---|---|---|
| Deteksi/frame malam → siang | 4,55 → **6,54** (+44%) | 1,46 → **7,63** (5,2×) | 1,16 → **2,75** (2,4×) |
| Frame kosong malam → siang | 2,7% → **0%** | 7,7% → **0%** | 36,7% → **8,7%** |
| Track ≤ 1 frame malam → siang | 30,6% → **6,5%** | 20,0% → **17,4%** | 29,5% → **16,0%** |
| fps malam → siang | 6,21 → 7,53 | 7,14 → 6,79 | 6,91 → 6,32 |

Angka siang: 590 / 561 / 497 frame, deteksi/frame 6,54 / 7,63 / 2,75, track 107 / 132 / 81,
semua **0 error skema**. Deteksi/frame dan persentase tetap sebanding meski durasi berbeda
(60 vs 90 detik). fps tidak berubah banyak karena GPU sudah jadi batas pada `stride=3`;
naik-turunnya lebih dipengaruhi kontensi tiga proses, bukan cahaya.

### 4.6 Artefak dan reproduksi

| Artefak | Lokasi |
|---|---|
| Klip asli + anotasi + GIF | `clips/JGJ-{163,157,159}-{night,day}-{raw,annotated,preview}.*` |
| Data per frame | `runs/evidence/<label>/<ID>/detections.jsonl` |
| Statistik worker | `runs/evidence/<label>/<ID>/stats.json` |
| Metrik + validasi | `runs/evidence/<label>/<ID>/metrics.md`, `metrics.json` |
| Ringkasan sesi | `runs/evidence/<label>/summary/metrics.md` |

Reproduksi:

```bash
cd ~/Projects/kuliah/dabd/Projek-DABD
scripts/record_cctv.sh --label night --duration 60   # rekam 3 kamera
scripts/record_cctv.sh --label day --duration 90
for label in night day; do
  uv run python edge/metrics.py "runs/evidence/$label/*/detections.jsonl" \
    --stats "runs/evidence/$label/*/stats.json" \
    --out-dir "runs/evidence/$label/summary" --strict
done
```

## 5. Temuan teknis dan kendala

| Temuan | Dampak | Tindakan |
|---|---|---|
| HLS dibaca langsung oleh OpenCV: 4,2 detik untuk open, lalu burst 128 fps dari buffer | Bukan real-time, timestamp tidak valid | Wajib lewat MediaMTX/RTSP; sudah diterapkan |
| OpenCV 5 tidak punya writer `avc1`; jatuh ke `mp4v` ±2,5 MB/s | Klip besar, tidak ramah web | Re-encode H.264 CRF 28 setelah rekam; sudah otomatis |
| Arus malam 22:20–22:30 sepi | Deteksi/frame JGJ-157 & 159 malam hanya 1,2–1,5 | Sudah direkam siang 9 Nov: deteksi/frame naik 1,4–5,2×, frame kosong turun |
| Objek kecil dan jauh (JGJ-159) | Deteksi/frame siang tetap 2,75 | Turunkan `imgsz`/`conf` atau pilih kamera lebih dekat saat uji aturan |
| 35 kamera PTZ berputar | Zona statis tidak valid | Semua kamera yang dipakai adalah kamera statis |
| Warmup CUDA 2,3–3,2 detik per proses, sampai 12 detik saat tiga worker start serentak | Uji < 10 detik tidak mewakili throughput | Semua pengukuran 60–90 detik; warmup dipisah dari steady-state |
| Sesi malam: satu worker mulai 4,5 menit setelah yang lain | Perbandingan fps malam tidak setara | Sesi siang sudah start serentak 08:21:55; sesi malam bisa diulang |

## 6. Kesesuaian dengan proposal dan etika

- **7.1** — `edge/schema/detections.frames.json` dan output `worker.py` memakai kontrak yang sama.
- **12.4** — `scripts/rtsp_cameras.sh` menyediakan kamera virtual dari satu file; semua data sintetis diberi label **SIMULASI/SINTETIS**.
- **13** — tidak ada plat/wajah, klip hanya untuk kelas, banner atribusi dibakar ke video, dan folder `clips/` dihapus setelah penilaian (± 30 hari).
- **11** — `metrics.md` sudah memuat bahan panel kesehatan kamera (fps, deteksi/frame, frame kosong, read error).

## 7. Next step

### Minggu ini (9–15 November) — sebelum P2

1. **Rekam siang** — **selesai 9 November 2026, 08:21–08:23 WIB**: 90 detik × 3 kamera, start serentak, tabel siang vs malam ada di §4.5. **Ulangi untuk set aktif 157/172/167** (90 dtk siang + 60 dtk malam), lalu perbarui tabelnya.
2. **Gambar zona** di frame 1280×720 untuk tiga kamera: polygon area larangan berhenti, garis stop zebra, dan vektor arah yang diizinkan. Simpan sebagai `rules.config` (JSON) dan tampilkan overlay zona di klip bukti.
3. **Implementasi rules engine** yang membaca `detections.jsonl` dan mengeluarkan event pelanggaran:
   - `WRONG_WAY` — kosinus vektor gerak track vs `allowed_vector` < `max_cos`.
   - `ALLOWED_STOP_ZONE` — poligon area yang **boleh** berhenti (jalur antre). Track
     yang diam di luar poligon lebih dari `stop_after_s` jadi indikasi. Desain awal
     (menandai area terlarang) dibalik 22 November karena antrean sah lebih mudah
     dijelaskan sebagai area yang diizinkan.
4. **Uji aturan** pada klip malam + siang, lalu sampling manual 20 kejadian untuk mengukur precision. Target awal: ≥ 70% event benar, false positive dicatat.
5. **Ulangi sesi malam** dengan start serentak bila angka fps malam mau dipakai sebagai pembanding beban (opsional; sesi siang sudah serentak).

### P2 — 16 November: aturan + jalur Kafka

- Event pelanggaran masuk topic `violations.events`, key `camera_id`, dengan `event_id` deterministik untuk dedup.
- `docker-compose.yml`: 3 broker Kafka KRaft + Schema Registry + ClickHouse.
- Producer menggantikan sink JSONL; kontrak tetap memakai schema yang sudah ada.
- Keluaran: 1 topic deteksi + 1 topic pelanggaran, plus bukti `kafka-console-consumer`.

### P3 — 23 November: Flink + ClickHouse

- Job Flink event-time: dedup `event_id`, window 1 menit per kamera, agregasi jumlah pelanggaran per jenis.
- Sink ke ClickHouse (`violations`, `camera_health`), partisi harian, TTL 30 hari.
- Uji ulang dengan stream CCTV live; target p95 end-to-end < 2 detik.

### P4 — 30 November: dashboard + chaos test + laporan akhir

- Dashboard: jumlah indikasi per jenis/kamera, fps, frame kosong, status kamera.
- Chaos test: matikan 1 broker Kafka dan 1 stream kamera; ukur waktu pulih dan pastikan tidak ada data hilang/duplikat (idempoten).
- Laporan akhir + demo 10 menit + pembersihan klip sesuai TTL.

### Kriteria selesai P1 (sudah terpenuhi)

- [x] Kontrak data tervalidasi 0 error pada data nyata.
- [x] Video nyata diproses real-time dari CCTV publik.
- [x] Angka fps, latensi, deteksi/frame, dan track churn terukur.
- [x] Bukti visual (raw + anotasi) dan klip untuk presentasi.
- [x] Pembanding siang vs malam pada kamera yang sama (8 vs 9 Nov).

## 8. Risiko dan keputusan

| Risiko | Mitigasi |
|---|---|
| Kepadatan malam dan siang berbeda jauh | Laporkan terpisah; hitung precision per sesi, jangan dicampur |
| Kalibrasi zona manual dan rawan salah | Simpan koordinat di JSON, overlay zona di klip, review visual per kamera |
| Beban GPU naik saat 3 kamera + Flink di laptop | Batasi `stride`, turunkan `imgsz`, atau pindah Flink ke mode batch saat demo |
| Klip berisi identitas | Tidak dipublikasikan, TTL 30 hari, tanpa plat/wajah |

**Keputusan yang dibutuhkan:** apakah zona per kamera digambar manual atau dibantu tool
kecil di repo (mis. klik 4 titik langsung di frame). Jam rekam siang sudah terjawab:
dipakai 08:21–08:23 dan hasilnya ada di §4.5.

## 9. Perubahan set kamera (15 November 2026)

Setelah uji `edge/collect_frames.py`, tiga kamera aktif diganti: **JGJ-157 dan JGJ-159
keluar, JGJ-167 dan JGJ-161 masuk**; JGJ-163 tetap. Alasannya arus di kamera baru lebih
ramai sehingga dataset dan aturan punya lebih banyak contoh bergerak.

| Kamera | Lokasi | Waktu di frame | Terdeteksi |
|---|---|---|---|
| JGJ-163 | Simpang Pingit 1 | 15:48:21 | 3 mobil, 3/3 bergerak |
| JGJ-167 | Simpang Gambiran 2 | 15:51:21 | 2 mobil punya speed estimate, 1 bergerak |
| JGJ-161 | Simpang Kiai Mojo 2 (Timur) | 15:51:22 | 3 mobil + 1 motor, 3/4 bergerak |

Aturan sementara: 163 `NO_STOP_ZONE`, 167 `ZEBRA_STOP`, 161 `WRONG_WAY`. Angka di §4.3–4.5
tetap valid sebagai riwayat set lama; klip dan metrik 157/159 menjadi arsip. Rekaman
90 detik siang + 60 detik malam untuk set baru menyusul, lalu tabel §4.5 diperbarui.

## 10. Set kamera 16 November 2026

Set aktif diganti lagi: **JGJ-157, JGJ-172, JGJ-167**. JGJ-163 dan JGJ-161 keluar;
JGJ-159 tetap arsip. Area/zona final akan digambar menyusul.

| ID | Lokasi | Slug | Aturan |
|---|---|---|---|
| JGJ-157 | Simpang Jogokariyan V. Selatan | `ATCS_jogokaryan` | semua (global) |
| JGJ-172 | Simpang Pasar Gading 1 (Timur) | `ATCS_Lampu_Merah_PasarGading1` | semua (global) |
| JGJ-167 | Simpang Gambiran 2 - Jl. Veteran | `ATCS_Lampu_Merah_Gambiran2` | semua (global) |

Sejak 22 November aturan tidak lagi dipetakan per kamera: `rules.json` versi 2 memuat
katalog `rules` global (`ALLOWED_STOP_ZONE`, `WRONG_WAY`) dan `cameras[].zones` hanya berisi
geometri. Kamera tanpa zona untuk suatu aturan tidak memicunya.

Angka di §4.3–4.5 tetap berlaku sebagai riwayat set lama. Klip 157 dipakai lagi, klip
163/159 menjadi arsip, dan rekaman 172 menyusul.

---

*Semua angka di laporan ini berasal dari `runs/evidence/` pada 8–9 November 2026;
set kamera diperbarui 16 November 2026. Klip dan gambar hanya untuk laporan kelas;
sumber: CCTV ATCS Kota Yogyakarta.*
