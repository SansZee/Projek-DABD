# Panduan Monitoring GPU & VRAM Laptop Kesan untuk Grafana

Dokumen ini berisi langkah singkat di **laptop Kesan (`portolas`, Linux, Tailscale IP `100.102.224.96`)** agar penggunaan **VRAM GPU (%), utilisasi GPU (%), dan suhu GPU** ikut tampil berdampingan dengan laptop IIM (`100.88.120.107`) di **Prometheus & Grafana milik IIM**.

Kita memakai script ringan [`scripts/gpu_exporter.py`](../scripts/gpu_exporter.py) berbasis **Python stdlib + `nvidia-smi`** — tidak perlu install library tambahan atau *NVIDIA Container Toolkit*.

---

## 1. Pastikan `nvidia-smi` Berfungsi

Jalankan di terminal laptop Kesan:

```bash
nvidia-smi --query-gpu=index,name,memory.used,memory.total,utilization.gpu,temperature.gpu --format=csv,noheader,nounits
```

Jika muncul 1 baris angka (mis. `0, NVIDIA GeForce RTX 4050 ..., 1200, 6144, 45, 62`), berarti siap lanjut.

---

## 2. Jalankan `gpu_exporter.py` (Bind Khusus ke Tailscale)

Pastikan sudah `git pull origin dev` (atau salin file `scripts/gpu_exporter.py`), lalu jalankan:

```bash
python3 scripts/gpu_exporter.py --host 100.102.224.96 --port 9835
```

*(Untuk jalan di background agar terminal boleh ditutup:)*
```bash
nohup python3 scripts/gpu_exporter.py --host 100.102.224.96 --port 9835 > /tmp/gpu_exporter.log 2>&1 &
```

*(Jika muncul error `Cannot assign requested address`, pastikan Tailscale aktif dengan `tailscale ip -4`.)*

---

## 3. Buka Firewall Port `9835` Khusus untuk Laptop IIM

Agar hanya laptop IIM (`100.88.120.107`) yang dapat membaca metrik GPU:

### Jika memakai `ufw` (Ubuntu/Debian)
```bash
sudo ufw allow from 100.88.120.107 to any port 9835 proto tcp
sudo ufw status | grep 9835
```

### Jika memakai `firewalld` (Fedora/RHEL/Arch)
```bash
sudo firewall-cmd --permanent --add-rich-rule='rule family="ipv4" source address="100.88.120.107" port port="9835" protocol="tcp" accept'
sudo firewall-cmd --reload
```

---

## 4. Verifikasi di Laptop Kesan

```bash
curl -s http://100.102.224.96:9835/metrics
```

Pastikan muncul metrik berikut:
- `gpu_vram_used_mib`
- `gpu_vram_total_mib`
- `gpu_utilization_percent`
- `gpu_temperature_celsius`

---

## 5. Kabari IIM Setelah Selesai

Setelah port `9835` aktif, kabari IIM agar target berikut ditambahkan ke [`platform/observability/prometheus.yml`](../platform/observability/prometheus.yml):

```yaml
  - job_name: gpu-exporter
    static_configs:
      - targets: ["host.docker.internal:9835"]
        labels:
          node: "laptop-iim"
      - targets: ["100.102.224.96:9835"]
        labels:
          node: "laptop-kesan"
```

Lalu IIM cukup menjalankan:
```powershell
curl.exe -X POST http://127.0.0.1:9090/-/reload
```

Panel **`GPU VRAM usage (%) by laptop`** dan **`GPU utilization (%) by laptop`** di Grafana (`Traffic Operations`) akan otomatis menampilkan **`laptop-kesan`** berdampingan dengan **`laptop-iim`**.

---

## 6. Cara Menghentikan (Setelah Demo Selesai)

```bash
pkill -f gpu_exporter.py
# tutup kembali rule ufw (jika dipakai):
sudo ufw delete allow from 100.88.120.107 to any port 9835 proto tcp
```
