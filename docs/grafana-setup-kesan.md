# Panduan Setup Monitoring Laptop Kesan untuk Grafana

Dokumen ini berisi langkah singkat yang perlu dijalankan di **laptop Kesan (`portolas`, Linux, Tailscale IP `100.102.224.96`)** agar penggunaan **CPU, RAM, Disk**, dan (opsional) **container Docker** ikut tampil berdampingan dengan laptop IIM (`100.88.120.107`) di **Prometheus & Grafana milik IIM**.

> **Catatan:** Broker Kafka live Kesan (`100.102.224.96:9092`) **sudah berhasil dipantau** dari laptop IIM lewat `traffic-kafka-exporter-kesan` — Kesan **tidak perlu** mengubah konfigurasi Kafka yang sedang berjalan. Untuk memantau **GPU & VRAM**, lihat juga [`docs/gpu-monitoring-kesan.md`](gpu-monitoring-kesan.md).

---

## 1. Jalankan `node_exporter` (Wajib — CPU, RAM, Disk)

Jalankan 1 perintah ini di terminal laptop Kesan. Port `9100` sengaja di-bind **hanya** ke IP Tailscale `100.102.224.96` (bukan `0.0.0.0`):

```bash
docker run -d \
  --name node-exporter-kesan \
  --restart unless-stopped \
  -p 100.102.224.96:9100:9100 \
  --pid="host" \
  -v "/:/host:ro,rslave" \
  prom/node-exporter:v1.9.1 \
  --path.rootfs=/host
```

*(Jika muncul error `bind: cannot assign requested address`, pastikan Tailscale sedang aktif dan cek IP dengan `tailscale ip -4`.)*

---

## 2. Buka Firewall Port `9100` Khusus untuk Laptop IIM

Agar hanya laptop IIM (`100.88.120.107`) yang boleh membaca metrik `node_exporter`:

### Jika memakai `ufw` (Ubuntu/Debian)
```bash
sudo ufw allow from 100.88.120.107 to any port 9100 proto tcp
sudo ufw status | grep 9100
```

### Jika memakai `firewalld` (Fedora/RHEL/Arch)
```bash
sudo firewall-cmd --permanent --add-rich-rule='rule family="ipv4" source address="100.88.120.107" port port="9100" protocol="tcp" accept'
sudo firewall-cmd --reload
```

---

## 3. Verifikasi di Laptop Kesan

Pastikan container berjalan dan endpoint `/metrics` merespons:

```bash
docker ps --filter "name=node-exporter-kesan"
curl -s http://100.102.224.96:9100/metrics | head -n 5
```

Kalau muncul baris seperti `# HELP go_gc_duration_seconds ...`, berarti **`node_exporter` sudah siap!**

---

## 4. (Opsional) Jika Ingin Memantau CPU/RAM Tiap Container Docker Kesan

Hanya jalankan jika ingin memantau beban container individual (misalnya `kafka`, `minio`):

```bash
docker run -d \
  --name cadvisor-kesan \
  --restart unless-stopped \
  -p 100.102.224.96:8080:8080 \
  -v /:/rootfs:ro \
  -v /var/run:/var/run:ro \
  -v /sys:/sys:ro \
  -v /var/lib/docker/:/var/lib/docker:ro \
  gcr.io/cadvisor/cadvisor:v0.52.1 \
  --docker_only=true --housekeeping_interval=30s
```

Buka firewall port `8080` hanya untuk `100.88.120.107`:
```bash
sudo ufw allow from 100.88.120.107 to any port 8080 proto tcp
```

---

## 5. Kabari IIM Setelah Selesai

Kirim pesan singkat ke IIM setelah langkah 1–3 selesai (dan sebutkan apakah langkah 4 opsional ikut dijalankan atau tidak).

Di sisi **laptop IIM**, target berikut akan ditambahkan ke [`platform/observability/prometheus.yml`](../platform/observability/prometheus.yml):

```yaml
  - job_name: node-exporter
    static_configs:
      - targets: ["node-exporter:9100"]
        labels:
          node: "laptop-iim"
      - targets: ["100.102.224.96:9100"]
        labels:
          node: "laptop-kesan"
```

Lalu IIM cukup me-reload Prometheus:
```powershell
curl.exe -X POST http://127.0.0.1:9090/-/reload
```

Panel **`Host CPU usage by laptop`** dan **`Host RAM usage by laptop`** di Grafana (`Traffic Operations`) akan otomatis menampilkan garis **`laptop-kesan`** berdampingan dengan **`laptop-iim`**.

---

## 6. Cara Menghentikan / Membersihkan (Setelah Demo Selesai)

```bash
docker rm -f node-exporter-kesan
# jika menjalankan opsional cAdvisor:
docker rm -f cadvisor-kesan
# tutup kembali rule ufw (jika dipakai):
sudo ufw delete allow from 100.88.120.107 to any port 9100 proto tcp
```
