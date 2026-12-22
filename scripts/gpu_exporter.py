#!/usr/bin/env python3
"""Exporter Prometheus ringan berbasis stdlib untuk GPU NVIDIA (nvidia-smi).

Kompatibel di Windows dan Linux tanpa dependensi tambahan.
Contoh:
    # Laptop IIM (Windows, agar container Prometheus bisa scrape via host.docker.internal)
    python scripts/gpu_exporter.py --host 0.0.0.0 --port 9835

    # Laptop Kesan (Linux, bind khusus ke IP Tailscale)
    python3 scripts/gpu_exporter.py --host 100.102.224.96 --port 9835
"""

from __future__ import annotations

import argparse
import subprocess
from http.server import BaseHTTPRequestHandler, HTTPServer


def _escape_label(value: str) -> str:
    return value.replace("\\", "\\\\").replace("\n", " ").replace('"', '\\"')


def collect_gpu_metrics() -> str:
    """Jalankan nvidia-smi dan format output ke Prometheus text format."""
    cmd = [
        "nvidia-smi",
        "--query-gpu=index,name,memory.used,memory.total,utilization.gpu,temperature.gpu",
        "--format=csv,noheader,nounits",
    ]
    result = subprocess.run(cmd, capture_output=True, text=True, timeout=5, check=True)

    lines: list[str] = [
        "# HELP gpu_vram_used_mib VRAM GPU yang sedang digunakan (MiB).",
        "# TYPE gpu_vram_used_mib gauge",
        "# HELP gpu_vram_total_mib Total VRAM GPU (MiB).",
        "# TYPE gpu_vram_total_mib gauge",
        "# HELP gpu_utilization_percent Utilisasi komputasi GPU (%).",
        "# TYPE gpu_utilization_percent gauge",
        "# HELP gpu_temperature_celsius Suhu GPU (Celsius).",
        "# TYPE gpu_temperature_celsius gauge",
    ]

    for raw_line in result.stdout.splitlines():
        raw_line = raw_line.strip()
        if not raw_line:
            continue
        parts = [p.strip() for p in raw_line.split(",")]
        if len(parts) < 6:
            continue
        gpu_idx, gpu_name, mem_used, mem_total, util_gpu, temp_gpu = parts[:6]
        labels = f'gpu="{_escape_label(gpu_idx)}",name="{_escape_label(gpu_name)}"'
        lines.append(f"gpu_vram_used_mib{{{labels}}} {float(mem_used)}")
        lines.append(f"gpu_vram_total_mib{{{labels}}} {float(mem_total)}")
        lines.append(f"gpu_utilization_percent{{{labels}}} {float(util_gpu)}")
        lines.append(f"gpu_temperature_celsius{{{labels}}} {float(temp_gpu)}")

    return "\n".join(lines) + "\n"


class _MetricsHandler(BaseHTTPRequestHandler):
    def do_GET(self) -> None:
        if self.path not in ("/metrics", "/"):
            self.send_response(404)
            self.end_headers()
            return
        try:
            body = collect_gpu_metrics().encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
        except Exception as exc:  # noqa: BLE001
            err = f"nvidia-smi error: {exc}\n".encode("utf-8")
            self.send_response(500)
            self.send_header("Content-Type", "text/plain; charset=utf-8")
            self.send_header("Content-Length", str(len(err)))
            self.end_headers()
            self.wfile.write(err)

    def log_message(self, format: str, *args: object) -> None:  # noqa: A002
        return


def main() -> None:
    parser = argparse.ArgumentParser(description="Prometheus exporter ringan untuk GPU NVIDIA.")
    parser.add_argument("--host", default="127.0.0.1", help="Alamat bind (mis. 100.102.224.96)")
    parser.add_argument("--port", type=int, default=9835, help="Port HTTP (default: 9835)")
    args = parser.parse_args()

    server = HTTPServer((args.host, args.port), _MetricsHandler)
    print(f"GPU exporter listening on http://{args.host}:{args.port}/metrics", flush=True)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()


if __name__ == "__main__":
    main()
