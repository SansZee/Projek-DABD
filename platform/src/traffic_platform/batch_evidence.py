"""Ekspor status scheduler dan hasil DQ B3–B6, tanpa token atau parameter rahasia."""

import argparse
import json
import os
from datetime import date
from pathlib import Path

import requests

from .config import PLATFORM_DIR, Settings
from .dq import _read_report


def export(day: date, output: Path):
    api = os.environ["PREFECT_API_URL"].rstrip("/")
    response = requests.post(
        f"{api}/flow_runs/filter",
        json={"deployments": {"name": {"any_": ["batch-hourly"]}},
              "sort": "EXPECTED_START_TIME_DESC", "limit": 100},
        timeout=15,
    )
    response.raise_for_status()
    runs = []
    for run in response.json():
        if not run.get("start_time") or not run.get("end_time"):
            continue
        if run["start_time"][:10] != day.isoformat():
            continue
        runs.append({k: run[k] for k in (
            "id", "name", "deployment_id", "auto_scheduled", "expected_start_time",
            "start_time", "end_time", "state_name")})
    if not runs:
        raise ValueError("Tidak ada run batch-hourly yang selesai pada tanggal UTC ini")
    report = _read_report(Settings.from_env())
    rows = report[report.checked_at.str.startswith(day.isoformat()) &
                  report.dataset.str.startswith("dim_")].sort_values(["checked_at", "rule"])
    if rows.empty:
        raise ValueError("Belum ada laporan DQ dimensi")
    output.mkdir(parents=True, exist_ok=True)
    tag = day.strftime("%Y%m%d")
    (output / f"prefect-{tag}.json").write_text(
        json.dumps(runs, indent=2) + "\n", encoding="utf-8")
    rows.to_csv(output / f"dq-{tag}.csv", index=False)
    for run in runs:
        print(run["name"], run["auto_scheduled"], run["state_name"], run["start_time"])
    print(f"{len(rows)} hasil aturan dan ringkasan")
    return 0 if any(r["auto_scheduled"] and r["state_name"] == "Completed" for r in runs) else 1


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--date", type=date.fromisoformat, required=True, help="Tanggal UTC")
    args = parser.parse_args()
    raise SystemExit(export(args.date, PLATFORM_DIR / "evidence" / "b6"))
