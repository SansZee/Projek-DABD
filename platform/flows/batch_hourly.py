"""B3-B6. Satu jadwal, tiga subflow berurutan tanpa jeda waktu buatan."""

from prefect import flow

from flows.build_dimensions import build_dimensions
from flows.ingest_batch import ingest_batch
from flows.run_dq import run_dq


@flow(name="batch-hourly")
def batch_hourly() -> dict:
    batch = ingest_batch()
    snapshots = [batch["registry"], *batch["weather"], batch["calendar"]]
    if not batch["weather"] or any(s["row_count"] <= 0 for s in snapshots):
        raise ValueError("Snapshot kosong, transformasi dibatalkan")
    dimensions = build_dimensions()
    if any(item["skipped"] for item in dimensions.values()):
        raise RuntimeError("Dimensi tidak terbentuk, periksa manifest Bronze")
    quality = run_dq(dimensions_only=True)
    return {
        "batch_ids": [s["batch_id"] for s in snapshots],
        "dimensions": dimensions,
        "quality": quality,
    }


if __name__ == "__main__":
    batch_hourly()
