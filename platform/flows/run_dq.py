"""Flow B6: jalankan DQ, tulis report + quarantine, lalu gate publish."""

from __future__ import annotations

import json

from prefect import flow, get_run_logger, task
from prefect.context import get_run_context

from traffic_platform.config import Settings
from traffic_platform.dq import DATASET_PATHS, RULES, evaluate_gate, run_cross_dataset, run_dataset
from traffic_platform.ops import now_iso, record_run

DATASETS = list(DATASET_PATHS)


@task(retries=1, retry_delay_seconds=30, log_prints=True)
def dq_dataset(dataset: str, run_id: str) -> dict:
    result = run_dataset(Settings.from_env(), dataset, run_id)
    if result["status"] == "missing":
        print(f"{dataset:22} missing (belum ada di Silver)")
    else:
        print(
            f"{dataset:22} rows={result['rows']:>5} err={result['error_ratio']:.4f} "
            f"all={result['all_ratio']:.4f} status={result['status']} "
            f"quarantine={result['quarantined']}"
        )
    return result


@task(retries=1, retry_delay_seconds=30, log_prints=True)
def dq_cross_dataset(run_id: str) -> dict:
    result = run_cross_dataset(Settings.from_env(), run_id)
    print(f"cross_dataset_facts    status={result['status']}")
    return result


@flow(name="run-dq")
def run_dq(include_warn: bool = False, max_invalid_ratio: float = 0.05,
           dimensions_only: bool = False) -> dict:
    settings = Settings.from_env()
    logger = get_run_logger()
    try:
        run_id = str(get_run_context().flow_run.id)
    except Exception:  # noqa: BLE001
        run_id = "local-dq"
    started = now_iso()

    inputs: list[dict] = []
    params = {"dimensions_only": dimensions_only, "include_warn": include_warn,
              "max_invalid_ratio": max_invalid_ratio}
    try:
        required = DATASETS.copy()
        if dimensions_only:
            required = [d for d in required if d.startswith("dim_")]
        results = [dq_dataset(dataset, run_id) for dataset in required]
        if not dimensions_only:
            required.append("cross_dataset_facts")
            results.append(dq_cross_dataset(run_id))
        inputs = [
            {"dataset": "silver/" + DATASET_PATHS[item["dataset"]], "rows": item["rows"]}
            for item in results
            if item["status"] != "missing" and item["dataset"] in DATASET_PATHS
        ]
        if not dimensions_only:
            inputs.extend({"dataset": "gold/" + name}
                          for name in ("fact_vehicle_pass", "fact_violation"))
        params["checks"] = results
        gate = evaluate_gate(results, required, include_warn=include_warn, block=max_invalid_ratio)
        outputs = [
            {"dataset": "silver/dq_report",
             "rows": sum(1 + len(RULES.get(name, ["vehicles_ge_violations"])) for name in required)},
            *[
                {"dataset": f"silver/quarantine_{item['dataset']}", "rows": item["quarantined"]}
                for item in results
                if item.get("quarantined")
            ],
        ]
        record_run(
            settings,
            run_id=run_id,
            flow="run_dq",
            status="success",
            started_at=started,
            ended_at=now_iso(),
            rows_in=sum(item.get("rows", 0) for item in inputs),
            rows_out=sum(item["rows"] for item in outputs),
            inputs=inputs,
            outputs=outputs,
            params=params,
        )
    except Exception as exc:  # noqa: BLE001
        record_run(
            settings,
            run_id=run_id,
            flow="run_dq",
            status="failed",
            started_at=started,
            ended_at=now_iso(),
            rows_in=sum(item.get("rows", 0) for item in inputs),
            rows_out=0,
            inputs=inputs,
            error=f"{type(exc).__name__}: {exc}",
            params=params,
        )
        raise

    logger.info("dq selesai: %s", ", ".join(f"{r['dataset']}={r['status']}" for r in results))
    return {"run_id": run_id, "results": results, "gate": gate}


if __name__ == "__main__":
    print(json.dumps(run_dq(), indent=2, ensure_ascii=False))
