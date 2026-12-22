"""Flow B8: backup MinIO, restore ke bucket uji, verifikasi checksum."""

from __future__ import annotations

import json

from prefect import flow, get_run_logger, task
from prefect.context import get_run_context

from traffic_platform.backup import BACKUP_BUCKET, RESTORE_BUCKET, create_backup, restore_drill
from traffic_platform.config import Settings
from traffic_platform.ops import now_iso, record_run


def current_run_id() -> str:
    try:
        return str(get_run_context().flow_run.id)
    except Exception:  # noqa: BLE001
        return "local"


@task(retries=1, retry_delay_seconds=30, log_prints=True)
def backup_task() -> dict:
    result = create_backup(Settings.from_env(), backup_bucket=BACKUP_BUCKET)
    manifest = result["manifest"]
    print(
        f"backup {manifest['source_bucket']} -> {manifest['backup_bucket']}: "
        f"{manifest['object_count']} objek, {manifest['total_bytes']} byte"
    )
    return result


@task(retries=1, retry_delay_seconds=30, log_prints=True)
def restore_task(manifest: dict) -> dict:
    result = restore_drill(Settings.from_env(), manifest, RESTORE_BUCKET, isolated=True)
    report = result["report"]
    print(
        f"restore -> {report['target_bucket']}: {report['object_count']} objek, "
        f"verified={report['verified']}, mismatch={len(report['mismatches'])}"
    )
    if not report["verified"]:
        raise RuntimeError(f"restore mismatch: {report['mismatches'][:3]}")
    return result


@flow(name="backup-minio")
def backup_minio() -> dict:
    settings = Settings.from_env()
    run_id = current_run_id()
    started = now_iso()
    logger = get_run_logger()

    try:
        backup = backup_task()
        manifest = backup["manifest"]
        restore = restore_task(manifest)
        report = restore["report"]
        record_run(
            settings,
            run_id=run_id,
            flow="backup_minio",
            status="success",
            started_at=started,
            ended_at=now_iso(),
            rows_in=manifest["object_count"],
            rows_out=report["object_count"],
            inputs=[
                {
                    "dataset": f"minio/{manifest['source_bucket']}",
                    "objects": manifest["object_count"],
                    "bytes": manifest["total_bytes"],
                }
            ],
            outputs=[
                {
                    "dataset": f"minio/{manifest['backup_bucket']}",
                    "objects": manifest["object_count"],
                    "manifest": backup["path"],
                },
                {
                    "dataset": f"minio/{report['target_bucket']}",
                    "objects": report["object_count"],
                    "verified": report["verified"],
                    "report": restore["path"],
                },
            ],
            params={"backup_bucket": BACKUP_BUCKET, "restore_bucket": RESTORE_BUCKET},
        )
        logger.info(
            "backup+restore selesai: %s objek, verified=%s",
            report["object_count"],
            report["verified"],
        )
        return {"run_id": run_id, "backup": backup, "restore": restore}
    except Exception as exc:  # noqa: BLE001
        record_run(
            settings,
            run_id=run_id,
            flow="backup_minio",
            status="failed",
            started_at=started,
            ended_at=now_iso(),
            rows_in=0,
            rows_out=0,
            error=f"{type(exc).__name__}: {exc}",
            params={"backup_bucket": BACKUP_BUCKET, "restore_bucket": RESTORE_BUCKET},
        )
        raise


if __name__ == "__main__":
    print(json.dumps(backup_minio(), indent=2, ensure_ascii=False, default=str))
