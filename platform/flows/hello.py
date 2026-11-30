"""Flow skeleton B2: hello + retry yang terlihat di UI Prefect."""

from __future__ import annotations

from prefect import flow, get_run_logger, task
from prefect.context import get_run_context


@task(retries=2, retry_delay_seconds=3)
def flaky_step() -> int:
    """Gagal di percobaan 1-2, sukses di percobaan ke-3 (bukti retry)."""
    attempt = get_run_context().task_run.run_count
    logger = get_run_logger()
    logger.info("percobaan ke-%s", attempt)
    if attempt < 3:
        raise RuntimeError(f"gagal disengaja pada percobaan {attempt}")
    return attempt


@flow(name="hello-traffic", retries=1, retry_delay_seconds=5)
def hello(name: str = "kayla") -> str:
    attempt = flaky_step()
    message = f"halo {name}, sukses pada percobaan ke-{attempt}"
    get_run_logger().info(message)
    return message


if __name__ == "__main__":
    print(hello())
