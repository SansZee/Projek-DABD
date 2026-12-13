"""Structured JSON logging for application and pipeline events."""

from __future__ import annotations

import json
import logging
import os
from datetime import datetime, timezone
from logging.handlers import RotatingFileHandler
from pathlib import Path
from typing import Any


class JsonFormatter(logging.Formatter):
    def __init__(self, service: str) -> None:
        super().__init__()
        self.service = service

    def format(self, record: logging.LogRecord) -> str:
        detail: Any = getattr(record, "detail", {})
        if not isinstance(detail, dict):
            detail = {"message": str(detail)}
        payload = {
            "ts": datetime.fromtimestamp(record.created, timezone.utc)
            .isoformat(timespec="milliseconds")
            .replace("+00:00", "Z"),
            "level": record.levelname.lower(),
            "service": self.service,
            "run_id": getattr(record, "run_id", None),
            "event": getattr(record, "event", record.getMessage()),
            "detail": detail,
        }
        return json.dumps(payload, ensure_ascii=False, default=str)


def configure_json_logging(service: str | None = None) -> None:
    service_name = service or os.getenv("LOG_SERVICE_NAME", "traffic-platform")
    formatter = JsonFormatter(service_name)
    root = logging.getLogger()
    root.setLevel(min(root.level or logging.INFO, logging.INFO))

    if not any(getattr(handler, "_traffic_json_stream", False) for handler in root.handlers):
        stream_handler = logging.StreamHandler()
        stream_handler.setFormatter(formatter)
        setattr(stream_handler, "_traffic_json_stream", True)
        root.addHandler(stream_handler)

    log_dir = os.getenv("LOG_DIR")
    if log_dir and not any(
        getattr(handler, "_traffic_json_file", False) for handler in root.handlers
    ):
        path = Path(log_dir)
        path.mkdir(parents=True, exist_ok=True)
        file_handler = RotatingFileHandler(
            path / f"{service_name}.jsonl",
            maxBytes=10 * 1024 * 1024,
            backupCount=4,
            encoding="utf-8",
        )
        file_handler.setFormatter(formatter)
        setattr(file_handler, "_traffic_json_file", True)
        root.addHandler(file_handler)
