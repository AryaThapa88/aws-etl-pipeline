"""Structured JSON logger compatible with CloudWatch Logs Insights."""
from __future__ import annotations
import json, logging, sys
from datetime import datetime, timezone
from typing import Any, Optional


class JsonFormatter(logging.Formatter):
    def format(self, record: logging.LogRecord) -> str:
        obj: dict[str, Any] = {
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "level":     record.levelname,
            "logger":    record.name,
            "message":   record.getMessage(),
        }
        _skip = {"name","msg","args","levelname","levelno","pathname","filename","module",
                 "exc_info","exc_text","stack_info","lineno","funcName","created","msecs",
                 "relativeCreated","thread","threadName","processName","process","message","taskName"}
        for k, v in record.__dict__.items():
            if k not in _skip:
                obj[k] = v
        if record.exc_info:
            obj["exception"] = self.formatException(record.exc_info)
        return json.dumps(obj, default=str)


def get_logger(name: str, run_id: Optional[str] = None, level: int = logging.INFO) -> logging.Logger:
    logger = logging.getLogger(name)
    logger.setLevel(level)
    if not logger.handlers:
        h = logging.StreamHandler(sys.stdout)
        h.setFormatter(JsonFormatter())
        logger.addHandler(h)
    if run_id:
        class _Filter(logging.Filter):
            def filter(self, r: logging.LogRecord) -> bool:
                r.run_id = run_id
                return True
        logger.addFilter(_Filter())
    return logger
