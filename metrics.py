import json
import time
import logging
from collections import defaultdict
from typing import Optional

logger = logging.getLogger(__name__)


class MetricsCollector:
    def __init__(self, pipeline_name: str):
        self.pipeline_name = pipeline_name
        self._counters: dict = defaultdict(int)
        self._started_at = time.time()
        self._finished_at: Optional[float] = None
        self._success: Optional[bool] = None
        self._error: Optional[str] = None

    def inc(self, key: str, amount: int = 1):
        self._counters[key] += amount

    def finish(self, success: bool, error: Optional[str] = None):
        self._finished_at = time.time()
        self._success = success
        self._error = error

    def to_dict(self) -> dict:
        duration = (self._finished_at or time.time()) - self._started_at
        return {
            "pipeline": self.pipeline_name,
            "success": self._success,
            "error": self._error,
            "duration_seconds": round(duration, 3),
            "started_at": self._started_at,
            "finished_at": self._finished_at,
            **dict(self._counters),
        }

    def write_json(self, path: str):
        with open(path, "w") as f:
            json.dump(self.to_dict(), f, indent=2, default=str)
        logger.info(f"Metrics written to {path}")

    def log_summary(self):
        d = self.to_dict()
        logger.info(
            f"[{self.pipeline_name}] "
            + " | ".join(f"{k}={v}" for k, v in d.items())
        )
