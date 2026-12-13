"""Lightweight file-mtime heartbeat helpers for Worker and Relay liveness probes (SRE).

Avoids spawning a full Python interpreter + PG/Redis connections inside Kubernetes liveness probes.
"""

from __future__ import annotations

import logging
import os
from pathlib import Path
import time

logger = logging.getLogger(__name__)

DEFAULT_RELAY_HEARTBEAT_FILE = "/tmp/relay.heartbeat"
DEFAULT_WORKER_HEARTBEAT_FILE = "/tmp/worker.heartbeat"
DEFAULT_HEARTBEAT_MAX_AGE_SECONDS = 60.0


def touch_heartbeat(path: str | Path) -> None:
    """Create or update heartbeat file mtime to record main-loop liveness progress."""
    target = Path(path)
    try:
        target.parent.mkdir(parents=True, exist_ok=True)
        target.touch(exist_ok=True)
        os.utime(target, None)
    except OSError as exc:
        logger.warning("Failed to update heartbeat file %s: %s", target, exc)


def check_heartbeat_freshness(
    path: str | Path,
    *,
    max_age_seconds: float = DEFAULT_HEARTBEAT_MAX_AGE_SECONDS,
    now: float | None = None,
) -> bool:
    """Return True iff heartbeat file exists and its mtime age is within `max_age_seconds`."""
    target = Path(path)
    try:
        stat_result = target.stat()
    except OSError:
        return False
    current_ts = time.time() if now is None else now
    age_seconds = current_ts - stat_result.st_mtime
    return -5.0 <= age_seconds <= max_age_seconds
