"""Unique immutable artifact directory allocator (OBS-S22-05 closure).

Prevents overwriting previously sealed evidence or CI evaluation outputs by enforcing
unique run_id / UTC timestamp directory creation with exclusive existence semantics.
"""

from __future__ import annotations

from datetime import datetime, timezone
from pathlib import Path
import re
from uuid import uuid4

_SAFE_SEGMENT_RE = re.compile(r"[^A-Za-z0-9._-]+")


def _sanitize_segment(raw: str) -> str:
    cleaned = _SAFE_SEGMENT_RE.sub("-", raw.strip()).strip("-")
    return cleaned or "run"


def allocate_unique_artifact_dir(
    base_dir: Path,
    *,
    prefix: str = "eval-run",
    run_id: str | None = None,
) -> Path:
    """Create and return a brand-new unique artifact directory (raises FileExistsError on collision)."""
    base_dir.mkdir(parents=True, exist_ok=True)
    safe_prefix = _sanitize_segment(prefix)
    if run_id is not None:
        name = f"{safe_prefix}_{_sanitize_segment(run_id)}"
    else:
        ts = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S_%fZ")
        name = f"{safe_prefix}_{ts}_{uuid4().hex[:8]}"
    target = base_dir / name
    # exist_ok=False strictly guarantees sealed directories can NEVER be silently overwritten
    target.mkdir(parents=False, exist_ok=False)
    return target
