"""Standalone fail-loud verifier for real historical Stage 2.4C sealed T4 evaluation evidence.

Usage:
    python scripts/verify_sealed_t4_evidence.py
    python scripts/verify_sealed_t4_evidence.py --evidence-root /path/to/stage24
"""

from __future__ import annotations

import argparse
import json
from pathlib import Path
import sys

BACKEND_DIR = Path(__file__).resolve().parents[1]
if str(BACKEND_DIR) not in sys.path:
    sys.path.insert(0, str(BACKEND_DIR))

from app.eval.importer import (
    DEFAULT_EVIDENCE_ROOT,
    DEFAULT_HOLDOUT_PATH,
    verify_real_sealed_t4_evidence,
)


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Verify real historical Stage 2.4C sealed T4 evidence (fails loud if missing or tampered)."
    )
    parser.add_argument(
        "--evidence-root",
        type=Path,
        default=DEFAULT_EVIDENCE_ROOT,
        help="Path to sealed stage24 evidence root containing t4_real_eval/ and t4_judge_closure/",
    )
    parser.add_argument(
        "--holdout-path",
        type=Path,
        default=DEFAULT_HOLDOUT_PATH,
        help="Path to holdout_v1.json",
    )
    args = parser.parse_args()
    summary = verify_real_sealed_t4_evidence(
        evidence_root=args.evidence_root,
        holdout_path=args.holdout_path,
    )
    print(json.dumps(summary, indent=2, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
