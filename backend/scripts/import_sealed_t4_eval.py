"""Controlled CLI to idempotently import sealed Stage 2.4C T4 evaluation records into PG16.

Usage:
    python scripts/import_sealed_t4_eval.py --team-id team-alpha
"""

from __future__ import annotations

import argparse
import asyncio
import json
from pathlib import Path
import sys

BACKEND_DIR = Path(__file__).resolve().parents[1]
if str(BACKEND_DIR) not in sys.path:
    sys.path.insert(0, str(BACKEND_DIR))

from app.config import get_settings
from app.db.session import build_engine_and_sessionmaker
from app.eval.importer import import_sealed_t4_eval


async def _run(team_id: str, database_url: str | None) -> int:
    settings = get_settings()
    engine, session_factory = build_engine_and_sessionmaker(database_url or settings.database_url)
    try:
        res = await import_sealed_t4_eval(session_factory, team_id=team_id)
        print(json.dumps(res, indent=2, ensure_ascii=False))
        return 0
    finally:
        await engine.dispose()


def main() -> int:
    parser = argparse.ArgumentParser(description="Import sealed Stage 2.4C T4 evaluation runs idempotently.")
    parser.add_argument("--team-id", required=True, help="Target tenant team_id owning the imported runs")
    parser.add_argument("--database-url", default=None, help="Optional override async PostgreSQL URL")
    args = parser.parse_args()
    return asyncio.run(_run(args.team_id, args.database_url))


if __name__ == "__main__":
    raise SystemExit(main())
