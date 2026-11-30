"""One-command local LIVE verification for Academy Guidance A2A Adapter (eie-neo4j + eie-advisor).

Reads GUIDANCE_NEO4J_URI / GUIDANCE_NEO4J_USER / GUIDANCE_NEO4J_PASSWORD /
GUIDANCE_RAG_HEALTH_URL / GUIDANCE_RAG_METRICS_URL from local `.env` (never prints secrets),
runs an in-process ADAPTER_MODE=live FastAPI adapter, and verifies:
  1. Agent Card discovery (`GET /.well-known/agent.json`)
  2. Read-only `diagnose_neo4j_cypher` against live Neo4j
  3. Read-only `diagnose_rag_pipeline` against live eie-advisor
  4. Fail-Closed `REJECTED` on undeclared write skill (`drop_neo4j_database`)

Usage:
    python scripts/verify_live_guidance_a2a.py
"""

from __future__ import annotations

import asyncio
import importlib.util
import json
import os
from pathlib import Path
import sys

import httpx

REPO_ROOT = Path(__file__).resolve().parents[1]
BACKEND_DIR = REPO_ROOT / "backend"
ADAPTER_APP_PATH = REPO_ROOT / "adapters" / "guidance_a2a_adapter" / "app.py"
if str(BACKEND_DIR) not in sys.path:
    sys.path.insert(0, str(BACKEND_DIR))

from app.a2a.client import A2AClient  # noqa: E402
from app.a2a.models import A2ATaskRequest  # noqa: E402


def _load_dotenv_if_present() -> None:
    env_file = REPO_ROOT / ".env"
    if not env_file.exists():
        return
    for raw_line in env_file.read_text(encoding="utf-8").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, val = line.split("=", 1)
        key = key.strip()
        val = val.strip().strip('"').strip("'")
        if key and key not in os.environ:
            os.environ[key] = val


def _load_adapter_module():
    mod_name = "guidance_a2a_adapter_live"
    if mod_name in sys.modules:
        return sys.modules[mod_name]
    spec = importlib.util.spec_from_file_location(mod_name, ADAPTER_APP_PATH)
    assert spec and spec.loader
    mod = importlib.util.module_from_spec(spec)
    sys.modules[mod_name] = mod
    spec.loader.exec_module(mod)
    return mod


async def main() -> None:
    _load_dotenv_if_present()
    adapter_mod = _load_adapter_module()

    neo4j_uri = os.environ.get("GUIDANCE_NEO4J_URI", "").strip()
    neo4j_user = os.environ.get("GUIDANCE_NEO4J_USER", "neo4j").strip()
    neo4j_password = os.environ.get("GUIDANCE_NEO4J_PASSWORD", "")
    rag_health_url = os.environ.get("GUIDANCE_RAG_HEALTH_URL", "").strip()
    rag_metrics_url = os.environ.get("GUIDANCE_RAG_METRICS_URL", "").strip()

    print("=== Phase 8.2 Track B: Live Academy Guidance A2A Verification ===")
    print(f"  GUIDANCE_NEO4J_URI       : {neo4j_uri or '(not set)'}")
    print(f"  GUIDANCE_NEO4J_USER      : {neo4j_user}")
    print(f"  GUIDANCE_NEO4J_PASSWORD  : {'***' if neo4j_password else '(empty)'}")
    print(f"  GUIDANCE_RAG_HEALTH_URL  : {rag_health_url or '(not set)'}")
    print(f"  GUIDANCE_RAG_METRICS_URL : {rag_metrics_url or '(not set)'}")
    print()

    adapter_app = adapter_mod.create_adapter_app(
        adapter_mode="live",
        neo4j_uri=neo4j_uri,
        neo4j_user=neo4j_user,
        neo4j_password=neo4j_password,
        rag_health_url=rag_health_url,
        rag_metrics_url=rag_metrics_url,
    )
    client = A2AClient(transport=httpx.ASGITransport(app=adapter_app))
    peer_url = "http://guidance-live.local"

    card = await client.discover_agent_card(peer_url, use_cache=False)
    print(f"[1/4] Agent Card Discovered: {card.name} v{card.version} (skills={[s.id for s in card.skills]})")

    neo4j_resp = await client.send_task(
        peer_url,
        A2ATaskRequest(
            task_id="verify-live-neo4j",
            skill_id="diagnose_neo4j_cypher",
            input={"service_name": "eie-neo4j"},
            metadata={"incident_id": "local-live-verify"},
        ),
    )
    print(f"[2/4] Neo4j LIVE Diagnosis (state={neo4j_resp.state}):")
    print(json.dumps(neo4j_resp.artifacts, ensure_ascii=False, indent=2))

    rag_resp = await client.send_task(
        peer_url,
        A2ATaskRequest(
            task_id="verify-live-rag",
            skill_id="diagnose_rag_pipeline",
            input={"service_name": "eie-advisor"},
            metadata={"incident_id": "local-live-verify"},
        ),
    )
    print(f"[3/4] eie-advisor RAG LIVE Diagnosis (state={rag_resp.state}):")
    print(json.dumps(rag_resp.artifacts, ensure_ascii=False, indent=2))

    rej_resp = await client.send_task(
        peer_url,
        A2ATaskRequest(
            task_id="verify-fail-closed-reject",
            skill_id="drop_neo4j_database",
            input={},
            metadata={"incident_id": "local-live-verify"},
        ),
    )
    print(f"[4/4] Fail-Closed Undeclared Write Skill -> state={rej_resp.state}, error={rej_resp.error}")
    assert rej_resp.state == "REJECTED", "Expected Fail-Closed REJECTED state!"
    print("\n[OK] Live Academy Guidance A2A verification completed.")


if __name__ == "__main__":
    asyncio.run(main())
