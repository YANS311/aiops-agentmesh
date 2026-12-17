"""Phase 8.8 Round 4 — Batch 4 (P1/P2):
1. Server-side SSE terminal PostgreSQL backfill before emitting `complete` (when Redis Relay lags).
2. Server-side SSE MUST NOT falsely emit `complete` if PostgreSQL terminal backfill fails.
3. Empty-target approval block keeps `incident.status == "NEEDS_HUMAN_REVIEW"`,
   `blackboard["stage"] == "NEEDS_HUMAN_REVIEW"`, and clears executable proposal.
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import httpx
import pytest
from asgi_lifespan import LifespanManager
from sqlalchemy import select

from app.agents.llm import MockLLMProvider
from app.agents.orchestrator import AgentWorker, AIOpsOrchestrator
from app.agents.tools import ToolRegistry
from app.config import Settings, get_settings
from app.db.models import AgentTask, Incident
from app.db.repositories import append_trace_event, get_incident_full
from app.main import create_app
from app.skills.loader import SkillRegistry

SKILLS_DIR = Path(__file__).resolve().parents[1] / "skills"


class _DelayedRelayRedisBus:
    """Simulates a Redis bus where Outbox Relay has NOT yet published the final Trace
    when the incident transitions to a terminal status in PostgreSQL.
    """

    def __init__(self, on_first_read_cb):
        self._on_first_read_cb = on_first_read_cb
        self.read_calls = 0

    async def ensure_consumer_group(self, stream_key: str, group_name: str, start_id: str = "0") -> None:
        return None

    async def destroy_consumer_group(self, stream_key: str, group_name: str) -> None:
        return None

    async def read_group(
        self, stream_key: str, group_name: str, consumer_name: str, count: int = 50, block_ms: int | None = 1000
    ) -> list[tuple[str, dict[str, Any]]]:
        self.read_calls += 1
        if self.read_calls == 1 and self._on_first_read_cb is not None:
            await self._on_first_read_cb()
        # Simulate Relay lag: Redis stream has NOT received the newly persisted PG trace yet!
        return []

    async def ack(self, stream_key: str, group_name: str, *entry_ids: str) -> int:
        return len(entry_ids)


def _parse_sse_frames(raw_text: str) -> tuple[list[int], int]:
    trace_ids: list[int] = []
    completes = 0
    for block in raw_text.replace("\r\n", "\n").split("\n\n"):
        if not block.strip():
            continue
        ev_name = "message"
        data_lines: list[str] = []
        for line in block.split("\n"):
            if line.startswith("event:"):
                ev_name = line[6:].strip()
            elif line.startswith("data:"):
                data_lines.append(line[5:].strip())
        if ev_name == "trace" and data_lines:
            trace_ids.append(int(json.loads("\n".join(data_lines))["id"]))
        elif ev_name == "complete":
            completes += 1
    return trace_ids, completes


@pytest.mark.asyncio
@pytest.mark.parametrize("terminal_status", ["NEEDS_HUMAN_REVIEW", "FAILED"])
async def test_b4_sse_backfills_missed_pg_traces_before_complete_when_relay_lags(
    pg_engine_and_factory,
    terminal_status: str,
) -> None:
    _, session_factory = pg_engine_and_factory
    base_cfg = get_settings()
    settings = Settings(
        _env_file=None,
        database_url=base_cfg.test_database_url,
        redis_url=base_cfg.test_redis_url,
        llm_provider="mock",
        tool_execution_mode="mock",
        auto_init_db=False,
        embedded_workers=False,
        rbac_viewer_token="b4-viewer-token",
        rbac_approver_token="b4-approver-token",
        alertmanager_webhook_secret="b4-webhook-secret",
    )
    app = create_app(settings=settings, start_worker=False, auto_init_db=False)

    async with LifespanManager(app):
        # Create an OPEN incident with initial Trace #1
        async with session_factory() as sess:
            async with sess.begin():
                inc = Incident(
                    title=f"SSE backfill {terminal_status}",
                    severity="P1",
                    service_name="order-ledger",
                    fault_type="slow_sql_lock_contention",
                    status="OPEN",
                    alert_payload={},
                    blackboard={},
                )
                sess.add(inc)
                await sess.flush()
                t1 = await append_trace_event(
                    sess,
                    incident_id=inc.id,
                    agent_role="COORDINATOR",
                    event_type="INCIDENT_CREATED",
                    risk_tier="READ_ONLY",
                    summary="initial trace",
                    payload={},
                )
                inc_id = inc.id
                t1_id = t1.id

        t2_holder: list[int] = []

        async def _commit_terminal_and_final_trace() -> None:
            async with session_factory() as s2:
                async with s2.begin():
                    row = (await s2.execute(select(Incident).where(Incident.id == inc_id))).scalar_one()
                    row.status = terminal_status
                    t2 = await append_trace_event(
                        s2,
                        incident_id=inc_id,
                        agent_role="CONSENSUS_ARBITER",
                        event_type="CONSENSUS_CONFLICT_ALERT",
                        risk_tier="HIGH_RISK_WRITE",
                        summary="final terminal trace not yet relayed to Redis",
                        payload={},
                    )
                    t2_holder.append(t2.id)

        # Swap app.state.redis_bus with delayed-relay stub
        app.state.redis_bus = _DelayedRelayRedisBus(_commit_terminal_and_final_trace)

        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as client:
            resp = await client.get(
                f"/api/v1/incidents/{inc_id}/events",
                headers={"Authorization": f"Bearer {settings.rbac_viewer_token}"},
            )
            assert resp.status_code == 200
            sse_ids, completes = _parse_sse_frames(resp.text)

        assert len(t2_holder) == 1
        assert sse_ids == [t1_id, t2_holder[0]], (
            f"SSE missed PG trace {t2_holder[0]} before complete! Got sse_ids={sse_ids}"
        )
        assert completes == 1


@pytest.mark.asyncio
async def test_b4_empty_target_approval_block_keeps_blackboard_stage_and_proposal_consistent(
    pg_engine_and_factory,
    redis_bus,
) -> None:
    """When empty eligible targets block approval creation:
    - incident.status MUST be NEEDS_HUMAN_REVIEW;
    - blackboard['stage'] MUST be NEEDS_HUMAN_REVIEW (NOT stale PENDING_APPROVAL!);
    - blackboard.get('remediation_proposal') MUST be None (no stale executable proposal);
    - blackboard.get('approval_blocked_reason') MUST be preserved.
    """
    _, session_factory = pg_engine_and_factory
    registry = ToolRegistry(
        execution_mode="live",
        enable_live_remediation=False,
        live_remediation_allowed_app_name="b4_unmatched_app",
    )
    orch = AIOpsOrchestrator(
        session_factory=session_factory,
        redis_bus=redis_bus,
        skill_registry=SkillRegistry(SKILLS_DIR),
        tool_registry=registry,
        llm_provider=MockLLMProvider(),
    )
    inc = await orch.inject_incident(
        fault_type="slow_sql_lock_contention",
        service_name="order-ledger",
    )
    async with session_factory() as sess:
        async with sess.begin():
            row = (await sess.execute(select(Incident).where(Incident.id == inc.id))).scalar_one()
            row.blackboard = {
                "evidence": {
                    "db_diagnostics": {
                        "mode": "live",
                        "evidence_source": "LIVE",
                        "probe_available": True,
                        "database_instance": "127.0.0.1:5436",
                        "database_name": "aiops_mesh_test",
                        "waiting_locks": 1,
                        "blocking_pids": [99999],
                        "candidate_targets": [],
                    },
                    "log_diagnostics": {
                        "mode": "live",
                        "evidence_source": "LIVE",
                        "probe_available": False,
                        "log_source_available": False,
                        "entries": [],
                    },
                }
            }
            for ct in (
                await sess.execute(
                    select(AgentTask).where(
                        AgentTask.incident_id == inc.id,
                        AgentTask.agent_role == "COORDINATOR",
                    )
                )
            ).scalars().all():
                ct.status = "COMPLETED"
            sess.add(
                AgentTask(
                    incident_id=inc.id,
                    agent_role="REMEDIATION",
                    step_order=30,
                    action_type="REMEDIATION_PLAN",
                    status="QUEUED",
                    input_payload={"skill_id": "skill.pg16.lock_contention"},
                )
            )

    worker = AgentWorker(orch, worker_id="b4-empty-stage-worker")
    await worker.run_until_quiescent()

    async with session_factory() as sess:
        final = await get_incident_full(sess, inc.id)
    assert final is not None
    assert final.status == "NEEDS_HUMAN_REVIEW"
    assert final.approval is None
    bb = final.blackboard or {}
    assert bb.get("stage") == "NEEDS_HUMAN_REVIEW", f"Stale blackboard.stage={bb.get('stage')!r}!"
    assert bb.get("remediation_proposal") is None, "Stale executable remediation_proposal must be cleared!"
    assert bb.get("approval_blocked_reason")
