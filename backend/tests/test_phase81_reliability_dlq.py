"""Phase 8.1 tests: Redis AOF config, Outbox half-failure idempotency, poison-pill DLQ, and Fail-Closed replay."""

from __future__ import annotations

from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from asgi_lifespan import LifespanManager
import httpx
import pytest
from sqlalchemy import func, select, update
import yaml

from app.agents.llm import MockLLMProvider
from app.agents.orchestrator import AgentWorker, AIOpsOrchestrator
from app.agents.reliability import OutboxRelay
from app.agents.tools import ToolRegistry
from app.agents.trajectory_consumer import TrajectoryStreamConsumer
from app.config import Settings
from app.db.models import AgentTask, IncidentTrajectory, OutboxEvent
from app.db.repositories import get_incident_full, list_trace_events
from app.main import create_app
from app.observability.metrics import render_prometheus_metrics
from app.skills.loader import SkillRegistry

REPO_ROOT = Path(__file__).resolve().parents[2]
SKILLS_DIR = Path(__file__).resolve().parents[1] / "skills"


@pytest.mark.asyncio
async def test_outbox_half_failure_redelivery_strictly_idempotent_and_zero_xpending(
    pg_engine_and_factory,
    redis_bus,
) -> None:
    """① Outbox writes to Redis Stream, PG commit fails -> second redelivery produces zero duplicate trajectories & XPENDING == 0."""
    _, session_factory = pg_engine_and_factory
    relay = OutboxRelay(session_factory=session_factory, redis_bus=redis_bus, max_retries=5)
    consumer = TrajectoryStreamConsumer(
        session_factory=session_factory,
        redis_bus=redis_bus,
        consumer_name="phase81-idempotent-archiver",
        outbox_relay=relay,
    )
    await consumer.initialize()
    orch = AIOpsOrchestrator(
        session_factory=session_factory,
        redis_bus=redis_bus,
        skill_registry=SkillRegistry(SKILLS_DIR),
        tool_registry=ToolRegistry(execution_mode="mock"),
        llm_provider=MockLLMProvider(),
        outbox_relay=relay,
        trajectory_consumer=consumer,
    )
    worker = AgentWorker(orch, worker_id="phase81-worker", trajectory_consumer=None)

    inc = await orch.inject_incident(fault_type="db_connection_pool_exhausted")
    await worker.run_until_quiescent()
    await orch.approve_remediation(inc.id, approved_by="sre-81")
    await worker.run_until_quiescent()

    # Locate the PENDING HIGH_RISK_EXECUTED outbox row
    async with session_factory() as sess:
        hre_row = (
            await sess.execute(
                select(OutboxEvent).where(
                    OutboxEvent.incident_id == inc.id,
                    OutboxEvent.event_type == "HIGH_RISK_EXECUTED",
                )
            )
        ).scalar_one()
        hre_payload = dict(hre_row.payload)
        hre_id = hre_row.id

    # Simulate half-failure: Redis XADD succeeded BEFORE PG commit rolled back, so row stays PENDING.
    await redis_bus.publish_trace_event(inc.id, hre_payload)

    # Normal OutboxRelay now drains the still-PENDING row -> produces a duplicate stream delivery!
    await relay.drain()
    async with session_factory() as sess:
        reloaded_row = (
            await sess.execute(select(OutboxEvent).where(OutboxEvent.id == hre_id))
        ).scalar_one()
    assert reloaded_row.status == "PUBLISHED"

    # Consumer drains BOTH duplicate deliveries of HIGH_RISK_EXECUTED.
    await consumer.drain_until_empty()
    await relay.drain()

    async with session_factory() as sess:
        traj_count = int(
            (
                await sess.execute(
                    select(func.count(IncidentTrajectory.id)).where(
                        IncidentTrajectory.incident_id == inc.id
                    )
                )
            ).scalar_one()
        )
        detail = await get_incident_full(sess, inc.id)
        traces = await list_trace_events(sess, inc.id)

    assert traj_count == 1
    assert detail is not None and detail.status == "RESOLVED"
    assert sum(1 for t in traces if t.event_type == "TRAJECTORY_ARCHIVED") == 1

    pending_info = await redis_bus.redis.xpending(consumer.stream_key, consumer.group_name)
    assert pending_info["pending"] == 0


@pytest.mark.asyncio
async def test_poison_pill_outbox_event_routed_to_dlq_without_blocking_healthy_batch(
    pg_engine_and_factory,
    redis_bus,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """② Poison-pill OutboxEvent exhausts retries -> DEAD_LETTER + metrics bump, without blocking healthy events."""
    _, session_factory = pg_engine_and_factory
    relay = OutboxRelay(
        session_factory=session_factory,
        redis_bus=redis_bus,
        base_backoff_seconds=0.0,
        max_backoff_seconds=0.0,
        max_retries=2,
    )
    orch = AIOpsOrchestrator(
        session_factory=session_factory,
        redis_bus=redis_bus,
        skill_registry=SkillRegistry(SKILLS_DIR),
        tool_registry=ToolRegistry(execution_mode="mock"),
        llm_provider=MockLLMProvider(),
        outbox_relay=relay,
    )

    inc_poison = await orch.inject_incident(fault_type="db_connection_pool_exhausted")
    inc_healthy = await orch.inject_incident(fault_type="redis_hotkey_cache_breakdown")

    orig_publish = redis_bus.publish_trace_event

    async def flaky_publish(incident_id, event_payload: dict[str, Any]):
        if incident_id == inc_poison.id:
            raise ValueError("Poison-pill serialization error")
        return await orig_publish(incident_id, event_payload)

    monkeypatch.setattr(redis_bus, "publish_trace_event", flaky_publish)

    # First pass: poison fails (retry 1/2), healthy event in the same batch MUST still publish!
    published_1 = await relay.relay_once()
    assert published_1 >= 1

    # Second pass: poison hits max_retries=2 -> transitions to DEAD_LETTER
    await relay.relay_once()

    async with session_factory() as sess:
        poison_row = (
            await sess.execute(
                select(OutboxEvent).where(OutboxEvent.incident_id == inc_poison.id)
            )
        ).scalar_one()
        healthy_row = (
            await sess.execute(
                select(OutboxEvent).where(OutboxEvent.incident_id == inc_healthy.id)
            )
        ).scalar_one()

    assert poison_row.status == "DEAD_LETTER"
    assert poison_row.retry_count == 2
    assert poison_row.dead_lettered_at is not None
    assert "Poison-pill" in (poison_row.dead_letter_reason or "")
    assert healthy_row.status == "PUBLISHED"

    metrics_bytes, _ = render_prometheus_metrics()
    metrics_text = metrics_bytes.decode("utf-8")
    assert 'aiops_dlq_events_total{source="outbox"}' in metrics_text


@pytest.mark.asyncio
async def test_dlq_list_and_replay_rbac_401_403_and_safe_readonly_replay(
    pg_engine_and_factory,
    redis_client,
) -> None:
    """③ DLQ API enforces 401/403 RBAC; SRE_APPROVER can list and replay safe read-only DLQ items."""
    _, session_factory = pg_engine_and_factory
    settings = Settings(
        enable_fault_injection=True,
        auto_init_db=False,
        embedded_workers=False,
    )
    app = create_app(
        settings=settings,
        database_url=settings.test_database_url,
        redis_url=settings.test_redis_url,
    )

    viewer_headers = {"Authorization": f"Bearer {settings.rbac_viewer_token}"}
    approver_headers = {"Authorization": f"Bearer {settings.rbac_approver_token}"}

    async with LifespanManager(app):
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://testserver"
        ) as client:
            created = await client.post(
                "/api/v1/incidents/inject",
                json={"fault_type": "db_connection_pool_exhausted"},
                headers=viewer_headers,
            )
            assert created.status_code == 201
            incident_id = created.json()["id"]

            # Put the read-only COORDINATOR task and its OutboxEvent into DEAD_LETTER
            now = datetime.now(timezone.utc)
            async with session_factory() as sess:
                async with sess.begin():
                    task = (
                        await sess.execute(
                            select(AgentTask).where(AgentTask.incident_id == incident_id)
                        )
                    ).scalar_one()
                    task.status = "DEAD_LETTER"
                    task.attempt_count = 3
                    task.error_message = "Simulated worker crash"
                    task.dead_letter_reason = "Exhausted 3/3 retries"
                    task.dead_lettered_at = now
                    task_id = str(task.id)

                    outbox = (
                        await sess.execute(
                            select(OutboxEvent).where(OutboxEvent.incident_id == incident_id)
                        )
                    ).scalar_one()
                    outbox.status = "DEAD_LETTER"
                    outbox.retry_count = 5
                    outbox.last_error = "Simulated relay failure"
                    outbox.dead_letter_reason = "Exhausted 5/5 retries"
                    outbox.dead_lettered_at = now
                    outbox_id = str(outbox.id)

            # 1. Anonymous -> 401
            assert (await client.get("/api/v1/reliability/dlq")).status_code == 401
            assert (
                await client.post(f"/api/v1/reliability/dlq/task/{task_id}/replay")
            ).status_code == 401

            # 2. VIEWER -> 403 RBAC_FORBIDDEN
            assert (
                await client.get("/api/v1/reliability/dlq", headers=viewer_headers)
            ).status_code == 403
            assert (
                await client.post(
                    f"/api/v1/reliability/dlq/task/{task_id}/replay",
                    headers=viewer_headers,
                )
            ).status_code == 403

            # 3. SRE_APPROVER -> lists both DLQ items
            dlq_resp = await client.get("/api/v1/reliability/dlq", headers=approver_headers)
            assert dlq_resp.status_code == 200
            dlq_data = dlq_resp.json()
            assert dlq_data["total"] == 2
            assert {item["item_type"] for item in dlq_data["items"]} == {"outbox", "task"}

            # 4. SRE_APPROVER replays both safe items
            r_task = await client.post(
                f"/api/v1/reliability/dlq/task/{task_id}/replay",
                headers=approver_headers,
            )
            assert r_task.status_code == 200
            assert r_task.json()["new_status"] == "QUEUED"

            r_outbox = await client.post(
                f"/api/v1/reliability/dlq/outbox/{outbox_id}/replay",
                headers=approver_headers,
            )
            assert r_outbox.status_code == 200
            assert r_outbox.json()["new_status"] == "PENDING"

            async with session_factory() as sess:
                traces = await list_trace_events(sess, created.json()["id"])
            assert sum(1 for t in traces if t.event_type == "DLQ_REPLAY_TRIGGERED") == 2


@pytest.mark.asyncio
async def test_dlq_replay_blocked_fail_closed_409_when_remediation_side_effect_exists(
    pg_engine_and_factory,
    redis_client,
) -> None:
    """④ Replaying a DLQ item linked to an already executed/simulated/verified remediation MUST fail closed with 409."""
    _, session_factory = pg_engine_and_factory
    settings = Settings(
        enable_fault_injection=True,
        auto_init_db=False,
        embedded_workers=False,
    )
    app = create_app(
        settings=settings,
        database_url=settings.test_database_url,
        redis_url=settings.test_redis_url,
    )
    approver_headers = {"Authorization": f"Bearer {settings.rbac_approver_token}"}

    async with LifespanManager(app):
        orch: AIOpsOrchestrator = app.state.orchestrator
        worker = AgentWorker(orch, worker_id="phase81-side-effect-worker")

        inc = await orch.inject_incident(fault_type="db_connection_pool_exhausted")
        await worker.run_until_quiescent()
        await orch.approve_remediation(inc.id, approved_by="sre-81")
        await worker.run_until_quiescent()

        # Simulate a dead-lettered EXECUTOR task & outbox event AFTER remediation already ran.
        now = datetime.now(timezone.utc)
        async with session_factory() as sess:
            async with sess.begin():
                exec_task = (
                    await sess.execute(
                        select(AgentTask).where(
                            AgentTask.incident_id == inc.id,
                            AgentTask.agent_role == "EXECUTOR",
                        )
                    )
                ).scalar_one()
                exec_task.status = "DEAD_LETTER"
                exec_task.dead_letter_reason = "Simulated post-execution DLQ"
                exec_task.dead_lettered_at = now
                exec_task_id = str(exec_task.id)

        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://testserver"
        ) as client:
            resp = await client.post(
                f"/api/v1/reliability/dlq/task/{exec_task_id}/replay",
                headers=approver_headers,
            )
            assert resp.status_code == 409
            assert resp.json()["detail"]["code"] == "REPLAY_BLOCKED_SIDE_EFFECT_EXISTS"

        # Confirm task stayed DEAD_LETTER (never re-queued) and audit trace was recorded.
        async with session_factory() as sess:
            reloaded = (
                await sess.execute(select(AgentTask).where(AgentTask.id == exec_task_id))
            ).scalar_one()
            traces = await list_trace_events(sess, inc.id)
        assert reloaded.status == "DEAD_LETTER"
        assert any(t.event_type == "REPLAY_BLOCKED_SIDE_EFFECT_EXISTS" for t in traces)


def test_redis_aof_persistence_enabled_in_prod_compose() -> None:
    """⑤ docker-compose.prod.yml MUST enable Redis 7 AOF persistence + named data volume."""
    compose_path = REPO_ROOT / "docker-compose.prod.yml"
    data = yaml.safe_load(compose_path.read_text(encoding="utf-8"))
    redis_svc = data["services"]["redis"]

    cmd = redis_svc.get("command", [])
    cmd_str = " ".join(cmd) if isinstance(cmd, list) else str(cmd)
    assert "--appendonly yes" in cmd_str
    assert "--appendfsync everysec" in cmd_str

    vols = redis_svc.get("volumes", [])
    assert any("redis_data:/data" in str(v) for v in vols)
    assert "redis_data" in (data.get("volumes") or {})
