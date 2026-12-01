"""Phase 8.3 CI tests: Concurrent 20x dedup storm, lease reclaim + Fencing Token rejection, Outbox recovery."""

from __future__ import annotations

import asyncio
from pathlib import Path

from asgi_lifespan import LifespanManager
import httpx
import pytest
from redis.exceptions import RedisError
from sqlalchemy import func, select

from app.agents.llm import MockLLMProvider
from app.agents.orchestrator import AgentWorker, AIOpsOrchestrator
from app.agents.reliability import LeaseWatchdog, OutboxRelay
from app.agents.tools import ToolRegistry
from app.agents.trajectory_consumer import TrajectoryStreamConsumer
from app.config import Settings
from app.db.models import AgentTask, Incident, IncidentTrajectory, OutboxEvent
from app.db.repositories import claim_next_queued_task, get_incident_full, list_trace_events
from app.main import create_app
from app.skills.loader import SkillRegistry

SKILLS_DIR = Path(__file__).resolve().parents[1] / "skills"


@pytest.mark.asyncio
async def test_concurrent_20_duplicate_fingerprint_webhooks_create_exactly_one_incident(
    pg_engine_and_factory,
    redis_client,
) -> None:
    """① 20 concurrent identical-fingerprint webhooks -> 0 HTTP 500s, exactly 1 Incident with dedup_count=20."""
    _, session_factory = pg_engine_and_factory
    secret = "phase83-storm-bearer-secret"
    settings = Settings(
        alertmanager_webhook_secret=secret,
        auto_init_db=False,
        embedded_workers=False,
    )
    app = create_app(
        settings=settings,
        database_url=settings.test_database_url,
        redis_url=settings.test_redis_url,
    )
    shared_fp = "fp-phase83-storm-20x"
    payload = {
        "version": "4",
        "status": "firing",
        "receiver": "phase83-storm-test",
        "alerts": [
            {
                "status": "firing",
                "fingerprint": shared_fp,
                "labels": {
                    "alertname": "PG16StormDedup",
                    "severity": "critical",
                    "service": "payment-core",
                    "fault_type": "db_connection_pool_exhausted",
                },
                "annotations": {"summary": "Concurrent 20x duplicate fingerprint storm"},
            }
        ],
    }

    async with LifespanManager(app):
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://testserver"
        ) as client:
            responses = await asyncio.gather(
                *(
                    client.post(
                        "/api/v1/webhooks/alertmanager",
                        json=payload,
                        headers={"Authorization": f"Bearer {secret}"},
                    )
                    for _ in range(20)
                )
            )

    assert all(r.status_code == 200 for r in responses)
    actions = [r.json()["results"][0]["action"] for r in responses]
    assert actions.count("created") == 1
    assert actions.count("deduplicated") == 19

    async with session_factory() as sess:
        rows = (
            await sess.execute(select(Incident).where(Incident.alert_fingerprint == shared_fp))
        ).scalars().all()
    assert len(rows) == 1
    assert rows[0].dedup_count == 20


@pytest.mark.asyncio
async def test_worker_crash_reclaim_and_fencing_token_rejects_stale_worker_write(
    pg_engine_and_factory,
    redis_bus,
) -> None:
    """② Stale worker lease expires -> Watchdog reclaims -> New worker wins -> Stale worker write is fenced."""
    _, session_factory = pg_engine_and_factory
    relay = OutboxRelay(session_factory=session_factory, redis_bus=redis_bus)
    orch = AIOpsOrchestrator(
        session_factory=session_factory,
        redis_bus=redis_bus,
        skill_registry=SkillRegistry(SKILLS_DIR),
        tool_registry=ToolRegistry(execution_mode="mock"),
        llm_provider=MockLLMProvider(),
        outbox_relay=relay,
        lease_seconds=0.25,
    )
    watchdog = LeaseWatchdog(orch, interval_seconds=60)
    new_worker = AgentWorker(orch, worker_id="worker-new-healthy")

    inc = await orch.inject_incident(fault_type="db_connection_pool_exhausted")

    # 1. Old worker claims COORDINATOR with short lease and freezes (simulating SIGKILL / GC pause)
    async with session_factory() as sess:
        async with sess.begin():
            stale_task = await claim_next_queued_task(sess, "worker-old-crashed", lease_seconds=0.15)
            assert stale_task is not None
            stale_task_id = stale_task.id
            assert stale_task.attempt_count == 1

    # 2. Lease expires -> Watchdog reclaims and requeues
    await asyncio.sleep(0.25)
    requeued, dead_lettered = await watchdog.reclaim_expired_leases()
    assert (requeued, dead_lettered) == (1, 0)

    # 3. Healthy new worker claims (attempt_count increments to 2) and drives incident to PENDING_APPROVAL
    await new_worker.run_until_quiescent()

    async with session_factory() as sess:
        before_traces = await list_trace_events(sess, inc.id)
        before_task = (
            await sess.execute(select(AgentTask).where(AgentTask.id == stale_task_id))
        ).scalar_one()
    assert before_task.status == "COMPLETED"
    assert before_task.attempt_count == 2
    assert before_task.lease_owner == "worker-new-healthy"

    # 4. Stale old worker wakes up and attempts to commit -> Fencing MUST reject with False!
    committed = await orch.execute_claimed_task(stale_task_id, "worker-old-crashed")
    assert committed is False

    async with session_factory() as sess:
        after_traces = await list_trace_events(sess, inc.id)
        after_inc = await get_incident_full(sess, inc.id)
    assert len(after_traces) == len(before_traces)
    assert after_inc is not None and after_inc.status == "PENDING_APPROVAL"


@pytest.mark.asyncio
async def test_outbox_backlog_relay_interruption_recovery_and_zero_xpending(
    pg_engine_and_factory,
    redis_bus,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """③ Mid-backlog OutboxRelay interruption -> restart drains all events -> zero duplicate archives & XPENDING == 0."""
    _, session_factory = pg_engine_and_factory
    relay_before = OutboxRelay(
        session_factory=session_factory,
        redis_bus=redis_bus,
        base_backoff_seconds=0.0,
        max_backoff_seconds=0.0,
        max_retries=5,
    )
    consumer = TrajectoryStreamConsumer(
        session_factory=session_factory,
        redis_bus=redis_bus,
        consumer_name="phase83-recovery-archiver",
        outbox_relay=relay_before,
    )
    await consumer.initialize()
    orch = AIOpsOrchestrator(
        session_factory=session_factory,
        redis_bus=redis_bus,
        skill_registry=SkillRegistry(SKILLS_DIR),
        tool_registry=ToolRegistry(execution_mode="mock"),
        llm_provider=MockLLMProvider(),
        outbox_relay=None,
        trajectory_consumer=None,
    )
    # Create and execute 3 incidents through approval (worker-only, without draining outbox)
    # -> produces a real backlog of PENDING outbox events in PG16
    incident_ids = []
    for _ in range(3):
        inc = await orch.inject_incident(fault_type="db_connection_pool_exhausted")
        while await orch.process_one_task("phase83-worker"):
            pass
        await orch.approve_remediation(inc.id, approved_by="sre-83")
        while await orch.process_one_task("phase83-worker"):
            pass
        incident_ids.append(inc.id)

    backlog_before = await relay_before.pending_count()
    assert backlog_before >= 3

    # Simulate relay crash/interruption after publishing 2 events
    orig_publish = redis_bus.publish_trace_event
    calls = 0

    async def interrupt_after_two(incident_id, event_payload):
        nonlocal calls
        calls += 1
        if calls > 2:
            raise RedisError("Simulated relay SIGKILL / Redis disconnect")
        return await orig_publish(incident_id, event_payload)

    monkeypatch.setattr(redis_bus, "publish_trace_event", interrupt_after_two)
    await relay_before.relay_once()
    assert await relay_before.pending_count() > 0

    # Restore connectivity and start a fresh OutboxRelay instance (simulating container restart)
    monkeypatch.setattr(redis_bus, "publish_trace_event", orig_publish)
    relay_after = OutboxRelay(
        session_factory=session_factory,
        redis_bus=redis_bus,
        base_backoff_seconds=0.0,
        max_backoff_seconds=0.0,
        max_retries=5,
    )
    consumer.outbox_relay = relay_after

    await relay_after.drain()
    await consumer.drain_until_empty()
    await relay_after.drain()

    assert await relay_after.pending_count() == 0

    async with session_factory() as sess:
        for iid in incident_ids:
            detail = await get_incident_full(sess, iid)
            assert detail is not None and detail.status == "RESOLVED"
            cnt = int(
                (
                    await sess.execute(
                        select(func.count(IncidentTrajectory.id)).where(
                            IncidentTrajectory.incident_id == iid
                        )
                    )
                ).scalar_one()
            )
            assert cnt == 1

    pending_info = await redis_bus.redis.xpending(consumer.stream_key, consumer.group_name)
    assert pending_info["pending"] == 0
