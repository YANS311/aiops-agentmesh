"""Phase 8.8 Round 7 Batch 2 (P1): Post-Redis bounded same-window Loki query (Real PG16 + Redis7 + Worker E2E).

Verifies:
1. Full Worker E2E positive case:
   - Real PG16 + Real Redis7 + Time-filtering Loki HTTP MockTransport.
   - Worker runs COORDINATOR -> DB_DIAGNOSTICS (Redis sampling: 65 misses, 15 hits) ->
     LOG_DIAGNOSTICS (bounded [window_start, window_end] Loki query) -> REMEDIATION.
   - Reaches PENDING_APPROVAL with CONSENSUS_REACHED, 1 approval, 0 write executions.
2. Loki plain-text stream timestamp retains subsecond precision (33.500 inside [33.400, 33.600]).
3. Negative cases -> NEEDS_HUMAN_REVIEW, 0 approvals:
   - Log outside Redis window (before window_start)
   - Cross-service log inside window
   - Loki unavailable / timeout
   - Loki truncated result (exceeds limit)
   - Mixed sampling rounds (retry round mismatch)
4. Two concurrent Workers processing the same Incident -> exactly 1 approval (zero duplicates).
"""

from __future__ import annotations

import asyncio
from datetime import datetime, timezone
import json
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, urlparse
from uuid import uuid4

import httpx
import pytest
from sqlalchemy import select

from app.agents.consensus import evaluate_evidence_sufficiency
from app.agents.llm import MockLLMProvider
from app.agents.orchestrator import AgentWorker, AIOpsOrchestrator
from app.agents.tools import ToolRegistry
from app.db.models import AgentTask, Incident, RemediationApproval
from app.observability.clients import LokiClient
from app.skills.loader import SkillRegistry


def _dt_to_ns(dt: datetime) -> int:
    utc = dt.astimezone(timezone.utc)
    return int(utc.timestamp()) * 1_000_000_000 + utc.microsecond * 1_000


class _TimeFilteringLokiTransport:
    """Deterministic Loki /loki/api/v1/query_range HTTP transport that strictly filters by start/end/service."""

    def __init__(
        self,
        *,
        fail_with_503: bool = False,
        force_truncated_count: int = 0,
    ) -> None:
        self.events: list[tuple[int, str, str]] = []  # (ts_ns, service_name, line)
        self.queries: list[dict[str, Any]] = []
        self.fail_with_503 = fail_with_503
        self.force_truncated_count = force_truncated_count

    def push(self, dt: datetime, service_name: str, message: str) -> None:
        ts_ns = _dt_to_ns(dt)
        line = json.dumps(
            {
                "ts": dt.astimezone(timezone.utc).isoformat(),
                "level": "ERROR",
                "msg": message,
            }
        )
        self.events.append((ts_ns, service_name, line))

    def handler(self, request: httpx.Request) -> httpx.Response:
        parsed = urlparse(str(request.url))
        qs = parse_qs(parsed.query)
        q_str = (qs.get("query") or [""])[0]
        start_ns = int((qs.get("start") or ["0"])[0])
        end_ns = int((qs.get("end") or ["0"])[0])
        limit = int((qs.get("limit") or ["100"])[0])
        self.queries.append(
            {
                "query": q_str,
                "start_ns": start_ns,
                "end_ns": end_ns,
                "limit": limit,
            }
        )
        if self.fail_with_503:
            return httpx.Response(503, text="loki temporarily unavailable")

        if self.force_truncated_count > 0:
            # Emit `force_truncated_count` entries inside [start_ns, end_ns] to trigger truncation detection
            mid_ns = start_ns if end_ns <= start_ns else (start_ns + end_ns) // 2
            values = [
                [
                    str(mid_ns + i),
                    json.dumps(
                        {
                            "ts": datetime.fromtimestamp(
                                (mid_ns + i) / 1_000_000_000.0, tz=timezone.utc
                            ).isoformat(),
                            "level": "ERROR",
                            "msg": f"cache stampede on hotkey item:{i} causing origin fallback",
                        }
                    ),
                ]
                for i in range(min(self.force_truncated_count, limit))
            ]
            return httpx.Response(
                200,
                json={
                    "status": "success",
                    "data": {
                        "resultType": "streams",
                        "result": [
                            {
                                "stream": {"service_name": "catalog-gateway", "detected_level": "error"},
                                "values": values,
                            }
                        ],
                    },
                },
            )

        grouped: dict[str, list[list[str]]] = {}
        for ts_ns, svc, line in self.events:
            if f'service_name="{svc}"' not in q_str and 'service_name=~".+"' not in q_str:
                continue
            if start_ns <= ts_ns <= end_ns:
                grouped.setdefault(svc, []).append([str(ts_ns), line])

        result = [
            {
                "stream": {"service_name": svc, "detected_level": "error"},
                "values": vals[:limit],
            }
            for svc, vals in grouped.items()
        ]
        return httpx.Response(
            200,
            json={"status": "success", "data": {"resultType": "streams", "result": result}},
        )


def _build_live_orchestrator_and_worker(
    pg_engine_and_factory,
    redis_bus,
    loki_transport: _TimeFilteringLokiTransport,
) -> tuple[AIOpsOrchestrator, AgentWorker]:
    _, session_factory = pg_engine_and_factory
    skills_dir = Path(__file__).resolve().parents[1] / "skills"
    skill_registry = SkillRegistry(skills_dir)
    loki_client = LokiClient(
        base_url="http://mock-loki.local",
        transport=httpx.MockTransport(loki_transport.handler),
    )
    tool_registry = ToolRegistry(
        execution_mode="live",
        loki_client=loki_client,
        enable_live_remediation=False,
    )
    orch = AIOpsOrchestrator(
        session_factory=session_factory,
        redis_bus=redis_bus,
        skill_registry=skill_registry,
        tool_registry=tool_registry,
        llm_provider=MockLLMProvider(),
    )
    worker = AgentWorker(orch, worker_id=f"worker-r7-{uuid4().hex[:6]}")
    return orch, worker


async def _drive_redis_traffic_during_window(
    redis_client,
    loki_transport: _TimeFilteringLokiTransport,
    *,
    service_name: str,
    emit_in_window_log: bool = True,
    log_service_override: str | None = None,
) -> None:
    """Generate 15 real hits + 65 real misses in Redis 7 and push a timestamped log inside the window."""
    prefix = f"r7b2:{uuid4().hex[:8]}"
    hit_key = f"{prefix}:hit"
    await redis_client.set(hit_key, "1", ex=30)
    await asyncio.sleep(0.05)
    for _ in range(15):
        await redis_client.get(hit_key)
    for i in range(65):
        await redis_client.get(f"{prefix}:miss:{i}")
    if emit_in_window_log:
        loki_transport.push(
            datetime.now(timezone.utc),
            log_service_override or service_name,
            "cache stampede on hotkey catalog:flash_sale causing origin fallback",
        )


async def _drain_worker(orch: AIOpsOrchestrator, worker_id: str, max_steps: int = 12) -> None:
    for _ in range(max_steps):
        did_work = await orch.process_one_task(worker_id=worker_id)
        if not did_work:
            break


def test_r7_b2_loki_plaintext_timestamp_preserves_subsecond_precision() -> None:
    """Review precision counterexample: 33.500 inside [33.400, 33.600] must NOT truncate to 33.000Z."""
    payload = {
        "data": {
            "result": [
                {
                    "stream": {"service_name": "catalog-gateway", "detected_level": "error"},
                    "values": [
                        ["1797511274500000000", "plain text cache stampede origin fallback error"],
                    ],
                }
            ]
        }
    }
    entries = LokiClient._parse_streams(payload)
    assert len(entries) == 1
    ts_iso = entries[0].timestamp_iso
    assert ".500000" in ts_iso, f"Expected subsecond precision preserved, got {ts_iso!r}"


@pytest.mark.asyncio
async def test_r7_b2_worker_e2e_redis_then_bounded_loki_reaches_pending_approval(
    pg_engine_and_factory, redis_bus
) -> None:
    """Full Worker E2E positive case: DB_DIAGNOSTICS (Redis) -> LOG_DIAGNOSTICS (bounded Loki) -> PENDING_APPROVAL."""
    _, session_factory = pg_engine_and_factory
    loki_transport = _TimeFilteringLokiTransport()
    orch, worker = _build_live_orchestrator_and_worker(
        pg_engine_and_factory, redis_bus, loki_transport
    )

    incident = await orch.inject_incident(
        fault_type="redis_cache_stampede",
        service_name="catalog-gateway",
        title="R7 B2 E2E Redis stampede positive",
        severity="P1",
        alert_payload={"service_name": "catalog-gateway", "redis_sample_window_seconds": 0.25},
    )

    # Step 1: COORDINATOR
    assert await orch.process_one_task(worker_id=worker.worker_id) is True

    # Step 2: DB_DIAGNOSTICS (Redis sampling) concurrently with real Redis misses/hits & in-window log
    worker_task = asyncio.create_task(orch.process_one_task(worker_id=worker.worker_id))
    traffic_task = asyncio.create_task(
        _drive_redis_traffic_during_window(
            redis_bus.redis,
            loki_transport,
            service_name="catalog-gateway",
            emit_in_window_log=True,
        )
    )
    did_db, _ = await asyncio.gather(worker_task, traffic_task)
    assert did_db is True

    # Step 3+: LOG_DIAGNOSTICS (bounded Loki query) -> REMEDIATION
    await _drain_worker(orch, worker.worker_id, max_steps=10)

    async with session_factory() as sess:
        inc = (await sess.execute(select(Incident).where(Incident.id == incident.id))).scalar_one()
        tasks = (
            await sess.execute(
                select(AgentTask)
                .where(AgentTask.incident_id == incident.id)
                .order_by(AgentTask.step_order.asc(), AgentTask.created_at.asc())
            )
        ).scalars().all()
        approvals = (
            await sess.execute(
                select(RemediationApproval).where(RemediationApproval.incident_id == incident.id)
            )
        ).scalars().all()

    diag_roles = [t.agent_role for t in tasks if t.agent_role in {"DB_DIAGNOSTICS", "LOG_DIAGNOSTICS"}]
    assert diag_roles == ["DB_DIAGNOSTICS", "LOG_DIAGNOSTICS"], (
        f"Expected DB_DIAGNOSTICS before LOG_DIAGNOSTICS, got {diag_roles}"
    )
    assert len(loki_transport.queries) >= 1
    assert inc.status == "PENDING_APPROVAL", (
        f"Expected PENDING_APPROVAL for real same-window positive, got {inc.status}: {inc.root_cause_summary}"
    )
    assert len(approvals) == 1
    assert approvals[0].status == "PENDING"
    assert not any(t.agent_role == "EXECUTOR" and t.status == "COMPLETED" for t in tasks)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "case_name,emit_in_window,log_svc,fail_503,trunc_count",
    [
        ("log_outside_window_only", False, "catalog-gateway", False, 0),
        ("cross_service_log_in_window", True, "other-payment-svc", False, 0),
        ("loki_unavailable_503", True, "catalog-gateway", True, 0),
        ("loki_result_truncated", False, "catalog-gateway", False, 205),
    ],
)
async def test_r7_b2_worker_e2e_negative_cases_turn_manual(
    pg_engine_and_factory,
    redis_bus,
    case_name: str,
    emit_in_window: bool,
    log_svc: str,
    fail_503: bool,
    trunc_count: int,
) -> None:
    _, session_factory = pg_engine_and_factory
    loki_transport = _TimeFilteringLokiTransport(
        fail_with_503=fail_503,
        force_truncated_count=trunc_count,
    )
    # Seed an out-of-window log 2 minutes earlier for the "log_outside_window_only" case
    if case_name == "log_outside_window_only":
        from datetime import timedelta

        loki_transport.push(
            datetime.now(timezone.utc) - timedelta(minutes=2),
            "catalog-gateway",
            "cache stampede on hotkey old_key causing origin fallback",
        )

    orch, worker = _build_live_orchestrator_and_worker(
        pg_engine_and_factory, redis_bus, loki_transport
    )
    incident = await orch.inject_incident(
        fault_type="redis_cache_stampede",
        service_name="catalog-gateway",
        title=f"R7 B2 negative {case_name}",
        severity="P1",
        alert_payload={"service_name": "catalog-gateway", "redis_sample_window_seconds": 0.2},
    )

    assert await orch.process_one_task(worker_id=worker.worker_id) is True
    worker_task = asyncio.create_task(orch.process_one_task(worker_id=worker.worker_id))
    traffic_task = asyncio.create_task(
        _drive_redis_traffic_during_window(
            redis_bus.redis,
            loki_transport,
            service_name="catalog-gateway",
            emit_in_window_log=emit_in_window,
            log_service_override=log_svc,
        )
    )
    await asyncio.gather(worker_task, traffic_task)
    await _drain_worker(orch, worker.worker_id, max_steps=10)

    async with session_factory() as sess:
        inc = (await sess.execute(select(Incident).where(Incident.id == incident.id))).scalar_one()
        approvals = (
            await sess.execute(
                select(RemediationApproval).where(RemediationApproval.incident_id == incident.id)
            )
        ).scalars().all()

    assert inc.status == "NEEDS_HUMAN_REVIEW", (
        f"Negative case {case_name} MUST turn manual, got {inc.status}"
    )
    assert len(approvals) == 0, f"Negative case {case_name} MUST create 0 approvals"


def test_r7_b2_mixed_sampling_rounds_rejected_by_gate() -> None:
    """Retry safety: mismatched sampling_round_id between Redis and Loki MUST fail closed."""
    evidence = {
        "db_diagnostics": {
            "mode": "live",
            "evidence_source": "LIVE",
            "probe_available": True,
            "execution_status": "EXECUTED",
            "sampling_round_id": "round-task-2",
            "redis_instance_id": "redis-a:6379",
            "redis_instance_id_start": "redis-a:6379",
            "redis_instance_id_end": "redis-a:6379",
            "instance_identity_verified": True,
            "window_start": "2026-12-17T10:00:00+00:00",
            "window_end": "2026-12-17T10:00:05+00:00",
            "window_valid": True,
            "counter_reset_detected": False,
            "window_hits_delta": 15,
            "window_misses_delta": 65,
            "window_total_ops": 80,
            "window_miss_rate": 0.8125,
        },
        "log_diagnostics": {
            "mode": "live",
            "evidence_source": "LIVE",
            "probe_available": True,
            "log_source_available": True,
            "execution_status": "EXECUTED",
            "redis_sampling_round_id": "round-task-1",
            "query_window_start": "2026-12-17T10:00:00+00:00",
            "query_window_end": "2026-12-17T10:00:05+00:00",
            "window_complete": True,
            "truncated": False,
            "service": "catalog-gateway",
            "entries": [
                {
                    "timestamp": "2026-12-17T10:00:02+00:00",
                    "service": "catalog-gateway",
                    "message": "cache stampede on hotkey item:1 causing origin fallback",
                }
            ],
        },
    }
    verdict = evaluate_evidence_sufficiency(
        "redis_cache_stampede",
        evidence,
        execution_mode="live",
        service_name="catalog-gateway",
    )
    assert verdict.sufficient is False, f"Mixed sampling rounds MUST fail closed: {verdict}"


@pytest.mark.asyncio
async def test_r7_b2_two_concurrent_workers_produce_single_approval(
    pg_engine_and_factory, redis_bus
) -> None:
    """Two concurrent Workers racing on the same Incident must produce at most 1 approval."""
    _, session_factory = pg_engine_and_factory
    loki_transport = _TimeFilteringLokiTransport()
    orch1, worker1 = _build_live_orchestrator_and_worker(
        pg_engine_and_factory, redis_bus, loki_transport
    )
    orch2, worker2 = _build_live_orchestrator_and_worker(
        pg_engine_and_factory, redis_bus, loki_transport
    )

    incident = await orch1.inject_incident(
        fault_type="redis_cache_stampede",
        service_name="catalog-gateway",
        title="R7 B2 concurrent workers",
        severity="P1",
        alert_payload={"service_name": "catalog-gateway", "redis_sample_window_seconds": 0.2},
    )

    # Complete COORDINATOR so DB_DIAGNOSTICS is queued, then race two concurrent Workers + live Redis traffic
    assert await orch1.process_one_task(worker_id=worker1.worker_id) is True

    # Drive both workers concurrently alongside Redis traffic
    async def _loop(o: AIOpsOrchestrator, wid: str) -> None:
        for _ in range(12):
            did = await o.process_one_task(worker_id=wid)
            if not did:
                await asyncio.sleep(0.03)

    await asyncio.gather(
        _loop(orch1, worker1.worker_id),
        _loop(orch2, worker2.worker_id),
        _drive_redis_traffic_during_window(
            redis_bus.redis,
            loki_transport,
            service_name="catalog-gateway",
            emit_in_window_log=True,
        ),
    )

    async with session_factory() as sess:
        inc = (await sess.execute(select(Incident).where(Incident.id == incident.id))).scalar_one()
        approvals = (
            await sess.execute(
                select(RemediationApproval).where(RemediationApproval.incident_id == incident.id)
            )
        ).scalars().all()

    assert inc.status == "PENDING_APPROVAL", f"Expected PENDING_APPROVAL, got {inc.status}"
    assert len(approvals) == 1, f"Expected exactly 1 approval under concurrency, got {len(approvals)}"
