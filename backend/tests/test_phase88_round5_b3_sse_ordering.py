"""Phase 8.8 Round 5 Batch 3 (P1): SSE PG-authoritative ordered delivery.

Verifies:
1. PG has persisted [7, 8, 9] (with 9 terminal), Redis publishes [7, 9, 8] or
   only [7, 9] (Trace 8 backed off in OutboxRelay) -> SSE delivers [7, 8, 9]
   in strict ascending order with zero drops/duplicates, followed by `complete`.
2. Duplicate Redis messages + non-consecutive global Trace IDs (e.g. [10, 15, 22])
   + out-of-order separate batches -> ordered delivery with zero duplicates.
3. PG backfill failure before terminal completion -> SSE MUST NOT emit `complete`.
"""

from __future__ import annotations

from datetime import datetime, timezone
import json
from types import SimpleNamespace
from typing import Any
from uuid import uuid4

import pytest

from app.api.routes import stream_incident_events
from app.auth.rbac import Actor, Role


def _parse_sse_chunks(chunks: list[str]) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    traces: list[dict[str, Any]] = []
    completes: list[dict[str, Any]] = []
    for raw in chunks:
        event_type = None
        data_raw = None
        for line in raw.splitlines():
            if line.startswith("event:"):
                event_type = line.split(":", 1)[1].strip()
            elif line.startswith("data:"):
                data_raw = line.split(":", 1)[1].strip()
        if event_type == "trace" and data_raw:
            traces.append(json.loads(data_raw))
        elif event_type == "complete" and data_raw:
            completes.append(json.loads(data_raw))
    return traces, completes


def _make_pg_event(ev_id: int, incident_id, event_type: str = "DIAGNOSIS_STEP") -> SimpleNamespace:
    return SimpleNamespace(
        id=ev_id,
        incident_id=incident_id,
        agent_role="COORDINATOR",
        event_type=event_type,
        risk_tier="LOW",
        summary=f"event-{ev_id}",
        payload={"seq": ev_id},
        created_at=datetime.now(timezone.utc),
    )


class _FakeScalarResult:
    def __init__(self, value: Any) -> None:
        self._value = value

    def scalar_one_or_none(self) -> Any:
        return self._value

    def scalar_one(self) -> Any:
        return self._value


class _FakeSessionFactory:
    def __init__(
        self,
        incident_id,
        *,
        statuses: list[str],
        pg_events_fn,
        fail_on_call: int | None = None,
    ) -> None:
        self.incident_id = incident_id
        self.statuses = list(statuses)
        self.pg_events_fn = pg_events_fn
        self.fail_on_call = fail_on_call
        self.status_idx = 0
        self.session_calls = 0

    def __call__(self):
        factory = self

        class _Ctx:
            async def __aenter__(self):
                factory.session_calls += 1
                return self

            async def __aexit__(self, exc_type, exc, tb):
                return False

            async def execute(self, stmt):
                # First call is `Incident.team_id` scope check, subsequent calls are `Incident.status`
                if factory.session_calls == 1:
                    return _FakeScalarResult("default-sre-team")
                idx = min(factory.status_idx, len(factory.statuses) - 1)
                factory.status_idx += 1
                return _FakeScalarResult(factory.statuses[idx])

        return _Ctx()


class _FakeRedisBus:
    def __init__(self, batches: list[list[tuple[str, dict[str, Any]]]]) -> None:
        self._batches = list(batches)
        self.acked: list[str] = []
        self.destroyed = False

    async def ensure_consumer_group(self, stream_key: str, group: str, start_id: str = "0") -> None:
        return None

    async def read_group(self, stream_key: str, group: str, consumer: str, *, count: int = 50, block_ms: int | None = 1000):
        if self._batches:
            return self._batches.pop(0)
        return []

    async def ack(self, stream_key: str, group: str, *entry_ids: str) -> None:
        self.acked.extend(entry_ids)

    async def destroy_consumer_group(self, stream_key: str, group: str) -> None:
        self.destroyed = True


def _make_fake_request(session_factory, redis_bus, *, headers: dict[str, str] | None = None):
    state = SimpleNamespace(session_factory=session_factory, redis_bus=redis_bus)
    app = SimpleNamespace(state=state)

    async def _is_disconnected() -> bool:
        return False

    return SimpleNamespace(
        app=app,
        headers=headers or {},
        is_disconnected=_is_disconnected,
    )


@pytest.mark.asyncio
async def test_r5_b3_out_of_order_redis_publish_7_9_8_delivers_7_8_9_from_pg(monkeypatch) -> None:
    """Reproduces 4th-round review finding: PG has [7, 8, 9], Redis publishes [7, 9]
    (Trace 8 backed off in OutboxRelay, Trace 9 terminal published first).
    SSE MUST deliver [7, 8, 9] in ascending order and then `complete`."""
    incident_id = uuid4()
    initial_history: list[SimpleNamespace] = []
    persisted_after_wakeup = [
        _make_pg_event(7, incident_id, "DIAGNOSIS_STEP"),
        _make_pg_event(8, incident_id, "REMEDIATION_EXECUTED"),
        _make_pg_event(9, incident_id, "INCIDENT_RESOLVED"),
    ]
    list_calls = 0

    async def _fake_list_trace_events(session, inc_id, *, after_id: int = 0):
        nonlocal list_calls
        list_calls += 1
        source = initial_history if list_calls == 1 else persisted_after_wakeup
        return [ev for ev in source if ev.id > after_id]

    monkeypatch.setattr("app.api.routes.list_trace_events", _fake_list_trace_events)

    session_factory = _FakeSessionFactory(
        incident_id,
        statuses=["DIAGNOSING", "RESOLVED", "RESOLVED"],
        pg_events_fn=_fake_list_trace_events,
    )
    redis_bus = _FakeRedisBus(
        batches=[
            [
                ("1-0", {"id": 7, "event_type": "DIAGNOSIS_STEP", "message": "ev7"}),
                ("2-0", {"id": 9, "event_type": "INCIDENT_RESOLVED", "message": "ev9"}),
            ],
            [
                ("3-0", {"id": 8, "event_type": "REMEDIATION_EXECUTED", "message": "ev8"}),
            ],
        ]
    )
    req = _make_fake_request(session_factory, redis_bus)
    resp = await stream_incident_events(
        incident_id,
        req,
        after_id=0,
        actor=Actor(actor_id="sre-lead-01", role=Role.SRE_APPROVER, team_id="default-sre-team"),
    )

    chunks: list[str] = []
    async for chunk in resp.body_iterator:
        chunks.append(chunk.decode() if isinstance(chunk, bytes) else chunk)

    traces, completes = _parse_sse_chunks(chunks)
    trace_ids = [t["id"] for t in traces]
    assert trace_ids == [7, 8, 9], (
        f"Expected ordered PG delivery [7, 8, 9] without dropping Trace 8, got {trace_ids}"
    )
    assert len(completes) == 1
    assert completes[0]["status"] == "RESOLVED"
    assert redis_bus.destroyed is True


@pytest.mark.asyncio
async def test_r5_b3_non_consecutive_global_ids_and_duplicates_delivered_cleanly(monkeypatch) -> None:
    """Non-consecutive global Trace IDs [10, 15, 22] with duplicate/out-of-order Redis notices."""
    incident_id = uuid4()
    persisted = [
        _make_pg_event(10, incident_id, "DIAGNOSIS_STEP"),
        _make_pg_event(15, incident_id, "REMEDIATION_EXECUTED"),
        _make_pg_event(22, incident_id, "INCIDENT_RESOLVED"),
    ]
    list_calls = 0

    async def _fake_list_trace_events(session, inc_id, *, after_id: int = 0):
        nonlocal list_calls
        list_calls += 1
        if list_calls == 1:
            return []
        return [ev for ev in persisted if ev.id > after_id]

    monkeypatch.setattr("app.api.routes.list_trace_events", _fake_list_trace_events)

    session_factory = _FakeSessionFactory(
        incident_id,
        statuses=["DIAGNOSING", "DIAGNOSING", "RESOLVED"],
        pg_events_fn=_fake_list_trace_events,
    )
    redis_bus = _FakeRedisBus(
        batches=[
            [
                ("1-0", {"id": 15, "event_type": "REMEDIATION_EXECUTED"}),
                ("2-0", {"id": 10, "event_type": "DIAGNOSIS_STEP"}),
                ("3-0", {"id": 15, "event_type": "REMEDIATION_EXECUTED"}),
            ],
            [
                ("4-0", {"id": 22, "event_type": "INCIDENT_RESOLVED"}),
            ],
        ]
    )
    req = _make_fake_request(session_factory, redis_bus)
    resp = await stream_incident_events(
        incident_id,
        req,
        after_id=0,
        actor=Actor(actor_id="sre-lead-01", role=Role.SRE_APPROVER, team_id="default-sre-team"),
    )

    chunks: list[str] = []
    async for chunk in resp.body_iterator:
        chunks.append(chunk.decode() if isinstance(chunk, bytes) else chunk)

    traces, completes = _parse_sse_chunks(chunks)
    assert [t["id"] for t in traces] == [10, 15, 22]
    assert len(completes) == 1
    assert completes[0]["status"] == "RESOLVED"


@pytest.mark.asyncio
async def test_r5_b3_pg_backfill_failure_never_emits_false_complete(monkeypatch) -> None:
    """When PostgreSQL fails during authoritative backfill, SSE MUST NOT emit `complete`."""
    incident_id = uuid4()
    list_calls = 0

    async def _fake_list_trace_events(session, inc_id, *, after_id: int = 0):
        nonlocal list_calls
        list_calls += 1
        if list_calls == 1:
            return []
        raise RuntimeError("simulated PG outage during SSE backfill")

    monkeypatch.setattr("app.api.routes.list_trace_events", _fake_list_trace_events)

    session_factory = _FakeSessionFactory(
        incident_id,
        statuses=["DIAGNOSING", "RESOLVED"],
        pg_events_fn=_fake_list_trace_events,
    )
    redis_bus = _FakeRedisBus(
        batches=[
            [
                ("1-0", {"id": 9, "event_type": "INCIDENT_RESOLVED"}),
            ]
        ]
    )
    req = _make_fake_request(session_factory, redis_bus)
    resp = await stream_incident_events(
        incident_id,
        req,
        after_id=0,
        actor=Actor(actor_id="sre-lead-01", role=Role.SRE_APPROVER, team_id="default-sre-team"),
    )

    chunks: list[str] = []
    with pytest.raises(RuntimeError, match="simulated PG outage"):
        async for chunk in resp.body_iterator:
            chunks.append(chunk.decode() if isinstance(chunk, bytes) else chunk)

    _traces, completes = _parse_sse_chunks(chunks)
    assert completes == [], f"Must NEVER emit complete on PG failure, got {completes}"
    assert redis_bus.destroyed is True
