"""Phase 9.0 Stage 1.0.2 Audit Remediation Batch 2.1A: R-01, R-02, R-03, R-07.

- R-01: Expired un-taken-over op1 cannot beat active op2 through TX2, and
  _OpLeaseHeartbeat cannot resurrect an expired or stale-epoch lease.
- R-02: reconcile_operation does not hijack a conversation advanced by a
  non-incident turn (NEEDS_CLARIFICATION, active_incident_id is None) and does
  not bump turn_epoch while another active turn is in-flight.
- R-03: _claim_operation expired-lease recovery honors explicit op.incident_id,
  fails closed on missing explicit incident_id, verifies existing message FK
  ownership (A-06) before mutating lease/fencing state, and reuses existing
  same-conversation messages instead of duplicating them.
- R-07: reconcile_operation FAILED fast path verifies op.incident_id ownership
  and sets safe_to_retry=False when an Incident is linked; UNCERTAIN with
  persisted messages (and no Incident) recovers COMPLETED (safe_to_retry=False)
  or stays UNCERTAIN on partial messages.

Runs exclusively against real PostgreSQL 16 and Redis 7 (zero SQLite, zero mocked DB).
"""

from __future__ import annotations

import asyncio
from datetime import datetime, timedelta, timezone
import hashlib
from uuid import UUID, uuid4

from asgi_lifespan import LifespanManager
import httpx
import pytest
from sqlalchemy import func, select

from app.agents.llm import MockLLMProvider
from app.auth.rbac import Actor, Role
from app.config import Settings, get_settings
from app.copilot import service as copilot_service
from app.db.models import (
    CopilotConversation,
    CopilotMessage,
    CopilotMessageOperation,
    Incident,
)
from app.main import create_app


def _make_settings() -> Settings:
    base = get_settings()
    return Settings(
        database_url=base.test_database_url,
        redis_url=base.test_redis_url,
        llm_provider="mock",
        tool_execution_mode="mock",
        enable_live_remediation=False,
        enable_fault_injection=False,
        embedded_workers=False,
        auto_init_db=False,
        rbac_viewer_token="viewer-p90s102-ab21a-token",
        rbac_approver_token="approver-p90s102-ab21a-token",
    )


class _DualTeamAuthProvider:
    async def authenticate(self, token: str) -> Actor | None:
        if token == "approver-p90s102-ab21a-token":
            return Actor(actor_id="alpha-sre", role=Role.SRE_APPROVER, team_id="team-alpha")
        if token == "beta-approver-p90s102-ab21a-token":
            return Actor(actor_id="beta-sre", role=Role.SRE_APPROVER, team_id="team-beta")
        if token == "viewer-p90s102-ab21a-token":
            return Actor(actor_id="alpha-viewer", role=Role.VIEWER, team_id="team-alpha")
        return None


def _auth(token: str) -> dict[str, str]:
    return {"Authorization": f"Bearer {token}"}


def _msg_hash(content: str) -> str:
    return hashlib.sha256(content.strip().encode("utf-8")).hexdigest()


class _PerCallGatedMockLLM(MockLLMProvider):
    """Gates specific call indices with independent (started, release) event pairs."""

    def __init__(self, gates: dict[int, tuple[asyncio.Event, asyncio.Event]]) -> None:
        super().__init__()
        self.gates = gates
        self.calls = 0

    async def parse_nl_incident(self, **kwargs):
        self.calls += 1
        pair = self.gates.get(self.calls)
        if pair is not None:
            started, release = pair
            started.set()
            await release.wait()
        return await super().parse_nl_incident(**kwargs)


@pytest.mark.asyncio
async def test_r01_expired_op1_cannot_beat_active_op2_and_heartbeat_cannot_resurrect_expired_lease(
    pg_engine_and_factory,
    redis_bus,
) -> None:
    """R-01 Path A & B on real PG16."""
    _, session_factory = pg_engine_and_factory
    app = create_app(settings=_make_settings())
    headers = _auth("approver-p90s102-ab21a-token")
    actor = Actor(actor_id="alpha-sre", role=Role.SRE_APPROVER, team_id="team-alpha")

    async with LifespanManager(app):
        app.state.auth_provider = _DualTeamAuthProvider()
        orch = app.state.orchestrator
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app, raise_app_exceptions=False),
            base_url="http://test",
        ) as client:
            # --- Path A: expired op1 wakes up BEFORE active op2 leaves LLM ---
            conv_a_id = UUID(
                (await client.post("/api/v1/copilot/conversations", headers=headers, json={})).json()["id"]
            )
            op1_started, op1_release = asyncio.Event(), asyncio.Event()
            op2_started, op2_release = asyncio.Event(), asyncio.Event()
            orch.llm = _PerCallGatedMockLLM(
                {1: (op1_started, op1_release), 2: (op2_started, op2_release)}
            )

            t_op1 = asyncio.create_task(
                copilot_service.handle_user_message(
                    orch=orch,
                    skill_registry=app.state.skill_registry,
                    settings=app.state.settings,
                    conversation_id=conv_a_id,
                    actor=actor,
                    content="帮我排查 catalog-gateway 的 Redis 缓存击穿异常",
                    available_peers=[],
                    operation_id="op-r01-path-a-1",
                    lease_seconds=0.3,
                    renew_interval_seconds=60.0,
                )
            )
            t_op2: asyncio.Task | None = None
            try:
                await asyncio.wait_for(op1_started.wait(), timeout=5.0)
                await asyncio.sleep(0.45)  # op1 lease expires

                t_op2 = asyncio.create_task(
                    copilot_service.handle_user_message(
                        orch=orch,
                        skill_registry=app.state.skill_registry,
                        settings=app.state.settings,
                        conversation_id=conv_a_id,
                        actor=actor,
                        content="帮我排查 order-ledger 的 PostgreSQL 慢 SQL 锁争用",
                        available_peers=[],
                        operation_id="op-r01-path-a-2",
                        lease_seconds=5.0,
                        renew_interval_seconds=1.5,
                    )
                )
                await asyncio.wait_for(op2_started.wait(), timeout=5.0)

                # Release EXPIRED op1 FIRST -> MUST fail closed and NOT steal turn_epoch from active op2!
                op1_release.set()
                with pytest.raises(copilot_service.CopilotOperationConflictError) as exc_op1:
                    await asyncio.wait_for(t_op1, timeout=10.0)
                assert exc_op1.value.code in {"STALE_CONVERSATION_STATE", "OPERATION_FENCED"}

                # Before op2 finishes, ZERO incidents exist and conv_a turn_epoch is still 1
                async with session_factory() as s:
                    c_mid = (
                        await s.execute(select(CopilotConversation).where(CopilotConversation.id == conv_a_id))
                    ).scalar_one()
                    assert c_mid.turn_epoch == 1
                    assert int((await s.execute(select(func.count(Incident.id)))).scalar_one()) == 0

                # Now release ACTIVE op2 -> MUST succeed cleanly and create the ONLY Incident
                op2_release.set()
                r2_res = await asyncio.wait_for(t_op2, timeout=10.0)
                assert r2_res[5] == "COMPLETED"
                assert r2_res[3] is not None
                op2_inc_id = r2_res[3].id
            finally:
                op1_release.set()
                op2_release.set()
                if t_op2 is not None and not t_op2.done():
                    try:
                        await t_op2
                    except Exception:
                        pass

            async with session_factory() as s:
                c_end = (
                    await s.execute(select(CopilotConversation).where(CopilotConversation.id == conv_a_id))
                ).scalar_one()
                assert c_end.turn_epoch == 2
                assert c_end.active_incident_id == op2_inc_id
                assert int((await s.execute(select(func.count(Incident.id)))).scalar_one()) == 1

            # --- Path B: expired op1 heartbeat wakes up after op2 advances conv -> MUST NOT resurrect lease ---
            conv_b_id = UUID(
                (await client.post("/api/v1/copilot/conversations", headers=headers, json={})).json()["id"]
            )
            hb_started, hb_release = asyncio.Event(), asyncio.Event()
            orch.llm = _PerCallGatedMockLLM({1: (hb_started, hb_release)})

            t_hb_old = asyncio.create_task(
                copilot_service.handle_user_message(
                    orch=orch,
                    skill_registry=app.state.skill_registry,
                    settings=app.state.settings,
                    conversation_id=conv_b_id,
                    actor=actor,
                    content="帮我排查 catalog-gateway 的 Redis 缓存击穿异常",
                    available_peers=[],
                    operation_id="op-r01-path-b-old",
                    lease_seconds=0.25,
                    renew_interval_seconds=0.55,
                )
            )
            try:
                await asyncio.wait_for(hb_started.wait(), timeout=5.0)
                await asyncio.sleep(0.35)  # past 0.25s lease expiry (before 0.55s heartbeat tick)

                r_b2 = await client.post(
                    f"/api/v1/copilot/conversations/{conv_b_id}/messages",
                    headers=headers,
                    json={
                        "content": "帮我排查 order-ledger 的 PostgreSQL 慢 SQL 锁争用",
                        "operation_id": "op-r01-path-b-new",
                    },
                )
                assert r_b2.status_code == 200, r_b2.text

                # Wait past heartbeat tick at ~0.55s
                await asyncio.sleep(0.45)

                async with session_factory() as s:
                    op_old_row = (
                        await s.execute(
                            select(CopilotMessageOperation).where(
                                CopilotMessageOperation.operation_id == "op-r01-path-b-old"
                            )
                        )
                    ).scalar_one()
                    assert op_old_row.lease_expires_at is not None
                    assert op_old_row.lease_expires_at <= datetime.now(timezone.utc), (
                        "Expired/stale op1 heartbeat resurrected lease_expires_at!"
                    )

                # User submits op3 -> MUST succeed (NOT blocked by 409 CONVERSATION_TURN_IN_PROGRESS)
                r_b3 = await client.post(
                    f"/api/v1/copilot/conversations/{conv_b_id}/messages",
                    headers=headers,
                    json={
                        "content": "帮我排查 order-ledger 的 PostgreSQL 慢 SQL 锁争用",
                        "operation_id": "op-r01-path-b-op3",
                    },
                )
                assert r_b3.status_code == 200, f"op3 blocked by resurrected lease: {r_b3.text}"
            finally:
                hb_release.set()
                try:
                    await asyncio.wait_for(t_hb_old, timeout=10.0)
                except (copilot_service.CopilotOperationConflictError, copilot_service.CopilotFencingError):
                    pass


@pytest.mark.asyncio
async def test_r02_reconcile_does_not_hijack_non_incident_turn_or_disrupt_active_in_flight_turn(
    pg_engine_and_factory,
    redis_bus,
) -> None:
    """R-02 Scenario 2a (NEEDS_CLARIFICATION with active_incident_id=None) & 2b (in-flight active turn)."""
    _, session_factory = pg_engine_and_factory
    app = create_app(settings=_make_settings())
    headers = _auth("approver-p90s102-ab21a-token")
    now = datetime.now(timezone.utc)

    async with LifespanManager(app):
        app.state.auth_provider = _DualTeamAuthProvider()
        orch = app.state.orchestrator
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app, raise_app_exceptions=False),
            base_url="http://test",
        ) as client:
            # --- Scenario 2a: base_turn_epoch=1 AND legacy base_turn_epoch=None ---
            for label, base_ep in (("epoch1", 1), ("legacy_none", None)):
                conv_id = UUID(
                    (await client.post("/api/v1/copilot/conversations", headers=headers, json={})).json()["id"]
                )
                op_old = f"op-r02-2a-{label}"
                key_old = copilot_service.derive_copilot_incident_idempotency_key(
                    team_id="team-alpha",
                    owner_actor_id="alpha-sre",
                    conversation_id=conv_id,
                    operation_id=op_old,
                )
                async with session_factory() as s:
                    async with s.begin():
                        inc1 = Incident(
                            idempotency_key=key_old,
                            title=f"[P1] Old Inc {label}",
                            severity="P1",
                            service_name="order-ledger",
                            team_id="team-alpha",
                            fault_type="slow_sql_lock_contention",
                            status="OPEN",
                            alert_payload={"source": "copilot_readonly"},
                            blackboard={"stage": "OPEN"},
                            created_at=now,
                            updated_at=now,
                        )
                        s.add(inc1)
                        await s.flush()
                        inc1_id = str(inc1.id)
                        s.add(
                            CopilotMessageOperation(
                                conversation_id=conv_id,
                                owner_actor_id="alpha-sre",
                                operation_id=op_old,
                                request_hash=_msg_hash("old"),
                                status="UNCERTAIN",
                                fencing_token=1,
                                base_turn_epoch=base_ep,
                            )
                        )

                # Advance conv via clarification turn (active_incident_id remains None, turn_epoch -> 2)
                r_clar = await client.post(
                    f"/api/v1/copilot/conversations/{conv_id}/messages",
                    headers=headers,
                    json={"content": "数据库很慢", "operation_id": f"op-r02-clar-{label}"},
                )
                assert r_clar.status_code == 200, r_clar.text
                assert r_clar.json()["conversation"]["status"] == "NEEDS_CLARIFICATION"

                # Reconcile old op -> MUST link inc1 WITHOUT hijacking conv status/pending_context/turn_epoch
                r_rec = await client.post(
                    f"/api/v1/copilot/conversations/{conv_id}/operations/{op_old}/reconcile",
                    headers=headers,
                )
                assert r_rec.status_code == 200, r_rec.text
                body = r_rec.json()
                assert body["operation_status"] == "COMPLETED"
                assert body["safe_to_retry"] is False
                assert body["incident"]["id"] == inc1_id

                async with session_factory() as s:
                    c_after = (
                        await s.execute(select(CopilotConversation).where(CopilotConversation.id == conv_id))
                    ).scalar_one()
                    assert c_after.status == "NEEDS_CLARIFICATION", f"{label}: status hijacked to {c_after.status}"
                    assert c_after.active_incident_id is None, f"{label}: active_incident_id hijacked!"
                    assert bool(c_after.pending_context), f"{label}: pending_context lost!"
                    assert c_after.turn_epoch == 2, f"{label}: turn_epoch mutated to {c_after.turn_epoch}"

            # --- Scenario 2b: reconcile while active turn op3 is in-flight ---
            conv_2b = UUID(
                (await client.post("/api/v1/copilot/conversations", headers=headers, json={})).json()["id"]
            )
            op_hist = "op-r02-2b-hist"
            key_hist = copilot_service.derive_copilot_incident_idempotency_key(
                team_id="team-alpha",
                owner_actor_id="alpha-sre",
                conversation_id=conv_2b,
                operation_id=op_hist,
            )
            async with session_factory() as s:
                async with s.begin():
                    inc_hist = Incident(
                        idempotency_key=key_hist,
                        title="[P1] Hist 2b",
                        severity="P1",
                        service_name="order-ledger",
                        team_id="team-alpha",
                        fault_type="slow_sql_lock_contention",
                        status="OPEN",
                        alert_payload={"source": "copilot_readonly"},
                        blackboard={"stage": "OPEN"},
                        created_at=now,
                        updated_at=now,
                    )
                    s.add(inc_hist)
                    await s.flush()
                    s.add(
                        CopilotMessageOperation(
                            conversation_id=conv_2b,
                            owner_actor_id="alpha-sre",
                            operation_id=op_hist,
                            request_hash=_msg_hash("hist"),
                            status="UNCERTAIN",
                            fencing_token=1,
                            base_turn_epoch=1,
                        )
                    )

            op3_started, op3_release = asyncio.Event(), asyncio.Event()
            orch.llm = _PerCallGatedMockLLM({1: (op3_started, op3_release)})
            t_op3 = asyncio.create_task(
                client.post(
                    f"/api/v1/copilot/conversations/{conv_2b}/messages",
                    headers=headers,
                    json={
                        "content": "帮我排查 catalog-gateway 的 Redis 缓存击穿异常",
                        "operation_id": "op-r02-2b-inflight",
                    },
                )
            )
            try:
                await asyncio.wait_for(op3_started.wait(), timeout=5.0)

                r_rec_2b = await client.post(
                    f"/api/v1/copilot/conversations/{conv_2b}/operations/{op_hist}/reconcile",
                    headers=headers,
                )
                assert r_rec_2b.status_code == 200, r_rec_2b.text
                assert r_rec_2b.json()["operation_status"] == "COMPLETED"
                assert r_rec_2b.json()["safe_to_retry"] is False

                async with session_factory() as s:
                    c_mid = (
                        await s.execute(select(CopilotConversation).where(CopilotConversation.id == conv_2b))
                    ).scalar_one()
                    assert c_mid.turn_epoch == 1, "reconcile bumped turn_epoch during active in-flight turn!"
                    assert c_mid.active_incident_id is None, "reconcile changed active_incident_id during active turn!"
            finally:
                op3_release.set()
                r_op3 = await asyncio.wait_for(t_op3, timeout=10.0)
            assert r_op3.status_code == 200, f"in-flight op3 killed by reconcile: {r_op3.text}"


@pytest.mark.asyncio
async def test_r03_expired_lease_recovery_honors_explicit_incident_and_verifies_message_ownership(
    pg_engine_and_factory,
    redis_bus,
) -> None:
    """R-03 Cases 3a (custom-key explicit incident), 3b (cross-conv msg FK), 3c (reuse existing msgs)."""
    _, session_factory = pg_engine_and_factory
    app = create_app(settings=_make_settings())
    headers = _auth("approver-p90s102-ab21a-token")
    now = datetime.now(timezone.utc)
    content = "帮我排查 order-ledger 的 PostgreSQL 慢 SQL 锁争用"
    req_hash = _msg_hash(content)
    xconv_secret = "SENTINEL_R03_OTHER_CONV_SECRET"

    async with session_factory() as s:
        async with s.begin():
            conv_main = CopilotConversation(
                owner_actor_id="alpha-sre",
                owner_role="SRE_APPROVER",
                team_id="team-alpha",
                title="R03 Main",
                status="ACTIVE",
                pending_context={},
                version=1,
            )
            conv_other = CopilotConversation(
                owner_actor_id="alpha-sre",
                owner_role="SRE_APPROVER",
                team_id="team-alpha",
                title="R03 Other",
                status="ACTIVE",
                pending_context={},
                version=1,
            )
            inc_custom = Incident(
                idempotency_key=f"custom-legacy-key-{uuid4().hex[:12]}",
                title="[P1] Custom Explicit Inc",
                severity="P1",
                service_name="order-ledger",
                team_id="team-alpha",
                fault_type="slow_sql_lock_contention",
                status="OPEN",
                alert_payload={"source": "copilot_readonly"},
                blackboard={"stage": "OPEN"},
                created_at=now,
                updated_at=now,
            )
            inc_reuse = Incident(
                idempotency_key=f"custom-reuse-key-{uuid4().hex[:12]}",
                title="[P1] Reuse Msgs Inc",
                severity="P1",
                service_name="order-ledger",
                team_id="team-alpha",
                fault_type="slow_sql_lock_contention",
                status="OPEN",
                alert_payload={"source": "copilot_readonly"},
                blackboard={"stage": "OPEN"},
                created_at=now,
                updated_at=now,
            )
            s.add_all([conv_main, conv_other, inc_custom, inc_reuse])
            await s.flush()

            m_other = CopilotMessage(
                conversation_id=conv_other.id,
                role="user",
                message_type="query",
                content=xconv_secret,
            )
            u_reuse = CopilotMessage(
                conversation_id=conv_main.id,
                role="user",
                message_type="query",
                content="existing user msg",
                incident_id=inc_reuse.id,
            )
            a_reuse = CopilotMessage(
                conversation_id=conv_main.id,
                role="assistant",
                message_type="plan",
                content="existing assistant msg",
                incident_id=inc_reuse.id,
            )
            s.add_all([m_other, u_reuse, a_reuse])
            await s.flush()

            op_3a = "op-r03-explicit-custom"
            op_3b_u = "op-r03-xconv-user-msg"
            op_3b_a = "op-r03-xconv-asst-msg"
            op_3c = "op-r03-reuse-existing-msgs"
            s.add_all(
                [
                    CopilotMessageOperation(
                        conversation_id=conv_main.id,
                        owner_actor_id="alpha-sre",
                        operation_id=op_3a,
                        request_hash=req_hash,
                        status="IN_PROGRESS",
                        fencing_token=1,
                        lease_owner="dead-w1",
                        lease_expires_at=now - timedelta(seconds=30),
                        incident_id=inc_custom.id,
                    ),
                    CopilotMessageOperation(
                        conversation_id=conv_main.id,
                        owner_actor_id="alpha-sre",
                        operation_id=op_3b_u,
                        request_hash=req_hash,
                        status="IN_PROGRESS",
                        fencing_token=1,
                        lease_owner="dead-w2",
                        lease_expires_at=now - timedelta(seconds=30),
                        user_message_id=m_other.id,
                    ),
                    CopilotMessageOperation(
                        conversation_id=conv_main.id,
                        owner_actor_id="alpha-sre",
                        operation_id=op_3b_a,
                        request_hash=req_hash,
                        status="IN_PROGRESS",
                        fencing_token=1,
                        lease_owner="dead-w3",
                        lease_expires_at=now - timedelta(seconds=30),
                        assistant_message_id=m_other.id,
                    ),
                    CopilotMessageOperation(
                        conversation_id=conv_main.id,
                        owner_actor_id="alpha-sre",
                        operation_id=op_3c,
                        request_hash=req_hash,
                        status="IN_PROGRESS",
                        fencing_token=1,
                        lease_owner="dead-w4",
                        lease_expires_at=now - timedelta(seconds=30),
                        incident_id=inc_reuse.id,
                        user_message_id=u_reuse.id,
                        assistant_message_id=a_reuse.id,
                    ),
                ]
            )
            conv_main_id = conv_main.id
            inc_custom_id = inc_custom.id
            inc_reuse_id = inc_reuse.id
            u_reuse_id = u_reuse.id
            a_reuse_id = a_reuse.id

    async with LifespanManager(app):
        app.state.auth_provider = _DualTeamAuthProvider()
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app, raise_app_exceptions=False),
            base_url="http://test",
        ) as client:
            # Case 3b: cross-conversation message FKs MUST return 403 before mutating fencing_token/messages
            for op_bad in (op_3b_u, op_3b_a):
                r_bad = await client.post(
                    f"/api/v1/copilot/conversations/{conv_main_id}/messages",
                    headers=headers,
                    json={"content": content, "operation_id": op_bad},
                )
                assert r_bad.status_code == 403, f"{op_bad} expected 403, got {r_bad.status_code}: {r_bad.text}"
                assert r_bad.json()["detail"]["code"] == "COPILOT_OWNERSHIP_INTEGRITY_VIOLATION"
                assert xconv_secret not in r_bad.text

            # Case 3a: explicit custom-key incident MUST be reused (zero duplicate Incident!)
            r_3a = await client.post(
                f"/api/v1/copilot/conversations/{conv_main_id}/messages",
                headers=headers,
                json={"content": content, "operation_id": op_3a},
            )
            assert r_3a.status_code == 200, r_3a.text
            assert r_3a.json()["idempotent_replay"] is True
            assert r_3a.json()["incident"]["id"] == str(inc_custom_id)

            # Case 3c: existing valid same-conv messages MUST be reused (no duplicate messages!)
            r_3c = await client.post(
                f"/api/v1/copilot/conversations/{conv_main_id}/messages",
                headers=headers,
                json={"content": content, "operation_id": op_3c},
            )
            assert r_3c.status_code == 200, r_3c.text
            assert r_3c.json()["incident"]["id"] == str(inc_reuse_id)
            assert r_3c.json()["user_message"]["id"] == u_reuse_id
            assert r_3c.json()["assistant_message"]["id"] == a_reuse_id

    async with session_factory() as s:
        assert int((await s.execute(select(func.count(Incident.id)))).scalar_one()) == 2
        for op_bad in (op_3b_u, op_3b_a):
            row = (
                await s.execute(
                    select(CopilotMessageOperation).where(CopilotMessageOperation.operation_id == op_bad)
                )
            ).scalar_one()
            assert row.fencing_token == 1
            assert row.status == "IN_PROGRESS"


@pytest.mark.asyncio
async def test_r07_reconcile_failed_checks_incident_ownership_and_uncertain_with_messages_not_retryable(
    pg_engine_and_factory,
    redis_bus,
) -> None:
    """R-07 Cases 7a, 7b, 7c (full pair & partial message)."""
    _, session_factory = pg_engine_and_factory
    app = create_app(settings=_make_settings())
    headers = _auth("approver-p90s102-ab21a-token")
    now = datetime.now(timezone.utc)
    beta_secret = "SENTINEL_R07_BETA_SECRET"

    async with session_factory() as s:
        async with s.begin():
            inc_beta = Incident(
                title=beta_secret,
                severity="P1",
                service_name="billing-core",
                team_id="team-beta",
                fault_type="slow_sql_lock_contention",
                status="OPEN",
                alert_payload={"source": "copilot_readonly"},
                blackboard={"stage": "OPEN"},
                created_at=now,
                updated_at=now,
            )
            inc_alpha = Incident(
                title="[P1] Alpha Linked Failed",
                severity="P1",
                service_name="order-ledger",
                team_id="team-alpha",
                fault_type="slow_sql_lock_contention",
                status="OPEN",
                alert_payload={"source": "copilot_readonly"},
                blackboard={"stage": "OPEN"},
                created_at=now,
                updated_at=now,
            )
            conv = CopilotConversation(
                owner_actor_id="alpha-sre",
                owner_role="SRE_APPROVER",
                team_id="team-alpha",
                title="R07 Conv",
                status="ACTIVE",
                pending_context={},
                version=1,
            )
            s.add_all([inc_beta, inc_alpha, conv])
            await s.flush()

            u_pair = CopilotMessage(
                conversation_id=conv.id, role="user", message_type="query", content="pair user"
            )
            a_pair = CopilotMessage(
                conversation_id=conv.id, role="assistant", message_type="clarification", content="pair asst"
            )
            u_only = CopilotMessage(
                conversation_id=conv.id, role="user", message_type="query", content="only user"
            )
            s.add_all([u_pair, a_pair, u_only])
            await s.flush()

            op_7a = "op-r07-failed-xteam"
            op_7b = "op-r07-failed-with-inc"
            op_7c_pair = "op-r07-uncertain-msg-pair"
            op_7c_partial = "op-r07-uncertain-msg-partial"
            s.add_all(
                [
                    CopilotMessageOperation(
                        conversation_id=conv.id, owner_actor_id="alpha-sre",
                        operation_id=op_7a, request_hash=_msg_hash("7a"),
                        status="FAILED", fencing_token=1, incident_id=inc_beta.id,
                    ),
                    CopilotMessageOperation(
                        conversation_id=conv.id, owner_actor_id="alpha-sre",
                        operation_id=op_7b, request_hash=_msg_hash("7b"),
                        status="FAILED", fencing_token=1, incident_id=inc_alpha.id,
                    ),
                    CopilotMessageOperation(
                        conversation_id=conv.id, owner_actor_id="alpha-sre",
                        operation_id=op_7c_pair, request_hash=_msg_hash("7c1"),
                        status="UNCERTAIN", fencing_token=1,
                        user_message_id=u_pair.id, assistant_message_id=a_pair.id,
                    ),
                    CopilotMessageOperation(
                        conversation_id=conv.id, owner_actor_id="alpha-sre",
                        operation_id=op_7c_partial, request_hash=_msg_hash("7c2"),
                        status="UNCERTAIN", fencing_token=1,
                        user_message_id=u_only.id,
                    ),
                ]
            )
            conv_id = conv.id
            inc_alpha_id = inc_alpha.id
            u_pair_id, a_pair_id = u_pair.id, a_pair.id

    async with LifespanManager(app):
        app.state.auth_provider = _DualTeamAuthProvider()
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app, raise_app_exceptions=False),
            base_url="http://test",
        ) as client:
            # 7a: FAILED with cross-team incident_id -> 403
            r_7a = await client.post(
                f"/api/v1/copilot/conversations/{conv_id}/operations/{op_7a}/reconcile",
                headers=headers,
            )
            assert r_7a.status_code == 403, r_7a.text
            assert r_7a.json()["detail"]["code"] == "COPILOT_OWNERSHIP_INTEGRITY_VIOLATION"
            assert beta_secret not in r_7a.text

            # 7b: FAILED with same-team incident_id -> safe_to_retry=False
            r_7b = await client.post(
                f"/api/v1/copilot/conversations/{conv_id}/operations/{op_7b}/reconcile",
                headers=headers,
            )
            assert r_7b.status_code == 200, r_7b.text
            assert r_7b.json()["safe_to_retry"] is False
            assert r_7b.json()["incident"]["id"] == str(inc_alpha_id)

            # 7c-pair: UNCERTAIN with persisted (user, assistant) msgs -> COMPLETED, safe_to_retry=False
            r_7cp = await client.post(
                f"/api/v1/copilot/conversations/{conv_id}/operations/{op_7c_pair}/reconcile",
                headers=headers,
            )
            assert r_7cp.status_code == 200, r_7cp.text
            b_7cp = r_7cp.json()
            assert b_7cp["operation_status"] == "COMPLETED"
            assert b_7cp["reconciled_action"] == "recovered_existing_messages"
            assert b_7cp["safe_to_retry"] is False
            assert b_7cp["user_message"]["id"] == u_pair_id
            assert b_7cp["assistant_message"]["id"] == a_pair_id

            # 7c-partial: UNCERTAIN with only user_message_id -> stays UNCERTAIN, safe_to_retry=False
            r_7cpart = await client.post(
                f"/api/v1/copilot/conversations/{conv_id}/operations/{op_7c_partial}/reconcile",
                headers=headers,
            )
            assert r_7cpart.status_code == 200, r_7cpart.text
            b_7cpart = r_7cpart.json()
            assert b_7cpart["operation_status"] == "UNCERTAIN"
            assert b_7cpart["reconciled_action"] == "manual_review_required"
            assert b_7cpart["safe_to_retry"] is False
