"""Phase 9.0 Stage 1.0.2 Audit Remediation Batch 1: A-06 & A-05.

- A-06: Fail-Closed ownership integrity verification across all 5 Copilot indirect
  dereference paths (sync/detail, completed/failed replay, expired-lease recovery,
  reconcile fast paths, reconcile recovery) + read-only preflight check.
  Preserves direct endpoint 404 anti-enumeration policy.
- A-05: Unified shared-exit allowlist projection & legacy free-text redaction across
  all shared exits (DTO, list, paged, detail, nested Copilot incident, REST traces,
  paged traces, live SSE, OutboxRelay -> Redis Stream, DLQ list & detail), while
  preserving registered A2A peer/skill routing, non-Copilot incidents, and private
  Copilot conversation messages.

Runs exclusively against real PostgreSQL 16 and Redis 7 (zero SQLite, zero mocked DB).
"""

from __future__ import annotations

import asyncio
from datetime import datetime, timedelta, timezone
import hashlib
import json
from uuid import UUID, uuid4

from asgi_lifespan import LifespanManager
import httpx
import pytest
from sqlalchemy import func, select, text

from app.agents.reliability import OutboxRelay
from app.auth.rbac import Actor, Role
from app.config import Settings, get_settings
from app.copilot import service as copilot_service
from app.db.models import (
    A2APeer,
    AgentTask,
    CopilotConversation,
    CopilotMessage,
    CopilotMessageOperation,
    Incident,
    OutboxEvent,
    TraceEvent,
)
from app.redis_bus.events import incident_events_stream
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
        rbac_viewer_token="viewer-p90s102-ab1-token",
        rbac_approver_token="alpha-approver-ab1-token",
    )


class _DualTeamAuthProvider:
    async def authenticate(self, token: str) -> Actor | None:
        if token == "alpha-approver-ab1-token":
            return Actor(actor_id="alpha-sre", role=Role.SRE_APPROVER, team_id="team-alpha")
        if token == "beta-approver-ab1-token":
            return Actor(actor_id="beta-sre", role=Role.SRE_APPROVER, team_id="team-beta")
        if token == "viewer-p90s102-ab1-token":
            return Actor(actor_id="alpha-viewer", role=Role.VIEWER, team_id="team-alpha")
        return None


def _auth(token: str) -> dict[str, str]:
    return {"Authorization": f"Bearer {token}"}


def _msg_hash(content: str) -> str:
    return hashlib.sha256(content.strip().encode("utf-8")).hexdigest()


@pytest.mark.asyncio
async def test_a06_cross_team_active_incident_blocked_on_detail_and_sync_without_db_mutation(
    pg_engine_and_factory,
    redis_bus,
) -> None:
    _, session_factory = pg_engine_and_factory
    now = datetime.now(timezone.utc)
    beta_title = "SENTINEL_BETA_SECRET_INCIDENT_TITLE"
    beta_bb = "SENTINEL_BETA_BB_VALUE"

    async with session_factory() as sess:
        async with sess.begin():
            inc_beta = Incident(
                title=beta_title,
                severity="P1",
                service_name="billing-core",
                team_id="team-beta",
                fault_type="slow_sql_lock_contention",
                status="PENDING_APPROVAL",
                alert_payload={"source": "manual", "note": beta_bb},
                blackboard={"stage": "PENDING_APPROVAL", "secret_note": beta_bb},
                created_at=now,
                updated_at=now,
            )
            sess.add(inc_beta)
            await sess.flush()
            beta_task = AgentTask(
                incident_id=inc_beta.id,
                agent_role="COORDINATOR",
                step_order=10,
                action_type="ORCHESTRATE",
                status="DEAD_LETTER",
                input_payload={},
                attempt_count=3,
                error_message="beta internal error",
                dead_letter_reason="Exhausted retries",
                dead_lettered_at=now,
                created_at=now,
            )
            conv_alpha = CopilotConversation(
                owner_actor_id="alpha-sre",
                owner_role="SRE_APPROVER",
                team_id="team-alpha",
                title="Alpha Private Conv",
                status="DIAGNOSING",
                active_incident_id=inc_beta.id,  # corrupted cross-team FK
                pending_context={},
                version=2,
                created_at=now,
                updated_at=now,
            )
            sess.add_all([beta_task, conv_alpha])
            await sess.flush()
            inc_beta_id = inc_beta.id
            beta_task_id = beta_task.id
            conv_alpha_id = conv_alpha.id

    app = create_app(settings=_make_settings())
    alpha_h = _auth("alpha-approver-ab1-token")
    async with LifespanManager(app):
        app.state.auth_provider = _DualTeamAuthProvider()
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app, raise_app_exceptions=False),
            base_url="http://test",
        ) as client:
            r_detail = await client.get(f"/api/v1/copilot/conversations/{conv_alpha_id}", headers=alpha_h)
            r_sync = await client.post(f"/api/v1/copilot/conversations/{conv_alpha_id}/sync", headers=alpha_h)

            for r in (r_detail, r_sync):
                assert r.status_code == 403, f"expected 403, got {r.status_code}: {r.text}"
                assert r.json()["detail"]["code"] == "COPILOT_OWNERSHIP_INTEGRITY_VIOLATION"
                assert beta_title not in r.text
                assert beta_bb not in r.text
                assert "team-beta" not in r.text
                assert str(inc_beta_id) not in r.text

            # Direct DLQ endpoint must retain uniform 404 anti-enumeration
            r_dlq = await client.get(f"/api/v1/reliability/dlq/task/{beta_task_id}", headers=alpha_h)
            assert r_dlq.status_code == 404
            assert r_dlq.json()["detail"] == "DLQ item not found"

    async with session_factory() as sess:
        conv_after = (
            await sess.execute(select(CopilotConversation).where(CopilotConversation.id == conv_alpha_id))
        ).scalar_one()
        msg_count = int(
            (
                await sess.execute(
                    select(func.count(CopilotMessage.id)).where(
                        CopilotMessage.conversation_id == conv_alpha_id
                    )
                )
            ).scalar_one()
        )
        assert conv_after.status == "DIAGNOSING"
        assert conv_after.version == 2
        assert conv_after.active_incident_id == inc_beta_id
        assert msg_count == 0


@pytest.mark.asyncio
async def test_a06_cross_team_and_cross_conv_indirect_refs_blocked_on_replay_and_reconcile(
    pg_engine_and_factory,
    redis_bus,
) -> None:
    _, session_factory = pg_engine_and_factory
    now = datetime.now(timezone.utc)
    beta_sentinel = "SENTINEL_BETA_REPLAY_SECRET"
    other_conv_msg_sentinel = "SENTINEL_OTHER_CONV_MSG"
    content = "帮我排查 order-ledger 的 PostgreSQL 慢 SQL 锁争用"
    req_hash = _msg_hash(content)

    op_replay_beta = f"op-a06-rbeta-{uuid4().hex[:12]}"
    op_replay_xconv = f"op-a06-rxconv-{uuid4().hex[:12]}"
    op_rec_beta = f"op-a06-recbeta-{uuid4().hex[:12]}"
    op_rec_xconv = f"op-a06-recxconv-{uuid4().hex[:12]}"
    op_takeover_beta = f"op-a06-tkbeta-{uuid4().hex[:12]}"
    op_valid_ok = f"op-a06-valid-{uuid4().hex[:12]}"

    async with session_factory() as sess:
        async with sess.begin():
            inc_beta = Incident(
                title=beta_sentinel,
                severity="P1",
                service_name="billing-core",
                team_id="team-beta",
                fault_type="slow_sql_lock_contention",
                status="OPEN",
                alert_payload={"source": "manual", "note": beta_sentinel},
                blackboard={"stage": "OPEN", "note": beta_sentinel},
                created_at=now,
                updated_at=now,
            )
            inc_alpha_ok = Incident(
                title="Valid Alpha Incident",
                severity="P1",
                service_name="order-ledger",
                team_id="team-alpha",
                fault_type="slow_sql_lock_contention",
                status="OPEN",
                alert_payload={"source": "copilot_readonly", "service_name": "order-ledger"},
                blackboard={"stage": "OPEN"},
                created_at=now,
                updated_at=now,
            )
            conv_a1 = CopilotConversation(
                owner_actor_id="alpha-sre",
                owner_role="SRE_APPROVER",
                team_id="team-alpha",
                title="Alpha Conv 1",
                status="ACTIVE",
                active_incident_id=None,
                pending_context={},
                version=1,
            )
            conv_a2 = CopilotConversation(
                owner_actor_id="alpha-sre",
                owner_role="SRE_APPROVER",
                team_id="team-alpha",
                title="Alpha Conv 2",
                status="ACTIVE",
                active_incident_id=None,
                pending_context={},
                version=1,
            )
            sess.add_all([inc_beta, inc_alpha_ok, conv_a1, conv_a2])
            await sess.flush()

            # Derived key incident for op_takeover_beta intentionally planted in team-beta
            inc_beta_derived = Incident(
                idempotency_key=copilot_service.derive_copilot_incident_idempotency_key(
                    team_id="team-alpha",
                    owner_actor_id="alpha-sre",
                    conversation_id=conv_a1.id,
                    operation_id=op_takeover_beta,
                ),
                title=beta_sentinel,
                severity="P1",
                service_name="order-ledger",
                team_id="team-beta",
                fault_type="slow_sql_lock_contention",
                status="OPEN",
                alert_payload={"source": "copilot_readonly"},
                blackboard={"stage": "OPEN", "note": beta_sentinel},
                created_at=now,
                updated_at=now,
            )
            sess.add(inc_beta_derived)

            u_ok = CopilotMessage(
                conversation_id=conv_a1.id, role="user", message_type="query", content=content
            )
            a_ok = CopilotMessage(
                conversation_id=conv_a1.id, role="assistant", message_type="plan", content="valid plan",
                incident_id=inc_alpha_ok.id,
            )
            m_other_conv = CopilotMessage(
                conversation_id=conv_a2.id, role="user", message_type="query", content=other_conv_msg_sentinel
            )
            sess.add_all([u_ok, a_ok, m_other_conv])
            await sess.flush()

            sess.add_all(
                [
                    # Case A: COMPLETED replay pointing to team-beta Incident
                    CopilotMessageOperation(
                        conversation_id=conv_a1.id, owner_actor_id="alpha-sre",
                        operation_id=op_replay_beta, request_hash=req_hash,
                        status="COMPLETED", fencing_token=1,
                        user_message_id=u_ok.id, assistant_message_id=a_ok.id,
                        incident_id=inc_beta.id,
                    ),
                    # Case B: COMPLETED replay pointing to msg in conv_a2 (cross-conv)
                    CopilotMessageOperation(
                        conversation_id=conv_a1.id, owner_actor_id="alpha-sre",
                        operation_id=op_replay_xconv, request_hash=req_hash,
                        status="COMPLETED", fencing_token=1,
                        user_message_id=m_other_conv.id, assistant_message_id=a_ok.id,
                        incident_id=inc_alpha_ok.id,
                    ),
                    # Case C1: UNCERTAIN reconcile pointing to team-beta Incident
                    CopilotMessageOperation(
                        conversation_id=conv_a1.id, owner_actor_id="alpha-sre",
                        operation_id=op_rec_beta, request_hash=req_hash,
                        status="UNCERTAIN", fencing_token=2,
                        incident_id=inc_beta.id,
                    ),
                    # Case C2: UNCERTAIN reconcile with assistant_message_id in conv_a2
                    CopilotMessageOperation(
                        conversation_id=conv_a1.id, owner_actor_id="alpha-sre",
                        operation_id=op_rec_xconv, request_hash=req_hash,
                        status="UNCERTAIN", fencing_token=2,
                        assistant_message_id=m_other_conv.id,
                        incident_id=inc_alpha_ok.id,
                    ),
                    # Case D: Expired IN_PROGRESS takeover hitting derived-key Incident in team-beta
                    CopilotMessageOperation(
                        conversation_id=conv_a1.id, owner_actor_id="alpha-sre",
                        operation_id=op_takeover_beta, request_hash=req_hash,
                        status="IN_PROGRESS", fencing_token=1,
                        lease_owner="crashed-old-owner",
                        lease_expires_at=now - timedelta(seconds=60),
                    ),
                    # Case E: Valid same-team/same-conv COMPLETED replay
                    CopilotMessageOperation(
                        conversation_id=conv_a1.id, owner_actor_id="alpha-sre",
                        operation_id=op_valid_ok, request_hash=req_hash,
                        status="COMPLETED", fencing_token=1,
                        user_message_id=u_ok.id, assistant_message_id=a_ok.id,
                        incident_id=inc_alpha_ok.id,
                    ),
                ]
            )
            await sess.flush()
            c1_id = conv_a1.id
            inc_beta_id = inc_beta.id
            inc_beta_derived_id = inc_beta_derived.id
            c2_id = conv_a2.id

    app = create_app(settings=_make_settings())
    alpha_h = _auth("alpha-approver-ab1-token")
    async with LifespanManager(app):
        app.state.auth_provider = _DualTeamAuthProvider()
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app, raise_app_exceptions=False),
            base_url="http://test",
        ) as client:
            # Empty association positive path
            r_empty = await client.get(f"/api/v1/copilot/conversations/{c1_id}", headers=alpha_h)
            assert r_empty.status_code == 200, r_empty.text

            # Case A
            r_a = await client.post(
                f"/api/v1/copilot/conversations/{c1_id}/messages",
                headers=alpha_h,
                json={"content": content, "operation_id": op_replay_beta},
            )
            # Case B
            r_b = await client.post(
                f"/api/v1/copilot/conversations/{c1_id}/messages",
                headers=alpha_h,
                json={"content": content, "operation_id": op_replay_xconv},
            )
            # Case C1
            r_c1 = await client.post(
                f"/api/v1/copilot/conversations/{c1_id}/operations/{op_rec_beta}/reconcile",
                headers=alpha_h,
            )
            # Case C2
            r_c2 = await client.post(
                f"/api/v1/copilot/conversations/{c1_id}/operations/{op_rec_xconv}/reconcile",
                headers=alpha_h,
            )
            # Case D
            r_d = await client.post(
                f"/api/v1/copilot/conversations/{c1_id}/messages",
                headers=alpha_h,
                json={"content": content, "operation_id": op_takeover_beta},
            )

            for label, resp in (("A", r_a), ("B", r_b), ("C1", r_c1), ("C2", r_c2), ("D", r_d)):
                assert resp.status_code == 403, f"Case {label} expected 403, got {resp.status_code}: {resp.text}"
                assert resp.json()["detail"]["code"] == "COPILOT_OWNERSHIP_INTEGRITY_VIOLATION"
                assert beta_sentinel not in resp.text
                assert other_conv_msg_sentinel not in resp.text
                assert "team-beta" not in resp.text
                assert str(inc_beta_id) not in resp.text
                assert str(inc_beta_derived_id) not in resp.text
                assert str(c2_id) not in resp.text

            # Case E: Valid replay succeeds
            r_e = await client.post(
                f"/api/v1/copilot/conversations/{c1_id}/messages",
                headers=alpha_h,
                json={"content": content, "operation_id": op_valid_ok},
            )
            assert r_e.status_code == 200, r_e.text
            assert r_e.json()["idempotent_replay"] is True

    # Verify DB immutability on rejected reconcile & takeover rows
    async with session_factory() as sess:
        conv_after = (
            await sess.execute(select(CopilotConversation).where(CopilotConversation.id == c1_id))
        ).scalar_one()
        assert conv_after.version == 1
        assert conv_after.active_incident_id is None
        for op_name, exp_status, exp_tok in (
            (op_rec_beta, "UNCERTAIN", 2),
            (op_rec_xconv, "UNCERTAIN", 2),
            (op_takeover_beta, "IN_PROGRESS", 1),
        ):
            op_row = (
                await sess.execute(
                    select(CopilotMessageOperation).where(CopilotMessageOperation.operation_id == op_name)
                )
            ).scalar_one()
            assert op_row.status == exp_status
            assert op_row.fencing_token == exp_tok


@pytest.mark.asyncio
async def test_a06_ownership_integrity_preflight_detects_all_mismatch_types(
    pg_engine_and_factory,
    redis_bus,
) -> None:
    _, session_factory = pg_engine_and_factory
    async with session_factory() as sess:
        clean_report = await copilot_service.run_copilot_ownership_integrity_preflight(sess)
        assert clean_report["total_violations"] == 0

    now = datetime.now(timezone.utc)
    async with session_factory() as sess:
        async with sess.begin():
            inc_beta = Incident(
                title="Beta Inc", severity="P1", service_name="billing-core",
                team_id="team-beta", fault_type="slow_sql_lock_contention",
                status="OPEN", alert_payload={}, blackboard={}, created_at=now, updated_at=now,
            )
            conv_a1 = CopilotConversation(
                owner_actor_id="alpha-sre", owner_role="SRE_APPROVER", team_id="team-alpha",
                title="A1", status="ACTIVE", pending_context={}, version=1,
            )
            conv_a2 = CopilotConversation(
                owner_actor_id="alpha-sre", owner_role="SRE_APPROVER", team_id="team-alpha",
                title="A2", status="ACTIVE", pending_context={}, version=1,
            )
            sess.add_all([inc_beta, conv_a1, conv_a2])
            await sess.flush()
            # 1) conv.active_incident_id cross-team
            conv_a1.active_incident_id = inc_beta.id
            # 2) msg.incident_id cross-team
            m_bad_inc = CopilotMessage(
                conversation_id=conv_a1.id, role="assistant", message_type="plan",
                content="x", incident_id=inc_beta.id,
            )
            # msg belonging to conv_a2
            m_other = CopilotMessage(
                conversation_id=conv_a2.id, role="user", message_type="query", content="y",
            )
            sess.add_all([m_bad_inc, m_other])
            await sess.flush()
            # 3) op.incident_id cross-team + 4) op.user_message_id cross-conv
            sess.add(
                CopilotMessageOperation(
                    conversation_id=conv_a1.id, owner_actor_id="alpha-sre",
                    operation_id="op-preflight-1", request_hash=_msg_hash("z"),
                    status="COMPLETED", fencing_token=1,
                    incident_id=inc_beta.id, user_message_id=m_other.id,
                )
            )

    async with session_factory() as sess:
        report = await copilot_service.run_copilot_ownership_integrity_preflight(sess)
        assert report["conv_cross_team_incident"] == 1
        assert report["msg_cross_team_incident"] == 1
        assert report["op_cross_team_incident"] == 1
        assert report["op_cross_conv_message"] == 1
        assert report["total_violations"] == 4


@pytest.mark.asyncio
async def test_a05_legacy_copilot_free_text_redacted_across_all_shared_exits(
    pg_engine_and_factory,
    redis_bus,
) -> None:
    from app.api.schemas import IncidentSummaryOut

    _, session_factory = pg_engine_and_factory
    now = datetime.now(timezone.utc)
    legacy_conv_uuid = str(uuid4())
    trusted_peer_url = "http://trusted-peer.internal:8090"
    trusted_skill = "diagnose_neo4j_cypher"

    s_peer = "SENTINEL_LEGACY_PEER"
    s_skill = "SENTINEL_LEGACY_SKILL"
    s_query = "SENTINEL_LEGACY_NL_QUERY"
    s_summary = "SENTINEL_LEGACY_SUMMARY"
    s_extra = "SENTINEL_EXTRA_KEY"
    private_keep = "SENTINEL_PRIVATE_CHAT_KEEP"
    manual_keep = "MANUAL_PAYLOAD_KEEP"
    rogue_peer_url = f"http://rogue-legacy.invalid/{s_peer}"

    legacy_payload = {
        "source": "copilot_readonly",
        "fault_type": "slow_sql_lock_contention",
        "service_name": "order-ledger",
        "severity": "P1",
        "matched_runbook": "skill.pg16.lock_contention",
        "runbook_title": "PG Lock Contention",
        "planned_read_only_tools": ["inspect_pg_locks"],
        "target_a2a_peer": rogue_peer_url,
        "suggested_skill": s_skill,
        "nl_query": s_query,
        "parsed_summary": s_summary,
        "extra_private": s_extra,
        "team_id": "team-alpha",
    }

    async with session_factory() as sess:
        async with sess.begin():
            sess.add(
                A2APeer(
                    base_url=trusted_peer_url,
                    name="Trusted Peer",
                    description="Registered peer for A-05 test",
                    version="1.0.0",
                    agent_card={"name": "Trusted", "skills": [{"id": trusted_skill, "name": "Neo4j"}]},
                    enabled=True,
                    created_by="test",
                )
            )
            legacy_inc = Incident(
                idempotency_key=f"copilot:{legacy_conv_uuid}:op-leg-001",
                title="[P1] Legacy Copilot Incident",
                severity="P1",
                service_name="order-ledger",
                team_id="team-alpha",
                fault_type="slow_sql_lock_contention",
                status="RESOLVED",
                alert_payload=dict(legacy_payload),
                blackboard={"stage": "RESOLVED", "nl_intent": dict(legacy_payload)},
                created_at=now,
                updated_at=now,
                resolved_at=now,
            )
            valid_inc = Incident(
                idempotency_key="copilot:sha256:" + ("a" * 64),
                title="[P1] Valid Registered Copilot Incident",
                severity="P1",
                service_name="order-ledger",
                team_id="team-alpha",
                fault_type="slow_sql_lock_contention",
                status="OPEN",
                alert_payload={
                    "source": "copilot_readonly",
                    "fault_type": "slow_sql_lock_contention",
                    "service_name": "order-ledger",
                    "severity": "P1",
                    "matched_runbook": "skill.pg16.lock_contention",
                    "target_a2a_peer": trusted_peer_url,
                    "suggested_skill": trusted_skill,
                    "team_id": "team-alpha",
                },
                blackboard={
                    "stage": "OPEN",
                    "nl_intent": {
                        "source": "copilot_readonly",
                        "fault_type": "slow_sql_lock_contention",
                        "service_name": "order-ledger",
                        "matched_runbook": "skill.pg16.lock_contention",
                        "target_a2a_peer": trusted_peer_url,
                        "suggested_skill": trusted_skill,
                    },
                },
                created_at=now,
                updated_at=now,
            )
            manual_inc = Incident(
                idempotency_key="manual-alert-keep-001",
                title="[P1] Manual Alert Incident",
                severity="P1",
                service_name="payment-core",
                team_id="team-alpha",
                fault_type="db_connection_pool_exhausted",
                status="OPEN",
                alert_payload={"source": "manual", "custom_note": manual_keep},
                blackboard={"stage": "OPEN", "custom_bb": manual_keep},
                created_at=now,
                updated_at=now,
            )
            sess.add_all([legacy_inc, valid_inc, manual_inc])
            await sess.flush()

            tr_legacy = TraceEvent(
                incident_id=legacy_inc.id,
                agent_role="SYSTEM",
                event_type="NL_INCIDENT_CONFIRMED",
                risk_tier="NONE",
                summary=f"NL confirmed -> Runbook `skill.pg16.lock_contention` (peer={rogue_peer_url}, query={s_query})",
                payload=dict(legacy_payload),
            )
            tr_legacy_ob = TraceEvent(
                incident_id=legacy_inc.id,
                agent_role="SYSTEM",
                event_type="NL_INCIDENT_CONFIRMED",
                risk_tier="NONE",
                summary=f"Legacy outbox summary peer={rogue_peer_url} {s_summary}",
                payload={**legacy_payload, "traceparent": "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"},
            )
            tr_valid = TraceEvent(
                incident_id=valid_inc.id,
                agent_role="SYSTEM",
                event_type="NL_INCIDENT_CONFIRMED",
                risk_tier="NONE",
                summary=f"Copilot read-only diagnostic launched -> Runbook `skill.pg16.lock_contention` (service=order-ledger, peer={trusted_peer_url})",
                payload={
                    "source": "copilot_readonly",
                    "fault_type": "slow_sql_lock_contention",
                    "service_name": "order-ledger",
                    "matched_runbook": "skill.pg16.lock_contention",
                    "target_a2a_peer": trusted_peer_url,
                    "suggested_skill": trusted_skill,
                },
            )
            sess.add_all([tr_legacy, tr_legacy_ob, tr_valid])
            await sess.flush()

            ob_pending = OutboxEvent(
                incident_id=legacy_inc.id,
                trace_event_id=tr_legacy_ob.id,
                event_type="NL_INCIDENT_CONFIRMED",
                payload={
                    "id": tr_legacy_ob.id,
                    "incident_id": str(legacy_inc.id),
                    "agent_role": "SYSTEM",
                    "event_type": "NL_INCIDENT_CONFIRMED",
                    "risk_tier": "NONE",
                    "summary": tr_legacy_ob.summary,
                    "payload": dict(tr_legacy_ob.payload),
                    "traceparent": "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
                },
                status="PENDING",
                retry_count=0,
                created_at=now,
            )
            ob_dlq = OutboxEvent(
                incident_id=legacy_inc.id,
                trace_event_id=tr_legacy.id,
                event_type="NL_INCIDENT_CONFIRMED",
                payload={
                    "id": tr_legacy.id,
                    "incident_id": str(legacy_inc.id),
                    "summary": tr_legacy.summary,
                    "payload": dict(legacy_payload),
                },
                status="DEAD_LETTER",
                retry_count=5,
                last_error=f"publish failed key=copilot:{legacy_conv_uuid}:op-leg-001 peer={rogue_peer_url}",
                dead_letter_reason=f"Exhausted retries for copilot:{legacy_conv_uuid}:op-leg-001 {s_peer}",
                dead_lettered_at=now,
                created_at=now,
            )
            conv = CopilotConversation(
                owner_actor_id="alpha-sre",
                owner_role="SRE_APPROVER",
                team_id="team-alpha",
                title="Legacy Linked Conv",
                status="COMPLETED",
                active_incident_id=legacy_inc.id,
                pending_context={},
                version=1,
            )
            sess.add_all([ob_pending, ob_dlq, conv])
            await sess.flush()
            sess.add(
                CopilotMessage(
                    conversation_id=conv.id,
                    role="user",
                    message_type="query",
                    content=private_keep,
                    incident_id=legacy_inc.id,
                )
            )
            await sess.flush()

            legacy_inc_id = legacy_inc.id
            valid_inc_id = valid_inc.id
            manual_inc_id = manual_inc.id
            conv_id = conv.id
            ob_dlq_id = ob_dlq.id

            # 1. Direct DTO validation without context (must still fail-closed!)
            direct_json = IncidentSummaryOut.model_validate(legacy_inc).model_dump_json()
            for sent in (s_peer, s_skill, s_query, s_summary, s_extra, legacy_conv_uuid):
                assert sent not in direct_json, f"Direct DTO leaked {sent}"

    # 9. OutboxRelay -> real Redis 7 Stream must redact legacy free-text while keeping traceparent
    relay = OutboxRelay(session_factory=session_factory, redis_bus=redis_bus, batch_size=10)
    published = await relay.relay_once()
    assert published == 1
    stream_key = incident_events_stream(legacy_inc_id)
    raw_entries = await redis_bus.redis.xrange(stream_key)
    assert len(raw_entries) == 1
    entry_blob = json.dumps(raw_entries[0][1], ensure_ascii=False)
    for sent in (s_peer, s_skill, s_query, s_summary, s_extra, legacy_conv_uuid):
        assert sent not in entry_blob, f"Outbox Redis Stream leaked {sent}"
    assert "4bf92f3577b34da6a3ce929d0e0e4736" in entry_blob

    app = create_app(settings=_make_settings())
    alpha_h = _auth("alpha-approver-ab1-token")
    sentinels = (s_peer, s_skill, s_query, s_summary, s_extra, legacy_conv_uuid)
    async with LifespanManager(app):
        app.state.auth_provider = _DualTeamAuthProvider()
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app, raise_app_exceptions=False),
            base_url="http://test",
        ) as client:
            # 2-4. /incidents, /incidents/paged, /incidents/{id}
            r_list = await client.get("/api/v1/incidents", headers=alpha_h)
            r_paged = await client.get("/api/v1/incidents/paged", headers=alpha_h)
            r_det = await client.get(f"/api/v1/incidents/{legacy_inc_id}", headers=alpha_h)
            for name, r in (("list", r_list), ("paged", r_paged), ("detail", r_det)):
                assert r.status_code == 200
                for sent in sentinels:
                    assert sent not in r.text, f"{name} leaked {sent}"

            # 5. Copilot nested incident redacted while private chat message preserved
            r_conv = await client.get(f"/api/v1/copilot/conversations/{conv_id}", headers=alpha_h)
            r_sync = await client.post(f"/api/v1/copilot/conversations/{conv_id}/sync", headers=alpha_h)
            for name, r in (("conv_detail", r_conv), ("conv_sync", r_sync)):
                assert r.status_code == 200
                inc_blob = json.dumps(r.json()["incident"], ensure_ascii=False)
                for sent in sentinels:
                    assert sent not in inc_blob, f"{name} nested incident leaked {sent}"
                assert private_keep in json.dumps(r.json()["messages"], ensure_ascii=False)

            # 6-7. REST traces & paged traces
            r_tr = await client.get(f"/api/v1/incidents/{legacy_inc_id}/traces", headers=alpha_h)
            r_trp = await client.get("/api/v1/traces/paged", headers=alpha_h)
            for name, r in (("traces", r_tr), ("traces_paged", r_trp)):
                assert r.status_code == 200
                for sent in sentinels:
                    assert sent not in r.text, f"{name} leaked {sent}"

            # 8. Live SSE stream (legacy_inc is RESOLVED so stream emits history + complete)
            sse_chunks: list[str] = []
            async with client.stream(
                "GET", f"/api/v1/incidents/{legacy_inc_id}/events", headers=alpha_h
            ) as sse_resp:
                assert sse_resp.status_code == 200
                async for line in sse_resp.aiter_lines():
                    sse_chunks.append(line)
                    if line.startswith("event: complete"):
                        break
            sse_blob = "\n".join(sse_chunks)
            assert "NL_INCIDENT_CONFIRMED" in sse_blob
            for sent in sentinels:
                assert sent not in sse_blob, f"SSE stream leaked {sent}"

            # 10. DLQ list & detail
            r_dlq_l = await client.get("/api/v1/reliability/dlq", headers=alpha_h)
            r_dlq_d = await client.get(f"/api/v1/reliability/dlq/outbox/{ob_dlq_id}", headers=alpha_h)
            for name, r in (("dlq_list", r_dlq_l), ("dlq_detail", r_dlq_d)):
                assert r.status_code == 200
                for sent in (s_peer, legacy_conv_uuid):
                    assert sent not in r.text, f"{name} leaked {sent}"

            # 11. Valid registered Copilot peer & skill preserved
            r_val = await client.get(f"/api/v1/incidents/{valid_inc_id}", headers=alpha_h)
            assert r_val.status_code == 200
            assert r_val.json()["alert_payload"]["target_a2a_peer"] == trusted_peer_url
            assert r_val.json()["alert_payload"]["suggested_skill"] == trusted_skill
            r_val_tr = await client.get(f"/api/v1/incidents/{valid_inc_id}/traces", headers=alpha_h)
            assert r_val_tr.status_code == 200
            assert trusted_peer_url in r_val_tr.text
            assert trusted_skill in r_val_tr.text

            # 12. Non-Copilot manual incident preserved unchanged
            r_man = await client.get(f"/api/v1/incidents/{manual_inc_id}", headers=alpha_h)
            assert r_man.status_code == 200
            assert r_man.json()["idempotency_key"] == "manual-alert-keep-001"
            assert r_man.json()["alert_payload"]["custom_note"] == manual_keep
