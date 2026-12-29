"""Phase 9.0 Stage 1.0.2 Batch 1: P1-3 (key collisions & unified validation) & P1-5 (leakage).

Runs against real PostgreSQL 16 and Redis 7 (zero SQLite, zero mocked DB).
"""

from __future__ import annotations

from datetime import datetime, timezone
import json
from uuid import uuid4

from asgi_lifespan import LifespanManager
import httpx
import pytest
from sqlalchemy import func, select

from app.agents.llm import MockLLMProvider, NLIncidentDraft
from app.config import Settings, get_settings
from app.db.models import A2APeer, AgentTask, Incident, OutboxEvent, TraceEvent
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
        rbac_viewer_token="viewer-p90s102-b1-token",
        rbac_approver_token="approver-p90s102-b1-token",
    )


def _auth(token: str) -> dict[str, str]:
    return {"Authorization": f"Bearer {token}"}


class _StaticDraftLLM(MockLLMProvider):
    def __init__(self, *, target_a2a_peer: str | None, suggested_skill: str | None) -> None:
        super().__init__()
        self._target_a2a_peer = target_a2a_peer
        self._suggested_skill = suggested_skill

    async def parse_nl_incident(self, **kwargs):
        return NLIncidentDraft(
            fault_type="slow_sql_lock_contention",
            service_name="order-ledger",
            matched_runbook="skill.pg16.lock_contention",
            target_a2a_peer=self._target_a2a_peer,
            suggested_skill=self._suggested_skill,
            severity="P1",
            parsed_summary="order-ledger 数据库锁争用排查",
        )


@pytest.mark.asyncio
async def test_p1_3_128char_operation_ids_differing_only_in_tail_bind_distinct_incidents(
    pg_engine_and_factory,
    redis_bus,
) -> None:
    _, session_factory = pg_engine_and_factory
    app = create_app(settings=_make_settings())
    headers = _auth("approver-p90s102-b1-token")

    prefix = "op-" + ("a" * 117)  # 120 chars
    op_a = prefix + "00000001"  # 128 chars
    op_b = prefix + "00000002"  # 128 chars
    assert len(op_a) == 128 and len(op_b) == 128 and op_a != op_b

    async with LifespanManager(app):
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app, raise_app_exceptions=False),
            base_url="http://test",
        ) as client:
            conv_id = (
                await client.post("/api/v1/copilot/conversations", headers=headers, json={})
            ).json()["id"]
            content = "帮我排查 order-ledger 的 PostgreSQL 慢 SQL 锁争用"

            r_a = await client.post(
                f"/api/v1/copilot/conversations/{conv_id}/messages",
                headers=headers,
                json={"content": content, "operation_id": op_a},
            )
            r_b = await client.post(
                f"/api/v1/copilot/conversations/{conv_id}/messages",
                headers=headers,
                json={"content": content, "operation_id": op_b},
            )
            assert r_a.status_code == 200, r_a.text
            assert r_b.status_code == 200, r_b.text
            body_a = r_a.json()
            body_b = r_b.json()
            assert body_b["idempotent_replay"] is False
            inc_a = body_a["incident"]["id"]
            inc_b = body_b["incident"]["id"]
            assert inc_a != inc_b, "Two distinct 128-char operation_ids collided onto the same Incident!"

            # Exact replays return their own original Incidents
            replay_a = await client.post(
                f"/api/v1/copilot/conversations/{conv_id}/messages",
                headers=headers,
                json={"content": content, "operation_id": op_a},
            )
            replay_b = await client.post(
                f"/api/v1/copilot/conversations/{conv_id}/messages",
                headers=headers,
                json={"content": content, "operation_id": op_b},
            )
            assert replay_a.status_code == 200
            assert replay_b.status_code == 200
            assert replay_a.json()["idempotent_replay"] is True
            assert replay_a.json()["incident"]["id"] == inc_a
            assert replay_b.json()["idempotent_replay"] is True
            assert replay_b.json()["incident"]["id"] == inc_b

            # Same operation_id with different content -> 409 IDEMPOTENCY_KEY_CONFLICT
            conflict = await client.post(
                f"/api/v1/copilot/conversations/{conv_id}/messages",
                headers=headers,
                json={"content": "帮我排查 catalog-gateway 的 Redis 缓存击穿", "operation_id": op_a},
            )
            assert conflict.status_code == 409
            assert conflict.json()["detail"]["code"] == "IDEMPOTENCY_KEY_CONFLICT"

    async with session_factory() as sess:
        inc_count = int((await sess.execute(select(func.count(Incident.id)))).scalar_one())
        assert inc_count == 2
        keys = list((await sess.execute(select(Incident.idempotency_key))).scalars().all())
        assert len(keys) == 2 and len(set(keys)) == 2
        for k in keys:
            assert k is not None
            assert k.startswith("copilot:sha256:"), f"Expected opaque hashed key, got {k}"
            assert len(k) == 79
            assert conv_id not in k


@pytest.mark.asyncio
async def test_p1_3_unified_header_and_body_operation_id_validation(
    pg_engine_and_factory,
    redis_bus,
) -> None:
    app = create_app(settings=_make_settings())
    headers = _auth("approver-p90s102-b1-token")
    content = "帮我排查 order-ledger 的 PostgreSQL 慢 SQL 锁争用"
    key_128 = "op-" + ("x" * 125)
    assert len(key_128) == 128

    async with LifespanManager(app):
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app, raise_app_exceptions=False),
            base_url="http://test",
        ) as client:
            conv_id = (
                await client.post("/api/v1/copilot/conversations", headers=headers, json={})
            ).json()["id"]

            # 1. Body != Header mismatch -> 400 IDEMPOTENCY_KEY_HEADER_MISMATCH
            r_mismatch = await client.post(
                f"/api/v1/copilot/conversations/{conv_id}/messages",
                headers={**headers, "Idempotency-Key": "op-header-123456"},
                json={"content": content, "operation_id": "op-body-987654"},
            )
            assert r_mismatch.status_code == 400, r_mismatch.text
            assert r_mismatch.json()["detail"]["code"] == "IDEMPOTENCY_KEY_HEADER_MISMATCH"

            # 2. Matching Body + Header 128-char key -> 200 and replay works
            r_match = await client.post(
                f"/api/v1/copilot/conversations/{conv_id}/messages",
                headers={**headers, "Idempotency-Key": key_128},
                json={"content": content, "operation_id": key_128},
            )
            assert r_match.status_code == 200, r_match.text
            r_match_replay = await client.post(
                f"/api/v1/copilot/conversations/{conv_id}/messages",
                headers={**headers, "Idempotency-Key": key_128},
                json={"content": content, "operation_id": key_128},
            )
            assert r_match_replay.status_code == 200
            assert r_match_replay.json()["idempotent_replay"] is True
            assert r_match_replay.json()["incident"]["id"] == r_match.json()["incident"]["id"]

            # 3. Header-only valid 128-char key -> 200
            hdr_only_key = "op-" + ("y" * 125)
            r_hdr = await client.post(
                f"/api/v1/copilot/conversations/{conv_id}/messages",
                headers={**headers, "Idempotency-Key": hdr_only_key},
                json={"content": content},
            )
            assert r_hdr.status_code == 200, r_hdr.text
            assert r_hdr.json()["operation_id"] == hdr_only_key

            # 4. Header-only short (<8 chars) -> 422
            r_short = await client.post(
                f"/api/v1/copilot/conversations/{conv_id}/messages",
                headers={**headers, "Idempotency-Key": "short"},
                json={"content": content},
            )
            assert r_short.status_code == 422, r_short.text

            # 5. Header-only too long (129 chars) -> 422
            r_long = await client.post(
                f"/api/v1/copilot/conversations/{conv_id}/messages",
                headers={**headers, "Idempotency-Key": "op-" + ("z" * 126)},
                json={"content": content},
            )
            assert r_long.status_code == 422, r_long.text

            # 6. Header-only invalid whitespace/control chars -> 422
            r_bad_hdr = await client.post(
                f"/api/v1/copilot/conversations/{conv_id}/messages",
                headers={**headers, "Idempotency-Key": "op-bad key 12345"},
                json={"content": content},
            )
            assert r_bad_hdr.status_code == 422, r_bad_hdr.text

            # 7. Body invalid chars -> 422
            r_bad_body = await client.post(
                f"/api/v1/copilot/conversations/{conv_id}/messages",
                headers=headers,
                json={"content": content, "operation_id": "op-bad key 12345"},
            )
            assert r_bad_body.status_code == 422, r_bad_body.text


@pytest.mark.asyncio
async def test_p1_5_no_private_uuid_or_unregistered_model_fields_in_shared_records(
    pg_engine_and_factory,
    redis_bus,
) -> None:
    _, session_factory = pg_engine_and_factory
    app = create_app(settings=_make_settings())
    approver_h = _auth("approver-p90s102-b1-token")
    viewer_h = _auth("viewer-p90s102-b1-token")

    leak_peer = "https://evil.internal/exfil?tok=LEAK_PEER_999"
    leak_skill = "unregistered_free_text_LEAK_SKILL_888"

    async with LifespanManager(app):
        app.state.orchestrator.llm = _StaticDraftLLM(
            target_a2a_peer=leak_peer,
            suggested_skill=leak_skill,
        )
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app, raise_app_exceptions=False),
            base_url="http://test",
        ) as client:
            conv_id = (
                await client.post("/api/v1/copilot/conversations", headers=approver_h, json={})
            ).json()["id"]
            op_id = f"op-p15-{uuid4().hex}"
            turn = await client.post(
                f"/api/v1/copilot/conversations/{conv_id}/messages",
                headers=approver_h,
                json={
                    "content": "帮我排查 order-ledger 的 PostgreSQL 慢 SQL 锁争用",
                    "operation_id": op_id,
                },
            )
            assert turn.status_code == 200, turn.text
            inc_id = turn.json()["incident"]["id"]
            assert turn.json()["incident"]["idempotency_key"] is None

            # Owner can still read private conversation normally
            owner_conv = await client.get(
                f"/api/v1/copilot/conversations/{conv_id}", headers=approver_h
            )
            assert owner_conv.status_code == 200
            assert owner_conv.json()["id"] == conv_id
            assert owner_conv.json()["incident"]["idempotency_key"] is None

            # Shared HTTP API as same-team VIEWER
            v_list = await client.get("/api/v1/incidents", headers=viewer_h)
            v_paged = await client.get("/api/v1/incidents/paged", headers=viewer_h)
            v_detail = await client.get(f"/api/v1/incidents/{inc_id}", headers=viewer_h)
            v_traces = await client.get(f"/api/v1/incidents/{inc_id}/traces", headers=viewer_h)
            v_tpaged = await client.get("/api/v1/traces/paged", headers=viewer_h)
            for resp in (v_list, v_paged, v_detail, v_traces, v_tpaged):
                assert resp.status_code == 200
                for sentinel in (conv_id, "LEAK_PEER_999", "LEAK_SKILL_888", op_id):
                    assert sentinel not in resp.text, f"Sentinel {sentinel} leaked in {resp.request.url}"
            assert v_detail.json()["idempotency_key"] is None
            assert v_detail.json()["alert_payload"]["target_a2a_peer"] is None
            assert v_detail.json()["alert_payload"]["suggested_skill"] is None

    async with session_factory() as sess:
        inc = (await sess.execute(select(Incident))).scalar_one()
        inc_blob = json.dumps(
            {
                "idempotency_key": inc.idempotency_key,
                "title": inc.title,
                "alert_payload": inc.alert_payload,
                "blackboard": inc.blackboard,
                "root_cause_summary": inc.root_cause_summary,
            },
            ensure_ascii=False,
        )
        traces = list((await sess.execute(select(TraceEvent))).scalars().all())
        outboxes = list((await sess.execute(select(OutboxEvent))).scalars().all())
        tasks = list((await sess.execute(select(AgentTask))).scalars().all())
        trace_blob = json.dumps(
            [{"summary": t.summary, "payload": t.payload} for t in traces], ensure_ascii=False
        )
        outbox_blob = json.dumps([o.payload for o in outboxes], ensure_ascii=False)
        task_blob = json.dumps(
            [{"in": t.input_payload, "out": t.output_payload} for t in tasks], ensure_ascii=False
        )
        for name, blob in (
            ("Incident", inc_blob),
            ("TraceEvent", trace_blob),
            ("OutboxEvent", outbox_blob),
            ("AgentTask", task_blob),
        ):
            for sentinel in (conv_id, "LEAK_PEER_999", "LEAK_SKILL_888", op_id):
                assert sentinel not in blob, f"Sentinel {sentinel} leaked in DB {name}!"
        assert inc.alert_payload["target_a2a_peer"] is None
        assert inc.alert_payload["suggested_skill"] is None


@pytest.mark.asyncio
async def test_p1_5_registered_a2a_peer_and_skill_allowed_while_unregistered_rejected(
    pg_engine_and_factory,
    redis_bus,
) -> None:
    _, session_factory = pg_engine_and_factory
    peer_url = "http://peer-guidance.internal:8100"

    async with session_factory() as sess:
        async with sess.begin():
            sess.add(
                A2APeer(
                    base_url=peer_url,
                    name="Guidance Peer",
                    description="Test peer",
                    version="1.0.0",
                    agent_card={
                        "name": "Guidance Peer",
                        "skills": [{"id": "diagnose_neo4j_cypher", "name": "Neo4j Diag"}],
                    },
                    enabled=True,
                )
            )

    app = create_app(settings=_make_settings())
    approver_h = _auth("approver-p90s102-b1-token")
    viewer_h = _auth("viewer-p90s102-b1-token")

    async with LifespanManager(app):
        # Avoid slow DNS inside test by short-circuiting live card fetch to fallback DB card
        async def _fake_discover(base_url: str, use_cache: bool = True):
            from app.a2a.client import A2AClientError

            raise A2AClientError("A2A_UNREACHABLE", "offline test peer")

        app.state.a2a_client.discover_agent_card = _fake_discover

        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app, raise_app_exceptions=False),
            base_url="http://test",
        ) as client:
            conv_id = (
                await client.post("/api/v1/copilot/conversations", headers=approver_h, json={})
            ).json()["id"]
            msg = "帮我排查 order-ledger 的 PostgreSQL 慢 SQL 锁争用"

            # Case A: registered peer + registered peer skill -> both preserved
            app.state.orchestrator.llm = _StaticDraftLLM(
                target_a2a_peer=peer_url + "/",
                suggested_skill="diagnose_neo4j_cypher",
            )
            r_a = await client.post(
                f"/api/v1/copilot/conversations/{conv_id}/messages",
                headers=approver_h,
                json={"content": msg, "operation_id": f"op-reg-a-{uuid4().hex}"},
            )
            assert r_a.status_code == 200, r_a.text
            ap_a = r_a.json()["incident"]["alert_payload"]
            assert ap_a["target_a2a_peer"] == peer_url
            assert ap_a["suggested_skill"] == "diagnose_neo4j_cypher"

            # Case B: registered peer + unregistered skill -> peer preserved, skill dropped
            app.state.orchestrator.llm = _StaticDraftLLM(
                target_a2a_peer=peer_url,
                suggested_skill="rogue_skill_xyz",
            )
            r_b = await client.post(
                f"/api/v1/copilot/conversations/{conv_id}/messages",
                headers=approver_h,
                json={"content": msg, "operation_id": f"op-reg-b-{uuid4().hex}"},
            )
            assert r_b.status_code == 200, r_b.text
            inc_b_id = r_b.json()["incident"]["id"]
            ap_b = r_b.json()["incident"]["alert_payload"]
            assert ap_b["target_a2a_peer"] == peer_url
            assert ap_b["suggested_skill"] is None
            traces_b = await client.get(f"/api/v1/incidents/{inc_b_id}/traces", headers=viewer_h)
            assert "rogue_skill_xyz" not in traces_b.text

            # Case C: no peer + registered local skill vs unregistered free-text skill
            app.state.orchestrator.llm = _StaticDraftLLM(
                target_a2a_peer=None,
                suggested_skill="skill.pg16.lock_contention",
            )
            r_c1 = await client.post(
                f"/api/v1/copilot/conversations/{conv_id}/messages",
                headers=approver_h,
                json={"content": msg, "operation_id": f"op-reg-c1-{uuid4().hex}"},
            )
            assert r_c1.status_code == 200
            assert r_c1.json()["incident"]["alert_payload"]["suggested_skill"] == "skill.pg16.lock_contention"

            app.state.orchestrator.llm = _StaticDraftLLM(
                target_a2a_peer=None,
                suggested_skill="freeform_unregistered_skill_abc",
            )
            r_c2 = await client.post(
                f"/api/v1/copilot/conversations/{conv_id}/messages",
                headers=approver_h,
                json={"content": msg, "operation_id": f"op-reg-c2-{uuid4().hex}"},
            )
            assert r_c2.status_code == 200
            assert r_c2.json()["incident"]["alert_payload"]["suggested_skill"] is None
            assert "freeform_unregistered_skill_abc" not in r_c2.text


@pytest.mark.asyncio
async def test_p1_5_legacy_historical_copilot_incident_redacted_and_non_copilot_preserved(
    pg_engine_and_factory,
    redis_bus,
) -> None:
    _, session_factory = pg_engine_and_factory
    legacy_conv_uuid = str(uuid4())
    legacy_key = f"copilot:{legacy_conv_uuid}:op-legacy-123456"
    non_copilot_key = "alert-manual-key-001"
    now = datetime.now(timezone.utc)

    async with session_factory() as sess:
        async with sess.begin():
            legacy_inc = Incident(
                idempotency_key=legacy_key,
                title="[P1] Legacy Copilot Incident",
                severity="P1",
                service_name="order-ledger",
                team_id="default-sre-team",
                fault_type="slow_sql_lock_contention",
                status="OPEN",
                alert_payload={"source": "copilot_readonly"},
                blackboard={"stage": "OPEN"},
                created_at=now,
                updated_at=now,
            )
            manual_inc = Incident(
                idempotency_key=non_copilot_key,
                title="[P1] Manual Alert Incident",
                severity="P1",
                service_name="payment-core",
                team_id="default-sre-team",
                fault_type="db_connection_pool_exhausted",
                status="OPEN",
                alert_payload={"source": "manual"},
                blackboard={"stage": "OPEN"},
                created_at=now,
                updated_at=now,
            )
            sess.add_all([legacy_inc, manual_inc])
            await sess.flush()
            legacy_id = str(legacy_inc.id)
            manual_id = str(manual_inc.id)

    app = create_app(settings=_make_settings())
    viewer_h = _auth("viewer-p90s102-b1-token")

    async with LifespanManager(app):
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app, raise_app_exceptions=False),
            base_url="http://test",
        ) as client:
            r_list = await client.get("/api/v1/incidents", headers=viewer_h)
            r_paged = await client.get("/api/v1/incidents/paged", headers=viewer_h)
            r_leg = await client.get(f"/api/v1/incidents/{legacy_id}", headers=viewer_h)
            r_man = await client.get(f"/api/v1/incidents/{manual_id}", headers=viewer_h)

            for r in (r_list, r_paged, r_leg):
                assert r.status_code == 200
                assert legacy_conv_uuid not in r.text, f"Legacy conv UUID leaked in {r.request.url}"

            assert r_leg.json()["idempotency_key"] is None
            assert r_man.status_code == 200
            assert r_man.json()["idempotency_key"] == non_copilot_key
            by_id = {it["id"]: it for it in r_list.json()}
            assert by_id[legacy_id]["idempotency_key"] is None
            assert by_id[manual_id]["idempotency_key"] == non_copilot_key
