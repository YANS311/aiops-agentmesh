"""Phase 8.7: Independent RED -> GREEN tests for all 6 cross-functional PR #1 hardening items.

Covers:
1. SEC: Cross-database session isolation (`pg_stat_activity.datid` & `datname`, never `current_database()`).
2. SEC: DDL-free read-only `get_write_stop_state` + Fail-Closed when table or authoritative row is missing.
3. SEC: `/execute` distinguishes active worker lease (`409 EXECUTION_IN_PROGRESS`, zero interference)
        vs expired/stale lease takeover (`403` + `NEEDS_HUMAN_REVIEW`).
4. SRE: Lightweight heartbeat file freshness liveness probes for Relay and Worker (zero Python/DB boot).
5. SEC: Alpine 3.24 base images across backend/frontend Dockerfiles + pinned identical Trivy version in CI/CD.
6. NET & SRE: Helm Ingress strict `/api` prefix guard + `secrets.migrationExistingSecret` DDL/runtime separation.
"""

from __future__ import annotations

import asyncio
from datetime import datetime, timedelta, timezone
import os
from pathlib import Path
import re
import shutil
import subprocess
import time
from typing import Any
from urllib.parse import urlparse, urlunparse

from asgi_lifespan import LifespanManager
import httpx
import pytest
from sqlalchemy import select, text
from sqlalchemy.ext.asyncio import create_async_engine
import yaml

from app.agents.orchestrator import AIOpsOrchestrator
from app.agents.reliability import OutboxRelay
from app.agents.tools import (
    PolicyViolationError,
    _collect_live_pg_remediation_targets,
    _live_pg_terminate_whitelisted_backends,
)
from app.agents.write_gate import assert_writes_allowed, get_write_stop_state
from app.config import Settings, get_settings
from app.db.base import init_db
from app.db.models import AgentTask, Incident, RemediationApproval
from app.main import create_app

REPO_ROOT = Path(__file__).resolve().parents[2]
HELM_IMAGE = "alpine/helm:3.16.4"


def _run_helm(*args: str) -> subprocess.CompletedProcess[str]:
    helm_bin = shutil.which("helm")
    if helm_bin:
        return subprocess.run([helm_bin, *args], cwd=str(REPO_ROOT), capture_output=True, text=True, check=False)
    mount_root = str(REPO_ROOT).replace("\\", "/")
    return subprocess.run(
        ["docker", "run", "--rm", "-v", f"{mount_root}:/work", "-w", "/work", HELM_IMAGE, *args],
        capture_output=True,
        text=True,
        check=False,
    )


def _replace_db_name(db_url: str, new_db: str) -> str:
    parsed = urlparse(db_url)
    return urlunparse(parsed._replace(path=f"/{new_db}"))


# ---------------------------------------------------------------------------
# Item 1 (SEC): Cross-DB same application_name isolation
# ---------------------------------------------------------------------------
@pytest.mark.asyncio
async def test_sec_cross_db_same_app_name_excluded_from_collection_and_execution(
    pg_engine_and_factory,
) -> None:
    """Two databases on the same PG16 instance with identical application_name:
    unauthorized DB session MUST be excluded from target collection and rejected at execution.
    """
    _, session_factory = pg_engine_and_factory
    settings = get_settings()
    auth_db_url = os.environ.get("TEST_DATABASE_URL", settings.test_database_url)
    other_db_name = "aiops_p87_other_db"
    other_db_url = _replace_db_name(auth_db_url, other_db_name)
    app_name = "p87_shared_app_svc"

    admin_engine = create_async_engine(auth_db_url, isolation_level="AUTOCOMMIT")
    other_engine = None
    auth_idle_engine = None
    try:
        async with admin_engine.connect() as admin_conn:
            auth_db_name = str((await admin_conn.execute(text("SELECT current_database()"))).scalar_one())
            exists = (
                await admin_conn.execute(
                    text("SELECT 1 FROM pg_database WHERE datname = :d"), {"d": other_db_name}
                )
            ).scalar_one_or_none()
            if not exists:
                await admin_conn.execute(text(f'CREATE DATABASE "{other_db_name}"'))

        # Non-superuser role so rolsuper=false filter allows both sessions to be candidates if unfiltered by DB
        role_name = "p87_nonsuper_tester"
        async with admin_engine.connect() as admin_conn:
            role_exists = (
                await admin_conn.execute(
                    text("SELECT 1 FROM pg_roles WHERE rolname = :r"), {"r": role_name}
                )
            ).scalar_one_or_none()
            if not role_exists:
                await admin_conn.execute(
                    text(f"CREATE ROLE {role_name} LOGIN PASSWORD 'p87_test_pass' NOSUPERUSER")
                )
            await admin_conn.execute(text(f'GRANT CONNECT ON DATABASE "{auth_db_name}" TO {role_name}'))
            await admin_conn.execute(text(f'GRANT CONNECT ON DATABASE "{other_db_name}" TO {role_name}'))

        parsed_auth = urlparse(auth_db_url)
        host_port = parsed_auth.hostname + (f":{parsed_auth.port}" if parsed_auth.port else "")
        auth_nonsuper_url = urlunparse(parsed_auth._replace(netloc=f"{role_name}:p87_test_pass@{host_port}"))
        other_nonsuper_url = _replace_db_name(auth_nonsuper_url, other_db_name)

        auth_idle_engine = create_async_engine(
            auth_nonsuper_url, connect_args={"server_settings": {"application_name": app_name}}
        )
        other_engine = create_async_engine(
            other_nonsuper_url, connect_args={"server_settings": {"application_name": app_name}}
        )

        # Hold one `idle in transaction` session in EACH database with the exact same application_name
        async with auth_idle_engine.connect() as auth_conn, other_engine.connect() as other_conn:
            await auth_conn.execute(text("SELECT 1"))  # opens tx -> idle in transaction
            auth_pid = int((await auth_conn.execute(text("SELECT pg_backend_pid()"))).scalar_one())

            await other_conn.execute(text("SELECT 1"))  # opens tx -> idle in transaction
            other_pid = int((await other_conn.execute(text("SELECT pg_backend_pid()"))).scalar_one())
            other_meta = (
                await other_conn.execute(
                    text(
                        "SELECT datid, datname, backend_start, usename "
                        "FROM pg_stat_activity WHERE pid = pg_backend_pid()"
                    )
                )
            ).one()

            async with session_factory() as probe_session:
                inst_id, collected_db, targets = await _collect_live_pg_remediation_targets(
                    probe_session, app_name, operation="terminate_idle_in_tx_and_recycle_pool"
                )
                assert collected_db == auth_db_name
                collected_pids = [t["pid"] for t in targets]
                assert auth_pid in collected_pids
                assert other_pid not in collected_pids, (
                    f"Cross-DB leak! Unauthorized DB ({other_db_name}) PID {other_pid} was included in {auth_db_name} targets!"
                )
                for t in targets:
                    assert isinstance(t.get("datid"), int) and t["datid"] > 0
                    assert t["database_name"] == auth_db_name

                # Defense-in-depth at execution time: forged approved_targets pointing to other_pid
                # (even with forged database_name=auth_db_name) MUST be rejected Fail-Closed!
                forged_target = {
                    "instance_id": inst_id,
                    "database_name": auth_db_name,
                    "datid": int(other_meta.datid),
                    "pid": other_pid,
                    "backend_start": other_meta.backend_start.isoformat(),
                    "application_name": app_name,
                    "usename": str(other_meta.usename),
                }
                with pytest.raises(PolicyViolationError, match="database|datname|datid"):
                    await _live_pg_terminate_whitelisted_backends(
                        {
                            "enable_live_remediation": True,
                            "db_session": probe_session,
                            "live_remediation_allowed_app_name": app_name,
                            "approved_targets": [forged_target],
                            "approved_target_count": 1,
                            "allowed_operation": "terminate_idle_in_tx_and_recycle_pool",
                        },
                        tool_name="terminate_idle_in_tx_and_recycle_pool",
                        fallback_sync_fn=lambda _: {},
                    )

            # Confirm unauthorized DB session was NOT terminated
            assert (await other_conn.execute(text("SELECT 1"))).scalar_one() == 1
    finally:
        if other_engine is not None:
            await other_engine.dispose()
        if auth_idle_engine is not None:
            await auth_idle_engine.dispose()
        async with admin_engine.connect() as admin_conn:
            await admin_conn.execute(
                text(
                    "SELECT pg_terminate_backend(pid) FROM pg_stat_activity "
                    "WHERE datname = :d AND pid <> pg_backend_pid()"
                ),
                {"d": other_db_name},
            )
            await admin_conn.execute(text(f'DROP DATABASE IF EXISTS "{other_db_name}"'))
        await admin_engine.dispose()


# ---------------------------------------------------------------------------
# Item 2 (SEC): DDL-free write_gate read + Fail-Closed on missing table/row
# ---------------------------------------------------------------------------
@pytest.mark.asyncio
async def test_sec_write_stop_read_is_ddl_free_and_fail_closed_when_table_or_row_missing(
    pg_engine_and_factory,
) -> None:
    engine, session_factory = pg_engine_and_factory
    try:
        # 1. Drop safety_write_controls -> read MUST NOT create table, write MUST be blocked
        async with engine.begin() as conn:
            await conn.execute(text("DROP TABLE IF EXISTS safety_write_controls"))

        state = await get_write_stop_state(session_factory)
        assert state["enabled"] is True
        assert state["fail_closed_fallback"] is True

        async with session_factory() as verify_sess:
            reg = (
                await verify_sess.execute(text("SELECT to_regclass('public.safety_write_controls')"))
            ).scalar_one_or_none()
            assert reg is None, (
                "get_write_stop_state MUST be purely read-only and must NOT recreate safety_write_controls via DDL!"
            )
            with pytest.raises(PolicyViolationError, match="missing|unavailable"):
                await assert_writes_allowed(verify_sess, entrypoint="p87_after_missing_table_read")

        # 2. Table exists but authoritative row is deleted -> BOTH read and write MUST be Fail-Closed
        await init_db(engine)
        async with engine.begin() as conn:
            await conn.execute(text("DELETE FROM safety_write_controls"))

        state_empty = await get_write_stop_state(session_factory)
        assert state_empty["enabled"] is True
        assert state_empty["fail_closed_fallback"] is True

        async with session_factory() as verify_sess:
            with pytest.raises(PolicyViolationError, match="authoritative|missing|unavailable"):
                await assert_writes_allowed(verify_sess, entrypoint="p87_empty_table")
    finally:
        await init_db(engine)
        async with engine.begin() as conn:
            await conn.execute(
                text(
                    "INSERT INTO safety_write_controls (control_key, enabled, reason, updated_by) "
                    "VALUES ('emergency_write_stop', FALSE, 'restored after test', 'system') "
                    "ON CONFLICT (control_key) DO UPDATE SET enabled = FALSE"
                )
            )


# ---------------------------------------------------------------------------
# Item 3 (SEC): Active lease -> 409 EXECUTION_IN_PROGRESS vs Expired lease -> NEEDS_HUMAN_REVIEW
# ---------------------------------------------------------------------------
@pytest.mark.asyncio
async def test_sec_executing_intent_active_lease_vs_expired_lease_takeover(
    pg_engine_and_factory,
) -> None:
    _, session_factory = pg_engine_and_factory
    base_cfg = get_settings()
    settings = Settings(
        _env_file=None,
        database_url=os.environ.get("TEST_DATABASE_URL", base_cfg.test_database_url),
        redis_url=os.environ.get("TEST_REDIS_URL", base_cfg.test_redis_url),
        llm_provider="mock",
        auto_init_db=False,
        embedded_workers=False,
        enable_fault_injection=True,
        enable_live_remediation=False,
        rbac_viewer_token="p87-viewer-token",
        rbac_approver_token="p87-approver-token",
        alertmanager_webhook_secret="p87-webhook-secret",
    )
    app = create_app(settings=settings, start_worker=False, auto_init_db=False)
    approver_h = {"Authorization": f"Bearer {settings.rbac_approver_token}"}

    async with LifespanManager(app):
        orch: AIOpsOrchestrator = app.state.orchestrator
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as client:
            # --- Scenario A: Active worker lease -> concurrent /execute returns 409, worker succeeds ---
            r_inj = await client.post(
                "/api/v1/incidents/inject",
                headers=approver_h,
                json={"scenario": "db_connection_pool_exhaustion", "service_name": "target_order_svc"},
            )
            assert r_inj.status_code == 201
            inc_id_a = r_inj.json()["id"]

            # Drive diagnosis to PENDING_APPROVAL
            while await orch.process_one_task("worker-a"):
                pass

            r_app = await client.post(
                f"/api/v1/incidents/{inc_id_a}/approve",
                headers=approver_h,
                json={"comment": "approve for active lease concurrency test"},
            )
            assert r_app.status_code == 200

            worker_in_phase_b = asyncio.Event()
            allow_phase_c = asyncio.Event()

            async def _pause_before_writeback(stage: str, hook_inc_id: Any) -> None:
                if stage == "after_tool_before_writeback" and str(hook_inc_id) == inc_id_a:
                    worker_in_phase_b.set()
                    await asyncio.wait_for(allow_phase_c.wait(), timeout=10.0)

            orch.execution_lifecycle_hook = _pause_before_writeback
            try:
                worker_task = asyncio.create_task(orch.process_one_task("worker-a"))
                await asyncio.wait_for(worker_in_phase_b.wait(), timeout=10.0)

                # Concurrent duplicate /execute while worker-a holds an active lease
                r_dup = await client.post(f"/api/v1/incidents/{inc_id_a}/execute", headers=approver_h)
                assert r_dup.status_code == 409, f"Expected 409 EXECUTION_IN_PROGRESS, got {r_dup.status_code}: {r_dup.text}"
                assert r_dup.json()["detail"]["code"] == "EXECUTION_IN_PROGRESS"

                # Release worker-a -> Phase C writeback MUST succeed undisturbed!
                allow_phase_c.set()
                assert await asyncio.wait_for(worker_task, timeout=10.0) is True
            finally:
                allow_phase_c.set()
                orch.execution_lifecycle_hook = None

            r_det_a = await client.get(f"/api/v1/incidents/{inc_id_a}", headers=approver_h)
            assert r_det_a.status_code == 200
            det_a = r_det_a.json()
            assert det_a["status"] in {"RESOLVED", "EXECUTING_REMEDIATION"}
            assert det_a["approval"]["status"] == "EXECUTED"
            assert det_a["approval"]["execution_result"] is not None

            # --- Scenario B: Expired lease -> /execute escalates to NEEDS_HUMAN_REVIEW ---
            r_inj_b = await client.post(
                "/api/v1/incidents/inject",
                headers=approver_h,
                json={"scenario": "db_connection_pool_exhaustion", "service_name": "target_order_svc"},
            )
            assert r_inj_b.status_code == 201
            inc_id_b = r_inj_b.json()["id"]
            while await orch.process_one_task("worker-b"):
                pass
            r_app_b = await client.post(
                f"/api/v1/incidents/{inc_id_b}/approve",
                headers=approver_h,
                json={"comment": "approve for expired lease test"},
            )
            assert r_app_b.status_code == 200

            # Simulate worker-b crashed after Phase A commit and its lease expired 60s ago
            async with session_factory() as s:
                async with s.begin():
                    app_row = (
                        await s.execute(
                            select(RemediationApproval).where(RemediationApproval.incident_id == inc_id_b)
                        )
                    ).scalar_one()
                    app_row.status = "EXECUTING_INTENT"
                    task_row = (
                        await s.execute(select(AgentTask).where(AgentTask.id == app_row.task_id))
                    ).scalar_one()
                    task_row.status = "RUNNING"
                    task_row.lease_owner = "crashed-worker-b"
                    task_row.lease_expires_at = datetime.now(timezone.utc) - timedelta(seconds=60)

            r_takeover = await client.post(f"/api/v1/incidents/{inc_id_b}/execute", headers=approver_h)
            assert r_takeover.status_code == 403
            r_det_b = await client.get(f"/api/v1/incidents/{inc_id_b}", headers=approver_h)
            assert r_det_b.json()["status"] == "NEEDS_HUMAN_REVIEW"
            assert r_det_b.json()["approval"]["status"] == "EXECUTING_INTENT"
            async with session_factory() as s_chk:
                t_after = (
                    await s_chk.execute(select(AgentTask).where(AgentTask.id == app_row.task_id))
                ).scalar_one()
                assert t_after.status == "FAILED"


# ---------------------------------------------------------------------------
# Item 4 (SRE): Lightweight heartbeat file liveness probes for Relay & Worker
# ---------------------------------------------------------------------------
@pytest.mark.asyncio
async def test_sre_lightweight_heartbeat_probes_freshness_and_helm_templates(
    tmp_path: Path,
    pg_engine_and_factory,
    redis_bus,
) -> None:
    from app.entrypoints.heartbeat import check_heartbeat_freshness, touch_heartbeat

    hb_file = tmp_path / "relay.heartbeat"
    # Missing file -> stale/unhealthy
    assert check_heartbeat_freshness(hb_file, max_age_seconds=30) is False

    # Freshly touched -> healthy
    touch_heartbeat(hb_file)
    assert check_heartbeat_freshness(hb_file, max_age_seconds=30) is True

    # Stale mtime (> max_age_seconds) -> unhealthy
    old_ts = time.time() - 120
    os.utime(hb_file, (old_ts, old_ts))
    assert check_heartbeat_freshness(hb_file, max_age_seconds=30) is False

    # Verify OutboxRelay updates heartbeat on a normal empty poll iteration
    _, session_factory = pg_engine_and_factory
    relay_hb = tmp_path / "loop_relay.heartbeat"
    relay = OutboxRelay(
        session_factory=session_factory,
        redis_bus=redis_bus,
        poll_interval_seconds=0.05,
        heartbeat_file=relay_hb,
    )
    relay.start()
    try:
        await asyncio.sleep(0.2)
        assert check_heartbeat_freshness(relay_hb, max_age_seconds=10) is True
    finally:
        await relay.stop()

    # Verify Helm Deployment templates use lightweight heartbeat liveness probes (NO python boot!)
    proc = _run_helm(
        "template",
        "aiops",
        "charts/aiops-agentmesh",
        "--set",
        "secrets.existingSecret=aiops-prod-sec",
    )
    assert proc.returncode == 0, proc.stderr
    docs = [d for d in yaml.safe_load_all(proc.stdout) if d]
    for comp, expected_path in [
        ("backend-relay", "/tmp/relay.heartbeat"),
        ("backend-worker", "/tmp/worker.heartbeat"),
    ]:
        dep = next(
            d
            for d in docs
            if d.get("kind") == "Deployment"
            and d["metadata"]["labels"].get("app.kubernetes.io/component") == comp
        )
        live_probe = dep["spec"]["template"]["spec"]["containers"][0]["livenessProbe"]
        cmd_str = " ".join(live_probe["exec"]["command"])
        assert expected_path in cmd_str, f"{comp} livenessProbe must check {expected_path}: {cmd_str}"
        assert "python" not in cmd_str.lower(), (
            f"{comp} livenessProbe must NOT launch Python interpreter: {cmd_str}"
        )
        assert live_probe["timeoutSeconds"] <= 5


# ---------------------------------------------------------------------------
# Item 5 (SEC): Alpine 3.24 base images & pinned identical Trivy version
# ---------------------------------------------------------------------------
def test_sec_alpine_324_base_images_and_pinned_trivy_version() -> None:
    be_df = (REPO_ROOT / "backend" / "Dockerfile").read_text(encoding="utf-8")
    fe_df = (REPO_ROOT / "frontend" / "Dockerfile").read_text(encoding="utf-8")

    be_froms = re.findall(r"^FROM\s+(\S+)", be_df, flags=re.MULTILINE)
    fe_froms = re.findall(r"^FROM\s+(\S+)", fe_df, flags=re.MULTILINE)
    assert len(be_froms) >= 2 and all("alpine3.24" in img for img in be_froms), (
        f"backend/Dockerfile must upgrade all stages to Alpine 3.24, found: {be_froms}"
    )
    assert len(fe_froms) >= 2 and all("alpine3.24" in img for img in fe_froms), (
        f"frontend/Dockerfile must upgrade all stages to Alpine 3.24, found: {fe_froms}"
    )

    ci_doc = yaml.safe_load((REPO_ROOT / ".github" / "workflows" / "ci.yml").read_text(encoding="utf-8"))
    cd_doc = yaml.safe_load((REPO_ROOT / ".github" / "workflows" / "cd.yml").read_text(encoding="utf-8"))

    trivy_refs: set[str] = set()
    trivy_cli_versions: set[str] = set()
    for wf_name, doc in [("ci.yml", ci_doc), ("cd.yml", cd_doc)]:
        found = 0
        for job in (doc.get("jobs") or {}).values():
            for step in job.get("steps") or []:
                uses = str(step.get("uses") or "")
                if uses.startswith("aquasecurity/trivy-action@"):
                    found += 1
                    trivy_refs.add(uses)
                    with_cfg = step.get("with") or {}
                    ver = str(with_cfg.get("version") or "").strip()
                    assert ver, f"{wf_name} Trivy step must explicitly pin Trivy CLI `version`!"
                    trivy_cli_versions.add(ver)
                    assert with_cfg.get("ignore-unfixed") is False
                    assert str(with_cfg.get("exit-code")) == "1"
        assert found >= 1, f"No Trivy scan step found in {wf_name}"

    assert len(trivy_refs) == 1, f"ci.yml and cd.yml must pin identical trivy-action ref: {trivy_refs}"
    assert len(trivy_cli_versions) == 1, (
        f"ci.yml and cd.yml must pin identical Trivy CLI version: {trivy_cli_versions}"
    )


# ---------------------------------------------------------------------------
# Item 6 (NET & SRE): Helm Ingress strict /api guard & migrationExistingSecret
# ---------------------------------------------------------------------------
@pytest.mark.parametrize("bad_api_path", ["/", "/v1", "/metrics", "/api-metrics"])
def test_net_helm_ingress_rejects_overbroad_or_non_api_backend_path(bad_api_path: str) -> None:
    proc = _run_helm(
        "template",
        "aiops",
        "charts/aiops-agentmesh",
        "--set",
        "secrets.existingSecret=aiops-prod-sec",
        "--set",
        "ingress.enabled=true",
        "--set",
        f"ingress.apiPath={bad_api_path}",
    )
    assert proc.returncode != 0, f"Ingress must reject overly broad/invalid apiPath={bad_api_path!r}!"
    combined = f"{proc.stderr}\n{proc.stdout}"
    assert "NET-01" in combined, f"Expected NET-01 Helm gate error, got:\n{combined}"


def test_sre_helm_migration_existing_secret_ddl_runtime_separation() -> None:
    # Mode 1: Separate DDL secret vs runtime secret
    proc_sep = _run_helm(
        "template",
        "aiops",
        "charts/aiops-agentmesh",
        "--set",
        "secrets.existingSecret=aiops-runtime-sec",
        "--set",
        "secrets.migrationExistingSecret=aiops-ddl-migration-sec",
    )
    assert proc_sep.returncode == 0, proc_sep.stderr
    docs_sep = [d for d in yaml.safe_load_all(proc_sep.stdout) if d]

    job = next(d for d in docs_sep if d.get("kind") == "Job")
    db_env = next(
        e for e in job["spec"]["template"]["spec"]["containers"][0]["env"] if e["name"] == "DATABASE_URL"
    )
    assert db_env["valueFrom"]["secretKeyRef"]["name"] == "aiops-ddl-migration-sec"

    for comp in ("backend-api", "backend-worker", "backend-relay"):
        dep = next(
            d
            for d in docs_sep
            if d.get("kind") == "Deployment"
            and d["metadata"]["labels"].get("app.kubernetes.io/component") == comp
        )
        secret_refs = [
            e["secretRef"]["name"]
            for e in dep["spec"]["template"]["spec"]["containers"][0].get("envFrom", [])
            if "secretRef" in e
        ]
        assert secret_refs == ["aiops-runtime-sec"]

    # Mode 2: migrationExistingSecret unset -> falls back cleanly to existingSecret
    proc_fb = _run_helm(
        "template",
        "aiops",
        "charts/aiops-agentmesh",
        "--set",
        "secrets.existingSecret=aiops-runtime-sec",
    )
    assert proc_fb.returncode == 0, proc_fb.stderr
    docs_fb = [d for d in yaml.safe_load_all(proc_fb.stdout) if d]
    job_fb = next(d for d in docs_fb if d.get("kind") == "Job")
    db_env_fb = next(
        e for e in job_fb["spec"]["template"]["spec"]["containers"][0]["env"] if e["name"] == "DATABASE_URL"
    )
    assert db_env_fb["valueFrom"]["secretKeyRef"]["name"] == "aiops-runtime-sec"


# ---------------------------------------------------------------------------
# Phase 8.7 Review Follow-up (fa4d51f):
#   1. Orchestrator action_plan preserves `datid` in approved_targets
#   2. Read-only PG16 diagnostics scoped to current_database() on shared instance
#   3. Immutable 0008 + forward 0009 migration preserving existing write-stop decisions
# ---------------------------------------------------------------------------
@pytest.mark.asyncio
async def test_sec_orchestrator_action_plan_preserves_datid_in_approved_targets(
    pg_engine_and_factory,
) -> None:
    """Real orchestrator path must carry `datid` into action_plan['approved_targets'] so OID check runs."""
    _, session_factory = pg_engine_and_factory
    base_cfg = get_settings()
    auth_db_url = os.environ.get("TEST_DATABASE_URL", base_cfg.test_database_url)
    app_name = "target_order_svc"
    role_name = "p87_nonsuper_tester"

    admin_engine = create_async_engine(auth_db_url, isolation_level="AUTOCOMMIT")
    idle_engine = None
    try:
        async with admin_engine.connect() as admin_conn:
            auth_db_name = str((await admin_conn.execute(text("SELECT current_database()"))).scalar_one())
            auth_datid = int(
                (
                    await admin_conn.execute(
                        text("SELECT oid FROM pg_database WHERE datname = current_database()")
                    )
                ).scalar_one()
            )
            role_exists = (
                await admin_conn.execute(text("SELECT 1 FROM pg_roles WHERE rolname = :r"), {"r": role_name})
            ).scalar_one_or_none()
            if not role_exists:
                await admin_conn.execute(
                    text(f"CREATE ROLE {role_name} LOGIN PASSWORD 'p87_test_pass' NOSUPERUSER")
                )
            await admin_conn.execute(text(f'GRANT CONNECT ON DATABASE "{auth_db_name}" TO {role_name}'))
            await admin_conn.execute(
                text("CREATE TABLE IF NOT EXISTS p87_datid_lock (id INT PRIMARY KEY, val TEXT)")
            )
            await admin_conn.execute(
                text(
                    "INSERT INTO p87_datid_lock (id, val) VALUES (1, 'v0') "
                    "ON CONFLICT (id) DO UPDATE SET val = 'v0'"
                )
            )
            await admin_conn.execute(text(f"GRANT SELECT, UPDATE ON TABLE p87_datid_lock TO {role_name}"))

        parsed_auth = urlparse(auth_db_url)
        host_port = parsed_auth.hostname + (f":{parsed_auth.port}" if parsed_auth.port else "")
        nonsuper_url = urlunparse(parsed_auth._replace(netloc=f"{role_name}:p87_test_pass@{host_port}"))
        idle_engine = create_async_engine(
            nonsuper_url, connect_args={"server_settings": {"application_name": app_name}}
        )

        settings = Settings(
            _env_file=None,
            database_url=auth_db_url,
            redis_url=os.environ.get("TEST_REDIS_URL", base_cfg.test_redis_url),
            llm_provider="mock",
            tool_execution_mode="live",
            auto_init_db=False,
            embedded_workers=False,
            enable_fault_injection=True,
            enable_live_remediation=False,
            live_remediation_allowed_app_name=app_name,
            rbac_viewer_token="p87-viewer-token",
            rbac_approver_token="p87-approver-token",
            alertmanager_webhook_secret="p87-webhook-secret",
        )
        app = create_app(settings=settings, start_worker=False, auto_init_db=False)
        approver_h = {"Authorization": f"Bearer {settings.rbac_approver_token}"}

        async with idle_engine.connect() as idle_conn, idle_engine.connect() as waiter_conn:
            await idle_conn.execute(text("UPDATE p87_datid_lock SET val = 'v1' WHERE id = 1"))
            idle_pid = int((await idle_conn.execute(text("SELECT pg_backend_pid()"))).scalar_one())

            async def _blocked_waiter() -> None:
                try:
                    await waiter_conn.execute(text("UPDATE p87_datid_lock SET val = 'v2' WHERE id = 1"))
                except Exception:
                    pass

            waiter_task = asyncio.create_task(_blocked_waiter())
            try:
                await asyncio.sleep(0.4)
                async with LifespanManager(app):
                    orch: AIOpsOrchestrator = app.state.orchestrator
                    transport = httpx.ASGITransport(app=app)
                    async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as client:
                        r_inj = await client.post(
                            "/api/v1/incidents/inject",
                            headers=approver_h,
                            json={"fault_type": "slow_sql_lock_contention", "service_name": app_name},
                        )
                        assert r_inj.status_code == 201
                        inc_id = r_inj.json()["id"]
                        while await orch.process_one_task("worker-datid"):
                            pass

                        r_det = await client.get(f"/api/v1/incidents/{inc_id}", headers=approver_h)
                        assert r_det.status_code == 200
                        targets = r_det.json()["approval"]["action_plan"]["approved_targets"]
                        matched = [t for t in targets if t["pid"] == idle_pid]
                        assert len(matched) == 1
                        assert matched[0].get("datid") == auth_datid, (
                            f"Orchestrator action_plan dropped `datid`: {matched[0]}"
                        )
                        assert matched[0]["database_name"] == auth_db_name
            finally:
                await idle_conn.rollback()
                await asyncio.wait_for(waiter_task, timeout=5.0)
                await waiter_conn.rollback()
    finally:
        if idle_engine is not None:
            await idle_engine.dispose()
        await admin_engine.dispose()


@pytest.mark.asyncio
async def test_sec_readonly_diagnostics_scoped_to_current_database_on_shared_instance(
    pg_engine_and_factory,
) -> None:
    """Read-only pg_stat_activity & pg_locks diagnostics must NOT leak sessions from other databases."""
    from app.agents.tools import _live_inspect_pg_locks, _live_inspect_pg_stat_activity

    _, session_factory = pg_engine_and_factory
    base_cfg = get_settings()
    auth_db_url = os.environ.get("TEST_DATABASE_URL", base_cfg.test_database_url)
    other_db_name = "aiops_p87_shared_other_db"
    other_db_url = _replace_db_name(auth_db_url, other_db_name)

    admin_engine = create_async_engine(auth_db_url, isolation_level="AUTOCOMMIT")
    other_engine = None
    try:
        async with admin_engine.connect() as admin_conn:
            exists = (
                await admin_conn.execute(
                    text("SELECT 1 FROM pg_database WHERE datname = :d"), {"d": other_db_name}
                )
            ).scalar_one_or_none()
            if not exists:
                await admin_conn.execute(text(f'CREATE DATABASE "{other_db_name}"'))

        other_engine = create_async_engine(
            other_db_url, connect_args={"server_settings": {"application_name": "other_tenant_svc"}}
        )
        async with other_engine.connect() as other_conn:
            await other_conn.execute(text("SELECT 1"))  # opens idle-in-transaction in other DB
            other_pid = int((await other_conn.execute(text("SELECT pg_backend_pid()"))).scalar_one())

            async with session_factory() as probe_session:
                stat_res = await _live_inspect_pg_stat_activity({"db_session": probe_session})
                assert stat_res["probe_available"] is True
                assert other_pid not in stat_res["suspect_pids"], (
                    f"Shared-instance leak: other DB PID {other_pid} appeared in suspect_pids={stat_res['suspect_pids']}"
                )
                assert stat_res["idle_in_transaction_count"] == 0, (
                    f"Shared-instance leak: other DB idle_in_tx counted in current DB: {stat_res}"
                )

                lock_res = await _live_inspect_pg_locks({"db_session": probe_session})
                assert lock_res["probe_available"] is True
                assert other_pid not in lock_res["blocking_pids"]
    finally:
        if other_engine is not None:
            await other_engine.dispose()
        async with admin_engine.connect() as admin_conn:
            await admin_conn.execute(
                text(
                    "SELECT pg_terminate_backend(pid) FROM pg_stat_activity "
                    "WHERE datname = :d AND pid <> pg_backend_pid()"
                ),
                {"d": other_db_name},
            )
            await admin_conn.execute(text(f'DROP DATABASE IF EXISTS "{other_db_name}"'))
        await admin_engine.dispose()


@pytest.mark.asyncio
async def test_sre_migration_0009_seeds_default_row_and_preserves_existing_write_stop(
    pg_engine_and_factory,
) -> None:
    """Real Alembic 0008 -> 0009 upgrade on an isolated PG16 database:
    1. Missing authoritative record -> seeds Fail-Closed enabled=True (blocks writes).
    2. Existing enabled=True -> preserved with original reason & updated_by.
    3. Existing enabled=False -> preserved with original reason & updated_by.
    """
    import sys
    from sqlalchemy.ext.asyncio import async_sessionmaker

    mig_0008 = (
        REPO_ROOT / "backend" / "alembic" / "versions" / "0008_safety_write_controls.py"
    ).read_text(encoding="utf-8")
    assert "INSERT INTO" not in mig_0008, (
        "Already-released migration 0008 must remain immutable; seed row belongs in forward migration 0009!"
    )

    mig_0009_path = (
        REPO_ROOT / "backend" / "alembic" / "versions" / "0009_seed_safety_write_controls.py"
    )
    assert mig_0009_path.is_file(), "Missing forward migration 0009_seed_safety_write_controls.py"
    mig_0009_text = mig_0009_path.read_text(encoding="utf-8")
    assert 'down_revision = "0008_safety_write_controls"' in mig_0009_text
    assert "ON CONFLICT (control_key) DO NOTHING" in mig_0009_text

    base_cfg = get_settings()
    auth_db_url = os.environ.get("TEST_DATABASE_URL", base_cfg.test_database_url)
    iso_db_name = "aiops_p87_mig0009_test"
    iso_db_url = _replace_db_name(auth_db_url, iso_db_name)

    def _run_alembic(*alembic_args: str) -> None:
        env = os.environ.copy()
        env["DATABASE_URL"] = iso_db_url
        proc = subprocess.run(
            [sys.executable, "-m", "alembic", *alembic_args],
            cwd=str(REPO_ROOT / "backend"),
            env=env,
            capture_output=True,
            text=True,
            check=False,
        )
        assert proc.returncode == 0, (
            f"alembic {' '.join(alembic_args)} failed (rc={proc.returncode}):\n{proc.stdout}\n{proc.stderr}"
        )

    admin_engine = create_async_engine(auth_db_url, isolation_level="AUTOCOMMIT")
    iso_engine = None
    try:
        async with admin_engine.connect() as admin_conn:
            await admin_conn.execute(
                text(
                    "SELECT pg_terminate_backend(pid) FROM pg_stat_activity "
                    "WHERE datname = :d AND pid <> pg_backend_pid()"
                ),
                {"d": iso_db_name},
            )
            await admin_conn.execute(text(f'DROP DATABASE IF EXISTS "{iso_db_name}"'))
            await admin_conn.execute(text(f'CREATE DATABASE "{iso_db_name}"'))

        iso_engine = create_async_engine(iso_db_url)
        iso_session_factory = async_sessionmaker(iso_engine, expire_on_commit=False)

        # Bring isolated DB to revision 0008 (released schema before 0009)
        _run_alembic("upgrade", "0008_safety_write_controls")

        # Scenario 1: Missing authoritative record -> 0009 seeds Fail-Closed enabled=True
        async with iso_engine.begin() as conn:
            await conn.execute(text("DELETE FROM safety_write_controls"))
        _run_alembic("upgrade", "0009_seed_safety_write_controls")
        state_1 = await get_write_stop_state(iso_session_factory)
        assert state_1["enabled"] is True
        assert state_1["fail_closed_fallback"] is False
        assert "0009" in state_1["reason"]
        async with iso_session_factory() as s1:
            with pytest.raises(PolicyViolationError, match="ACTIVE"):
                await assert_writes_allowed(s1, entrypoint="p87_0009_default_fail_closed")

        # Scenario 2: Existing explicit write-stop enabled=True -> 0009 preserves True, reason, updated_by
        _run_alembic("downgrade", "0008_safety_write_controls")
        async with iso_engine.begin() as conn:
            await conn.execute(
                text(
                    "UPDATE safety_write_controls "
                    "SET enabled = TRUE, reason = 'incident freeze', updated_by = 'sec-oncall' "
                    "WHERE control_key = 'emergency_write_stop'"
                )
            )
        _run_alembic("upgrade", "0009_seed_safety_write_controls")
        state_2 = await get_write_stop_state(iso_session_factory)
        assert state_2["enabled"] is True
        assert state_2["fail_closed_fallback"] is False
        assert state_2["reason"] == "incident freeze"
        assert state_2["updated_by"] == "sec-oncall"

        # Scenario 3: Existing explicit write-allow enabled=False -> 0009 preserves False, reason, updated_by
        _run_alembic("downgrade", "0008_safety_write_controls")
        async with iso_engine.begin() as conn:
            await conn.execute(
                text(
                    "UPDATE safety_write_controls "
                    "SET enabled = FALSE, reason = 'approved staging window', updated_by = 'sre-lead-01' "
                    "WHERE control_key = 'emergency_write_stop'"
                )
            )
        _run_alembic("upgrade", "0009_seed_safety_write_controls")
        state_3 = await get_write_stop_state(iso_session_factory)
        assert state_3["enabled"] is False
        assert state_3["fail_closed_fallback"] is False
        assert state_3["reason"] == "approved staging window"
        assert state_3["updated_by"] == "sre-lead-01"
        async with iso_session_factory() as s3:
            await assert_writes_allowed(s3, entrypoint="p87_0009_preserved_false")
    finally:
        if iso_engine is not None:
            await iso_engine.dispose()
        async with admin_engine.connect() as admin_conn:
            await admin_conn.execute(
                text(
                    "SELECT pg_terminate_backend(pid) FROM pg_stat_activity "
                    "WHERE datname = :d AND pid <> pg_backend_pid()"
                ),
                {"d": iso_db_name},
            )
            await admin_conn.execute(text(f'DROP DATABASE IF EXISTS "{iso_db_name}"'))
        await admin_engine.dispose()
