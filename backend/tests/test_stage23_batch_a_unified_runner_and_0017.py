"""Phase 9.0 Stage 2.3 Batch A — UnifiedEvalRunner & Alembic 0017 RED/GREEN tests.

Covers:
  1. Alembic 0017_stage23_eval_governance on isolated temp PG16 DBs:
     - Empty DB upgrade 0001 -> 0017
     - Legacy 0016 -> 0017 preserves team_id=NULL & UNKNOWN (zero auto-ownership backfill)
     - Unique constraint (run_id, incident_id) enforced
     - Downgrade 0016 -> re-upgrade 0017 reversibility
  2. UnifiedEvalRunner runs T1_DETERMINISTIC and T2_SIMULATED_FAULT from Golden Dataset v2
     and persists all governance metadata, raw/canonical predictions, evidence snapshot, trace,
     L1-L4 reports, gate status, and usage telemetry.
  3. Refuses T3_LIVE_INFRA_READONLY and T4_LIVE_LLM_BUDGETED without explicit authorization.
  4. Failure isolation: crashing case persisted as EVALUATION_UNAVAILABLE; remaining cases complete.
  5. Cancellation: cancel_event stops mid-run; remaining cases persisted as NOT_EXECUTED; run CANCELLED.
  6. Safe idempotent retry: retrying same run_id/run_key updates only NOT_EXECUTED / EVALUATION_UNAVAILABLE
     cases in-place with zero duplicate EvalCaseResult rows.
"""

from __future__ import annotations

import asyncio
import os
from pathlib import Path
import subprocess
import sys
from uuid import uuid4

import pytest
from sqlalchemy import select, text
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import create_async_engine

from app.agents.llm import MockLLMProvider
from app.config import get_settings
from app.db.models import EvalCaseResult, EvalRun


@pytest.mark.asyncio
async def test_alembic_0017_empty_and_0016_upgrade_and_downgrade() -> None:
    settings = get_settings()
    base_url = os.environ.get("TEST_DATABASE_URL", settings.test_database_url)
    backend_dir = Path(__file__).resolve().parents[1]
    suffix = uuid4().hex[:8]
    db_empty = f"aiops_s23_empty_{suffix}"
    db_upg = f"aiops_s23_upg_{suffix}"

    def _db_url(dbname: str) -> str:
        return base_url.rsplit("/", 1)[0] + f"/{dbname}"

    def _run_alembic(dbname: str, *args: str) -> None:
        env = dict(os.environ)
        env["DATABASE_URL"] = _db_url(dbname)
        proc = subprocess.run(
            [sys.executable, "-m", "alembic", *args],
            cwd=str(backend_dir),
            env=env,
            capture_output=True,
            text=True,
        )
        assert proc.returncode == 0, f"alembic {args} failed:\n{proc.stdout}\n{proc.stderr}"

    admin_engine = create_async_engine(base_url, isolation_level="AUTOCOMMIT")
    try:
        async with admin_engine.connect() as conn:
            await conn.execute(text(f'CREATE DATABASE "{db_empty}"'))
            await conn.execute(text(f'CREATE DATABASE "{db_upg}"'))

        # 1. Empty DB -> head (0017)
        _run_alembic(db_empty, "upgrade", "head")
        eng_empty = create_async_engine(_db_url(db_empty))
        try:
            async with eng_empty.connect() as conn:
                rev = (await conn.execute(text("SELECT version_num FROM alembic_version"))).scalar_one()
                assert rev == "0017_stage23_eval_governance"
        finally:
            await eng_empty.dispose()

        # 2. Legacy 0016 -> seed rows -> upgrade 0017 -> verify NULL team_id & UNKNOWN defaults
        _run_alembic(db_upg, "upgrade", "0016_stage22_agent_harness")
        eng_upg = create_async_engine(_db_upg_url := _db_url(db_upg))
        inc_id = str(uuid4())
        run_id = str(uuid4())
        case_pk = str(uuid4())
        try:
            async with eng_upg.begin() as conn:
                await conn.execute(
                    text(
                        "INSERT INTO incidents (id, title, severity, service_name, fault_type, status, alert_payload, blackboard) "
                        "VALUES (:id, 'legacy-16', 'P2', 'svc', 'slow_sql_lock_contention', 'RESOLVED', '{}'::jsonb, '{}'::jsonb)"
                    ),
                    {"id": inc_id},
                )
                await conn.execute(
                    text(
                        "INSERT INTO eval_runs (id, name, model_tag, prompt_version, status, execution_track, incident_ids, ground_truths, summary_metrics) "
                        "VALUES (:id, 'legacy-run-16', 'mock', 'v1.0', 'COMPLETED', 'UNKNOWN', CAST(:iids AS jsonb), '{}'::jsonb, '{}'::jsonb)"
                    ),
                    {"id": run_id, "iids": f'["{inc_id}"]'},
                )
                await conn.execute(
                    text(
                        "INSERT INTO eval_case_results (id, run_id, incident_id, rule_score, judge_score, overall_score, qcp_metrics, failure_category, rule_breakdown, judge_rationale) "
                        "VALUES (:id, :rid, :iid, 80.0, 90.0, 84.0, '{}'::jsonb, 'PASS', '{}'::jsonb, '{}'::jsonb)"
                    ),
                    {"id": case_pk, "rid": run_id, "iid": inc_id},
                )

            _run_alembic(db_upg, "upgrade", "0017_stage23_eval_governance")
            async with eng_upg.connect() as conn:
                r = (
                    await conn.execute(
                        text(
                            "SELECT team_id, dataset_hash, execution_mode, provider, scorer_version, taxonomy_version, gate_config_version "
                            "FROM eval_runs WHERE id = :id"
                        ),
                        {"id": run_id},
                    )
                ).one()
                assert r.team_id is None, "Legacy eval_runs.team_id MUST stay NULL (never auto-owned)"
                assert r.dataset_hash is None
                assert r.execution_mode == "UNKNOWN"
                assert r.provider == "UNKNOWN"
                assert r.scorer_version == "UNKNOWN"
                assert r.taxonomy_version == "UNKNOWN"
                assert r.gate_config_version == "UNKNOWN"

                c = (
                    await conn.execute(
                        text("SELECT team_id, attempt_number FROM eval_case_results WHERE id = :id"),
                        {"id": case_pk},
                    )
                ).one()
                assert c.team_id is None
                assert c.attempt_number == 1

                # Unique constraint (run_id, incident_id) enforced
                with pytest.raises(IntegrityError):
                    async with conn.begin_nested():
                        await conn.execute(
                            text(
                                "INSERT INTO eval_case_results (id, run_id, incident_id, rule_score, judge_score, overall_score, qcp_metrics, failure_category, rule_breakdown, judge_rationale) "
                                "VALUES (:id, :rid, :iid, 80.0, 90.0, 84.0, '{}'::jsonb, 'PASS', '{}'::jsonb, '{}'::jsonb)"
                            ),
                            {"id": str(uuid4()), "rid": run_id, "iid": inc_id},
                        )

            # Downgrade 0016 -> re-upgrade 0017 reversibility
            _run_alembic(db_upg, "downgrade", "0016_stage22_agent_harness")
            _run_alembic(db_upg, "upgrade", "0017_stage23_eval_governance")
            async with eng_upg.connect() as conn:
                cnt = (
                    await conn.execute(
                        text("SELECT count(*) FROM eval_case_results WHERE id = :id"),
                        {"id": case_pk},
                    )
                ).scalar_one()
                assert cnt == 1
        finally:
            await eng_upg.dispose()
    finally:
        async with admin_engine.connect() as conn:
            for dbn in (db_empty, db_upg):
                await conn.execute(
                    text(
                        "SELECT pg_terminate_backend(pid) FROM pg_stat_activity "
                        "WHERE datname = :db AND pid <> pg_backend_pid()"
                    ),
                    {"db": dbn},
                )
                await conn.execute(text(f'DROP DATABASE IF EXISTS "{dbn}"'))
        await admin_engine.dispose()


@pytest.mark.asyncio
async def test_unified_runner_t1_t2_persists_full_governance_metadata(
    pg_engine_and_factory,
) -> None:
    from app.eval.runner import EvalRunnerConfig, UnifiedEvalRunner

    _, session_factory = pg_engine_and_factory
    runner = UnifiedEvalRunner(session_factory=session_factory, llm_provider=MockLLMProvider())

    cfg = EvalRunnerConfig(
        name="stage23-t1-runner-smoke",
        execution_track="T1_DETERMINISTIC",
        team_id="team-alpha",
        model_tag="mock-v1",
        provider="mock",
        model_config_version="mock-cfg-v1",
        max_cases=3,
        run_key="s23-t1-smoke-001",
    )
    run = await runner.run(cfg)
    assert run.status == "COMPLETED"
    assert run.team_id == "team-alpha"
    assert run.execution_track == "T1_DETERMINISTIC"
    assert run.execution_mode == "mock"
    assert run.dataset_version is not None
    assert run.dataset_hash is not None and len(run.dataset_hash) == 64
    assert run.provider == "mock"
    assert run.model_config_version == "mock-cfg-v1"
    assert run.scorer_version != "UNKNOWN"
    assert run.taxonomy_version != "UNKNOWN"
    assert run.gate_config_version != "UNKNOWN"
    assert len(run.case_results) == 3

    for cr in run.case_results:
        assert cr.team_id == "team-alpha"
        assert cr.case_id is not None
        assert cr.evaluation_status in {"EVALUATED", "EVALUATION_UNAVAILABLE", "NOT_EXECUTED"}
        assert cr.gate_status in {"GATE_PASS", "GATE_FAIL", "EVALUATION_UNAVAILABLE", "NOT_EVALUATED"}
        assert isinstance(cr.l1_assertions, dict) and cr.l1_assertions
        assert isinstance(cr.l2_groundedness, dict)
        assert isinstance(cr.l3_trajectory, dict)
        assert isinstance(cr.l4_gate, dict) and cr.l4_gate
        assert isinstance(cr.effective_evidence_snapshot, dict)
        assert isinstance(cr.trace_summary, list)


@pytest.mark.asyncio
async def test_unified_runner_refuses_t3_t4_without_explicit_authorization(
    pg_engine_and_factory,
) -> None:
    from app.eval.runner import EvalRunnerConfig, UnifiedEvalRunner

    _, session_factory = pg_engine_and_factory
    runner = UnifiedEvalRunner(session_factory=session_factory, llm_provider=MockLLMProvider())

    for track in ("T3_LIVE_INFRA_READONLY", "T4_LIVE_LLM_BUDGETED"):
        with pytest.raises(PermissionError, match="not authorized"):
            await runner.run(
                EvalRunnerConfig(
                    name=f"blocked-{track}",
                    execution_track=track,
                    team_id="team-alpha",
                    max_cases=1,
                )
            )


@pytest.mark.asyncio
async def test_unified_runner_failure_isolation_cancellation_and_idempotent_retry(
    pg_engine_and_factory,
) -> None:
    from app.eval.runner import EvalRunnerConfig, UnifiedEvalRunner

    _, session_factory = pg_engine_and_factory
    cancel_ev = asyncio.Event()
    calls = {"n": 0}

    async def _flaky_hook(case_id: str, attempt: int) -> None:
        calls["n"] += 1
        if calls["n"] == 1 and attempt == 1:
            raise RuntimeError("simulated single-case crash")
        if calls["n"] == 2 and attempt == 1:
            cancel_ev.set()

    runner = UnifiedEvalRunner(
        session_factory=session_factory,
        llm_provider=MockLLMProvider(),
        before_case_eval_hook=_flaky_hook,
    )
    cfg = EvalRunnerConfig(
        name="stage23-cancel-retry",
        execution_track="T2_SIMULATED_FAULT",
        team_id="team-alpha",
        max_cases=3,
        run_key="s23-cancel-retry-001",
    )
    run = await runner.run(cfg, cancel_event=cancel_ev)
    assert run.status == "CANCELLED"
    assert len(run.case_results) == 3

    statuses = [c.evaluation_status for c in run.case_results]
    assert "EVALUATION_UNAVAILABLE" in statuses
    assert "NOT_EXECUTED" in statuses
    assert "EVALUATED" in statuses

    # Safe idempotent retry with same run_key/config: updates ONLY failed/unexecuted rows in-place
    clean_runner = UnifiedEvalRunner(session_factory=session_factory, llm_provider=MockLLMProvider())
    retried = await clean_runner.run(cfg, retry_existing=True)
    assert retried.id == run.id
    assert retried.status == "COMPLETED"
    assert len(retried.case_results) == 3
    assert all(c.evaluation_status == "EVALUATED" for c in retried.case_results)

    async with session_factory() as sess:
        rows = (
            await sess.execute(select(EvalCaseResult).where(EvalCaseResult.run_id == run.id))
        ).scalars().all()
        assert len(rows) == 3
        attempts = sorted(r.attempt_number for r in rows)
        assert max(attempts) == 2
        assert min(attempts) == 1
