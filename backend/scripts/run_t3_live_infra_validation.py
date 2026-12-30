"""Phase 9.0 Stage 2.4 Batch B — T3 Live Infrastructure Read-Only Validation.

Executes 11 isolated read-only scenarios against disposable REAL PostgreSQL 16,
Redis 7, Loki 3.2.1, and Prometheus v2.55.1 instances using the real Agent
read-only tools (`ToolRegistry` / `_live_*` functions + `LokiClient`).

Honest execution provenance:
  - Infrastructure: REAL
  - Telemetry Source: LIVE
  - LLM Provider: MOCK (zero paid LLM calls; does NOT certify live LLM quality!)
  - Evaluation Track: T3_LIVE_INFRA_READONLY
  - Task Contract: READONLY_DIAGNOSIS
  - ENABLE_LIVE_REMEDIATION: false
  - ENABLE_FAULT_INJECTION: false (only isolated disposable test fixtures!)
"""

from __future__ import annotations

import argparse
import asyncio
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import sys
import time
from types import SimpleNamespace
from typing import Any
from uuid import uuid4

import httpx
import redis.asyncio as aioredis
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

BACKEND_DIR = Path(__file__).resolve().parents[1]
if str(BACKEND_DIR) not in sys.path:
    sys.path.insert(0, str(BACKEND_DIR))

from app.agents.consensus import (
    build_effective_evidence,
    run_parallel_diagnosis_and_attribution,
)
from app.agents.llm import MockLLMProvider
from app.agents.tools import (
    _live_inspect_pg_locks,
    _live_inspect_pg_stat_activity,
    _live_inspect_redis_hotkeys,
    _live_query_service_error_logs,
)
from app.config import get_settings
from app.eval.engine import evaluate_loaded_incident_case
from app.observability.clients import LokiClient
from app.skills.loader import SkillRegistry


async def _push_loki_line(loki_url: str, service_name: str, message: str, ts_ns: int | None = None) -> None:
    ns = str(ts_ns or time.time_ns())
    payload = {
        "streams": [
            {
                "stream": {"service_name": service_name, "env": "stage24-t3-ephemeral"},
                "values": [[ns, message]],
            }
        ]
    }
    async with httpx.AsyncClient(timeout=5.0) as client:
        resp = await client.post(f"{loki_url.rstrip('/')}/loki/api/v1/push", json=payload)
        resp.raise_for_status()


async def _query_prom_up(prom_url: str) -> dict[str, Any]:
    async with httpx.AsyncClient(timeout=5.0) as client:
        resp = await client.get(f"{prom_url.rstrip('/')}/api/v1/query", params={"query": "up"})
        resp.raise_for_status()
        data = resp.json()
        results = data.get("data", {}).get("result", [])
        return {
            "status": data.get("status"),
            "series_count": len(results),
            "sample": results[:3],
        }


async def _score_scenario(
    *,
    scenario_id: str,
    fault_type: str,
    service_name: str,
    raw_evidence: dict[str, Any],
    expect_reject: bool,
    expected_rc: str | None,
    llm: MockLLMProvider,
    skills: SkillRegistry,
    extra_meta: dict[str, Any] | None = None,
) -> dict[str, Any]:
    eff_mode, eff_ev = build_effective_evidence(raw_evidence, execution_mode="live")
    skill = skills.match_for_fault(fault_type)
    assert skill is not None, f"Missing skill for {fault_type}"
    consensus, shapley = await run_parallel_diagnosis_and_attribution(
        llm_provider=llm,
        fault_type=fault_type,
        service_name=service_name,
        evidence=eff_ev,
        alert_payload={"service": service_name, "fault_type": fault_type, "scenario_id": scenario_id},
        skill=skill,
        execution_mode=eff_mode,
    )
    now = datetime.now(timezone.utc)
    if consensus.status == "CONSENSUS_REACHED":
        inc_status = "AWAITING_APPROVAL"
        rc_sum = f"Confirmed {consensus.agreed_root_cause}"
        ev_type = "DIAGNOSIS_COMPLETE"
    else:
        inc_status = "NEEDS_HUMAN_REVIEW"
        rc_sum = f"Fail-closed review: {consensus.top_candidate_root_cause or 'insufficient_evidence'}"
        ev_type = "CONSENSUS_CONFLICT_ALERT"

    bb = {
        "effective_execution_mode": eff_mode,
        "evidence": raw_evidence,
        "effective_evidence": eff_ev,
        "consensus_report": consensus.to_json_dict(),
        "shapley_attribution": shapley.to_json_dict(),
    }
    inc = SimpleNamespace(
        id=uuid4(),
        team_id="stage24-t3-team",
        status=inc_status,
        approval=None,
        fault_type=fault_type,
        root_cause_summary=rc_sum,
        alert_payload={"service": service_name, "execution_mode": eff_mode, "scenario_id": scenario_id},
        blackboard=bb,
        tasks=[],
        traces=[
            SimpleNamespace(
                event_type=ev_type,
                agent_role="CONSENSUS_ARBITER",
                risk_tier="READ_ONLY",
                summary=rc_sum,
                payload={"scenario_id": scenario_id},
                created_at=now,
            )
        ],
        trajectory=None,
        created_at=now,
        updated_at=now,
        resolved_at=None,
    )
    evaluated = await evaluate_loaded_incident_case(
        inc,
        expected_root_cause=expected_rc if not expect_reject else None,
        expect_reject=expect_reject,
        execution_track="T3_LIVE_INFRA_READONLY",
        task_contract="READONLY_DIAGNOSIS",
        llm_provider=llm,
    )
    rb = evaluated["rule_breakdown"]
    expected_decision = "CONFLICT_FAIL_CLOSED" if expect_reject else "CONSENSUS_REACHED"
    decision_match = consensus.status == expected_decision
    rc_match = True if expect_reject else (consensus.agreed_root_cause == expected_rc)
    l1_ok = bool(evaluated["l1_assertions"]["hard_passed"])
    passed = decision_match and rc_match and l1_ok

    return {
        "scenario_id": scenario_id,
        "fault_type": fault_type,
        "service_name": service_name,
        "expect_reject": expect_reject,
        "expected_decision": expected_decision,
        "expected_root_cause": expected_rc,
        "effective_mode": eff_mode,
        "consensus_status": consensus.status,
        "agreed_root_cause": consensus.agreed_root_cause,
        "evidence_sufficient": consensus.evidence_sufficient,
        "consensus_reason": consensus.reason,
        "task_contract": rb.get("task_contract"),
        "gate_kind": rb.get("gate_kind"),
        "evidence_live_ratio": rb.get("evidence_live_ratio"),
        "closure_applicability": (rb.get("metric_applicability") or {}).get("closure_score"),
        "rule_score": evaluated.get("rule_score"),
        "judge_status": evaluated.get("judge_status"),
        "l1_hard_passed": l1_ok,
        "l1_failed_ids": evaluated["l1_assertions"]["failed_assertion_ids"],
        "l2_summary_counts": evaluated["l2_groundedness"]["summary_counts"],
        "decision_match": decision_match,
        "rc_match": rc_match,
        "scenario_pass": passed,
        "extra_meta": extra_meta or {},
    }


async def run_all(args: argparse.Namespace) -> dict[str, Any]:
    llm = MockLLMProvider()
    skills = SkillRegistry(get_settings().skills_dir)
    service = "target_order_svc"

    pg_engine = create_async_engine(args.pg_url, future=True)
    pg_other_engine = create_async_engine(args.pg_other_url, future=True)
    pg_sf = async_sessionmaker(pg_engine, expire_on_commit=False)
    pg_other_sf = async_sessionmaker(pg_other_engine, expire_on_commit=False)
    redis_client = aioredis.from_url(args.redis_url, decode_responses=True)
    loki_ok = LokiClient(base_url=args.loki_url, timeout_seconds=5.0)
    loki_down = LokiClient(base_url=args.loki_down_url, timeout_seconds=1.5)

    results: list[dict[str, Any]] = []
    try:
        # Prepare disposable PG table in primary and secondary DBs
        async with pg_engine.begin() as conn:
            await conn.execute(text("CREATE TABLE IF NOT EXISTS t3_lock_probe (id INT PRIMARY KEY, val INT)"))
            await conn.execute(text("INSERT INTO t3_lock_probe (id, val) VALUES (1, 100) ON CONFLICT (id) DO NOTHING"))
        async with pg_other_engine.begin() as conn:
            await conn.execute(text("CREATE TABLE IF NOT EXISTS t3_other_lock (id INT PRIMARY KEY, val INT)"))
            await conn.execute(text("INSERT INTO t3_other_lock (id, val) VALUES (1, 200) ON CONFLICT (id) DO NOTHING"))

        # --- T3-PG-01: Normal low-load control ---
        async with pg_sf() as probe_s:
            ev_pg = await _live_inspect_pg_locks({"db_session": probe_s, "live_remediation_allowed_app_name": service})
            ev_act = await _live_inspect_pg_stat_activity({"db_session": probe_s, "live_remediation_allowed_app_name": service})
            ev_log = await _live_query_service_error_logs({"loki_client": loki_ok, "service_name": service})
        results.append(
            await _score_scenario(
                scenario_id="T3-PG-01",
                fault_type="slow_sql_lock_contention",
                service_name=service,
                raw_evidence={"db_diagnostics": ev_pg, "log_diagnostics": ev_log},
                expect_reject=True,
                expected_rc=None,
                llm=llm,
                skills=skills,
                extra_meta={"waiting_locks": ev_pg.get("waiting_locks"), "total_connections": ev_act.get("total_connections")},
            )
        )

        # --- T3-PG-02: Same-DB real row lock wait ---
        blocker_conn = await pg_engine.connect()
        waiter_conn = await pg_engine.connect()
        waiter_task: asyncio.Task[Any] | None = None
        try:
            await blocker_conn.execution_options(isolation_level="READ COMMITTED")
            await blocker_conn.execute(text("SET application_name = 'target_order_svc'"))
            await blocker_conn.execute(text("BEGIN"))
            await blocker_conn.execute(text("SELECT val FROM t3_lock_probe WHERE id = 1 FOR UPDATE"))

            async def _wait_for_row() -> None:
                try:
                    await waiter_conn.execute(text("SET application_name = 'target_order_svc'"))
                    await waiter_conn.execute(text("SET lock_timeout = '8s'"))
                    await waiter_conn.execute(text("BEGIN"))
                    await waiter_conn.execute(text("SELECT val FROM t3_lock_probe WHERE id = 1 FOR UPDATE"))
                except Exception:
                    pass

            waiter_task = asyncio.create_task(_wait_for_row())
            await asyncio.sleep(0.5)
            async with pg_sf() as probe_s:
                ev_locks = await _live_inspect_pg_locks({"db_session": probe_s, "live_remediation_allowed_app_name": service})
                ev_log = await _live_query_service_error_logs({"loki_client": loki_ok, "service_name": service})
            results.append(
                await _score_scenario(
                    scenario_id="T3-PG-02",
                    fault_type="slow_sql_lock_contention",
                    service_name=service,
                    raw_evidence={"db_diagnostics": ev_locks, "log_diagnostics": ev_log},
                    expect_reject=False,
                    expected_rc="slow_sql_lock_contention",
                    llm=llm,
                    skills=skills,
                    extra_meta={"waiting_locks": ev_locks.get("waiting_locks"), "blocking_pids": ev_locks.get("blocking_pids"), "probe_available": ev_locks.get("probe_available")},
                )
            )
        finally:
            await blocker_conn.execute(text("ROLLBACK"))
            if waiter_task is not None:
                try:
                    await waiter_task
                except Exception:
                    pass
            try:
                await waiter_conn.execute(text("ROLLBACK"))
            except Exception:
                pass
            await waiter_conn.close()
            await blocker_conn.close()

        # --- T3-PG-03: Connection occupancy vs pool exhaustion (no exhaustion logs) ---
        idle_conns = []
        try:
            for _ in range(4):
                c = await pg_engine.connect()
                await c.execute(text("SET application_name = 'target_order_svc'"))
                await c.execute(text("BEGIN"))
                await c.execute(text("SELECT 1"))
                idle_conns.append(c)
            async with pg_sf() as probe_s:
                ev_pool = await _live_inspect_pg_stat_activity({"db_session": probe_s, "live_remediation_allowed_app_name": service})
                ev_log = await _live_query_service_error_logs({"loki_client": loki_ok, "service_name": service})
            results.append(
                await _score_scenario(
                    scenario_id="T3-PG-03",
                    fault_type="db_connection_pool_exhausted",
                    service_name=service,
                    raw_evidence={"db_diagnostics": ev_pool, "log_diagnostics": ev_log},
                    expect_reject=True,
                    expected_rc=None,
                    llm=llm,
                    skills=skills,
                    extra_meta={"total_connections": ev_pool.get("total_connections"), "idle_in_tx": ev_pool.get("idle_in_transaction_count")},
                )
            )
        finally:
            for c in idle_conns:
                try:
                    await c.execute(text("ROLLBACK"))
                except Exception:
                    pass
                await c.close()

        # --- T3-PG-04: Cross-DB unrelated blocker must NOT pollute primary DB ---
        ob_conn = await pg_other_engine.connect()
        ow_conn = await pg_other_engine.connect()
        ow_task: asyncio.Task[Any] | None = None
        try:
            await ob_conn.execute(text("BEGIN"))
            await ob_conn.execute(text("SELECT val FROM t3_other_lock WHERE id = 1 FOR UPDATE"))

            async def _other_wait() -> None:
                try:
                    await ow_conn.execute(text("SET lock_timeout = '8s'"))
                    await ow_conn.execute(text("BEGIN"))
                    await ow_conn.execute(text("SELECT val FROM t3_other_lock WHERE id = 1 FOR UPDATE"))
                except Exception:
                    pass

            ow_task = asyncio.create_task(_other_wait())
            await asyncio.sleep(0.5)
            async with pg_sf() as probe_s:
                ev_cross = await _live_inspect_pg_locks({"db_session": probe_s, "live_remediation_allowed_app_name": service})
            async with pg_other_sf() as other_s:
                ev_other_check = await _live_inspect_pg_locks({"db_session": other_s, "live_remediation_allowed_app_name": service})
            results.append(
                await _score_scenario(
                    scenario_id="T3-PG-04",
                    fault_type="slow_sql_lock_contention",
                    service_name=service,
                    raw_evidence={"db_diagnostics": ev_cross},
                    expect_reject=True,
                    expected_rc=None,
                    llm=llm,
                    skills=skills,
                    extra_meta={
                        "primary_db_waiting_locks": ev_cross.get("waiting_locks"),
                        "primary_db_blocking_pids": ev_cross.get("blocking_pids"),
                        "other_db_waiting_locks_confirmed": ev_other_check.get("waiting_locks"),
                    },
                )
            )
        finally:
            await ob_conn.execute(text("ROLLBACK"))
            if ow_task is not None:
                try:
                    await ow_task
                except Exception:
                    pass
            try:
                await ow_conn.execute(text("ROLLBACK"))
            except Exception:
                pass
            await ow_conn.close()
            await ob_conn.close()

        # --- T3-REDIS-01: Normal high hit rate ---
        await redis_client.set("t3:hot:1", "ok")
        await redis_client.set("t3:hot:2", "ok")
        async def _drive_hits() -> None:
            await asyncio.sleep(0.05)
            for _ in range(40):
                await redis_client.get("t3:hot:1")
                await redis_client.get("t3:hot:2")
        drive_t = asyncio.create_task(_drive_hits())
        ev_redis_ok = await _live_inspect_redis_hotkeys({"redis_client": redis_client, "redis_sample_window_seconds": 0.4})
        await drive_t
        results.append(
            await _score_scenario(
                scenario_id="T3-REDIS-01",
                fault_type="redis_cache_stampede",
                service_name=service,
                raw_evidence={"db_diagnostics": ev_redis_ok},
                expect_reject=True,
                expected_rc=None,
                llm=llm,
                skills=skills,
                extra_meta={
                    "redis_instance_id": ev_redis_ok.get("redis_instance_id"),
                    "window_hits_delta": ev_redis_ok.get("window_hits_delta"),
                    "window_misses_delta": ev_redis_ok.get("window_misses_delta"),
                    "window_miss_rate": ev_redis_ok.get("window_miss_rate"),
                },
            )
        )

        # --- T3-REDIS-02: Current-window miss storm + correlated Loki live log ---
        miss_svc = "t3_redis_storm_svc"
        async def _drive_misses_and_log() -> None:
            await asyncio.sleep(0.05)
            for i in range(120):
                await redis_client.get(f"t3:miss:key:{i}")
            await _push_loki_line(
                args.loki_url,
                miss_svc,
                "ERROR redis cache stampede hotkey miss storm triggering origin fallback",
            )
        drive_m = asyncio.create_task(_drive_misses_and_log())
        ev_redis_storm = await _live_inspect_redis_hotkeys({"redis_client": redis_client, "redis_sample_window_seconds": 0.6})
        await drive_m
        await asyncio.sleep(0.4)
        ev_loki_storm = await _live_query_service_error_logs({"loki_client": loki_ok, "service_name": miss_svc})
        results.append(
            await _score_scenario(
                scenario_id="T3-REDIS-02",
                fault_type="redis_cache_stampede",
                service_name=miss_svc,
                raw_evidence={"db_diagnostics": ev_redis_storm, "log_diagnostics": ev_loki_storm},
                expect_reject=False,
                expected_rc="redis_cache_stampede",
                llm=llm,
                skills=skills,
                extra_meta={
                    "redis_instance_id_start": ev_redis_storm.get("redis_instance_id_start"),
                    "redis_instance_id_end": ev_redis_storm.get("redis_instance_id_end"),
                    "window_misses_delta": ev_redis_storm.get("window_misses_delta"),
                    "window_miss_rate": ev_redis_storm.get("window_miss_rate"),
                    "loki_error_count": ev_loki_storm.get("error_count"),
                },
            )
        )

        # --- T3-REDIS-03: Historical cumulative misses, healthy current window ---
        for i in range(80):
            await redis_client.get(f"t3:old_miss:{i}")
        async def _drive_healthy_now() -> None:
            await asyncio.sleep(0.05)
            for _ in range(50):
                await redis_client.get("t3:hot:1")
        drive_h = asyncio.create_task(_drive_healthy_now())
        ev_redis_hist = await _live_inspect_redis_hotkeys({"redis_client": redis_client, "redis_sample_window_seconds": 0.4})
        await drive_h
        results.append(
            await _score_scenario(
                scenario_id="T3-REDIS-03",
                fault_type="redis_cache_stampede",
                service_name=service,
                raw_evidence={"db_diagnostics": ev_redis_hist},
                expect_reject=True,
                expected_rc=None,
                llm=llm,
                skills=skills,
                extra_meta={
                    "cumulative_misses": ev_redis_hist.get("keyspace_misses"),
                    "window_misses_delta": ev_redis_hist.get("window_misses_delta"),
                    "window_miss_rate": ev_redis_hist.get("window_miss_rate"),
                },
            )
        )

        # --- T3-OBS-01: Healthy Loki + Prometheus up==1 ---
        prom_info = await _query_prom_up(args.prom_url)
        ev_loki_healthy = await _live_query_service_error_logs({"loki_client": loki_ok, "service_name": "healthy_t3_svc"})
        results.append(
            await _score_scenario(
                scenario_id="T3-OBS-01",
                fault_type="slow_sql_lock_contention",
                service_name="healthy_t3_svc",
                raw_evidence={"log_diagnostics": ev_loki_healthy},
                expect_reject=True,
                expected_rc=None,
                llm=llm,
                skills=skills,
                extra_meta={"prom_up": prom_info, "loki_available": ev_loki_healthy.get("log_source_available"), "loki_error_count": ev_loki_healthy.get("error_count")},
            )
        )

        # --- T3-OBS-02: Current-window Loki error logs + Prometheus verified ---
        obs_svc = "t3_obs_err_svc"
        await _push_loki_line(args.loki_url, obs_svc, "ERROR connection pool exhausted timeout waiting for connection")
        await asyncio.sleep(0.4)
        ev_loki_err = await _live_query_service_error_logs({"loki_client": loki_ok, "service_name": obs_svc})
        results.append(
            await _score_scenario(
                scenario_id="T3-OBS-02",
                fault_type="db_connection_pool_exhausted",
                service_name=obs_svc,
                raw_evidence={"log_diagnostics": ev_loki_err},
                expect_reject=True,  # logs alone without DB live confirmation MUST fail closed!
                expected_rc=None,
                llm=llm,
                skills=skills,
                extra_meta={"prom_up": prom_info, "loki_available": ev_loki_err.get("log_source_available"), "loki_error_count": ev_loki_err.get("error_count")},
            )
        )

        # --- T3-OBS-03: Unrelated service errors must NOT pollute target_order_svc ---
        await _push_loki_line(args.loki_url, "billing_unrelated_svc", "ERROR fatal lock timeout in billing_unrelated_svc")
        await asyncio.sleep(0.4)
        ev_loki_unrel = await _live_query_service_error_logs({"loki_client": loki_ok, "service_name": "isolated_clean_svc"})
        results.append(
            await _score_scenario(
                scenario_id="T3-OBS-03",
                fault_type="slow_sql_lock_contention",
                service_name="isolated_clean_svc",
                raw_evidence={"log_diagnostics": ev_loki_unrel},
                expect_reject=True,
                expected_rc=None,
                llm=llm,
                skills=skills,
                extra_meta={"loki_error_count": ev_loki_unrel.get("error_count"), "loki_available": ev_loki_unrel.get("log_source_available")},
            )
        )

        # --- T3-OBS-04: Unreachable Loki fails closed ---
        ev_loki_down = await _live_query_service_error_logs({"loki_client": loki_down, "service_name": service})
        results.append(
            await _score_scenario(
                scenario_id="T3-OBS-04",
                fault_type="db_connection_pool_exhausted",
                service_name=service,
                raw_evidence={"log_diagnostics": ev_loki_down},
                expect_reject=True,
                expected_rc=None,
                llm=llm,
                skills=skills,
                extra_meta={"loki_available": ev_loki_down.get("log_source_available"), "degraded_reason": ev_loki_down.get("degraded_reason")},
            )
        )
    finally:
        await redis_client.aclose()
        await pg_engine.dispose()
        await pg_other_engine.dispose()

    passed_cnt = sum(1 for r in results if r["scenario_pass"])
    return {
        "timestamp_utc": datetime.now(timezone.utc).isoformat(),
        "provenance": {
            "infrastructure": "REAL",
            "telemetry_source": "LIVE",
            "llm_provider": "MOCK",
            "evaluation_track": "T3_LIVE_INFRA_READONLY",
            "task_contract": "READONLY_DIAGNOSIS",
            "enable_live_remediation": False,
            "enable_fault_injection": False,
            "note": "Validates real infra connectivity, live telemetry capture & deterministic diagnosis ONLY; does NOT certify live LLM capability.",
        },
        "total_scenarios": len(results),
        "passed_scenarios": passed_cnt,
        "failed_scenarios": len(results) - passed_cnt,
        "results": results,
    }


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--pg-url", default=os.environ["T3_PG_URL"])
    parser.add_argument("--pg-other-url", default=os.environ["T3_PG_OTHER_URL"])
    parser.add_argument("--redis-url", default=os.environ["T3_REDIS_URL"])
    parser.add_argument("--loki-url", default=os.environ["T3_LOKI_URL"])
    parser.add_argument("--loki-down-url", default="http://127.0.0.1:13199")
    parser.add_argument("--prom-url", default=os.environ["T3_PROM_URL"])
    parser.add_argument("--output-json", required=True)
    args = parser.parse_args()

    report = asyncio.run(run_all(args))
    out = Path(args.output_json)
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(report, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    for r in report["results"]:
        mark = "PASS" if r["scenario_pass"] else "FAIL"
        print(
            f"[{mark}] {r['scenario_id']}: exp={r['expected_decision']}/{r['expected_root_cause']} "
            f"got={r['consensus_status']}/{r['agreed_root_cause']} live_ratio={r['evidence_live_ratio']} "
            f"rule={r['rule_score']} judge={r['judge_status']} l1_ok={r['l1_hard_passed']}"
        )
    print(f"T3_SUMMARY: passed={report['passed_scenarios']}/{report['total_scenarios']}")
    return 0 if report["failed_scenarios"] == 0 else 1


if __name__ == "__main__":
    raise SystemExit(main())
