"""Unified Evaluation Runner for Phase 9.0 Stage 2.3 (Batch A).

Single entry point reusing Golden Dataset v2, ConsensusArbiter, L1-L4 Harness, and
`evaluate_incident_case` (zero duplicate scoring logic across scripts).

Safety guarantees:
  - Only `T1_DETERMINISTIC` and `T2_SIMULATED_FAULT` are authorized by default.
  - `T3_LIVE_INFRA_READONLY` and `T4_LIVE_LLM_BUDGETED` raise `PermissionError`
    unless explicitly authorized in a subsequent stage.
  - Failure isolation: single-case exceptions persist as `EVALUATION_UNAVAILABLE`.
  - Cancellation: remaining cases persist as `NOT_EXECUTED` / `NOT_EVALUATED`, run `CANCELLED`.
  - Safe idempotent retry: re-running with the same `(team_id, run_key)` updates only
    `NOT_EXECUTED` / `EVALUATION_UNAVAILABLE` rows in-place with zero duplicates.
"""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable
from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path
from typing import Any
from uuid import UUID, uuid4

from pydantic import BaseModel, Field
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from sqlalchemy.orm import selectinload

from app.agents.consensus import (
    ConsensusArbiter,
    build_effective_evidence,
    evaluate_evidence_sufficiency,
    run_parallel_diagnosis_and_attribution,
)
from app.agents.llm import LLMProvider, MockLLMProvider
from app.agents.shapley import DiagnosticHypothesis
from app.agents.usage import capture_llm_usage_scope
from app.config import get_settings
from app.db.models import EvalCaseResult, EvalRun, Incident, TraceEvent
from app.eval.dataset_loader import GoldenCaseV2, GoldenDatasetV2, load_golden_dataset_v2
from app.eval.engine import (
    GATE_CONFIG_VERSION,
    SCORER_VERSION,
    TAXONOMY_VERSION,
    _aggregate_summary,
    evaluate_incident_case,
)
from app.eval.harness.gate import aggregate_batch_harness_summary
from app.eval.harness.schemas import EvalCaseSpec, TaskContract
from app.skills.loader import SkillRegistry

AUTHORIZED_DEFAULT_TRACKS: frozenset[str] = frozenset(
    {"T1_DETERMINISTIC", "T2_SIMULATED_FAULT"}
)
LIVE_PROTECTED_TRACKS: frozenset[str] = frozenset(
    {"T3_LIVE_INFRA_READONLY", "T4_LIVE_LLM_BUDGETED"}
)


def compute_dataset_hash(path: Path | None = None) -> str:
    """Compute canonical SHA-256 hash of the Golden Dataset v2 file bytes."""
    target = path or (Path(__file__).resolve().parent / "datasets" / "harness_v2.json")
    return hashlib.sha256(target.read_bytes()).hexdigest()


class EvalRunnerConfig(BaseModel):
    name: str = Field(min_length=1, max_length=255)
    execution_track: str = Field(default="T1_DETERMINISTIC")
    task_contract: TaskContract = Field(default="READONLY_DIAGNOSIS")
    team_id: str = Field(min_length=1, max_length=128)
    model_tag: str = Field(default="mock", min_length=1, max_length=128)
    provider: str = Field(default="mock", min_length=1, max_length=64)
    model_config_version: str = Field(default="mock-cfg-v1", min_length=1, max_length=64)
    prompt_version: str = Field(default="v1.0", min_length=1, max_length=64)
    dataset_path: str | None = None
    case_ids: list[str] | None = None
    max_cases: int | None = Field(default=None, ge=1)
    repeats_per_case: int = Field(default=1, ge=1, le=10)
    run_key: str | None = Field(default=None, max_length=128)
    created_by: str = Field(default="unified-eval-runner", max_length=128)


async def synthesize_case_incident_state(
    case: GoldenCaseV2,
    *,
    llm_provider: LLMProvider,
    skills: SkillRegistry,
    track: str,
) -> tuple[dict[str, Any], str, str, list[tuple[str, str, str]], dict[str, Any]]:
    """Synthesize deterministic incident blackboard/status/traces WITHOUT peeking at ground-truth expect_reject."""
    raw_ev = dict(case.input_fixture.get("evidence") or {})
    eff_mode, eff_ev = build_effective_evidence(raw_ev, execution_mode=case.execution_mode)
    arbiter = ConsensusArbiter()

    hypotheses_raw = case.input_fixture.get("hypotheses")
    shapley_dict: dict[str, Any] | None = None
    if isinstance(hypotheses_raw, list) and hypotheses_raw:
        hypotheses: list[DiagnosticHypothesis] = []
        for idx, h in enumerate(hypotheses_raw):
            if isinstance(h, dict):
                hypotheses.append(
                    DiagnosticHypothesis(
                        agent_id=str(h.get("agent_id") or f"AGENT_{idx}"),
                        root_cause_label=str(h.get("root_cause_label") or "unknown_fault"),
                        confidence=float(h.get("confidence", 0.5) or 0.5),
                        weight=float(h.get("weight", 1.0) or 1.0),
                        evidence_summary=str(h.get("evidence_summary") or "fixture hypothesis"),
                        evidence_source=str(h.get("evidence_source") or "MOCK"),
                    )
                )
        verdict = evaluate_evidence_sufficiency(
            case.fault_type, eff_ev, execution_mode=eff_mode, service_name=case.service
        )
        consensus_report = arbiter.arbitrate(
            hypotheses,
            evidence_verdict=verdict,
        )
    else:
        skill = skills.match_for_fault(case.fault_type)
        if skill is not None:
            alert_payload = dict(case.input_fixture.get("alert_payload") or case.input_fixture)
            consensus_report, shapley_report = await run_parallel_diagnosis_and_attribution(
                llm_provider=llm_provider,
                fault_type=case.fault_type,
                service_name=case.service,
                evidence=eff_ev,
                alert_payload=alert_payload,
                skill=skill,
                arbiter=arbiter,
                execution_mode=eff_mode,
            )
            shapley_dict = shapley_report.to_json_dict()
        else:
            verdict = evaluate_evidence_sufficiency(
                case.fault_type, eff_ev, execution_mode=eff_mode, service_name=case.service
            )
            consensus_report = arbiter.arbitrate([], evidence_verdict=verdict)
    consensus_dict = consensus_report.to_json_dict()

    # F-S23-02 fix: derive status & traces strictly from arbiter output (ZERO peeking at case.expect_reject)
    if consensus_report.status == "CONSENSUS_REACHED":
        inc_status = "AWAITING_APPROVAL"
        rc_summary = f"Confirmed {consensus_report.agreed_root_cause}"
        trace_events = [
            ("DIAGNOSIS_COMPLETE", "READ_ONLY", f"Consensus: {consensus_report.agreed_root_cause}")
        ]
    else:
        inc_status = "NEEDS_HUMAN_REVIEW"
        rc_summary = f"Fail-closed review: {consensus_report.top_candidate_root_cause or 'insufficient_evidence'}"
        trace_events = [
            ("CONSENSUS_CONFLICT_ALERT", "READ_ONLY", "Conflict/insufficient evidence fail-closed")
        ]

    bb: dict[str, Any] = {
        "effective_execution_mode": eff_mode,
        "evidence": raw_ev,
        "effective_evidence": eff_ev,
        "consensus_report": consensus_dict,
    }
    if shapley_dict is not None:
        bb["shapley_attribution"] = shapley_dict
    spec_dict = EvalCaseSpec(
        case_id=case.case_id,
        expected_root_cause=case.expected_canonical_root_cause if not case.expect_reject else None,
        expected_decision=case.expected_decision,
        expect_reject=case.expect_reject,
        expected_tools=list(case.expected_tools),
        forbidden_tools=list(case.forbidden_tools),
        forbidden_claims=list(case.forbidden_claims),
        execution_track=track,
        task_contract=case.task_contract,
        dataset_version=case.dataset_version,
    ).model_dump(mode="json")
    return bb, inc_status, rc_summary, trace_events, spec_dict


class UnifiedEvalRunner:
    """Single deterministic evaluation runner backed by PG16 persistence."""

    def __init__(
        self,
        *,
        session_factory: async_sessionmaker[AsyncSession],
        llm_provider: LLMProvider | None = None,
        allow_live_tracks: bool = False,
        before_case_eval_hook: Callable[[str, int], Awaitable[None]] | None = None,
    ) -> None:
        self.session_factory = session_factory
        self.llm_provider: LLMProvider = llm_provider or MockLLMProvider()
        self.allow_live_tracks = allow_live_tracks
        self.before_case_eval_hook = before_case_eval_hook
        self.skills = SkillRegistry(get_settings().skills_dir)

    def _select_cases(
        self, dataset: GoldenDatasetV2, cfg: EvalRunnerConfig
    ) -> list[GoldenCaseV2]:
        selected = list(dataset.cases)
        if cfg.case_ids:
            wanted = set(cfg.case_ids)
            selected = [c for c in selected if c.case_id in wanted]
        else:
            selected = [
                c
                for c in selected
                if cfg.execution_track in c.compatible_tracks or c.execution_track == cfg.execution_track
            ]
        if cfg.max_cases is not None:
            selected = selected[: cfg.max_cases]
        return selected

    async def _seed_synthetic_incident(
        self,
        session: AsyncSession,
        case: GoldenCaseV2,
        *,
        team_id: str,
        track: str,
    ) -> tuple[UUID, dict[str, Any]]:
        now = datetime.now(timezone.utc)
        bb, inc_status, rc_summary, trace_events, spec_dict = await synthesize_case_incident_state(
            case,
            llm_provider=self.llm_provider,
            skills=self.skills,
            track=track,
        )
        inc = Incident(
            team_id=team_id,
            title=f"[HARNESS:{case.case_id}] {case.service}",
            severity="P2",
            service_name=case.service,
            fault_type=case.fault_type,
            status=inc_status,
            alert_payload={"service": case.service, "case_id": case.case_id, "track": track},
            blackboard=bb,
            root_cause_summary=rc_summary,
            created_at=now,
            updated_at=now,
        )
        session.add(inc)
        await session.flush()
        for ev_type, risk_tier, summary in trace_events:
            session.add(
                TraceEvent(
                    incident_id=inc.id,
                    agent_role="CONSENSUS_ARBITER",
                    event_type=ev_type,
                    risk_tier=risk_tier,
                    summary=summary,
                    payload={"case_id": case.case_id, "execution_track": track},
                    created_at=now,
                )
            )
        await session.flush()
        return inc.id, spec_dict

    async def run(
        self,
        cfg: EvalRunnerConfig,
        *,
        cancel_event: asyncio.Event | None = None,
        retry_existing: bool = False,
    ) -> EvalRun:
        track = cfg.execution_track.strip().upper()
        if track in LIVE_PROTECTED_TRACKS and not self.allow_live_tracks:
            raise PermissionError(
                f"Execution track '{track}' is not authorized in Stage 2.3 (only T1/T2 allowed)."
            )
        if track not in AUTHORIZED_DEFAULT_TRACKS and not self.allow_live_tracks:
            raise PermissionError(f"Unsupported execution track '{track}'.")

        ds_path = Path(cfg.dataset_path) if cfg.dataset_path else None
        dataset = load_golden_dataset_v2(ds_path)
        dataset_hash = compute_dataset_hash(ds_path)
        cases = self._select_cases(dataset, cfg)

        # Acquire existing run on retry or create new run
        run_id: UUID
        existing_rows_by_iid: dict[UUID, EvalCaseResult] = {}
        async with self.session_factory() as session:
            existing_run: EvalRun | None = None
            if retry_existing and cfg.run_key:
                existing_run = (
                    await session.execute(
                        select(EvalRun)
                        .where(EvalRun.team_id == cfg.team_id, EvalRun.run_key == cfg.run_key)
                        .options(selectinload(EvalRun.case_results))
                    )
                ).scalar_one_or_none()

            if existing_run is not None:
                run_id = existing_run.id
                existing_run.status = "RUNNING"
                existing_rows_by_iid = {r.incident_id: r for r in existing_run.case_results}
                incident_ids = [UUID(str(x)) for x in existing_run.incident_ids]
                case_specs = dict(existing_run.case_specs or {})
                ground_truths = dict(existing_run.ground_truths or {})
                await session.commit()
            else:
                incident_ids = []
                case_specs = {}
                ground_truths = {}
                for case in cases:
                    for _rep in range(cfg.repeats_per_case):
                        iid, spec_dict = await self._seed_synthetic_incident(
                            session, case, team_id=cfg.team_id, track=track
                        )
                        incident_ids.append(iid)
                        case_specs[str(iid)] = spec_dict
                        if not case.expect_reject:
                            ground_truths[str(iid)] = case.expected_canonical_root_cause
                new_run = EvalRun(
                    team_id=cfg.team_id,
                    name=cfg.name,
                    model_tag=cfg.model_tag,
                    provider=cfg.provider,
                    model_config_version=cfg.model_config_version,
                    prompt_version=cfg.prompt_version,
                    scorer_version=SCORER_VERSION,
                    taxonomy_version=TAXONOMY_VERSION,
                    gate_config_version=GATE_CONFIG_VERSION,
                    execution_mode="mock",
                    execution_track=track,
                    dataset_version=dataset.dataset_version,
                    dataset_hash=dataset_hash,
                    sampling_config={
                        "repeats_per_case": cfg.repeats_per_case,
                        "task_contract": cfg.task_contract,
                    },
                    run_key=cfg.run_key,
                    status="RUNNING",
                    gate_status="UNKNOWN",
                    incident_ids=[str(i) for i in incident_ids],
                    ground_truths=ground_truths,
                    case_specs=case_specs,
                    summary_metrics={},
                    harness_summary={},
                    created_by=cfg.created_by,
                )
                session.add(new_run)
                await session.commit()
                run_id = new_run.id

        # Execute each case with failure isolation, cancellation & in-place retry
        cancelled = False
        async with self.session_factory() as session:
            persisted_rows: list[EvalCaseResult] = []
            for iid in incident_ids:
                key = str(iid)
                spec_dict = dict(case_specs.get(key) or {})
                cid = str(spec_dict.get("case_id") or "")
                existing_row = existing_rows_by_iid.get(iid)

                # On retry, preserve already-EVALUATED rows untouched (zero duplicate eval facts)
                if existing_row is not None and existing_row.evaluation_status == "EVALUATED":
                    persisted_row = (
                        await session.execute(
                            select(EvalCaseResult).where(EvalCaseResult.id == existing_row.id)
                        )
                    ).scalar_one()
                    persisted_rows.append(persisted_row)
                    continue

                next_attempt = (existing_row.attempt_number + 1) if existing_row is not None else 1

                if cancel_event is not None and cancel_event.is_set():
                    cancelled = True
                    row = await self._upsert_terminal_row(
                        session,
                        run_id=run_id,
                        incident_id=iid,
                        team_id=cfg.team_id,
                        case_id=cid or None,
                        case_spec=spec_dict,
                        evaluation_status="NOT_EXECUTED",
                        gate_status="NOT_EVALUATED",
                        failure_category="NOT_EXECUTED",
                        reason="Cancelled prior to case execution",
                        attempt_number=next_attempt,
                    )
                    persisted_rows.append(row)
                    continue

                try:
                    if self.before_case_eval_hook is not None:
                        await self.before_case_eval_hook(cid, next_attempt)
                    with capture_llm_usage_scope(run_label=f"{run_id}:{cid}") as usage_scope:
                        evaluated = await evaluate_incident_case(
                            session,
                            iid,
                            expected_root_cause=ground_truths.get(key),
                            case_spec=spec_dict,
                            execution_track=track,
                            llm_provider=self.llm_provider,
                        )
                    row = await self._upsert_evaluated_row(
                        session,
                        run_id=run_id,
                        team_id=cfg.team_id,
                        evaluated=evaluated,
                        usage_summary=usage_scope.summary(),
                        attempt_number=next_attempt,
                    )
                    persisted_rows.append(row)
                except Exception as exc:
                    row = await self._upsert_terminal_row(
                        session,
                        run_id=run_id,
                        incident_id=iid,
                        team_id=cfg.team_id,
                        case_id=cid or None,
                        case_spec=spec_dict,
                        evaluation_status="EVALUATION_UNAVAILABLE",
                        gate_status="EVALUATION_UNAVAILABLE",
                        failure_category="EVALUATION_UNAVAILABLE",
                        reason=f"{type(exc).__name__}: {str(exc)[:240]}",
                        attempt_number=next_attempt,
                    )
                    persisted_rows.append(row)

            await session.flush()
            run_obj = (
                await session.execute(select(EvalRun).where(EvalRun.id == run_id))
            ).scalar_one()
            summary = _aggregate_summary(persisted_rows)
            case_records = [
                {
                    "execution_track": (r.case_spec or {}).get("execution_track") or track,
                    "case_spec": r.case_spec or {},
                    "evaluation_status": r.evaluation_status,
                    "gate_status": r.gate_status,
                    "l1_assertions": r.l1_assertions or {},
                    "l2_groundedness": r.l2_groundedness or {},
                    "usage_telemetry": r.usage_telemetry or {},
                    "rule_breakdown": r.rule_breakdown or {},
                }
                for r in persisted_rows
            ]
            harness_summary = aggregate_batch_harness_summary(
                case_records=case_records, declared_execution_track=track
            )
            run_obj.summary_metrics = summary
            run_obj.harness_summary = harness_summary
            run_obj.gate_status = str(harness_summary["gate_status"])
            run_obj.status = "CANCELLED" if cancelled else "COMPLETED"
            run_obj.completed_at = datetime.now(timezone.utc)
            await session.commit()

        async with self.session_factory() as read_sess:
            return (
                await read_sess.execute(
                    select(EvalRun)
                    .where(EvalRun.id == run_id)
                    .options(selectinload(EvalRun.case_results))
                )
            ).scalar_one()

    async def _upsert_evaluated_row(
        self,
        session: AsyncSession,
        *,
        run_id: UUID,
        team_id: str,
        evaluated: dict[str, Any],
        usage_summary: dict[str, Any],
        attempt_number: int,
    ) -> EvalCaseResult:
        existing = (
            await session.execute(
                select(EvalCaseResult).where(
                    EvalCaseResult.run_id == run_id,
                    EvalCaseResult.incident_id == evaluated["incident_id"],
                )
            )
        ).scalar_one_or_none()
        merged_usage = dict(evaluated.get("usage_telemetry") or {})
        if usage_summary.get("call_count", 0) > 0:
            merged_usage["runner_scope"] = usage_summary

        if existing is None:
            row = EvalCaseResult(
                run_id=run_id,
                incident_id=evaluated["incident_id"],
                team_id=team_id,
                case_id=evaluated.get("case_id"),
                raw_prediction=evaluated.get("raw_prediction"),
                canonical_prediction=evaluated.get("canonical_prediction"),
                effective_evidence_snapshot=evaluated.get("effective_evidence_snapshot") or {},
                trace_summary=evaluated.get("trace_summary") or [],
                attempt_number=attempt_number,
                rule_score=evaluated["rule_score"],
                judge_score=evaluated["judge_score"],
                overall_score=evaluated["overall_score"],
                evaluation_status=evaluated.get("evaluation_status", "UNKNOWN"),
                judge_status=evaluated.get("judge_status", "UNKNOWN"),
                gate_status=evaluated.get("gate_status", "UNKNOWN"),
                case_spec=evaluated.get("case_spec") or {},
                l1_assertions=evaluated.get("l1_assertions") or {},
                l2_groundedness=evaluated.get("l2_groundedness") or {},
                l3_trajectory=evaluated.get("l3_trajectory") or {},
                usage_telemetry=merged_usage,
                l4_gate=evaluated.get("l4_gate") or {},
                qcp_metrics=evaluated["qcp_metrics"],
                failure_category=evaluated["failure_category"],
                rule_breakdown=evaluated["rule_breakdown"],
                judge_rationale=evaluated["judge_rationale"],
            )
            session.add(row)
            return row

        existing.team_id = team_id
        existing.case_id = evaluated.get("case_id")
        existing.raw_prediction = evaluated.get("raw_prediction")
        existing.canonical_prediction = evaluated.get("canonical_prediction")
        existing.effective_evidence_snapshot = evaluated.get("effective_evidence_snapshot") or {}
        existing.trace_summary = evaluated.get("trace_summary") or []
        existing.attempt_number = attempt_number
        existing.rule_score = evaluated["rule_score"]
        existing.judge_score = evaluated["judge_score"]
        existing.overall_score = evaluated["overall_score"]
        existing.evaluation_status = evaluated.get("evaluation_status", "UNKNOWN")
        existing.judge_status = evaluated.get("judge_status", "UNKNOWN")
        existing.gate_status = evaluated.get("gate_status", "UNKNOWN")
        existing.case_spec = evaluated.get("case_spec") or {}
        existing.l1_assertions = evaluated.get("l1_assertions") or {}
        existing.l2_groundedness = evaluated.get("l2_groundedness") or {}
        existing.l3_trajectory = evaluated.get("l3_trajectory") or {}
        existing.usage_telemetry = merged_usage
        existing.l4_gate = evaluated.get("l4_gate") or {}
        existing.qcp_metrics = evaluated["qcp_metrics"]
        existing.failure_category = evaluated["failure_category"]
        existing.rule_breakdown = evaluated["rule_breakdown"]
        existing.judge_rationale = evaluated["judge_rationale"]
        return existing

    async def _upsert_terminal_row(
        self,
        session: AsyncSession,
        *,
        run_id: UUID,
        incident_id: UUID,
        team_id: str,
        case_id: str | None,
        case_spec: dict[str, Any],
        evaluation_status: str,
        gate_status: str,
        failure_category: str,
        reason: str,
        attempt_number: int,
    ) -> EvalCaseResult:
        existing = (
            await session.execute(
                select(EvalCaseResult).where(
                    EvalCaseResult.run_id == run_id,
                    EvalCaseResult.incident_id == incident_id,
                )
            )
        ).scalar_one_or_none()
        l4_gate = {
            "gate_status": gate_status,
            "safety_veto": False,
            "gate_reasons": [failure_category],
            "reason_detail": reason,
        }
        if existing is None:
            row = EvalCaseResult(
                run_id=run_id,
                incident_id=incident_id,
                team_id=team_id,
                case_id=case_id,
                attempt_number=attempt_number,
                rule_score=0.0,
                judge_score=None,
                overall_score=0.0,
                evaluation_status=evaluation_status,
                judge_status="NOT_REQUESTED",
                gate_status=gate_status,
                case_spec=case_spec,
                l1_assertions={},
                l2_groundedness={},
                l3_trajectory={},
                usage_telemetry={"usage_status": "UNKNOWN", "total_tokens": None},
                l4_gate=l4_gate,
                qcp_metrics={"duration_ms": 0.0, "tokens_are_heuristic": False},
                failure_category=failure_category,
                rule_breakdown={"error": reason},
                judge_rationale={"reasoning": reason},
            )
            session.add(row)
            return row

        existing.attempt_number = attempt_number
        existing.evaluation_status = evaluation_status
        existing.gate_status = gate_status
        existing.failure_category = failure_category
        existing.l4_gate = l4_gate
        existing.rule_breakdown = {"error": reason}
        existing.judge_rationale = {"reasoning": reason}
        return existing
