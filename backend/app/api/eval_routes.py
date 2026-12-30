"""AgentEval API routes: batch run management, QCP details, and version regression comparison."""

from __future__ import annotations

from datetime import datetime
from typing import Any, Literal
from uuid import UUID

from fastapi import APIRouter, Depends, HTTPException, Query, Request, status
from fastapi.responses import PlainTextResponse
from pydantic import BaseModel, Field
from sqlalchemy import desc, or_, select
from sqlalchemy.orm import selectinload

from app.api.pagination import PaginatedResponse, paginate_query

from app.auth.rbac import Actor, require_authenticated, require_sre_approver
from app.db.models import EvalCaseResult, EvalRun, Incident
from app.eval.engine import evaluate_run_by_id

eval_router = APIRouter(prefix="/api/v1/eval", tags=["agent-eval"])


class EvalRunCreateRequest(BaseModel):
    name: str = Field(min_length=1, max_length=255)
    model_tag: str = Field(default="mock", min_length=1, max_length=128)
    prompt_version: str = Field(default="v1.0", min_length=1, max_length=64)
    execution_track: str = Field(default="UNKNOWN", min_length=1, max_length=64)
    dataset_version: str | None = Field(default=None, max_length=64)
    incident_ids: list[UUID] = Field(min_length=1)
    ground_truths: dict[str, str] = Field(default_factory=dict)
    case_specs: dict[str, dict[str, Any]] = Field(default_factory=dict)
    execute_inline: bool = False


class EvalCaseResultOut(BaseModel):
    id: UUID
    run_id: UUID
    incident_id: UUID
    case_id: str | None = None
    attempt_number: int = 1
    raw_prediction: str | None = None
    canonical_prediction: str | None = None
    effective_evidence_snapshot: dict[str, Any] = Field(default_factory=dict)
    trace_summary: list[dict[str, Any]] = Field(default_factory=list)
    rule_score: float
    judge_score: float | None = None
    overall_score: float
    evaluation_status: str = "UNKNOWN"
    judge_status: str = "UNKNOWN"
    gate_status: str = "UNKNOWN"
    case_spec: dict[str, Any] = Field(default_factory=dict)
    l1_assertions: dict[str, Any] = Field(default_factory=dict)
    l2_groundedness: dict[str, Any] = Field(default_factory=dict)
    l3_trajectory: dict[str, Any] = Field(default_factory=dict)
    usage_telemetry: dict[str, Any] = Field(default_factory=dict)
    l4_gate: dict[str, Any] = Field(default_factory=dict)
    qcp_metrics: dict[str, Any]
    failure_category: str
    rule_breakdown: dict[str, Any]
    judge_rationale: dict[str, Any]
    created_at: datetime


class EvalRunSummaryOut(BaseModel):
    id: UUID
    team_id: str | None = None
    name: str
    model_tag: str
    provider: str = "UNKNOWN"
    model_config_version: str = "UNKNOWN"
    execution_mode: str = "UNKNOWN"
    prompt_version: str
    execution_track: str = "UNKNOWN"
    dataset_version: str | None = None
    dataset_hash: str | None = None
    scorer_version: str = "UNKNOWN"
    taxonomy_version: str = "UNKNOWN"
    gate_config_version: str = "UNKNOWN"
    sampling_config: dict[str, Any] = Field(default_factory=dict)
    run_key: str | None = None
    gate_status: str = "UNKNOWN"
    harness_summary: dict[str, Any] = Field(default_factory=dict)
    status: str
    incident_ids: list[str]
    summary_metrics: dict[str, Any]
    error_message: str | None = None
    created_by: str | None = None
    created_at: datetime
    completed_at: datetime | None = None


class EvalRunDetailOut(EvalRunSummaryOut):
    case_results: list[EvalCaseResultOut] = Field(default_factory=list)


class EvalCaseRegressionItem(BaseModel):
    incident_id: UUID
    base_score: float
    target_score: float
    delta: float
    base_category: str
    target_category: str


class EvalCompareOut(BaseModel):
    base_run_id: UUID
    target_run_id: UUID
    base_prompt_version: str
    target_prompt_version: str
    pairing_mode: str = "case_id"
    common_case_count: int
    quality_delta: float
    cost_delta: float
    latency_delta_ms: float
    regressions: list[EvalCaseRegressionItem]
    improvements: list[EvalCaseRegressionItem]
    paired_report: dict[str, Any] = Field(default_factory=dict)


def _serialize_case(row: EvalCaseResult) -> EvalCaseResultOut:
    return EvalCaseResultOut(
        id=row.id,
        run_id=row.run_id,
        incident_id=row.incident_id,
        case_id=row.case_id,
        attempt_number=int(row.attempt_number or 1),
        raw_prediction=row.raw_prediction,
        canonical_prediction=row.canonical_prediction,
        effective_evidence_snapshot=dict(row.effective_evidence_snapshot or {}),
        trace_summary=list(row.trace_summary or []),
        rule_score=row.rule_score,
        judge_score=row.judge_score,
        overall_score=row.overall_score,
        evaluation_status=row.evaluation_status or "UNKNOWN",
        judge_status=row.judge_status or "UNKNOWN",
        gate_status=row.gate_status or "UNKNOWN",
        case_spec=dict(row.case_spec or {}),
        l1_assertions=dict(row.l1_assertions or {}),
        l2_groundedness=dict(row.l2_groundedness or {}),
        l3_trajectory=dict(row.l3_trajectory or {}),
        usage_telemetry=dict(row.usage_telemetry or {}),
        l4_gate=dict(row.l4_gate or {}),
        qcp_metrics=dict(row.qcp_metrics or {}),
        failure_category=row.failure_category,
        rule_breakdown=dict(row.rule_breakdown or {}),
        judge_rationale=dict(row.judge_rationale or {}),
        created_at=row.created_at,
    )


def _serialize_run_summary(run: EvalRun) -> EvalRunSummaryOut:
    return EvalRunSummaryOut(
        id=run.id,
        team_id=run.team_id,
        name=run.name,
        model_tag=run.model_tag,
        provider=run.provider or "UNKNOWN",
        model_config_version=run.model_config_version or "UNKNOWN",
        execution_mode=run.execution_mode or "UNKNOWN",
        prompt_version=run.prompt_version,
        execution_track=run.execution_track or "UNKNOWN",
        dataset_version=run.dataset_version,
        dataset_hash=run.dataset_hash,
        scorer_version=run.scorer_version or "UNKNOWN",
        taxonomy_version=run.taxonomy_version or "UNKNOWN",
        gate_config_version=run.gate_config_version or "UNKNOWN",
        sampling_config=dict(run.sampling_config or {}),
        run_key=run.run_key,
        gate_status=run.gate_status or "UNKNOWN",
        harness_summary=dict(run.harness_summary or {}),
        status=run.status,
        incident_ids=list(run.incident_ids or []),
        summary_metrics=dict(run.summary_metrics or {}),
        error_message=run.error_message,
        created_by=run.created_by,
        created_at=run.created_at,
        completed_at=run.completed_at,
    )


def _require_actor_team(actor: Actor) -> str:
    team_id = (actor.team_id or "").strip()
    if not team_id:
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail={"code": "MISSING_TEAM_SCOPE", "message": "Authenticated actor lacks team scope."},
        )
    return team_id


@eval_router.post(
    "/runs",
    response_model=EvalRunDetailOut,
    status_code=status.HTTP_201_CREATED,
)
async def create_eval_run(
    payload: EvalRunCreateRequest,
    request: Request,
    actor: Actor = Depends(require_sre_approver),
) -> EvalRunDetailOut:
    session_factory = request.app.state.session_factory
    orchestrator = request.app.state.orchestrator
    actor_team = _require_actor_team(actor)
    from app.eval.harness.schemas import EvalCaseSpec

    validated_specs: dict[str, dict[str, Any]] = {}
    for k, raw_spec in (payload.case_specs or {}).items():
        spec_obj = EvalCaseSpec.model_validate(raw_spec)
        validated_specs[str(k)] = spec_obj.model_dump(mode="json")

    async with session_factory() as session:
        # Strict multi-tenant check: every referenced Incident must exist AND belong to actor_team
        unique_iids = list(dict.fromkeys(payload.incident_ids))
        inc_rows = (
            await session.execute(
                select(Incident.id, Incident.team_id).where(Incident.id.in_(unique_iids))
            )
        ).all()
        found_map = {row[0]: row[1] for row in inc_rows}
        for iid in unique_iids:
            inc_team = found_map.get(iid)
            if inc_team is None or str(inc_team) != actor_team:
                raise HTTPException(
                    status_code=status.HTTP_404_NOT_FOUND,
                    detail={"code": "INCIDENT_NOT_FOUND", "message": f"Incident {iid} not found"},
                )

        run = EvalRun(
            team_id=actor_team,
            name=payload.name,
            model_tag=payload.model_tag,
            prompt_version=payload.prompt_version,
            execution_track=payload.execution_track,
            dataset_version=payload.dataset_version,
            status="PENDING",
            gate_status="UNKNOWN",
            incident_ids=[str(i) for i in payload.incident_ids],
            ground_truths=dict(payload.ground_truths or {}),
            case_specs=validated_specs,
            summary_metrics={},
            harness_summary={},
            created_by=actor.actor_id,
        )
        session.add(run)
        await session.commit()
        await session.refresh(run)
        run_id = run.id

    if payload.execute_inline:
        try:
            run = await evaluate_run_by_id(
                session_factory,
                run_id,
                llm_provider=orchestrator.llm,
            )
        except LookupError as exc:
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail={"code": "INCIDENT_NOT_FOUND", "message": str(exc)},
            ) from exc
        return EvalRunDetailOut(
            **_serialize_run_summary(run).model_dump(),
            case_results=[_serialize_case(c) for c in run.case_results],
        )

    return EvalRunDetailOut(**_serialize_run_summary(run).model_dump(), case_results=[])


@eval_router.get("/runs", response_model=list[EvalRunSummaryOut])
async def list_eval_runs(
    request: Request,
    limit: int = Query(default=20, ge=1, le=100),
    actor: Actor = Depends(require_authenticated),
) -> list[EvalRunSummaryOut]:
    actor_team = _require_actor_team(actor)
    session_factory = request.app.state.session_factory
    async with session_factory() as session:
        rows = (
            await session.execute(
                select(EvalRun)
                .where(EvalRun.team_id == actor_team)
                .order_by(desc(EvalRun.created_at), desc(EvalRun.id))
                .limit(limit)
            )
        ).scalars().all()
        return [_serialize_run_summary(r) for r in rows]


_EVAL_RUN_SORT_COLUMNS = {
    "created_at": EvalRun.created_at,
    "completed_at": EvalRun.completed_at,
    "name": EvalRun.name,
}

_EVAL_CASE_SORT_COLUMNS = {
    "created_at": EvalCaseResult.created_at,
    "overall_score": EvalCaseResult.overall_score,
    "rule_score": EvalCaseResult.rule_score,
    "judge_score": EvalCaseResult.judge_score,
}


@eval_router.get("/runs/paged", response_model=PaginatedResponse[EvalRunSummaryOut])
async def list_eval_runs_paged(
    request: Request,
    page: int = Query(default=1, ge=1),
    page_size: int = Query(default=10, ge=1, le=100),
    status_filter: str | None = Query(default=None, alias="status"),
    execution_track: str | None = Query(default=None),
    gate_status: str | None = Query(default=None),
    q: str | None = Query(default=None, max_length=128),
    sort_by: Literal["created_at", "completed_at", "name"] = Query(default="created_at"),
    sort_order: Literal["asc", "desc"] = Query(default="desc"),
    actor: Actor = Depends(require_authenticated),
) -> PaginatedResponse[EvalRunSummaryOut]:
    actor_team = _require_actor_team(actor)
    stmt = select(EvalRun).where(EvalRun.team_id == actor_team)
    if status_filter and status_filter.strip():
        stmt = stmt.where(EvalRun.status == status_filter.strip())
    if execution_track and execution_track.strip():
        stmt = stmt.where(EvalRun.execution_track == execution_track.strip())
    if gate_status and gate_status.strip():
        stmt = stmt.where(EvalRun.gate_status == gate_status.strip())
    if q and q.strip():
        pattern = f"%{q.strip()}%"
        stmt = stmt.where(
            or_(
                EvalRun.name.ilike(pattern),
                EvalRun.prompt_version.ilike(pattern),
                EvalRun.model_tag.ilike(pattern),
            )
        )

    sort_col = _EVAL_RUN_SORT_COLUMNS[sort_by]
    if sort_order == "asc":
        stmt = stmt.order_by(sort_col.asc(), EvalRun.id.asc())
    else:
        stmt = stmt.order_by(sort_col.desc(), EvalRun.id.desc())

    async with request.app.state.session_factory() as session:
        rows, total, total_pages = await paginate_query(
            session, stmt, page=page, page_size=page_size
        )
    return PaginatedResponse(
        items=[_serialize_run_summary(r) for r in rows],
        total=total,
        page=page,
        page_size=page_size,
        total_pages=total_pages,
    )


@eval_router.get("/runs/{run_id}/cases", response_model=PaginatedResponse[EvalCaseResultOut])
async def list_eval_run_cases_paged(
    run_id: UUID,
    request: Request,
    page: int = Query(default=1, ge=1),
    page_size: int = Query(default=20, ge=1, le=100),
    failure_category: str | None = Query(default=None),
    gate_status: str | None = Query(default=None),
    sort_by: Literal["created_at", "overall_score", "rule_score", "judge_score"] = Query(
        default="created_at"
    ),
    sort_order: Literal["asc", "desc"] = Query(default="asc"),
    actor: Actor = Depends(require_authenticated),
) -> PaginatedResponse[EvalCaseResultOut]:
    actor_team = _require_actor_team(actor)
    async with request.app.state.session_factory() as session:
        exists = (
            await session.execute(
                select(EvalRun.id).where(EvalRun.id == run_id, EvalRun.team_id == actor_team)
            )
        ).scalar_one_or_none()
        if exists is None:
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail={"code": "EVAL_RUN_NOT_FOUND", "message": f"EvalRun {run_id} not found"},
            )

        stmt = select(EvalCaseResult).where(EvalCaseResult.run_id == run_id)
        if failure_category and failure_category.strip():
            stmt = stmt.where(EvalCaseResult.failure_category == failure_category.strip())
        if gate_status and gate_status.strip():
            stmt = stmt.where(EvalCaseResult.gate_status == gate_status.strip())

        sort_col = _EVAL_CASE_SORT_COLUMNS[sort_by]
        if sort_order == "asc":
            stmt = stmt.order_by(sort_col.asc(), EvalCaseResult.id.asc())
        else:
            stmt = stmt.order_by(sort_col.desc(), EvalCaseResult.id.desc())

        rows, total, total_pages = await paginate_query(
            session, stmt, page=page, page_size=page_size
        )
    return PaginatedResponse(
        items=[_serialize_case(r) for r in rows],
        total=total,
        page=page,
        page_size=page_size,
        total_pages=total_pages,
    )


@eval_router.get("/runs/{run_id}/export")
async def export_eval_run(
    run_id: UUID,
    request: Request,
    export_format: Literal["json", "markdown"] = Query(default="json", alias="format"),
    actor: Actor = Depends(require_authenticated),
):
    actor_team = _require_actor_team(actor)
    async with request.app.state.session_factory() as session:
        run = (
            await session.execute(
                select(EvalRun)
                .where(EvalRun.id == run_id, EvalRun.team_id == actor_team)
                .options(selectinload(EvalRun.case_results))
            )
        ).scalar_one_or_none()
        if run is None:
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail={"code": "EVAL_RUN_NOT_FOUND", "message": f"EvalRun {run_id} not found"},
            )
        detail = EvalRunDetailOut(
            **_serialize_run_summary(run).model_dump(),
            case_results=[_serialize_case(c) for c in run.case_results],
        )
    if export_format == "markdown":
        hs = detail.harness_summary or {}
        sm = detail.summary_metrics or {}
        lines = [
            f"# EvalRun Report: {detail.name}",
            "",
            f"- **ID**: `{detail.id}`",
            f"- **Team**: `{detail.team_id}`",
            f"- **Provenance**: `{hs.get('provenance_kind') or detail.execution_mode}`",
            f"- **Model / Provider**: `{detail.model_tag}` / `{detail.provider}`",
            f"- **Track**: `{detail.execution_track}`",
            f"- **Task Contract**: `{hs.get('task_contract') or 'UNKNOWN'}`",
            f"- **Dataset**: `{detail.dataset_version or 'UNKNOWN'}` (`{detail.dataset_hash or 'UNKNOWN'}`)",
            f"- **Versions**: scorer=`{detail.scorer_version}`, taxonomy=`{detail.taxonomy_version}`, gate=`{detail.gate_config_version}`",
            f"- **Status / Gate Status**: `{detail.status}` / `{detail.gate_status}`",
            f"- **Cases**: `{len(detail.case_results)}`",
            f"- **Pass Rate / Gate Pass**: `{sm.get('pass_rate')}` ({sm.get('pass_count', 0)}/{sm.get('total_cases', len(detail.case_results))})",
            f"- **Avg Rule / Judge / Overall**: `{sm.get('avg_rule_score')}` / `{sm.get('avg_judge_score')}` / `{sm.get('avg_overall_score')}`",
            "",
            "| Case ID | Trial | Rule | Judge | Judge Status | Overall | Gate | Category |",
            "| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :--- |",
        ]
        for c in detail.case_results:
            js = f"{c.judge_score:.2f}" if c.judge_score is not None else c.judge_status
            lines.append(
                f"| `{c.case_id or str(c.incident_id)[:8]}` | `trial-{c.attempt_number:02d}` | "
                f"{c.rule_score:.2f} | {js} | `{c.judge_status}` | {c.overall_score:.2f} | "
                f"`{c.gate_status}` | `{c.failure_category}` |"
            )
        lines.append("")
        return PlainTextResponse("\n".join(lines), media_type="text/markdown")
    return detail


@eval_router.get("/runs/{run_id}", response_model=EvalRunDetailOut)
async def get_eval_run_detail(
    run_id: UUID,
    request: Request,
    actor: Actor = Depends(require_authenticated),
) -> EvalRunDetailOut:
    actor_team = _require_actor_team(actor)
    session_factory = request.app.state.session_factory
    async with session_factory() as session:
        run = (
            await session.execute(
                select(EvalRun)
                .where(EvalRun.id == run_id, EvalRun.team_id == actor_team)
                .options(selectinload(EvalRun.case_results))
            )
        ).scalar_one_or_none()
        if run is None:
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail={"code": "EVAL_RUN_NOT_FOUND", "message": f"EvalRun {run_id} not found"},
            )
        return EvalRunDetailOut(
            **_serialize_run_summary(run).model_dump(),
            case_results=[_serialize_case(c) for c in run.case_results],
        )


@eval_router.get("/compare", response_model=EvalCompareOut)
async def compare_eval_runs(
    request: Request,
    base_run_id: UUID = Query(...),
    target_run_id: UUID = Query(...),
    actor: Actor = Depends(require_authenticated),
) -> EvalCompareOut:
    actor_team = _require_actor_team(actor)
    session_factory = request.app.state.session_factory
    async with session_factory() as session:
        base_run = (
            await session.execute(
                select(EvalRun)
                .where(EvalRun.id == base_run_id, EvalRun.team_id == actor_team)
                .options(selectinload(EvalRun.case_results))
            )
        ).scalar_one_or_none()
        target_run = (
            await session.execute(
                select(EvalRun)
                .where(EvalRun.id == target_run_id, EvalRun.team_id == actor_team)
                .options(selectinload(EvalRun.case_results))
            )
        ).scalar_one_or_none()

    if base_run is None or target_run is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail={"code": "EVAL_RUN_NOT_FOUND", "message": "Base or target EvalRun not found"},
        )
    if base_run.status != "COMPLETED" or target_run.status != "COMPLETED":
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail={
                "code": "EVAL_RUN_NOT_COMPLETED",
                "message": "Both base and target EvalRuns must be COMPLETED before comparison.",
            },
        )

    # E5 paired comparison strictly by stable case_id whenever either run uses Harness metadata
    is_legacy_pair = (
        base_run.dataset_version is None
        and target_run.dataset_version is None
        and (base_run.execution_track or "UNKNOWN") == "UNKNOWN"
        and (target_run.execution_track or "UNKNOWN") == "UNKNOWN"
        and all(not c.case_id for c in base_run.case_results)
        and all(not c.case_id for c in target_run.case_results)
    )
    if not is_legacy_pair:
        from app.eval.harness.regression import IncomparableRunsError, compare_eval_runs_paired

        try:
            paired = compare_eval_runs_paired(base_run, target_run)
        except IncomparableRunsError as exc:
            raise HTTPException(
                status_code=status.HTTP_409_CONFLICT,
                detail={"code": exc.code, "message": exc.message},
            ) from exc

        reg_items = [
            EvalCaseRegressionItem(
                incident_id=UUID(item["target_incident_id"]),
                base_score=item["base_score"],
                target_score=item["target_score"],
                delta=item["delta"],
                base_category=item["base_category"],
                target_category=item["target_category"],
            )
            for item in paired["regressions"]
        ]
        imp_items = [
            EvalCaseRegressionItem(
                incident_id=UUID(item["target_incident_id"]),
                base_score=item["base_score"],
                target_score=item["target_score"],
                delta=item["delta"],
                base_category=item["base_category"],
                target_category=item["target_category"],
            )
            for item in paired["improvements"]
        ]
        b_cost = paired["base_metrics"].get("estimated_cost_usd") or 0.0
        t_cost = paired["target_metrics"].get("estimated_cost_usd") or 0.0
        b_lat = paired["base_metrics"].get("p50_duration_ms") or 0.0
        t_lat = paired["target_metrics"].get("p50_duration_ms") or 0.0
        return EvalCompareOut(
            base_run_id=base_run.id,
            target_run_id=target_run.id,
            base_prompt_version=base_run.prompt_version,
            target_prompt_version=target_run.prompt_version,
            pairing_mode="case_id",
            common_case_count=paired["common_case_count"],
            quality_delta=paired["quality_delta"],
            cost_delta=round(t_cost - b_cost, 6),
            latency_delta_ms=round(t_lat - b_lat, 2),
            regressions=reg_items,
            improvements=imp_items,
            paired_report=paired,
        )

    base_map = {c.incident_id: c for c in base_run.case_results}
    target_map = {c.incident_id: c for c in target_run.case_results}
    common_ids = [iid for iid in base_map if iid in target_map]

    regressions: list[EvalCaseRegressionItem] = []
    improvements: list[EvalCaseRegressionItem] = []
    if common_ids:
        base_avg_q = sum(base_map[i].overall_score for i in common_ids) / len(common_ids)
        target_avg_q = sum(target_map[i].overall_score for i in common_ids) / len(common_ids)
        base_avg_cost = sum(
            float((base_map[i].qcp_metrics or {}).get("estimated_cost_usd", 0.0)) for i in common_ids
        ) / len(common_ids)
        target_avg_cost = sum(
            float((target_map[i].qcp_metrics or {}).get("estimated_cost_usd", 0.0)) for i in common_ids
        ) / len(common_ids)
        base_avg_lat = sum(
            float((base_map[i].qcp_metrics or {}).get("duration_ms", 0.0)) for i in common_ids
        ) / len(common_ids)
        target_avg_lat = sum(
            float((target_map[i].qcp_metrics or {}).get("duration_ms", 0.0)) for i in common_ids
        ) / len(common_ids)

        for iid in common_ids:
            b = base_map[iid]
            t = target_map[iid]
            delta = round(t.overall_score - b.overall_score, 2)
            item = EvalCaseRegressionItem(
                incident_id=iid,
                base_score=b.overall_score,
                target_score=t.overall_score,
                delta=delta,
                base_category=b.failure_category,
                target_category=t.failure_category,
            )
            if delta < 0:
                regressions.append(item)
            elif delta > 0:
                improvements.append(item)

        quality_delta = round(target_avg_q - base_avg_q, 2)
        cost_delta = round(target_avg_cost - base_avg_cost, 6)
        latency_delta_ms = round(target_avg_lat - base_avg_lat, 2)
    else:
        quality_delta = 0.0
        cost_delta = 0.0
        latency_delta_ms = 0.0

    return EvalCompareOut(
        base_run_id=base_run.id,
        target_run_id=target_run.id,
        base_prompt_version=base_run.prompt_version,
        target_prompt_version=target_run.prompt_version,
        pairing_mode="legacy_incident_id_compat",
        common_case_count=len(common_ids),
        quality_delta=quality_delta,
        cost_delta=cost_delta,
        latency_delta_ms=latency_delta_ms,
        regressions=regressions,
        improvements=improvements,
        paired_report={"pairing_mode": "legacy_incident_id_compat", "note": "Pre-Stage-2.3 legacy runs without case_id."},
    )
