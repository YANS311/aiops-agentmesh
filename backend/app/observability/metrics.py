from prometheus_client import CONTENT_TYPE_LATEST, Counter, Gauge, Histogram, generate_latest
from sqlalchemy import func, select, text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.db.models import AgentTask, Incident, OutboxEvent, RemediationApproval

KNOWN_INCIDENT_STATUSES = (
    "OPEN",
    "TRIAGING",
    "DIAGNOSING",
    "NEEDS_HUMAN_REVIEW",
    "PENDING_APPROVAL",
    "EXECUTING_REMEDIATION",
    "RESOLVED",
    "REJECTED",
    "EXPIRED",
    "FAILED",
)

INCIDENTS_BY_STATUS = Gauge(
    "aiops_incidents_total",
    "Current number of AIOps incidents grouped by lifecycle status",
    ["status"],
)

TASK_DURATION_SECONDS = Histogram(
    "aiops_task_duration_seconds",
    "Duration of individual agent task executions in seconds",
    ["agent_role", "status"],
    buckets=(0.01, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0, 30.0),
)

FAIL_CLOSED_BLOCKS_TOTAL = Counter(
    "aiops_fail_closed_blocks_total",
    "Total number of Fail-Closed security/policy/RBAC interceptions",
    ["reason"],
)

REMEDIATION_OUTCOMES_TOTAL = Counter(
    "aiops_remediation_outcomes_total",
    "Total number of remediation executions grouped by execution_outcome (SIMULATED|VERIFIED|UNKNOWN|FAILED)",
    ["outcome"],
)
for _outcome in ("SIMULATED", "VERIFIED", "UNKNOWN", "FAILED"):
    REMEDIATION_OUTCOMES_TOTAL.labels(outcome=_outcome)

OUTBOX_PENDING_GAUGE = Gauge(
    "aiops_outbox_pending_events",
    "Current backlog of PENDING transactional outbox events awaiting Redis Streams relay",
)

DEAD_LETTER_TASKS_GAUGE = Gauge(
    "aiops_dead_letter_tasks_total",
    "Current number of dead-lettered agent tasks that exhausted max_attempts",
)

DLQ_EVENTS_TOTAL = Counter(
    "aiops_dlq_events_total",
    "Total number of poison-pill messages routed to DEAD_LETTER queue by source (outbox|task)",
    ["source"],
)
for _dlq_src in ("outbox", "task"):
    DLQ_EVENTS_TOTAL.labels(source=_dlq_src)

EVAL_RUNS_TOTAL = Counter(
    "aiops_eval_runs_total",
    "Total number of AgentEval batch runs grouped by completion status (completed|failed)",
    ["status"],
)
for _eval_status in ("completed", "failed"):
    EVAL_RUNS_TOTAL.labels(status=_eval_status)

EVAL_OVERALL_SCORE = Gauge(
    "aiops_eval_overall_score",
    "Latest average overall score (0-100) of completed AgentEval runs",
)

PG_WAITING_LOCKS_GAUGE = Gauge(
    "aiops_pg_waiting_locks",
    "Current number of ungranted waiting locks observed in PostgreSQL pg_locks",
)

LLM_REQUESTS_TOTAL = Counter(
    "aiops_llm_requests_total",
    "Total number of LLM API requests grouped by model, stage, and low-cardinality outcome",
    ["model", "stage", "outcome"],
)

LLM_REQUEST_DURATION_SECONDS = Histogram(
    "aiops_llm_request_duration_seconds",
    "Latency of individual LLM API requests in seconds",
    ["model", "stage"],
    buckets=(0.1, 0.25, 0.5, 1.0, 2.0, 5.0, 10.0, 20.0, 45.0),
)

LLM_TOKENS_TOTAL = Counter(
    "aiops_llm_tokens_total",
    "Total LLM tokens consumed grouped by model and token_type (prompt|completion)",
    ["model", "token_type"],
)

LLM_RETRIES_TOTAL = Counter(
    "aiops_llm_retries_total",
    "Total bounded transient LLM retry attempts grouped by model, stage, and error_class",
    ["model", "stage", "error_class"],
)

TOOL_CALLS_TOTAL = Counter(
    "aiops_tool_calls_total",
    "Total agent tool invocations grouped by tool_name and outcome (ok|unavailable|error)",
    ["tool_name", "outcome"],
)

TOOL_CALL_DURATION_SECONDS = Histogram(
    "aiops_tool_call_duration_seconds",
    "Duration of agent tool invocations in seconds",
    ["tool_name"],
    buckets=(0.01, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 15.0),
)

KNOWN_APPROVAL_STATUSES = ("PENDING", "APPROVED", "REJECTED", "EXPIRED")

APPROVALS_BY_STATUS = Gauge(
    "aiops_approvals_total",
    "Current number of remediation approvals grouped by status",
    ["status"],
)


async def refresh_db_gauges(session_factory: async_sessionmaker[AsyncSession]) -> None:
    """Refresh live PG16 gauges before rendering Prometheus /metrics."""
    async with session_factory() as session:
        status_rows = (
            await session.execute(
                select(Incident.status, func.count(Incident.id)).group_by(Incident.status)
            )
        ).all()
        counts = {row[0]: int(row[1]) for row in status_rows}
        for st in KNOWN_INCIDENT_STATUSES:
            INCIDENTS_BY_STATUS.labels(status=st).set(counts.get(st, 0))

        outbox_pending = int(
            (
                await session.execute(
                    select(func.count(OutboxEvent.id)).where(OutboxEvent.status == "PENDING")
                )
            ).scalar_one()
        )
        OUTBOX_PENDING_GAUGE.set(outbox_pending)

        dead_letters = int(
            (
                await session.execute(
                    select(func.count(AgentTask.id)).where(
                        (AgentTask.status == "DEAD_LETTER")
                        | (
                            (AgentTask.status == "FAILED")
                            & (AgentTask.attempt_count >= AgentTask.max_attempts)
                        )
                    )
                )
            ).scalar_one()
        )
        DEAD_LETTER_TASKS_GAUGE.set(dead_letters)

        waiting_locks = int(
            (
                await session.execute(
                    text(
                        """
                        SELECT count(*)::int
                        FROM pg_locks l
                        JOIN pg_stat_activity a ON a.pid = l.pid
                        WHERE NOT l.granted
                          AND a.datname = current_database()
                        """
                    )
                )
            ).scalar_one()
        )
        PG_WAITING_LOCKS_GAUGE.set(waiting_locks)

        approval_rows = (
            await session.execute(
                select(RemediationApproval.status, func.count(RemediationApproval.id)).group_by(
                    RemediationApproval.status
                )
            )
        ).all()
        app_counts = {row[0]: int(row[1]) for row in approval_rows}
        for app_st in KNOWN_APPROVAL_STATUSES:
            APPROVALS_BY_STATUS.labels(status=app_st).set(app_counts.get(app_st, 0))


def render_prometheus_metrics() -> tuple[bytes, str]:
    return generate_latest(), CONTENT_TYPE_LATEST
