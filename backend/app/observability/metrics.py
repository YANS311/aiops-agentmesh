from prometheus_client import CONTENT_TYPE_LATEST, Counter, Gauge, Histogram, generate_latest
from sqlalchemy import func, select, text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.db.models import AgentTask, Incident, OutboxEvent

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


def render_prometheus_metrics() -> tuple[bytes, str]:
    return generate_latest(), CONTENT_TYPE_LATEST
