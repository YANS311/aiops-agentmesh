import asyncio
from collections.abc import Awaitable
from dataclasses import dataclass
from datetime import datetime, timezone
from enum import StrEnum
import inspect
import logging
import time
from typing import Any, Callable
from uuid import uuid4

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from app.a2a.client import A2AClient, A2AClientError
from app.a2a.models import A2ATaskRequest
from app.agents.semantics import (
    EvidenceSource,
    ExecutionOutcome,
    ExecutionStatus,
    RunningMode,
    VerificationResult,
)
from app.db.models import Incident, RemediationApproval
from app.observability.clients import LokiClient, TempoClient
from app.observability.metrics import FAIL_CLOSED_BLOCKS_TOTAL

logger = logging.getLogger(__name__)
DEFAULT_LIVE_REMEDIATION_APP_NAME = "target_order_svc"


class ToolPermission(StrEnum):
    READ_ONLY = "READ_ONLY"
    HIGH_RISK_WRITE = "HIGH_RISK_WRITE"


class PolicyViolationError(PermissionError):
    """Raised when an agent attempts a tool call outside its authorized role/policy."""


class ApprovalRequiredError(PermissionError):
    """Raised Fail-Closed when a high-risk write tool is invoked without APPROVED record."""


@dataclass(frozen=True)
class ToolSpec:
    name: str
    permission: ToolPermission
    description: str
    handler: Callable[[dict[str, Any]], dict[str, Any]]
    live_handler: Callable[[dict[str, Any]], Awaitable[dict[str, Any]]] | None = None


def _query_service_error_logs(ctx: dict[str, Any]) -> dict[str, Any]:
    service = ctx.get("service_name", "payment-core")
    return {
        "evidence_source": EvidenceSource.MOCK.value,
        "source": "loki-mock",
        "service": service,
        "error_count_5m": 418,
        "top_signature": "asyncpg.exceptions.TooManyConnectionsError / QueuePool limit of size 20 overflow 10 reached",
        "sample_trace_ids": ["tr-98f1a2", "tr-98f1b7"],
    }


def _inspect_pg_stat_activity(ctx: dict[str, Any]) -> dict[str, Any]:
    pids = [31042, 31088, 31109]
    return {
        "evidence_source": EvidenceSource.MOCK.value,
        "source": "pg16-mock",
        "database_instance": "mock-pg16:5432",
        "database_name": "aiops_mesh",
        "total_connections": 200,
        "max_connections": 200,
        "idle_in_transaction_count": 14,
        "oldest_idle_tx_seconds": 384,
        "suspect_pids": pids,
        "candidate_targets": [
            {
                "instance_id": "mock-pg16:5432",
                "database_name": "aiops_mesh",
                "pid": pid,
                "backend_start": "2026-12-07T00:00:00+00:00",
                "application_name": str(
                    ctx.get("live_remediation_allowed_app_name") or DEFAULT_LIVE_REMEDIATION_APP_NAME
                ),
                "usename": "target_order_user",
            }
            for pid in pids
        ],
    }


def _query_slow_sql_logs(ctx: dict[str, Any]) -> dict[str, Any]:
    return {
        "evidence_source": EvidenceSource.MOCK.value,
        "source": "pg-stat-statements-mock",
        "service": ctx.get("service_name", "order-ledger"),
        "blocked_queries": 63,
        "p99_latency_ms": 14200,
        "top_signature": "UPDATE orders_ledger SET settled = true WHERE batch_date < now() - interval '1 day'",
    }


def _inspect_pg_locks(ctx: dict[str, Any]) -> dict[str, Any]:
    pids = [41892, 41907]
    return {
        "evidence_source": EvidenceSource.MOCK.value,
        "source": "pg_locks-mock",
        "database_instance": "mock-pg16:5432",
        "database_name": "aiops_mesh",
        "blocking_pids": pids,
        "wait_event_type": "Lock",
        "lock_mode": "ExclusiveLock",
        "blocked_relation": "orders_ledger",
        "candidate_targets": [
            {
                "instance_id": "mock-pg16:5432",
                "database_name": "aiops_mesh",
                "pid": pid,
                "backend_start": "2026-12-07T00:00:00+00:00",
                "application_name": str(
                    ctx.get("live_remediation_allowed_app_name") or DEFAULT_LIVE_REMEDIATION_APP_NAME
                ),
                "usename": "target_order_user",
            }
            for pid in pids
        ],
    }


def _query_gateway_latency_logs(ctx: dict[str, Any]) -> dict[str, Any]:
    return {
        "evidence_source": EvidenceSource.MOCK.value,
        "source": "envoy-access-logs-mock",
        "service": ctx.get("service_name", "catalog-gateway"),
        "http_504_count_1m": 219,
        "upstream_timeout_rate": 0.34,
        "hot_endpoint": "/api/catalog/flash-sale/items",
    }


def _inspect_redis_hotkeys(ctx: dict[str, Any]) -> dict[str, Any]:
    return {
        "evidence_source": EvidenceSource.MOCK.value,
        "source": "redis7-mock",
        "expired_hotkey": "catalog:flash_sale:top100",
        "miss_rate": 0.91,
        "db_qps_amplification": "18.4x",
    }


# ---------------------------------------------------------------------------
# Live Read-Only Probes (TOOL_EXECUTION_MODE=live): real PG16 + Redis 7 stats
# ---------------------------------------------------------------------------


PG_OPERATION_SPECS: dict[str, dict[str, str]] = {
    "cancel_blocking_backend_pid": {
        "eligibility_rule": "blocking_only",
        "pg_admin_function": "pg_cancel_backend",
    },
    "terminate_idle_in_tx_and_recycle_pool": {
        "eligibility_rule": "idle_in_tx_only",
        "pg_admin_function": "pg_terminate_backend",
    },
}


def get_pg_operation_spec(operation: str | None) -> dict[str, str]:
    """Single source of truth for PG write-operation eligibility & admin function."""
    if not operation or operation not in PG_OPERATION_SPECS:
        raise ValueError(
            f"Unsupported or missing PG remediation operation {operation!r}; "
            f"expected one of {sorted(PG_OPERATION_SPECS)}."
        )
    return PG_OPERATION_SPECS[operation]


async def _collect_pg_lock_relation_for_pid(
    session: AsyncSession,
    blocker_pid: int,
    datid: int,
) -> tuple[list[dict[str, Any]], list[str]]:
    """Collect stable waiter identities and lock object identifiers for a current-DB blocker PID."""
    waiter_rows = (
        await session.execute(
            text(
                """
                SELECT
                    w.pid AS pid,
                    w.backend_start AS backend_start,
                    w.xact_start AS xact_start
                FROM pg_stat_activity w
                WHERE w.datname = current_database()
                  AND w.datid = :datid
                  AND w.wait_event_type = 'Lock'
                  AND :bpid = ANY(pg_blocking_pids(w.pid))
                ORDER BY w.pid ASC
                LIMIT 20
                """
            ),
            {"datid": datid, "bpid": blocker_pid},
        )
    ).all()

    waiters = [
        {
            "pid": int(w.pid),
            "backend_start": w.backend_start.isoformat() if w.backend_start else "",
            "xact_start": w.xact_start.isoformat() if w.xact_start else "",
        }
        for w in waiter_rows
    ]
    waiter_pids = [w["pid"] for w in waiters]
    if not waiter_pids:
        return [], []

    rel_rows = (
        await session.execute(
            text(
                """
                SELECT DISTINCT
                    COALESCE(
                        lh.relation::regclass::text,
                        lw.locktype || ':' || COALESCE(lw.relation::text, lw.objid::text, 'lock')
                    ) AS lock_obj
                FROM pg_locks lw
                LEFT JOIN pg_locks lh
                  ON lh.pid = :bpid
                 AND lh.granted
                 AND lh.relation IS NOT NULL
                 AND lh.relation = lw.relation
                WHERE lw.pid = ANY(:wpids)
                  AND (NOT lw.granted OR lh.relation IS NOT NULL)
                  AND (lh.relation IS NOT NULL OR lw.relation IS NOT NULL OR NOT lw.granted)
                ORDER BY lock_obj ASC
                LIMIT 20
                """
            ),
            {"bpid": blocker_pid, "wpids": waiter_pids},
        )
    ).scalars().all()
    lock_objects = sorted({str(obj) for obj in rel_rows if obj})
    return waiters, lock_objects


async def _collect_live_pg_remediation_targets(
    session: AsyncSession,
    allowed_app: str,
    *,
    operation: str | None = None,
) -> tuple[str, str, list[dict[str, Any]]]:
    """Read-only collector for trusted PG16 candidate remediation target identities,
    strictly scoped by `operation` (`blocking_only` vs `idle_in_tx_only`) and binding
    transaction (`xact_start`) + lock-relation (`blocked_waiters`, `lock_objects`).
    """
    op_spec = get_pg_operation_spec(operation)
    eligibility_rule = op_spec["eligibility_rule"]

    meta = (
        await session.execute(
            text(
                """
                SELECT
                    current_database() AS db_name,
                    COALESCE(host(inet_server_addr()), 'local') || ':' ||
                        COALESCE(inet_server_port()::text, current_setting('port')) AS instance_id
                """
            )
        )
    ).one()
    db_name = str(meta.db_name)
    instance_id = str(meta.instance_id)

    if eligibility_rule == "blocking_only":
        eligibility_clause = """
                  AND EXISTS (
                      SELECT 1 FROM pg_stat_activity w
                      WHERE w.datname = current_database()
                        AND w.datid = a.datid
                        AND w.wait_event_type = 'Lock'
                        AND a.pid = ANY(pg_blocking_pids(w.pid))
                  )
        """
    else:
        eligibility_clause = """
                  AND a.state = 'idle in transaction'
        """

    rows = (
        await session.execute(
            text(
                f"""
                SELECT
                    a.pid AS pid,
                    a.datid AS datid,
                    COALESCE(a.datname, '') AS datname,
                    a.backend_start AS backend_start,
                    a.xact_start AS xact_start,
                    COALESCE(a.application_name, '') AS application_name,
                    COALESCE(a.usename, '') AS usename
                FROM pg_stat_activity a
                LEFT JOIN pg_roles r ON r.rolname = a.usename
                WHERE a.datname = current_database()
                  AND a.application_name = :app_name
                  AND a.pid <> pg_backend_pid()
                  AND COALESCE(r.rolsuper, true) = false
                  {eligibility_clause}
                ORDER BY a.pid ASC
                LIMIT 20
                """
            ),
            {"app_name": allowed_app},
        )
    ).all()

    targets: list[dict[str, Any]] = []
    for r in rows:
        datid_val = int(r.datid) if r.datid is not None else 0
        target: dict[str, Any] = {
            "instance_id": instance_id,
            "datid": datid_val,
            "database_name": str(r.datname),
            "pid": int(r.pid),
            "backend_start": r.backend_start.isoformat() if r.backend_start else "",
            "xact_start": r.xact_start.isoformat() if r.xact_start else "",
            "application_name": str(r.application_name),
            "usename": str(r.usename),
            "allowed_operation": operation,
            "eligibility_rule": eligibility_rule,
        }
        if eligibility_rule == "blocking_only" and datid_val > 0:
            waiters, lock_objs = await _collect_pg_lock_relation_for_pid(
                session, int(r.pid), datid_val
            )
            target["blocked_waiters"] = waiters
            target["lock_objects"] = lock_objs
        targets.append(target)
    return instance_id, db_name, targets


async def _live_inspect_pg_stat_activity(ctx: dict[str, Any]) -> dict[str, Any]:
    session = ctx.get("db_session")
    if session is None:
        return {
            "mode": "live",
            "running_mode": RunningMode.LIVE.value,
            "execution_status": ExecutionStatus.EVIDENCE_UNAVAILABLE.value,
            "verification_result": VerificationResult.UNKNOWN.value,
            "evidence_source": EvidenceSource.LIVE.value,
            "probe_available": False,
            "source": "pg16-live:unconfigured",
            "total_connections": None,
            "active_connections": None,
            "max_connections": None,
            "idle_in_transaction_count": None,
            "oldest_idle_tx_seconds": None,
            "suspect_pids": [],
            "candidate_targets": [],
            "degraded_reason": "No live PG16 session provided; returning empty telemetry without mock fabrication.",
        }

    allowed_app = str(
        ctx.get("live_remediation_allowed_app_name") or DEFAULT_LIVE_REMEDIATION_APP_NAME
    ).strip()
    try:
        max_conn_raw = (await session.execute(text("SHOW max_connections"))).scalar_one()
        row = (
            await session.execute(
                text(
                    """
                    SELECT
                        count(*)::int AS total_connections,
                        count(*) FILTER (WHERE state = 'active')::int AS active_connections,
                        count(*) FILTER (WHERE state = 'idle in transaction')::int AS idle_in_tx,
                        COALESCE(
                            EXTRACT(
                                EPOCH FROM max(now() - state_change)
                                FILTER (WHERE state = 'idle in transaction')
                            ),
                            0
                        )::float AS oldest_idle_tx_seconds
                    FROM pg_stat_activity
                    WHERE datname = current_database()
                    """
                )
            )
        ).one()
        pids = (
            await session.execute(
                text(
                    """
                    SELECT pid
                    FROM pg_stat_activity
                    WHERE datname = current_database()
                      AND state = 'idle in transaction'
                    ORDER BY state_change ASC
                    LIMIT 5
                    """
                )
            )
        ).scalars().all()
        instance_id, db_name, candidate_targets = await _collect_live_pg_remediation_targets(
            session, allowed_app, operation="terminate_idle_in_tx_and_recycle_pool"
        )
    except Exception as exc:
        logger.warning("Live PG16 pg_stat_activity probe failed: %s", exc)
        return {
            "mode": "live",
            "running_mode": RunningMode.LIVE.value,
            "execution_status": ExecutionStatus.FAILED.value,
            "verification_result": VerificationResult.UNKNOWN.value,
            "evidence_source": EvidenceSource.LIVE.value,
            "probe_available": False,
            "source": "pg16-live:error",
            "total_connections": None,
            "active_connections": None,
            "max_connections": None,
            "idle_in_transaction_count": None,
            "oldest_idle_tx_seconds": None,
            "suspect_pids": [],
            "candidate_targets": [],
            "degraded_reason": f"PG16 probe error: {type(exc).__name__}",
        }

    return {
        "mode": "live",
        "running_mode": RunningMode.LIVE.value,
        "execution_status": ExecutionStatus.EXECUTED.value,
        "verification_result": VerificationResult.NOT_APPLICABLE.value,
        "evidence_source": EvidenceSource.LIVE.value,
        "probe_available": True,
        "source": "pg16-live:pg_stat_activity",
        "database_instance": instance_id,
        "database_name": db_name,
        "total_connections": int(row.total_connections),
        "active_connections": int(row.active_connections),
        "max_connections": int(str(max_conn_raw)),
        "idle_in_transaction_count": int(row.idle_in_tx),
        "oldest_idle_tx_seconds": round(float(row.oldest_idle_tx_seconds), 2),
        "suspect_pids": [int(p) for p in pids],
        "candidate_targets": candidate_targets,
    }


async def _live_inspect_pg_locks(ctx: dict[str, Any]) -> dict[str, Any]:
    session = ctx.get("db_session")
    if session is None:
        return {
            "mode": "live",
            "running_mode": RunningMode.LIVE.value,
            "execution_status": ExecutionStatus.EVIDENCE_UNAVAILABLE.value,
            "verification_result": VerificationResult.UNKNOWN.value,
            "evidence_source": EvidenceSource.LIVE.value,
            "probe_available": False,
            "source": "pg16-live:unconfigured",
            "total_locks": None,
            "waiting_locks": None,
            "blocking_pids": [],
            "candidate_targets": [],
            "wait_event_type": "Unknown",
            "lock_mode": None,
            "lock_modes": {},
            "blocked_relation": "pg_locks",
            "degraded_reason": "No live PG16 session provided; returning empty telemetry without mock fabrication.",
        }

    allowed_app = str(
        ctx.get("live_remediation_allowed_app_name") or DEFAULT_LIVE_REMEDIATION_APP_NAME
    ).strip()
    try:
        row = (
            await session.execute(
                text(
                    """
                    SELECT
                        count(*)::int AS total_locks,
                        count(*) FILTER (WHERE NOT l.granted)::int AS waiting_locks
                    FROM pg_locks l
                    JOIN pg_stat_activity a ON a.pid = l.pid
                    WHERE a.datname = current_database()
                    """
                )
            )
        ).one()
        blocking_rows = (
            await session.execute(
                text(
                    """
                    SELECT DISTINCT b.pid AS blocker_pid
                    FROM pg_stat_activity w
                    CROSS JOIN LATERAL unnest(pg_blocking_pids(w.pid)) AS bp(pid)
                    JOIN pg_stat_activity b ON b.pid = bp.pid
                    WHERE w.datname = current_database()
                      AND w.wait_event_type = 'Lock'
                      AND b.datname = current_database()
                      AND b.datid = w.datid
                    LIMIT 10
                    """
                )
            )
        ).scalars().all()
        modes = (
            await session.execute(
                text(
                    """
                    SELECT l.mode, count(*)::int AS cnt
                    FROM pg_locks l
                    JOIN pg_stat_activity a ON a.pid = l.pid
                    WHERE a.datname = current_database()
                    GROUP BY l.mode
                    ORDER BY cnt DESC
                    LIMIT 5
                    """
                )
            )
        ).all()
        instance_id, db_name, candidate_targets = await _collect_live_pg_remediation_targets(
            session, allowed_app, operation="cancel_blocking_backend_pid"
        )
    except Exception as exc:
        logger.warning("Live PG16 pg_locks probe failed: %s", exc)
        return {
            "mode": "live",
            "running_mode": RunningMode.LIVE.value,
            "execution_status": ExecutionStatus.FAILED.value,
            "verification_result": VerificationResult.UNKNOWN.value,
            "evidence_source": EvidenceSource.LIVE.value,
            "probe_available": False,
            "source": "pg16-live:error",
            "total_locks": None,
            "waiting_locks": None,
            "blocking_pids": [],
            "candidate_targets": [],
            "wait_event_type": "Unknown",
            "lock_mode": None,
            "lock_modes": {},
            "blocked_relation": "pg_locks",
            "degraded_reason": f"PG16 probe error: {type(exc).__name__}",
        }

    return {
        "mode": "live",
        "running_mode": RunningMode.LIVE.value,
        "execution_status": ExecutionStatus.EXECUTED.value,
        "verification_result": VerificationResult.NOT_APPLICABLE.value,
        "evidence_source": EvidenceSource.LIVE.value,
        "probe_available": True,
        "source": "pg16-live:pg_locks",
        "database_instance": instance_id,
        "database_name": db_name,
        "total_locks": int(row.total_locks),
        "waiting_locks": int(row.waiting_locks),
        "blocking_pids": [int(p) for p in blocking_rows],
        "candidate_targets": candidate_targets,
        "wait_event_type": "Lock" if int(row.waiting_locks) > 0 else "None",
        "lock_mode": modes[0][0] if modes else "AccessShareLock",
        "lock_modes": {str(m): int(c) for m, c in modes},
        "blocked_relation": "pg_locks",
    }


async def _live_inspect_redis_hotkeys(ctx: dict[str, Any]) -> dict[str, Any]:
    redis_client = ctx.get("redis_client")
    if redis_client is None:
        return {
            "mode": "live",
            "running_mode": RunningMode.LIVE.value,
            "execution_status": ExecutionStatus.EVIDENCE_UNAVAILABLE.value,
            "verification_result": VerificationResult.UNKNOWN.value,
            "evidence_source": EvidenceSource.LIVE.value,
            "probe_available": False,
            "source": "redis7-live:unconfigured",
            "used_memory_bytes": None,
            "used_memory_human": None,
            "keyspace_hits": None,
            "keyspace_misses": None,
            "miss_rate": None,
            "instantaneous_ops_per_sec": None,
            "evicted_keys": None,
            "slowlog_count": 0,
            "slowlog_sample": [],
            "degraded_reason": "No live Redis client provided; returning empty telemetry without mock fabrication.",
        }

    try:
        window_start_dt = datetime.now(timezone.utc)
        server_info_1 = await redis_client.info("server")
        mem_info = await redis_client.info("memory")
        stats_info_1 = await redis_client.info("stats")

        alert_payload = ctx.get("alert_payload") or {}
        raw_win = ctx.get(
            "redis_sample_window_seconds",
            alert_payload.get("redis_sample_window_seconds", 0.2),
        )
        sample_window_seconds = max(0.0, min(5.0, float(raw_win)))
        if sample_window_seconds > 0:
            await asyncio.sleep(sample_window_seconds)

        server_info_2 = await redis_client.info("server")
        stats_info_2 = await redis_client.info("stats")
        window_end_dt = datetime.now(timezone.utc)
        slowlog = await redis_client.slowlog_get(5)
    except Exception as exc:
        logger.warning("Live Redis7 probe failed: %s", exc)
        return {
            "mode": "live",
            "running_mode": RunningMode.LIVE.value,
            "execution_status": ExecutionStatus.FAILED.value,
            "verification_result": VerificationResult.UNKNOWN.value,
            "evidence_source": EvidenceSource.LIVE.value,
            "probe_available": False,
            "source": "redis7-live:error",
            "redis_instance_id": None,
            "window_start": None,
            "window_end": None,
            "window_duration_seconds": None,
            "window_valid": False,
            "counter_reset_detected": False,
            "window_hits_delta": None,
            "window_misses_delta": None,
            "window_total_ops": None,
            "window_miss_rate": None,
            "used_memory_bytes": None,
            "used_memory_human": None,
            "keyspace_hits": None,
            "keyspace_misses": None,
            "miss_rate": None,
            "instantaneous_ops_per_sec": None,
            "evicted_keys": None,
            "slowlog_count": 0,
            "slowlog_sample": [],
            "degraded_reason": f"Redis7 probe error: {type(exc).__name__}",
        }

    run_id_1 = str(server_info_1.get("run_id") or "").strip()
    run_id_2 = str(server_info_2.get("run_id") or "").strip()
    tcp_port_1 = server_info_1.get("tcp_port")
    tcp_port_2 = server_info_2.get("tcp_port")

    instance_id_1 = (
        f"{run_id_1}:{tcp_port_1}"
        if (run_id_1 and tcp_port_1 is not None)
        else (run_id_1 or None)
    )
    instance_id_2 = (
        f"{run_id_2}:{tcp_port_2}"
        if (run_id_2 and tcp_port_2 is not None)
        else (run_id_2 or None)
    )
    both_run_ids_present = bool(run_id_1 and run_id_2)
    endpoint_mismatch = bool(
        (tcp_port_1 is not None and tcp_port_2 is not None and tcp_port_1 != tcp_port_2)
        or (tcp_port_1 is None) != (tcp_port_2 is None)
    )
    instance_identity_verified = bool(
        both_run_ids_present
        and run_id_1 == run_id_2
        and not endpoint_mismatch
        and instance_id_1 is not None
        and instance_id_1 == instance_id_2
    )
    redis_instance_id = instance_id_2 if instance_identity_verified else None

    hits_1 = int(stats_info_1.get("keyspace_hits", 0))
    misses_1 = int(stats_info_1.get("keyspace_misses", 0))
    hits_2 = int(stats_info_2.get("keyspace_hits", 0))
    misses_2 = int(stats_info_2.get("keyspace_misses", 0))
    total_ops = hits_2 + misses_2
    miss_rate = round(misses_2 / total_ops, 4) if total_ops > 0 else 0.0

    counter_reset_detected = bool(
        (both_run_ids_present and run_id_1 != run_id_2)
        or endpoint_mismatch
        or hits_2 < hits_1
        or misses_2 < misses_1
    )

    if counter_reset_detected or not instance_identity_verified:
        window_valid = False
        window_hits_delta: int | None = None
        window_misses_delta: int | None = None
        window_total_ops: int | None = None
        window_miss_rate: float | None = None
    else:
        window_valid = True
        window_hits_delta = hits_2 - hits_1
        window_misses_delta = misses_2 - misses_1
        window_total_ops = window_hits_delta + window_misses_delta
        window_miss_rate = (
            round(window_misses_delta / window_total_ops, 4)
            if window_total_ops > 0
            else None
        )

    return {
        "mode": "live",
        "running_mode": RunningMode.LIVE.value,
        "execution_status": ExecutionStatus.EXECUTED.value,
        "verification_result": VerificationResult.NOT_APPLICABLE.value,
        "evidence_source": EvidenceSource.LIVE.value,
        "probe_available": True,
        "source": "redis7-live:info_and_slowlog",
        "redis_instance_id": redis_instance_id,
        "redis_instance_id_start": instance_id_1,
        "redis_instance_id_end": instance_id_2,
        "instance_identity_verified": instance_identity_verified,
        "window_start": window_start_dt.isoformat(),
        "window_end": window_end_dt.isoformat(),
        "window_duration_seconds": round(
            max(0.0, (window_end_dt - window_start_dt).total_seconds()), 4
        ),
        "window_valid": window_valid,
        "counter_reset_detected": counter_reset_detected,
        "window_hits_delta": window_hits_delta,
        "window_misses_delta": window_misses_delta,
        "window_total_ops": window_total_ops,
        "window_miss_rate": window_miss_rate,
        "used_memory_bytes": int(mem_info.get("used_memory", 0)),
        "used_memory_human": str(mem_info.get("used_memory_human", "0B")),
        "keyspace_hits": hits_2,
        "keyspace_misses": misses_2,
        "miss_rate": miss_rate,
        "instantaneous_ops_per_sec": int(stats_info_2.get("instantaneous_ops_per_sec", 0)),
        "evicted_keys": int(stats_info_2.get("evicted_keys", 0)),
        "slowlog_count": len(slowlog),
        "slowlog_sample": [
            {
                "id": int(item.get("id", 0)),
                "duration_us": int(item.get("duration", 0)),
                "command": str(item.get("command", ""))[:120],
            }
            for item in slowlog
        ],
    }


async def _query_loki_live_entries(
    ctx: dict[str, Any],
    *,
    service: str,
    window_minutes: int = 15,
    limit: int = 20,
) -> dict[str, Any]:
    """Execute real Loki LogQL query in LIVE mode with strict zero-synthetic degradation."""
    loki_client: LokiClient | None = ctx.get("loki_client")
    trace_id: str | None = ctx.get("trace_id")

    if loki_client is None:
        return {
            "mode": "live",
            "evidence_source": EvidenceSource.LIVE.value,
            "log_source": "loki",
            "source": "loki-live:unconfigured",
            "service": service,
            "log_source_available": False,
            "entries": [],
            "degraded_reason": (
                "No live LokiClient configured; returning empty entries "
                "without synthetic log fabrication."
            ),
        }

    err_res = await loki_client.query_error_logs(
        service_name=service,
        window_minutes=window_minutes,
        limit=limit,
    )
    if not err_res.available:
        return {
            "mode": "live",
            "evidence_source": EvidenceSource.LIVE.value,
            "log_source": "loki",
            "source": "loki-live:unreachable",
            "service": service,
            "logql": err_res.query,
            "log_source_available": False,
            "entries": [],
            "degraded_reason": err_res.error or "Loki unreachable or timed out.",
        }

    combined = list(err_res.entries)
    seen_ts = {(e.timestamp_ns, e.raw_line) for e in combined}
    if trace_id:
        trace_res = await loki_client.query_by_trace_id(trace_id, limit=limit)
        if trace_res.available:
            for item in trace_res.entries:
                key = (item.timestamp_ns, item.raw_line)
                if key not in seen_ts:
                    seen_ts.add(key)
                    combined.append(item)

    return {
        "mode": "live",
        "evidence_source": EvidenceSource.LIVE.value,
        "log_source": "loki",
        "source": "loki-live:query_range",
        "service": service,
        "logql": err_res.query,
        "log_source_available": True,
        "error_count": len(combined),
        "entries": [
            {
                "timestamp": e.timestamp_iso,
                "service": e.service_name,
                "level": e.level,
                "message": e.message,
                "trace_id": e.trace_id,
                "span_id": e.span_id,
            }
            for e in combined[:limit]
        ],
    }


async def _live_query_service_error_logs(ctx: dict[str, Any]) -> dict[str, Any]:
    """Live log probe: queries Loki via LokiClient; zero synthetic fabrication on outage."""
    service = str(ctx.get("service_name", "payment-core"))
    pg_live = await _live_inspect_pg_stat_activity(ctx) if ctx.get("db_session") is not None else None
    result = await _query_loki_live_entries(ctx, service=service)
    if pg_live is not None:
        result["live_pg_connections"] = pg_live.get("total_connections")
        result["live_pg_max_connections"] = pg_live.get("max_connections")
    return result


async def _live_query_slow_sql_logs(ctx: dict[str, Any]) -> dict[str, Any]:
    """Live slow-SQL log probe: queries Loki via LokiClient; zero synthetic fabrication on outage."""
    service = str(ctx.get("service_name", "order-ledger"))
    locks_live = await _live_inspect_pg_locks(ctx) if ctx.get("db_session") is not None else None
    result = await _query_loki_live_entries(ctx, service=service)
    if locks_live is not None:
        result["live_waiting_locks"] = locks_live.get("waiting_locks")
        result["live_total_locks"] = locks_live.get("total_locks")
    return result


async def _live_query_gateway_latency_logs(ctx: dict[str, Any]) -> dict[str, Any]:
    """Live gateway/cache log probe: queries Loki strictly over the verified Redis sampling window
    [redis_window_start, redis_window_end] for the exact incident service_name (zero cross-service merge).
    """
    service = str(ctx.get("service_name", "catalog-gateway")).strip()
    loki_client: LokiClient | None = ctx.get("loki_client")
    win_start = ctx.get("redis_window_start")
    win_end = ctx.get("redis_window_end")
    sampling_round_id = ctx.get("redis_sampling_round_id")

    if loki_client is None:
        return {
            "mode": "live",
            "evidence_source": EvidenceSource.LIVE.value,
            "log_source": "loki",
            "source": "loki-live:unconfigured",
            "service": service,
            "log_source_available": False,
            "window_complete": False,
            "truncated": False,
            "query_window_start": win_start,
            "query_window_end": win_end,
            "redis_sampling_round_id": sampling_round_id,
            "entries": [],
            "degraded_reason": (
                "No live LokiClient configured; returning empty entries "
                "without synthetic log fabrication."
            ),
        }

    if not win_start or not win_end:
        return {
            "mode": "live",
            "evidence_source": EvidenceSource.LIVE.value,
            "log_source": "loki",
            "source": "loki-live:missing_redis_window",
            "service": service,
            "log_source_available": False,
            "window_complete": False,
            "truncated": False,
            "query_window_start": None,
            "query_window_end": None,
            "redis_sampling_round_id": sampling_round_id,
            "entries": [],
            "degraded_reason": (
                "Redis sampling window [window_start, window_end] not available before Loki query; "
                "Fail-Closed to prevent misaligned log correlation."
            ),
        }

    bounded_res = await loki_client.query_error_logs_in_window(
        service_name=service,
        start_iso=str(win_start),
        end_iso=str(win_end),
        limit=200,
    )
    if not bounded_res.available:
        return {
            "mode": "live",
            "evidence_source": EvidenceSource.LIVE.value,
            "log_source": "loki",
            "source": "loki-live:unreachable",
            "service": service,
            "logql": bounded_res.query,
            "log_source_available": False,
            "window_complete": False,
            "truncated": False,
            "query_window_start": bounded_res.query_window_start,
            "query_window_end": bounded_res.query_window_end,
            "redis_sampling_round_id": sampling_round_id,
            "entries": [],
            "degraded_reason": bounded_res.error or "Loki unreachable or timed out.",
        }

    return {
        "mode": "live",
        "evidence_source": EvidenceSource.LIVE.value,
        "execution_status": (
            ExecutionStatus.EXECUTED.value
            if bounded_res.window_complete
            else "DEGRADED"
        ),
        "log_source": "loki",
        "source": "loki-live:query_window",
        "service": service,
        "logql": bounded_res.query,
        "log_source_available": True,
        "window_complete": bounded_res.window_complete,
        "truncated": bounded_res.truncated,
        "query_window_start": bounded_res.query_window_start,
        "query_window_end": bounded_res.query_window_end,
        "redis_sampling_round_id": sampling_round_id,
        "error_count": len(bounded_res.entries),
        "entries": [
            {
                "timestamp": e.timestamp_iso,
                "service": e.service_name,
                "level": e.level,
                "message": e.message,
                "trace_id": e.trace_id,
                "span_id": e.span_id,
            }
            for e in bounded_res.entries
        ],
    }


def _query_tempo_bottlenecks(ctx: dict[str, Any]) -> dict[str, Any]:
    service = str(ctx.get("service_name", "payment-core"))
    return {
        "mode": "mock",
        "evidence_source": EvidenceSource.MOCK.value,
        "trace_source": "tempo",
        "source": "tempo-mock:search",
        "service": service,
        "trace_source_available": True,
        "traces_scanned": 3,
        "bottleneck_spans": [
            {
                "trace_id": "mock0000000000000000000000000001",
                "service_name": service,
                "span_name": "worker.task.execute",
                "duration_ms": 1420.5,
                "status": "ERROR",
            }
        ],
    }


async def _live_query_tempo_bottlenecks(ctx: dict[str, Any]) -> dict[str, Any]:
    """Live Tempo trace bottleneck probe; strictly zero synthetic fabrication when unreachable."""
    service = str(ctx.get("service_name", "payment-core"))
    tempo_client: TempoClient | None = ctx.get("tempo_client")
    if tempo_client is None:
        return {
            "mode": "live",
            "evidence_source": EvidenceSource.LIVE.value,
            "trace_source": "tempo",
            "source": "tempo-live:unconfigured",
            "service": service,
            "trace_source_available": False,
            "traces_scanned": 0,
            "bottleneck_spans": [],
            "degraded_reason": (
                "No live TempoClient configured; returning empty bottleneck_spans "
                "without synthetic trace fabrication."
            ),
        }

    search_res = await tempo_client.search_slow_or_error_traces(
        service_name=service,
        min_duration_ms=500,
        limit=5,
    )
    if not search_res.available:
        return {
            "mode": "live",
            "evidence_source": EvidenceSource.LIVE.value,
            "trace_source": "tempo",
            "source": "tempo-live:unreachable",
            "service": service,
            "trace_source_available": False,
            "traces_scanned": 0,
            "bottleneck_spans": [],
            "degraded_reason": search_res.error or "Tempo unreachable or timed out.",
        }

    return {
        "mode": "live",
        "evidence_source": EvidenceSource.LIVE.value,
        "trace_source": "tempo",
        "source": "tempo-live:search",
        "service": service,
        "trace_source_available": True,
        "traces_scanned": search_res.traces_scanned,
        "bottleneck_spans": [b.model_dump() for b in search_res.bottleneck_spans],
    }


def _simulated_write_payload(base: dict[str, Any], ctx: dict[str, Any]) -> dict[str, Any]:
    """Explicitly mark simulated high-risk writes unless real live execution is explicitly enabled."""
    alert_payload = ctx.get("alert_payload") or {}
    if alert_payload.get("_mock_real_exec_mode"):
        return {
            **base,
            "simulated": False,
            "execution_outcome": "PENDING_POST_CHECK",
            "status": "SUCCESS",
        }
    return {
        **base,
        "simulated": True,
        "execution_outcome": ExecutionOutcome.SIMULATED.value,
        "status": "SUCCESS",
        "note": "Simulated remediation execution; no real production infrastructure was mutated.",
    }


def _terminate_idle_in_tx_and_recycle_pool(ctx: dict[str, Any]) -> dict[str, Any]:
    service = ctx.get("service_name", "payment-core")
    return _simulated_write_payload(
        {
            "executed_tool": "terminate_idle_in_tx_and_recycle_pool",
            "terminated_pids": [31042, 31088, 31109],
            "terminated_total": 14,
            "pool_recycled_service": service,
            "post_check_active_connections": 27,
        },
        ctx,
    )


def _cancel_blocking_backend_pid(ctx: dict[str, Any]) -> dict[str, Any]:
    return _simulated_write_payload(
        {
            "executed_tool": "cancel_blocking_backend_pid",
            "cancelled_pids": [41892, 41907],
            "lock_queue_depth_after": 0,
        },
        ctx,
    )


def _enable_singleflight_and_prewarm_hotkey(ctx: dict[str, Any]) -> dict[str, Any]:
    return _simulated_write_payload(
        {
            "executed_tool": "enable_singleflight_and_prewarm_hotkey",
            "singleflight_enabled": True,
            "prewarmed_keys": 100,
            "cache_hit_ratio_after": 0.985,
        },
        ctx,
    )


async def _live_pg_terminate_whitelisted_backends(
    ctx: dict[str, Any],
    *,
    tool_name: str,
    fallback_sync_fn: Callable[[dict[str, Any]], dict[str, Any]],
) -> dict[str, Any]:
    """Controlled real PG16 `pg_terminate_backend(pid)` with strict Fail-Closed target & whitelist guard.

    Requires ENABLE_LIVE_REMEDIATION=true AND non-empty hash-bound `approved_targets` +
    `approved_target_count`. Dynamic target discovery or untrusted `target_pids` fallback is
    strictly forbidden (SEC-01).

    Residual TOCTOU boundary: PostgreSQL `pg_terminate_backend(pid)` accepts only an integer PID,
    so a microsecond-scale TOCTOU window remains between querying `pg_stat_activity` (`pid` +
    `backend_start`) and calling `pg_terminate_backend(pid)` within PostgreSQL.
    """
    if not bool(ctx.get("enable_live_remediation", False)):
        return fallback_sync_fn(ctx)

    session = ctx.get("db_session")
    if session is None:
        raise PolicyViolationError(
            f"Fail-Closed: `{tool_name}` in live remediation mode requires an active PG16 session."
        )

    allowed_app = str(
        ctx.get("live_remediation_allowed_app_name") or DEFAULT_LIVE_REMEDIATION_APP_NAME
    ).strip()

    # 1. SEC-01 Mandatory Approved Target Binding (NO fallback to target_pids/blackboard/auto-discovery)
    approved_targets = ctx.get("approved_targets")
    approved_target_count = ctx.get("approved_target_count")
    if not isinstance(approved_targets, list) or not approved_targets:
        FAIL_CLOSED_BLOCKS_TOTAL.labels(reason="MISSING_APPROVED_TARGETS").inc()
        raise PolicyViolationError(
            f"Fail-Closed: `{tool_name}` requires non-empty hash-bound `approved_targets`; "
            "dynamic target discovery is forbidden."
        )
    if approved_target_count is None or int(approved_target_count) != len(approved_targets):
        FAIL_CLOSED_BLOCKS_TOTAL.labels(reason="TARGET_COUNT_MISMATCH").inc()
        raise PolicyViolationError(
            f"Fail-Closed: approved target_count={approved_target_count} does not match "
            f"provided approved_targets length={len(approved_targets)}; re-approval required."
        )

    ctx_allowed_op = str(ctx.get("allowed_operation") or "").strip()
    if ctx_allowed_op and ctx_allowed_op != tool_name:
        FAIL_CLOSED_BLOCKS_TOTAL.labels(reason="TARGET_OPERATION_MISMATCH").inc()
        raise PolicyViolationError(
            f"Fail-Closed: approved allowed_operation={ctx_allowed_op!r} does not permit `{tool_name}`."
        )

    try:
        op_spec = get_pg_operation_spec(tool_name)
    except ValueError as exc:
        raise PolicyViolationError(f"Fail-Closed: {exc}") from exc
    eligibility_rule = op_spec["eligibility_rule"]
    pg_admin_fn = op_spec["pg_admin_function"]

    # 1b. Display-vs-plan consistency check (when approval / action_plan is provided)
    approval_obj = ctx.get("_approval")
    action_plan = ctx.get("action_plan")
    if action_plan is None and approval_obj is not None and isinstance(getattr(approval_obj, "action_plan", None), dict):
        action_plan = approval_obj.action_plan

    if isinstance(action_plan, dict):
        plan_op = str(action_plan.get("allowed_operation") or "").strip()
        if plan_op and plan_op != tool_name:
            raise PolicyViolationError(
                f"Fail-Closed: action_plan allowed_operation={plan_op!r} mismatch with `{tool_name}`."
            )
        plan_rule = str(action_plan.get("eligibility_rule") or "").strip()
        if plan_rule and plan_rule != eligibility_rule:
            raise PolicyViolationError(
                f"Fail-Closed: action_plan eligibility_rule={plan_rule!r} mismatch with `{eligibility_rule}`."
            )
        plan_fn = str(action_plan.get("pg_admin_function") or "").strip()
        if plan_fn and plan_fn != pg_admin_fn:
            raise PolicyViolationError(
                f"Fail-Closed: action_plan pg_admin_function={plan_fn!r} mismatch with `{pg_admin_fn}`."
            )
        if approval_obj is not None and action_plan.get("proposed_command") is not None:
            if str(approval_obj.proposed_command or "").strip() != str(action_plan.get("proposed_command") or "").strip():
                FAIL_CLOSED_BLOCKS_TOTAL.labels(reason="DISPLAY_PLAN_MISMATCH").inc()
                raise PolicyViolationError(
                    "Fail-Closed: approval display proposed_command mismatch with hash-bound "
                    "action_plan.proposed_command; re-approval required."
                )
        if "approved_targets" in action_plan:
            missing_v3: list[str] = []
            if int(action_plan.get("plan_schema_version") or 0) < 3:
                missing_v3.append("plan_schema_version>=3")
            if not action_plan.get("eligibility_rule"):
                missing_v3.append("eligibility_rule")
            if not action_plan.get("pg_admin_function"):
                missing_v3.append("pg_admin_function")
            if not action_plan.get("proposed_command"):
                missing_v3.append("proposed_command")
            if missing_v3:
                FAIL_CLOSED_BLOCKS_TOTAL.labels(reason="LEGACY_PLAN_REJECTED").inc()
                raise PolicyViolationError(
                    f"Fail-Closed: legacy action_plan rejected (missing {', '.join(missing_v3)}); "
                    "re-diagnosis and fresh approval required."
                )

    live_instance_id, current_db, live_candidates = await _collect_live_pg_remediation_targets(
        session, allowed_app, operation=tool_name
    )

    candidate_pids: list[int] = []
    expected_backend_starts: dict[int, str] = {}
    expected_xact_starts: dict[int, str] = {}
    expected_waiters: dict[int, list[dict[str, Any]]] = {}
    expected_lock_objects: dict[int, list[str]] = {}
    expected_usenames: dict[int, str] = {}
    expected_apps: dict[int, str] = {}
    expected_dbs: dict[int, str] = {}
    expected_datids: dict[int, int] = {}
    require_v3_tx_binding = isinstance(action_plan, dict) and int(action_plan.get("plan_schema_version") or 0) >= 3

    for item in approved_targets:
        if not isinstance(item, dict):
            raise PolicyViolationError("Fail-Closed: malformed approved_targets entry.")
        t_op = str(item.get("allowed_operation") or "").strip()
        if t_op and t_op != tool_name:
            FAIL_CLOSED_BLOCKS_TOTAL.labels(reason="TARGET_OPERATION_MISMATCH").inc()
            raise PolicyViolationError(
                f"Fail-Closed: target allowed_operation={t_op!r} does not match `{tool_name}`."
            )
        t_inst = str(item.get("instance_id") or "").strip()
        if t_inst and t_inst != live_instance_id:
            FAIL_CLOSED_BLOCKS_TOTAL.labels(reason="TARGET_INSTANCE_MISMATCH").inc()
            raise PolicyViolationError(
                f"Fail-Closed: approved database instance {t_inst!r} does not match live instance "
                f"{live_instance_id!r}; re-approval required."
            )
        t_db = str(item.get("database_name") or "").strip()
        if not t_db or t_db != current_db:
            FAIL_CLOSED_BLOCKS_TOTAL.labels(reason="TARGET_DATABASE_MISMATCH").inc()
            raise PolicyViolationError(
                f"Fail-Closed: approved database {t_db!r} does not match live database "
                f"{current_db!r}; re-approval required."
            )
        raw_pid = item.get("pid")
        if isinstance(raw_pid, bool) or not isinstance(raw_pid, int) or raw_pid <= 0:
            FAIL_CLOSED_BLOCKS_TOTAL.labels(reason="PG_TERMINATE_INVALID_PARAM").inc()
            raise PolicyViolationError(f"Fail-Closed: invalid approved target PID {raw_pid!r}.")
        t_start = str(item.get("backend_start") or "").strip()
        if not t_start:
            raise PolicyViolationError(
                f"Fail-Closed: approved target PID {raw_pid} missing mandatory `backend_start`."
            )
        candidate_pids.append(raw_pid)
        expected_backend_starts[raw_pid] = t_start
        expected_dbs[raw_pid] = t_db
        t_xact = str(item.get("xact_start") or "").strip()
        if t_xact:
            expected_xact_starts[raw_pid] = t_xact
        elif require_v3_tx_binding:
            raise PolicyViolationError(
                f"Fail-Closed: approved target PID {raw_pid} missing mandatory `xact_start` transaction binding."
            )
        if eligibility_rule == "blocking_only":
            raw_waiters = item.get("blocked_waiters")
            raw_locks = item.get("lock_objects")
            if isinstance(raw_waiters, list) and raw_waiters:
                expected_waiters[raw_pid] = raw_waiters
            elif require_v3_tx_binding:
                raise PolicyViolationError(
                    f"Fail-Closed: approved lock target PID {raw_pid} missing mandatory `blocked_waiters` binding."
                )
            if isinstance(raw_locks, list) and raw_locks:
                expected_lock_objects[raw_pid] = [str(x) for x in raw_locks if x]
            elif require_v3_tx_binding:
                raise PolicyViolationError(
                    f"Fail-Closed: approved lock target PID {raw_pid} missing mandatory `lock_objects` binding."
                )
        if item.get("datid") is not None and not isinstance(item.get("datid"), bool):
            expected_datids[raw_pid] = int(item["datid"])
        if item.get("usename"):
            expected_usenames[raw_pid] = str(item["usename"]).strip()
        if item.get("application_name"):
            expected_apps[raw_pid] = str(item["application_name"]).strip()

    # 2. Strict Fail-Closed 5-part whitelist + session & database identity audit on EVERY approved PID
    verified_pids: list[int] = []
    for pid in candidate_pids:
        info = (
            await session.execute(
                text(
                    """
                    SELECT
                        a.pid,
                        a.datid,
                        COALESCE(a.datname, '') AS datname,
                        COALESCE(a.application_name, '') AS application_name,
                        COALESCE(a.usename, '') AS usename,
                        a.backend_start AS backend_start,
                        a.xact_start AS xact_start,
                        COALESCE(r.rolsuper, true) AS is_superuser,
                        COALESCE(a.state, '') AS state,
                        (a.pid = pg_backend_pid()) AS is_self,
                        EXISTS (
                            SELECT 1 FROM pg_stat_activity w
                            WHERE w.datname = current_database()
                              AND w.datid = a.datid
                              AND w.wait_event_type = 'Lock'
                              AND a.pid = ANY(pg_blocking_pids(w.pid))
                        ) AS is_blocking
                    FROM pg_stat_activity a
                    LEFT JOIN pg_roles r ON r.rolname = a.usename
                    WHERE a.pid = :pid
                    """
                ),
                {"pid": pid},
            )
        ).one_or_none()

        rejection_reason: str | None = None
        if info is None:
            rejection_reason = f"PID {pid} not found in pg_stat_activity (target vanished; re-approval required)."
        elif bool(info.is_self):
            rejection_reason = f"PID {pid} is the current control-plane session (pg_backend_pid())."
        elif str(info.datname) != current_db or str(info.datname) != expected_dbs[pid]:
            rejection_reason = (
                f"PID {pid} belongs to database datname={info.datname!r} (datid={info.datid}), "
                f"which does not match authorized database {current_db!r}; cross-database termination blocked."
            )
        elif pid in expected_datids and (info.datid is None or int(info.datid) != expected_datids[pid]):
            rejection_reason = (
                f"PID {pid} database OID datid={info.datid!r} does not match approved "
                f"datid={expected_datids[pid]!r}; re-approval required."
            )
        elif str(info.application_name) != allowed_app:
            rejection_reason = (
                f"PID {pid} application_name={info.application_name!r} does not match "
                f"whitelist {allowed_app!r}."
            )
        elif pid in expected_apps and str(info.application_name) != expected_apps[pid]:
            rejection_reason = (
                f"PID {pid} session identity application_name changed; re-approval required."
            )
        elif info.backend_start is None or info.backend_start.isoformat() != expected_backend_starts[pid]:
            rejection_reason = (
                f"PID {pid} backend_start changed (possible PID reuse); re-approval required."
            )
        elif pid in expected_usenames and str(info.usename) != expected_usenames[pid]:
            rejection_reason = (
                f"PID {pid} session identity usename={info.usename!r} does not match approved "
                f"usename={expected_usenames[pid]!r}; re-approval required."
            )
        elif bool(info.is_superuser):
            rejection_reason = f"PID {pid} belongs to PostgreSQL superuser role {info.usename!r}."
        elif eligibility_rule == "blocking_only" and not bool(info.is_blocking):
            rejection_reason = (
                f"PID {pid} failed blocking_only lock eligibility (state={info.state!r}, "
                f"is_blocking={info.is_blocking}); local lock cleared or cross-DB only; re-approval required."
            )
        elif eligibility_rule == "idle_in_tx_only" and str(info.state) != "idle in transaction":
            rejection_reason = (
                f"PID {pid} failed idle_in_tx_only eligibility (state={info.state!r}); re-approval required."
            )
        elif pid in expected_xact_starts and (
            info.xact_start is None or info.xact_start.isoformat() != expected_xact_starts[pid]
        ):
            rejection_reason = (
                f"PID {pid} xact_start changed (approved={expected_xact_starts[pid]!r}, "
                f"live={info.xact_start.isoformat() if info.xact_start else None!r}); "
                "new transaction on same session; re-approval required."
            )

        if rejection_reason is None and eligibility_rule == "blocking_only" and (
            pid in expected_waiters or pid in expected_lock_objects
        ):
            live_waiters, live_lock_objs = await _collect_pg_lock_relation_for_pid(
                session, pid, int(info.datid)
            )
            if pid in expected_waiters:
                exp_w_set = {
                    (int(w["pid"]), str(w.get("backend_start") or ""))
                    for w in expected_waiters[pid]
                    if isinstance(w, dict) and isinstance(w.get("pid"), int)
                }
                live_w_set = {(int(w["pid"]), str(w.get("backend_start") or "")) for w in live_waiters}
                if live_w_set != exp_w_set:
                    rejection_reason = (
                        f"PID {pid} blocked_waiters changed (approved={sorted(exp_w_set)}, "
                        f"live={sorted(live_w_set)}); blocking relationship changed; re-approval required."
                    )
            if rejection_reason is None and pid in expected_lock_objects:
                exp_l_set = set(expected_lock_objects[pid])
                live_l_set = set(live_lock_objs)
                if live_l_set != exp_l_set:
                    rejection_reason = (
                        f"PID {pid} lock_objects changed (approved={sorted(exp_l_set)}, "
                        f"live={sorted(live_l_set)}); lock target changed; re-approval required."
                    )

        if rejection_reason is not None:
            FAIL_CLOSED_BLOCKS_TOTAL.labels(reason="PG_TERMINATE_WHITELIST_REJECTED").inc()
            logger.warning(
                "Security audit: Fail-Closed %s rejected pid=%s tool=%s reason=%s",
                pg_admin_fn,
                pid,
                tool_name,
                rejection_reason,
            )
            raise PolicyViolationError(
                f"Fail-Closed whitelist guard blocked {pg_admin_fn}({pid}): {rejection_reason}"
            )
        verified_pids.append(pid)

    # 3. Reject unapproved new target expansion (target set changed after approval -> re-approve!)
    live_candidate_pid_set = {int(t["pid"]) for t in live_candidates}
    unapproved_new_pids = sorted(live_candidate_pid_set - set(verified_pids))
    if unapproved_new_pids:
        FAIL_CLOSED_BLOCKS_TOTAL.labels(reason="UNAPPROVED_TARGET_EXPANSION").inc()
        raise PolicyViolationError(
            f"Fail-Closed: unapproved new target session(s) {unapproved_new_pids} appeared after "
            "approval (target_count expanded); re-approval required."
        )

    # 4. Execute exact authorized PG admin function ONLY (NEVER escalate cancel -> terminate!)
    acted_pids: list[int] = []
    sql_stmt = (
        text("SELECT pg_cancel_backend(:pid)")
        if pg_admin_fn == "pg_cancel_backend"
        else text("SELECT pg_terminate_backend(:pid)")
    )
    for pid in verified_pids:
        ok = (await session.execute(sql_stmt, {"pid": pid})).scalar_one()
        if ok:
            acted_pids.append(pid)

    logger.info(
        "Live remediation `%s` executed %s on whitelisted PG16 PIDs=%s (app=%s)",
        tool_name,
        pg_admin_fn,
        acted_pids,
        allowed_app,
    )
    return {
        "executed_tool": tool_name,
        "executed_pg_function": pg_admin_fn,
        "eligibility_rule": eligibility_rule,
        "simulated": False,
        "evidence_source": EvidenceSource.LIVE.value,
        "allowed_application_name": allowed_app,
        "cancelled_pids": acted_pids if pg_admin_fn == "pg_cancel_backend" else [],
        "terminated_pids": acted_pids if pg_admin_fn == "pg_terminate_backend" else [],
        "terminated_total": len(acted_pids) if pg_admin_fn == "pg_terminate_backend" else 0,
        "cancelled_total": len(acted_pids) if pg_admin_fn == "pg_cancel_backend" else 0,
        "execution_outcome": "PENDING_POST_CHECK",
        "status": "EXECUTED",
    }


async def _live_terminate_idle_in_tx_and_recycle_pool(ctx: dict[str, Any]) -> dict[str, Any]:
    return await _live_pg_terminate_whitelisted_backends(
        ctx,
        tool_name="terminate_idle_in_tx_and_recycle_pool",
        fallback_sync_fn=_terminate_idle_in_tx_and_recycle_pool,
    )


async def _live_cancel_blocking_backend_pid(ctx: dict[str, Any]) -> dict[str, Any]:
    return await _live_pg_terminate_whitelisted_backends(
        ctx,
        tool_name="cancel_blocking_backend_pid",
        fallback_sync_fn=_cancel_blocking_backend_pid,
    )


def _create_neo4j_index_and_throttle_cypher(ctx: dict[str, Any]) -> dict[str, Any]:
    service = ctx.get("service_name", "guidance-knowledge-graph")
    return _simulated_write_payload(
        {
            "executed_tool": "create_neo4j_index_and_throttle_cypher",
            "service": service,
            "created_indexes": ["idx_concept_course_id"],
            "cypher_max_concurrent": 16,
            "post_check_p99_cypher_ms": 185,
        },
        ctx,
    )


def _tune_rag_retrieval_and_enable_degrade(ctx: dict[str, Any]) -> dict[str, Any]:
    service = ctx.get("service_name", "guidance-rag-service")
    return _simulated_write_payload(
        {
            "executed_tool": "tune_rag_retrieval_and_enable_degrade",
            "service": service,
            "efSearch": 128,
            "top_k": 8,
            "bm25_fallback": True,
            "post_check_rag_p99_ms": 410,
        },
        ctx,
    )


async def run_remediation_post_check(
    incident: Incident,
    execution_result: dict[str, Any],
    context: dict[str, Any],
) -> dict[str, Any]:
    """Independent read-only Post-Check verifying real remediation side effects.

    Never trusts the write tool's own return payload. Returns one of:
    VERIFIED | UNKNOWN | FAILED.
    """
    alert_payload = incident.alert_payload or {}
    fault_mode = str(alert_payload.get("_mock_post_check_mode", "")).strip().lower()

    if fault_mode in {"timeout", "unreachable"}:
        return {
            "outcome": ExecutionOutcome.UNKNOWN.value,
            "evidence_source": EvidenceSource.LIVE.value,
            "summary": "Independent Post-Check timed out / probe unreachable; human reconciliation required.",
            "probe_data": {},
        }
    if fault_mode == "failed":
        return {
            "outcome": ExecutionOutcome.FAILED.value,
            "evidence_source": EvidenceSource.LIVE.value,
            "summary": "Independent Post-Check detected fault condition persists after remediation.",
            "probe_data": {},
        }
    if fault_mode == "verified":
        return {
            "outcome": ExecutionOutcome.VERIFIED.value,
            "evidence_source": EvidenceSource.LIVE.value,
            "summary": "Independent Post-Check confirmed target metrics recovered within normal SLO bounds.",
            "probe_data": {"verified_via": "independent_read_only_probe"},
        }

    # Real PG16 Post-Check for terminated whitelisted backend PIDs:
    # Independently poll pg_stat_activity & pg_locks until target PIDs vanish and waiting locks == 0.
    terminated_pids = execution_result.get("terminated_pids") or []
    cancelled_pids = execution_result.get("cancelled_pids") or []
    acted_pids = list(terminated_pids) if terminated_pids else list(cancelled_pids)
    is_cancel_only = bool(cancelled_pids) and not bool(terminated_pids)
    session = context.get("db_session")
    if (
        isinstance(acted_pids, list)
        and acted_pids
        and session is not None
        and not execution_result.get("simulated", True)
    ):
        allowed_app = str(
            execution_result.get("allowed_application_name")
            or context.get("live_remediation_allowed_app_name")
            or DEFAULT_LIVE_REMEDIATION_APP_NAME
        )
        timeout_s = float(context.get("post_check_timeout_seconds", 3.0))
        deadline = time.monotonic() + max(0.2, timeout_s)
        remaining_pids: list[int] = list(acted_pids)
        waiting_locks = -1

        while True:
            # Clear PostgreSQL per-transaction stats cache so pg_stat_activity reflects live state!
            await session.execute(text("SELECT pg_stat_clear_snapshot()"))
            if is_cancel_only:
                remaining_pids = [
                    int(p)
                    for p in (
                        await session.execute(
                            text(
                                """
                                SELECT a.pid FROM pg_stat_activity a
                                WHERE a.datname = current_database()
                                  AND a.pid = ANY(:pids)
                                  AND EXISTS (
                                      SELECT 1 FROM pg_stat_activity w
                                      WHERE w.datname = current_database()
                                        AND w.datid = a.datid
                                        AND w.wait_event_type = 'Lock'
                                        AND a.pid = ANY(pg_blocking_pids(w.pid))
                                  )
                                """
                            ),
                            {"pids": [int(p) for p in acted_pids]},
                        )
                    )
                    .scalars()
                    .all()
                ]
            else:
                remaining_pids = [
                    int(p)
                    for p in (
                        await session.execute(
                            text(
                                "SELECT pid FROM pg_stat_activity "
                                "WHERE datname = current_database() AND pid = ANY(:pids)"
                            ),
                            {"pids": [int(p) for p in acted_pids]},
                        )
                    )
                    .scalars()
                    .all()
                ]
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
                              AND a.application_name = :app_name
                            """
                        ),
                        {"app_name": allowed_app},
                    )
                ).scalar_one()
            )
            if not remaining_pids and waiting_locks == 0:
                return {
                    "outcome": ExecutionOutcome.VERIFIED.value,
                    "evidence_source": EvidenceSource.LIVE.value,
                    "summary": (
                        f"Independent PG16 Post-Check verified: "
                        f"{'cancelled blocking' if is_cancel_only else 'terminated'} PIDs {acted_pids} "
                        f"are cleared and waiting_locks=0 for application_name={allowed_app!r}."
                    ),
                    "probe_data": {
                        "verified_via": "pg16-live:pg_stat_activity+pg_locks",
                        "terminated_pids": list(terminated_pids),
                        "cancelled_pids": list(cancelled_pids),
                        "remaining_target_pids": remaining_pids,
                        "waiting_locks": waiting_locks,
                        "allowed_application_name": allowed_app,
                    },
                }
            if time.monotonic() >= deadline:
                return {
                    "outcome": ExecutionOutcome.UNKNOWN.value,
                    "evidence_source": EvidenceSource.LIVE.value,
                    "summary": (
                        f"Independent PG16 Post-Check timed out after {timeout_s:.1f}s: "
                        f"remaining_pids={remaining_pids}, waiting_locks={waiting_locks}; "
                        "human reconciliation required."
                    ),
                    "probe_data": {
                        "verified_via": "pg16-live:pg_stat_activity+pg_locks",
                        "remaining_target_pids": remaining_pids,
                        "waiting_locks": waiting_locks,
                    },
                }
            await asyncio.sleep(0.1)

    # Never claim VERIFIED when the write tool found no matching target to remediate
    if str(execution_result.get("status", "")).upper() == ExecutionStatus.NO_MATCHING_TARGET.value:
        return {
            "outcome": ExecutionOutcome.UNKNOWN.value,
            "verification_result": VerificationResult.UNKNOWN.value,
            "evidence_source": EvidenceSource.LIVE.value,
            "summary": (
                "No matching target was terminated during remediation (NO_MATCHING_TARGET); "
                "cannot declare VERIFIED without human reconciliation."
            ),
            "probe_data": {"execution_status": ExecutionStatus.NO_MATCHING_TARGET.value},
        }

    # Default real read-only probe verification against PG16 / Redis 7
    try:
        if "redis" in incident.fault_type:
            probe = await _live_inspect_redis_hotkeys(context)
        elif "lock" in incident.fault_type:
            probe = await _live_inspect_pg_locks(context)
        else:
            probe = await _live_inspect_pg_stat_activity(context)

        if probe.get("probe_available") is False or probe.get("evidence_source") != EvidenceSource.LIVE.value:
            return {
                "outcome": ExecutionOutcome.UNKNOWN.value,
                "verification_result": VerificationResult.UNKNOWN.value,
                "evidence_source": EvidenceSource.LIVE.value,
                "summary": (
                    f"Independent Post-Check probe unavailable ({probe.get('degraded_reason', 'no live telemetry')}); "
                    "human reconciliation required."
                ),
                "probe_data": probe,
            }

        if "lock" in incident.fault_type:
            waiting = probe.get("waiting_locks")
            blockers = probe.get("blocking_pids") or []
            if (isinstance(waiting, int) and waiting > 0) or blockers:
                return {
                    "outcome": ExecutionOutcome.FAILED.value,
                    "verification_result": VerificationResult.FAILED.value,
                    "evidence_source": EvidenceSource.LIVE.value,
                    "summary": (
                        f"Independent Post-Check detected lock contention persists "
                        f"(waiting_locks={waiting}, blocking_pids={blockers})."
                    ),
                    "probe_data": probe,
                }

        return {
            "outcome": ExecutionOutcome.VERIFIED.value,
            "verification_result": VerificationResult.VERIFIED.value,
            "evidence_source": probe.get("evidence_source", EvidenceSource.LIVE.value),
            "summary": f"Independent Post-Check passed via {probe.get('source', 'read-only-probe')}.",
            "probe_data": probe,
        }
    except Exception as exc:
        return {
            "outcome": ExecutionOutcome.UNKNOWN.value,
            "verification_result": VerificationResult.UNKNOWN.value,
            "evidence_source": EvidenceSource.LIVE.value,
            "summary": f"Independent Post-Check failed with error ({exc}); human reconciliation required.",
            "probe_data": {},
        }


def _delegate_a2a_diagnosis_sync(ctx: dict[str, Any]) -> dict[str, Any]:
    fault_type = str(ctx.get("fault_type", "guidance_neo4j_slow_cypher"))
    return {
        "a2a_status": "DEGRADED",
        "evidence_source": EvidenceSource.MOCK.value,
        "source": "a2a-sync-fallback",
        "fault_type": fault_type,
        "error": "Synchronous fallback invoked without async A2AClient.",
    }


async def _delegate_a2a_diagnosis_async(ctx: dict[str, Any]) -> dict[str, Any]:
    """Discover peer Agent Card via A2AClient and delegate read-only diagnostic task."""
    a2a_client: A2AClient | None = ctx.get("a2a_client")
    peer_urls: list[str] = list(ctx.get("a2a_peer_urls") or [])
    fault_type = str(ctx.get("fault_type", ""))
    service_name = str(ctx.get("service_name", "guidance-service"))
    incident_id = str(ctx.get("incident_id", ""))

    target_skill = (
        "diagnose_rag_pipeline"
        if "rag" in fault_type.lower()
        else "diagnose_neo4j_cypher"
    )
    if a2a_client is None or not peer_urls:
        return {
            "a2a_status": "DEGRADED",
            "target_skill": target_skill,
            "source": "a2a-unconfigured",
            "error": "No A2A peer URLs configured; safely degraded without blocking worker.",
            "artifacts": {},
        }

    try:
        found = await a2a_client.find_peer_for_skill(peer_urls, target_skill)
    except Exception as exc:
        return {
            "a2a_status": "FAILED",
            "target_skill": target_skill,
            "source": "a2a-discovery-error",
            "error": str(exc),
            "artifacts": {},
        }

    if found is None:
        return {
            "a2a_status": "UNREACHABLE",
            "target_skill": target_skill,
            "source": "a2a-discovery",
            "error": f"No reachable A2A peer advertises skill `{target_skill}`.",
            "artifacts": {},
        }

    peer_url, peer_card = found
    req = A2ATaskRequest(
        task_id=f"a2a-{uuid4().hex[:12]}",
        skill_id=target_skill,
        input={"service_name": service_name, "fault_type": fault_type},
        metadata={"incident_id": incident_id, "fault_type": fault_type},
    )
    try:
        resp = await a2a_client.send_task(peer_url, req)
    except A2AClientError as exc:
        return {
            "a2a_status": "FAILED",
            "peer_name": peer_card.name,
            "peer_url": peer_url,
            "target_skill": target_skill,
            "task_id": req.task_id,
            "source": f"a2a:{peer_card.name}",
            "error": f"{exc.code}: {exc.message}",
            "artifacts": {},
        }

    if resp.state != "COMPLETED":
        return {
            "a2a_status": resp.state,
            "peer_name": peer_card.name,
            "peer_url": peer_url,
            "target_skill": target_skill,
            "task_id": resp.task_id,
            "source": f"a2a:{peer_card.name}",
            "error": resp.error or f"Peer returned state={resp.state}",
            "artifacts": resp.artifacts,
        }

    explicit_ev_src = str(resp.artifacts.get("evidence_source") or "").upper()
    adapter_mode = str(resp.artifacts.get("adapter_mode", "mock")).lower()
    if explicit_ev_src in {EvidenceSource.LIVE.value, EvidenceSource.MOCK.value}:
        ev_src = explicit_ev_src
    else:
        ev_src = EvidenceSource.LIVE.value if adapter_mode == "live" else EvidenceSource.MOCK.value
    return {
        "a2a_status": "COMPLETED",
        "evidence_source": ev_src,
        "peer_name": peer_card.name,
        "peer_url": peer_url,
        "target_skill": target_skill,
        "task_id": resp.task_id,
        "source": f"a2a:{peer_card.name}",
        "artifacts": resp.artifacts,
        **resp.artifacts,
    }


class ToolRegistry:
    """Registry of read-only diagnostic and high-risk write remediation tools."""

    def __init__(
        self,
        execution_mode: str = "mock",
        *,
        loki_client: LokiClient | None = None,
        tempo_client: TempoClient | None = None,
        enable_live_remediation: bool = False,
        live_remediation_allowed_app_name: str = DEFAULT_LIVE_REMEDIATION_APP_NAME,
    ) -> None:
        mode = execution_mode.strip().lower()
        if mode not in {"mock", "live"}:
            raise ValueError(f"Unsupported TOOL_EXECUTION_MODE={execution_mode!r}; expected 'mock' or 'live'.")
        self.execution_mode = mode
        self.loki_client = loki_client
        self.tempo_client = tempo_client
        self.enable_live_remediation = enable_live_remediation
        self.live_remediation_allowed_app_name = live_remediation_allowed_app_name
        self._tools: dict[str, ToolSpec] = {}
        for spec in [
            ToolSpec(
                name="query_service_error_logs",
                permission=ToolPermission.READ_ONLY,
                description="Query application error logs for pool exhaustion or timeouts.",
                handler=_query_service_error_logs,
                live_handler=_live_query_service_error_logs,
            ),
            ToolSpec(
                name="query_tempo_bottlenecks",
                permission=ToolPermission.READ_ONLY,
                description="Search Grafana Tempo for slow or error traces and extract bottleneck spans.",
                handler=_query_tempo_bottlenecks,
                live_handler=_live_query_tempo_bottlenecks,
            ),
            ToolSpec(
                name="inspect_pg_stat_activity",
                permission=ToolPermission.READ_ONLY,
                description="Inspect PostgreSQL 16 pg_stat_activity connection states.",
                handler=_inspect_pg_stat_activity,
                live_handler=_live_inspect_pg_stat_activity,
            ),
            ToolSpec(
                name="query_slow_sql_logs",
                permission=ToolPermission.READ_ONLY,
                description="Query slow SQL digests and blocked query counts.",
                handler=_query_slow_sql_logs,
                live_handler=_live_query_slow_sql_logs,
            ),
            ToolSpec(
                name="inspect_pg_locks",
                permission=ToolPermission.READ_ONLY,
                description="Inspect PostgreSQL 16 lock tree and blocking PIDs.",
                handler=_inspect_pg_locks,
                live_handler=_live_inspect_pg_locks,
            ),
            ToolSpec(
                name="query_gateway_latency_logs",
                permission=ToolPermission.READ_ONLY,
                description="Query API gateway latency spikes and upstream 504s.",
                handler=_query_gateway_latency_logs,
                live_handler=_live_query_gateway_latency_logs,
            ),
            ToolSpec(
                name="inspect_redis_hotkeys",
                permission=ToolPermission.READ_ONLY,
                description="Inspect Redis 7 hot-key miss ratio and QPS amplification.",
                handler=_inspect_redis_hotkeys,
                live_handler=_live_inspect_redis_hotkeys,
            ),
            ToolSpec(
                name="delegate_a2a_diagnosis",
                permission=ToolPermission.READ_ONLY,
                description="Discover external peer via A2A /.well-known/agent.json and delegate read-only diagnosis.",
                handler=_delegate_a2a_diagnosis_sync,
                live_handler=_delegate_a2a_diagnosis_async,
            ),
            ToolSpec(
                name="terminate_idle_in_tx_and_recycle_pool",
                permission=ToolPermission.HIGH_RISK_WRITE,
                description="Terminate idle-in-transaction PG16 backends and recycle pool.",
                handler=_terminate_idle_in_tx_and_recycle_pool,
                live_handler=_live_terminate_idle_in_tx_and_recycle_pool,
            ),
            ToolSpec(
                name="cancel_blocking_backend_pid",
                permission=ToolPermission.HIGH_RISK_WRITE,
                description="Cancel blocking PostgreSQL backend queries via pg_terminate_backend (whitelisted).",
                handler=_cancel_blocking_backend_pid,
                live_handler=_live_cancel_blocking_backend_pid,
            ),
            ToolSpec(
                name="enable_singleflight_and_prewarm_hotkey",
                permission=ToolPermission.HIGH_RISK_WRITE,
                description="Enable singleflight coalescing and prewarm Redis hot keys.",
                handler=_enable_singleflight_and_prewarm_hotkey,
            ),
            ToolSpec(
                name="create_neo4j_index_and_throttle_cypher",
                permission=ToolPermission.HIGH_RISK_WRITE,
                description="Create missing Neo4j Concept index and throttle concurrent Cypher queries.",
                handler=_create_neo4j_index_and_throttle_cypher,
            ),
            ToolSpec(
                name="tune_rag_retrieval_and_enable_degrade",
                permission=ToolPermission.HIGH_RISK_WRITE,
                description="Tune RAG HNSW efSearch and enable BM25 hybrid fallback.",
                handler=_tune_rag_retrieval_and_enable_degrade,
            ),
        ]:
            self._tools[spec.name] = spec

    def get(self, name: str) -> ToolSpec | None:
        return self._tools.get(name)

    def list_specs(self) -> list[ToolSpec]:
        return list(self._tools.values())


class PolicyGuard:
    """Fail-Closed policy enforcement for all agent tool invocations."""

    READ_ONLY_ROLES = {"LOG_DIAGNOSTICS", "DB_DIAGNOSTICS"}

    def __init__(self, registry: ToolRegistry) -> None:
        self.registry = registry

    def authorize_tool_call(
        self,
        *,
        agent_role: str,
        tool_name: str,
        incident: Incident,
        approval: RemediationApproval | None = None,
        allow_executing_intent: bool = False,
    ) -> ToolSpec:
        spec = self.registry.get(tool_name)
        if spec is None:
            raise PolicyViolationError(f"Unknown tool {tool_name!r} rejected by Fail-Closed policy.")

        if spec.permission == ToolPermission.READ_ONLY:
            if agent_role not in self.READ_ONLY_ROLES:
                raise PolicyViolationError(
                    f"Role {agent_role!r} is not permitted to invoke diagnostic tool {tool_name!r}."
                )
            return spec

        # HIGH_RISK_WRITE: strictly Fail-Closed.
        if agent_role != "EXECUTOR":
            raise PolicyViolationError(
                f"Fail-Closed block: role {agent_role!r} attempted HIGH_RISK_WRITE tool {tool_name!r}."
            )
        allowed_statuses = {"APPROVED", "EXECUTING_INTENT"} if allow_executing_intent else {"APPROVED"}
        if approval is None or approval.status not in allowed_statuses:
            current_approval = approval.status if approval is not None else "NONE"
            raise ApprovalRequiredError(
                f"Fail-Closed block: tool {tool_name!r} requires APPROVED human gate "
                f"(current approval={current_approval}, incident_status={incident.status})."
            )
        if incident.status != "EXECUTING_REMEDIATION":
            raise ApprovalRequiredError(
                f"Fail-Closed block: incident status must be EXECUTING_REMEDIATION "
                f"(got {incident.status})."
            )
        return spec

    def execute_authorized(
        self,
        *,
        agent_role: str,
        tool_name: str,
        incident: Incident,
        context: dict[str, Any],
        approval: RemediationApproval | None = None,
    ) -> tuple[ToolSpec, dict[str, Any]]:
        spec = self.authorize_tool_call(
            agent_role=agent_role,
            tool_name=tool_name,
            incident=incident,
            approval=approval,
        )
        if spec.permission == ToolPermission.HIGH_RISK_WRITE:
            raise PolicyViolationError(
                f"Fail-Closed (policy_guard): HIGH_RISK_WRITE tool {tool_name!r} cannot execute via "
                "synchronous path without async PostgreSQL write_gate verification."
            )
        return spec, spec.handler(context)

    async def execute_authorized_async(
        self,
        *,
        agent_role: str,
        tool_name: str,
        incident: Incident,
        context: dict[str, Any],
        approval: RemediationApproval | None = None,
        _intent_committed: bool = False,
    ) -> tuple[ToolSpec, dict[str, Any]]:
        """Authorize via Fail-Closed policy + unified write_gate, then invoke live or mock handler."""
        spec = self.authorize_tool_call(
            agent_role=agent_role,
            tool_name=tool_name,
            incident=incident,
            approval=approval,
            allow_executing_intent=_intent_committed,
        )
        if spec.permission == ToolPermission.HIGH_RISK_WRITE:
            from app.agents.write_gate import assert_writes_allowed

            await assert_writes_allowed(context.get("db_session"), entrypoint="policy_guard")

        use_live_read = (
            (self.registry.execution_mode == "live" or spec.name == "delegate_a2a_diagnosis")
            and spec.permission == ToolPermission.READ_ONLY
            and spec.live_handler is not None
        )
        use_live_write = (
            self.registry.execution_mode == "live"
            and self.registry.enable_live_remediation
            and spec.permission == ToolPermission.HIGH_RISK_WRITE
            and spec.live_handler is not None
        )
        if use_live_read or use_live_write:
            assert spec.live_handler is not None
            exec_ctx = {**context, "_approval": approval} if approval is not None else context
            res = spec.live_handler(exec_ctx)
            if inspect.isawaitable(res):
                return spec, await res
            return spec, res
        return spec, spec.handler(context)
