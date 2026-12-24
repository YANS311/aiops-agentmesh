"""Legacy 0012 compatibility, unleased IN_PROGRESS convergence, and conversation turn_epoch.

Revision ID: 0015_copilot_legacy_compat
Revises: 0014_copilot_conv_idem_ver
Create Date: 2026-12-24

Note on reversibility:
- Schema columns (`copilot_conversations.turn_epoch`, `copilot_message_operations.base_turn_epoch`)
  are cleanly dropped by `downgrade()`.
- Security data convergence (`IN_PROGRESS` without lease metadata -> `UNCERTAIN`) and
  idempotent scrubbing of legacy Copilot free-text in shared tables (`incidents`,
  `trace_events`, `outbox_events`) are intentionally irreversible. Private
  `copilot_messages` rows are never modified.
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa

revision: str = "0015_copilot_legacy_compat"
down_revision: Union[str, None] = "0014_copilot_conv_idem_ver"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def _scrub_legacy_copilot_shared_rows_sync(conn: sa.engine.Connection) -> None:
    """Idempotently scrub legacy Copilot free-text from shared tables using trusted registries."""
    from app.copilot.redaction import (
        TrustedRoutingAllowlist,
        is_copilot_incident_fields,
        project_copilot_blackboard,
        project_copilot_outbox_payload,
        project_copilot_shared_payload,
        project_copilot_trace_fields,
        redact_copilot_dlq_error,
    )
    from app.skills.loader import SkillRegistry

    # Build trusted allowlist from enabled a2a_peers + built-in default Runbook skills
    peer_skills: dict[str, frozenset[str]] = {}
    peer_rows = conn.execute(
        sa.text("SELECT base_url, agent_card FROM a2a_peers WHERE enabled = true")
    ).all()
    for base_url, agent_card in peer_rows:
        norm_url = (base_url or "").strip().rstrip("/")
        if not norm_url or not isinstance(agent_card, dict):
            continue
        skill_ids: set[str] = set()
        raw_skills = agent_card.get("skills")
        if isinstance(raw_skills, list):
            for entry in raw_skills:
                if (
                    isinstance(entry, dict)
                    and isinstance(entry.get("id"), str)
                    and entry["id"].strip()
                ):
                    skill_ids.add(entry["id"].strip())
        peer_skills[norm_url] = frozenset(skill_ids)

    try:
        skills_dir = Path(__file__).resolve().parents[2] / "skills"
        local_skills = frozenset(
            s.skill_id for s in SkillRegistry(skills_dir).list_skills() if s.skill_id
        )
    except Exception:
        local_skills = frozenset()

    allowlist = TrustedRoutingAllowlist(peer_skills=peer_skills, local_skills=local_skills)

    inc_rows = conn.execute(
        sa.text("SELECT id, idempotency_key, alert_payload, blackboard FROM incidents")
    ).all()
    copilot_inc_ids: list[str] = []
    for inc_id, idem_key, alert_payload, blackboard in inc_rows:
        ap = alert_payload if isinstance(alert_payload, dict) else {}
        bb = blackboard if isinstance(blackboard, dict) else {}
        if not is_copilot_incident_fields(idem_key, ap, bb):
            continue
        copilot_inc_ids.append(str(inc_id))
        new_ap = project_copilot_shared_payload(ap, allowlist=allowlist)
        new_ap["legacy_sanitized"] = True
        new_bb = project_copilot_blackboard(bb, allowlist=allowlist)
        if isinstance(new_bb.get("nl_intent"), dict):
            new_bb["nl_intent"]["legacy_sanitized"] = True
        if new_ap != ap or new_bb != bb:
            conn.execute(
                sa.text(
                    "UPDATE incidents "
                    "SET alert_payload = CAST(:ap AS jsonb), blackboard = CAST(:bb AS jsonb) "
                    "WHERE id = :id"
                ),
                {
                    "id": str(inc_id),
                    "ap": json.dumps(new_ap, ensure_ascii=False),
                    "bb": json.dumps(new_bb, ensure_ascii=False),
                },
            )

    if not copilot_inc_ids:
        return

    trace_rows = conn.execute(
        sa.text(
            "SELECT id, event_type, summary, payload FROM trace_events "
            "WHERE incident_id = ANY(CAST(:ids AS uuid[]))"
        ),
        {"ids": copilot_inc_ids},
    ).all()
    for tr_id, ev_type, summary, payload in trace_rows:
        pl = payload if isinstance(payload, dict) else {}
        new_sum, new_pl = project_copilot_trace_fields(
            event_type=ev_type,
            summary=summary or "",
            payload=pl,
            is_copilot=True,
            allowlist=allowlist,
        )
        if new_sum != (summary or "") or new_pl != pl:
            conn.execute(
                sa.text(
                    "UPDATE trace_events "
                    "SET summary = :sum, payload = CAST(:pl AS jsonb) "
                    "WHERE id = :id"
                ),
                {
                    "id": tr_id,
                    "sum": new_sum,
                    "pl": json.dumps(new_pl, ensure_ascii=False),
                },
            )

    outbox_rows = conn.execute(
        sa.text(
            "SELECT id, event_type, payload, last_error, dead_letter_reason FROM outbox_events "
            "WHERE incident_id = ANY(CAST(:ids AS uuid[]))"
        ),
        {"ids": copilot_inc_ids},
    ).all()
    for ob_id, ev_type, payload, last_error, dead_letter_reason in outbox_rows:
        pl = payload if isinstance(payload, dict) else {}
        new_pl = project_copilot_outbox_payload(
            pl,
            event_type=ev_type,
            is_copilot=True,
            allowlist=allowlist,
        )
        new_err = redact_copilot_dlq_error(last_error, is_copilot=True, allowlist=allowlist)
        new_reason = redact_copilot_dlq_error(
            dead_letter_reason, is_copilot=True, allowlist=allowlist
        )
        if new_pl != pl or new_err != last_error or new_reason != dead_letter_reason:
            conn.execute(
                sa.text(
                    "UPDATE outbox_events "
                    "SET payload = CAST(:pl AS jsonb), last_error = :err, dead_letter_reason = :rsn "
                    "WHERE id = :id"
                ),
                {
                    "id": ob_id,
                    "pl": json.dumps(new_pl, ensure_ascii=False),
                    "err": new_err,
                    "rsn": new_reason,
                },
            )


def upgrade() -> None:
    op.add_column(
        "copilot_conversations",
        sa.Column(
            "turn_epoch",
            sa.Integer(),
            nullable=False,
            server_default=sa.text("1"),
        ),
    )
    op.add_column(
        "copilot_message_operations",
        sa.Column("base_turn_epoch", sa.Integer(), nullable=True),
    )

    # A-03: Convert pre-0013 unleased IN_PROGRESS rows explicitly to UNCERTAIN (NEVER retryable FAILED).
    op.execute(
        sa.text(
            """
            UPDATE copilot_message_operations
            SET status = 'UNCERTAIN',
                error_code = 'LEGACY_UNLEASED_IN_PROGRESS',
                error_detail = 'Migrated from pre-0013 unleased IN_PROGRESS; reconcile before retrying.'
            WHERE status = 'IN_PROGRESS'
              AND lease_owner IS NULL
              AND lease_expires_at IS NULL
            """
        )
    )

    # A-05: Idempotently scrub legacy Copilot free-text from shared tables (copilot_messages untouched).
    _scrub_legacy_copilot_shared_rows_sync(op.get_bind())


def downgrade() -> None:
    op.drop_column("copilot_message_operations", "base_turn_epoch")
    op.drop_column("copilot_conversations", "turn_epoch")
