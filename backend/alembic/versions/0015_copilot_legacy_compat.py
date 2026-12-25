"""Legacy 0012 compatibility, unleased IN_PROGRESS convergence, and conversation turn_epoch.

Revision ID: 0015_copilot_legacy_compat
Revises: 0014_copilot_conv_idem_ver
Create Date: 2026-12-24

Note on reversibility (D-02):
- Schema columns (`copilot_conversations.turn_epoch`, `copilot_message_operations.base_turn_epoch`)
  are dropped by `downgrade()` AFTER snapshotting existing values into
  `copilot_epoch_downgrade_backup`. Re-running `upgrade()` restores those values
  and drops the backup table, preserving CAS epochs across downgrade -> re-upgrade.
- Security data convergence (`IN_PROGRESS` missing `lease_owner` or `lease_expires_at`
  -> `UNCERTAIN`) and idempotent scrubbing of legacy Copilot free-text in shared tables
  (`incidents`, `trace_events`, `outbox_events`, `agent_tasks`) are intentionally
  irreversible. Private `copilot_messages` rows are never modified.
"""

from __future__ import annotations

import json
import os
from pathlib import Path
from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa

revision: str = "0015_copilot_legacy_compat"
down_revision: Union[str, None] = "0014_copilot_conv_idem_ver"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None

_SCRUB_BATCH_SIZE = 500


def _resolve_skills_dir() -> Path:
    env_dir = os.environ.get("SKILLS_DIR", "").strip()
    if env_dir:
        return Path(env_dir)
    from app.config import get_settings

    return Path(get_settings().skills_dir)


def _scrub_legacy_copilot_shared_rows_sync(conn: sa.engine.Connection) -> None:
    """Idempotently scrub legacy Copilot free-text from shared tables in bounded batches (R-06)."""
    from app.copilot.redaction import (
        TrustedRoutingAllowlist,
        _strip_forbidden_recursive,
        project_copilot_blackboard,
        project_copilot_outbox_payload,
        project_copilot_shared_payload,
        project_copilot_trace_fields,
        redact_copilot_dlq_error,
        redact_copilot_text,
    )
    from app.skills.loader import SkillRegistry

    # Fail loudly if local Runbook skills cannot be loaded so legitimate suggested_skill values
    # are NEVER silently erased during migration.
    skills_dir = _resolve_skills_dir()
    local_skills = frozenset(
        s.skill_id for s in SkillRegistry(skills_dir).list_skills() if s.skill_id
    )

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

    allowlist = TrustedRoutingAllowlist(peer_skills=peer_skills, local_skills=local_skills)

    # Filtered SQL query identifying BOTH keyed/source-tagged Copilot incidents AND
    # legacy 0010 FK-linked incidents (source='natural_language', idempotency_key IS NULL).
    candidate_id_rows = conn.execute(
        sa.text(
            """
            SELECT i.id
            FROM incidents i
            WHERE lower(COALESCE(i.idempotency_key, '')) LIKE 'copilot:%'
               OR i.alert_payload->>'source' = 'copilot_readonly'
               OR i.blackboard->'nl_intent'->>'source' = 'copilot_readonly'
               OR EXISTS (
                    SELECT 1 FROM copilot_conversations c WHERE c.active_incident_id = i.id
               )
               OR EXISTS (
                    SELECT 1 FROM copilot_messages m WHERE m.incident_id = i.id
               )
               OR EXISTS (
                    SELECT 1 FROM copilot_message_operations o WHERE o.incident_id = i.id
               )
            ORDER BY i.id ASC
            """
        )
    ).scalars().all()
    copilot_inc_ids = [str(inc_id) for inc_id in candidate_id_rows]
    if not copilot_inc_ids:
        return

    for start in range(0, len(copilot_inc_ids), _SCRUB_BATCH_SIZE):
        chunk = copilot_inc_ids[start : start + _SCRUB_BATCH_SIZE]

        inc_rows = conn.execute(
            sa.text(
                "SELECT id, severity, service_name, fault_type, title, alert_payload, blackboard "
                "FROM incidents WHERE id = ANY(CAST(:ids AS uuid[]))"
            ),
            {"ids": chunk},
        ).all()
        for inc_id, severity, service_name, fault_type, title, alert_payload, blackboard in inc_rows:
            ap = alert_payload if isinstance(alert_payload, dict) else {}
            bb = blackboard if isinstance(blackboard, dict) else {}
            was_0010_nl = ap.get("source") == "natural_language" or "nl_query" in ap or (
                isinstance(bb.get("nl_intent"), dict)
                and ("query" in bb["nl_intent"] or "parsed_summary" in bb["nl_intent"])
            )

            new_ap = project_copilot_shared_payload(ap, allowlist=allowlist)
            if was_0010_nl or not new_ap.get("source"):
                new_ap["source"] = "copilot_readonly"
            new_ap["legacy_sanitized"] = True

            new_bb = project_copilot_blackboard(bb, allowlist=allowlist)
            if isinstance(new_bb.get("nl_intent"), dict):
                if was_0010_nl or not new_bb["nl_intent"].get("source"):
                    new_bb["nl_intent"]["source"] = "copilot_readonly"
                new_bb["nl_intent"]["legacy_sanitized"] = True

            orig_title = title or ""
            if was_0010_nl:
                rb = str(new_ap.get("runbook_title") or new_ap.get("matched_runbook") or fault_type)
                new_title = (
                    new_ap.get("shared_title")
                    or f"[{severity}] {rb} on {service_name} ({fault_type})"
                )[:180]
            else:
                new_title = redact_copilot_text(orig_title) or orig_title

            if new_title != orig_title or new_ap != ap or new_bb != bb:
                conn.execute(
                    sa.text(
                        "UPDATE incidents "
                        "SET title = :title, alert_payload = CAST(:ap AS jsonb), blackboard = CAST(:bb AS jsonb) "
                        "WHERE id = :id"
                    ),
                    {
                        "id": str(inc_id),
                        "title": new_title,
                        "ap": json.dumps(new_ap, ensure_ascii=False),
                        "bb": json.dumps(new_bb, ensure_ascii=False),
                    },
                )

        trace_rows = conn.execute(
            sa.text(
                "SELECT id, event_type, summary, payload FROM trace_events "
                "WHERE incident_id = ANY(CAST(:ids AS uuid[]))"
            ),
            {"ids": chunk},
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
            {"ids": chunk},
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

        task_rows = conn.execute(
            sa.text(
                "SELECT id, input_payload, error_message, dead_letter_reason FROM agent_tasks "
                "WHERE incident_id = ANY(CAST(:ids AS uuid[]))"
            ),
            {"ids": chunk},
        ).all()
        for task_id, input_payload, error_message, dead_letter_reason in task_rows:
            inp = input_payload if isinstance(input_payload, dict) else {}
            new_inp = _strip_forbidden_recursive(inp)
            new_err = redact_copilot_text(error_message)
            new_dlq = redact_copilot_text(dead_letter_reason)
            if new_inp != inp or new_err != error_message or new_dlq != dead_letter_reason:
                conn.execute(
                    sa.text(
                        "UPDATE agent_tasks "
                        "SET input_payload = CAST(:inp AS jsonb), error_message = :err, dead_letter_reason = :dlq "
                        "WHERE id = :id"
                    ),
                    {
                        "id": str(task_id),
                        "inp": json.dumps(new_inp, ensure_ascii=False),
                        "err": new_err,
                        "dlq": new_dlq,
                    },
                )


def _restore_epochs_if_backup_exists_sync(conn: sa.engine.Connection) -> None:
    reg = conn.execute(
        sa.text("SELECT to_regclass(current_schema() || '.copilot_epoch_downgrade_backup')")
    ).scalar_one()
    if reg is None:
        return
    conn.execute(
        sa.text(
            """
            UPDATE copilot_conversations c
            SET turn_epoch = b.epoch_value
            FROM copilot_epoch_downgrade_backup b
            WHERE b.entity_type = 'conversation'
              AND b.entity_key = c.id::text
            """
        )
    )
    conn.execute(
        sa.text(
            """
            UPDATE copilot_message_operations o
            SET base_turn_epoch = b.epoch_value
            FROM copilot_epoch_downgrade_backup b
            WHERE b.entity_type = 'operation'
              AND b.entity_key = o.id::text
            """
        )
    )
    conn.execute(sa.text("DROP TABLE copilot_epoch_downgrade_backup"))


def upgrade() -> None:
    conn = op.get_bind()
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

    # D-02: Restore previously snapshotted turn_epoch / base_turn_epoch after downgrade -> upgrade.
    _restore_epochs_if_backup_exists_sync(conn)

    # A-03 / R-06: Convert pre-0013 or partial-null unleased IN_PROGRESS rows explicitly to UNCERTAIN.
    op.execute(
        sa.text(
            """
            UPDATE copilot_message_operations
            SET status = 'UNCERTAIN',
                error_code = 'LEGACY_UNLEASED_IN_PROGRESS',
                error_detail = 'Migrated from unleased or partial-lease IN_PROGRESS; reconcile before retrying.',
                updated_at = now()
            WHERE status = 'IN_PROGRESS'
              AND (lease_owner IS NULL OR lease_expires_at IS NULL)
            """
        )
    )

    # A-05 / R-06: Idempotently scrub legacy Copilot free-text from shared tables (copilot_messages untouched).
    _scrub_legacy_copilot_shared_rows_sync(conn)


def downgrade() -> None:
    # D-02: Snapshot epoch values before dropping columns so a subsequent upgrade preserves CAS safety.
    op.execute(
        sa.text(
            """
            CREATE TABLE IF NOT EXISTS copilot_epoch_downgrade_backup (
                entity_type VARCHAR(16) NOT NULL,
                entity_key VARCHAR(64) NOT NULL,
                epoch_value INTEGER NOT NULL,
                saved_at TIMESTAMPTZ NOT NULL DEFAULT now(),
                PRIMARY KEY (entity_type, entity_key)
            )
            """
        )
    )
    op.execute(
        sa.text(
            """
            INSERT INTO copilot_epoch_downgrade_backup (entity_type, entity_key, epoch_value, saved_at)
            SELECT 'conversation', id::text, turn_epoch, now()
            FROM copilot_conversations
            ON CONFLICT (entity_type, entity_key)
            DO UPDATE SET epoch_value = EXCLUDED.epoch_value, saved_at = EXCLUDED.saved_at
            """
        )
    )
    op.execute(
        sa.text(
            """
            INSERT INTO copilot_epoch_downgrade_backup (entity_type, entity_key, epoch_value, saved_at)
            SELECT 'operation', id::text, base_turn_epoch, now()
            FROM copilot_message_operations
            WHERE base_turn_epoch IS NOT NULL
            ON CONFLICT (entity_type, entity_key)
            DO UPDATE SET epoch_value = EXCLUDED.epoch_value, saved_at = EXCLUDED.saved_at
            """
        )
    )
    op.drop_column("copilot_message_operations", "base_turn_epoch")
    op.drop_column("copilot_conversations", "turn_epoch")
