"""Add composite pagination indexes on incidents, trace_events, eval_runs, and eval_case_results.

Revision ID: 0007_pagination_indexes
Revises: 0006_agent_eval_tables
Create Date: 2026-12-04 16:55:00+08:00
"""

from __future__ import annotations

from alembic import op

revision = "0007_pagination_indexes"
down_revision = "0006_agent_eval_tables"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_index("ix_incidents_created_id", "incidents", ["created_at", "id"], unique=False)
    op.create_index("ix_trace_events_created_id", "trace_events", ["created_at", "id"], unique=False)
    op.create_index("ix_trace_events_incident_id_id", "trace_events", ["incident_id", "id"], unique=False)
    op.create_index("ix_eval_runs_created_id", "eval_runs", ["created_at", "id"], unique=False)
    op.create_index(
        "ix_eval_case_results_run_created_id",
        "eval_case_results",
        ["run_id", "created_at", "id"],
        unique=False,
    )


def downgrade() -> None:
    op.drop_index("ix_eval_case_results_run_created_id", table_name="eval_case_results")
    op.drop_index("ix_eval_runs_created_id", table_name="eval_runs")
    op.drop_index("ix_trace_events_incident_id_id", table_name="trace_events")
    op.drop_index("ix_trace_events_created_id", table_name="trace_events")
    op.drop_index("ix_incidents_created_id", table_name="incidents")
