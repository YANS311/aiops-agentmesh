"""Add eval_runs and eval_case_results tables for Phase 10.1 AgentEval.

Revision ID: 0006_agent_eval_tables
Revises: 0005_outbox_task_dlq_fields
Create Date: 2026-12-02 12:35:00+08:00
"""

from __future__ import annotations

from alembic import op
import sqlalchemy as sa
from sqlalchemy.dialects import postgresql

revision = "0006_agent_eval_tables"
down_revision = "0005_outbox_task_dlq_fields"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_table(
        "eval_runs",
        sa.Column("id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("name", sa.String(length=255), nullable=False),
        sa.Column("model_tag", sa.String(length=128), nullable=False),
        sa.Column("prompt_version", sa.String(length=64), nullable=False),
        sa.Column("status", sa.String(length=32), nullable=False),
        sa.Column("incident_ids", postgresql.JSONB(astext_type=sa.Text()), nullable=False),
        sa.Column("ground_truths", postgresql.JSONB(astext_type=sa.Text()), nullable=False),
        sa.Column("summary_metrics", postgresql.JSONB(astext_type=sa.Text()), nullable=False),
        sa.Column("error_message", sa.Text(), nullable=True),
        sa.Column("created_by", sa.String(length=128), nullable=True),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.Column("completed_at", sa.DateTime(timezone=True), nullable=True),
        sa.PrimaryKeyConstraint("id"),
    )
    op.create_index("ix_eval_runs_status", "eval_runs", ["status"], unique=False)
    op.create_index(
        "ix_eval_runs_pending_partial",
        "eval_runs",
        ["created_at"],
        unique=False,
        postgresql_where=sa.text("status = 'PENDING'"),
    )

    op.create_table(
        "eval_case_results",
        sa.Column("id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("run_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("incident_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("rule_score", sa.Float(), nullable=False),
        sa.Column("judge_score", sa.Float(), nullable=False),
        sa.Column("overall_score", sa.Float(), nullable=False),
        sa.Column("qcp_metrics", postgresql.JSONB(astext_type=sa.Text()), nullable=False),
        sa.Column("failure_category", sa.String(length=64), nullable=False),
        sa.Column("rule_breakdown", postgresql.JSONB(astext_type=sa.Text()), nullable=False),
        sa.Column("judge_rationale", postgresql.JSONB(astext_type=sa.Text()), nullable=False),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.ForeignKeyConstraint(["incident_id"], ["incidents.id"], ondelete="CASCADE"),
        sa.ForeignKeyConstraint(["run_id"], ["eval_runs.id"], ondelete="CASCADE"),
        sa.PrimaryKeyConstraint("id"),
    )
    op.create_index("ix_eval_case_results_run_id", "eval_case_results", ["run_id"], unique=False)
    op.create_index(
        "ix_eval_case_results_incident_id", "eval_case_results", ["incident_id"], unique=False
    )


def downgrade() -> None:
    op.drop_index("ix_eval_case_results_incident_id", table_name="eval_case_results")
    op.drop_index("ix_eval_case_results_run_id", table_name="eval_case_results")
    op.drop_table("eval_case_results")
    op.drop_index("ix_eval_runs_pending_partial", table_name="eval_runs")
    op.drop_index("ix_eval_runs_status", table_name="eval_runs")
    op.drop_table("eval_runs")
