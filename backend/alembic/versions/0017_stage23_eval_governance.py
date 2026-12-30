"""Stage 2.3 eval governance persistence: team scope, version lineage, prediction snapshots, and idempotent runner keys.

Revision ID: 0017_stage23_eval_governance
Revises: 0016_stage22_agent_harness
Create Date: 2026-12-29

Compatibility notes:
- Strictly additive on `eval_runs` and `eval_case_results` (0001..0016 untouched).
- Legacy rows preserve `team_id=NULL` (NEVER auto-assigned to any team or current actor).
- Legacy version/lineage columns default to `UNKNOWN` so historical runs are never falsified.
"""

from __future__ import annotations

from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa
from sqlalchemy.dialects import postgresql

revision: str = "0017_stage23_eval_governance"
down_revision: Union[str, None] = "0016_stage22_agent_harness"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    # --- eval_runs ---
    op.add_column("eval_runs", sa.Column("team_id", sa.String(length=128), nullable=True))
    op.add_column("eval_runs", sa.Column("dataset_hash", sa.String(length=64), nullable=True))
    op.add_column(
        "eval_runs",
        sa.Column("execution_mode", sa.String(length=32), nullable=False, server_default="UNKNOWN"),
    )
    op.add_column(
        "eval_runs",
        sa.Column("provider", sa.String(length=64), nullable=False, server_default="UNKNOWN"),
    )
    op.add_column(
        "eval_runs",
        sa.Column("model_config_version", sa.String(length=64), nullable=False, server_default="UNKNOWN"),
    )
    op.add_column(
        "eval_runs",
        sa.Column("scorer_version", sa.String(length=64), nullable=False, server_default="UNKNOWN"),
    )
    op.add_column(
        "eval_runs",
        sa.Column("taxonomy_version", sa.String(length=64), nullable=False, server_default="UNKNOWN"),
    )
    op.add_column(
        "eval_runs",
        sa.Column("gate_config_version", sa.String(length=64), nullable=False, server_default="UNKNOWN"),
    )
    op.add_column(
        "eval_runs",
        sa.Column(
            "sampling_config",
            postgresql.JSONB(astext_type=sa.Text()),
            nullable=False,
            server_default=sa.text("'{}'::jsonb"),
        ),
    )
    op.add_column("eval_runs", sa.Column("run_key", sa.String(length=128), nullable=True))
    op.create_index("ix_eval_runs_team_created_id", "eval_runs", ["team_id", "created_at", "id"])
    op.create_index(
        "uq_eval_runs_team_run_key",
        "eval_runs",
        ["team_id", "run_key"],
        unique=True,
        postgresql_where=sa.text("run_key IS NOT NULL"),
    )

    # --- eval_case_results ---
    op.add_column("eval_case_results", sa.Column("team_id", sa.String(length=128), nullable=True))
    op.add_column("eval_case_results", sa.Column("raw_prediction", sa.Text(), nullable=True))
    op.add_column(
        "eval_case_results", sa.Column("canonical_prediction", sa.String(length=128), nullable=True)
    )
    op.add_column(
        "eval_case_results",
        sa.Column(
            "effective_evidence_snapshot",
            postgresql.JSONB(astext_type=sa.Text()),
            nullable=False,
            server_default=sa.text("'{}'::jsonb"),
        ),
    )
    op.add_column(
        "eval_case_results",
        sa.Column(
            "trace_summary",
            postgresql.JSONB(astext_type=sa.Text()),
            nullable=False,
            server_default=sa.text("'[]'::jsonb"),
        ),
    )
    op.add_column(
        "eval_case_results",
        sa.Column("attempt_number", sa.Integer(), nullable=False, server_default="1"),
    )
    op.create_unique_constraint(
        "uq_eval_case_results_run_incident",
        "eval_case_results",
        ["run_id", "incident_id"],
    )


def downgrade() -> None:
    op.drop_constraint("uq_eval_case_results_run_incident", "eval_case_results", type_="unique")
    for col in (
        "attempt_number",
        "trace_summary",
        "effective_evidence_snapshot",
        "canonical_prediction",
        "raw_prediction",
        "team_id",
    ):
        op.drop_column("eval_case_results", col)

    op.drop_index("uq_eval_runs_team_run_key", table_name="eval_runs")
    op.drop_index("ix_eval_runs_team_created_id", table_name="eval_runs")
    for col in (
        "run_key",
        "sampling_config",
        "gate_config_version",
        "taxonomy_version",
        "scorer_version",
        "model_config_version",
        "provider",
        "execution_mode",
        "dataset_hash",
        "team_id",
    ):
        op.drop_column("eval_runs", col)
