"""Stage 2.2 Agent Harness persistence: CaseSpec, L1-L4 structured results, Judge/Gate statuses, and Usage Telemetry.

Revision ID: 0016_stage22_agent_harness
Revises: 0015_copilot_legacy_compat
Create Date: 2026-12-29

Compatibility notes:
- Strictly additive on `eval_runs` and `eval_case_results` (0001..0015 untouched).
- Legacy rows receive explicit `UNKNOWN` statuses and empty JSON objects `{}` so no historical
  evaluation result is ever fabricated or silently marked passed.
- `eval_case_results.judge_score` becomes nullable to represent `EVALUATION_UNAVAILABLE` honestly
  without substituting fake fallback scores.
"""

from __future__ import annotations

from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa
from sqlalchemy.dialects import postgresql

revision: str = "0016_stage22_agent_harness"
down_revision: Union[str, None] = "0015_copilot_legacy_compat"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None

_GATE_STATUS_CHECK = (
    "gate_status IN ('GATE_PASS', 'GATE_FAIL', 'NOT_EVALUATED', 'EVALUATION_UNAVAILABLE', 'UNKNOWN')"
)
_EVAL_STATUS_CHECK = (
    "evaluation_status IN ('EVALUATED', 'UNLABELED_HISTORICAL', 'NOT_EXECUTED', 'EVALUATION_UNAVAILABLE', 'UNKNOWN')"
)
_JUDGE_STATUS_CHECK = (
    "judge_status IN ('LIVE_JUDGE', 'MOCK_JUDGE', 'EVALUATION_UNAVAILABLE', 'NOT_REQUESTED', 'UNKNOWN')"
)


def upgrade() -> None:
    op.add_column(
        "eval_runs",
        sa.Column("execution_track", sa.String(length=64), nullable=False, server_default="UNKNOWN"),
    )
    op.add_column(
        "eval_runs",
        sa.Column("dataset_version", sa.String(length=64), nullable=True),
    )
    op.add_column(
        "eval_runs",
        sa.Column(
            "case_specs",
            postgresql.JSONB(astext_type=sa.Text()),
            nullable=False,
            server_default=sa.text("'{}'::jsonb"),
        ),
    )
    op.add_column(
        "eval_runs",
        sa.Column("gate_status", sa.String(length=32), nullable=False, server_default="UNKNOWN"),
    )
    op.add_column(
        "eval_runs",
        sa.Column(
            "harness_summary",
            postgresql.JSONB(astext_type=sa.Text()),
            nullable=False,
            server_default=sa.text("'{}'::jsonb"),
        ),
    )
    op.create_check_constraint("ck_eval_runs_gate_status", "eval_runs", _GATE_STATUS_CHECK)

    op.alter_column(
        "eval_case_results",
        "judge_score",
        existing_type=sa.Float(),
        nullable=True,
    )
    op.add_column(
        "eval_case_results",
        sa.Column("case_id", sa.String(length=128), nullable=True),
    )
    op.add_column(
        "eval_case_results",
        sa.Column("evaluation_status", sa.String(length=32), nullable=False, server_default="UNKNOWN"),
    )
    op.add_column(
        "eval_case_results",
        sa.Column("judge_status", sa.String(length=32), nullable=False, server_default="UNKNOWN"),
    )
    op.add_column(
        "eval_case_results",
        sa.Column("gate_status", sa.String(length=32), nullable=False, server_default="UNKNOWN"),
    )
    for col in (
        "case_spec",
        "l1_assertions",
        "l2_groundedness",
        "l3_trajectory",
        "usage_telemetry",
        "l4_gate",
    ):
        op.add_column(
            "eval_case_results",
            sa.Column(
                col,
                postgresql.JSONB(astext_type=sa.Text()),
                nullable=False,
                server_default=sa.text("'{}'::jsonb"),
            ),
        )
    op.create_check_constraint(
        "ck_eval_case_results_evaluation_status", "eval_case_results", _EVAL_STATUS_CHECK
    )
    op.create_check_constraint(
        "ck_eval_case_results_judge_status", "eval_case_results", _JUDGE_STATUS_CHECK
    )
    op.create_check_constraint(
        "ck_eval_case_results_gate_status", "eval_case_results", _GATE_STATUS_CHECK
    )


def downgrade() -> None:
    op.drop_constraint("ck_eval_case_results_gate_status", "eval_case_results", type_="check")
    op.drop_constraint("ck_eval_case_results_judge_status", "eval_case_results", type_="check")
    op.drop_constraint("ck_eval_case_results_evaluation_status", "eval_case_results", type_="check")
    for col in (
        "l4_gate",
        "usage_telemetry",
        "l3_trajectory",
        "l2_groundedness",
        "l1_assertions",
        "case_spec",
        "gate_status",
        "judge_status",
        "evaluation_status",
        "case_id",
    ):
        op.drop_column("eval_case_results", col)
    # Restore non-null judge_score cleanly only where null rows are absent; fill 0.0 only on downgrade safety
    op.execute(sa.text("UPDATE eval_case_results SET judge_score = 0.0 WHERE judge_score IS NULL"))
    op.alter_column(
        "eval_case_results",
        "judge_score",
        existing_type=sa.Float(),
        nullable=False,
    )

    op.drop_constraint("ck_eval_runs_gate_status", "eval_runs", type_="check")
    for col in (
        "harness_summary",
        "gate_status",
        "case_specs",
        "dataset_version",
        "execution_track",
    ):
        op.drop_column("eval_runs", col)
