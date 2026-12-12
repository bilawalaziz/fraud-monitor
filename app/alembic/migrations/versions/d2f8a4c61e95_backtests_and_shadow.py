"""rule backtests and shadow results

Revision ID: d2f8a4c61e95
Revises: b7d4e1f0c6a3
Create Date: 2026-12-12 20:00:00

"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision: str = "d2f8a4c61e95"
down_revision: str | Sequence[str] | None = "b7d4e1f0c6a3"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

TABLES = ("backtests", "shadow_results")


def upgrade() -> None:
    now = sa.text("now()")
    op.create_table(
        "backtests",
        sa.Column("id", sa.BigInteger(), sa.Identity(), nullable=False),
        sa.Column("ruleset", sa.Integer(), nullable=False),
        sa.Column("run_by", sa.String(length=128), nullable=False),
        sa.Column("since", sa.DateTime(timezone=True), nullable=False),
        sa.Column("report", postgresql.JSONB(), nullable=False),
        sa.Column("ran_at", sa.DateTime(timezone=True), server_default=now, nullable=False),
        sa.ForeignKeyConstraint(["ruleset"], ["rulesets.number"]),
        sa.PrimaryKeyConstraint("id"),
    )
    op.create_index("ix_backtests_ruleset", "backtests", ["ruleset"])
    op.create_table(
        "shadow_results",
        sa.Column("ruleset", sa.Integer(), nullable=False),
        sa.Column("model_id", sa.String(length=128), nullable=False),
        sa.Column("transaction_id", sa.String(length=128), nullable=False),
        sa.Column("live_ruleset", sa.Integer(), nullable=False),
        sa.Column("live_triage", sa.String(length=16), nullable=False),
        sa.Column("shadow_triage", sa.String(length=16), nullable=False),
        sa.Column("rules", postgresql.JSONB(), nullable=False),
        sa.Column("evaluated_at", sa.DateTime(timezone=True), server_default=now, nullable=False),
        sa.ForeignKeyConstraint(["ruleset"], ["rulesets.number"]),
        sa.PrimaryKeyConstraint("ruleset", "model_id", "transaction_id"),
    )
    for table in TABLES:
        op.execute(
            f"CREATE TRIGGER {table}_append_only BEFORE UPDATE OR DELETE ON {table} "
            "FOR EACH ROW EXECUTE FUNCTION forbid_change()"
        )


def downgrade() -> None:
    op.drop_table("shadow_results")
    op.drop_index("ix_backtests_ruleset", table_name="backtests")
    op.drop_table("backtests")
