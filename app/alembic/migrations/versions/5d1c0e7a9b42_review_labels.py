"""review labels

Revision ID: 5d1c0e7a9b42
Revises: af9f15a147b2
Create Date: 2026-12-09 10:00:00

"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision: str = "5d1c0e7a9b42"
down_revision: str | Sequence[str] | None = "af9f15a147b2"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.create_table(
        "review_labels",
        sa.Column("review_id", sa.String(length=42), nullable=False),
        sa.Column("schema_version", sa.Integer(), nullable=False),
        sa.Column("transaction_id", sa.String(length=128), nullable=False),
        sa.Column("model_id", sa.String(length=128), nullable=False),
        sa.Column("triage", sa.String(length=16), nullable=False),
        sa.Column("selection", sa.String(length=16), nullable=False),
        sa.Column("sample_probability", sa.Float(), nullable=False),
        sa.Column("failed_rules", postgresql.JSONB(), nullable=False),
        sa.Column("rules_version", sa.String(length=32), nullable=False),
        sa.Column("verdict", sa.String(length=8), nullable=False),
        sa.Column("analyst", sa.String(length=128), nullable=False),
        sa.Column("labelled_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column(
            "received_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.PrimaryKeyConstraint("review_id"),
        sa.CheckConstraint("sample_probability > 0 AND sample_probability <= 1"),
        sa.CheckConstraint("verdict IN ('FRAUD', 'LEGIT')"),
    )
    op.create_index("ix_review_labels_model_labelled", "review_labels", ["model_id", "labelled_at"])


def downgrade() -> None:
    op.drop_index("ix_review_labels_model_labelled", table_name="review_labels")
    op.drop_table("review_labels")
