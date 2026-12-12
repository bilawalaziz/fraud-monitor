"""label customer and amount

Revision ID: 8c3e2f6a1d57
Revises: 5d1c0e7a9b42
Create Date: 2026-12-12 10:00:00

"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "8c3e2f6a1d57"
down_revision: str | Sequence[str] | None = "5d1c0e7a9b42"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.add_column("review_labels", sa.Column("customer_id", sa.String(length=128), nullable=True))
    op.add_column("review_labels", sa.Column("amount", sa.Float(), nullable=True))
    op.add_column("review_labels", sa.Column("currency", sa.String(length=3), nullable=True))
    op.create_index(
        "ix_review_labels_customer_labelled", "review_labels", ["customer_id", "labelled_at"]
    )


def downgrade() -> None:
    op.drop_index("ix_review_labels_customer_labelled", table_name="review_labels")
    op.drop_column("review_labels", "currency")
    op.drop_column("review_labels", "amount")
    op.drop_column("review_labels", "customer_id")
