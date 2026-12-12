"""label versions

Revision ID: e5a9c3d7f214
Revises: d2f8a4c61e95
Create Date: 2026-12-12 22:00:00

"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "e5a9c3d7f214"
down_revision: str | Sequence[str] | None = "d2f8a4c61e95"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.add_column(
        "review_labels",
        sa.Column("label_version", sa.Integer(), server_default="1", nullable=False),
    )
    op.create_table(
        "review_label_versions",
        sa.Column("review_id", sa.String(length=42), nullable=False),
        sa.Column("label_version", sa.Integer(), nullable=False),
        sa.Column("verdict", sa.String(length=8), nullable=False),
        sa.Column("analyst", sa.String(length=128), nullable=False),
        sa.Column("labelled_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column(
            "received_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.PrimaryKeyConstraint("review_id", "label_version"),
    )
    op.execute(
        "INSERT INTO review_label_versions"
        " (review_id, label_version, verdict, analyst, labelled_at, received_at)"
        " SELECT review_id, 1, verdict, analyst, labelled_at, received_at FROM review_labels"
    )


def downgrade() -> None:
    op.drop_table("review_label_versions")
    op.drop_column("review_labels", "label_version")
