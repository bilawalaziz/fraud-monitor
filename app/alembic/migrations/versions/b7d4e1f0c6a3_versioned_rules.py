"""versioned rules and label rule trace

Revision ID: b7d4e1f0c6a3
Revises: 8c3e2f6a1d57
Create Date: 2026-12-12 14:00:00

"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision: str = "b7d4e1f0c6a3"
down_revision: str | Sequence[str] | None = "8c3e2f6a1d57"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

APPEND_ONLY = ("rule_versions", "rulesets", "ruleset_rules", "activations")

# Frozen copy: a migration must not read app files.
SEED_RULES = [
    {
        "rule_id": "low_confidence",
        "version": 1,
        "severity": "warning",
        "when_expr": "prediction.confidence < model.threshold",
        "params": {},
        "reason": "Model confidence below the model's threshold",
        "author": "seed",
        "change_note": "Ported from the Python rule",
        "tests": [
            {
                "input": {"prediction": {"confidence": 0.3}, "model": {"threshold": 0.5}},
                "fires": True,
            },
            {
                "input": {"prediction": {"confidence": 0.5}, "model": {"threshold": 0.5}},
                "fires": False,
            },
        ],
    },
    {
        "rule_id": "high_amount_vip",
        "version": 1,
        "severity": "critical",
        "when_expr": "customer.is_vip && prediction.value > params.threshold",
        "params": {"threshold": 0.9},
        "reason": "VIP with predicted value above threshold",
        "author": "seed",
        "change_note": "Ported from the Python rule",
        "tests": [
            {"input": {"customer": {"is_vip": True}, "prediction": {"value": 0.95}}, "fires": True},
            {"input": {"customer": {"is_vip": True}, "prediction": {"value": 0.9}}, "fires": False},
            {
                "input": {"customer": {"is_vip": False}, "prediction": {"value": 0.95}},
                "fires": False,
            },
        ],
    },
]


def upgrade() -> None:
    now = sa.text("now()")
    rule_versions = op.create_table(
        "rule_versions",
        sa.Column("rule_id", sa.String(length=64), nullable=False),
        sa.Column("version", sa.Integer(), nullable=False),
        sa.Column("severity", sa.String(length=16), nullable=False),
        sa.Column("when_expr", sa.Text(), nullable=False),
        sa.Column("params", postgresql.JSONB(), nullable=False),
        sa.Column("reason", sa.Text(), nullable=False),
        sa.Column("author", sa.String(length=128), nullable=False),
        sa.Column("change_note", sa.Text(), nullable=False),
        sa.Column("tests", postgresql.JSONB(), nullable=False),
        sa.Column("published_at", sa.DateTime(timezone=True), server_default=now, nullable=False),
        sa.PrimaryKeyConstraint("rule_id", "version"),
    )
    rulesets = op.create_table(
        "rulesets",
        sa.Column("number", sa.Integer(), autoincrement=False, nullable=False),
        sa.Column("created_by", sa.String(length=128), nullable=False),
        sa.Column("note", sa.Text(), nullable=False),
        sa.Column("created_at", sa.DateTime(timezone=True), server_default=now, nullable=False),
        sa.PrimaryKeyConstraint("number"),
    )
    ruleset_rules = op.create_table(
        "ruleset_rules",
        sa.Column("ruleset", sa.Integer(), nullable=False),
        sa.Column("rule_id", sa.String(length=64), nullable=False),
        sa.Column("version", sa.Integer(), nullable=False),
        sa.Column("position", sa.Integer(), nullable=False),
        sa.ForeignKeyConstraint(["ruleset"], ["rulesets.number"]),
        sa.ForeignKeyConstraint(
            ["rule_id", "version"], ["rule_versions.rule_id", "rule_versions.version"]
        ),
        sa.PrimaryKeyConstraint("ruleset", "rule_id"),
    )
    activations = op.create_table(
        "activations",
        sa.Column("id", sa.BigInteger(), sa.Identity(), nullable=False),
        sa.Column("ruleset", sa.Integer(), nullable=False),
        sa.Column("mode", sa.String(length=8), nullable=False),
        sa.Column("activated_by", sa.String(length=128), nullable=False),
        sa.Column("note", sa.Text(), nullable=False),
        sa.Column("activated_at", sa.DateTime(timezone=True), server_default=now, nullable=False),
        sa.CheckConstraint("mode IN ('active', 'shadow')", name="ck_activation_mode"),
        sa.ForeignKeyConstraint(["ruleset"], ["rulesets.number"]),
        sa.PrimaryKeyConstraint("id"),
    )
    op.execute(
        "CREATE FUNCTION forbid_change() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN "
        "RAISE EXCEPTION '% rows are never changed once written', TG_TABLE_NAME; END $$"
    )
    for table in APPEND_ONLY:
        op.execute(
            f"CREATE TRIGGER {table}_append_only BEFORE UPDATE OR DELETE ON {table} "
            "FOR EACH ROW EXECUTE FUNCTION forbid_change()"
        )

    op.bulk_insert(rule_versions, SEED_RULES)
    op.bulk_insert(rulesets, [{"number": 1, "created_by": "seed", "note": "The Python rules"}])
    op.bulk_insert(
        ruleset_rules,
        [
            {"ruleset": 1, "rule_id": r["rule_id"], "version": r["version"], "position": i}
            for i, r in enumerate(SEED_RULES)
        ],
    )
    op.bulk_insert(
        activations,
        [{"ruleset": 1, "mode": "active", "activated_by": "seed", "note": "Initial rules"}],
    )

    op.add_column("review_labels", sa.Column("rule_trace", postgresql.JSONB(), nullable=True))


def downgrade() -> None:
    op.drop_column("review_labels", "rule_trace")
    for table in reversed(APPEND_ONLY):
        op.drop_table(table)
    op.execute("DROP FUNCTION forbid_change()")
