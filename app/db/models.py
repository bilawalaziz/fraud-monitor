import uuid
from datetime import datetime
from typing import Any

from sqlalchemy import (
    BigInteger,
    Boolean,
    CheckConstraint,
    DateTime,
    Float,
    ForeignKey,
    ForeignKeyConstraint,
    Identity,
    Index,
    Integer,
    String,
    Text,
    func,
)
from sqlalchemy.dialects.postgresql import JSONB, UUID
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column


class Base(DeclarativeBase):
    pass


class ModelMetaData(Base):
    __tablename__ = "model_metadata"

    model_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), primary_key=True, default=uuid.uuid4
    )
    model_name: Mapped[str] = mapped_column(String(50), nullable=False)
    version: Mapped[str] = mapped_column(String(20), nullable=False)
    threshold: Mapped[float] = mapped_column(Float, default=0.5)
    drift_baseline: Mapped[float] = mapped_column(Float, default=0.0)
    created_at: Mapped[datetime] = mapped_column(DateTime, default=datetime.now)


class CustomerProfile(Base):
    __tablename__ = "customer_profile"

    customer_id: Mapped[uuid.UUID] = mapped_column(
        UUID(as_uuid=True), primary_key=True, default=uuid.uuid4
    )
    user_longitude: Mapped[float] = mapped_column(Float)
    user_latitude: Mapped[float] = mapped_column(Float)
    # account_age_days: Mapped[int] = mapped_column(Integer)
    credit_score: Mapped[int] = mapped_column(Integer)
    is_vip: Mapped[bool] = mapped_column(Boolean, default=False)


class ReviewLabel(Base):
    """Each review's latest label; every version is in review_label_versions."""

    __tablename__ = "review_labels"
    __table_args__ = (
        Index("ix_review_labels_model_labelled", "model_id", "labelled_at"),
        Index("ix_review_labels_customer_labelled", "customer_id", "labelled_at"),
    )

    review_id: Mapped[str] = mapped_column(String(42), primary_key=True)
    schema_version: Mapped[int] = mapped_column(Integer)
    transaction_id: Mapped[str] = mapped_column(String(128))
    model_id: Mapped[str] = mapped_column(String(128))
    triage: Mapped[str] = mapped_column(String(16))
    selection: Mapped[str] = mapped_column(String(16))
    sample_probability: Mapped[float] = mapped_column(Float)
    failed_rules: Mapped[list[str]] = mapped_column(JSONB)
    rules_version: Mapped[str] = mapped_column(String(32))
    verdict: Mapped[str] = mapped_column(String(8))
    analyst: Mapped[str] = mapped_column(String(128))
    labelled_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    customer_id: Mapped[str | None] = mapped_column(String(128), nullable=True)
    amount: Mapped[float | None] = mapped_column(Float, nullable=True)
    currency: Mapped[str | None] = mapped_column(String(3), nullable=True)
    rule_trace: Mapped[dict[str, Any] | None] = mapped_column(JSONB, nullable=True)
    label_version: Mapped[int] = mapped_column(Integer, server_default="1")
    received_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now()
    )


class ReviewLabelVersion(Base):
    """A verdict and each correction of it, as they arrived."""

    __tablename__ = "review_label_versions"

    review_id: Mapped[str] = mapped_column(String(42), primary_key=True)
    label_version: Mapped[int] = mapped_column(Integer, primary_key=True)
    verdict: Mapped[str] = mapped_column(String(8))
    analyst: Mapped[str] = mapped_column(String(128))
    labelled_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    received_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now()
    )


class RuleVersionRow(Base):
    """A published rule version; a database trigger refuses updates and deletes."""

    __tablename__ = "rule_versions"

    rule_id: Mapped[str] = mapped_column(String(64), primary_key=True)
    version: Mapped[int] = mapped_column(Integer, primary_key=True)
    severity: Mapped[str] = mapped_column(String(16))
    when_expr: Mapped[str] = mapped_column(Text)
    params: Mapped[dict[str, Any]] = mapped_column(JSONB)
    reason: Mapped[str] = mapped_column(Text)
    author: Mapped[str] = mapped_column(String(128))
    change_note: Mapped[str] = mapped_column(Text)
    tests: Mapped[list[dict[str, Any]]] = mapped_column(JSONB)
    published_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now()
    )


class RulesetRow(Base):
    __tablename__ = "rulesets"

    number: Mapped[int] = mapped_column(Integer, primary_key=True)
    created_by: Mapped[str] = mapped_column(String(128))
    note: Mapped[str] = mapped_column(Text)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())


class RulesetRule(Base):
    __tablename__ = "ruleset_rules"
    __table_args__ = (
        ForeignKeyConstraint(
            ["rule_id", "version"], ["rule_versions.rule_id", "rule_versions.version"]
        ),
    )

    ruleset: Mapped[int] = mapped_column(ForeignKey("rulesets.number"), primary_key=True)
    rule_id: Mapped[str] = mapped_column(String(64), primary_key=True)
    version: Mapped[int] = mapped_column(Integer)
    position: Mapped[int] = mapped_column(Integer)


class Activation(Base):
    """Append-only: the newest row of a mode names the ruleset in that mode."""

    __tablename__ = "activations"
    __table_args__ = (CheckConstraint("mode IN ('active', 'shadow')", name="ck_activation_mode"),)

    id: Mapped[int] = mapped_column(BigInteger, Identity(), primary_key=True)
    ruleset: Mapped[int] = mapped_column(ForeignKey("rulesets.number"))
    mode: Mapped[str] = mapped_column(String(8))
    activated_by: Mapped[str] = mapped_column(String(128))
    note: Mapped[str] = mapped_column(Text)
    activated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now()
    )


class Backtest(Base):
    """Append-only: one replay of a ruleset over stored labels."""

    __tablename__ = "backtests"

    id: Mapped[int] = mapped_column(BigInteger, Identity(), primary_key=True)
    ruleset: Mapped[int] = mapped_column(ForeignKey("rulesets.number"), index=True)
    run_by: Mapped[str] = mapped_column(String(128))
    since: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    report: Mapped[dict[str, Any]] = mapped_column(JSONB)
    ran_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now())


class ShadowResult(Base):
    """Append-only: a shadow ruleset's decision beside the live one; it never reaches a case."""

    __tablename__ = "shadow_results"

    ruleset: Mapped[int] = mapped_column(ForeignKey("rulesets.number"), primary_key=True)
    model_id: Mapped[str] = mapped_column(String(128), primary_key=True)
    transaction_id: Mapped[str] = mapped_column(String(128), primary_key=True)
    live_ruleset: Mapped[int] = mapped_column(Integer)
    live_triage: Mapped[str] = mapped_column(String(16))
    shadow_triage: Mapped[str] = mapped_column(String(16))
    rules: Mapped[list[dict[str, Any]]] = mapped_column(JSONB)
    evaluated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now()
    )
