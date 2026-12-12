import uuid
from datetime import datetime

from sqlalchemy import Boolean, DateTime, Float, Index, Integer, String, func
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
    """One analyst verdict per review, as received from the review workflow."""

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
    received_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now()
    )
