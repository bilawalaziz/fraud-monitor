from datetime import datetime
from enum import StrEnum

from pydantic import BaseModel, Field

from app.workflow.state import PredictionMessage, RuleResult


class Decision(StrEnum):
    APPROVE = "APPROVE"
    REVIEW = "REVIEW"
    BLOCK = "BLOCK"


class Transaction(PredictionMessage):
    """A prediction plus its amount; the id is also the execution name and case id."""

    transaction_id: str = Field(pattern=r"^[A-Za-z0-9_-]{1,80}$")
    amount: float = Field(ge=0)
    currency: str = Field(default="EUR", pattern=r"^[A-Z]{3}$")


class Assessment(BaseModel):
    transaction: Transaction
    decision: Decision
    failed_rules: list[RuleResult] = []


class Case(BaseModel):
    """One review case per transaction."""

    case_id: str
    model_id: str
    customer_id: str
    amount: float
    currency: str
    decision: Decision
    failed_rules: list[RuleResult] = []
    created_at: datetime
