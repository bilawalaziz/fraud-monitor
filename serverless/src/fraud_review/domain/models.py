"""Domain models for the serverless review workflow."""

from datetime import datetime
from enum import StrEnum

from pydantic import BaseModel, Field

from app.workflow.state import PredictionMessage, RuleResult


class Decision(StrEnum):
    APPROVE = "APPROVE"
    REVIEW = "REVIEW"
    BLOCK = "BLOCK"


class Transaction(PredictionMessage):
    """The existing prediction message plus the money involved.

    transaction_id also names the Step Functions execution and the case, so it is limited to
    the characters and length an execution name allows.
    """

    transaction_id: str = Field(pattern=r"^[A-Za-z0-9_-]{1,80}$")
    amount: float = Field(ge=0)
    currency: str = Field(default="EUR", pattern=r"^[A-Z]{3}$")


class Assessment(BaseModel):
    """The result of scoring one transaction against the rules."""

    transaction: Transaction
    decision: Decision
    failed_rules: list[RuleResult] = []


class Case(BaseModel):
    """A stored review case. One per transaction: case_id is the transaction id."""

    case_id: str
    model_id: str
    customer_id: str
    amount: float
    currency: str
    decision: Decision
    failed_rules: list[RuleResult] = []
    created_at: datetime
