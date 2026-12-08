from dataclasses import dataclass
from datetime import datetime
from enum import StrEnum
from typing import Literal

from pydantic import BaseModel, Field

from app.contracts.review import Selection
from app.rules.triage import Triage
from app.workflow.state import PredictionMessage, RuleResult

__all__ = [
    "Assessment",
    "Case",
    "KafkaRecord",
    "StartOutcome",
    "Submission",
    "Transaction",
    "Triage",
]


class Transaction(PredictionMessage):
    transaction_id: str = Field(pattern=r"^[!-~]{1,128}$")
    amount: float | None = Field(default=None, ge=0)
    currency: str | None = Field(default=None, pattern=r"^[A-Z]{3}$")


class Submission(Transaction):
    """A transaction submitted through the API, where the amount is required."""

    amount: float = Field(ge=0)
    currency: str = Field(default="EUR", pattern=r"^[A-Z]{3}$")


class Assessment(BaseModel):
    review_id: str
    payload_hash: str
    transaction: Transaction
    triage: Triage
    failed_rules: list[RuleResult] = []
    selection: Selection = Selection.FLAGGED
    sample_probability: float = 1.0
    rules_version: str
    context_source: Literal["snapshot", "lookup"]


class Case(BaseModel):
    """One review case per review id."""

    case_id: str
    payload_hash: str
    transaction_id: str
    model_id: str
    customer_id: str
    amount: float | None = None
    currency: str | None = None
    triage: Triage
    failed_rules: list[RuleResult] = []
    selection: Selection = Selection.FLAGGED
    sample_probability: float = 1.0
    rules_version: str
    context_source: Literal["snapshot", "lookup"]
    created_at: datetime


class StartOutcome(StrEnum):
    STARTED = "STARTED"
    DUPLICATE = "DUPLICATE"
    CONFLICT = "CONFLICT"


@dataclass(frozen=True)
class KafkaRecord:
    topic: str
    partition: int
    offset: int
    value: bytes
