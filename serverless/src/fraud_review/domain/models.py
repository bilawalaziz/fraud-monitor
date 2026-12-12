from dataclasses import dataclass
from datetime import datetime
from enum import StrEnum
from typing import Literal

from pydantic import BaseModel, Field

from app.contracts.review import ID_PATTERN, Selection, Verdict
from app.rules.triage import Triage
from app.workflow.state import PredictionMessage, RuleResult, RuleTrace

__all__ = [
    "OPEN_STATUSES",
    "Assessment",
    "Case",
    "CaseStatus",
    "ClaimOutcome",
    "CorrectOutcome",
    "DeadLetter",
    "Decision",
    "Stage",
    "SubmitOutcome",
    "KafkaRecord",
    "StartOutcome",
    "Submission",
    "Transaction",
    "Triage",
    "Verdict",
]

Stage = Literal["analyst", "escalation"]


class CaseStatus(StrEnum):
    NEW = "NEW"
    CLEARED = "CLEARED"
    AWAITING_VERDICT = "AWAITING_VERDICT"
    ESCALATED = "ESCALATED"
    DECIDED = "DECIDED"
    UNRESOLVED = "UNRESOLVED"


OPEN_STATUSES = frozenset({CaseStatus.AWAITING_VERDICT, CaseStatus.ESCALATED})


class Transaction(PredictionMessage):
    transaction_id: str = Field(pattern=ID_PATTERN)
    model_id: str = Field(pattern=ID_PATTERN)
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
    rule_trace: RuleTrace | None = None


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
    status: CaseStatus = CaseStatus.NEW
    version: int = 1
    stage: Stage | None = None
    due_at: datetime | None = None
    submission_id: str | None = None
    submission_by: str | None = None
    submitted_at: datetime | None = None
    delivered_at: datetime | None = None
    verdict: Verdict | None = None
    analyst: str | None = None
    note: str | None = None
    decided_at: datetime | None = None
    unresolved_at: datetime | None = None
    run_name: str | None = None
    rule_trace: RuleTrace | None = None
    claimed_by: str | None = None
    claim_expires_at: datetime | None = None
    label_version: int = 1
    correction_id: str | None = None


class Decision(BaseModel):
    """The analyst's verdict, sent to the waiting run as the task output."""

    verdict: Verdict
    note: str = Field(default="", max_length=1000)
    analyst: str
    decided_at: datetime
    submission_id: str


class SubmitOutcome(StrEnum):
    ACCEPTED = "ACCEPTED"
    ALREADY_RECORDED = "ALREADY_RECORDED"
    NOT_FOUND = "NOT_FOUND"
    NOT_OPEN = "NOT_OPEN"
    NOT_CLAIMED = "NOT_CLAIMED"
    IN_PROGRESS = "IN_PROGRESS"
    CLOSED = "CLOSED"


class ClaimOutcome(StrEnum):
    CLAIMED = "CLAIMED"
    RELEASED = "RELEASED"
    HELD_BY_OTHER = "HELD_BY_OTHER"
    NOT_HELD = "NOT_HELD"
    NOT_OPEN = "NOT_OPEN"
    NOT_FOUND = "NOT_FOUND"


class CorrectOutcome(StrEnum):
    CORRECTED = "CORRECTED"
    ALREADY_RECORDED = "ALREADY_RECORDED"
    NOT_FOUND = "NOT_FOUND"
    NOT_DECIDED = "NOT_DECIDED"
    SAME_VERDICT = "SAME_VERDICT"
    CHANGED = "CHANGED"


class StartOutcome(StrEnum):
    STARTED = "STARTED"
    DUPLICATE = "DUPLICATE"
    CONFLICT = "CONFLICT"


@dataclass(frozen=True)
class DeadLetter:
    message_id: str
    receipt: str
    body: str


@dataclass(frozen=True)
class KafkaRecord:
    topic: str
    partition: int
    offset: int
    value: bytes
