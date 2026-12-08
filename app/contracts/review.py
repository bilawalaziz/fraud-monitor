"""Messages exchanged between the streaming app and the review workflow."""

import hashlib
import json
from datetime import datetime
from enum import StrEnum
from typing import Any, Literal

from pydantic import BaseModel, Field

from app.rules.triage import Triage
from app.workflow.state import PredictionMessage, RuleResult

SCHEMA_VERSION = 1
REVIEW_ID_PATTERN = r"^r-[0-9a-f]{40}$"


class Verdict(StrEnum):
    FRAUD = "FRAUD"
    LEGIT = "LEGIT"


class Selection(StrEnum):
    FLAGGED = "flagged"
    SAMPLED = "sampled"


def canonical_hash(body: Any) -> str:
    canonical = json.dumps(body, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(canonical.encode()).hexdigest()


def review_id(model_id: str, transaction_id: str) -> str:
    """Deterministic id per model and transaction; valid as a Step Functions execution name."""
    digest = hashlib.sha256(f"{model_id}|{transaction_id}".encode()).hexdigest()
    return f"r-{digest[:40]}"


class ModelSnapshot(BaseModel):
    threshold: float
    version: str


class CustomerSnapshot(BaseModel):
    is_vip: bool


class ContextSnapshot(BaseModel):
    """Only the rule inputs, as read when the prediction was scored."""

    model_meta: ModelSnapshot
    customer_profile: CustomerSnapshot
    as_of: datetime


class ReviewRequest(BaseModel):
    schema_version: Literal[1] = 1
    review_id: str = Field(pattern=REVIEW_ID_PATTERN)
    prediction: PredictionMessage
    triage: Triage
    failed_rules: list[RuleResult] = []
    context: ContextSnapshot
    rules_version: str
    selection: Selection
    sample_probability: float = Field(gt=0, le=1)
    requested_at: datetime

    def payload_hash(self) -> str:
        """Content hash without the send and snapshot times, so a re-publish hashes the same."""
        return canonical_hash(
            self.model_dump(mode="json", exclude={"requested_at": True, "context": {"as_of"}})
        )


class VerdictSubmission(BaseModel):
    verdict: Verdict
    note: str = Field(default="", max_length=1000)
    analyst: str
    decided_at: datetime


class Label(BaseModel):
    schema_version: Literal[1] = 1
    review_id: str = Field(pattern=REVIEW_ID_PATTERN)
    transaction_id: str
    model_id: str
    triage: Triage
    selection: Selection
    sample_probability: float = Field(gt=0, le=1)
    failed_rules: list[str] = []
    rules_version: str
    verdict: Verdict
    analyst: str
    labelled_at: datetime
