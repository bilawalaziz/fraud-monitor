"""Messages exchanged between the streaming app and the review workflow."""

import hashlib
import json
import re
from datetime import datetime
from enum import StrEnum
from typing import Any, Literal

from pydantic import BaseModel, Field, field_validator

from app.rules.triage import Triage
from app.workflow.state import PredictionMessage, RuleOutcome, RuleResult, RuleTrace

SCHEMA_VERSION = 1
REVIEW_ID_PATTERN = r"^r-[0-9a-f]{40}$"
# Id limit of the case store, the label table and the API.
ID_PATTERN = r"^[!-~]{1,128}$"


class Verdict(StrEnum):
    FRAUD = "FRAUD"
    LEGIT = "LEGIT"


class Selection(StrEnum):
    """Why a case reached an analyst; only flagged and sampled feed the digest."""

    FLAGGED = "flagged"
    SAMPLED = "sampled"
    SUBMITTED = "submitted"  # sent to the review API by a caller, not by the streaming app


def canonical_hash(body: Any) -> str:
    canonical = json.dumps(body, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(canonical.encode()).hexdigest()


def review_id(model_id: str, transaction_id: str) -> str:
    """Deterministic id per model and transaction; valid as a Step Functions execution name."""
    digest = hashlib.sha256(f"{model_id}|{transaction_id}".encode()).hexdigest()
    return f"r-{digest[:40]}"


def submitted_review_id(model_id: str, transaction_id: str) -> str:
    """API-path id, namespaced so it never collides with the Kafka path."""
    digest = hashlib.sha256(f"api|{model_id}|{transaction_id}".encode()).hexdigest()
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
    rule_trace: RuleTrace | None = None

    @field_validator("prediction")
    @classmethod
    def ids_fit_the_review_store(cls, prediction: PredictionMessage) -> PredictionMessage:
        for name in ("transaction_id", "model_id"):
            if not re.fullmatch(ID_PATTERN, getattr(prediction, name)):
                raise ValueError(f"{name} must be 1-128 printable ASCII characters")
        return prediction

    def payload_hash(self) -> str:
        """Content hash without the send and snapshot times, so a re-publish hashes the same."""
        return canonical_hash(
            self.model_dump(mode="json", exclude={"requested_at": True, "context": {"as_of"}})
        )


class ShadowDecision(BaseModel):
    """A shadow ruleset's decision on a scored transaction; it never reaches the case."""

    schema_version: Literal[1] = 1
    ruleset: int
    model_id: str = Field(pattern=ID_PATTERN)
    transaction_id: str = Field(pattern=ID_PATTERN)
    live_ruleset: int
    live_triage: Triage
    shadow_triage: Triage
    rules: list[RuleOutcome]


class VerdictSubmission(BaseModel):
    verdict: Verdict
    note: str = Field(default="", max_length=1000)
    analyst: str
    decided_at: datetime


class Label(BaseModel):
    schema_version: Literal[1] = 1
    review_id: str = Field(pattern=REVIEW_ID_PATTERN)
    transaction_id: str = Field(pattern=ID_PATTERN)
    model_id: str = Field(pattern=ID_PATTERN)
    triage: Triage
    selection: Selection
    sample_probability: float = Field(gt=0, le=1)
    failed_rules: list[str] = []
    rules_version: str
    verdict: Verdict
    analyst: str
    labelled_at: datetime
    # Added within schema v1: optional, and ignored by consumers that predate them.
    customer_id: str | None = Field(default=None, max_length=128)
    amount: float | None = Field(default=None, ge=0)
    currency: str | None = Field(default=None, pattern=r"^[A-Z]{3}$")
    rule_trace: RuleTrace | None = None
    # 1 for the verdict, +1 per correction; the highest version is the review's label.
    label_version: int = Field(default=1, ge=1)
