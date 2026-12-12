from datetime import datetime
from typing import Any, TypedDict

from pydantic import BaseModel


class PredictionMessage(BaseModel):
    transaction_id: str
    model_id: str
    customer_id: str
    predicted_value: float
    confidence: float
    timestamp: datetime
    features: dict[str, Any] = {}


class RuleResult(BaseModel):
    rule_name: str
    passed: bool
    severity: str = "warning"
    details: dict[str, Any] = {}


class RuleOutcome(BaseModel):
    rule_id: str
    version: int
    fired: bool
    severity: str
    error: str | None = None


class RuleTrace(BaseModel):
    ruleset: int
    rules: list[RuleOutcome]
    inputs: dict[str, Any]

    @property
    def rules_version(self) -> str:
        return f"ruleset-{self.ruleset}"


class PerformanceDigest(BaseModel):
    digest_id: str
    model_id: str
    window_start: datetime
    window_end: datetime
    total_predictions: int
    avg_confidence: float
    alert_count: int
    alerts: list[RuleResult] = []
    labelled_count: int | None = None
    precision: float | None = None
    false_discovery_rate: float | None = None
    missed_fraud_rate: float | None = None


class WorkflowState(TypedDict):
    raw_message: dict[str, Any]
    prediction: PredictionMessage | None
    model_meta: dict[str, Any] | None
    customer_profile: dict[str, Any] | None
    ruleset_number: int | None
    rule_results: list[RuleResult]
    rule_trace: RuleTrace | None
    window_ready: bool
    digest_window_data: dict[str, Any] | None
    digest: PerformanceDigest | None
    error: str | None
