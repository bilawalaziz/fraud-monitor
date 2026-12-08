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
    rule_results: list[RuleResult]
    window_ready: bool
    digest_window_data: dict[str, Any] | None
    digest: PerformanceDigest | None
    error: str | None
