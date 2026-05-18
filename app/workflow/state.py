from datetime import datetime
from typing import TypedDict

from pydantic import BaseModel


class PredictionMessage(BaseModel):
    # this is my incoming kafka message
    transaction_id: str
    model_id: str
    customer_id: str
    predicted_value: float
    confidence: float
    timestamp: datetime
    features: dict = {}


class RuleResult(BaseModel):
    rule_name: str
    passed: bool
    severity: str = "warning"
    details: dict = {}


class PerformanceDigest(BaseModel):
    digest_id: str
    model_id: str
    window_start: datetime
    window_end: datetime
    total_predictions: int
    avg_confidence: float
    alert_count: int
    alerts: list[RuleResult] = []


class WorkflowState(TypedDict):
    raw_message: dict
    prediction: PredictionMessage | None
    model_meta: dict | None
    customer_profile: dict | None
    rule_results: list[RuleResult]
    window_ready: bool
    digest_window_data: dict | None
    digest: PerformanceDigest | None
    error: str | None
