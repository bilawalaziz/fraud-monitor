from collections.abc import Callable
from typing import Any

from app.workflow.state import PredictionMessage, RuleResult

RuleFunc = Callable[[PredictionMessage, dict[str, Any]], RuleResult]

_rules: list[RuleFunc] = []


def register_rule(func: RuleFunc) -> RuleFunc:
    _rules.append(func)
    return func


def evaluate_all(prediction: PredictionMessage, context: dict[str, Any]) -> list[RuleResult]:
    return [rule(prediction, context) for rule in _rules]


@register_rule
def low_confidence(pred: PredictionMessage, context: dict[str, Any]) -> RuleResult:
    threshold = context.get("model_meta", {}).get("threshold", 0.5)
    if pred.confidence < threshold:
        return RuleResult(
            rule_name="low_confidence",
            passed=False,
            severity="warning",
            details={"confidence": pred.confidence, "threshold": threshold},
        )
    return RuleResult(rule_name="low_confidence", passed=True, details={})


@register_rule
def high_amount_vip(pred: PredictionMessage, context: dict[str, Any]) -> RuleResult:
    profile = context.get("customer_profile", {})
    if profile.get("is_vip") and pred.predicted_value > 0.9:
        return RuleResult(
            rule_name="high_amount_vip",
            passed=False,
            severity="critical",
            details={"predicted_value": pred.predicted_value},
        )
    return RuleResult(rule_name="high_amount_vip", passed=True, details={})
