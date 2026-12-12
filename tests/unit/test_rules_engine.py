from itertools import product
from typing import Any

import pytest

from app.rules.engine import (
    RuleError,
    RuleVersion,
    build_inputs,
    compile_rule,
    current_ruleset,
    evaluate,
)
from app.rules.triage import Triage, triage
from app.workflow.state import PredictionMessage, RuleResult


def legacy_rules(pred: PredictionMessage, context: dict[str, Any]) -> list[RuleResult]:
    """The Python rules that ruleset 1 replaces, frozen as they were."""
    results = []
    threshold = context.get("model_meta", {}).get("threshold", 0.5)
    results.append(
        RuleResult(rule_name="low_confidence", passed=False, severity="warning")
        if pred.confidence < threshold
        else RuleResult(rule_name="low_confidence", passed=True)
    )
    profile = context.get("customer_profile", {})
    results.append(
        RuleResult(rule_name="high_amount_vip", passed=False, severity="critical")
        if profile.get("is_vip") and pred.predicted_value > 0.9
        else RuleResult(rule_name="high_amount_vip", passed=True)
    )
    return results


def prediction(value: float, confidence: float) -> PredictionMessage:
    return PredictionMessage(
        transaction_id="tx-1",
        model_id="model-a",
        customer_id="cust-1",
        predicted_value=value,
        confidence=confidence,
        timestamp="2026-12-12T10:00:00Z",
    )


def failed(results: list[RuleResult]) -> set[tuple[str, str]]:
    return {(r.rule_name, r.severity) for r in results if not r.passed}


LEVELS = [0.0, 0.49, 0.5, 0.51, 0.9, 0.900001, 1.0]


@pytest.mark.parametrize(
    ("threshold", "is_vip"),
    list(product([None, 0.5, 0.7], [None, False, True])),
    ids=lambda v: "missing" if v is None else str(v),
)
def test_ruleset_1_flags_exactly_what_the_python_rules_flagged(
    threshold: float | None, is_vip: bool | None
) -> None:
    context: dict[str, Any] = {
        "model_meta": {} if threshold is None else {"threshold": threshold},
        "customer_profile": {} if is_vip is None else {"is_vip": is_vip},
    }
    for value, confidence in product(LEVELS, LEVELS):
        pred = prediction(value, confidence)
        old = legacy_rules(pred, context)
        new = evaluate(current_ruleset(), build_inputs(pred, context)).results
        assert failed(new) == failed(old), (value, confidence)
        assert triage(new) is triage(old)


def test_the_trace_names_the_ruleset_each_rule_version_and_the_inputs() -> None:
    inputs = build_inputs(prediction(0.95, 0.3), {"customer_profile": {"is_vip": True}})
    evaluation = evaluate(current_ruleset(), inputs)

    trace = evaluation.trace
    assert trace.rules_version == "ruleset-1"
    assert [(o.rule_id, o.version, o.fired) for o in trace.rules] == [
        ("low_confidence", 1, True),
        ("high_amount_vip", 1, True),
    ]
    assert trace.inputs == {
        "prediction": {"value": 0.95, "confidence": 0.3},
        "customer": {"is_vip": True},
        "model": {"threshold": 0.5},
    }
    assert triage(evaluation.results) is Triage.ESCALATE


def test_a_rule_that_cannot_be_evaluated_sends_the_case_to_a_person() -> None:
    inputs = build_inputs(prediction(0.95, 0.9), {})
    del inputs["customer"]

    evaluation = evaluate(current_ruleset(), inputs)

    vip = next(o for o in evaluation.trace.rules if o.rule_id == "high_amount_vip")
    assert vip.fired and vip.error
    assert triage(evaluation.results) is Triage.ESCALATE


def version(when: str, tests: list[dict[str, Any]] | None = None) -> RuleVersion:
    default_tests = [
        {"input": {"customer": {"is_vip": True}, "prediction": {"value": 2.0}}, "fires": True},
        {"input": {"customer": {"is_vip": False}}, "fires": False},
    ]
    return RuleVersion.model_validate(
        {
            "rule_id": "new_rule",
            "version": 1,
            "severity": "warning",
            "when": when,
            "params": {"threshold": 1},
            "reason": "r",
            "author": "a.analyst",
            "tests": default_tests if tests is None else tests,
        }
    )


@pytest.mark.parametrize(
    "rule",
    [
        version("customer.is_vip && prediction.valu > params.threshold"),
        version("transaction.amount > params.threshold"),
        version("customer.is_vip &&"),
        version("prediction.value"),
        version(
            "customer.is_vip", tests=[{"input": {"customer": {"is_vip": True}}, "fires": True}]
        ),
        version("customer.is_vip && prediction.value > params.threshold + 1"),
        version(
            "customer.is_vip",
            tests=[
                {"input": {"customer": {"is_vip": True, "tier": "gold"}}, "fires": True},
                {"input": {"customer": {"is_vip": False}}, "fires": False},
            ],
        ),
    ],
    ids=[
        "misspelled-field-behind-and",
        "unknown-input",
        "syntax-error",
        "not-a-boolean",
        "no-test-where-it-does-not-fire",
        "int-in-double-arithmetic",
        "test-names-unknown-field",
    ],
)
def test_a_rule_version_that_would_misbehave_is_refused(rule: RuleVersion) -> None:
    with pytest.raises(RuleError):
        compile_rule(rule)
