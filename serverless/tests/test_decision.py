import pytest

from app.workflow.state import RuleResult
from fraud_review.domain.decision import decide
from fraud_review.domain.models import Decision


def rule(passed: bool, severity: str = "warning") -> RuleResult:
    return RuleResult(rule_name="r", passed=passed, severity=severity)


@pytest.mark.parametrize(
    ("results", "expected"),
    [
        ([], Decision.APPROVE),
        ([rule(True), rule(True, "critical")], Decision.APPROVE),
        ([rule(False)], Decision.REVIEW),
        ([rule(False, "critical")], Decision.BLOCK),
        ([rule(False), rule(False, "critical")], Decision.BLOCK),
        ([rule(False, "info")], Decision.REVIEW),
    ],
    ids=["no-rules", "all-passed", "warning", "critical", "both", "unknown-severity"],
)
def test_decision_table(results: list[RuleResult], expected: Decision) -> None:
    assert decide(results) is expected
