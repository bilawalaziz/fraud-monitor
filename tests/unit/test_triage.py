import pytest

from app.rules.triage import Triage, triage
from app.workflow.state import RuleResult


def rule(passed: bool, severity: str = "warning") -> RuleResult:
    return RuleResult(rule_name="r", passed=passed, severity=severity)


@pytest.mark.parametrize(
    ("results", "expected"),
    [
        ([], Triage.CLEAR),
        ([rule(True), rule(True, "critical")], Triage.CLEAR),
        ([rule(False)], Triage.REVIEW),
        ([rule(False, "critical")], Triage.ESCALATE),
        ([rule(False), rule(False, "critical")], Triage.ESCALATE),
        ([rule(False, "info")], Triage.REVIEW),
    ],
    ids=["no-rules", "all-passed", "warning", "critical", "both", "unknown-severity"],
)
def test_triage_table(results: list[RuleResult], expected: Triage) -> None:
    assert triage(results) is expected
