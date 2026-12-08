from collections.abc import Iterable
from enum import StrEnum

from app.workflow.state import RuleResult

RULES_VERSION = "2026.12.1"


class Triage(StrEnum):
    CLEAR = "CLEAR"
    REVIEW = "REVIEW"
    ESCALATE = "ESCALATE"


def triage(results: Iterable[RuleResult]) -> Triage:
    """A failed critical rule escalates; any other failed rule means review."""
    failed = [r for r in results if not r.passed]
    if any(r.severity == "critical" for r in failed):
        return Triage.ESCALATE
    if failed:
        return Triage.REVIEW
    return Triage.CLEAR
