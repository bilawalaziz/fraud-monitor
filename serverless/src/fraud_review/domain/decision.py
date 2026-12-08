from collections.abc import Iterable

from app.workflow.state import RuleResult
from fraud_review.domain.models import Decision


def decide(results: Iterable[RuleResult]) -> Decision:
    """A failed critical rule blocks; any other failed rule means review."""
    failed = [r for r in results if not r.passed]
    if any(r.severity == "critical" for r in failed):
        return Decision.BLOCK
    if failed:
        return Decision.REVIEW
    return Decision.APPROVE
