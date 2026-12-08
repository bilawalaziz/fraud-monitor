"""Use cases. Each takes only the ports it needs, so each Lambda wires only those."""

from dataclasses import dataclass

from app.rules.registry import evaluate_all
from fraud_review.domain.context import build_context
from fraud_review.domain.decision import decide
from fraud_review.domain.errors import TransientError
from fraud_review.domain.models import Assessment, Case, Decision, Transaction
from fraud_review.ports import CaseRepository, Clock, ContextProvider, Notifier


def score(tx: Transaction, context: ContextProvider) -> Assessment:
    ctx = build_context(context.model_meta(tx.model_id), context.customer_profile(tx.customer_id))
    results = evaluate_all(tx, ctx)
    return Assessment(
        transaction=tx,
        decision=decide(results),
        failed_rules=[r for r in results if not r.passed],
    )


@dataclass(frozen=True)
class PersistResult:
    case: Case
    created: bool


def persist(assessment: Assessment, repo: CaseRepository, clock: Clock) -> PersistResult:
    """Store the case once. A repeat (for example a retried step) returns the stored case."""
    tx = assessment.transaction
    case = Case(
        case_id=tx.transaction_id,
        model_id=tx.model_id,
        customer_id=tx.customer_id,
        amount=tx.amount,
        currency=tx.currency,
        decision=assessment.decision,
        failed_rules=assessment.failed_rules,
        created_at=clock.now(),
    )
    if repo.add(case):
        return PersistResult(case=case, created=True)
    existing = repo.get(case.case_id)
    if existing is None:
        raise TransientError(f"case {case.case_id} reported as existing but not readable")
    return PersistResult(case=existing, created=False)


def notify(case: Case, notifier: Notifier) -> bool:
    """Tell a reviewer about REVIEW and BLOCK cases. Returns whether a message was sent."""
    if case.decision is Decision.APPROVE:
        return False
    notifier.send(case)
    return True
