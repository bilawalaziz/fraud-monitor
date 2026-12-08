from collections import Counter
from collections.abc import Iterable
from dataclasses import dataclass
from typing import Any

from pydantic import ValidationError

from app.contracts.review import ReviewRequest, canonical_hash, review_id
from app.rules.registry import evaluate_all
from app.rules.triage import RULES_VERSION, triage
from fraud_review.domain.context import build_context
from fraud_review.domain.errors import ConflictError, TransientError
from fraud_review.domain.models import (
    Assessment,
    Case,
    KafkaRecord,
    StartOutcome,
    Transaction,
    Triage,
)
from fraud_review.ports import (
    CaseRepository,
    Clock,
    ContextProvider,
    Notifier,
    Quarantine,
    WorkflowStarter,
)


def transaction_hash(tx: Transaction) -> str:
    return canonical_hash(tx.model_dump(mode="json"))


def score(tx: Transaction, context: ContextProvider) -> Assessment:
    """API path: rules on the context looked up now."""
    ctx = build_context(context.model_meta(tx.model_id), context.customer_profile(tx.customer_id))
    results = evaluate_all(tx, ctx)
    return Assessment(
        review_id=review_id(tx.model_id, tx.transaction_id),
        payload_hash=transaction_hash(tx),
        transaction=tx,
        triage=triage(results),
        failed_rules=[r for r in results if not r.passed],
        rules_version=RULES_VERSION,
        context_source="lookup",
    )


def assess_request(request: ReviewRequest) -> Assessment:
    """Kafka path: the triage made at prediction time is kept, with its snapshot."""
    return Assessment(
        review_id=request.review_id,
        payload_hash=request.payload_hash(),
        transaction=Transaction.model_validate(request.prediction.model_dump()),
        triage=request.triage,
        failed_rules=request.failed_rules,
        selection=request.selection,
        sample_probability=request.sample_probability,
        rules_version=request.rules_version,
        context_source="snapshot",
    )


@dataclass(frozen=True)
class PersistResult:
    case: Case
    created: bool


def persist(assessment: Assessment, repo: CaseRepository, clock: Clock) -> PersistResult:
    """Store the case once; a repeat returns the stored case, different content is a conflict."""
    tx = assessment.transaction
    case = Case(
        case_id=assessment.review_id,
        payload_hash=assessment.payload_hash,
        transaction_id=tx.transaction_id,
        model_id=tx.model_id,
        customer_id=tx.customer_id,
        amount=tx.amount,
        currency=tx.currency,
        triage=assessment.triage,
        failed_rules=assessment.failed_rules,
        selection=assessment.selection,
        sample_probability=assessment.sample_probability,
        rules_version=assessment.rules_version,
        context_source=assessment.context_source,
        created_at=clock.now(),
    )
    if repo.add(case):
        return PersistResult(case=case, created=True)
    existing = repo.get(case.case_id)
    if existing is None:
        raise TransientError(f"case {case.case_id} reported as existing but not readable")
    if existing.payload_hash != case.payload_hash:
        raise ConflictError(f"case {case.case_id} exists with different content")
    return PersistResult(case=existing, created=False)


def notify(case: Case, notifier: Notifier) -> bool:
    """Notify on REVIEW and ESCALATE; returns whether a message was sent."""
    if case.triage is Triage.CLEAR:
        return False
    notifier.send(case)
    return True


def start_review(
    starter: WorkflowStarter, name: str, payload: dict[str, Any], payload_hash: str
) -> StartOutcome:
    """Start the run; a taken name is a duplicate only if the stored content matches."""
    if starter.start(name, {**payload, "payload_hash": payload_hash}):
        return StartOutcome.STARTED
    stored = starter.stored_hash(name)
    if stored is None:
        raise TransientError(f"run {name} exists but its input could not be read")
    return StartOutcome.DUPLICATE if stored == payload_hash else StartOutcome.CONFLICT


def bridge(
    records: Iterable[KafkaRecord], starter: WorkflowStarter, quarantine: Quarantine
) -> Counter[str]:
    """Start one review per record, in order; bad and conflicting records are parked."""
    counts: Counter[str] = Counter()
    for record in records:
        try:
            request = ReviewRequest.model_validate_json(record.value)
        except (ValidationError, ValueError) as exc:
            quarantine.send("invalid", record, str(exc)[:1000])
            counts["invalid"] += 1
            continue
        outcome = start_review(
            starter,
            request.review_id,
            {"request": request.model_dump(mode="json")},
            request.payload_hash(),
        )
        if outcome is StartOutcome.CONFLICT:
            quarantine.send("conflict", record, f"review {request.review_id} differs")
        counts[outcome.value.lower()] += 1
    return counts
