from collections import Counter
from collections.abc import Iterable
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Any

from pydantic import ValidationError

from app.contracts.review import (
    Label,
    ReviewRequest,
    Selection,
    ShadowDecision,
    canonical_hash,
    submitted_review_id,
)
from app.contracts.wire import unframe
from app.rules.engine import Ruleset, build_inputs, current_ruleset, evaluate
from app.rules.triage import triage
from fraud_review.domain.context import build_context
from fraud_review.domain.errors import ConflictError, PermanentError, TransientError
from fraud_review.domain.models import (
    OPEN_STATUSES,
    Assessment,
    Case,
    CaseStatus,
    ClaimOutcome,
    CorrectOutcome,
    Decision,
    KafkaRecord,
    Stage,
    StartOutcome,
    SubmitOutcome,
    Transaction,
    Triage,
    Verdict,
)
from fraud_review.ports import (
    CaseRepository,
    Clock,
    ContextProvider,
    Labels,
    Notifier,
    Quarantine,
    TaskCallback,
    TokenStore,
    WorkflowStarter,
)

# A hold left by a submission that never finished stops blocking others after this long.
STALE_RESERVATION = timedelta(minutes=5)
# Claiming again renews it; a claim left by an analyst who walked away frees the case after this.
CLAIM_LEASE = timedelta(minutes=15)
_NO_CLAIM: dict[str, Any] = {"claimed_by": None, "claim_expires_at": None}


def transaction_hash(tx: Transaction) -> str:
    return canonical_hash(tx.model_dump(mode="json"))


def score(tx: Transaction, context: ContextProvider) -> Assessment:
    """API path: rules on the context looked up now."""
    ctx = build_context(context.model_meta(tx.model_id), context.customer_profile(tx.customer_id))
    evaluation = evaluate(current_ruleset(), build_inputs(tx, ctx))
    results = evaluation.results
    return Assessment(
        review_id=submitted_review_id(tx.model_id, tx.transaction_id),
        payload_hash=transaction_hash(tx),
        transaction=tx,
        triage=triage(results),
        failed_rules=[r for r in results if not r.passed],
        selection=Selection.SUBMITTED,
        rules_version=evaluation.trace.rules_version,
        context_source="lookup",
        rule_trace=evaluation.trace,
    )


def shadow_decision(assessment: Assessment, shadow: Ruleset) -> ShadowDecision | None:
    """The shadow ruleset on the inputs the live one saw; None if it is the live one."""
    trace = assessment.rule_trace
    if trace is None or trace.ruleset == shadow.number:
        return None
    evaluation = evaluate(shadow, trace.inputs)
    return ShadowDecision(
        ruleset=shadow.number,
        model_id=assessment.transaction.model_id,
        transaction_id=assessment.transaction.transaction_id,
        live_ruleset=trace.ruleset,
        live_triage=assessment.triage,
        shadow_triage=triage(evaluation.results),
        rules=evaluation.trace.rules,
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
        rule_trace=request.rule_trace,
    )


@dataclass(frozen=True)
class PersistResult:
    case: Case
    created: bool


def needs_verdict(triage_value: Triage, selection: Selection) -> bool:
    """Flagged cases and the random CLEAR sample need an analyst; other CLEAR cases do not."""
    return triage_value is not Triage.CLEAR or selection is Selection.SAMPLED


def persist(
    assessment: Assessment, repo: CaseRepository, clock: Clock, run_name: str | None = None
) -> PersistResult:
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
        rule_trace=assessment.rule_trace,
        context_source=assessment.context_source,
        created_at=clock.now(),
        status=CaseStatus.NEW
        if needs_verdict(assessment.triage, assessment.selection)
        else CaseStatus.CLEARED,
        run_name=run_name,
    )
    if repo.add(case):
        return PersistResult(case=case, created=True)
    existing = repo.get(case.case_id)
    if existing is None:
        raise TransientError(f"case {case.case_id} reported as existing but not readable")
    if existing.payload_hash != case.payload_hash:
        raise ConflictError(f"case {case.case_id} exists with different content")
    return PersistResult(case=existing, created=False)


def should_mail(case: Case) -> bool:
    """Mail ESCALATE cases and every escalation; REVIEW and sampled cases wait in the queue."""
    return case.stage == "escalation" or case.triage is Triage.ESCALATE


_STAGE_MOVES: dict[str, tuple[CaseStatus, CaseStatus]] = {
    "analyst": (CaseStatus.NEW, CaseStatus.AWAITING_VERDICT),
    "escalation": (CaseStatus.AWAITING_VERDICT, CaseStatus.ESCALATED),
}


def request_verdict(
    case_id: str,
    stage: Stage,
    token: str,
    timeout_seconds: int,
    repo: CaseRepository,
    tokens: TokenStore,
    notifier: Notifier,
    clock: Clock,
) -> Case:
    """Store the task token, open the stage on the case and mail if needed; safe to retry."""
    case = repo.get(case_id)
    if case is None:
        raise PermanentError(f"case {case_id} not found")
    source, target = _STAGE_MOVES[stage]
    now = clock.now()
    due = now + timedelta(seconds=timeout_seconds)
    tokens.put(case_id, stage, token, due)
    if case.status is source:
        opened = case.model_copy(
            update={
                "status": target,
                "stage": stage,
                "due_at": due,
                "version": case.version + 1,
                "submission_id": None,
                "submission_by": None,
                "submitted_at": None,
                "delivered_at": None,
                **_NO_CLAIM,
            }
        )
        if not repo.transition(opened, case.version, f"{stage}_requested", now):
            raise TransientError(f"case {case_id} changed while opening {stage}")
        case = opened
    elif not (case.status is target and case.stage == stage):
        raise PermanentError(f"case {case_id} is {case.status.value}; cannot open {stage}")
    if should_mail(case):
        notifier.send(case)
    return case


def submission_id(analyst: str, idempotency_key: str) -> str:
    return canonical_hash([analyst, idempotency_key])[:32]


def submit_verdict(
    case_id: str,
    verdict: Verdict,
    note: str,
    analyst: str,
    idempotency_key: str,
    repo: CaseRepository,
    tokens: TokenStore,
    callback: TaskCallback,
    clock: Clock,
) -> SubmitOutcome:
    """Hold the claimed case, hand the verdict to the waiting run, and let the run record it.

    Raises TransientError when the run could not be reached; the hold is kept so the
    same analyst can retry with the same idempotency key. A retry of a delivered
    submission is answered from the hold, never sent again.
    """
    sid = submission_id(analyst, idempotency_key)
    case = repo.get(case_id)
    if case is None:
        return SubmitOutcome.NOT_FOUND
    held_before = case.submission_id == sid
    if held_before and case.status is CaseStatus.DECIDED:
        return SubmitOutcome.ALREADY_RECORDED
    if held_before and case.delivered_at is not None:
        return SubmitOutcome.ACCEPTED
    now = clock.now()
    if case.status not in OPEN_STATUSES or not repo.reserve(
        case_id, sid, analyst, now, now - STALE_RESERVATION
    ):
        current = repo.get(case_id) or case
        if current.status is CaseStatus.DECIDED and current.submission_id == sid:
            return SubmitOutcome.ALREADY_RECORDED
        if current.status not in OPEN_STATUSES:
            return SubmitOutcome.NOT_OPEN
        if not holds_claim(current, analyst, now):
            return SubmitOutcome.NOT_CLAIMED
        return SubmitOutcome.IN_PROGRESS
    held = repo.get(case_id)
    stage = held.stage if held else None
    token = tokens.get(case_id, stage) if stage else None
    if stage is not None and token is None and held_before:
        # Tokens are deleted only after delivery, so our earlier attempt delivered.
        return SubmitOutcome.ACCEPTED
    if stage is None or token is None:
        repo.release(case_id, sid)
        return SubmitOutcome.CLOSED
    decision = Decision(
        verdict=verdict, note=note, analyst=analyst, decided_at=now, submission_id=sid
    )
    if not callback.succeed(token, decision.model_dump(mode="json")):
        repo.release(case_id, sid)
        return SubmitOutcome.CLOSED
    # Already delivered: bookkeeping failures must not turn 202 into a retry.
    try:
        repo.mark_delivered(case_id, sid, now)
    except TransientError:
        pass
    try:
        tokens.delete(case_id, stage)
    except TransientError:
        pass
    return SubmitOutcome.ACCEPTED


def holds_claim(case: Case, analyst: str, at: datetime) -> bool:
    return (
        case.claimed_by == analyst
        and case.claim_expires_at is not None
        and case.claim_expires_at > at
    )


def claim_case(
    case_id: str, analyst: str, repo: CaseRepository, clock: Clock
) -> tuple[ClaimOutcome, Case | None]:
    """Claim an open case for CLAIM_LEASE, or renew the analyst's own claim."""
    now = clock.now()
    if repo.claim(case_id, analyst, now, now + CLAIM_LEASE):
        return ClaimOutcome.CLAIMED, repo.get(case_id)
    case = repo.get(case_id)
    if case is None:
        return ClaimOutcome.NOT_FOUND, None
    if case.status not in OPEN_STATUSES:
        return ClaimOutcome.NOT_OPEN, case
    return ClaimOutcome.HELD_BY_OTHER, case


def release_claim(case_id: str, analyst: str, repo: CaseRepository) -> ClaimOutcome:
    if repo.unclaim(case_id, analyst):
        return ClaimOutcome.RELEASED
    return ClaimOutcome.NOT_FOUND if repo.get(case_id) is None else ClaimOutcome.NOT_HELD


def to_label(case: Case) -> Label:
    if case.verdict is None or case.analyst is None or case.decided_at is None:
        raise PermanentError(f"case {case.case_id} has no recorded verdict")
    return Label(
        review_id=case.case_id,
        transaction_id=case.transaction_id,
        model_id=case.model_id,
        triage=case.triage,
        selection=case.selection,
        sample_probability=case.sample_probability,
        failed_rules=[r.rule_name for r in case.failed_rules],
        rules_version=case.rules_version,
        verdict=case.verdict,
        analyst=case.analyst,
        labelled_at=case.decided_at,
        customer_id=case.customer_id,
        amount=case.amount,
        currency=case.currency,
        rule_trace=case.rule_trace,
        label_version=case.label_version,
    )


def record_verdict(case_id: str, decision: Decision, repo: CaseRepository, clock: Clock) -> Label:
    """The single writer of the verdict; a repeat of the same decision returns the same label."""
    case = repo.get(case_id)
    if case is None:
        raise PermanentError(f"case {case_id} not found")
    if case.status is CaseStatus.DECIDED:
        if case.submission_id != decision.submission_id:
            raise ConflictError(f"case {case_id} was decided by another submission")
        return to_label(case)
    if case.status not in OPEN_STATUSES:
        raise ConflictError(f"case {case_id} is {case.status.value}; cannot record a verdict")
    decided = case.model_copy(
        update={
            "status": CaseStatus.DECIDED,
            "version": case.version + 1,
            "verdict": decision.verdict,
            "note": decision.note,
            "analyst": decision.analyst,
            "decided_at": decision.decided_at,
            "submission_id": decision.submission_id,
            "submission_by": decision.analyst,
            "due_at": None,
            **_NO_CLAIM,
        }
    )
    if not repo.transition(decided, case.version, "verdict_recorded", clock.now()):
        raise TransientError(f"case {case_id} changed while recording the verdict")
    return to_label(decided)


def correct_verdict(
    case_id: str,
    verdict: Verdict,
    note: str,
    analyst: str,
    idempotency_key: str,
    repo: CaseRepository,
    labels: Labels,
    clock: Clock,
) -> CorrectOutcome:
    """Replace a decided case's verdict as a new label version and send that label.

    Raises TransientError when the label could not be sent; a retry with the same
    idempotency key sends it again.
    """
    cid = submission_id(analyst, idempotency_key)
    case = repo.get(case_id)
    if case is None:
        return CorrectOutcome.NOT_FOUND
    if case.correction_id == cid:
        labels.send(to_label(case))
        return CorrectOutcome.ALREADY_RECORDED
    if case.status is not CaseStatus.DECIDED:
        return CorrectOutcome.NOT_DECIDED
    if case.verdict is verdict:
        return CorrectOutcome.SAME_VERDICT
    now = clock.now()
    corrected = case.model_copy(
        update={
            "version": case.version + 1,
            "label_version": case.label_version + 1,
            "verdict": verdict,
            "note": note,
            "analyst": analyst,
            "decided_at": now,
            "correction_id": cid,
        }
    )
    if not repo.transition(corrected, case.version, "verdict_corrected", now):
        return CorrectOutcome.CHANGED
    labels.send(to_label(corrected))
    return CorrectOutcome.CORRECTED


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
            request = ReviewRequest.model_validate_json(unframe(record.value)[1])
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
