from typing import Any

from pydantic import ValidationError

from app.contracts.review import ReviewRequest
from app.rules.engine import live
from fraud_review.domain.errors import PermanentError, TransientError
from fraud_review.domain.models import Assessment, Transaction
from fraud_review.domain.service import assess_request, score, shadow_decision
from fraud_review.handlers import wiring
from fraud_review.handlers.logs import get_logger

log = get_logger(__name__)
TRANSIENT_FAILURES = 2


def _inject_fault(tx: Transaction, retry_count: int) -> None:
    if not wiring.fault_injection_allowed():
        return
    mode = tx.features.get("simulate_failure")
    if mode == "transient" and retry_count < TRANSIENT_FAILURES:
        raise TransientError(f"simulated transient failure, attempt {retry_count + 1}")
    if mode == "permanent":
        raise PermanentError("simulated permanent failure")


def _assess(payload: dict[str, Any], retry_count: int) -> Assessment:
    if "request" in payload:
        assessment = assess_request(ReviewRequest.model_validate(payload["request"]))
        _inject_fault(assessment.transaction, retry_count)
        return assessment
    tx = Transaction.model_validate(payload["transaction"])
    _inject_fault(tx, retry_count)
    source = wiring.ruleset_source()
    if source is not None:
        source.refresh(live)
    assessment = score(tx, wiring.context_provider())
    _compare_in_shadow(assessment)
    return assessment


def _compare_in_shadow(assessment: Assessment) -> None:
    """Best effort: a shadow failure is logged and never fails the score."""
    shadow = wiring.shadow_source()
    if shadow is None:
        return
    try:
        shadow.refresh(live)
        if live.shadow is None:
            return
        decision = shadow_decision(assessment, live.shadow)
        if decision is not None:
            wiring.shadow_decisions().send(decision)
    except Exception as exc:
        log.error("shadow_decision_failed", case_id=assessment.review_id, error=str(exc)[:500])


def handler(event: dict[str, Any], context: Any) -> dict[str, Any]:
    # AWS sends RetryCount in $$.State; the local emulator does not.
    retry_count = int((event.get("state") or {}).get("RetryCount", 0))
    try:
        assessment = _assess(event["input"], retry_count)
    except (KeyError, TypeError, ValidationError) as exc:
        raise PermanentError(f"invalid workflow input: {exc}") from exc
    log.info(
        "scored",
        case_id=assessment.review_id,
        triage=assessment.triage.value,
        context_source=assessment.context_source,
        failed_rules=[r.rule_name for r in assessment.failed_rules],
        retry_count=retry_count,
    )
    return assessment.model_dump(mode="json")
