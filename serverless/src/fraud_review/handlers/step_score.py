"""Score step: apply the rules to a transaction and decide.

Fault injection (only when the stack allows it) lets a demo show both failure paths:
features.simulate_failure = "transient" fails the first two attempts, then succeeds;
"permanent" fails without retry, so the workflow sends the input to the DLQ.
"""

from typing import Any

from pydantic import ValidationError

from fraud_review.domain.errors import PermanentError, TransientError
from fraud_review.domain.models import Transaction
from fraud_review.domain.service import score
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


def handler(event: dict[str, Any], context: Any) -> dict[str, Any]:
    try:
        tx = Transaction.model_validate(event["transaction"])
    except (KeyError, ValidationError) as exc:
        raise PermanentError(f"invalid transaction: {exc}") from exc
    # $$.State from the context object. AWS includes RetryCount; the local emulator does not.
    retry_count = int((event.get("state") or {}).get("RetryCount", 0))
    _inject_fault(tx, retry_count)
    assessment = score(tx, wiring.context_provider())
    log.info(
        "scored",
        transaction_id=tx.transaction_id,
        decision=assessment.decision.value,
        failed_rules=[r.rule_name for r in assessment.failed_rules],
        retry_count=retry_count,
    )
    return assessment.model_dump(mode="json")
