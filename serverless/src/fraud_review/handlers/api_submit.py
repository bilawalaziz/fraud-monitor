from typing import Any

from pydantic import ValidationError

from app.contracts.review import submitted_review_id
from fraud_review.adapters.stepfunctions import execution_arn
from fraud_review.domain.models import StartOutcome, Submission
from fraud_review.domain.service import start_review, transaction_hash
from fraud_review.handlers import wiring
from fraud_review.handlers.http import caller, json_body, response
from fraud_review.handlers.logs import get_logger

log = get_logger(__name__)


def handler(event: dict[str, Any], context: Any) -> dict[str, Any]:
    try:
        payload = json_body(event)
    except (ValueError, UnicodeDecodeError):
        return response(400, {"error": "body must be a JSON object"})
    try:
        tx = Submission.model_validate(payload)
    except ValidationError as exc:
        details = exc.errors(include_url=False, include_context=False, include_input=False)
        return response(400, {"error": "invalid transaction", "details": details})

    rid = submitted_review_id(tx.model_id, tx.transaction_id)
    outcome = start_review(
        wiring.workflow_starter(),
        rid,
        {"transaction": tx.model_dump(mode="json")},
        transaction_hash(tx),
    )
    log.info("submitted", case_id=rid, outcome=outcome.value, caller=caller(event))
    body = {
        "case_id": rid,
        "status": outcome.value,
        "execution_arn": execution_arn(wiring.state_machine_arn(), rid),
    }
    if outcome is StartOutcome.CONFLICT:
        return response(409, {**body, "error": "this transaction was submitted with other content"})
    return response(202 if outcome is StartOutcome.STARTED else 200, body)
