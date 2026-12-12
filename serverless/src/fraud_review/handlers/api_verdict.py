import re
from typing import Any

from pydantic import BaseModel, Field, ValidationError

from fraud_review.adapters.identity import traceable
from fraud_review.domain.errors import TransientError
from fraud_review.domain.models import SubmitOutcome, Verdict
from fraud_review.domain.service import submit_verdict
from fraud_review.handlers import wiring
from fraud_review.handlers.http import (
    ANALYST_GROUP,
    VERDICT_SCOPE,
    caller,
    has_scope,
    in_analyst_group,
    json_body,
    response,
)
from fraud_review.handlers.logs import get_logger

log = get_logger(__name__)
IDEMPOTENCY_KEY = re.compile(r"^[!-~]{1,128}$")

STATUS_CODES = {
    SubmitOutcome.ACCEPTED: 202,
    SubmitOutcome.ALREADY_RECORDED: 200,
    SubmitOutcome.NOT_FOUND: 404,
    SubmitOutcome.NOT_OPEN: 409,
    SubmitOutcome.IN_PROGRESS: 409,
    SubmitOutcome.CLOSED: 409,
}


class VerdictBody(BaseModel):
    verdict: Verdict
    note: str = Field(default="", max_length=1000)


def handler(event: dict[str, Any], context: Any) -> dict[str, Any]:
    analyst = caller(event)
    if analyst is None or not in_analyst_group(event):
        return response(403, {"error": f"only members of {ANALYST_GROUP} may submit verdicts"})
    if not has_scope(event, VERDICT_SCOPE):
        return response(403, {"error": "verdicts are recorded on the review confirm page"})
    if not traceable(analyst):
        # Refused, not rewritten: the id becomes the CloudTrail source identity.
        return response(403, {"error": "caller id cannot be recorded as a source identity"})
    case_id = (event.get("pathParameters") or {}).get("case_id", "")
    key = (event.get("headers") or {}).get("idempotency-key", "")
    if not IDEMPOTENCY_KEY.match(key):
        return response(400, {"error": "header Idempotency-Key is required (1-128 characters)"})
    try:
        body = VerdictBody.model_validate(json_body(event))
    except (ValueError, UnicodeDecodeError, ValidationError):
        return response(400, {"error": 'body must be {"verdict": "FRAUD"|"LEGIT", "note": "..."}'})
    try:
        desk = wiring.acting_as(analyst)
        outcome = submit_verdict(
            case_id,
            body.verdict,
            body.note,
            analyst,
            key,
            desk.cases,
            desk.tokens,
            desk.callback,
            wiring.clock(),
        )
    except TransientError:
        log.warning("verdict_delivery_failed", case_id=case_id, analyst=analyst)
        return response(503, {"error": "try again with the same Idempotency-Key"})
    log.info("verdict_submitted", case_id=case_id, analyst=analyst, outcome=outcome.value)
    return response(STATUS_CODES[outcome], {"case_id": case_id, "status": outcome.value})
