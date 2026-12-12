import re
from typing import Any

from pydantic import BaseModel, Field, ValidationError

from fraud_review.adapters.identity import traceable
from fraud_review.domain.errors import TransientError
from fraud_review.domain.models import ClaimOutcome, CorrectOutcome, SubmitOutcome, Verdict
from fraud_review.domain.service import claim_case, correct_verdict, release_claim, submit_verdict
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
    SubmitOutcome.NOT_CLAIMED: 409,
    SubmitOutcome.IN_PROGRESS: 409,
    SubmitOutcome.CLOSED: 409,
}
CLAIM_CODES = {
    ClaimOutcome.CLAIMED: 200,
    ClaimOutcome.RELEASED: 200,
    ClaimOutcome.HELD_BY_OTHER: 409,
    ClaimOutcome.NOT_HELD: 409,
    ClaimOutcome.NOT_OPEN: 409,
    ClaimOutcome.NOT_FOUND: 404,
}
CORRECT_CODES = {
    CorrectOutcome.CORRECTED: 200,
    CorrectOutcome.ALREADY_RECORDED: 200,
    CorrectOutcome.NOT_FOUND: 404,
    CorrectOutcome.NOT_DECIDED: 409,
    CorrectOutcome.SAME_VERDICT: 409,
    CorrectOutcome.CHANGED: 409,
}


class VerdictBody(BaseModel):
    verdict: Verdict
    note: str = Field(default="", max_length=1000)


class CorrectionBody(BaseModel):
    verdict: Verdict
    note: str = Field(min_length=1, max_length=1000)


def handler(event: dict[str, Any], context: Any) -> dict[str, Any]:
    analyst = caller(event)
    if analyst is None or not in_analyst_group(event):
        return response(403, {"error": f"only members of {ANALYST_GROUP} may act on cases"})
    route = str(event.get("routeKey", ""))
    claiming = route.endswith("/claim")
    if not claiming and not has_scope(event, VERDICT_SCOPE):
        return response(403, {"error": "verdicts are recorded on the review confirm page"})
    if not traceable(analyst):
        # Refused, not rewritten: the id becomes the CloudTrail source identity.
        return response(403, {"error": "caller id cannot be recorded as a source identity"})
    case_id = (event.get("pathParameters") or {}).get("case_id", "")
    if claiming:
        return _claim(case_id, analyst, release=route.startswith("DELETE "))
    key = (event.get("headers") or {}).get("idempotency-key", "")
    if not IDEMPOTENCY_KEY.match(key):
        return response(400, {"error": "header Idempotency-Key is required (1-128 characters)"})
    if route.endswith("/correction"):
        return _correct(event, case_id, analyst, key)
    return _submit(event, case_id, analyst, key)


def _claim(case_id: str, analyst: str, release: bool) -> dict[str, Any]:
    cases = wiring.acting_as(analyst).cases
    if release:
        outcome = release_claim(case_id, analyst, cases)
        log.info("claim_released", case_id=case_id, analyst=analyst, outcome=outcome.value)
        return response(CLAIM_CODES[outcome], {"case_id": case_id, "status": outcome.value})
    outcome, case = claim_case(case_id, analyst, cases, wiring.clock())
    log.info("case_claimed", case_id=case_id, analyst=analyst, outcome=outcome.value)
    body: dict[str, Any] = {"case_id": case_id, "status": outcome.value}
    if case is not None and outcome in (ClaimOutcome.CLAIMED, ClaimOutcome.HELD_BY_OTHER):
        body.update(case.model_dump(mode="json", include={"claimed_by", "claim_expires_at"}))
    return response(CLAIM_CODES[outcome], body)


def _submit(event: dict[str, Any], case_id: str, analyst: str, key: str) -> dict[str, Any]:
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


def _correct(event: dict[str, Any], case_id: str, analyst: str, key: str) -> dict[str, Any]:
    try:
        body = CorrectionBody.model_validate(json_body(event))
    except (ValueError, UnicodeDecodeError, ValidationError):
        return response(
            400, {"error": 'body must be {"verdict": "FRAUD"|"LEGIT", "note": "why (required)"}'}
        )
    try:
        desk = wiring.acting_as(analyst)
        outcome = correct_verdict(
            case_id, body.verdict, body.note, analyst, key, desk.cases, desk.labels, wiring.clock()
        )
    except TransientError:
        log.warning("correction_label_failed", case_id=case_id, analyst=analyst)
        return response(503, {"error": "try again with the same Idempotency-Key"})
    log.info("verdict_corrected", case_id=case_id, analyst=analyst, outcome=outcome.value)
    return response(CORRECT_CODES[outcome], {"case_id": case_id, "status": outcome.value})
