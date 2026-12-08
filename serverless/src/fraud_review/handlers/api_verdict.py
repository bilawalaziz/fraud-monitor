import base64
import json
import re
from typing import Any

from pydantic import BaseModel, Field, ValidationError

from fraud_review.domain.errors import TransientError
from fraud_review.domain.models import SubmitOutcome, Verdict
from fraud_review.domain.service import submit_verdict
from fraud_review.handlers import wiring
from fraud_review.handlers.http import caller, json_body, response
from fraud_review.handlers.logs import get_logger

log = get_logger(__name__)
ANALYST_GROUP = "fraud-analysts"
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


def token_groups(event: dict[str, Any]) -> list[str] | None:
    """cognito:groups from the bearer token the JWT authorizer verified.

    How the authorizer flattens array claims into the event is not documented (the
    emulator passes a string), so the groups are read from the token itself, where
    Cognito documents them as an array. The token is used only if its sub matches the
    sub the authorizer verified.
    """
    header = str((event.get("headers") or {}).get("authorization", ""))
    token = header.split(" ", 1)[1] if header.lower().startswith("bearer ") else header
    parts = token.split(".")
    if len(parts) != 3:
        return None
    try:
        payload = json.loads(base64.urlsafe_b64decode(parts[1] + "=" * (-len(parts[1]) % 4)))
    except (ValueError, UnicodeDecodeError):
        return None
    if not isinstance(payload, dict) or payload.get("sub") != caller(event):
        return None
    groups = payload.get("cognito:groups")
    if isinstance(groups, list) and all(isinstance(g, str) for g in groups):
        return groups
    return None


def in_analyst_group(event: dict[str, Any]) -> bool:
    return ANALYST_GROUP in (token_groups(event) or [])


def handler(event: dict[str, Any], context: Any) -> dict[str, Any]:
    analyst = caller(event)
    if analyst is None or not in_analyst_group(event):
        return response(403, {"error": f"only members of {ANALYST_GROUP} may submit verdicts"})
    case_id = (event.get("pathParameters") or {}).get("case_id", "")
    key = (event.get("headers") or {}).get("idempotency-key", "")
    if not IDEMPOTENCY_KEY.match(key):
        return response(400, {"error": "header Idempotency-Key is required (1-128 characters)"})
    try:
        body = VerdictBody.model_validate(json_body(event))
    except (ValueError, UnicodeDecodeError, ValidationError):
        return response(400, {"error": 'body must be {"verdict": "FRAUD"|"LEGIT", "note": "..."}'})
    try:
        outcome = submit_verdict(
            case_id,
            body.verdict,
            body.note,
            analyst,
            key,
            wiring.case_repository(),
            wiring.token_store(),
            wiring.task_callback(),
            wiring.clock(),
        )
    except TransientError:
        log.warning("verdict_delivery_failed", case_id=case_id, analyst=analyst)
        return response(503, {"error": "try again with the same Idempotency-Key"})
    log.info("verdict_submitted", case_id=case_id, analyst=analyst, outcome=outcome.value)
    return response(STATUS_CODES[outcome], {"case_id": case_id, "status": outcome.value})
