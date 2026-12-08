from typing import Any

from pydantic import ValidationError

from fraud_review.domain.errors import PermanentError
from fraud_review.domain.models import Decision
from fraud_review.domain.service import record_verdict
from fraud_review.handlers import wiring
from fraud_review.handlers.logs import get_logger

log = get_logger(__name__)


def handler(event: dict[str, Any], context: Any) -> dict[str, Any]:
    try:
        case_id = str(event["case_id"])
        decision = Decision.model_validate(event["decision"])
    except (KeyError, ValidationError) as exc:
        raise PermanentError(f"invalid verdict: {exc}") from exc
    label = record_verdict(case_id, decision, wiring.case_repository(), wiring.clock())
    log.info("verdict_recorded", case_id=case_id, verdict=label.verdict.value)
    return {"label": label.model_dump(mode="json")}
