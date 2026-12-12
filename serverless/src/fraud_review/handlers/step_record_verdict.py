from typing import Any

from pydantic import ValidationError

from fraud_review.domain.errors import PermanentError
from fraud_review.domain.models import Decision
from fraud_review.domain.replay import label_from_case
from fraud_review.domain.service import record_verdict
from fraud_review.handlers import wiring
from fraud_review.handlers.logs import get_logger

log = get_logger(__name__)


def handler(event: dict[str, Any], context: Any) -> dict[str, Any]:
    if "decision" not in event:
        # A replay of a run that recorded the verdict but failed to send the label.
        resent = label_from_case(str(event["case_id"]), wiring.case_repository())
        log.info("label_resent", case_id=resent.review_id)
        return {"label": resent.model_dump(mode="json")}
    try:
        case_id = str(event["case_id"])
        decision = Decision.model_validate(event["decision"])
    except (KeyError, ValidationError) as exc:
        raise PermanentError(f"invalid verdict: {exc}") from exc
    label = record_verdict(case_id, decision, wiring.case_repository(), wiring.clock())
    log.info("verdict_recorded", case_id=case_id, verdict=label.verdict.value)
    return {"label": label.model_dump(mode="json")}
