"""Notify step: mail a reviewer about a REVIEW or BLOCK case."""

from typing import Any

from fraud_review.domain.models import Case
from fraud_review.domain.service import notify
from fraud_review.handlers import wiring
from fraud_review.handlers.logs import get_logger

log = get_logger(__name__)


def handler(event: dict[str, Any], context: Any) -> dict[str, Any]:
    case = Case.model_validate(event["case"])
    sent = notify(case, wiring.notifier())
    log.info("notified", case_id=case.case_id, decision=case.decision.value, sent=sent)
    return {"notified": sent}
