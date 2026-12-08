"""Persist step: store the case once; a retried step returns the stored case."""

from typing import Any

from fraud_review.domain.models import Assessment
from fraud_review.domain.service import persist
from fraud_review.handlers import wiring
from fraud_review.handlers.logs import get_logger

log = get_logger(__name__)


def handler(event: dict[str, Any], context: Any) -> dict[str, Any]:
    assessment = Assessment.model_validate(event["assessment"])
    result = persist(assessment, wiring.case_repository(), wiring.clock())
    log.info("persisted", case_id=result.case.case_id, created=result.created)
    return {"case": result.case.model_dump(mode="json"), "created": result.created}
