from typing import Any

from pydantic import ValidationError

from fraud_review.domain.errors import PermanentError
from fraud_review.domain.models import Assessment, Decision
from fraud_review.domain.replay import adopt_for_replay
from fraud_review.domain.service import persist
from fraud_review.handlers import wiring
from fraud_review.handlers.logs import get_logger

log = get_logger(__name__)


def _adopt(event: dict[str, Any]) -> dict[str, Any]:
    try:
        case_id, run = str(event["case_id"]), str(event["run"])
        run_input = event.get("input") or {}
        raw = run_input.get("decision")
        decided = Decision.model_validate(raw) if raw else None
    except (KeyError, ValidationError) as exc:
        raise PermanentError(f"invalid replay input: {exc}") from exc
    replay_of = run_input.get("replay_of") or None
    case, resume = adopt_for_replay(
        case_id, run, replay_of, decided, wiring.case_repository(), wiring.clock()
    )
    log.info("replay_adopted", case_id=case_id, run=run, resume=resume.value)
    return {"case": case.model_dump(mode="json"), "created": False, "resume": resume.value}


def handler(event: dict[str, Any], context: Any) -> dict[str, Any]:
    if event.get("mode") == "adopt":
        return _adopt(event)
    assessment = Assessment.model_validate(event["assessment"])
    result = persist(assessment, wiring.case_repository(), wiring.clock(), event.get("run"))
    log.info("persisted", case_id=result.case.case_id, created=result.created)
    return {"case": result.case.model_dump(mode="json"), "created": result.created}
