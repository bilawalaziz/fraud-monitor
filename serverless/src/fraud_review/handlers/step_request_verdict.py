from typing import Any

from pydantic import BaseModel, Field, ValidationError

from fraud_review.domain.errors import PermanentError
from fraud_review.domain.models import Stage
from fraud_review.domain.service import request_verdict
from fraud_review.handlers import wiring
from fraud_review.handlers.logs import get_logger

log = get_logger(__name__)


class VerdictRequest(BaseModel):
    case_id: str
    stage: Stage
    token: str = Field(min_length=1, max_length=2048)
    timeout_seconds: int = Field(gt=0)


def handler(event: dict[str, Any], context: Any) -> dict[str, Any]:
    """Invoked with waitForTaskToken; the run waits until a verdict or the timeout."""
    try:
        req = VerdictRequest.model_validate(event)
    except ValidationError as exc:
        raise PermanentError(f"invalid verdict request: {exc.error_count()} errors") from exc
    case = request_verdict(
        req.case_id,
        req.stage,
        req.token,
        req.timeout_seconds,
        wiring.case_repository(),
        wiring.token_store(),
        wiring.notifier(),
        wiring.clock(),
    )
    log.info("verdict_requested", case_id=case.case_id, stage=req.stage, due_at=case.due_at)
    return {"case_id": case.case_id, "status": case.status.value}
