"""GET /cases/{case_id} reads one case; GET /cases?decision=REVIEW lists newest first (GSI1)."""

from typing import Any

from fraud_review.domain.models import Decision
from fraud_review.handlers import wiring
from fraud_review.handlers.http import response

MAX_LIMIT = 100


def handler(event: dict[str, Any], context: Any) -> dict[str, Any]:
    case_id = (event.get("pathParameters") or {}).get("case_id")
    if case_id:
        case = wiring.case_repository().get(case_id)
        if case is None:
            return response(404, {"error": f"case {case_id} not found"})
        return response(200, case.model_dump(mode="json"))

    params = event.get("queryStringParameters") or {}
    try:
        decision = Decision(params.get("decision", ""))
    except ValueError:
        allowed = ", ".join(d.value for d in Decision)
        return response(400, {"error": f"query parameter decision must be one of {allowed}"})
    try:
        limit = int(params.get("limit", "20"))
    except ValueError:
        limit = 0
    if not 1 <= limit <= MAX_LIMIT:
        return response(400, {"error": f"limit must be between 1 and {MAX_LIMIT}"})
    cases = wiring.case_repository().list_by_decision(decision, limit)
    return response(200, {"cases": [c.model_dump(mode="json") for c in cases]})
