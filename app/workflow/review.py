"""Which scored predictions go to human review, and the request sent for them."""

import hashlib
import time
from datetime import UTC, datetime
from typing import Any

from app.contracts.review import (
    ContextSnapshot,
    CustomerSnapshot,
    ModelSnapshot,
    ReviewRequest,
    Selection,
    review_id,
)
from app.core.config import settings
from app.rules.triage import Triage, triage
from app.workflow.state import PredictionMessage, RuleResult, RuleTrace

# Admitted REVIEW and sampled CLEAR requests per (model, minute), local to this process.
_admitted: dict[tuple[str, int], int] = {}


def _minute() -> int:
    return int(time.time() // 60)


def _sampled(rid: str, rate: float) -> bool:
    """Deterministic per review id, so a retried prediction samples the same way."""
    if rate >= 1:
        return True
    if rate <= 0:
        return False
    bucket = int(hashlib.sha256(f"sample|{rid}".encode()).hexdigest()[:15], 16) / 16**15
    return bucket < rate


def _within_cap(model_id: str) -> bool:
    key = (model_id, _minute())
    for stale in [k for k in _admitted if k[1] < key[1]]:
        del _admitted[stale]
    if _admitted.get(key, 0) >= settings.review_max_per_minute:
        return False
    _admitted[key] = _admitted.get(key, 0) + 1
    return True


def admit(
    prediction: PredictionMessage, results: list[RuleResult]
) -> tuple[Triage, Selection, float] | None:
    """Triage plus selection and probability if the prediction goes to review, else None."""
    level = triage(results)
    rid = review_id(prediction.model_id, prediction.transaction_id)
    if level is Triage.ESCALATE:
        return level, Selection.FLAGGED, 1.0
    if level is Triage.REVIEW:
        rate, selection = settings.review_sample_rate_review, Selection.FLAGGED
    else:
        rate, selection = settings.review_sample_rate_clear, Selection.SAMPLED
    if not _sampled(rid, rate) or not _within_cap(prediction.model_id):
        return None
    return level, selection, rate


def build_request(
    prediction: PredictionMessage,
    results: list[RuleResult],
    trace: RuleTrace,
    level: Triage,
    selection: Selection,
    probability: float,
    model_meta: dict[str, Any],
    customer_profile: dict[str, Any],
) -> ReviewRequest:
    now = datetime.now(UTC)
    return ReviewRequest(
        review_id=review_id(prediction.model_id, prediction.transaction_id),
        prediction=prediction,
        triage=level,
        failed_rules=[r for r in results if not r.passed],
        context=ContextSnapshot(
            model_meta=ModelSnapshot(
                threshold=model_meta.get("threshold", 0.5),
                version=str(model_meta.get("version", "unknown")),
            ),
            customer_profile=CustomerSnapshot(is_vip=bool(customer_profile.get("is_vip", False))),
            as_of=now,
        ),
        rules_version=trace.rules_version,
        rule_trace=trace,
        selection=selection,
        sample_probability=probability,
        requested_at=now,
    )
