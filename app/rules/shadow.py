from typing import Any

import structlog
from sqlalchemy.dialects.postgresql import insert

from app.core.metric import RULES_SHADOW_FAILURES, RULES_SHADOW_RESULTS
from app.db.models import ShadowResult
from app.db.session import get_session_maker
from app.rules.engine import Ruleset, evaluate
from app.rules.triage import Triage, triage
from app.workflow.state import PredictionMessage

logger = structlog.get_logger(__name__)


async def _save(row: dict[str, Any]) -> None:
    async with get_session_maker()() as session:
        await session.execute(insert(ShadowResult).values(**row).on_conflict_do_nothing())
        await session.commit()


async def record_shadow(
    shadow: Ruleset,
    inputs: dict[str, Any],
    pred: PredictionMessage,
    live_ruleset: int,
    live_triage: Triage,
) -> None:
    """Decide with the shadow ruleset and store it; a failure here never touches the case."""
    try:
        evaluation = evaluate(shadow, inputs)
        decided = triage(evaluation.results)
        await _save(
            {
                "ruleset": shadow.number,
                "model_id": pred.model_id[:128],
                "transaction_id": pred.transaction_id[:128],
                "live_ruleset": live_ruleset,
                "live_triage": live_triage.value,
                "shadow_triage": decided.value,
                "rules": [r.model_dump() for r in evaluation.trace.rules],
            }
        )
        RULES_SHADOW_RESULTS.labels(live=live_triage.value, shadow=decided.value).inc()
    except Exception as exc:
        RULES_SHADOW_FAILURES.inc()
        logger.error("shadow_record_failed", ruleset=shadow.number, error=str(exc)[:500])
