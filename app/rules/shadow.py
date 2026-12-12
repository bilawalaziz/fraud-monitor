from collections.abc import Awaitable, Callable
from typing import Any

import structlog
from pydantic import ValidationError
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.exc import IntegrityError

from app.contracts.review import ShadowDecision
from app.core.metric import RULES_SHADOW_FAILURES, RULES_SHADOW_RESULTS, SHADOW_DECISIONS_RECEIVED
from app.core.queue import QueueConsumer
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


SaveRow = Callable[[dict[str, Any]], Awaitable[None]]


class ShadowDecisionConsumer(QueueConsumer):
    """Stores the Score Lambda's shadow decisions; one that can never be stored is dropped."""

    kind = "shadow_decision"

    def __init__(self, queue_url: str, save: SaveRow = _save, sqs: Any = None) -> None:
        super().__init__(queue_url, sqs)
        self._save = save

    def _count(self, outcome: str) -> None:
        SHADOW_DECISIONS_RECEIVED.labels(outcome=outcome).inc()

    async def _handle(self, message: dict[str, Any]) -> str:
        try:
            decision = ShadowDecision.model_validate_json(message["Body"])
            await self._save(decision.model_dump(mode="json", exclude={"schema_version"}))
        except (ValidationError, IntegrityError) as exc:
            logger.warning("shadow_decision_dropped", error=str(exc)[:500])
            await self._delete(message)
            return "dropped"
        except Exception:
            logger.exception("shadow_decision_store_failed")
            return "store_failed"
        await self._delete(message)
        return "stored"
