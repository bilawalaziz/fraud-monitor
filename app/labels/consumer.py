"""Polls the review workflow's labels queue and stores each label in Postgres."""

from collections.abc import Awaitable, Callable
from typing import Any

import structlog
from pydantic import ValidationError

from app.contracts.review import Label
from app.core.metric import LABELS_RECEIVED
from app.core.queue import QueueConsumer
from app.labels.store import SaveOutcome

logger = structlog.get_logger(__name__)

SaveLabel = Callable[[Label], Awaitable[SaveOutcome]]


class LabelConsumer(QueueConsumer):
    """Deletes a message only after its label is committed or found already stored.

    Invalid or conflicting messages are left on the queue; after maxReceiveCount
    receives SQS moves them to the labels DLQ.
    """

    kind = "label"

    def __init__(self, queue_url: str, save: SaveLabel, sqs: Any = None) -> None:
        super().__init__(queue_url, sqs)
        self._save = save

    def _count(self, outcome: str) -> None:
        LABELS_RECEIVED.labels(outcome=outcome).inc()

    async def _handle(self, message: dict[str, Any]) -> str:
        receives = message.get("Attributes", {}).get("ApproximateReceiveCount")
        try:
            label = Label.model_validate_json(message["Body"])
        except ValidationError as exc:
            logger.warning("label_invalid", receives=receives, errors=exc.error_count())
            return "invalid"
        try:
            outcome = await self._save(label)
        except Exception:
            logger.exception("label_store_failed", review_id=label.review_id)
            return "store_failed"
        if outcome is SaveOutcome.CONFLICT:
            logger.error("label_conflict", review_id=label.review_id, receives=receives)
            return outcome.value
        await self._delete(message)
        logger.info("label_stored", review_id=label.review_id, outcome=outcome.value)
        return outcome.value
