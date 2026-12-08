"""Polls the review workflow's labels queue and stores each label in Postgres."""

import asyncio
from collections import Counter
from collections.abc import Awaitable, Callable
from typing import Any

import boto3
import structlog
from pydantic import ValidationError

from app.contracts.review import Label
from app.core.metric import LABELS_RECEIVED
from app.labels.store import SaveOutcome

logger = structlog.get_logger(__name__)

# SQS returns at most 10 messages per receive (ReceiveMessage API reference).
MAX_MESSAGES = 10
WAIT_SECONDS = 10

SaveLabel = Callable[[Label], Awaitable[SaveOutcome]]


class LabelConsumer:
    """Deletes a message only after its label is committed or found already stored.

    Invalid or conflicting messages are left on the queue; after maxReceiveCount
    receives SQS moves them to the labels DLQ.
    """

    def __init__(self, queue_url: str, save: SaveLabel, sqs: Any = None) -> None:
        self._url = queue_url
        self._save = save
        self._sqs: Any = sqs or boto3.client("sqs")
        self._task: asyncio.Task[None] | None = None
        self._stop = asyncio.Event()

    async def poll_once(self) -> Counter[str]:
        resp = await asyncio.to_thread(
            self._sqs.receive_message,
            QueueUrl=self._url,
            MaxNumberOfMessages=MAX_MESSAGES,
            WaitTimeSeconds=WAIT_SECONDS,
            MessageSystemAttributeNames=["ApproximateReceiveCount"],
        )
        counts: Counter[str] = Counter()
        for message in resp.get("Messages", []):
            outcome = await self._handle(message)
            counts[outcome] += 1
            LABELS_RECEIVED.labels(outcome=outcome).inc()
        return counts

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
        await asyncio.to_thread(
            self._sqs.delete_message, QueueUrl=self._url, ReceiptHandle=message["ReceiptHandle"]
        )
        logger.info("label_stored", review_id=label.review_id, outcome=outcome.value)
        return outcome.value

    async def _run(self) -> None:
        delay = 1.0
        while not self._stop.is_set():
            try:
                await self.poll_once()
                delay = 1.0
            except Exception:
                logger.exception("label_poll_failed", retry_in=delay)
                try:
                    await asyncio.wait_for(self._stop.wait(), timeout=delay)
                except TimeoutError:
                    pass
                delay = min(delay * 2, 60.0)

    def start(self) -> None:
        self._stop.clear()
        self._task = asyncio.create_task(self._run(), name="label-consumer")
        logger.info("label_consumer_started", queue_url=self._url)

    async def stop(self) -> None:
        self._stop.set()
        if self._task:
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass
            self._task = None
