"""Long-polls an SQS queue in the background; subclasses handle each message."""

import asyncio
from collections import Counter
from typing import Any

import boto3
import structlog

logger = structlog.get_logger(__name__)

# SQS returns at most 10 messages per receive (ReceiveMessage API reference).
MAX_MESSAGES = 10
WAIT_SECONDS = 10


class QueueConsumer:
    kind = "message"

    def __init__(self, queue_url: str, sqs: Any = None) -> None:
        self._url = queue_url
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
            self._count(outcome)
        return counts

    async def _handle(self, message: dict[str, Any]) -> str:
        raise NotImplementedError

    def _count(self, outcome: str) -> None:
        pass

    async def _delete(self, message: dict[str, Any]) -> None:
        await asyncio.to_thread(
            self._sqs.delete_message, QueueUrl=self._url, ReceiptHandle=message["ReceiptHandle"]
        )

    async def _run(self) -> None:
        delay = 1.0
        while not self._stop.is_set():
            try:
                await self.poll_once()
                delay = 1.0
            except Exception:
                logger.exception(f"{self.kind}_poll_failed", retry_in=delay)
                try:
                    await asyncio.wait_for(self._stop.wait(), timeout=delay)
                except TimeoutError:
                    pass
                delay = min(delay * 2, 60.0)

    def start(self) -> None:
        self._stop.clear()
        self._task = asyncio.create_task(self._run(), name=f"{self.kind}-consumer")
        logger.info(f"{self.kind}_consumer_started", queue_url=self._url)

    async def stop(self) -> None:
        self._stop.set()
        if self._task:
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass
            self._task = None
