import asyncio
import json

import structlog
from aiokafka import AIOKafkaConsumer, ConsumerRecord
from aiokafka.structs import TopicPartition

from app.contracts.wire import unframe
from app.core.config import settings
from app.workflow.graph import workflow_app
from app.workflow.state import WorkflowState

logger = structlog.getLogger(__name__)


class KafkaConsumerManager:
    def __init__(self) -> None:
        self.consumer: AIOKafkaConsumer | None = None
        self._poll_task: asyncio.Task[None] | None = None
        self._stop_event = asyncio.Event()
        self._started = False
        self._shutting_down = False

        self._message_queue: asyncio.Queue[object] = asyncio.Queue(
            maxsize=settings.consumer_queue_maxsize
        )
        self._worker_tasks: list[asyncio.Task[None]] = []

    async def start(self) -> None:
        # New ones each start: no poison pills left over, and bound to the running loop.
        self._message_queue = asyncio.Queue(maxsize=settings.consumer_queue_maxsize)
        self._stop_event = asyncio.Event()
        self._shutting_down = False

        self.consumer = AIOKafkaConsumer(
            settings.kafka_predictions_topic,
            bootstrap_servers=settings.kafka_bootstrap_server,
            group_id=settings.kafka_consumer_group,
            auto_offset_reset="earliest",
            enable_auto_commit=False,
            max_poll_records=500,
            session_timeout_ms=30000,
            heartbeat_interval_ms=10000,
        )
        await self.consumer.start()
        self._started = True
        logger.info(
            "Kafka consumer started",
            topic=settings.kafka_predictions_topic,
            workers=settings.consumer_worker_count,
        )

        # Workers must be running before the poller fills the queue.
        self._worker_tasks = []
        for i in range(settings.consumer_worker_count):
            t = asyncio.create_task(self._worker(), name=f"worker-{i}")
            self._worker_tasks.append(t)

        self._poll_task = asyncio.create_task(self._poll_loop(), name="poller")
        logger.info("Poller started")

    async def _poll_loop(self) -> None:
        assert self.consumer is not None
        logger.info("Poller loop running")
        try:
            while not self._stop_event.is_set():
                try:
                    msg = await asyncio.wait_for(self.consumer.getone(), timeout=1.0)
                    logger.debug(
                        "Message polled",
                        topic=msg.topic,
                        partition=msg.partition,
                        offset=msg.offset,
                    )
                except asyncio.TimeoutError:  # noqa: UP041
                    continue
                except asyncio.CancelledError:
                    logger.info("Poller cancelled")
                    raise
                except Exception:
                    logger.exception("Poll error, will retry")
                    await asyncio.sleep(1)
                    continue

                await self._message_queue.put(msg)
                logger.debug("Message queued", queue_size=self._message_queue.qsize())

        except asyncio.CancelledError:
            logger.info("Poller shutting down")
        except Exception as e:
            logger.exception("Poller fatal error", error=str(e))
        finally:
            # One poison pill per worker.
            logger.info(
                "Poller stopped, sending poison pills",
                workers=len(self._worker_tasks),
            )
            for _ in self._worker_tasks:
                try:
                    await asyncio.wait_for(self._message_queue.put(None), timeout=5.0)
                except asyncio.TimeoutError:  # noqa: UP041
                    logger.warning("Timeout sending poison pill")

            if self.consumer is not None:
                await self.consumer.stop()
                self.consumer = None
            self._started = False

    async def _worker(self) -> None:
        task = asyncio.current_task()
        logger.info("Worker started", name=task.get_name() if task else None)
        while True:
            try:
                msg = await self._message_queue.get()
            except asyncio.CancelledError:
                logger.info("Worker cancelled during get")
                break

            if msg is None:
                self._message_queue.task_done()
                logger.info("Worker exiting (poison pill)")
                break

            try:
                await self._process_with_retry(msg)
            except Exception:
                logger.exception("Worker fatal error")
            finally:
                self._message_queue.task_done()

        logger.info("Worker stopped")

    async def _commit(self, msg: ConsumerRecord) -> None:
        assert self.consumer is not None
        tp = TopicPartition(msg.topic, msg.partition)
        await self.consumer.commit({tp: msg.offset + 1})

    async def _process_with_retry(self, msg: ConsumerRecord) -> None:
        from app.rules.engine import current_ruleset

        # Every attempt at one prediction uses the same ruleset, even across a swap.
        ruleset = current_ruleset().number
        attempt = 0
        delay = settings.retry_base_delay_seconds
        while True:
            try:
                await self._process_message(msg, ruleset)
                await self._commit(msg)
                return
            except Exception as e:
                attempt += 1
                if attempt >= settings.retry_max_attempts:
                    await self._send_to_dlq(msg, e)
                    await self._commit(msg)
                    return
                else:
                    logger.warning(
                        "Processing failed, retrying",
                        attempt=attempt,
                        error=str(e),
                    )
                    retry_topic = f"{msg.topic}.retry-{attempt}"
                    await self._send_to_retry(retry_topic, msg)
                    await asyncio.sleep(delay)
                    delay *= settings.retry_backoff_multiplier

    async def _process_message(self, msg: ConsumerRecord, ruleset: int) -> None:
        try:
            raw = json.loads(unframe(msg.value)[1])
        except json.JSONDecodeError as e:
            logger.warning("JSON decode error, skipping", error=str(e))
            return

        initial_state: WorkflowState = {
            "raw_message": raw,
            "prediction": None,
            "model_meta": None,
            "customer_profile": None,
            "ruleset_number": ruleset,
            "rule_results": [],
            "rule_trace": None,
            "window_ready": False,
            "digest": None,
            "digest_window_data": None,
            "error": None,
        }

        final_state = await workflow_app.ainvoke(initial_state)

        if final_state.get("error"):
            raise RuntimeError(final_state["error"])

    async def _send_to_retry(self, topic: str, original_msg: ConsumerRecord) -> None:
        from app.kafka.producer import producer_manager

        await producer_manager.send(
            topic=topic,
            key=original_msg.key,
            value=original_msg.value,
        )
        logger.info("Sent to retry", topic=topic)

    async def _send_to_dlq(self, original_msg: ConsumerRecord, error: Exception) -> None:
        from app.kafka.producer import producer_manager

        dlq_topic = f"{original_msg.topic}{settings.dlq_topic_suffix}"
        raw = original_msg.value if isinstance(original_msg.value, bytes) else b""
        # The schema id's bytes need not be UTF-8, so the payload is stored without them.
        schema_id, payload = unframe(raw)
        dlq_payload = {
            "original_topic": original_msg.topic,
            "original_partition": original_msg.partition,
            "original_offset": original_msg.offset,
            "error": str(error),
            "error_type": type(error).__name__,
            "original_value": (
                payload.decode("utf-8", errors="replace")
                if isinstance(original_msg.value, bytes)
                else original_msg.value
            ),
            "original_schema_id": schema_id,
        }
        await producer_manager.send(topic=dlq_topic, value=dlq_payload)
        logger.info("Sent to DLQ", topic=dlq_topic)

    async def stop(self) -> None:
        if self._shutting_down:
            return
        self._shutting_down = True
        self._stop_event.set()

        logger.info("Stopping consumer", queue_size=self._message_queue.qsize())

        # Cancelling the poller sends the poison pills from its finally block.
        if self._poll_task and not self._poll_task.done():
            self._poll_task.cancel()
            try:
                await self._poll_task
            except asyncio.CancelledError:
                pass

        # With no live workers, join() would hang forever.
        alive_workers = [t for t in self._worker_tasks if not t.done()]
        if alive_workers:
            logger.info("Waiting for queue drain", alive_workers=len(alive_workers))
            try:
                await asyncio.wait_for(self._message_queue.join(), timeout=10.0)
                logger.info("Queue drained")
            except asyncio.TimeoutError:  # noqa: UP041
                logger.warning("Queue drain timeout")
        else:
            logger.info("No alive workers, skipping queue drain")

        for t in self._worker_tasks:
            if not t.done():
                t.cancel()

        if self._worker_tasks:
            await asyncio.gather(*self._worker_tasks, return_exceptions=True)
        self._worker_tasks.clear()

        if self.consumer is not None:
            await self.consumer.stop()
            self.consumer = None

        self._started = False
        logger.info("Consumer stopped")

    async def health(self) -> bool:
        if not self._started:
            return False
        if self._shutting_down:
            return False
        if self._message_queue.qsize() >= settings.consumer_queue_maxsize * 0.95:
            return False
        if self._poll_task is None or self._poll_task.done():
            return False
        if not self._worker_tasks:
            return False
        if not all(not t.done() for t in self._worker_tasks):
            return False
        return True


consumer_manager = KafkaConsumerManager()
