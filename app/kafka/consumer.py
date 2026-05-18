import asyncio
import json

import structlog
from aiokafka import AIOKafkaConsumer

from app.core.config import settings
from app.workflow.graph import workflow_app
from app.workflow.state import WorkflowState

logger = structlog.getLogger(__name__)


class KafkaConsumerManager:
    def __init__(self) -> None:
        self.consumer: AIOKafkaConsumer | None = None
        self._task: asyncio.Task[None] | None = None
        self._stop_event = asyncio.Event()
        self._started = False

    async def start(self) -> None:
        self.consumer = AIOKafkaConsumer(
            settings.kafka_predictions_topic,
            bootstrap_servers=settings.kafka_bootstrap_server,
            group_id=settings.kafka_consumer_group,
            auto_offset_reset="earliest",
            enable_auto_commit=True,
        )
        await self.consumer.start()
        self._started = True
        logger.info(f"Kafka consumer started topic={settings.kafka_predictions_topic}")
        self._task = asyncio.create_task(self._consume_loop())

    async def _consume_loop(self) -> None:
        assert self.consumer is not None, "Consumer not started"
        try:
            async for msg in self.consumer:
                if self._stop_event.is_set():
                    break
                logger.debug(
                    "Received message",
                    topic=msg.topic,
                    partition=msg.partition,
                    offset=msg.offset,
                    key=msg.key,
                )
                try:
                    raw = json.loads(msg.value)
                except json.JSONDecodeError as e:
                    await logger.warning("Json decode error", offset=msg.offset, err=str(e))
                    continue

                initial_state: WorkflowState = {
                    "raw_message": raw,
                    "prediction": None,
                    "model_meta": None,
                    "customer_profile": None,
                    "rule_results": [],
                    "window_ready": None,
                    "digest": None,
                    "error": None,
                }
                final_state = await workflow_app.ainvoke(initial_state)

                if final_state.get("error"):
                    await logger.error("workflow error", error=final_state["error"])

        except asyncio.CancelledError:
            pass
        except Exception:
            logger.exception("Consumer loop error")
        finally:
            if self.consumer is not None:
                await self.consumer.stop()
                self._started = False
                logger.info("Kafka consumer stopped")

    async def stop(self) -> None:
        self._stop_event.set()
        if self._task:
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass

    async def health(self) -> bool:
        return self._started


consumer_manager = KafkaConsumerManager()
