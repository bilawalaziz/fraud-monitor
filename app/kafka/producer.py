import json
from typing import Any

import structlog
from aiokafka import AIOKafkaProducer

from app.core.config import settings

logger = structlog.getLogger(__name__)


class KafkaProducerManager:
    def __init__(self) -> None:
        self.producer: AIOKafkaProducer | None = None

    async def start(self) -> None:
        self.producer = AIOKafkaProducer(
            bootstrap_servers=settings.kafka_bootstrap_server,
            value_serializer=self._serializer,
            key_serializer=self._keyserializer,
        )
        await self.producer.start()
        logger.info("Kafka producer started..")

    async def stop(self) -> None:
        if self.producer:
            await self.producer.stop()
            logger.info("Kafka producer stopped.")

    async def send(
        self,
        topic: str,
        value: str | bytes | dict[str, Any],
        key: str | bytes | None = None,
    ) -> None:
        if not self.producer:
            raise RuntimeError("Kafka producer is not started.")
        # Values carry customer data.
        logger.info("sending msg", topic=topic, key=key)
        await self.producer.send_and_wait(topic=topic, key=key, value=value)

    @staticmethod
    def _serializer(value: str | bytes | dict[str, Any]) -> bytes:
        if isinstance(value, dict):
            return json.dumps(value).encode("utf-8")
        if isinstance(value, bytes):
            return value
        return value.encode("utf-8")

    @staticmethod
    def _keyserializer(key: str | bytes | None) -> bytes | None:
        if isinstance(key, str):
            return key.encode("utf-8")
        return key


producer_manager = KafkaProducerManager()
