import asyncio
import json
from typing import Any

import structlog
from aiokafka import AIOKafkaProducer

from app.contracts.wire import frame
from app.core.config import settings
from app.kafka.schemas import SchemaRegistry, json_schema, subject, topic_models

logger = structlog.getLogger(__name__)


class KafkaProducerManager:
    def __init__(self) -> None:
        self.producer: AIOKafkaProducer | None = None
        self.schema_ids: dict[str, int] = {}

    async def start(self) -> None:
        if settings.schema_registry_url:
            self.schema_ids = await asyncio.to_thread(resolve_schema_ids)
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
        schema_id = self.schema_ids.get(topic)
        if schema_id is not None:
            value = frame(schema_id, self._serializer(value))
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


def resolve_schema_ids() -> dict[str, int]:
    """Each topic's registered schema id; refuses to start on a schema nobody registered."""
    registry = SchemaRegistry(settings.schema_registry_url)
    ids: dict[str, int] = {}
    for topic, model in topic_models().items():
        name, schema = subject(topic), json_schema(model)
        found = registry.lookup(name, schema)
        if found is None and settings.schema_registry_auto_register:
            registry.set_compatibility(name)
            found = registry.register(name, schema)
        if found is None:
            raise RuntimeError(
                f"{name} has no registered schema matching this build;"
                " run python -m app.kafka.schemas register"
            )
        ids[topic] = found
    logger.info("schema ids resolved", ids=ids)
    return ids


producer_manager = KafkaProducerManager()
