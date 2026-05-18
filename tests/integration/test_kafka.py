import asyncio

import pytest
from testcontainers.kafka import KafkaContainer

from app.core.config import settings
from app.main import app, consumer_manager, producer_manager


@pytest.fixture(scope="session")
def kafka_container():
    kafka = KafkaContainer()
    kafka.start()
    bootstrap = kafka.get_bootstrap_server()
    settings.kafka_bootstrap_server = bootstrap
    yield bootstrap
    kafka.stop()


@pytest.mark.integration
@pytest.mark.asyncio
async def test_kafka_consume_and_produce(kafka_container):
    settings.kafka_predictions_topic = "test.predictions"
    settings.kafka_digest_topic = "test.digests"
    settings.kafka_consumer_group = "test-group"

    async with app.router.lifespan_context(app):
        await asyncio.sleep(2)
        await producer_manager.send(
            topic="test.predictions",
            key="test",
            value={"test": "message"},
        )

        await asyncio.sleep(1)

        assert await consumer_manager.health() is True
