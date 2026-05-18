import asyncio

import pytest

from app.core.config import settings
from app.main import app, consumer_manager, producer_manager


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
        assert await consumer_manager.health() is True
