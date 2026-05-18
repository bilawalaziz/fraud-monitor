import pytest
from httpx import ASGITransport, AsyncClient

from app.core.config import settings
from app.main import app


@pytest.mark.integration
@pytest.mark.asyncio
async def test_readiness(kafka_container, postgres_container):
    settings.kafka_consumer_group = "test-group"
    settings.kafka_digest_topic = "test.digest"
    settings.kafka_predictions_topic = "test.predictions"

    async with app.router.lifespan_context(app):
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
            resp = await client.get("/ready")
            assert resp.json()['status'] == 'READY', resp.json()['status']
