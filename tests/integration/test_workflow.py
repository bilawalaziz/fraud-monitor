import asyncio
import json
import uuid

import pytest
from aiokafka import AIOKafkaConsumer, AIOKafkaProducer
from sqlalchemy import text

from app.core.config import settings
from app.db.models import CustomerProfile, ModelMetaData
from app.db.session import get_session_maker
from app.workflow.state import PredictionMessage

model_id = str(uuid.uuid4())
customer_id = str(uuid.uuid4())


@pytest.fixture(autouse=True)
async def seed_db(postgres_container):
    async_session = get_session_maker()
    async with async_session() as session:
        from app.db.models import ModelMetaData, CustomerProfile

        model_meta = ModelMetaData(
            model_id=model_id,
            model_name="ollama_fraud:v1",
            version="0.0.1",
            threshold=0.5,
            drift_baseline=0.5,
        )

        customer_profile = CustomerProfile(
            customer_id=customer_id,
            user_longitude=-122.4194,
            user_latitude=37.779,
            credit_score=700,
            # account_age_days=120,
            is_vip=True,
        )

        session.add_all([model_meta, customer_profile])
        await session.commit()
    yield

    async with async_session() as session:
        await session.execute(text("DELETE FROM customer_profile"))
        await session.execute(text("DELETE FROM model_metadata"))
        await session.commit()


@pytest.mark.integration
@pytest.mark.asyncio
async def test_workflow(kafka_container, postgres_container):
    settings.kafka_digest_topic = "test.digests"
    settings.kafka_predictions_topic = "test.predictions"
    settings.kafka_consumer_group = "test-workflow-group"
    settings.window_count_threshold = 1

    from app.main import app as fastapi_app, consumer_manager, producer_manager

    async with fastapi_app.router.lifespan_context(fastapi_app):
        from httpx import AsyncClient, ASGITransport

        async with AsyncClient(
            transport=ASGITransport(app=fastapi_app), base_url="http://test"
        ) as client:
            digest_consumer = AIOKafkaConsumer(
                settings.kafka_digest_topic,
                bootstrap_servers=settings.kafka_bootstrap_server,
                group_id="test-digest-group",
                auto_offset_reset="earliest",
                enable_auto_commit=True,
            )

            await digest_consumer.start()

            for i in range(1):
                prediction = {
                    "transaction_id": f"txn{i}",
                    "model_id": model_id,
                    "customer_id": customer_id,
                    "predicted_value": 0.95,
                    "confidence": 0.4,  # below threshold → rule fires
                    "timestamp": "2025-01-01T12:00:00Z",
                    "features": {},
                }
                await producer_manager.send(
                    topic=settings.kafka_predictions_topic,
                    key=f"test{i}",
                    value=prediction,
                )

            digest_msg = None
            for _ in range(30):
                try:
                    msg = await asyncio.wait_for(digest_consumer.getone(), timeout=2.0)
                except TimeoutError:
                    msg = None
                assert msg is not None, "No digest message received within timeout"
                if msg:
                    digest_msg = msg
                    break
            assert digest_msg is not None, "No digest Message received"
            digest_data = json.loads(digest_msg.value)
            assert digest_data["model_id"] == prediction["model_id"]
            assert digest_data["total_predictions"] == 2  # 2 rule results
            assert digest_data["alert_count"] == 2  # both failed
            assert digest_data["alerts"][0]["rule_name"] == "low_confidence"

            await digest_consumer.stop()
