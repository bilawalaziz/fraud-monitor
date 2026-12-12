import asyncio
import json
import uuid

import pytest
from aiokafka import AIOKafkaConsumer
from httpx import ASGITransport, AsyncClient
from sqlalchemy import text

from app.contracts.review import ReviewRequest, review_id
from app.contracts.wire import unframe
from app.core.config import settings
from app.db.models import CustomerProfile, ModelMetaData
from app.db.session import get_session_maker
from app.kafka import schemas
from app.kafka.consumer import consumer_manager
from app.kafka.producer import producer_manager
from app.main import app

model_id = str(uuid.uuid4())
customer_id = str(uuid.uuid4())


@pytest.fixture
async def seeded_db():
    async_session = get_session_maker()
    async with async_session() as session:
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
@pytest.mark.parametrize("with_registry", [False, True], ids=["plain-json", "schema-registry"])
async def test_workflow(kafka_container, postgres_container, seeded_db, request, with_registry):
    orig = {
        "registry": settings.schema_registry_url,
        "digest_topic": settings.kafka_digest_topic,
        "review_topic": settings.kafka_review_requests_topic,
        "predictions_topic": settings.kafka_predictions_topic,
        "consumer_group": settings.kafka_consumer_group,
        "window_threshold": settings.window_count_threshold,
    }

    unique = uuid.uuid4().hex[:6]
    settings.kafka_digest_topic = f"test.digests.{unique}"
    settings.kafka_review_requests_topic = f"test.review-requests.{unique}"
    settings.kafka_predictions_topic = f"test.predictions.{unique}"
    settings.kafka_consumer_group = f"test-workflow-{unique}"
    settings.window_count_threshold = 1
    if with_registry:
        settings.schema_registry_url = request.getfixturevalue("schema_registry")
        assert schemas.main(["register"]) == 0

    # Subscribe to digests before the app starts producing them.
    digest_consumer = AIOKafkaConsumer(
        settings.kafka_digest_topic,
        bootstrap_servers=settings.kafka_bootstrap_server,
        group_id=f"test-digest-{unique}",
        auto_offset_reset="earliest",
        enable_auto_commit=False,
    )
    await digest_consumer.start()
    review_consumer = AIOKafkaConsumer(
        settings.kafka_review_requests_topic,
        bootstrap_servers=settings.kafka_bootstrap_server,
        group_id=f"test-review-{unique}",
        auto_offset_reset="earliest",
        enable_auto_commit=False,
    )
    await review_consumer.start()

    try:
        async with app.router.lifespan_context(app):
            async with AsyncClient(
                transport=ASGITransport(app=app), base_url="http://test"
            ) as client:
                for _ in range(30):
                    resp = await client.get("/ready")
                    if resp.status_code == 200:
                        break
                    await asyncio.sleep(0.5)
                assert resp.status_code == 200, f"App not ready: {resp.json()}"

                for _ in range(50):
                    if (
                        consumer_manager._started
                        and consumer_manager.consumer
                        and consumer_manager._poll_task
                        and not consumer_manager._poll_task.done()
                    ):
                        try:
                            if consumer_manager.consumer.assignment():
                                break
                        except Exception:
                            pass
                    await asyncio.sleep(0.2)

                assert consumer_manager._started, "Consumer not started"
                assert len(consumer_manager._worker_tasks) > 0, "No workers"
                assert all(not t.done() for t in consumer_manager._worker_tasks), "Workers dead"

                prediction = {
                    "transaction_id": "txn0",
                    "model_id": model_id,
                    "customer_id": customer_id,
                    "predicted_value": 0.95,
                    "confidence": 0.4,
                    "timestamp": "2025-01-01T12:00:00Z",
                    "features": {},
                }
                await producer_manager.send(
                    topic=settings.kafka_predictions_topic,
                    key="test0",
                    value=prediction,
                )

                await asyncio.sleep(3)

                digest_msg = None
                try:
                    msg = await asyncio.wait_for(digest_consumer.getone(), timeout=10.0)
                    digest_msg = msg
                except asyncio.TimeoutError:  # noqa: UP041
                    pytest.fail("No digest message received within 10s")

                assert digest_msg is not None
                digest_schema, digest_payload = unframe(digest_msg.value)
                digest_data = json.loads(digest_payload)
                assert digest_data["model_id"] == prediction["model_id"]
                assert digest_data["total_predictions"] == 1
                assert digest_data["alert_count"] == 2
                assert any(
                    alert["rule_name"] == "low_confidence" for alert in digest_data["alerts"]
                )

                review_msg = await asyncio.wait_for(review_consumer.getone(), timeout=10.0)
                review_schema, review_payload = unframe(review_msg.value)
                review = ReviewRequest.model_validate_json(review_payload)
                assert review_msg.key.decode() == review_id(model_id, "txn0")
                assert review.triage == "ESCALATE"
                assert review.context.customer_profile.is_vip is True
                assert review.context.model_meta.version == "0.0.1"
                assert (digest_schema, review_schema) == (
                    producer_manager.schema_ids.get(settings.kafka_digest_topic),
                    producer_manager.schema_ids.get(settings.kafka_review_requests_topic),
                )
                assert (review_schema is not None) is with_registry

    finally:
        await digest_consumer.stop()
        await review_consumer.stop()
        settings.kafka_review_requests_topic = orig["review_topic"]
        settings.kafka_digest_topic = orig["digest_topic"]
        settings.kafka_predictions_topic = orig["predictions_topic"]
        settings.kafka_consumer_group = orig["consumer_group"]
        settings.window_count_threshold = orig["window_threshold"]
        settings.schema_registry_url = orig["registry"]
        producer_manager.schema_ids = {}
