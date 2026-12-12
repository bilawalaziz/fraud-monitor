import asyncio
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

import boto3
import structlog
from fastapi import FastAPI
from fastapi.responses import JSONResponse

from app.analytics.approve import router as approve_router
from app.analytics.router import router as analytics_router
from app.core.config import settings
from app.core.logging import setup_logging
from app.core.metric import router as metrics_router
from app.db.session import check_connection, close_engine
from app.kafka.consumer import consumer_manager
from app.kafka.producer import producer_manager
from app.labels.consumer import LabelConsumer
from app.rules.appconfig import Target
from app.rules.drift import ServedRuleset, check_forever
from app.rules.engine import live
from app.rules.refresh import read_live, refresh_forever, refresh_once
from app.rules.shadow import ShadowDecisionConsumer


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncIterator[None]:
    setup_logging(settings.log_level)
    logger = structlog.get_logger(__name__)
    logger.info("starting app ...")
    await refresh_once(live, read_live)
    rules = asyncio.create_task(
        refresh_forever(live, read_live, settings.rules_refresh_seconds), name="rules-refresh"
    )
    try:
        await consumer_manager.start()
        await producer_manager.start()
    except Exception as e:
        logger.error(f" exception occurred during kafka startup err:{e}")
        raise
    labels = start_label_consumer()
    shadow_decisions = (
        ShadowDecisionConsumer(settings.shadow_results_queue_url)
        if settings.shadow_results_queue_url
        else None
    )
    if shadow_decisions:
        shadow_decisions.start()
    drift = start_drift_check()
    yield
    logger.info("shutting down app....")
    rules.cancel()
    if drift:
        drift.cancel()
    if labels:
        await labels.stop()
    if shadow_decisions:
        await shadow_decisions.stop()
    await consumer_manager.stop()
    await producer_manager.stop()
    await close_engine()
    logger.info("app shutdown complete.")


def start_label_consumer() -> LabelConsumer | None:
    if not settings.labels_queue_url:
        return None
    from app.db.session import get_session_maker
    from app.labels.store import save_label

    sessions = get_session_maker()
    consumer = LabelConsumer(settings.labels_queue_url, lambda label: save_label(sessions, label))
    consumer.start()
    return consumer


def start_drift_check() -> "asyncio.Task[None] | None":
    target = Target.from_settings(settings)
    if target is None:
        return None
    served = ServedRuleset(target, boto3.client("appconfigdata"))
    return asyncio.create_task(
        check_forever(live, served, settings.rules_refresh_seconds), name="rules-drift"
    )


app = FastAPI(lifespan=lifespan)
app.include_router(metrics_router)
if settings.analytics_jwt_issuer:
    app.include_router(analytics_router)
    app.include_router(approve_router)


@app.get("/health")
async def health() -> dict[str, str]:
    return {"status": "OK"}


@app.get("/ready")
async def ready() -> JSONResponse:
    kafka_ok = await consumer_manager.health()
    db_ok = await check_connection()
    if kafka_ok and db_ok:
        return JSONResponse({"status": "READY"})
    return JSONResponse(
        content={"status": "not ready", "kafka": kafka_ok, "db": db_ok},
        status_code=503,
    )
