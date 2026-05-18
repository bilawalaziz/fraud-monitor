from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

import structlog
from fastapi import FastAPI
from fastapi.responses import JSONResponse

from app.core.config import settings
from app.core.logging import setup_logging
from app.core.metric import router as metrics_router
from app.kafka.consumer import KafkaConsumerManager
from app.kafka.producer import KafkaProducerManager

consumer_manager = KafkaConsumerManager()
producer_manager = KafkaProducerManager()


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncIterator[None]:
    setup_logging(settings.log_level)
    logger = structlog.get_logger(__name__)
    logger.info("starting app ...")
    try:
        await consumer_manager.start()
        await producer_manager.start()
    except Exception as e:
        logger.error(f" exception occurred during kafka startup err:{e}")
        raise
    yield
    logger.info("shutting down app....")
    await consumer_manager.stop()
    await producer_manager.stop()
    logger.info("app shutdown complete.")


app = FastAPI(lifespan=lifespan)
app.include_router(metrics_router)


@app.get("/health")
async def health() -> dict[str, str]:
    return {"status": "OK"}


@app.get("/ready")
async def ready() -> JSONResponse:
    kafka_ok = await consumer_manager.health()
    if kafka_ok:
        return JSONResponse({"status": "READY"})
    return JSONResponse(
        content={"status": "not ready", "kafka": kafka_ok},
        status_code=503,
    )
