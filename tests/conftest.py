import asyncio
import time
import urllib.request

import pytest
from aiokafka import AIOKafkaProducer
from alembic import command
from alembic.config import Config
from sqlalchemy import text
from sqlalchemy.ext.asyncio import create_async_engine
from testcontainers.core.container import DockerContainer
from testcontainers.core.network import Network
from testcontainers.kafka import KafkaContainer
from testcontainers.postgres import PostgresContainer

import app.db.session as db_session
from app.core.config import settings
from app.db.session import close_engine, get_engine, get_session_maker, reset_engine
from app.workflow import nodes as workflow_nodes
from app.workflow import review as workflow_review


def wait_for_kafka(bootstrap_server: str, timeout: int = 30):
    async def check():
        producer = AIOKafkaProducer(bootstrap_servers=bootstrap_server)
        try:
            await producer.start()
        finally:
            await producer.stop()

    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            asyncio.run(check())
            return
        except Exception:
            time.sleep(1)
    raise TimeoutError("Kafka not ready")


def wait_for_postgres(dsn: str, timeout: int = 30):
    async def check():
        # A fresh engine per check avoids event loop mismatches.
        engine = create_async_engine(dsn, pool_pre_ping=True)
        try:
            async with engine.connect() as conn:
                await conn.execute(text("SELECT 1"))
        finally:
            await engine.dispose()

    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            asyncio.run(check())
            return
        except Exception:
            time.sleep(1)
    raise TimeoutError("PostgreSQL not ready")


@pytest.fixture(scope="session")
def docker_network():
    with Network() as network:
        yield network


@pytest.fixture(scope="session")
def kafka_container(docker_network):
    # On a network so the schema registry container can reach the broker as kafka:9092.
    kafka = KafkaContainer().with_network(docker_network).with_network_aliases("kafka")
    kafka.start()
    bootstrap = kafka.get_bootstrap_server()
    settings.kafka_bootstrap_server = bootstrap
    wait_for_kafka(bootstrap)
    yield bootstrap
    kafka.stop()


@pytest.fixture(scope="session")
def schema_registry(kafka_container, docker_network):
    registry = (
        DockerContainer("confluentinc/cp-schema-registry:7.7.0")
        .with_network(docker_network)
        .with_exposed_ports(8081)
        .with_env("SCHEMA_REGISTRY_HOST_NAME", "schema-registry")
        .with_env("SCHEMA_REGISTRY_LISTENERS", "http://0.0.0.0:8081")
        .with_env("SCHEMA_REGISTRY_KAFKASTORE_BOOTSTRAP_SERVERS", "PLAINTEXT://kafka:9092")
    )
    registry.start()
    url = f"http://{registry.get_container_host_ip()}:{registry.get_exposed_port(8081)}"
    deadline = time.monotonic() + 90
    while True:
        try:
            with urllib.request.urlopen(f"{url}/subjects", timeout=5):
                break
        except OSError:
            if time.monotonic() > deadline:
                raise
            time.sleep(2)
    yield url
    registry.stop()


@pytest.fixture(scope="session")
def postgres_container():
    postgres = PostgresContainer("postgres:16-alpine", driver="asyncpg")
    postgres.start()
    dsn = postgres.get_connection_url()
    settings.database_url = dsn

    reset_engine()

    wait_for_postgres(dsn)

    db_session._engine = get_engine()
    db_session._session_maker = get_session_maker()

    alembic_cfg = Config("alembic.ini")
    alembic_cfg.set_main_option("sqlalchemy.url", dsn)
    command.upgrade(alembic_cfg, "head")

    yield postgres

    # Session-scoped fixture, so dispose synchronously.
    try:
        asyncio.run(close_engine())
    except Exception:
        pass
    postgres.stop()


@pytest.fixture(autouse=True)
async def reset_window_store():
    workflow_nodes._window_store.clear()
    workflow_nodes._window_start.clear()
    workflow_review._admitted.clear()
    yield


@pytest.fixture(autouse=True)
async def reset_db_engine():
    """Reset the engine so each test gets one on its own event loop."""
    yield
    await close_engine()
    reset_engine()
