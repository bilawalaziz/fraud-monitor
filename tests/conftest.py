import pytest
from alembic import command
from alembic.config import Config
from testcontainers.kafka import KafkaContainer
from testcontainers.postgres import PostgresContainer

from app.core.config import settings
from app.db.session import close_engine


def run_migrations():
    alembic_cfg = Config("alembic.ini")
    alembic_cfg.set_main_option("sqlalchemy.url", settings.database_url)
    command.upgrade(alembic_cfg, "head")


@pytest.fixture(scope="session")
def kafka_container():
    kafka = KafkaContainer()
    kafka.start()
    bootstrap = kafka.get_bootstrap_server()
    settings.kafka_bootstrap_server = bootstrap
    yield bootstrap
    kafka.stop()


@pytest.fixture(scope="session")
def postgres_container():
    postgres = PostgresContainer("postgres:16-alpine", driver="asyncpg")
    postgres.start()
    settings.database_url = postgres.get_connection_url()
    run_migrations()
    yield postgres
    postgres.stop()


@pytest.fixture(autouse=True)
async def cleanup_db_after_test():
    yield
    await close_engine()
