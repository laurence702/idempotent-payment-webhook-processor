"""Integration fixtures. They need Postgres from `make up`.

Each test session creates a throwaway database next to the dev one, applies the real migrations
to it, and drops it at the end, so tests never touch (or depend on) data in the dev database.
"""

import contextlib
import uuid
from collections.abc import AsyncIterator, Iterator

import psycopg
import pytest
from psycopg.conninfo import conninfo_to_dict, make_conninfo
from psycopg_pool import AsyncConnectionPool

from webhook_processor.config import Settings, load_settings
from webhook_processor.db import create_pool
from webhook_processor.migrate import apply_migrations
from webhook_processor.queues import ensure_queues, make_sqs_client

TABLES = "webhook_inbox, outbox, ledger_entries, quarantine"


@pytest.fixture(scope="session")
def base_settings() -> Settings:
    return load_settings()


def database_url_for(base_url: str, dbname: str) -> str:
    params = conninfo_to_dict(base_url)
    params["dbname"] = dbname
    return make_conninfo(**params)


@pytest.fixture(scope="session")
def make_database(base_settings: Settings) -> Iterator:
    """Factory for empty throwaway databases; every one is dropped at session end."""
    created: list[str] = []

    def _make() -> str:
        name = f"wh_test_{uuid.uuid4().hex[:12]}"
        with psycopg.connect(base_settings.database_url, autocommit=True) as admin:
            admin.execute(f'CREATE DATABASE "{name}"')
        created.append(name)
        return database_url_for(base_settings.database_url, name)

    yield _make
    with psycopg.connect(base_settings.database_url, autocommit=True) as admin:
        for name in created:
            admin.execute(f'DROP DATABASE IF EXISTS "{name}" WITH (FORCE)')


@pytest.fixture(scope="session")
def migrated_database_url(make_database) -> str:
    url = make_database()
    apply_migrations(url)
    return url


@pytest.fixture
async def pool(
    base_settings: Settings, migrated_database_url: str
) -> AsyncIterator[AsyncConnectionPool]:
    settings = base_settings.model_copy(
        update={
            "database_url": migrated_database_url,
            "db_pool_min": 1,
            "db_pool_max": 50,
            "db_acquire_timeout_seconds": 10.0,
        }
    )
    pool = await create_pool(settings)
    async with pool.connection() as conn:
        await conn.execute(f"TRUNCATE {TABLES} RESTART IDENTITY CASCADE")
    try:
        yield pool
    finally:
        await pool.close()


@pytest.fixture
def count():
    """``await count(pool, "outbox")``: row count of a fixed table name."""

    async def _count(pool: AsyncConnectionPool, table: str) -> int:
        async with pool.connection() as conn:
            cur = await conn.execute(f"SELECT count(*) FROM {table}")  # noqa: S608
            return (await cur.fetchone())[0]

    return _count


@pytest.fixture
def sqs_settings(base_settings: Settings) -> Settings:
    """Settings with queue names unique to the test, so tests never see each other's messages."""
    suffix = uuid.uuid4().hex[:8]
    return base_settings.model_copy(
        update={
            "queue_name": f"test-{suffix}",
            "dlq_name": f"test-{suffix}-dlq",
            "max_receive_count": 3,
            "worker_wait_seconds": 1,
            "worker_backoff_base_seconds": 1,
            "worker_backoff_cap_seconds": 1,  # int(uniform(0, 1)) is 0: retries are immediate
        }
    )


@pytest.fixture
def sqs(sqs_settings: Settings) -> Iterator:
    client = make_sqs_client(sqs_settings)
    yield client
    for name in (sqs_settings.queue_name, sqs_settings.dlq_name):
        with contextlib.suppress(client.exceptions.QueueDoesNotExist):
            client.delete_queue(QueueUrl=client.get_queue_url(QueueName=name)["QueueUrl"])


@pytest.fixture
def queue_url(sqs, sqs_settings: Settings) -> str:
    return ensure_queues(sqs, sqs_settings)
