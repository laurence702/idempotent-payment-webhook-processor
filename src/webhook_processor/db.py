"""Connection pool and transaction helper. Raw SQL, no ORM, on purpose.

Driver: psycopg 3 (ADR 0001, decision 1). Every write path uses ``transaction``, so "inbox and
outbox commit together" (invariant 4) is structural rather than something a caller must remember.
"""

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from psycopg import AsyncConnection, IsolationLevel
from psycopg_pool import AsyncConnectionPool, PoolTimeout

from webhook_processor.config import Settings

__all__ = ["PoolTimeout", "create_pool", "transaction"]


async def _configure(conn: AsyncConnection) -> None:
    # The idempotency store reads the winner's row in a second statement and relies on that
    # statement taking a fresh snapshot (see store.claim_event). Pin READ COMMITTED here rather
    # than trusting the server default.
    await conn.set_isolation_level(IsolationLevel.READ_COMMITTED)


async def create_pool(settings: Settings) -> AsyncConnectionPool:
    """Open the pool. (API processes x db_pool_max) plus the relay and the worker must fit in
    postgres_max_connections minus CONNECTION_HEADROOM; config.py checks one process, and ADR 0001
    decision 2 covers the multiplication."""
    pool = AsyncConnectionPool(
        settings.database_url,
        min_size=settings.db_pool_min,
        max_size=settings.db_pool_max,
        timeout=settings.db_acquire_timeout_seconds,
        configure=_configure,
        open=False,
    )
    await pool.open(wait=True)
    return pool


@asynccontextmanager
async def transaction(pool: AsyncConnectionPool) -> AsyncIterator[AsyncConnection]:
    """Yield a connection inside one transaction: commit on clean exit, roll back on any error.

    Raises ``PoolTimeout`` if no connection frees up within ``db_acquire_timeout_seconds``; the
    receiver answers that with 503 and Retry-After rather than queueing the request.
    """
    async with pool.connection() as conn, conn.transaction():
        yield conn
