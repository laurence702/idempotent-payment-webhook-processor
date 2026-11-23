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
    """Open the pool. Sizing is a budget: (API processes x db_pool_max) plus the relay and the
    worker must fit in postgres_max_connections minus CONNECTION_HEADROOM (config.py checks one
    process; the multiplication by process count is ADR 0001, decision 2)."""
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
    """Yield a connection inside ONE transaction: commit on clean exit, roll back on any error.

    If the pool has no free connection within ``db_acquire_timeout_seconds`` this raises
    ``PoolTimeout``. The receiver should turn that into 503 with Retry-After: failing fast lets
    the provider retry later, where queueing requests would hold them until the provider's own
    timeout fires. A connection that comes back to the pool mid-transaction is rolled back by
    the pool, so one request's half-finished work is never visible to the next.
    """
    async with pool.connection() as conn, conn.transaction():
        yield conn
