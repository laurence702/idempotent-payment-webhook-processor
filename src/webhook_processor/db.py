"""S3/S4: connection pool and transaction helper. Raw SQL, no ORM, on purpose."""

# DECISION 1 (ADR 0001): driver. Written after you choose; the pseudocode below is
# driver-neutral. Leaning psycopg3 (works behind PgBouncer transaction mode, built-in pool).
#
# async def create_pool(settings) -> AsyncConnectionPool:
#     min_size=settings.db_pool_min, max_size=settings.db_pool_max, open=False,
#     then await pool.open()
#     # Pool sizing is a BUDGET: (api replicas x pool_max) + worker + relay <= Postgres
#     # max_connections minus headroom. Write that arithmetic in .env.example / the ADR.
#
# @asynccontextmanager
# async def transaction(pool):
#     """Yield a connection inside ONE transaction; commit on clean exit, roll back on error.
#     Every write path in this project uses this, so 'inbox + outbox in one tx' (invariant 4)
#     is structural, not a convention people can forget."""
#
# Things to learn here by reading the driver docs, not by guessing:
#   - what happens to a connection returned to the pool mid-transaction?
#   - pool acquire timeout: what should the receiver do when the pool is exhausted?
#     (hint: 503 + Retry-After beats queueing requests until the provider times out)
