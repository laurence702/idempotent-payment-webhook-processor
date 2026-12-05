"""The schema's own guarantees, and the migration runner. Needs Postgres (`make up`)."""

import psycopg
import pytest
from psycopg import errors

from webhook_processor.migrate import MigrationError, apply_migrations, migration_files

pytestmark = pytest.mark.integration

HASH = b"\x00" * 32


async def _execute(pool, sql, params=()):
    async with pool.connection() as conn:
        await conn.execute(sql, params)


def _ledger(amount, currency="USD", event_id="evt_1"):
    return (
        "INSERT INTO ledger_entries "
        "(provider, event_id, account_id, amount_minor, currency, object_id, object_total_minor) "
        "VALUES ('stripe', %s, 'cus_1', %s, %s, %s, abs(%s::bigint))",
        (event_id, amount, currency, f"obj_{event_id}", amount),
    )


async def test_ledger_accepts_payments_and_refunds(pool, count):
    await _execute(pool, *_ledger(500, event_id="evt_pay"))
    await _execute(pool, *_ledger(-500, event_id="evt_refund"))
    assert await count(pool, "ledger_entries") == 2


@pytest.mark.parametrize(
    ("amount", "currency", "constraint"),
    [
        (0, "USD", "ledger_amount_nonzero"),
        (10**10 + 1, "USD", "ledger_amount_cap"),
        (-(10**10) - 1, "USD", "ledger_amount_cap"),
        (100, "usd", "ledger_currency_shape"),
        (100, "US", "ledger_currency_shape"),
    ],
)
async def test_ledger_checks_reject_bad_rows(pool, amount, currency, constraint):
    with pytest.raises(errors.CheckViolation) as exc:
        await _execute(pool, *_ledger(amount, currency))
    assert exc.value.diag.constraint_name == constraint


async def test_ledger_unique_key_blocks_a_second_effect_for_one_event(pool):
    await _execute(pool, *_ledger(500))
    with pytest.raises(errors.UniqueViolation):
        await _execute(pool, *_ledger(500))


async def test_inbox_rejects_short_hash_and_unknown_status(pool):
    insert = (
        "INSERT INTO webhook_inbox (provider, event_id, payload_hash, raw_body{}) "
        "VALUES ('p', 'e', %s, '{{}}'{})"
    )
    with pytest.raises(errors.CheckViolation):
        await _execute(pool, insert.format("", ""), (b"\x00" * 8,))
    with pytest.raises(errors.CheckViolation):
        await _execute(pool, insert.format(", status", ", 'bogus'"), (HASH,))


async def test_outbox_allows_one_row_per_inbox_row(pool):
    async with pool.connection() as conn:
        cur = await conn.execute(
            "INSERT INTO webhook_inbox (provider, event_id, payload_hash, raw_body) "
            "VALUES ('p', 'e', %s, '{}') RETURNING id",
            (HASH,),
        )
        inbox_id = (await cur.fetchone())[0]
        await conn.execute("INSERT INTO outbox (inbox_id) VALUES (%s)", (inbox_id,))
    with pytest.raises(errors.UniqueViolation):
        await _execute(pool, "INSERT INTO outbox (inbox_id) VALUES (%s)", (inbox_id,))


async def test_quarantine_checks_bound_the_excerpt_and_the_reason(pool):
    insert = "INSERT INTO quarantine (provider, reason, body_excerpt) VALUES ('p', %s, %s)"
    with pytest.raises(errors.CheckViolation):
        await _execute(pool, insert, ("malformed", "x" * 513))
    with pytest.raises(errors.CheckViolation):
        await _execute(pool, insert, ("because", "ok"))
    await _execute(pool, insert, ("malformed", "x" * 512))


async def test_outbox_hot_query_can_use_the_partial_index(pool):
    async with pool.connection() as conn:
        await conn.execute("SET enable_seqscan = off")  # tiny table: force the planner's choice
        cur = await conn.execute(
            "EXPLAIN SELECT id FROM outbox WHERE published_at IS NULL ORDER BY id LIMIT 10"
        )
        plan = "\n".join(row[0] for row in await cur.fetchall())
    assert "outbox_unpublished" in plan


def test_runner_is_idempotent_and_records_each_file_once(make_database):
    url = make_database()
    assert apply_migrations(url) == ["001_init.sql", "002_object_keys_and_recovery.sql"]
    assert apply_migrations(url) == []
    with psycopg.connect(url) as conn:
        assert conn.execute("SELECT count(*) FROM schema_migrations").fetchone()[0] == 2


def test_second_migration_backfills_object_keys_on_existing_rows(make_database, tmp_path):
    url = make_database()
    first, second = migration_files()
    (tmp_path / first.name).write_text(first.read_text())
    apply_migrations(url, tmp_path)
    body = '{"data": {"object": {"id": "pi_old"}}}'
    with psycopg.connect(url) as conn:
        conn.execute(
            "INSERT INTO webhook_inbox (provider, event_id, payload_hash, raw_body) "
            "VALUES ('stripe', 'evt_old', %s, %s)",
            (HASH, body),
        )
        for event_id in ("evt_old", "evt_pruned"):
            conn.execute(
                "INSERT INTO ledger_entries "
                "(provider, event_id, account_id, amount_minor, currency) "
                "VALUES ('stripe', %s, 'c', -5, 'USD')",
                (event_id,),
            )
    (tmp_path / second.name).write_text(second.read_text())
    assert apply_migrations(url, tmp_path) == [second.name]
    with psycopg.connect(url) as conn:
        rows = conn.execute(
            "SELECT event_id, object_id, object_total_minor FROM ledger_entries ORDER BY id"
        ).fetchall()
    assert rows == [("evt_old", "pi_old", 5), ("evt_pruned", "evt_pruned", 5)]


def test_runner_applies_in_order_and_refuses_an_edited_applied_file(make_database, tmp_path):
    (tmp_path / "001_a.sql").write_text("CREATE TABLE a (x int PRIMARY KEY);")
    (tmp_path / "002_b.sql").write_text("CREATE TABLE b (x int REFERENCES a);")
    url = make_database()
    assert apply_migrations(url, tmp_path) == ["001_a.sql", "002_b.sql"]
    (tmp_path / "001_a.sql").write_text("CREATE TABLE a (x int PRIMARY KEY, y int);")
    with pytest.raises(MigrationError, match="001_a.sql was edited"):
        apply_migrations(url, tmp_path)


def test_a_failing_migration_leaves_nothing_half_applied(make_database, tmp_path):
    (tmp_path / "001_bad.sql").write_text("CREATE TABLE ok (x int); SELECT 1/0;")
    url = make_database()
    with pytest.raises(errors.DivisionByZero):
        apply_migrations(url, tmp_path)
    with psycopg.connect(url) as conn:
        assert conn.execute("SELECT to_regclass('ok')").fetchone()[0] is None
        assert conn.execute("SELECT count(*) FROM schema_migrations").fetchone()[0] == 0
