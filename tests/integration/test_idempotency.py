"""S3/S5/S6 specs. Need `make up` (Postgres). Marked integration, excluded from test-fast."""

import pytest

pytestmark = [pytest.mark.integration, pytest.mark.skip(reason="S3+: implement store/relay/worker")]

# Use testcontainers or the compose Postgres; each test gets a clean schema.


def test_first_claim_is_new_and_writes_inbox_and_outbox_atomically(): ...
def test_same_event_same_payload_is_duplicate_and_writes_nothing_new(): ...
def test_same_event_different_payload_is_conflict(): ...
def test_race_100_parallel_same_key_yields_exactly_one_new():
    """asyncio.gather 100 claim_event calls on separate connections with one key.
    Assert: exactly 1 NEW, 99 DUPLICATE, 1 inbox row, 1 outbox row. This test is the
    project's headline claim; keep it deterministic and fast (< 2 s)."""


def test_rollback_of_first_claim_lets_second_claim_win(): ...
def test_relay_double_publish_still_yields_one_ledger_row(): ...  # the crash window
def test_worker_redelivery_yields_one_ledger_row(): ...
def test_poison_message_is_quarantined_and_does_not_block_the_queue(): ...
