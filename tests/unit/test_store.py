"""Pure parts of the store and the migration runner: no database."""

import hashlib

import pytest

from webhook_processor.migrate import MigrationError, migration_files
from webhook_processor.store import (
    QUARANTINE_EXCERPT_CHARS,
    ClaimResult,
    hash_payload,
    safe_excerpt,
)


def test_hash_is_sha256_of_the_exact_bytes():
    assert hash_payload(b"abc") == hashlib.sha256(b"abc").digest()
    assert len(hash_payload(b"")) == 32


def test_semantically_equal_json_with_different_bytes_hashes_differently():
    assert hash_payload(b'{"a": 1, "b": 2}') != hash_payload(b'{"b":2,"a":1}')


def test_claim_results_are_the_three_documented_outcomes():
    assert {r.value for r in ClaimResult} == {"new", "duplicate", "conflict"}


def test_excerpt_is_cut_to_the_limit():
    assert len(safe_excerpt(b"x" * 10_000)) == QUARANTINE_EXCERPT_CHARS


def test_excerpt_redacts_card_shaped_digit_runs_but_keeps_short_numbers():
    out = safe_excerpt(b'{"card": "4242424242424242", "amount": 1999, "id": 123456789012}')
    assert "4242424242424242" not in out
    assert "123456789012" not in out
    assert "1999" in out
    assert out.count("[digits]") == 2


def test_excerpt_redacts_a_digit_run_that_straddles_the_cut():
    body = b"x" * (QUARANTINE_EXCERPT_CHARS - 4) + b"1" * 30
    out = safe_excerpt(body)
    assert "1111" not in out


def test_excerpt_survives_invalid_utf8():
    assert "�" in safe_excerpt(b"\xff\xfe broken")


def test_migration_file_names_are_validated(tmp_path):
    (tmp_path / "001_ok.sql").write_text("")
    (tmp_path / "notes.sql").write_text("")
    with pytest.raises(MigrationError):
        migration_files(tmp_path)


def test_migration_files_sort_numerically(tmp_path):
    for name in ("010_c.sql", "002_b.sql", "001_a.sql"):
        (tmp_path / name).write_text("")
    assert [f.name for f in migration_files(tmp_path)] == ["001_a.sql", "002_b.sql", "010_c.sql"]
