"""Tiny migration runner: applies ``migrations/NNN_name.sql`` in order, once each.

Each file runs in its own transaction together with its bookkeeping row, so a failed migration
leaves nothing half-applied. The checksum of an applied file is stored; if the file is edited
afterwards the runner refuses to continue, because the database no longer matches the history.
An advisory lock serialises two runners started at the same moment.
"""

import hashlib
import re
from pathlib import Path

import psycopg

MIGRATIONS_DIR = Path(__file__).resolve().parents[2] / "migrations"
_NAME = re.compile(r"^\d{3}_[a-z0-9_]+\.sql$")
_LOCK_KEY = 7_331_001  # arbitrary constant shared by every runner of this project


class MigrationError(Exception):
    pass


def _checksum(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def migration_files(directory: Path = MIGRATIONS_DIR) -> list[Path]:
    files = sorted(directory.glob("*.sql"))
    bad = [f.name for f in files if not _NAME.match(f.name)]
    if bad:
        raise MigrationError(f"migration file names must look like 001_name.sql: {bad}")
    return files


def apply_migrations(database_url: str, directory: Path = MIGRATIONS_DIR) -> list[str]:
    """Apply every pending migration and return the names applied by this call."""
    files = migration_files(directory)
    applied_now: list[str] = []
    with psycopg.connect(database_url, autocommit=True) as conn:
        conn.execute("SELECT pg_advisory_lock(%s)", (_LOCK_KEY,))
        try:
            conn.execute(
                "CREATE TABLE IF NOT EXISTS schema_migrations ("
                " filename text PRIMARY KEY,"
                " checksum text NOT NULL,"
                " applied_at timestamptz NOT NULL DEFAULT now())"
            )
            known = dict(conn.execute("SELECT filename, checksum FROM schema_migrations"))
            for path in files:
                checksum = _checksum(path)
                if path.name in known:
                    if known[path.name] != checksum:
                        raise MigrationError(
                            f"{path.name} was edited after it was applied; add a new migration"
                        )
                    continue
                with conn.transaction():
                    conn.execute(path.read_text())
                    conn.execute(
                        "INSERT INTO schema_migrations (filename, checksum) VALUES (%s, %s)",
                        (path.name, checksum),
                    )
                applied_now.append(path.name)
        finally:
            conn.execute("SELECT pg_advisory_unlock(%s)", (_LOCK_KEY,))
    return applied_now


def main() -> None:
    from webhook_processor.config import ConfigError, load_settings

    try:
        settings = load_settings()
    except ConfigError as exc:
        raise SystemExit(str(exc)) from None
    applied = apply_migrations(settings.database_url)
    print("applied: " + ", ".join(applied) if applied else "up to date")


if __name__ == "__main__":
    main()
