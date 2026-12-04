"""SQLite persistence and transactional state handling.

At any time there are two independent record sets:

* the **published** sheet — the record set materialised by the last applied
  batch.  Frame lookups always use it, including while a correction batch is
  being reviewed.
* the **draft** set — the single open batch.  It is invisible to lookups
  until it is applied.

A batch row owns the operations it was submitted with (the delta of
upserts/deletes) and the full sheet it was checked against when it was
stored.  Publishing is a compare-and-set state flip plus a
``published_revision`` change inside one write transaction.  Concurrent
direct batches are rebased onto the newest published sheet inside that
transaction, so a later publish merges the earlier batch's untouched
records instead of overwriting them with a stale snapshot.

Read-only queries that must stay self-consistent (frame lookups) take a
single SQLite snapshot transaction: revision, records and analysis inputs
are all read from the same effective table version.
"""

from __future__ import annotations

import json
import os
import sqlite3
from contextlib import contextmanager
from typing import Any, Iterator

SCHEMA = """
CREATE TABLE IF NOT EXISTS assets (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    name TEXT NOT NULL UNIQUE,
    fps TEXT NOT NULL,
    is_master INTEGER NOT NULL DEFAULT 0 CHECK (is_master IN (0, 1)),
    frame_count INTEGER CHECK (frame_count IS NULL OR frame_count > 0),
    created_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now'))
);

CREATE UNIQUE INDEX IF NOT EXISTS one_master
    ON assets(is_master) WHERE is_master = 1;

CREATE TABLE IF NOT EXISTS batches (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    revision INTEGER NOT NULL UNIQUE,
    base_revision INTEGER NOT NULL DEFAULT 0,
    status TEXT NOT NULL CHECK (status IN ('pending', 'applied', 'cancelled')),
    operations TEXT NOT NULL DEFAULT '[]',
    created_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now')),
    applied_at TEXT,
    cancelled_at TEXT
);

CREATE UNIQUE INDEX IF NOT EXISTS one_pending_batch
    ON batches(status) WHERE status = 'pending';

CREATE UNIQUE INDEX IF NOT EXISTS one_applied_batch
    ON batches(revision) WHERE status = 'applied';

CREATE TABLE IF NOT EXISTS clap_records (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    batch_id INTEGER NOT NULL REFERENCES batches(id) ON DELETE CASCADE,
    record_number TEXT NOT NULL,
    asset_a_id INTEGER NOT NULL REFERENCES assets(id),
    frame_a INTEGER NOT NULL CHECK (frame_a >= 0),
    asset_b_id INTEGER NOT NULL REFERENCES assets(id),
    frame_b INTEGER NOT NULL CHECK (frame_b >= 0),
    UNIQUE (batch_id, record_number),
    CHECK (asset_a_id <> asset_b_id)
);

CREATE INDEX IF NOT EXISTS clap_records_batch ON clap_records(batch_id);
CREATE INDEX IF NOT EXISTS clap_records_asset_a ON clap_records(asset_a_id);
CREATE INDEX IF NOT EXISTS clap_records_asset_b ON clap_records(asset_b_id);

CREATE TABLE IF NOT EXISTS state (
    key TEXT PRIMARY KEY,
    value TEXT NOT NULL
);
"""

DEFAULT_DB_PATH = os.path.join(
    os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "data", "sync.db"
)


def db_path() -> str:
    return os.environ.get("SYNC_DB_PATH", DEFAULT_DB_PATH)


def connect(path: str | None = None) -> sqlite3.Connection:
    target = path or db_path()
    directory = os.path.dirname(target)
    if directory:
        os.makedirs(directory, exist_ok=True)
    # Endpoints are sync and run in a worker thread; the connection is created
    # and closed in that same thread. check_same_thread=False is defensive only
    # (e.g. a future async endpoint); access is still one request per connection.
    connection = sqlite3.connect(
        target, isolation_level=None, timeout=30, check_same_thread=False
    )
    connection.row_factory = sqlite3.Row
    connection.execute("PRAGMA foreign_keys = ON")
    connection.execute("PRAGMA synchronous = FULL")
    return connection


def _ensure_wal(connection: sqlite3.Connection) -> None:
    """WAL is persistent, but switching mode needs an exclusive lock.

    Setting it once at startup keeps per-request connections from blocking
    each other on the mode change.
    """
    connection.execute("PRAGMA journal_mode = WAL")


def init_db(connection: sqlite3.Connection) -> None:
    _ensure_wal(connection)
    connection.executescript(SCHEMA)
    # Migrate databases created by earlier releases (the Docker volume keeps
    # the old file across image upgrades).
    batch_columns = {row[1] for row in connection.execute("PRAGMA table_info(batches)")}
    if "base_revision" not in batch_columns:
        connection.execute(
            "ALTER TABLE batches ADD COLUMN base_revision INTEGER NOT NULL DEFAULT 0"
        )
    connection.execute(
        "INSERT OR IGNORE INTO state(key, value) VALUES ('published_revision', '0')"
    )


@contextmanager
def transaction(connection: sqlite3.Connection) -> Iterator[sqlite3.Connection]:
    """One atomic unit of work; any exception rolls the whole batch back."""
    connection.execute("BEGIN IMMEDIATE")
    try:
        yield connection
    except BaseException:
        connection.execute("ROLLBACK")
        raise
    else:
        connection.execute("COMMIT")


@contextmanager
def read_snapshot(connection: sqlite3.Connection) -> Iterator[sqlite3.Connection]:
    """A single consistent read snapshot for one query.

    With ``isolation_level=None`` every SELECT is its own autocommit
    transaction otherwise, so a publish committing between the revision read
    and the records read could make a response mix two sheet versions.
    A deferred ``BEGIN`` pins one WAL snapshot for all reads in the block.
    """
    connection.execute("BEGIN")
    try:
        yield connection
    except BaseException:
        connection.execute("ROLLBACK")
        raise
    else:
        connection.execute("COMMIT")


def _asset(row: sqlite3.Row | None) -> dict[str, Any] | None:
    return dict(row) if row is not None else None


def list_assets(connection: sqlite3.Connection) -> list[dict[str, Any]]:
    rows = connection.execute(
        "SELECT id, name, fps, is_master, frame_count, created_at "
        "FROM assets ORDER BY is_master DESC, id"
    ).fetchall()
    return [dict(row) for row in rows]


def master_asset(connection: sqlite3.Connection) -> dict[str, Any] | None:
    row = connection.execute(
        "SELECT id, name, fps, is_master, frame_count, created_at "
        "FROM assets WHERE is_master = 1"
    ).fetchone()
    return _asset(row)


def find_asset(connection: sqlite3.Connection, asset_id: int) -> dict[str, Any] | None:
    row = connection.execute(
        "SELECT id, name, fps, is_master, frame_count, created_at "
        "FROM assets WHERE id = ?",
        (asset_id,),
    ).fetchone()
    return _asset(row)


def find_asset_by_name(connection: sqlite3.Connection, name: str) -> dict[str, Any] | None:
    row = connection.execute(
        "SELECT id, name, fps, is_master, frame_count, created_at "
        "FROM assets WHERE name = ?",
        (name,),
    ).fetchone()
    return _asset(row)


def all_asset_ids(connection: sqlite3.Connection) -> list[int]:
    return [int(row[0]) for row in connection.execute("SELECT id FROM assets ORDER BY id")]


def published_revision(connection: sqlite3.Connection) -> int:
    row = connection.execute(
        "SELECT value FROM state WHERE key = 'published_revision'"
    ).fetchone()
    return int(row["value"])


def batch_records(connection: sqlite3.Connection, batch_id: int) -> list[dict[str, Any]]:
    rows = connection.execute(
        "SELECT record_number, asset_a_id, frame_a, asset_b_id, frame_b "
        "FROM clap_records WHERE batch_id = ? ORDER BY record_number",
        (batch_id,),
    ).fetchall()
    return [dict(row) for row in rows]


def published_records(
    connection: sqlite3.Connection, revision: int | None = None
) -> list[dict[str, Any]]:
    if revision is None:
        revision = published_revision(connection)
    if revision == 0:
        return []
    rows = connection.execute(
        "SELECT r.record_number, r.asset_a_id, r.frame_a, r.asset_b_id, r.frame_b "
        "FROM clap_records r "
        "JOIN batches b ON b.id = r.batch_id "
        "WHERE b.status = 'applied' AND b.revision = ? "
        "ORDER BY r.record_number",
        (revision,),
    ).fetchall()
    return [dict(row) for row in rows]


def set_published_revision(connection: sqlite3.Connection, revision: int) -> None:
    connection.execute(
        "UPDATE state SET value = ? WHERE key = 'published_revision'",
        (str(revision),),
    )


def pending_batch(connection: sqlite3.Connection) -> dict[str, Any] | None:
    row = connection.execute(
        "SELECT id, revision, base_revision, status, operations, created_at, "
        "applied_at, cancelled_at FROM batches WHERE status = 'pending'"
    ).fetchone()
    return _batch(row)


def find_batch(connection: sqlite3.Connection, batch_id: int) -> dict[str, Any] | None:
    row = connection.execute(
        "SELECT id, revision, base_revision, status, operations, created_at, "
        "applied_at, cancelled_at FROM batches WHERE id = ?",
        (batch_id,),
    ).fetchone()
    return _batch(row)


def list_batches(connection: sqlite3.Connection) -> list[dict[str, Any]]:
    rows = connection.execute(
        "SELECT id, revision, base_revision, status, operations, created_at, "
        "applied_at, cancelled_at FROM batches ORDER BY id"
    ).fetchall()
    return [_batch(row) for row in rows if row is not None]


def _batch(row: sqlite3.Row | None) -> dict[str, Any] | None:
    if row is None:
        return None
    result = dict(row)
    result["operations"] = json.loads(result["operations"])
    return result


def next_revision(connection: sqlite3.Connection) -> int:
    row = connection.execute("SELECT COALESCE(MAX(revision), 0) + 1 FROM batches").fetchone()
    return int(row[0])


def applied_batch(connection: sqlite3.Connection) -> dict[str, Any] | None:
    revision = published_revision(connection)
    if revision == 0:
        return None
    row = connection.execute(
        "SELECT id, revision, base_revision, status, operations, created_at, "
        "applied_at, cancelled_at "
        "FROM batches WHERE status = 'applied' AND revision = ?",
        (revision,),
    ).fetchone()
    return _batch(row)
