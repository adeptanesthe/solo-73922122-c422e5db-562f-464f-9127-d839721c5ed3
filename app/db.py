"""SQLite schema and thin data-access helpers.

All money is stored as integer cents.  Every mutating operation runs inside a
single ``BEGIN IMMEDIATE`` transaction; the settlement layer re-checks the
books inside that transaction, so "what is on the books at posting time" is
the sole authority for every decision.
"""

from __future__ import annotations

import os
import sqlite3
from contextlib import contextmanager
from typing import Iterator

SCHEMA = """
CREATE TABLE IF NOT EXISTS events (
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    session     TEXT NOT NULL,
    kind        TEXT NOT NULL,
    payload     TEXT NOT NULL,
    at          TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS session_state (
    session      TEXT PRIMARY KEY,
    next_stream  INTEGER NOT NULL DEFAULT 1,
    cursor_seq   INTEGER NOT NULL DEFAULT 1,
    created_at   TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS session_meta (
    session           TEXT PRIMARY KEY,
    constituent_code  TEXT NOT NULL,
    created_at        TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS subscriptions (
    session          TEXT NOT NULL,
    order_no         TEXT NOT NULL,
    seq              INTEGER NOT NULL,
    substitute_qty   INTEGER NOT NULL CHECK (substitute_qty >= 0),
    prepaid_cents    INTEGER NOT NULL CHECK (prepaid_cents >= 0),
    allocated_qty    INTEGER NOT NULL DEFAULT 0 CHECK (allocated_qty >= 0),
    cost_cents       INTEGER NOT NULL DEFAULT 0 CHECK (cost_cents >= 0),
    status           TEXT NOT NULL DEFAULT 'open',
    created_at       TEXT NOT NULL,
    PRIMARY KEY (session, order_no),
    UNIQUE (session, seq)
);

CREATE TABLE IF NOT EXISTS trades (
    id               INTEGER PRIMARY KEY AUTOINCREMENT,
    session          TEXT NOT NULL,
    stream_no        INTEGER NOT NULL CHECK (stream_no >= 1),
    qty              INTEGER NOT NULL CHECK (qty >= 0),
    price_cents      INTEGER NOT NULL CHECK (price_cents >= 0),
    allocated_qty    INTEGER NOT NULL DEFAULT 0 CHECK (allocated_qty >= 0),
    status           TEXT NOT NULL DEFAULT 'pending',
    active_version   INTEGER NOT NULL DEFAULT 1,
    created_at       TEXT NOT NULL,
    updated_at       TEXT NOT NULL,
    UNIQUE (session, stream_no)
);

CREATE TABLE IF NOT EXISTS trade_versions (
    id               INTEGER PRIMARY KEY AUTOINCREMENT,
    trade_id         INTEGER NOT NULL REFERENCES trades(id),
    version          INTEGER NOT NULL,
    qty              INTEGER NOT NULL CHECK (qty >= 0),
    price_cents      INTEGER NOT NULL CHECK (price_cents >= 0),
    status           TEXT NOT NULL,
    reason           TEXT,
    created_at       TEXT NOT NULL,
    UNIQUE (trade_id, version)
);

CREATE TABLE IF NOT EXISTS allocations (
    id               INTEGER PRIMARY KEY AUTOINCREMENT,
    session          TEXT NOT NULL,
    trade_id         INTEGER NOT NULL REFERENCES trades(id),
    version          INTEGER NOT NULL,
    order_no         TEXT NOT NULL,
    qty              INTEGER NOT NULL CHECK (qty >= 0),
    price_cents      INTEGER NOT NULL CHECK (price_cents >= 0),
    cost_cents       INTEGER NOT NULL CHECK (cost_cents >= 0),
    created_at       TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_alloc_session ON allocations(session);
CREATE INDEX IF NOT EXISTS idx_alloc_order ON allocations(session, order_no);
CREATE INDEX IF NOT EXISTS idx_alloc_trade ON allocations(trade_id);

CREATE TABLE IF NOT EXISTS receipts (
    session       TEXT NOT NULL,
    order_no      TEXT NOT NULL,
    version       INTEGER NOT NULL,
    status        TEXT NOT NULL,
    body          TEXT NOT NULL,
    created_at    TEXT NOT NULL,
    PRIMARY KEY (session, order_no, version)
);

CREATE TABLE IF NOT EXISTS corrections (
    id             TEXT PRIMARY KEY,
    session        TEXT NOT NULL,
    stream_no      INTEGER NOT NULL,
    qty            INTEGER NOT NULL,
    price_cents    INTEGER NOT NULL,
    status         TEXT NOT NULL DEFAULT 'trial',
    reason         TEXT,
    result         TEXT,
    created_at     TEXT NOT NULL,
    updated_at     TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_corrections_session ON corrections(session, stream_no);
"""


def connect(path: str) -> sqlite3.Connection:
    folder = os.path.dirname(os.path.abspath(path))
    if folder:
        os.makedirs(folder, exist_ok=True)
    conn = sqlite3.connect(path, timeout=30, isolation_level=None, check_same_thread=False)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("PRAGMA foreign_keys=ON")
    conn.execute("PRAGMA busy_timeout=30000")
    return conn


def init_db(conn: sqlite3.Connection) -> None:
    conn.executescript(SCHEMA)


@contextmanager
def write_tx(conn: sqlite3.Connection) -> Iterator[sqlite3.Connection]:
    """One immediate write transaction; commit on success, roll back on error."""
    conn.execute("BEGIN IMMEDIATE")
    try:
        yield conn
    except BaseException:
        conn.execute("ROLLBACK")
        raise
    else:
        conn.execute("COMMIT")


@contextmanager
def snapshot(conn: sqlite3.Connection) -> Iterator[sqlite3.Connection]:
    """A consistent read snapshot so multi-query views never see a half-written ledger."""
    conn.execute("BEGIN")
    try:
        yield conn
    except BaseException:
        conn.execute("ROLLBACK")
        raise
    else:
        conn.execute("COMMIT")
