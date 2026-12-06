"""Platform state in SQLite: pipeline versions and runs. Later phases add their own tables here."""
import sqlite3
from datetime import datetime, timezone

SCHEMA = """
CREATE TABLE IF NOT EXISTS pipeline_versions (
    pipeline   TEXT NOT NULL,
    version    INTEGER NOT NULL,
    yaml       TEXT NOT NULL,
    active     INTEGER NOT NULL DEFAULT 1,
    created_at TEXT NOT NULL,
    created_by TEXT NOT NULL,
    PRIMARY KEY (pipeline, version)
);
CREATE TABLE IF NOT EXISTS runs (
    id         INTEGER PRIMARY KEY,
    pipeline   TEXT NOT NULL,
    version    INTEGER NOT NULL,
    status     TEXT NOT NULL,   -- running | success | failed | skipped
    rows       INTEGER,
    batch_path TEXT,            -- landed source batch, kept for quarantine and sandbox replays
    started_at TEXT NOT NULL,
    ended_at   TEXT,
    error      TEXT
);
"""


def connect(path) -> sqlite3.Connection:
    db = sqlite3.connect(path)
    db.row_factory = sqlite3.Row
    db.executescript(SCHEMA)
    return db


def now() -> str:
    return datetime.now(timezone.utc).isoformat()
