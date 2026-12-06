"""Platform state in SQLite: pipeline versions, runs, schema snapshots, check results and circuit breakers."""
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
    status     TEXT NOT NULL,   -- running | success | failed | paused
    rows       INTEGER,
    batch_path TEXT,            -- landed source batch, kept for quarantine and sandbox replays
    started_at TEXT NOT NULL,
    ended_at   TEXT,
    error      TEXT
);
CREATE TABLE IF NOT EXISTS schema_snapshots (
    run_id      INTEGER PRIMARY KEY REFERENCES runs(id),
    pipeline    TEXT NOT NULL,
    schema_json TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS check_results (
    run_id     INTEGER NOT NULL REFERENCES runs(id),
    check_name TEXT NOT NULL,
    passed     INTEGER NOT NULL,
    observed,                   -- number for drift checks (history is read back from here), text otherwise
    expected   TEXT
);
CREATE INDEX IF NOT EXISTS check_results_run ON check_results(run_id);
CREATE TABLE IF NOT EXISTS breakers (       -- open circuit breaker: everything downstream of root_pipeline is paused
    id            INTEGER PRIMARY KEY,
    root_pipeline TEXT NOT NULL,
    run_id        INTEGER NOT NULL REFERENCES runs(id),
    reason        TEXT,
    impact_json   TEXT NOT NULL,
    opened_at     TEXT NOT NULL,
    closed_at     TEXT
);
"""


def connect(path) -> sqlite3.Connection:
    db = sqlite3.connect(path)
    db.row_factory = sqlite3.Row
    db.executescript(SCHEMA)
    return db


def now() -> str:
    return datetime.now(timezone.utc).isoformat()
