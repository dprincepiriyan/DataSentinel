"""Platform state in SQLite: pipeline versions, runs, checks, circuit breakers, incidents and fixes."""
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
    status     TEXT NOT NULL,   -- running | success | failed | paused | rolled_back
    rows       INTEGER,
    batch_path TEXT,            -- landed source batch, kept for quarantine and sandbox replays
    started_at TEXT NOT NULL,
    ended_at   TEXT,
    error      TEXT
);
CREATE INDEX IF NOT EXISTS runs_pipeline ON runs(pipeline, id);  -- every check looks up its pipeline's recent runs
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
CREATE TABLE IF NOT EXISTS incidents (      -- one per opened breaker; see incidents.py for the states
    id            INTEGER PRIMARY KEY,
    breaker_id    INTEGER NOT NULL UNIQUE REFERENCES breakers(id),
    root_pipeline TEXT NOT NULL,
    state         TEXT NOT NULL,
    cause         TEXT,
    confidence    REAL,
    explanation   TEXT,
    created_at    TEXT NOT NULL,
    updated_at    TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS incident_events (
    incident_id INTEGER NOT NULL REFERENCES incidents(id),
    from_state  TEXT,
    to_state    TEXT NOT NULL,
    detail_json TEXT,
    at          TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS fixes (          -- every patch tried in the sandbox
    id            INTEGER PRIMARY KEY,
    incident_id   INTEGER NOT NULL REFERENCES incidents(id),
    attempt       INTEGER NOT NULL,
    patch_json    TEXT NOT NULL,
    source        TEXT NOT NULL,            -- rules | agent
    sandbox_json  TEXT NOT NULL,
    passed        INTEGER NOT NULL,
    submitted     INTEGER NOT NULL DEFAULT 0,
    created_at    TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS approvals (      -- one per submitted fix; decision stays NULL until someone (or the policy) decides
    fix_id       INTEGER PRIMARY KEY REFERENCES fixes(id),
    base_version INTEGER NOT NULL,          -- pipeline version the fix was tested against; also the rollback point
    reasons_json TEXT NOT NULL,             -- why a human must decide; [] means the policy approved it
    decision     TEXT,                      -- approved | rejected
    decided_by   TEXT,
    comment      TEXT,
    requested_at TEXT NOT NULL,
    decided_at   TEXT
);
CREATE TABLE IF NOT EXISTS acceptances (    -- a human says the quarantined data is right after all (see drift_resets)
    incident_id  INTEGER PRIMARY KEY REFERENCES incidents(id),
    pipeline     TEXT NOT NULL,
    run_id       INTEGER NOT NULL REFERENCES runs(id),  -- the failed run whose data was accepted
    decided_by   TEXT NOT NULL,
    requested_at TEXT NOT NULL,
    done_at      TEXT,                      -- set by the worker once it has re-run the pipeline
    result       TEXT
);
CREATE TABLE IF NOT EXISTS drift_resets (   -- drift checks of this pipeline only compare with runs after after_run
    pipeline    TEXT NOT NULL,
    after_run   INTEGER NOT NULL,
    incident_id INTEGER NOT NULL REFERENCES incidents(id)
);
CREATE TABLE IF NOT EXISTS agent_steps (    -- the agent's full trace: every model turn and tool call
    incident_id INTEGER NOT NULL REFERENCES incidents(id),
    step        INTEGER NOT NULL,
    tool        TEXT,                       -- NULL when the model answered without calling a tool
    input_json  TEXT,
    output_json TEXT,
    reasoning   TEXT,
    tokens      INTEGER,
    at          TEXT NOT NULL
);
"""


def connect(path) -> sqlite3.Connection:
    db = sqlite3.connect(path)
    db.row_factory = sqlite3.Row
    db.executescript(SCHEMA)
    return db


def now() -> str:
    return datetime.now(timezone.utc).isoformat()
