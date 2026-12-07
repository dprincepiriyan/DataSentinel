"""Incident state machine. One incident per opened circuit breaker.

DETECTED -> IMPACT_ASSESSED -> REMEDIATING -> TESTED [-> AWAITING_APPROVAL] -> DEPLOYED -> RECOVERING -> VALIDATED -> RESOLVED
ESCALATED (handed to a human): the fixer gave up, the fix was rejected or went stale, or recovery failed (via ROLLED_BACK).
An incident also goes to RESOLVED when the root pipeline succeeds again on its own (the breaker closed).
"""
import json

from . import store

TRANSITIONS = {
    None: {"DETECTED"},
    "DETECTED": {"IMPACT_ASSESSED", "RESOLVED"},
    "IMPACT_ASSESSED": {"REMEDIATING", "RESOLVED"},
    "REMEDIATING": {"TESTED", "ESCALATED", "RESOLVED"},
    "TESTED": {"AWAITING_APPROVAL", "DEPLOYED", "ESCALATED", "RESOLVED"},
    "AWAITING_APPROVAL": {"DEPLOYED", "ESCALATED", "RESOLVED"},
    "DEPLOYED": {"RECOVERING", "ROLLED_BACK"},
    "RECOVERING": {"VALIDATED", "ROLLED_BACK"},
    "VALIDATED": {"RESOLVED"},
    "ROLLED_BACK": {"ESCALATED"},
    "ESCALATED": {"RESOLVED"},
    "RESOLVED": set(),
}


def state(db, incident_id: int) -> str:
    return db.execute("SELECT state FROM incidents WHERE id = ?", (incident_id,)).fetchone()[0]


def transition(db, incident_id: int, to: str, detail: dict | None = None) -> None:
    current = state(db, incident_id)
    if to not in TRANSITIONS[current]:
        raise ValueError(f"incident {incident_id}: {current} -> {to} is not allowed")
    with db:
        db.execute("UPDATE incidents SET state = ?, updated_at = ? WHERE id = ?", (to, store.now(), incident_id))
        db.execute("INSERT INTO incident_events (incident_id, from_state, to_state, detail_json, at) VALUES (?, ?, ?, ?, ?)",
                   (incident_id, current, to, json.dumps(detail), store.now()))


def sync(db) -> None:
    """Open an incident for every new breaker; resolve incidents whose breaker has closed."""
    for b in db.execute("SELECT * FROM breakers WHERE id NOT IN (SELECT breaker_id FROM incidents)").fetchall():
        with db:
            incident_id = db.execute(
                "INSERT INTO incidents (breaker_id, root_pipeline, state, created_at, updated_at) VALUES (?, ?, 'DETECTED', ?, ?)",
                (b["id"], b["root_pipeline"], store.now(), store.now())).lastrowid
            db.execute("INSERT INTO incident_events (incident_id, from_state, to_state, detail_json, at) VALUES (?, NULL, 'DETECTED', ?, ?)",
                       (incident_id, json.dumps({"reason": b["reason"]}), store.now()))
        impact = json.loads(b["impact_json"])
        transition(db, incident_id, "IMPACT_ASSESSED", {"paused": len(impact["pipelines"]), "columns_at_risk": len(impact["columns_at_risk"])})
        if b["closed_at"]:  # failed and recovered before we looked
            transition(db, incident_id, "RESOLVED", {"note": "root pipeline succeeded again"})
    for inc in db.execute(
        """SELECT i.id FROM incidents i JOIN breakers b ON b.id = i.breaker_id
           WHERE b.closed_at IS NOT NULL AND i.state != 'RESOLVED'""").fetchall():
        transition(db, inc["id"], "RESOLVED", {"note": "root pipeline succeeded again"})
