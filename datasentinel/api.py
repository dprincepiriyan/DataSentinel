"""Incident UI and approvals:  uvicorn datasentinel.api:app --port 8000

Reads the platform state and records decisions. The worker (python -m datasentinel) does the deploying.
shortcut: no login, the reviewer types their name, so keep it on localhost; add real auth before exposing it
"""
import difflib
import json
import os
from contextlib import closing
from pathlib import Path
from typing import Annotated, Literal
from urllib.parse import urlsplit

import yaml
from fastapi import FastAPI, HTTPException, Request
from fastapi.middleware.trustedhost import TrustedHostMiddleware
from fastapi.responses import FileResponse
from pydantic import BaseModel, StringConstraints

from . import detector, patches, store

DATA = Path(os.environ.get("DATASENTINEL_DATA", "data"))

app = FastAPI(title="DataSentinel")
app.add_middleware(TrustedHostMiddleware, allowed_hosts=["localhost", "127.0.0.1"])


def _db():
    DATA.mkdir(exist_ok=True)
    return closing(store.connect(DATA / "state.db"))


def _rows(cursor) -> list[dict]:
    """Rows as dicts, with every *_json column decoded under its plain name."""
    return [{k.removesuffix("_json"): json.loads(v) if k.endswith("_json") and v else v for k, v in dict(r).items()} for r in cursor]


@app.get("/")
def page():
    return FileResponse(Path(__file__).with_name("ui.html"))


@app.get("/api/overview")
def overview() -> dict:
    with _db() as db:
        return {
            "pipelines": dict(map(tuple, db.execute(
                "SELECT status, count(*) FROM runs WHERE id IN (SELECT max(id) FROM runs GROUP BY pipeline) GROUP BY status"))),
            "incidents": _rows(db.execute("SELECT id, root_pipeline, state, cause, created_at FROM incidents ORDER BY id DESC LIMIT 100")),
        }


@app.get("/api/incidents/{incident_id}")
def incident(incident_id: int) -> dict:
    with _db() as db:
        found = _rows(db.execute("""SELECT i.*, b.reason, b.impact_json FROM incidents i JOIN breakers b ON b.id = i.breaker_id
                                    WHERE i.id = ?""", (incident_id,)))
        if not found:
            raise HTTPException(404, f"no incident {incident_id}")
        fixes = _rows(db.execute("SELECT * FROM fixes WHERE incident_id = ? ORDER BY attempt", (incident_id,)))
        approval = next(iter(_rows(db.execute(
            "SELECT a.* FROM approvals a JOIN fixes f ON f.id = a.fix_id WHERE f.incident_id = ? ORDER BY a.fix_id DESC LIMIT 1", (incident_id,)))), None)
        if approval:
            fix = next(f for f in fixes if f["id"] == approval["fix_id"])
            approval["diffs"] = []
            for pid, new in patches.changes(fix["patch"]).items():
                version = approval["base_version"] if pid == fix["patch"]["pipeline"] else fix["sandbox"]["versions"][pid]
                old = db.execute("SELECT yaml FROM pipeline_versions WHERE pipeline = ? AND version = ?", (pid, version)).fetchone()[0]
                if files := fix["sandbox"].get("model_files"):  # dbt: the model file as it is, and as the deploy will write it
                    new = files[pid]
                else:
                    old = yaml.safe_load(old).get("transform", "SELECT * FROM source")
                approval["diffs"].append({"pipeline": pid, "diff": list(difflib.unified_diff(
                    old.splitlines(), new.splitlines(), "current", "proposed", lineterm=""))})
        failed = [r[0] for r in db.execute("SELECT check_name FROM check_results c JOIN breakers b ON b.run_id = c.run_id WHERE b.id = ? AND NOT c.passed",
                                           (found[0]["breaker_id"],))]
        return {
            **found[0], "fixes": fixes, "approval": approval, "acceptable": detector.only_drift(failed),
            "acceptance": next(iter(_rows(db.execute("SELECT * FROM acceptances WHERE incident_id = ?", (incident_id,)))), None),
            "events": _rows(db.execute("SELECT * FROM incident_events WHERE incident_id = ? ORDER BY rowid", (incident_id,))),
            # output_json may be cut short by the agent's size limit, so it is passed on as text
            "steps": [dict(r) for r in db.execute("SELECT step, tool, input_json, output_json, reasoning FROM agent_steps WHERE incident_id = ? ORDER BY rowid", (incident_id,))],
        }


class Decision(BaseModel):
    decision: Literal["approved", "rejected"]
    by: Annotated[str, StringConstraints(strip_whitespace=True, min_length=1, max_length=100)]
    comment: Annotated[str, StringConstraints(strip_whitespace=True, max_length=2000)] = ""


def _same_site(request: Request) -> None:
    origin = request.headers.get("origin")
    if origin and urlsplit(origin).netloc != request.headers["host"]:  # another website must not approve a deploy
        raise HTTPException(403, "cross-site request refused")


@app.post("/api/fixes/{fix_id}/decision")
def decide(fix_id: int, body: Decision, request: Request) -> dict:
    _same_site(request)
    with _db() as db, db:
        done = db.execute(
            """UPDATE approvals SET decision = ?, decided_by = ?, comment = ?, decided_at = ?
               WHERE fix_id = ? AND decision IS NULL AND EXISTS (
                   SELECT 1 FROM fixes f JOIN incidents i ON i.id = f.incident_id WHERE f.id = fix_id AND i.state = 'AWAITING_APPROVAL')""",
            (body.decision, body.by, body.comment, store.now(), fix_id)).rowcount
    if not done:
        raise HTTPException(409, "this fix is not waiting for a decision")
    return {"recorded": body.decision}


class Acceptance(BaseModel):
    by: Annotated[str, StringConstraints(strip_whitespace=True, min_length=1, max_length=100)]


@app.post("/api/incidents/{incident_id}/accept")
def accept(incident_id: int, body: Acceptance, request: Request) -> dict:
    """The quarantined data is right after all (a real drop or jump): load it and restart the drift history from it."""
    _same_site(request)
    with _db() as db, db:
        found = db.execute("""SELECT i.state, i.root_pipeline, b.run_id FROM incidents i JOIN breakers b ON b.id = i.breaker_id
                              WHERE i.id = ?""", (incident_id,)).fetchone()
        failed = found and [r[0] for r in db.execute("SELECT check_name FROM check_results WHERE run_id = ? AND NOT passed", (found["run_id"],))]
        if not found or found["state"] != "ESCALATED" or not detector.only_drift(failed):
            raise HTTPException(409, "only an escalated incident where nothing but drift checks failed can be accepted")
        # one statement, so two clicks at once can't both pass a check and then collide on the key
        if not db.execute("INSERT OR IGNORE INTO acceptances (incident_id, pipeline, run_id, decided_by, requested_at) VALUES (?, ?, ?, ?, ?)",
                          (incident_id, found["root_pipeline"], found["run_id"], body.by, store.now())).rowcount:
            raise HTTPException(409, "already accepted")
    return {"recorded": "accepted"}
