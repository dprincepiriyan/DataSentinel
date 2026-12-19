"""Incident UI and approvals:  uvicorn datasentinel.api:app --port 8000

Reads the platform state and records decisions. The worker (python -m datasentinel) does the deploying.
Everyone signs in (python -m datasentinel.api adduser NAME), and each decision is recorded under that name.
shortcut: HTTP Basic sign-in, so serve it over HTTPS (a reverse proxy) beyond localhost; no roles, no lockout after failed tries
"""
import difflib
import getpass
import hashlib
import hmac
import json
import os
import secrets
import sys
from contextlib import closing
from pathlib import Path
from typing import Annotated, Literal
from urllib.parse import urlsplit

import yaml
from fastapi import Depends, FastAPI, HTTPException, Request
from fastapi.middleware.trustedhost import TrustedHostMiddleware
from fastapi.responses import FileResponse
from fastapi.security import HTTPBasic, HTTPBasicCredentials
from pydantic import BaseModel, StringConstraints

from . import detector, patches, store

DATA = Path(os.environ.get("DATASENTINEL_DATA", "data"))
HOSTS = os.environ.get("DATASENTINEL_HOSTS", "localhost,127.0.0.1").split(",")  # the names this UI is reached by


def _hash(password: str, salt: bytes) -> bytes:
    return hashlib.scrypt(password.encode(), salt=salt, n=2**14, r=8, p=1)


def add_user(name: str, password: str) -> None:
    """Add a reviewer, or set a new password for one: DATA/users holds name:salt:scrypt hash, never the password."""
    if not name or ":" in name or len(name) > 100 or len(password) < 8:
        raise ValueError("the name must be 1-100 characters without ':', the password at least 8 characters")
    path = DATA / "users"
    lines = [l for l in (path.read_text().splitlines() if path.exists() else []) if l.split(":")[0] != name]
    salt = secrets.token_bytes(16)
    DATA.mkdir(exist_ok=True)
    path.write_text("\n".join([*lines, f"{name}:{salt.hex()}:{_hash(password, salt).hex()}"]) + "\n")
    path.chmod(0o600)


def _user(credentials: HTTPBasicCredentials = Depends(HTTPBasic(realm="DataSentinel"))) -> str:
    path = DATA / "users"
    users = {n: (bytes.fromhex(salt), bytes.fromhex(h)) for n, salt, h in
             (line.split(":") for line in (path.read_text().splitlines() if path.exists() else []) if line)}
    salt, expected = users.get(credentials.username, (b"unknown user", b""))  # hash anyway, so timing doesn't reveal names
    if not hmac.compare_digest(_hash(credentials.password, salt), expected):
        raise HTTPException(401, "wrong name or password", headers={"WWW-Authenticate": 'Basic realm="DataSentinel"'})
    return credentials.username


app = FastAPI(title="DataSentinel", dependencies=[Depends(_user)])
app.add_middleware(TrustedHostMiddleware, allowed_hosts=HOSTS)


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


@app.get("/api/me")
def me(user: str = Depends(_user)) -> dict:
    return {"name": user}


class Decision(BaseModel):
    decision: Literal["approved", "rejected"]
    comment: Annotated[str, StringConstraints(strip_whitespace=True, max_length=2000)] = ""


def _same_site(request: Request) -> None:
    origin = request.headers.get("origin")
    if origin and urlsplit(origin).netloc != request.headers["host"]:  # another website must not approve a deploy
        raise HTTPException(403, "cross-site request refused")


@app.post("/api/fixes/{fix_id}/decision")
def decide(fix_id: int, body: Decision, request: Request, user: str = Depends(_user)) -> dict:
    _same_site(request)
    with _db() as db, db:
        done = db.execute(
            """UPDATE approvals SET decision = ?, decided_by = ?, comment = ?, decided_at = ?
               WHERE fix_id = ? AND decision IS NULL AND EXISTS (
                   SELECT 1 FROM fixes f JOIN incidents i ON i.id = f.incident_id WHERE f.id = fix_id AND i.state = 'AWAITING_APPROVAL')""",
            (body.decision, user, body.comment, store.now(), fix_id)).rowcount
    if not done:
        raise HTTPException(409, "this fix is not waiting for a decision")
    return {"recorded": body.decision}


@app.post("/api/incidents/{incident_id}/accept")
def accept(incident_id: int, request: Request, user: str = Depends(_user)) -> dict:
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
                          (incident_id, found["root_pipeline"], found["run_id"], user, store.now())).rowcount:
            raise HTTPException(409, "already accepted")
    return {"recorded": "accepted"}


if __name__ == "__main__":  # python -m datasentinel.api adduser NAME
    if sys.argv[1:2] != ["adduser"] or len(sys.argv) != 3:
        sys.exit("usage: python -m datasentinel.api adduser NAME")
    password = getpass.getpass(f"password for {sys.argv[2]}: ")
    if password != getpass.getpass("again: "):
        sys.exit("the passwords differ")
    add_user(sys.argv[2], password)
    print(f"{sys.argv[2]} can sign in; the users are in {DATA / 'users'}")
