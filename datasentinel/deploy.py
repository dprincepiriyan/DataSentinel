"""Approval gate, deployment, recovery and rollback. Only the worker process calls this; the UI just records decisions."""
import json
import os
from pathlib import Path

import duckdb
import yaml
from sqlglot import exp, parse_one

from . import dbt, incidents, lineage, patches, registry, runner, sandbox, store

MIN_CONFIDENCE = 0.9
MAPPING_NODES = {exp.Select, exp.From, exp.Table, exp.Identifier, exp.Column, exp.Dot, exp.Alias, exp.Cast, exp.DataType}


def approval_reasons(root: str, sql: str, confidence: float, source: str, pipelines: dict) -> list[str]:
    """Why a human must approve this fix. An empty list means it may deploy by itself."""
    reasons = []
    if source == "agent":  # its own confidence says little: in real runs it was 0.95 or 1 for right and wrong fixes alike
        reasons.append("written by the AI agent")
    if high := [pid for pid in [root, *lineage.downstream(pipelines, root)] if pipelines[pid].get("criticality") == "high"]:
        reasons.append(f"affects high-criticality pipelines: {', '.join(high)}")
    if confidence < MIN_CONFIDENCE:
        reasons.append(f"confidence {confidence} is below {MIN_CONFIDENCE}")
    if any(type(node) not in MAPPING_NODES for node in parse_one(sql, read="duckdb").walk()):
        reasons.append("the fix does more than rename or cast columns")
    return reasons


def step(pipelines_dir, con, db, landing_dir: Path) -> list[int]:
    """Gate newly tested fixes, then act on every decision made so far. Returns the incidents whose state moved."""
    moved = _gate(pipelines_dir, db)
    if moved is None:
        return []
    moved += _accept(pipelines_dir, con, db, landing_dir)
    for a in db.execute(
        """SELECT a.*, f.incident_id, f.patch_json, json_extract(f.patch_json, '$.pipeline') AS patched, i.root_pipeline AS failed, i.breaker_id
           FROM approvals a
           JOIN fixes f ON f.id = a.fix_id JOIN incidents i ON i.id = f.incident_id
           WHERE a.decision IS NOT NULL AND i.state IN ('TESTED', 'AWAITING_APPROVAL') ORDER BY a.fix_id""").fetchall():
        if a["decision"] == "rejected":
            incidents.transition(db, a["incident_id"], "ESCALATED", {"reason": f"fix rejected by {a['decided_by']}: {a['comment'] or 'no comment'}"})
            moved.append(a["incident_id"])
            continue
        if (pipelines := _load(pipelines_dir, db)) is None:
            break  # wait until the files are valid again
        if a["patched"] not in pipelines:
            incidents.transition(db, a["incident_id"], "ESCALATED", {"reason": f"pipeline {a['patched']} no longer exists"})
            moved.append(a["incident_id"])
        elif _deploy(pipelines, pipelines_dir, con, db, landing_dir, a):
            moved.append(a["incident_id"])
    return list(dict.fromkeys(moved))


def _accept(pipelines_dir, con, db, landing_dir: Path) -> list[int]:
    """Re-run each pipeline whose quarantined data a person accepted. Its drift checks now start from that data."""
    pending = db.execute(
        """SELECT a.*, i.breaker_id FROM acceptances a JOIN incidents i ON i.id = a.incident_id
           WHERE a.done_at IS NULL AND i.state = 'ESCALATED'""").fetchall()
    if not pending or (pipelines := _load(pipelines_dir, db)) is None:
        return []
    for a in pending:
        if a["pipeline"] not in pipelines:
            result = f"pipeline {a['pipeline']} no longer exists"
        else:
            # the batch the person accepted, not a newer one they never saw (runner keeps it until this is done)
            batch = db.execute("SELECT batch_path FROM runs WHERE id = ?", (a["run_id"],)).fetchone()["batch_path"]
            # the change flows downstream too, so their drift checks restart with it rather than each raising its own incident
            after = db.execute("SELECT max(id) FROM runs").fetchone()[0]
            db.executemany("INSERT INTO drift_resets (pipeline, after_run, incident_id) VALUES (?, ?, ?)",
                           [(pid, after, a["incident_id"]) for pid in [a["pipeline"], *lineage.downstream(pipelines, a["pipeline"])]])
            _, status, error, _ = runner.run_pipeline(pipelines[a["pipeline"]], con, db, landing_dir, replay=batch)
            result = "loaded" if status == "success" else f"still failing: {error}"
        with db:
            db.execute("UPDATE acceptances SET done_at = ?, result = ? WHERE incident_id = ?", (store.now(), result, a["incident_id"]))
            if result == "loaded":
                db.execute("UPDATE breakers SET closed_at = ? WHERE id = ?", (store.now(), a["breaker_id"]))
            else:
                db.execute("DELETE FROM drift_resets WHERE incident_id = ?", (a["incident_id"],))
        if result == "loaded":  # downstream pipelines run again from the next cycle
            incidents.transition(db, a["incident_id"], "RESOLVED", {"note": f"data accepted as the new normal by {a['decided_by']}"})
    return [a["incident_id"] for a in pending]


def _gate(pipelines_dir, db) -> list[int] | None:
    """Returns the incidents gated, or None if the pipeline files can't be loaded right now."""
    tested = db.execute(
        """SELECT i.*, f.id AS fix_id, f.patch_json, f.source FROM incidents i JOIN fixes f ON f.incident_id = i.id AND f.submitted
           WHERE i.state = 'TESTED' AND f.id NOT IN (SELECT fix_id FROM approvals)""").fetchall()
    if not tested:
        return []
    if (pipelines := _load(pipelines_dir, db)) is None:
        return None
    for inc in tested:
        root = json.loads(inc["patch_json"])["pipeline"]
        if root not in pipelines:
            incidents.transition(db, inc["id"], "ESCALATED", {"reason": f"pipeline {root} no longer exists"})
            continue
        reasons = approval_reasons(root, json.loads(inc["patch_json"])["transform"], inc["confidence"], inc["source"], pipelines)
        auto = (None, None) if reasons else ("approved", "policy")
        db.execute("INSERT INTO approvals (fix_id, base_version, reasons_json, decision, decided_by, requested_at, decided_at) VALUES (?, ?, ?, ?, ?, ?, ?)",
                   (inc["fix_id"], pipelines[root]["_version"], json.dumps(reasons), *auto, store.now(), None if reasons else store.now()))
        if reasons:
            incidents.transition(db, inc["id"], "AWAITING_APPROVAL", {"reasons": reasons})  # commits the insert with it
        db.commit()
    return [inc["id"] for inc in tested]


def _definitions(pipelines_dir) -> dict:
    """Pipelines from a folder of YAML files, or from a dbt project."""
    return dbt.load(Path(pipelines_dir)) if (Path(pipelines_dir) / "dbt_project.yml").exists() else registry.load(pipelines_dir)


def _load(pipelines_dir, db, by: str = "registry") -> dict | None:
    """The current pipelines, or None while a file is broken. The worker reports the error every cycle."""
    try:
        pipelines = _definitions(pipelines_dir)
    except (ValueError, OSError, RuntimeError):  # RuntimeError: dbt couldn't compile the project
        return None
    registry.sync_versions(db, pipelines, by)
    return pipelines


def _deploy(pipelines, pipelines_dir, con, db, landing_dir, a) -> bool:
    """Deploy an approved fix and recover everything it unblocks. False if it has to wait for an upstream incident."""
    incident_id, root, failed_at = a["incident_id"], a["patched"], a["failed"]
    path = pipelines[root]["_path"]
    others = runner.open_breakers(db).keys() & pipelines.keys() - {root, failed_at}  # failed_at: this incident's own breaker
    blocked = others | {pid for other in others for pid in lineage.downstream(pipelines, other)}
    if root in blocked:
        return False
    failed = db.execute("SELECT batch_path FROM runs WHERE pipeline = ? AND status = 'failed' ORDER BY id DESC LIMIT 1", (root,)).fetchone()
    batch = failed and failed["batch_path"]
    if problem := _stale(pipelines, con, db, a, batch):
        incidents.transition(db, incident_id, "ESCALATED", {"reason": problem})
        return True

    by = f"fix {a['fix_id']}, approved by {a['decided_by']}"
    incidents.transition(db, incident_id, "DEPLOYED", {"fix_id": a["fix_id"], "replaces_version": a["base_version"], "approved_by": a["decided_by"]})
    is_dbt = bool(pipelines[root].get("_dbt"))
    try:
        transform = json.loads(a["patch_json"])["transform"]
        if is_dbt:
            _write(path, dbt.model_sql(transform, pipelines))
        else:
            _write(path, registry.dump({**yaml.safe_load(pipelines[root]["_yaml"]), "transform": transform}))
        pipelines = _load(pipelines_dir, db, by)
        # pipelines held back by another open incident stay paused; that incident's recovery runs them
        chain = [pid for pid in [root, *lineage.downstream(pipelines, root)] if pid not in blocked]
        last_run = db.execute("SELECT max(id) FROM runs").fetchone()[0]
        detail = {"version": pipelines[root]["_version"], "pipelines": chain, "after_run": last_run}
        if failed_at != root:  # a dbt raw table still sends the new shape; the fix handles it, so that shape is its normal now
            detail["contract_before"] = dbt.accept_shape(pipelines, con, db, failed_at, incident_id, last_run)
            chain = [failed_at, *chain]
        incidents.transition(db, incident_id, "RECOVERING", detail)
        if not is_dbt:  # dbt commits its own tables, and DuckDB only reads them: an open transaction would just hold a lock
            con.begin()  # all tables change together or not at all
        run = dbt.run_one(pipelines[root]["_project"], con, db) if is_dbt else None
        for pid in chain:
            _, status, error, _ = run(pipelines[pid]) if run else runner.run_pipeline(pipelines[pid], con, db, landing_dir, replay=batch if pid == root else None)
            if status != "success":
                raise RuntimeError(f"{pid} failed after the deploy: {error}")
        if not is_dbt:
            con.commit()
    except Exception as e:
        try:
            con.rollback()
        except duckdb.TransactionException:
            pass  # failed before the transaction started, or a dbt deploy, which has none
        _roll_back(path, db, incident_id, str(e))
        return True
    incidents.transition(db, incident_id, "VALIDATED", {"pipelines": len(chain)})
    with db:
        db.execute("UPDATE breakers SET closed_at = ? WHERE id = ?", (store.now(), a["breaker_id"]))
    incidents.transition(db, incident_id, "RESOLVED", {"note": f"fix deployed, {len(chain)} pipelines recovered and validated"})
    return True


def _stale(pipelines, con, db, a, batch) -> str | None:
    """The pipeline or its source may have changed while the fix waited for approval, so check again right before deploying."""
    root = a["patched"]
    if pipelines[root]["_version"] != a["base_version"]:
        return f"{root} was edited after this fix was tested (version {a['base_version']} is now {pipelines[root]['_version']})"
    try:
        patched = patches.validate(json.loads(a["patch_json"]), root, pipelines)
        report = (dbt.sandbox_run(patched["_project"], pipelines, con, db, root, dbt.model_sql(patched["transform"], pipelines))
                  if patched.get("_dbt") else sandbox.run(patched, pipelines, con, db, batch))
    except patches.PatchError as e:
        return f"the fix is no longer valid: {e}"
    if report["passed"]:
        return None
    reasons = [report["error"]] if report["error"] else [f"{p['id']}: {'; '.join(p['failures'])}" for p in report["pipelines"] if not p["passed"]]
    return f"the fix no longer passes on the latest data: {' | '.join(reasons)}"


def _write(path: Path, text: str) -> None:
    tmp = path.with_suffix(".tmp")
    tmp.write_text(text)
    os.replace(tmp, path)  # atomic: a crash never leaves half a definition


def _roll_back(path: Path, db, incident_id: int, reason: str) -> None:
    """Put the previous pipeline version back and hand over to a human. The warehouse transaction is already undone."""
    a = db.execute("""SELECT a.base_version, v.pipeline AS root_pipeline, v.yaml FROM approvals a
                      JOIN fixes f ON f.id = a.fix_id JOIN incidents i ON i.id = f.incident_id
                      JOIN pipeline_versions v ON v.pipeline = json_extract(f.patch_json, '$.pipeline') AND v.version = a.base_version
                      WHERE i.id = ? ORDER BY a.fix_id DESC LIMIT 1""", (incident_id,)).fetchone()
    _write(path, a["yaml"])
    recovering = db.execute("SELECT detail_json FROM incident_events WHERE incident_id = ? AND to_state = 'RECOVERING'", (incident_id,)).fetchone()
    with db:
        db.execute("UPDATE pipeline_versions SET active = (version = ?) WHERE pipeline = ?", (a["base_version"], a["root_pipeline"]))
        db.execute("DELETE FROM drift_resets WHERE incident_id = ?", (incident_id,))
        if recovering and (before := json.loads(recovering[0]).get("contract_before")):
            _write(Path(before["path"]), before["text"])
        if recovering:  # their tables were undone, so these runs must not count as good history
            db.execute("UPDATE runs SET status = 'rolled_back' WHERE id > ? AND status = 'success'", (json.loads(recovering[0])["after_run"],))
    incidents.transition(db, incident_id, "ROLLED_BACK", {"reason": reason, "restored_version": a["base_version"]})
    incidents.transition(db, incident_id, "ESCALATED", {"reason": f"rolled back: {reason}"})


def recover_interrupted(pipelines_dir, db) -> None:
    """Call once at startup, before any pipeline runs: clean up incidents a crash or restart left half-way."""
    why = "the platform stopped in the middle of this step"
    for inc in db.execute("SELECT id, state, root_pipeline FROM incidents WHERE state IN ('REMEDIATING', 'DEPLOYED', 'RECOVERING', 'ROLLED_BACK')").fetchall():
        if inc["state"] in ("DEPLOYED", "RECOVERING"):
            patched = db.execute("""SELECT json_extract(f.patch_json, '$.pipeline') FROM approvals a JOIN fixes f ON f.id = a.fix_id
                                    WHERE f.incident_id = ? ORDER BY a.fix_id DESC LIMIT 1""", (inc["id"],)).fetchone()[0]
            _roll_back(_definitions(pipelines_dir)[patched]["_path"], db, inc["id"], why)
        else:
            incidents.transition(db, inc["id"], "ESCALATED", {"reason": why})
