"""What a remediator (the rules fixer now, the LLM agent in Phase 5) can do about one incident.

Read tools never change anything. run_sandbox only touches copies. submit_fix and escalate are the only ways to
finish, and submit_fix only accepts a patch that already passed the sandbox. Nothing here can deploy.
"""
import json
from dataclasses import dataclass, field

import sqlglot
import yaml
from sqlglot import exp
from sqlglot.errors import SqlglotError

from . import dbt, detector, incidents, lineage, patches, sandbox, store
from .connectors import sql_str

CAUSES = ("schema_change", "source_outage", "bad_values", "volume_anomaly", "transform_error")
SAMPLE_LIMIT = 20


class ToolError(ValueError):
    """A bad tool call; the message is meant for the caller to read and correct."""


@dataclass
class Context:
    incident_id: int
    root: str
    pipelines: dict
    con: object             # warehouse DuckDB connection, only read through copies
    db: object              # platform state (SQLite)
    source: str = "rules"   # who is proposing patches: rules | agent
    failed: str = ""        # where the incident opened, if not the pipeline to fix (a dbt raw table, fixed in its model)
    _sample_ws: object = field(default=None, repr=False)

    def __post_init__(self):
        self.failed = self.failed or self.root


def _latest_run(ctx, pipeline, status=None):
    sql = "SELECT * FROM runs WHERE pipeline = ? AND status != 'paused'" + (" AND status = ?" if status else "") + " ORDER BY id DESC LIMIT 1"
    return ctx.db.execute(sql, (pipeline, status) if status else (pipeline,)).fetchone()


def _failed_checks(ctx, run_id):
    return [dict(r) for r in ctx.db.execute(
        "SELECT check_name AS \"check\", observed, expected FROM check_results WHERE run_id = ? AND NOT passed", (run_id,))]


def _pipeline(ctx, pipeline):
    if pipeline not in ctx.pipelines:
        raise ToolError(f"unknown pipeline {pipeline!r}")
    return ctx.pipelines[pipeline]


def get_incident(ctx) -> dict:
    """The incident, the root pipeline's latest failure and the impact report."""
    inc = ctx.db.execute("SELECT * FROM incidents WHERE id = ?", (ctx.incident_id,)).fetchone()
    breaker = ctx.db.execute("SELECT * FROM breakers WHERE id = ?", (inc["breaker_id"],)).fetchone()
    run = _latest_run(ctx, ctx.failed, "failed")
    good = _latest_run(ctx, ctx.failed, "success")
    changed = bool(good) and good["version"] != run["version"] and not ctx.pipelines[ctx.failed].get("_dbt")
    before = changed and yaml.safe_load(ctx.db.execute(
        "SELECT yaml FROM pipeline_versions WHERE pipeline = ? AND version = ?", (ctx.failed, good["version"])).fetchone()[0])
    return {
        "incident_id": inc["id"], "state": inc["state"], "root_pipeline": ctx.failed,
        **({"fix_in": ctx.root} if ctx.root != ctx.failed else {}),  # run_sandbox replaces this pipeline's transform
        "error": run["error"], "rows": run["rows"], "has_batch": bool(run["batch_path"]),
        "failed_checks": _failed_checks(ctx, run["id"]),
        "definition_changed_since_last_good_run": changed,
        **({"last_good_transform": before.get("transform", "SELECT * FROM source")} if before else {}),
        "impact": json.loads(breaker["impact_json"]),
    }


def get_pipeline(ctx, pipeline: str) -> dict:
    p = _pipeline(ctx, pipeline)
    return {k: p.get(k) for k in ("id", "source", "depends_on", "target", "contract", "transform", "owner", "criticality")}


def get_schema_diff(ctx, pipeline: str) -> dict:
    """Expected schema (contract, else last good run) vs what the latest run saw: the landed batch for a raw
    pipeline (what its transform reads as `source`), the output for a warehouse pipeline."""
    p = _pipeline(ctx, pipeline)
    run = _latest_run(ctx, pipeline)
    snap = run and ctx.db.execute("SELECT schema_json FROM schema_snapshots WHERE run_id = ?", (run["id"],)).fetchone()
    read_as, refs, table = {}, {}, None  # refs: how to read each raw column from table
    if run and run["batch_path"]:
        table = f"{sql_str(run['batch_path'])} AS source"
        batch = detector.fields(ctx.con, sql_str(run["batch_path"]))
        observed = {name: typ for name, (typ, _) in batch.items()}
        refs = {name: f"source.{ref}" for name, (_, ref) in batch.items()}
        read_as = {"read_as": refs}  # the SQL for each field
    elif snap:
        observed = json.loads(snap[0])
        if p.get("_dbt") == "seed":
            table = p["target"]
            refs = {name: ref for name, (_, ref) in detector.fields(ctx.con, table).items()}  # a nested a.b is read as "a"."b"
            read_as = {"read_as": refs}
    else:
        return {"error": f"no schema recorded for {pipeline}'s latest run (it failed before producing output)"}
    columns = p.get("contract", {}).get("columns")
    if columns:
        expected = {c: spec["type"] for c, spec in columns.items()}
    else:
        good = ctx.db.execute(
            """SELECT s.schema_json FROM schema_snapshots s JOIN runs r ON r.id = s.run_id
               WHERE r.pipeline = ? AND r.status = 'success' ORDER BY r.id DESC LIMIT 1""", (pipeline,)).fetchone()
        expected = json.loads(good[0]) if good else observed
    diff = detector.diff_schema(expected, observed)
    # models see that a number is a date but don't know the function for it, so hand them the SQL
    convert = {c: sql for c, (was, now) in diff["type_changed"].items() if c in refs and was in ("TIMESTAMP", "DATE") and now in ("INTEGER", "BIGINT")
               and (sql := detector.epoch_sql(ctx.con, table, refs[c], was, postgres=p.get("_dialect") == "postgres"))}
    # the important part first: long results are cut at the end
    return {"diff": diff, **({"convert": convert} if convert else {}), "expected": expected, "observed": observed, **read_as}


def sensitive(ctx) -> set[str]:
    """Columns marked sensitive in the contracts of the root and everything it reads: the model only sees their shape.

    shortcut: matched by name, so a sensitive column renamed further down is not covered; follow column lineage if that matters.
    """
    return {c for pid in [ctx.root, *lineage.upstream(ctx.pipelines, ctx.root)]
            for c, spec in ctx.pipelines[pid].get("contract", {}).get("columns", {}).items() if spec.get("sensitive")}


def get_profiles(ctx) -> dict:
    """Column profiles of the root's last good and failed data, and of the tables a warehouse pipeline reads."""
    tables = _sample_tables(ctx)
    inputs = [ctx.pipelines[d]["target"] for d in ctx.pipelines[ctx.root]["depends_on"]]
    return {name: detector.shape_profile(detector.profile(ctx.con, tables[name]), sensitive(ctx))
            for name in ["last_good", "quarantined", *inputs] if name in tables}


def query_sample(ctx, sql: str) -> dict:
    """Read-only SQL over copies: `quarantined` and `last_good` (the root's latest failed and last good batch, or
    output for a warehouse pipeline) and every upstream table under its warehouse name. At most SAMPLE_LIMIT rows come back."""
    try:
        statements = [s for s in sqlglot.parse(sql, read="duckdb") if s is not None]
    except SqlglotError as e:  # ParseError, and TokenError for things like an unclosed quote
        raise ToolError(f"SQL does not parse: {e}") from None
    if len(statements) != 1 or not isinstance(statements[0], exp.Query):
        raise ToolError("only a single SELECT query is allowed")
    if ctx._sample_ws is None:
        hidden = sensitive(ctx)
        ctx._sample_ws = sandbox.workspace(ctx.con, {name: _shaped(ctx.con, t, hidden) for name, t in _sample_tables(ctx).items()})
    try:
        with sandbox.time_limit(ctx._sample_ws):
            # a trailing ; would end the wrapped query early
            cur = ctx._sample_ws.execute(f"SELECT * FROM ({sql.strip().rstrip(';')}) LIMIT {SAMPLE_LIMIT}")
            return {"columns": [d[0] for d in cur.description], "rows": [list(map(_plain, r)) for r in cur.fetchall()]}
    except Exception as e:
        raise ToolError(f"{type(e).__name__}: {e}") from None


def _shaped(con, relation: str, columns: set[str]) -> str:
    """The relation with these columns shaped (they become text)."""
    present = [c for c in detector.schema(con, relation) if c in columns]  # nested fields are flattened as a.b: top-level only
    return f"(SELECT * REPLACE ({', '.join(f'{detector.shape_sql(detector.ident(c))} AS {detector.ident(c)}' for c in present)}) FROM {relation})" if present else relation


def _plain(value):
    return value if isinstance(value, (int, float, str, bool, type(None))) else str(value)


def _sample_tables(ctx) -> dict[str, str]:
    p = ctx.pipelines[ctx.root]
    existing = sandbox.existing_tables(ctx.con)
    tables = {t: t for pid in lineage.upstream(ctx.pipelines, ctx.root) if (t := ctx.pipelines[pid]["target"]) in existing}
    if p.get("_dbt"):
        pass  # dbt keeps no batches, and a staging view always shows live data: there is no last good copy to offer
    elif p["source"]["type"] != "warehouse":
        for name, status in (("quarantined", "failed"), ("last_good", "success")):
            run = _latest_run(ctx, ctx.root, status)
            if run and run["batch_path"]:
                tables[name] = sql_str(run["batch_path"])
        if "quarantined" in tables:
            tables["source"] = tables["quarantined"]  # the name the transform uses, so its SQL can be tried as is
    else:
        tables |= {name: t for name, t in (("quarantined", f"quarantine.{ctx.root}"), ("last_good", p["target"])) if t in existing}
    return tables


def try_patch(patch: dict, root: str, failed: str, pipelines: dict, con, db) -> dict:
    """Validate a patch, then test all its changes together with everything downstream, on copies of the latest failed data."""
    is_dbt = pipelines[root].get("_dbt")
    try:
        patched = patches.validate(patch, root, pipelines, failed)
        changed = patches.changes(patch)
        files = {pid: dbt.model_sql(sql, pipelines, pid) for pid, sql in changed.items()} if is_dbt else {}
    except patches.PatchError as e:
        return {"passed": False, "error": f"invalid patch: {e}", "pipelines": []}
    if is_dbt:  # the same validated SQL, written back as dbt models and tested by dbt itself
        report = {**dbt.sandbox_run(pipelines[root]["_project"], patched, con, db, failed, files), "model_files": files}
    else:
        run = db.execute("SELECT batch_path FROM runs WHERE pipeline = ? AND status = 'failed' ORDER BY id DESC LIMIT 1", (root,)).fetchone()
        report = sandbox.run(list(changed), patched, con, db, run and run["batch_path"])
    versions = dict(map(tuple, db.execute("SELECT pipeline, version FROM pipeline_versions WHERE active")))
    return {**report, "versions": {pid: versions[pid] for pid in changed}}  # what it was tested on, and the rollback point


def run_sandbox(ctx, patch: dict) -> dict:
    """Test a patch (see try_patch). Every attempt is recorded."""
    report = try_patch(patch, ctx.root, ctx.failed, ctx.pipelines, ctx.con, ctx.db)
    attempt = ctx.db.execute("SELECT count(*) FROM fixes WHERE incident_id = ?", (ctx.incident_id,)).fetchone()[0] + 1
    with ctx.db:
        ctx.db.execute(
            "INSERT INTO fixes (incident_id, attempt, patch_json, source, sandbox_json, passed, created_at) VALUES (?, ?, ?, ?, ?, ?, ?)",
            (ctx.incident_id, attempt, json.dumps(patch, sort_keys=True), ctx.source, json.dumps(report), report["passed"], store.now()))
    return {"attempt": attempt, **report}


def _require_remediating(ctx):
    if (current := incidents.state(ctx.db, ctx.incident_id)) != "REMEDIATING":
        raise ToolError(f"incident {ctx.incident_id} is {current}, not being remediated")


def submit_fix(ctx, patch: dict, cause: str, confidence: float, explanation: str) -> dict:
    """Finish with a fix. Only accepted for a patch that passed run_sandbox for this incident."""
    _require_remediating(ctx)
    if cause not in CAUSES:
        raise ToolError(f"cause must be one of {CAUSES}")
    if not 0 <= float(confidence) <= 1:
        raise ToolError("confidence must be between 0 and 1")
    fix = ctx.db.execute(
        "SELECT id FROM fixes WHERE incident_id = ? AND patch_json = ? AND passed ORDER BY id DESC LIMIT 1",
        (ctx.incident_id, json.dumps(patch, sort_keys=True))).fetchone()
    if not fix:
        raise ToolError("this exact patch has not passed run_sandbox; run it there first")
    with ctx.db:
        ctx.db.execute("UPDATE fixes SET submitted = 1 WHERE id = ?", (fix["id"],))
        ctx.db.execute("UPDATE incidents SET cause = ?, confidence = ?, explanation = ? WHERE id = ?",
                       (cause, float(confidence), explanation, ctx.incident_id))
    incidents.transition(ctx.db, ctx.incident_id, "TESTED", {"fix_id": fix["id"], "cause": cause, "confidence": float(confidence)})
    return {"accepted": True, "fix_id": fix["id"], "next": "waiting for approval and deployment"}


def escalate(ctx, reason: str, cause: str | None = None) -> dict:
    """Finish by handing the incident to a human, with what was found."""
    _require_remediating(ctx)
    if cause is not None and cause not in CAUSES:
        raise ToolError(f"cause must be one of {CAUSES}")
    with ctx.db:
        ctx.db.execute("UPDATE incidents SET cause = ?, explanation = ? WHERE id = ?", (cause, reason, ctx.incident_id))
    incidents.transition(ctx.db, ctx.incident_id, "ESCALATED", {"reason": reason, "cause": cause})
    return {"escalated": True}


def remediate(db, con, pipelines: dict, fixer, source: str, limit: int = -1) -> list[int]:
    """Hand incidents waiting in IMPACT_ASSESSED to fixer(ctx), at most limit (-1: all). Returns the incident ids handled.

    The fixer must finish with submit_fix or escalate; anything else (including a crash) escalates.
    """
    handled = []
    waiting = db.execute("SELECT id, root_pipeline FROM incidents WHERE state = 'IMPACT_ASSESSED' ORDER BY id").fetchall()
    waiting = [inc for inc in waiting if inc["root_pipeline"] in pipelines]
    for inc in waiting if limit < 0 else waiting[:limit]:
        incidents.transition(db, inc["id"], "REMEDIATING", {"by": source})
        failed = inc["root_pipeline"]
        models = [pid for pid, p in pipelines.items() if failed in p["depends_on"]]
        # a broken dbt raw table is fixed in the models that read it, the way dbt teams clean raw data
        root = models[0] if pipelines[failed].get("_dbt") == "seed" and models else failed
        ctx = Context(inc["id"], root, pipelines, con, db, source, failed)
        problem = f"{source} fixer stopped without submitting a fix or escalating"
        try:
            fixer(ctx)
        except Exception as e:  # a broken fixer must not leave the incident stuck or crash the platform
            problem = f"{source} fixer crashed: {type(e).__name__}: {e}"
        finally:
            if ctx._sample_ws is not None:
                ctx._sample_ws.close()
        if incidents.state(db, inc["id"]) == "REMEDIATING":
            escalate(ctx, problem)
        handled.append(inc["id"])
    return handled
