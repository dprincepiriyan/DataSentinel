"""Runs pipelines: extract -> transform -> check -> load (or quarantine), in dependency order, behind circuit breakers."""
import json
from pathlib import Path

from . import connectors, detector, lineage, registry, store


def run_pipeline(p: dict, con, db, landing_dir: Path, replay: str | None = None) -> tuple[int, str, str | None, list[str] | None]:
    """Returns (run_id, status, error, affected columns or None for the whole table).

    replay: an already landed batch to process instead of extracting a new one.
    """
    run_id = db.execute(
        "INSERT INTO runs (pipeline, version, status, started_at) VALUES (?, ?, 'running', ?)",
        (p["id"], p["_version"], store.now()),
    ).lastrowid
    db.commit()
    batch = rows = error = affected = None
    try:
        con.execute("SET TimeZone = 'UTC'")  # date conversions must not depend on where the platform runs
        con.execute("DROP VIEW IF EXISTS source")  # never let a pipeline read the previous pipeline's batch
        if p["source"]["type"] != "warehouse":
            batch = replay or connectors.extract(p["source"], landing_dir / p["id"] / str(run_id))
            con.execute(f"CREATE TEMP VIEW source AS SELECT * FROM {connectors.sql_str(batch)}")
        con.execute(f"CREATE OR REPLACE TEMP TABLE _output AS {p['transform']}")
        observed, results = detector.check(con, db, p, "_output")
        failed, affected = record_checks(db, run_id, p["id"], observed, results)
        rows = con.execute("SELECT count(*) FROM _output").fetchone()[0]
        if failed:
            # bad output never reaches the target; keep it where people (and later the agent) can inspect it
            con.execute("CREATE SCHEMA IF NOT EXISTS quarantine")
            con.execute(f"CREATE OR REPLACE TABLE quarantine.{p['id']} AS SELECT * FROM _output")
            status, error = "failed", "quarantined: " + failed
        else:
            con.execute(f"CREATE SCHEMA IF NOT EXISTS {p['target'].split('.')[0]}")
            # shortcut: full refresh of the target every run, switch to incremental merges if batches get large
            con.execute(f"CREATE OR REPLACE TABLE {p['target']} AS SELECT * FROM _output")
            status = "success"
    except Exception as e:
        status, error = "failed", f"{type(e).__name__}: {e}"
    db.execute(
        "UPDATE runs SET status = ?, rows = ?, batch_path = ?, ended_at = ?, error = ? WHERE id = ?",
        (status, rows, batch and str(batch), store.now(), error, run_id),
    )
    db.commit()
    return run_id, status, error, affected


def record_checks(db, run_id: int, pid: str, observed: dict, results: list[dict]) -> tuple[str | None, list[str] | None]:
    """Store a run's schema and check results. Returns (what failed, as one line, or None; affected columns or None)."""
    db.execute("INSERT INTO schema_snapshots (run_id, pipeline, schema_json) VALUES (?, ?, ?)", (run_id, pid, json.dumps(observed)))
    db.executemany("INSERT INTO check_results (run_id, check_name, passed, observed, expected) VALUES (?, ?, ?, ?, ?)",
                   [(run_id, r["check"], r["passed"], r["observed"], r["expected"]) for r in results])
    failed = [r for r in results if not r["passed"]]
    return (" | ".join(map(detector.describe, failed)), detector.affected_columns(failed)) if failed else (None, None)


def open_breakers(db) -> dict[str, int]:
    """{root pipeline: breaker id} for every open circuit breaker."""
    return {r["root_pipeline"]: r["id"] for r in db.execute("SELECT id, root_pipeline FROM breakers WHERE closed_at IS NULL")}


def blocked(pipelines: dict, db, own: set[str]) -> set[str]:
    """Pipelines held back by open breakers other than own: that incident's recovery runs them."""
    others = open_breakers(db).keys() & pipelines.keys() - own
    return others | {pid for other in others for pid in lineage.downstream(pipelines, other)}


def run_cycle(pipelines: dict, con, db, landing_dir: Path | None, run=None) -> dict[str, str]:
    """Run every pipeline once.

    When a pipeline fails it opens a circuit breaker: an impact report is saved and everything downstream is
    paused (not run, so bad or stale data can't spread) until the root pipeline succeeds again.
    run(p) -> (run_id, status, error, affected columns) runs one pipeline; the default is run_pipeline (dbt.py has another).
    """
    run = run or (lambda p: run_pipeline(p, con, db, landing_dir))
    breakers = {root: bid for root, bid in open_breakers(db).items() if root in pipelines}
    paused_by = _paused(pipelines, breakers)
    results = {}
    for pid in registry.order(pipelines):
        p = pipelines[pid]
        if pid in paused_by:
            db.execute(
                "INSERT INTO runs (pipeline, version, status, started_at, ended_at, error) VALUES (?, ?, 'paused', ?, ?, ?)",
                (pid, p["_version"], store.now(), store.now(), f"circuit breaker open: upstream {paused_by[pid]} failed"),
            )
            db.commit()
            results[pid] = "paused"
            continue
        run_id, results[pid], error, affected = run(p)
        if landing_dir:
            _delete_old_batches(db, pid, landing_dir)
        if results[pid] == "failed" and pid not in breakers:
            report = lineage.impact(pipelines, con, pid, affected)
            with db:
                breakers[pid] = db.execute(
                    "INSERT INTO breakers (root_pipeline, run_id, reason, impact_json, opened_at) VALUES (?, ?, ?, ?, ?)",
                    (pid, run_id, error, json.dumps(report), store.now()),
                ).lastrowid
            paused_by = _paused(pipelines, breakers)
        elif results[pid] == "success" and pid in breakers:
            with db:
                db.execute("UPDATE breakers SET closed_at = ? WHERE id = ?", (store.now(), breakers.pop(pid)))
            paused_by = _paused(pipelines, breakers)  # its downstream can run later in this same cycle
    return results


def _delete_old_batches(db, pid: str, landing_dir: Path) -> None:
    """Keep the newest good and newest failed batch, and any accepted batch not loaded yet: all that is ever read again.

    Not called during a deploy: if that rolls back, the previous good batch is still needed.
    """
    keep = {Path(row[0]).name for status in ("success", "failed") for row in db.execute(
        "SELECT batch_path FROM runs WHERE pipeline = ? AND status = ? AND batch_path IS NOT NULL ORDER BY id DESC LIMIT 1", (pid, status))}
    keep |= {Path(row[0]).name for row in db.execute(  # data a person accepted, until the worker has loaded it
        """SELECT r.batch_path FROM acceptances a JOIN runs r ON r.id = a.run_id
           WHERE a.pipeline = ? AND a.done_at IS NULL AND r.batch_path IS NOT NULL""", (pid,))}
    for file in (landing_dir / pid).glob("*"):
        if file.name not in keep:
            file.unlink(missing_ok=True)


def _paused(pipelines: dict, breakers: dict) -> dict[str, str]:
    """{paused pipeline: the root whose breaker pauses it}."""
    return {pid: root for root in breakers for pid in lineage.downstream(pipelines, root)}
