"""Runs pipelines: extract -> transform -> check -> load (or quarantine), in dependency order."""
import json
from pathlib import Path

from . import connectors, detector, registry, store


def run_pipeline(p: dict, con, db, landing_dir: Path) -> str:
    run_id = db.execute(
        "INSERT INTO runs (pipeline, version, status, started_at) VALUES (?, ?, 'running', ?)",
        (p["id"], p["_version"], store.now()),
    ).lastrowid
    db.commit()
    batch = rows = error = None
    try:
        con.execute("DROP VIEW IF EXISTS source")  # never let a pipeline read the previous pipeline's batch
        if p["source"]["type"] != "warehouse":
            batch = connectors.extract(p["source"], landing_dir / p["id"] / str(run_id))
            con.execute(f"CREATE TEMP VIEW source AS SELECT * FROM {connectors.sql_str(batch)}")
        con.execute(f"CREATE OR REPLACE TEMP TABLE _output AS {p['transform']}")
        observed, results = detector.check(con, db, p, "_output")
        db.execute("INSERT INTO schema_snapshots (run_id, pipeline, schema_json) VALUES (?, ?, ?)",
                   (run_id, p["id"], json.dumps(observed)))
        db.executemany("INSERT INTO check_results (run_id, check_name, passed, observed, expected) VALUES (?, ?, ?, ?, ?)",
                       [(run_id, r["check"], r["passed"], r["observed"], r["expected"]) for r in results])
        rows = con.execute("SELECT count(*) FROM _output").fetchone()[0]
        if failed := [r for r in results if not r["passed"]]:
            # bad output never reaches the target; keep it where people (and later the agent) can inspect it
            con.execute("CREATE SCHEMA IF NOT EXISTS quarantine")
            con.execute(f"CREATE OR REPLACE TABLE quarantine.{p['id']} AS SELECT * FROM _output")
            status, error = "failed", "quarantined: " + " | ".join(map(detector.describe, failed))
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
    return status


def run_cycle(pipelines: dict, con, db, landing_dir: Path) -> dict[str, str]:
    """Run every pipeline once. A pipeline whose upstream failed or was skipped is skipped too."""
    results = {}
    for pid in registry.order(pipelines):
        p = pipelines[pid]
        blocked = [d for d in p["depends_on"] if results[d] != "success"]
        if blocked:
            db.execute(
                "INSERT INTO runs (pipeline, version, status, started_at, ended_at, error) VALUES (?, ?, 'skipped', ?, ?, ?)",
                (pid, p["_version"], store.now(), store.now(), f"upstream not ok: {', '.join(blocked)}"),
            )
            db.commit()
            results[pid] = "skipped"
        else:
            results[pid] = run_pipeline(p, con, db, landing_dir)
    return results
