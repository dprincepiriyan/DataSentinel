"""Runs pipelines: extract -> transform -> load, in dependency order."""
from pathlib import Path

from . import connectors, registry, store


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
        con.execute(f"CREATE SCHEMA IF NOT EXISTS {p['target'].split('.')[0]}")
        # shortcut: full refresh of the target every run, switch to incremental merges if batches get large
        con.execute(f"CREATE OR REPLACE TABLE {p['target']} AS {p['transform']}")  # atomic: old table survives a failure
        rows = con.execute(f"SELECT count(*) FROM {p['target']}").fetchone()[0]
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
