"""python -m datasentinel [--pipelines DIR] [--once] [--interval SECONDS] [--fixer hybrid|agent|rules]

DIR is a folder of pipeline YAML files, or a dbt project (then also --postgres "host=... dbname=... user=..." or --bigquery PROJECT)."""
import argparse
import json
import sys
import time
from collections import Counter
from pathlib import Path

import duckdb

from . import agent, dbt, deploy, incidents, llm, registry, rules_fixer, runner, store, tools


def reload(pipelines_dir, last_good: dict | None) -> dict:
    """The current pipelines. While a file is broken, keep running the last good set: one typo must not stop the others."""
    try:
        return deploy.definitions(pipelines_dir)
    except (ValueError, OSError, RuntimeError) as e:  # RuntimeError: dbt couldn't compile the project
        if last_good is None:
            raise
        print(f"  pipeline files not reloaded, still using the last good ones: {e}", flush=True)
        return last_good


def main() -> int:
    parser = argparse.ArgumentParser(prog="datasentinel")
    parser.add_argument("--pipelines", default="pipelines")
    parser.add_argument("--data", default="data")
    parser.add_argument("--interval", type=int, default=60, help="seconds between cycles")
    parser.add_argument("--once", action="store_true", help="run one cycle and exit (non-zero if anything failed)")
    parser.add_argument("--postgres", metavar="DSN", help="the warehouse of a dbt project, read-only")
    parser.add_argument("--bigquery", metavar="PROJECT", help="or a BigQuery project as that warehouse (signs in with your gcloud login)")
    parser.add_argument("--fixer", choices=["hybrid", "agent", "rules"], default="hybrid",
                        help="who remediates incidents; hybrid: the rules first, the agent for whatever they can't fix")
    args = parser.parse_args()
    if args.fixer != "rules" and not llm.available():
        print(f"model {llm.MODEL} is not available at {llm.BASE_URL}; using the rules fixer", flush=True)
        args.fixer = "rules"
    fixer = {"hybrid": agent.fix_after_rules, "agent": agent.fix, "rules": rules_fixer.fix}[args.fixer]

    data = Path(args.data)
    data.mkdir(exist_ok=True)
    db = store.connect(data / "state.db")
    project = Path(args.pipelines) if (Path(args.pipelines) / "dbt_project.yml").exists() else None
    if project and not (args.postgres or args.bigquery):
        parser.error("a dbt project needs its warehouse: --postgres with a connection string, or --bigquery with a project")
    if not project:
        con = duckdb.connect(str(data / "warehouse.duckdb"))
    else:
        con = dbt.connect_bigquery(args.bigquery, "warehouse") if args.bigquery else dbt.connect(args.postgres, "warehouse")
    run = dbt.run_one(project, con, db) if project else None
    deploy.recover_interrupted(args.pipelines, db)
    # shortcut: every pipeline runs each cycle, add per-pipeline schedules if sources need different cadences
    pipelines = None
    while True:
        pipelines = reload(args.pipelines, pipelines)  # so edits and deploys are picked up
        registry.sync_versions(db, pipelines)
        results = runner.run_cycle(pipelines, con, db, None if project else data / "landing", run=run)
        counts = Counter(results.values())
        print(f"{store.now()} cycle: " + ", ".join(f"{n} {s}" for s, n in sorted(counts.items())), flush=True)
        for pid, status in results.items():
            if status == "failed":
                error = db.execute("SELECT error FROM runs WHERE pipeline = ? ORDER BY id DESC LIMIT 1", (pid,)).fetchone()[0]
                print(f"  failed: {pid}: {error}", flush=True)
        for row in db.execute("SELECT root_pipeline, impact_json FROM breakers WHERE closed_at IS NULL ORDER BY id"):
            report = json.loads(row["impact_json"])
            high = [p["id"] for p in report["pipelines"] if p["criticality"] == "high"]
            print(f"  breaker open on {row['root_pipeline']}: {len(report['pipelines'])} pipelines paused"
                  f" ({len(high)} high criticality: {', '.join(high) or '-'}); {len(report['columns_at_risk'])} columns at risk;"
                  f" owners: {', '.join(report['owners'])}", flush=True)
        incidents.sync(db)
        # the agent can take minutes: one incident at a time, so healthy pipelines and approvals get their turn in between
        handled = tools.remediate(db, con, pipelines, fixer, "agent" if args.fixer == "agent" else "rules", limit=-1 if args.once else 1)
        for incident_id in handled:
            inc = db.execute("SELECT * FROM incidents WHERE id = ?", (incident_id,)).fetchone()
            for step in db.execute("SELECT * FROM agent_steps WHERE incident_id = ? ORDER BY rowid", (incident_id,)):
                print(f"    [agent {step['step']}] {step['tool'] or '(no tool call)'} {(step['input_json'] or '')[:100]}"
                      f" -> {(step['output_json'] or '')[:140]}", flush=True)
            confidence = f", confidence {inc['confidence']}" if inc["confidence"] is not None else ""
            print(f"  incident #{inc['id']} {inc['root_pipeline']}: {inc['state']} ({inc['cause']}{confidence}): {inc['explanation']}", flush=True)
        next_cycle = time.monotonic() + (0 if handled else args.interval)  # more may be waiting
        while True:
            for incident_id in deploy.step(args.pipelines, con, db, data / "landing"):
                event = db.execute("SELECT * FROM incident_events WHERE incident_id = ? ORDER BY rowid DESC LIMIT 1", (incident_id,)).fetchone()
                print(f"  incident #{incident_id}: {event['to_state']} {event['detail_json']}", flush=True)
            if args.once or time.monotonic() >= next_cycle:
                break
            time.sleep(1)  # pick up approvals from the UI quickly
        if args.once:
            return 1 if counts["failed"] or counts["paused"] else 0


if __name__ == "__main__":
    sys.exit(main())
