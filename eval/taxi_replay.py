"""Replay real NYC taxi months through customer A's pipelines and score what DataSentinel does each month.

    python -m eval.taxi_replay --fixer rules
    python -m eval.taxi_replay --fixer agent --out eval/results/taxi-qwen3-14b.json

Each month: the month's file is dropped where the pipelines read it, one cycle runs, the fixer handles any incident,
fixes are approved and deployed. The month is then scored against eval/taxi_labels.py, written from the data before
any run. Afterwards the correct response (eval/taxi_labels.py again) is applied, so every month starts from a correct
setup and one mistake can't spoil the months after it.
"""
import argparse
import json
import shutil
import sys
import tempfile
import time
from collections import Counter
from pathlib import Path

import duckdb

from datasentinel import deploy, detector, incidents, lineage, llm, registry, rules_fixer, runner, store, tools
from demo import nyc_taxi
from eval import taxi_labels
from eval.run_eval import FIXERS, _same, _tables

SAMPLES = Path("data/nyc_taxi/samples")


def _cycle(d: Path, db, con) -> tuple[dict, dict]:
    pipelines = registry.load(d / "pipelines")
    registry.sync_versions(db, pipelines)
    return pipelines, runner.run_cycle(pipelines, con, db, d / "landing")


def _apply(d: Path, changes: dict) -> None:
    """Write the correct definitions for this month: {pipeline id: {field: new value}}."""
    for pid, fields in changes.items():
        path = d / "pipelines" / f"{pid}.yaml"
        p = {k: v for k, v in registry.load(d / "pipelines")[pid].items() if not k.startswith("_")}
        path.write_text(registry.dump({**p, **fields}))


def run(fixer, source: str, months: list[str], log=print) -> list[dict]:
    results = []
    with tempfile.TemporaryDirectory() as tmp:
        d = Path(tmp)
        drop = d / "drop" / "yellow_trips.parquet"
        drop.parent.mkdir()
        nyc_taxi.onboard(d / "pipelines", drop)
        db, con = store.connect(d / "state.db"), duckdb.connect(str(d / "warehouse.duckdb"))
        try:
            for month in months:
                label = taxi_labels.LABELS.get(month, {"kind": "quiet"})
                shutil.copyfile(SAMPLES / f"yellow_{month}.parquet", drop)
                seen = db.execute("SELECT coalesce(max(id), 0) FROM incidents").fetchone()[0]
                pipelines, cycle = _cycle(d, db, con)
                incidents.sync(db)
                started = time.time()
                tools.remediate(db, con, pipelines, fixer, source)
                deploy.step(d / "pipelines", con, db, d / "landing")
                db.execute("UPDATE approvals SET decision = 'approved', decided_by = 'replay' WHERE decision IS NULL")
                db.commit()
                deploy.step(d / "pipelines", con, db, d / "landing")
                new = [dict(r) for r in db.execute("SELECT * FROM incidents WHERE id > ? ORDER BY id", (seen,))]
                outcome = _score(label, new, d, db, con, pipelines)
                log(f"{month}: {label['kind']:8} -> {outcome}" + "".join(f"\n    #{i['id']} {i['root_pipeline']}: {incidents.state(db, i['id'])}, {i['cause']}: {(i['explanation'] or '')[:150]}" for i in new))
                results.append({"month": month, "expected": label["kind"], "outcome": outcome, "cycle": cycle, "seconds": round(time.time() - started, 1),
                                "incidents": [{**i, "final_state": incidents.state(db, i["id"]),
                                               "fixes": [dict(r) for r in db.execute("SELECT attempt, patch_json, sandbox_json, passed, submitted FROM fixes WHERE incident_id = ?", (i["id"],))],
                                               "steps": [dict(r) for r in db.execute("SELECT * FROM agent_steps WHERE incident_id = ? ORDER BY rowid", (i["id"],))]}
                                              for i in new]})
                _respond(label, d, db, con)
        finally:
            con.close()
            db.close()
    return results


def _score(label: dict, new: list[dict], d: Path, db, con, pipelines: dict) -> str:
    kind, roots = label["kind"], {i["root_pipeline"] for i in new}
    if kind == "quiet":
        return "quiet" if not new else "false alarm"
    if label["root"] not in roots:
        return "missed" if not new else "wrong pipeline"
    inc = next(i for i in new if i["root_pipeline"] == label["root"])
    state = incidents.state(db, inc["id"])
    if kind in ("escalate", "anomaly"):
        return "correctly escalated" if state == "ESCALATED" else f"false fix ({state.lower()})"
    if state != "RESOLVED":  # kind == "fix"
        return "missed fix"
    chain = [pipelines[pid]["target"] for pid in [label["root"], *lineage.downstream(pipelines, label["root"])]]
    produced = _tables(con, chain)
    _apply(d, label["golden"])  # what the correct fix produces from the same file
    _cycle(d, db, con)
    return "fixed" if _same(_tables(con, chain, produced), produced) else "false fix"


def _respond(label: dict, d: Path, db, con) -> None:
    """Do what a competent engineer would have done this month, then make sure everything runs again.

    Wherever only drift checks failed, the data is right (the labels say what the source really sent), so they accept
    it: the planned response to a real anomaly, and how a person dismisses a false alarm.
    """
    if label["kind"] in ("fix", "escalate"):
        _apply(d, label["golden"])
    for _ in range(4):  # each round can unblock the next pipeline down the chain
        for i in db.execute("""SELECT i.id, i.root_pipeline, b.run_id FROM incidents i JOIN breakers b ON b.id = i.breaker_id
                               WHERE i.state = 'ESCALATED' AND i.id NOT IN (SELECT incident_id FROM acceptances)""").fetchall():
            if detector.only_drift([r[0] for r in db.execute("SELECT check_name FROM check_results WHERE run_id = ? AND NOT passed", (i["run_id"],))]):
                db.execute("INSERT INTO acceptances (incident_id, pipeline, run_id, decided_by, requested_at) VALUES (?, ?, ?, 'replay', ?)",
                           (i["id"], i["root_pipeline"], i["run_id"], store.now()))
        db.commit()
        deploy.step(d / "pipelines", con, db, d / "landing")
        if not runner.open_breakers(db):
            return
        pipelines, _ = _cycle(d, db, con)
        incidents.sync(db)
        tools.remediate(db, con, pipelines, rules_fixer.fix, "rules")  # not scored: only to bring new incidents to a decision
    errors = [db.execute("SELECT error FROM runs WHERE pipeline = ? ORDER BY id DESC", (pid,)).fetchone()[0] for pid in runner.open_breakers(db)]
    raise RuntimeError(f"the labelled response did not make the pipelines run again: {errors}")


def summary(name: str, results: list[dict]) -> str:
    count = Counter(r["outcome"] for r in results)
    events = [r for r in results if r["expected"] != "quiet"]
    quiet = [r for r in results if r["expected"] == "quiet"]
    right = {"quiet", "fixed", "correctly escalated"}
    return "\n".join([
        f"## {name}: NYC taxi replay, {len(results)} months", "",
        "| Month | Expected | Outcome |", "|---|---|---|",
        *(f"| {r['month']} | {r['expected']} | {r['outcome']} |" for r in events),
        "", f"- Real changes handled right: {sum(r['outcome'] in right for r in events)}/{len(events)}",
        f"- False alarms: {count['false alarm']} in {len(quiet)} months where nothing really changed",
        f"- False fixes: {sum(r['outcome'].startswith('false fix') for r in results)}",
        f"- All outcomes: {dict(count)}",
    ])


def main() -> int:
    parser = argparse.ArgumentParser(prog="taxi_replay")
    parser.add_argument("--fixer", choices=["agent", "rules", "hybrid"], required=True)
    parser.add_argument("--out", type=Path)
    parser.add_argument("--recovery", action="store_true", help="also every month from mid-2020 to 2022 (prepare --recovery downloads them)")
    args = parser.parse_args()
    months = sorted(nyc_taxi.MONTHS + nyc_taxi.RECOVERY * args.recovery)
    if missing := [m for m in months if not (SAMPLES / f"yellow_{m}.parquet").exists()]:
        print(f"{len(missing)} of {len(months)} months are not downloaded: run python -m demo.nyc_taxi prepare{' --recovery' * args.recovery}")
        return 1
    if args.fixer != "rules" and not llm.available():
        print(f"model {llm.MODEL} is not available at {llm.BASE_URL}")
        return 1
    name = {"agent": llm.MODEL, "rules": "rules", "hybrid": f"rules+{llm.MODEL}"}[args.fixer]
    out = args.out or Path("eval/results") / f"taxi-{name.replace(':', '-').replace('/', '-')}{'-recovery' * args.recovery}.json"
    results = run(FIXERS[args.fixer], "agent" if args.fixer == "agent" else "rules", months)
    out.write_text(json.dumps({"fixer": name, "results": results}, indent=1, default=str))
    print(f"\n{summary(name, results)}\n\nsaved to {out}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
