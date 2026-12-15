"""Score a fixer on broken-pipeline scenarios: 12 used to develop the agent, and 6 held out to check it generalises.

    python -m eval.run_eval --fixer rules
    python -m eval.run_eval --fixer rules --held-out
    python -m eval.run_eval --fixer agent --only rename_field nest_fields type_change

Every submitted fix is approved and deployed, then the recovered tables are compared with the tables from before the
break. Passing the checks is not enough: a "fix" that drops or distorts data counts as a false fix.
"""
import argparse
import json
import math
import sys
import tempfile
import time
from collections import Counter
from pathlib import Path

import duckdb
from fastapi.testclient import TestClient

from datasentinel import agent, connectors, deploy, incidents, lineage, llm, registry, rules_fixer, runner, store, tools
from demo import generate, mock_sources
from eval import generated

BAD_SQL = ("fct_orders", "i.unit_price", "i.price")  # a "developer" deploys a typo
SCENARIOS = {  # name: (source breaks, accepted causes, can a patch restore the data?)
    "rename_field": (["rename_field"], {"schema_change"}, True),
    "nest_fields": (["nest_fields"], {"schema_change"}, True),
    "type_change": (["type_change"], {"schema_change"}, True),
    "cents": (["cents"], {"bad_values"}, True),
    "drop_column": (["drop_column"], {"schema_change"}, False),
    "empty": (["empty"], {"source_outage"}, False),
    "duplicates": (["duplicates"], {"bad_values"}, True),
    "null_spike": (["null_spike"], {"bad_values"}, False),
    "volume_drop": (["volume_drop"], {"volume_anomaly"}, False),
    "bad_transform": ([], {"transform_error"}, True),
    "two_changes": (["nest_fields", "type_change"], {"schema_change"}, True),
    "currency_case": (["currency_case"], {"schema_change", "bad_values"}, True),  # new value format: both names are fair
}
HELD_OUT = {  # never look at agent traces from these to improve the agent, or they stop measuring anything
    "rename_two": (["rename_two"], {"schema_change"}, True),
    "epoch_ms": (["epoch_ms"], {"schema_change"}, True),
    "price_text": (["price_text"], {"schema_change"}, True),
    "fx_inverted": (["fx_inverted"], {"bad_values"}, True),
    "lost_links": (["lost_links"], {"bad_values"}, False),
    "truncated": (["truncated"], {"volume_anomaly"}, False),
}


def _tables(con, names: list[str], columns: dict | None = None) -> dict:
    """{table: (columns, rows)}, rows in a stable order, text lower-cased (letter case is not what is being scored)."""
    out = {}
    for t in names:
        cols = columns[t][0] if columns else [r[0] for r in con.execute(f"DESCRIBE {t}").fetchall()]
        rows = con.execute(f"SELECT {', '.join(cols)} FROM {t}").fetchall()
        rows = [tuple(v.lower() if isinstance(v, str) else v for v in row) for row in rows]
        out[t] = cols, sorted(rows, key=lambda r: ([str(v) for v in r if not isinstance(v, float)], [v for v in r if isinstance(v, float)]))
    return out


def _same(a: dict, b: dict) -> bool:
    def equal(x, y):
        return math.isclose(x, y, rel_tol=1e-6, abs_tol=0.011) if isinstance(x, float) and isinstance(y, float) else x == y
    return all(len(a[t][1]) == len(b[t][1]) and all(equal(x, y) for r, s in zip(a[t][1], b[t][1]) for x, y in zip(r, s)) for t in a)


def run_scenario(name: str, fixer, source: str, spec: tuple | None = None) -> dict:
    breaks, causes, fixable = spec or (SCENARIOS | HELD_OUT)[name]
    connectors.http = TestClient(mock_sources.app)
    with tempfile.TemporaryDirectory() as tmp:
        d = Path(tmp)
        generate.generate(d / "pipelines", d / "crm.duckdb", "http://mock")
        db, con = store.connect(d / "state.db"), duckdb.connect(str(d / "warehouse.duckdb"))

        def cycle():
            pipelines = registry.load(d / "pipelines")
            registry.sync_versions(db, pipelines)
            return pipelines, runner.run_cycle(pipelines, con, db, d / "landing")

        try:
            mock_sources.broken.clear()
            pipelines, results = cycle()
            if set(results.values()) != {"success"}:
                errors = [f"{r['pipeline']}: {r['error']}" for r in db.execute("SELECT * FROM runs WHERE status = 'failed'")]
                raise RuntimeError("pipelines fail before anything is broken: " + " | ".join(errors))
            before = _tables(con, [p["target"] for p in pipelines.values()])
            mock_sources.broken.update(breaks)
            if name == "bad_transform":
                pid, good, bad = BAD_SQL
                file = d / "pipelines" / f"{pid}.yaml"
                file.write_text(file.read_text().replace(good, bad))
            pipelines, _ = cycle()
            incidents.sync(db)
            started = time.time()
            tools.remediate(db, con, pipelines, fixer, source)
            seconds = time.time() - started
            found = db.execute("SELECT * FROM incidents ORDER BY id").fetchall()  # one root failure per scenario
            if not found:
                return {"scenario": name, "fixable": fixable, "outcome": "undetected", "cause_correct": False, "seconds": 0,
                        "tool_calls": 0, "fixes": [], "steps": [], "cause": None}
            inc = found[0]

            deploy.step(d / "pipelines", con, db, d / "landing")
            db.execute("UPDATE approvals SET decision = 'approved', decided_by = 'eval' WHERE decision IS NULL")
            db.commit()
            deploy.step(d / "pipelines", con, db, d / "landing")
            state, submitted = incidents.state(db, inc["id"]), inc["state"] == "TESTED"
            chain = [pipelines[pid]["target"] for pid in [inc["root_pipeline"], *lineage.downstream(pipelines, inc["root_pipeline"])]]
            expected = {t: before[t] for t in chain}
            restored = state == "RESOLVED" and _same(expected, _tables(con, chain, expected))
            if "fixer crashed" in (inc["explanation"] or ""):
                outcome = "error"  # the model or the platform broke: not a decision, so never a correct escalation
            elif submitted:
                outcome = "fixed" if fixable and restored else "false fix"
            else:
                outcome = "missed" if fixable else "correctly escalated"
            steps = [dict(r) for r in db.execute("SELECT * FROM agent_steps ORDER BY rowid")]
            return {
                "scenario": name, "root": inc["root_pipeline"], "fixable": fixable, "outcome": outcome, "final_state": state,
                "cause": inc["cause"], "cause_correct": inc["cause"] in causes, "explanation": inc["explanation"],
                "seconds": round(seconds, 1), "tokens": sum(s["tokens"] or 0 for s in steps), "tool_calls": sum(s["tool"] is not None for s in steps),
                "fixes": [dict(r) for r in db.execute("SELECT attempt, patch_json, sandbox_json, passed, submitted FROM fixes ORDER BY attempt")],
                "steps": steps,
            }
        finally:
            mock_sources.broken.clear()
            con.close()
            db.close()


def _chat(messages, tool_schemas):
    started = time.time()
    message, tokens = llm.chat(messages, tool_schemas)
    used = ", ".join(c["function"]["name"] for c in message.get("tool_calls") or []) or "text"
    print(f"    {used} ({time.time() - started:.0f}s, {tokens} tokens)", flush=True)
    return message, tokens


def _agent(ctx):
    agent.fix(ctx, chat=_chat)


FIXERS = {"agent": _agent, "rules": rules_fixer.fix, "hybrid": lambda ctx: agent.fix_after_rules(ctx, chat=_chat)}


def summary(results: list[dict]) -> str:
    n, count = len(results), Counter(r["outcome"] for r in results)
    fixable = sum(r["fixable"] for r in results)
    return "\n".join([
        "| Scenario | Outcome | Cause given | Sandbox runs | Tool calls | Seconds |", "|---|---|---|---|---|---|",
        *(f"| {r['scenario']} | {r['outcome']} | {r['cause'] or '-'} {'(correct)' if r['cause_correct'] else '(wrong)'} | {len(r['fixes'])} | {r['tool_calls']} | {r['seconds']} |" for r in results),
        "", f"- Correct outcome: {count['fixed'] + count['correctly escalated']}/{n}",
        f"- Fixed: {count['fixed']}/{fixable} fixable; correctly escalated: {count['correctly escalated']}/{n - fixable} unfixable",
        f"- Correct cause: {sum(r['cause_correct'] for r in results)}/{n}",
        f"- False fixes: {count['false fix']}; errors: {count['error']}; undetected: {count['undetected']}",
    ])


def spread(results: list[dict]) -> str:
    """Correct outcomes per repeat, and their range: a sampled model doesn't answer the same way every time."""
    runs = sorted({r.get("run", 0) for r in results})
    right = [sum(r["outcome"] in ("fixed", "correctly escalated") for r in results if r.get("run", 0) == k) for k in runs]
    false = [sum(r["outcome"] == "false fix" for r in results if r.get("run", 0) == k) for k in runs]
    n = len(results) // len(runs)
    return (f"- Over {len(runs)} runs: correct outcome {', '.join(map(str, right))} of {n} (mean {sum(right) / len(runs):.1f},"
            f" range {min(right)}-{max(right)}); false fixes {', '.join(map(str, false))}")


def main() -> int:
    parser = argparse.ArgumentParser(prog="run_eval")
    parser.add_argument("--fixer", choices=["agent", "rules", "hybrid"], required=True)
    parser.add_argument("--only", nargs="+", metavar="SCENARIO", help="these scenarios; with --generated, the kinds of break to run")
    parser.add_argument("--held-out", action="store_true", help="run the held-out scenarios instead of the 12 development ones")
    parser.add_argument("--generated", type=int, metavar="N", help="run N generated scenarios instead (see eval/generated.py)")
    parser.add_argument("--seed", type=int, default=7, help="which generated scenarios")
    parser.add_argument("--repeat", type=int, default=1, help="run everything this many times, each with its own model seed")
    parser.add_argument("--first-run", type=int, default=0, help="number (and seed) of the first run, to split repeats across machines")
    parser.add_argument("--ablate", choices=["one-try", "no-profiles"],
                        help="switch off part of the agent to measure what it adds: retries after a failed sandbox run, or the data profiles")
    parser.add_argument("--out", type=Path, help="JSON file for the results and full agent traces")
    args = parser.parse_args()
    if args.ablate == "one-try":
        agent.MAX_SANDBOX_RUNS = 1
    elif args.ablate == "no-profiles":
        tools.get_profiles = lambda ctx: "not available in this run"
        agent._values_changed = lambda ctx, output: {}  # built from profiles too
    if args.fixer != "rules" and not llm.available():
        print(f"model {llm.MODEL} is not available at {llm.BASE_URL}")
        return 1
    name = {"agent": llm.MODEL, "rules": "rules", "hybrid": f"rules+{llm.MODEL}"}[args.fixer]
    suffix = f"-generated{args.generated}" if args.generated else "-held-out" if args.held_out else ""
    suffix += (f"-x{args.repeat}" if args.repeat > 1 else "") + (f"-run{args.first_run}" if args.first_run else "") + (f"-{args.ablate}" if args.ablate else "")
    specs = generated.scenarios(args.generated, args.seed) if args.generated else {}
    if args.only and specs:
        specs, args.only = {name: spec for name, spec in specs.items() if name.split(":")[0] in args.only}, None
    elif unknown := set(args.only or []) - {*SCENARIOS, *HELD_OUT}:
        parser.error(f"unknown scenarios {sorted(unknown)}, choose from {[*SCENARIOS, *HELD_OUT]}")
    out = args.out or Path("eval/results") / f"{name.replace(':', '-').replace('/', '-')}{suffix}.json"
    out.parent.mkdir(parents=True, exist_ok=True)
    results = []
    for run in range(args.first_run, args.first_run + args.repeat):
        llm.SAMPLING["seed"] = run  # the same seed would mostly repeat the same answers, hiding the real spread
        for scenario in args.only or specs or (HELD_OUT if args.held_out else SCENARIOS):
            results.append({**run_scenario(scenario, FIXERS[args.fixer], "agent" if args.fixer == "agent" else "rules", specs.get(scenario)), "run": run})
            print(f"{scenario}: {results[-1]['outcome']} ({results[-1]['seconds']}s)", flush=True)
            out.write_text(json.dumps({"fixer": name, "results": results}, indent=1))  # after each one, so a lost session keeps its results
    print(f"\n## {name}{suffix}\n\n{summary([r for r in results if r['run'] == args.first_run])}\n{spread(results)}\n\nsaved to {out}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
