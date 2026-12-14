"""Customer B: break jaffle shop's raw tables in Postgres the way a loader would, and score dbt alone against DataSentinel.

    python -m eval.dbt_eval --fixer rules        # needs Postgres and .venv-dbt (demo/jaffle_shop/README.md)

Each scenario runs in its own schema on a copy of the project: build, onboard, two healthy cycles, break, then check
whether dbt's own build notices, whether DataSentinel opens an incident, and whether the fixer's fix, approved and
deployed, brings every model's table back to exactly what it was before the break.
"""
import argparse
import json
import os
import shutil
import sys
import tempfile
from collections import Counter
from pathlib import Path

import duckdb

from datasentinel import dbt, deploy, incidents, llm, registry, runner, store, tools
from datasentinel.connectors import sql_str
from eval.run_eval import FIXERS, _same, _tables

DSN = os.environ.get("DATASENTINEL_SHOP_DSN", "host=localhost port=5432 dbname=shop user=postgres password=datasentinel")
SCHEMA = "ds_eval"


def _reload(table: str, columns: str) -> str:
    """A loader replacing a raw table with a new layout, as full refreshes do (Postgres won't alter a column a view reads)."""
    return f"CREATE TABLE {{s}}.new AS SELECT {columns} FROM {{s}}.{table}; DROP TABLE {{s}}.{table} CASCADE; ALTER TABLE {{s}}.new RENAME TO {table}"


SCENARIOS = {  # name: (SQL that breaks the raw tables, can a fix restore the data?)
    "rename_amount": (_reload("raw_payments", "id, order_id, payment_method, amount AS total_amount"), True),
    "rename_status": (_reload("raw_orders", "id, user_id, order_date, status AS order_status"), True),
    "amount_text": (_reload("raw_payments", "id, order_id, payment_method, amount::text AS amount"), True),
    "order_date_text": (_reload("raw_orders", "id, user_id, order_date::text AS order_date, status"), True),
    "amount_x100": ("UPDATE {s}.raw_payments SET amount = amount * 100", True),
    "method_upper": ("UPDATE {s}.raw_payments SET payment_method = upper(payment_method)", True),
    "status_upper": ("UPDATE {s}.raw_orders SET status = upper(status)", True),
    "duplicate_payments": ("INSERT INTO {s}.raw_payments SELECT * FROM {s}.raw_payments WHERE id % 10 = 0", True),
    "drop_method": (_reload("raw_payments", "id, order_id, amount"), False),
    "null_order_ids": ("UPDATE {s}.raw_orders SET id = NULL WHERE id % 5 = 0", False),
    "most_payments_missing": ("DELETE FROM {s}.raw_payments WHERE id % 5 <> 0", False),
    "empty_customers": ("DELETE FROM {s}.raw_customers", False),
}


def psql(sql: str) -> None:
    """Run SQL on the shop database: what a loader does to the raw tables. Through DuckDB, so no Postgres client is needed."""
    with duckdb.connect() as w:
        w.execute("INSTALL postgres; LOAD postgres")
        w.execute(f"ATTACH {sql_str(DSN)} AS w (TYPE postgres)")
        # shortcut: one statement per call, split on ; (none of this harness's SQL has a ; inside a string)
        for statement in filter(str.strip, sql.split(";")):
            w.execute(f"CALL postgres_execute('w', {sql_str(statement)})")


def run_scenario(name: str, fixer, source: str) -> dict:
    breaking, fixable = SCENARIOS[name]
    with tempfile.TemporaryDirectory() as tmp:
        project = Path(tmp) / "jaffle_shop"
        shutil.copytree("demo/jaffle_shop", project, ignore=shutil.ignore_patterns("target", "logs"))
        psql(f"DROP SCHEMA IF EXISTS {SCHEMA} CASCADE; DROP SCHEMA IF EXISTS {SCHEMA}_ds_sandbox CASCADE")
        dbt.dbt(project, "seed", "--full-refresh")
        dbt.dbt(project, "build", "--exclude", "resource_type:seed")
        con, db = dbt.connect(DSN, "shop"), store.connect(Path(tmp) / "state.db")
        try:
            dbt.onboard(project, con)
            pipelines = dbt.load(project)
            registry.sync_versions(db, pipelines)
            cycle = lambda: runner.run_cycle(pipelines, con, db, None, run=dbt.run_one(project, con, db))  # noqa: E731
            for _ in range(2):
                assert set(cycle().values()) == {"success"}, "the project must be healthy before the break"
            models = [p["target"] for p in pipelines.values() if p["_dbt"] == "model"]
            before = _tables(con, models)
            psql(breaking.format(s=SCHEMA))
            # dbt alone: what its build reports on the broken raw tables, built into the sandbox target so production is untouched
            state = Path(tmp) / "state"
            state.mkdir()
            shutil.copy(project / "target" / "manifest.json", state)
            dbt_alone = [f"{r['unique_id'].split('.')[2]}: {r['status']}" for r in dbt.dbt(
                project, "build", "--exclude", "resource_type:seed", "--target", "sandbox", "--defer", "--state", str(state))["results"]
                if r["status"] in ("error", "fail")]
            con.execute("CALL postgres_clear_cache()")
            cycle()
            incidents.sync(db)
            found = db.execute("SELECT * FROM incidents ORDER BY id").fetchall()
            if not found:
                return {"scenario": name, "fixable": fixable, "dbt_alone": dbt_alone, "outcome": "undetected"}
            tools.remediate(db, con, pipelines, fixer, source)
            inc = db.execute("SELECT * FROM incidents WHERE id = ?", (found[0]["id"],)).fetchone()
            submitted = inc["state"] == "TESTED"
            deploy.step(project, con, db, None)
            db.execute("UPDATE approvals SET decision = 'approved', decided_by = 'eval' WHERE decision IS NULL")
            db.commit()
            deploy.step(project, con, db, None)
            state = incidents.state(db, inc["id"])
            con.execute("CALL postgres_clear_cache()")
            restored = state == "RESOLVED" and _same(before, _tables(con, models, before))
            outcome = ("fixed" if fixable and restored else "false fix") if submitted else ("missed" if fixable else "correctly escalated")
            return {"scenario": name, "fixable": fixable, "dbt_alone": dbt_alone, "outcome": outcome, "root": inc["root_pipeline"],
                    "final_state": state, "cause": inc["cause"], "explanation": inc["explanation"], "incidents": len(found),
                    "fixes": [dict(r) for r in db.execute("SELECT attempt, patch_json, sandbox_json, passed, submitted FROM fixes")]}
        finally:
            con.close()
            db.close()
            psql(f"DROP SCHEMA IF EXISTS {SCHEMA} CASCADE; DROP SCHEMA IF EXISTS {SCHEMA}_ds_sandbox CASCADE")


def summary(name: str, results: list[dict]) -> str:
    count = Counter(r["outcome"] for r in results)
    fixable = sum(r["fixable"] for r in results)
    return "\n".join([
        f"## {name}: jaffle shop (dbt on Postgres), {len(results)} breaks", "",
        "| Break | dbt alone | DataSentinel |", "|---|---|---|",
        *(f"| {r['scenario']} | {'caught' if r['dbt_alone'] else '**passed**'} | {r['outcome']} |" for r in results),
        "", f"- dbt alone noticed: {sum(bool(r['dbt_alone']) for r in results)}/{len(results)}",
        f"- DataSentinel noticed: {len(results) - count['undetected']}/{len(results)}",
        f"- Handled right: {count['fixed'] + count['correctly escalated']}/{len(results)}"
        f" (fixed {count['fixed']}/{fixable}, correctly escalated {count['correctly escalated']}/{len(results) - fixable})",
        f"- False fixes: {count['false fix']}",
    ])


def main() -> int:
    parser = argparse.ArgumentParser(prog="dbt_eval")
    parser.add_argument("--fixer", choices=["rules", "agent", "hybrid"], required=True)
    parser.add_argument("--only", nargs="+", choices=list(SCENARIOS))
    parser.add_argument("--out", type=Path)
    args = parser.parse_args()
    if args.fixer != "rules" and not llm.available():
        print(f"model {llm.MODEL} is not available at {llm.BASE_URL}")
        return 1
    os.environ["DBT_SCHEMA"] = SCHEMA  # the profile writes here, never to the demo's own schema
    name = {"agent": llm.MODEL, "rules": "rules", "hybrid": f"rules+{llm.MODEL}"}[args.fixer]
    out = args.out or Path("eval/results") / f"dbt-{name.replace(':', '-').replace('/', '-')}.json"
    results = []
    for scenario in args.only or SCENARIOS:
        results.append(run_scenario(scenario, FIXERS[args.fixer], "agent" if args.fixer == "agent" else "rules"))
        print(f"{scenario}: dbt alone {'caught' if results[-1]['dbt_alone'] else 'passed'}, DataSentinel {results[-1]['outcome']}", flush=True)
        out.write_text(json.dumps({"fixer": name, "results": results}, indent=1, default=str))
    print(f"\n{summary(name, results)}\n\nsaved to {out}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
