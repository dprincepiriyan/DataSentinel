"""Customers B and C: break a dbt project's raw tables the way a loader would, and score dbt alone against DataSentinel.

    python -m eval.dbt_eval --fixer rules                      # B, jaffle shop on Postgres (demo/jaffle_shop/README.md)
    python -m eval.dbt_eval --customer billing --fixer rules   # C, on BigQuery: needs DS_BQ_PROJECT (demo/saas_billing/README.md)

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


def _rebuild(table: str, columns: str, where: str = "TRUE") -> str:
    """BigQuery: a loader's full refresh with a new layout (the free sandbox allows no UPDATE or DELETE anyway)."""
    return f"CREATE OR REPLACE TABLE {{s}}.{table} AS SELECT {columns} FROM {{s}}.{table} WHERE {where}"


INVOICE = "invoice_id, subscription_id, issued_at, amount, currency, paid"
BILLING = {  # customer C: the subscription company on BigQuery
    "rename_amount": (_rebuild("raw_invoices", INVOICE.replace("amount", "amount AS total_amount")), True),
    "rename_status": (_rebuild("raw_subscriptions", "subscription_id, account_id, plan, status AS subscription_status, started_on, ended_on, monthly_price"), True),
    "amount_text": (_rebuild("raw_invoices", INVOICE.replace("amount", "CAST(amount AS STRING) AS amount")), True),
    "issued_at_epoch_ms": (_rebuild("raw_invoices", INVOICE.replace("issued_at", "UNIX_MILLIS(issued_at) AS issued_at")), True),
    "amount_x100": (_rebuild("raw_invoices", INVOICE.replace("amount", "amount * 100 AS amount")), True),
    "money_nested": (_rebuild("raw_invoices", "invoice_id, subscription_id, issued_at, STRUCT(amount, currency) AS money, paid"), True),
    "plan_upper": (_rebuild("raw_accounts", "account_id, company_name, contact_email, UPPER(plan) AS plan, country, signed_up_at"), True),
    "currency_lower": (_rebuild("raw_invoices", INVOICE.replace("currency", "LOWER(currency) AS currency")), True),
    "duplicate_invoices": ("CREATE OR REPLACE TABLE {s}.raw_invoices AS SELECT * FROM {s}.raw_invoices"
                           " UNION ALL SELECT * FROM {s}.raw_invoices WHERE MOD(invoice_id, 10) = 0", True),
    "drop_currency": (_rebuild("raw_invoices", INVOICE.replace(", currency", "")), False),
    "null_subscription_ids": (_rebuild("raw_subscriptions", "IF(MOD(subscription_id, 5) = 0, NULL, subscription_id) AS subscription_id,"
                                       " account_id, plan, status, started_on, ended_on, monthly_price"), False),
    "most_invoices_missing": (_rebuild("raw_invoices", "*", "MOD(invoice_id, 5) = 0"), False),
    "empty_accounts": (_rebuild("raw_accounts", "*", "FALSE"), False),
}


def bq(sql: str) -> None:
    """Run SQL in the BigQuery project as a job: what a loader does to the raw tables."""
    with duckdb.connect() as w:
        w.execute("INSTALL bigquery FROM community; LOAD bigquery")
        for statement in filter(str.strip, sql.split(";")):
            w.execute("CALL bigquery_execute(?, ?)", [os.environ["DS_BQ_PROJECT"], statement])


def psql(sql: str) -> None:
    """Run SQL on the shop database: what a loader does to the raw tables. Through DuckDB, so no Postgres client is needed."""
    with duckdb.connect() as w:
        w.execute("INSTALL postgres; LOAD postgres")
        w.execute(f"ATTACH {sql_str(DSN)} AS w (TYPE postgres)")
        # shortcut: one statement per call, split on ; (none of this harness's SQL has a ; inside a string)
        for statement in filter(str.strip, sql.split(";")):
            w.execute(f"CALL postgres_execute('w', {sql_str(statement)})")


CUSTOMERS = {  # name: (project, its breaks, run SQL in its warehouse, connect, env var naming the schema the profile writes to)
    "shop": ("demo/jaffle_shop", SCENARIOS, psql, lambda: dbt.connect(DSN, "shop"), "DBT_SCHEMA"),
    "billing": ("demo/saas_billing", BILLING, bq, lambda: dbt.connect_bigquery(os.environ["DS_BQ_PROJECT"]), "DBT_DATASET"),
}


def run_scenario(customer: str, name: str, fixer, source: str) -> dict:
    folder, scenarios, run_sql, connect, schema_var = CUSTOMERS[customer]
    breaking, fixable = scenarios[name]
    schema = os.environ[schema_var] = f"ds_eval_{name}"  # its own schema, so scenarios can run side by side; never the demo's
    drop = f"DROP SCHEMA IF EXISTS {schema} CASCADE; DROP SCHEMA IF EXISTS {schema}_ds_sandbox CASCADE"
    with tempfile.TemporaryDirectory() as tmp:
        project = Path(tmp) / "project"
        shutil.copytree(folder, project, ignore=shutil.ignore_patterns("target", "logs"))
        run_sql(drop)
        con = db = None
        try:
            dbt.dbt(project, "seed", "--full-refresh")
            dbt.dbt(project, "build", "--exclude", "resource_type:seed")
            con, db = connect(), store.connect(Path(tmp) / "state.db")
            dbt.onboard(project, con)
            pipelines = dbt.load(project)
            registry.sync_versions(db, pipelines)
            cycle = lambda: runner.run_cycle(pipelines, con, db, None, run=dbt.run_one(project, con, db))  # noqa: E731
            for _ in range(2):
                assert set(cycle().values()) == {"success"}, "the project must be healthy before the break"
            models = [p["target"] for p in pipelines.values() if p["_dbt"] == "model"]
            before = _tables(con, models)
            run_sql(breaking.format(s=schema))
            # dbt alone: what its build reports on the broken raw tables, built into the sandbox target so production is untouched
            state = Path(tmp) / "state"
            state.mkdir()
            shutil.copy(project / "target" / "manifest.json", state)
            dbt_alone = [f"{r['unique_id'].split('.')[2]}: {r['status']}" for r in dbt.dbt(
                project, "build", "--exclude", "resource_type:seed", "--target", "sandbox", "--defer", "--state", str(state))["results"]
                if r["status"] in ("error", "fail")]
            dbt._refresh(con)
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
            dbt._refresh(con)
            restored = state == "RESOLVED" and _same(before, _tables(con, models, before))
            outcome = ("fixed" if fixable and restored else "false fix") if submitted else ("missed" if fixable else "correctly escalated")
            return {"scenario": name, "fixable": fixable, "dbt_alone": dbt_alone, "outcome": outcome, "root": inc["root_pipeline"],
                    "final_state": state, "cause": inc["cause"], "explanation": inc["explanation"], "incidents": len(found),
                    "fixes": [dict(r) for r in db.execute("SELECT attempt, patch_json, sandbox_json, passed, submitted FROM fixes")]}
        finally:
            for c in (con, db):
                if c is not None:
                    c.close()
            run_sql(drop)


def summary(name: str, results: list[dict], customer: str = "shop") -> str:
    count = Counter(r["outcome"] for r in results)
    fixable = sum(r["fixable"] for r in results)
    return "\n".join([
        f"## {name}: {'jaffle shop (dbt on Postgres)' if customer == 'shop' else 'subscription billing (dbt on BigQuery)'}, {len(results)} breaks", "",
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
    parser.add_argument("--customer", choices=list(CUSTOMERS), default="shop")
    parser.add_argument("--only", nargs="+", help="these breaks of the customer")
    parser.add_argument("--out", type=Path)
    args = parser.parse_args()
    if args.fixer != "rules" and not llm.available():
        print(f"model {llm.MODEL} is not available at {llm.BASE_URL}")
        return 1
    scenarios = CUSTOMERS[args.customer][1]
    if unknown := set(args.only or []) - scenarios.keys():
        parser.error(f"unknown breaks {sorted(unknown)}, choose from {list(scenarios)}")
    name = {"agent": llm.MODEL, "rules": "rules", "hybrid": f"rules+{llm.MODEL}"}[args.fixer]
    prefix = "dbt" if args.customer == "shop" else "bigquery"
    out = args.out or Path("eval/results") / f"{prefix}-{name.replace(':', '-').replace('/', '-')}.json"
    results = []
    for scenario in args.only or scenarios:
        results.append(run_scenario(args.customer, scenario, FIXERS[args.fixer], "agent" if args.fixer == "agent" else "rules"))
        print(f"{scenario}: dbt alone {'caught' if results[-1]['dbt_alone'] else 'passed'}, DataSentinel {results[-1]['outcome']}", flush=True)
        out.write_text(json.dumps({"fixer": name, "results": results}, indent=1, default=str))
    print(f"\n{summary(name, results, args.customer)}\n\nsaved to {out}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
