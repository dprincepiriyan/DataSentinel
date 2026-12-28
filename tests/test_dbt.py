"""Customer B: a real dbt project on Postgres. Needs the Postgres container and dbt (see demo/jaffle_shop/README.md);
skipped without them. Works in its own schema on a copy of the project, so the demo data is never touched."""
import json
import os
import shutil
from pathlib import Path

import duckdb
import pytest

from datasentinel import dbt, lineage, registry, runner, store

DBT = Path(".venv-dbt/bin/dbt")
from eval.dbt_eval import DSN


def psql(sql):
    from eval.dbt_eval import psql as run
    run(sql)


@pytest.fixture
def shop(tmp_path, monkeypatch):
    try:
        psql("SELECT 1")
    except duckdb.Error:
        pytest.skip("Postgres is not running")
    if not DBT.exists():
        pytest.skip("dbt is not installed in .venv-dbt")
    project = tmp_path / "jaffle_shop"
    shutil.copytree("demo/jaffle_shop", project, ignore=shutil.ignore_patterns("target", "logs"))
    monkeypatch.setattr(dbt, "DBT", str(DBT.resolve()))
    monkeypatch.setenv("DBT_SCHEMA", "ds_test")
    dbt.dbt(project, "seed", "--full-refresh")
    con = dbt.connect(DSN, "shop")
    yield project, con, store.connect(tmp_path / "state.db")
    con.close()
    psql("DROP SCHEMA IF EXISTS ds_test CASCADE; DROP SCHEMA IF EXISTS ds_test_ds_sandbox CASCADE")


def test_dbt_misses_amounts_x100_and_datasentinel_holds_the_reports_back(shop):
    project, con, db = shop
    dbt.dbt(project, "build", "--exclude", "resource_type:seed")
    dbt.onboard(project, con)
    pipelines = dbt.load(project)
    assert pipelines["stg_payments"]["depends_on"] == ["raw_payments"] and pipelines["orders"]["target"] == "ds_test.orders"
    registry.sync_versions(db, pipelines)
    cycle = lambda: runner.run_cycle(pipelines, con, db, None, run=dbt.run_one(project, con, db))  # noqa: E731
    assert set(cycle().values()) == {"success"}
    revenue = con.execute("SELECT sum(amount) FROM ds_test.orders").fetchone()[0]

    psql("UPDATE ds_test.raw_payments SET amount = amount * 100")  # the loader starts sending amounts x 100
    assert all(r["status"] in ("success", "pass") for r in dbt.dbt(project, "build", "--select", "stg_payments")["results"])  # dbt: fine
    results = cycle()
    assert results["raw_payments"] == "failed" and {results[m] for m in ("stg_payments", "orders", "customers")} == {"paused"}
    assert con.execute("SELECT sum(amount) FROM ds_test.orders").fetchone()[0] == revenue  # the reports keep their good data
    impact = lineage.impact(pipelines, con, "raw_payments", ["amount"])
    assert "ds_test.orders.amount" in impact["columns_at_risk"] and not impact["lineage_unknown"]

    # the fix belongs in the staging model; the sandbox builds it and everything below, reading the rest from production
    sql = (project / "models/staging/stg_payments.sql").read_text()
    as_is = dbt.sandbox_run(project, pipelines, con, db, "raw_payments", {"stg_payments": sql})
    assert not as_is["passed"] and "mean:amount" in as_is["pipelines"][0]["failures"][0]
    fixed = dbt.sandbox_run(project, pipelines, con, db, "raw_payments", {"stg_payments": sql.replace("amount / 100 as amount", "amount / 10000 as amount")})
    assert fixed["passed"] and {e["id"] for e in fixed["pipelines"]} == {"stg_payments", "customers", "orders"}
    assert "amount" in fixed["pipelines"][0]["profile"]
    # the same fix, but also dropping a fifth of the payments: every check passes, so the sandbox compares with what is there now
    fewer = "select * from (" + sql.replace("amount / 100 as amount", "amount / 10000 as amount") + ") as f where payment_id % 5 <> 0"
    dropped = dbt.sandbox_run(project, pipelines, con, db, "raw_payments", {"stg_payments": fewer})
    assert not dropped["passed"] and "deletes data" in dropped["pipelines"][0]["failures"][-1]
    good = sql.replace("amount / 100 as amount", "amount / 10000 as amount")
    emptied = dbt.sandbox_run(project, pipelines, con, db, "raw_payments", {"stg_payments": good.replace(
        "amount / 10000 as amount", "case when id % 5 = 0 then null else amount / 10000 end as amount")})
    assert not emptied["passed"] and "empties data: amount" in emptied["pipelines"][0]["failures"][-1]
    psql("UPDATE ds_test.raw_payments SET amount = NULL WHERE id % 7 = 0")  # now some amounts are missing: a fix must not make them up
    made_up = dbt.sandbox_run(project, pipelines, con, db, "raw_payments", {"stg_payments": good.replace(
        "amount / 10000 as amount", "coalesce(amount, id) / 10000 as amount")})
    assert not made_up["passed"] and "makes data up: amount" in made_up["pipelines"][0]["failures"][-1]
    assert con.execute("SELECT sum(amount) FROM ds_test.orders").fetchone()[0] == revenue  # production untouched


def _agent_fix(shop):
    """Payments arrive x100; the agent's fix (in the staging model) passes the sandbox and waits for approval."""
    from datasentinel import agent, incidents, tools
    from tests.test_phase5 import ScriptedModel, call
    project, con, db = shop
    dbt.dbt(project, "build", "--exclude", "resource_type:seed")
    dbt.onboard(project, con)
    pipelines = dbt.load(project)
    registry.sync_versions(db, pipelines)
    cycle = lambda: runner.run_cycle(pipelines, con, db, None, run=dbt.run_one(project, con, db))  # noqa: E731
    cycle()
    revenue = con.execute("SELECT sum(amount) FROM ds_test.orders").fetchone()[0]
    psql("UPDATE ds_test.raw_payments SET amount = amount * 100")
    cycle()
    incidents.sync(db)
    fixed = pipelines["stg_payments"]["transform"].replace("amount / 100 as amount", "amount / 10000 as amount")
    model = ScriptedModel({"tool_calls": [call("run_sandbox", transform=fixed)]},
                          {"tool_calls": [call("submit_fix", attempt=1, cause="bad_values", confidence=0.9, explanation="cents x100")]})
    tools.remediate(db, con, pipelines, lambda ctx: agent.fix(ctx, chat=model), "agent")
    return model, revenue, cycle


def test_the_agent_fixes_a_dbt_raw_table_in_its_staging_model(shop, monkeypatch):
    project, con, db = shop
    model, revenue, cycle = _agent_fix(shop)
    briefing = model.seen[0][1]["content"]
    assert "Fix goes in" in briefing and "stg_payments" in briefing and "raw_payments" in briefing
    inc = db.execute("SELECT * FROM incidents").fetchone()
    assert inc["root_pipeline"] == "raw_payments" and inc["state"] == "TESTED"
    fix = db.execute("SELECT * FROM fixes WHERE submitted").fetchone()
    assert json.loads(fix["patch_json"])["pipeline"] == "stg_payments" and fix["source"] == "agent"

    from fastapi.testclient import TestClient
    from datasentinel import api, deploy, incidents
    deploy.step(project, con, db, None)
    assert incidents.state(db, 1) == "AWAITING_APPROVAL"  # an agent fix always waits for a person
    monkeypatch.setattr(api, "DATA", project.parent)  # the approval page shows the model file as it is and as it will be written
    api.add_user("Asha", "a long password")
    client = TestClient(api.app, base_url="http://localhost")
    client.auth = ("Asha", "a long password")
    (model_diff,) = client.get("/api/incidents/1").json()["approval"]["diffs"]
    diff = model_diff["diff"]
    assert model_diff["pipeline"] == "stg_payments" and any(line.startswith("-") and "amount / 100 as amount" in line for line in diff)  # the real "before"
    assert any("{{ ref('raw_payments') }}" in line and line.startswith("+") for line in diff) and any("/ 10000" in line for line in diff)
    db.execute("UPDATE approvals SET decision = 'approved', decided_by = 'Asha'")
    db.commit()
    deploy.step(project, con, db, None)
    assert incidents.state(db, 1) == "RESOLVED"
    deployed = (project / "models/staging/stg_payments.sql").read_text()
    assert "/ 10000 AS amount" in deployed and "{{ ref('raw_payments') }}" in deployed
    assert con.execute("SELECT sum(amount) FROM ds_test.orders").fetchone()[0] == revenue  # the report is right again
    pipelines = dbt.load(project)
    registry.sync_versions(db, pipelines)
    assert set(runner.run_cycle(pipelines, con, db, None, run=dbt.run_one(project, con, db)).values()) == {"success"}  # healthy again


def test_a_failed_dbt_recovery_puts_the_model_and_contract_back(shop, monkeypatch):
    from datasentinel import deploy, incidents
    project, con, db = shop
    _agent_fix(shop)
    sql, contract = (project / "models/staging/stg_payments.sql").read_text(), (project / "datasentinel.yml").read_text()
    deploy.step(project, con, db, None)  # asks for approval
    db.execute("UPDATE approvals SET decision = 'approved', decided_by = 'Asha'")
    db.commit()
    monkeypatch.setattr(dbt, "run_one", lambda *a: lambda p: (0, "failed", "boom", None))  # recovery fails
    deploy.step(project, con, db, None)
    assert incidents.state(db, 1) == "ESCALATED"
    assert (project / "models/staging/stg_payments.sql").read_text() == sql and (project / "datasentinel.yml").read_text() == contract
    assert db.execute("SELECT count(*) FROM drift_resets").fetchone()[0] == 0


def test_the_rules_map_a_renamed_raw_column_back_in_the_staging_model(shop):
    from datasentinel import deploy, incidents, rules_fixer, tools
    project, con, db = shop
    dbt.dbt(project, "build", "--exclude", "resource_type:seed")
    dbt.onboard(project, con)
    pipelines = dbt.load(project)
    registry.sync_versions(db, pipelines)
    cycle = lambda: runner.run_cycle(pipelines, con, db, None, run=dbt.run_one(project, con, db))  # noqa: E731
    cycle()
    revenue = con.execute("SELECT sum(amount) FROM ds_test.orders").fetchone()[0]
    psql("ALTER TABLE ds_test.raw_payments RENAME COLUMN amount TO total_amount")  # the loader renames a column
    assert cycle()["raw_payments"] == "failed"
    incidents.sync(db)
    tools.remediate(db, con, pipelines, rules_fixer.fix, "rules")
    assert incidents.state(db, 1) == "TESTED", db.execute("SELECT explanation FROM incidents").fetchone()[0]
    deploy.step(project, con, db, None)
    db.execute("UPDATE approvals SET decision = 'approved', decided_by = 'Asha' WHERE decision IS NULL")
    db.commit()
    deploy.step(project, con, db, None)
    assert incidents.state(db, 1) == "RESOLVED"
    assert '"total_amount" AS "amount"' in (project / "models/staging/stg_payments.sql").read_text()
    assert con.execute("SELECT sum(amount) FROM ds_test.orders").fetchone()[0] == revenue


def test_a_raw_table_read_by_two_models_is_fixed_in_both(shop):
    from datasentinel import deploy, incidents, rules_fixer, tools
    project, con, db = shop
    (project / "models/payment_totals.sql").write_text(
        "{{ config(materialized='table') }}\nselect payment_method, sum(amount) / 100 as total from {{ ref('raw_payments') }} group by 1\n")
    dbt.dbt(project, "build", "--exclude", "resource_type:seed")
    dbt.onboard(project, con)
    pipelines = dbt.load(project)
    registry.sync_versions(db, pipelines)
    cycle = lambda: runner.run_cycle(pipelines, con, db, None, run=dbt.run_one(project, con, db))  # noqa: E731
    cycle()
    totals = con.execute("SELECT * FROM ds_test.payment_totals ORDER BY payment_method").fetchall()
    psql("ALTER TABLE ds_test.raw_payments RENAME COLUMN amount TO total_amount")
    cycle()
    incidents.sync(db)
    tools.remediate(db, con, pipelines, rules_fixer.fix, "rules")
    patch = json.loads(db.execute("SELECT patch_json FROM fixes WHERE submitted").fetchone()[0])
    assert {patch["pipeline"], *patch["also"]} == {"stg_payments", "payment_totals"}
    deploy.step(project, con, db, None)
    db.execute("UPDATE approvals SET decision = 'approved', decided_by = 'Asha' WHERE decision IS NULL")
    db.commit()
    deploy.step(project, con, db, None)
    assert incidents.state(db, 1) == "RESOLVED", db.execute("SELECT detail_json FROM incident_events ORDER BY rowid DESC").fetchone()[0]
    assert con.execute("SELECT * FROM ds_test.payment_totals ORDER BY payment_method").fetchall() == totals
    assert "materialized='table'" in (project / "models/payment_totals.sql").read_text()  # the customer's settings survive


def test_rewriting_a_model_keeps_its_config_and_refuses_incremental_ones():
    from datasentinel import patches
    file = "{{ config(\n  materialized='table',\n  tags=['a (b)']) }}\nselect * from {{ ref('raw') }}\n"
    pipelines = {"raw": {"target": "s.raw"}, "m": {"target": "s.m", "_yaml": file, "_dialect": "postgres"}}
    new = dbt.model_sql("select a from s.raw", pipelines, "m")
    assert new.startswith("{{ config(\n  materialized='table',\n  tags=['a (b)']) }}\n") and "{{ ref('raw') }}" in new
    with pytest.raises(patches.PatchError, match="template"):  # from a source value, say: dbt would run it with its login
        dbt.model_sql("""select a, '{{ run_query("drop schema s cascade") }}' as note from s.raw""", pipelines, "m")
    pipelines["m"]["_yaml"] = "select * from {{ ref('raw') }} {% if is_incremental() %} where a > 1 {% endif %}"
    with pytest.raises(patches.PatchError, match="incremental"):
        dbt.model_sql("select a from s.raw", pipelines, "m")


def test_a_bigquery_fix_is_written_back_as_bigquery_sql():
    """No warehouse needed: a fix the agent writes in DuckDB SQL becomes a BigQuery model file reading its inputs with ref()."""
    pipelines = {"stg_invoices": {"target": "billing.stg_invoices", "_yaml": "{{ config(materialized='table') }}\nselect 1", "_dialect": "bigquery"},
                 "raw_invoices": {"target": "billing.raw_invoices", "_dialect": "bigquery"}}
    fix = "SELECT invoice_id, make_timestamp(CAST(issued_at AS BIGINT) * 1000) AS issued_at FROM billing.raw_invoices AS r"
    model = dbt.model_sql(fix, pipelines, "stg_invoices")
    assert model.startswith("{{ config(materialized='table') }}") and "{{ ref('raw_invoices') }}" in model
    assert "TIMESTAMP_MICROS(CAST(issued_at AS INT64) * 1000)" in model  # BigQuery's function, not DuckDB's
    shimmed = dbt.shim("SELECT amount FROM billing.raw_invoices", "billing.raw_invoices", "SELECT total AS amount FROM billing.raw_invoices", pipelines["stg_invoices"])
    assert "total AS amount" in shimmed and "`" not in shimmed  # stays DuckDB SQL until it is written as a model


def test_a_nested_field_of_a_dbt_seed_is_read_by_its_path(tmp_path):
    """No warehouse needed: money.amount in a seed table is "money"."amount", not one column called "money.amount"."""
    from datasentinel import detector, rules_fixer, tools
    con, db = duckdb.connect(), store.connect(tmp_path / "state.db")
    con.execute("CREATE SCHEMA s; CREATE TABLE s.raw AS SELECT 1 AS id, {'amount': 2.5::DOUBLE} AS money")
    run = db.execute("INSERT INTO runs (pipeline, version, status, started_at) VALUES ('raw', 1, 'failed', ?)", (store.now(),)).lastrowid
    db.execute("INSERT INTO schema_snapshots (run_id, pipeline, schema_json) VALUES (?, 'raw', ?)", (run, json.dumps(detector.schema(con, "s.raw"))))
    pipelines = {"raw": {"target": "s.raw", "_dbt": "seed", "contract": {"columns": {"id": {"type": "INTEGER"}, "amount": {"type": "DOUBLE"}}}}}
    diff = tools.get_schema_diff(tools.Context(0, "raw", pipelines, con, db), "raw")
    assert diff["read_as"]["money.amount"] == '"money"."amount"'
    exprs, unmapped, _ = rules_fixer.build_mapping(pipelines["raw"]["contract"]["columns"], diff["diff"], diff["observed"], diff["read_as"], {})
    assert not unmapped and con.execute(f"SELECT {exprs['amount']} FROM s.raw").fetchone()[0] == 2.5
    # after the fix is deployed, the nested shape becomes the raw table's contract and its checks must still run
    contract = {"columns": {"id": {"type": "INTEGER"}, "money.amount": {"type": "DOUBLE", "not_null": True}}, "unique": ["money.amount"]}
    _, results = detector.check(con, db, {"id": "raw", "contract": contract}, "s.raw")
    assert all(r["passed"] for r in results), results
