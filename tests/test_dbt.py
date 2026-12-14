"""Customer B: a real dbt project on Postgres. Needs the Postgres container and dbt (see demo/jaffle_shop/README.md);
skipped without them. Works in its own schema on a copy of the project, so the demo data is never touched."""
import json
import os
import shutil
import subprocess
from pathlib import Path

import pytest

from datasentinel import dbt, lineage, registry, runner, store

DBT = Path(".venv-dbt/bin/dbt")
DSN = "host=localhost port=5432 dbname=shop user=postgres password=datasentinel"


def psql(sql):
    subprocess.run(["docker", "exec", "datasentinel-pg", "psql", "-U", "postgres", "-d", "shop", "-qc", sql], check=True, capture_output=True)


@pytest.fixture
def shop(tmp_path, monkeypatch):
    try:
        psql("SELECT 1")
    except (OSError, subprocess.CalledProcessError):
        pytest.skip("the Postgres container is not running")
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
    as_is = dbt.sandbox_run(project, pipelines, con, db, "stg_payments", sql)
    assert not as_is["passed"] and "mean:amount" in as_is["pipelines"][0]["failures"][0]
    fixed = dbt.sandbox_run(project, pipelines, con, db, "stg_payments", sql.replace("amount / 100 as amount", "amount / 10000 as amount"))
    assert fixed["passed"] and {e["id"] for e in fixed["pipelines"]} == {"stg_payments", "customers", "orders"}
    assert "amount" in fixed["pipelines"][0]["profile"]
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
    diff = TestClient(api.app, base_url="http://localhost").get("/api/incidents/1").json()["approval"]["diff"]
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
