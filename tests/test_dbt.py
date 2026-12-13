"""Customer B: a real dbt project on Postgres. Needs the Postgres container and dbt (see demo/jaffle_shop/README.md);
skipped without them. Works in its own schema on a copy of the project, so the demo data is never touched."""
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
    psql("DROP SCHEMA IF EXISTS ds_test CASCADE")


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
