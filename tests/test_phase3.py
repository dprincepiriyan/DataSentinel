import json

import pytest

from datasentinel import lineage, registry
from demo import mock_sources
from tests.test_phase1 import cycle, env  # noqa: F401  (env is a fixture)
from tests.test_phase2 import reset_breaks  # noqa: F401  (autouse fixture)


def open_breakers(db):
    return {r["root_pipeline"]: json.loads(r["impact_json"]) for r in db.execute("SELECT * FROM breakers WHERE closed_at IS NULL")}


def test_downstream_is_transitive_and_ordered(env):
    pipelines = registry.load(env[0] / "pipelines")
    down = lineage.downstream(pipelines, "raw_fx_rates")
    assert down.index("stg_fx_rates") < down.index("fct_orders") < down.index("customer_360") < down.index("customer_ltv_eu")
    assert "inventory_health" not in down and "raw_fx_rates" not in down
    assert lineage.downstream(pipelines, "revenue_daily_eu") == []


def test_column_lineage_includes_join_and_filter_columns(env):
    cycle(env)
    pipelines = registry.load(env[0] / "pipelines")
    edges = lineage.column_edges(pipelines["fct_orders"], lineage.warehouse_schema(env[2]))
    assert {"staging.order_items.unit_price", "staging.fx_rates.rate_to_usd"} <= edges["marts.fct_orders.amount_usd"]
    assert "staging.fx_rates.currency" in edges["marts.fct_orders.region"]  # join key: changes which rows exist
    assert "staging.order_items.unit_price" not in edges["marts.fct_orders.region"]


def test_impact_of_renamed_column_is_column_precise(env):
    _, db, _ = env
    cycle(env)
    mock_sources.broken.add("rename_field")
    results = cycle(env)
    report = open_breakers(db)["raw_payments"]
    assert report["columns"] == ["amount"]
    assert [p["id"] for p in report["pipelines"]] == ["stg_payments", "payment_reconciliation"]
    assert results["stg_payments"] == results["payment_reconciliation"] == "paused"
    assert {"staging.payments.amount", "marts.payment_reconciliation.paid", "marts.payment_reconciliation.mismatch"} <= set(report["columns_at_risk"])
    assert "marts.payment_reconciliation.refunded" not in report["columns_at_risk"]
    assert report["owners"] == ["finance-team"] and report["lineage_unknown"] == []


def test_breaker_stays_open_until_root_recovers(env):
    _, db, _ = env
    cycle(env)
    mock_sources.broken.add("nest_fields")
    for _ in range(2):
        results = cycle(env)
        assert results["raw_orders"] == "failed" and results["fct_orders"] == results["revenue_daily_eu"] == "paused"
    assert db.execute("SELECT count(*) FROM breakers WHERE root_pipeline = 'raw_orders'").fetchone()[0] == 1
    reason = db.execute("SELECT error FROM runs WHERE pipeline = 'fct_orders' ORDER BY id DESC LIMIT 1").fetchone()[0]
    assert reason == "circuit breaker open: upstream raw_orders failed"

    mock_sources.broken.clear()
    assert set(cycle(env).values()) == {"success"}  # root recovers and its downstream runs in the same cycle
    assert open_breakers(db) == {}


def test_table_level_failure_puts_all_downstream_columns_at_risk(env):
    _, db, _ = env
    cycle(env)
    mock_sources.broken.add("currency_case")
    cycle(env)
    report = open_breakers(db)["fct_orders"]
    assert report["columns"] is None
    assert "marts.revenue_daily_eu.revenue_usd" in report["columns_at_risk"]
    assert "marts.customer_ltv_na.avg_lifetime_usd" in report["columns_at_risk"]
    high = {p["id"] for p in report["pipelines"] if p["criticality"] == "high"}
    assert high == {"revenue_daily", "payment_reconciliation"}


def test_first_ever_run_failure_still_opens_breaker(env):
    _, db, _ = env
    mock_sources.broken.add("empty")
    results = cycle(env)
    assert results["raw_shipments"] == "failed" and results["shipment_sla"] == "paused"
    report = open_breakers(db)["raw_shipments"]
    assert report["lineage_unknown"] == [p["id"] for p in report["pipelines"]]  # nothing built yet, so all unknown
    assert len(report["pipelines"]) == 7  # stg_shipments, shipment_sla, 5 regional SLAs


@pytest.mark.parametrize("pid", ["fct_orders", "payment_reconciliation", "top_products_apac", "customer_360"])
def test_every_output_column_has_lineage(env, pid):
    cycle(env)
    pipelines = registry.load(env[0] / "pipelines")
    edges = lineage.column_edges(pipelines[pid], lineage.warehouse_schema(env[2]))
    assert edges and all(sources for sources in edges.values())
