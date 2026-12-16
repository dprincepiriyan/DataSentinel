import json

import duckdb
import pytest

from datasentinel import detector, registry, store
from demo import mock_sources
from tests.test_phase1 import cycle, env  # noqa: F401  (env is a fixture)


@pytest.fixture(autouse=True)
def reset_breaks():
    mock_sources.broken.clear()
    yield
    mock_sources.broken.clear()


def failed_checks(db, pipeline):
    return {r[0] for r in db.execute(
        """SELECT c.check_name FROM check_results c
           WHERE c.run_id = (SELECT max(id) FROM runs WHERE pipeline = ?) AND NOT c.passed""", (pipeline,))}


def test_repeated_good_cycles_stay_green(env):
    for _ in range(3):
        assert set(cycle(env).values()) == {"success"}


@pytest.mark.parametrize("break_name, pipeline, check", [
    ("rename_field", "raw_payments", "schema"),
    ("nest_fields", "raw_orders", "schema"),
    ("type_change", "raw_orders", "schema"),
    ("drop_column", "raw_order_items", "schema"),
    ("cents", "raw_payments", "mean:amount"),
    ("empty", "raw_shipments", "row_count"),
    ("duplicates", "raw_orders", "unique:order_id"),
    ("null_spike", "raw_orders", "not_null:customer_id"),
    ("volume_drop", "raw_orders", "volume"),
    ("currency_case", "fct_orders", "row_count"),
])
def test_break_is_detected_and_quarantined(env, break_name, pipeline, check):
    _, db, con = env
    cycle(env)
    target = registry.load(env[0] / "pipelines")[pipeline]["target"]
    good_rows = con.execute(f"SELECT count(*) FROM {target}").fetchone()[0]

    mock_sources.broken.add(break_name)
    results = cycle(env)

    assert results[pipeline] == "failed"
    assert check in failed_checks(db, pipeline)
    error = db.execute("SELECT error FROM runs WHERE pipeline = ? ORDER BY id DESC LIMIT 1", (pipeline,)).fetchone()[0]
    assert error.startswith("quarantined:")
    assert con.execute(f"SELECT count(*) FROM {target}").fetchone()[0] == good_rows  # target untouched
    con.execute(f"SELECT * FROM quarantine.{pipeline}")  # bad output kept for inspection


def test_schema_diff_is_readable_for_an_api_restructure(env):
    _, db, _ = env
    cycle(env)
    mock_sources.broken.add("nest_fields")
    cycle(env)
    error = db.execute("SELECT error FROM runs WHERE pipeline = 'raw_orders' ORDER BY id DESC LIMIT 1").fetchone()[0]
    assert "removed currency, customer_id, order_id, status" in error
    assert "order.id VARCHAR" in error and "order.customer_id VARCHAR" in error


def test_downstream_only_break_passes_upstream(env):
    cycle(env)
    mock_sources.broken.add("currency_case")
    results = cycle(env)
    assert results["raw_orders"] == results["stg_orders"] == "success"
    assert results["fct_orders"] == "failed" and results["revenue_daily_eu"] == "paused"


def test_recovers_once_source_is_fixed(env):
    cycle(env)
    mock_sources.broken.add("rename_field")
    assert cycle(env)["raw_payments"] == "failed"
    mock_sources.broken.clear()
    assert set(cycle(env).values()) == {"success"}


def test_schema_flattens_structs_and_quotes_hostile_names():
    con = duckdb.connect()
    con.execute("""CREATE TABLE t AS SELECT {'id': 'a', 'customer': {'id': 1}} AS "order", 2 AS "x""; DROP TABLE t; --" """)
    assert detector.schema(con, "t") == {"order.id": "VARCHAR", "order.customer.id": "INTEGER", 'x"; DROP TABLE t; --': "INTEGER"}
    diff = detector.diff_schema({"order_id": "VARCHAR", "n": "INTEGER"}, {"order.id": "VARCHAR", "n": "BIGINT"})
    assert diff == {"removed": ["order_id"], "added": {"order.id": "VARCHAR"}, "type_changed": {"n": ["INTEGER", "BIGINT"]}}


def test_history_lookup_uses_an_index():
    db, plans = store.connect(":memory:"), []
    db.set_trace_callback(plans.append)
    detector._history(db, "p", "volume")
    db.set_trace_callback(None)
    plan = " ".join(r["detail"] for r in db.execute("EXPLAIN QUERY PLAN " + plans[0]))
    assert "runs_pipeline" in plan and "SCAN" not in plan  # a scan makes every cycle slower as history grows


@pytest.mark.parametrize("value, passed", [(-10, True), (-20, True), (-40, False), (-1, False), (10, False)])
def test_drift_of_a_negative_average(monkeypatch, value, passed):
    monkeypatch.setattr(detector, "_history", lambda *args: [-10.0])
    assert detector._drift(None, "p", "mean:balance", value, detector.MEAN_BAND)["passed"] is passed


@pytest.mark.parametrize("value, passed", [(1372, True), (2500, True), (3500, False), (250, False)])
def test_volume_climbing_back_after_a_collapse_is_not_drift(monkeypatch, value, passed):
    monkeypatch.setattr(detector, "_history", lambda *args: [1300, 805, 566, 375, 254])  # newest first: the median is still 566
    assert detector._drift(None, "p", "volume", value, detector.VOLUME_BAND)["passed"] is passed


@pytest.mark.parametrize("tolls, passed", [([0] * 380 + [10] * 20, True), ([10] * 400, False), ([0] * 399 + [5000], False)])
def test_an_average_moved_by_a_few_rows_is_not_drift(tolls, passed):
    db, con = store.connect(":memory:"), duckdb.connect()
    p = {"id": "p", "contract": {"columns": {"tolls": {"type": "DOUBLE"}}}}
    run = db.execute("INSERT INTO runs (pipeline, version, status, started_at) VALUES ('p', 1, 'success', 'x')").lastrowid
    db.execute("INSERT INTO check_results (run_id, check_name, passed, observed, expected) VALUES (?, 'mean:tolls', 1, 0.15, '')", (run,))
    con.execute("CREATE TABLE t AS SELECT unnest(?::DOUBLE[]) AS tolls", [tolls])  # all three averages are above the limit of 0.45; the last is one corrupt value
    assert {r["check"]: r["passed"] for r in detector.check(con, db, p, "t")[1]}["mean:tolls"] is passed


def test_pipeline_without_contract_uses_last_good_schema(env):
    cycle(env)
    pipelines = registry.load(env[0] / "pipelines")
    pipelines["revenue_daily"]["transform"] = "SELECT CAST(created_at AS DATE) AS day FROM marts.fct_orders GROUP BY 1"
    assert cycle(env, pipelines)["revenue_daily"] == "failed"
    observed = env[1].execute(
        "SELECT observed FROM check_results WHERE check_name = 'schema' AND NOT passed").fetchone()[0]
    assert json.loads(observed)["removed"] == ["orders", "revenue_usd"]


def test_dates_moving_forward_on_a_rare_schedule_are_not_drift(tmp_path):
    from datasentinel import detector, store
    db = store.connect(tmp_path / "state.db")
    half_year = 182 * 86400
    for i in range(8):  # eight good runs, six months apart: a median of them would trail by two years
        run = db.execute("INSERT INTO runs (pipeline, version, status, started_at) VALUES ('p', 1, 'success', 'x')").lastrowid
        db.execute("INSERT INTO check_results (run_id, check_name, passed, observed, expected) VALUES (?, 'mean_date:d', 1, ?, '')",
                   (run, 1.3e9 + i * half_year))
    next_run = 1.3e9 + 8 * half_year
    assert detector._date_drift(db, "p", "mean_date:d", next_run)["passed"]
    assert not detector._date_drift(db, "p", "mean_date:d", 0.0)["passed"]  # dates read in the wrong unit land in 1970


def test_rows_unique_by_several_columns_together(tmp_path):
    import duckdb
    from datasentinel import detector, store
    db, con = store.connect(tmp_path / "state.db"), duckdb.connect()
    p = {"id": "inv", "contract": {"columns": {}, "unique": ["product_id", "warehouse"]}}
    con.execute("CREATE TABLE t AS SELECT * FROM (VALUES ('P1', 'WH-EU'), ('P1', 'WH-NA'), ('P2', 'WH-EU')) v(product_id, warehouse)")
    assert all(r["passed"] for r in detector.check(con, db, p, "t")[1] if r["check"].startswith("unique"))
    con.execute("INSERT INTO t VALUES ('P1', 'WH-EU')")
    (dup,) = [r for r in detector.check(con, db, p, "t")[1] if r["check"].startswith("unique")]
    assert dup == {"check": "unique:product_id+warehouse", "passed": False, "observed": "1 duplicates", "expected": "0 duplicates"}


@pytest.mark.parametrize("per_second", [1, 1_000, 1_000_000])
def test_dates_sent_as_numbers_are_read_in_the_right_unit(per_second):
    import duckdb
    from datetime import datetime
    from datasentinel import detector
    con = duckdb.connect()
    con.execute(f"CREATE TABLE t AS SELECT 1793493300::BIGINT * {per_second} AS c UNION ALL SELECT NULL")
    sql = detector.epoch_sql(con, "t", '"c"', "TIMESTAMP")
    assert con.execute(f"SELECT max({sql}), count({sql}) FROM t").fetchone() == (datetime(2026, 11, 1, 0, 35), 1)
    assert detector.epoch_sql(con, "(SELECT c FROM t WHERE c IS NULL)", "c", "DATE") is None  # an empty column says nothing
