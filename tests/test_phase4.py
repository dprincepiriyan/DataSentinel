import json

import duckdb
import pytest

from datasentinel import incidents, patches, registry, rules_fixer, sandbox, tools
from demo import mock_sources
from tests.test_phase1 import cycle, env  # noqa: F401  (env is a fixture)
from tests.test_phase2 import reset_breaks  # noqa: F401  (autouse fixture)


def break_and_remediate(env, *breaks):
    path, db, con = env
    cycle(env)
    mock_sources.broken.update(breaks)
    cycle(env)
    incidents.sync(db)
    tools.remediate(db, con, registry.load(path / "pipelines"), rules_fixer.fix, "rules")
    return {r["root_pipeline"]: dict(r) for r in db.execute("SELECT * FROM incidents")}


def context(env, root):
    path, db, con = env
    inc = db.execute("SELECT id FROM incidents WHERE root_pipeline = ?", (root,)).fetchone()
    return tools.Context(inc["id"], root, registry.load(path / "pipelines"), con, db)


@pytest.mark.parametrize("break_name, root", [("rename_field", "raw_payments"), ("nest_fields", "raw_orders"), ("type_change", "raw_orders")])
def test_rules_fix_schema_changes(env, break_name, root):
    _, db, con = env
    inc = break_and_remediate(env, break_name)[root]
    assert inc["state"] == "TESTED" and inc["cause"] == "schema_change"
    fix = db.execute("SELECT * FROM fixes WHERE incident_id = ?", (inc["id"],)).fetchone()
    assert fix["passed"] and fix["submitted"] and fix["source"] == "rules"
    sandbox_report = json.loads(fix["sandbox_json"])
    assert len(sandbox_report["pipelines"]) > 1 and all(p["passed"] for p in sandbox_report["pipelines"])  # downstream ran too
    # nothing is deployed: the breaker stays open and the warehouse is untouched
    assert db.execute("SELECT closed_at FROM breakers WHERE root_pipeline = ?", (root,)).fetchone()[0] is None
    table = root.removeprefix("raw_")
    assert con.execute(f"SELECT count(*) FROM raw.{table}").fetchone()[0] == len(mock_sources.dataset()[table])
    assert "total_amount" not in dict(con.execute(f"SELECT column_name, 1 FROM (DESCRIBE raw.{table})").fetchall())


@pytest.mark.parametrize("new_field", [lambda v: {"payment.amount": v}, lambda v: {"payment": {"amount": v}}])
def test_dotted_and_nested_names_are_told_apart(env, monkeypatch, new_field):
    monkeypatch.setitem(mock_sources.BREAKS, "dot", ("payments", lambda rs: [
        {**{k: v for k, v in r.items() if k != "amount"}, **new_field(r["amount"])} for r in rs]))
    assert break_and_remediate(env, "dot")["raw_payments"]["state"] == "TESTED"
    profiles = tools.get_profiles(context(env, "raw_payments"))
    assert profiles["quarantined"]["payment.amount"]["max"] == profiles["last_good"]["amount"]["max"]


def test_type_change_fix_restores_exact_timestamps(env):
    _, db, con = env
    break_and_remediate(env, "type_change")
    sql = json.loads(db.execute("SELECT patch_json FROM fixes").fetchone()[0])["transform"]
    batch = db.execute("SELECT batch_path FROM runs WHERE pipeline = 'raw_orders' AND status = 'failed'").fetchone()[0]
    ws = sandbox.workspace(con, {"source": f"'{batch}'"})
    fixed = dict(ws.execute(f"SELECT order_id, created_at FROM ({sql})").fetchall())
    assert fixed == dict(con.execute("SELECT order_id, created_at FROM raw.orders").fetchall())


@pytest.mark.parametrize("break_name, root, cause", [
    ("drop_column", "raw_order_items", "schema_change"),
    ("cents", "raw_payments", "bad_values"),
    ("null_spike", "raw_orders", "bad_values"),
    ("duplicates", "raw_orders", "bad_values"),
    ("volume_drop", "raw_orders", "volume_anomaly"),
    ("empty", "raw_shipments", "source_outage"),
    ("currency_case", "fct_orders", "volume_anomaly"),
])
def test_rules_escalate_what_they_cannot_fix(env, break_name, root, cause):
    inc = break_and_remediate(env, break_name)[root]
    assert inc["state"] == "ESCALATED" and inc["cause"] == cause and inc["explanation"]


def test_incident_resolves_when_source_recovers(env):
    _, db, _ = env
    inc = break_and_remediate(env, "rename_field")["raw_payments"]
    mock_sources.broken.clear()
    cycle(env)
    incidents.sync(db)
    assert incidents.state(db, inc["id"]) == "RESOLVED"
    states = [r[0] for r in db.execute("SELECT to_state FROM incident_events WHERE incident_id = ? ORDER BY rowid", (inc["id"],))]
    assert states == ["DETECTED", "IMPACT_ASSESSED", "REMEDIATING", "TESTED", "RESOLVED"]


def test_submit_fix_requires_a_passing_sandbox_run(env):
    _, db, _ = env
    cycle(env)
    mock_sources.broken.add("cents")
    cycle(env)
    incidents.sync(db)
    ctx = context(env, "raw_payments")
    with pytest.raises(tools.ToolError, match="not being remediated"):
        tools.escalate(ctx, "too early")
    incidents.transition(db, ctx.incident_id, "REMEDIATING")
    untested = {"pipeline": "raw_payments", "transform": "SELECT * FROM source"}
    with pytest.raises(tools.ToolError, match="has not passed"):
        tools.submit_fix(ctx, untested, "bad_values", 0.9, "x")
    report = tools.run_sandbox(ctx, untested)  # the cents batch still fails its mean check
    assert not report["passed"] and "mean:amount" in report["pipelines"][0]["failures"][0]
    with pytest.raises(tools.ToolError, match="has not passed"):
        tools.submit_fix(ctx, untested, "bad_values", 0.9, "x")

    fixed = {"pipeline": "raw_payments", "transform": "SELECT * REPLACE (amount / 100 AS amount) FROM source"}
    assert tools.run_sandbox(ctx, fixed)["passed"]
    assert tools.submit_fix(ctx, fixed, "bad_values", 0.9, "amounts arrived in cents")["accepted"]
    with pytest.raises(tools.ToolError, match="not being remediated"):
        tools.escalate(ctx, "too late")


def test_sandbox_catches_a_patch_that_breaks_downstream(env):
    break_and_remediate(env, "currency_case")
    ctx = context(env, "fct_orders")
    sql = ctx.pipelines["fct_orders"]["transform"].replace("JOIN staging.fx_rates fx USING (currency)",
                                                           "JOIN staging.fx_rates fx ON upper(o.currency) = fx.currency")
    good = tools.run_sandbox(ctx, {"pipeline": "fct_orders", "transform": sql})
    assert good["passed"], good
    wrong = sql.replace("any_value(fx.rate_to_usd)", "any_value(fx.rate_to_usd) * 100")
    report = tools.run_sandbox(ctx, {"pipeline": "fct_orders", "transform": wrong})
    assert not report["passed"]


@pytest.mark.parametrize("transform, message", [
    ("SELECT * FROM read_text('/etc/passwd')", "may only read"),
    ("SELECT * FROM '/etc/passwd'", "may only read"),
    ("SELECT getenv('HOME') AS x, * FROM source", "getenv"),
    ("SELECT pg_read_file('/etc/passwd') AS x, * FROM source", "pg_read_file"),  # dbt builds fixes in the warehouse
    ("SELECT * FROM source WHERE query_to_xml('DROP TABLE raw.payments', true, true, '') IS NULL", "query_to_xml"),
    ("SELECT * FROM source; DROP TABLE raw.payments", "single SELECT"),
    ("DELETE FROM raw.payments", "single SELECT"),
    ("SELECT * FROM staging.payments", "may only read"),
    ("SELEC * FROM source", "parse"),
])
def test_patch_validation_rejects_unsafe_sql(env, transform, message):
    pipelines = registry.load(env[0] / "pipelines")
    with pytest.raises(patches.PatchError, match=message):
        patches.validate({"pipeline": "raw_payments", "transform": transform}, "raw_payments", pipelines)


def test_patch_validation_rejects_other_pipelines_and_extra_keys(env):
    pipelines = registry.load(env[0] / "pipelines")
    with pytest.raises(patches.PatchError, match="only the incident's pipeline"):
        patches.validate({"pipeline": "raw_orders", "transform": "SELECT * FROM source"}, "raw_payments", pipelines)
    with pytest.raises(patches.PatchError, match="nothing else"):
        patches.validate({"pipeline": "raw_payments", "transform": "SELECT * FROM source", "contract": {}}, "raw_payments", pipelines)


def test_workspace_has_no_file_access():
    ws = sandbox.workspace(duckdb.connect(), {})
    for sql in ["SELECT * FROM read_text('/etc/passwd')", "SELECT getenv('HOME')", "SET enable_external_access = true"]:
        with pytest.raises(duckdb.Error):
            ws.execute(sql)


def test_query_sample_reads_copies_only(env):
    break_and_remediate(env, "nest_fields")
    ctx = context(env, "raw_orders")
    sample = tools.query_sample(ctx, 'SELECT "order".id AS id FROM quarantined')
    assert sample["columns"] == ["id"] and len(sample["rows"]) == tools.SAMPLE_LIMIT
    assert tools.query_sample(ctx, "SELECT count(*) AS n FROM last_good")["rows"] == [[len(mock_sources.dataset()["orders"])]]
    assert tools.query_sample(ctx, "SELECT count(*) FROM source") == tools.query_sample(ctx, "SELECT count(*) FROM quarantined")
    for bad in ["DROP TABLE last_good", "SELECT * FROM read_text('/etc/passwd')"]:
        with pytest.raises(tools.ToolError):
            tools.query_sample(ctx, bad)


def test_runaway_sql_is_stopped(env, monkeypatch):
    break_and_remediate(env, "cents")
    ctx = context(env, "raw_payments")
    monkeypatch.setattr(sandbox, "QUERY_SECONDS", 1)
    joins = "source a, source b, source c, source d WHERE a.amount < b.amount + c.amount - d.amount"
    with pytest.raises(tools.ToolError, match="stopped after 1 seconds"):
        tools.query_sample(ctx, f"SELECT count(*) FROM {joins}")
    assert tools.query_sample(ctx, "SELECT 1 AS x")["rows"] == [[1]]  # the copy still works afterwards
    report = tools.run_sandbox(ctx, {"pipeline": "raw_payments", "transform": f"SELECT a.* FROM {joins}"})
    assert not report["passed"] and "stopped after" in report["pipelines"][0]["failures"][0]


def test_incidents_can_be_handled_one_at_a_time(env):
    path, db, con = env
    cycle(env)
    mock_sources.broken.update(["rename_field", "empty"])
    cycle(env)
    incidents.sync(db)
    handled = [tools.remediate(db, con, registry.load(path / "pipelines"), rules_fixer.fix, "rules", limit=1) for _ in range(3)]
    assert [len(h) for h in handled] == [1, 1, 0] and handled[0] != handled[1]


def test_crashing_fixer_escalates_instead_of_crashing(env):
    path, db, con = env
    cycle(env)
    mock_sources.broken.add("cents")
    cycle(env)
    incidents.sync(db)
    tools.remediate(db, con, registry.load(path / "pipelines"), lambda ctx: 1 / 0, "rules")
    inc = db.execute("SELECT * FROM incidents").fetchone()
    assert inc["state"] == "ESCALATED" and "ZeroDivisionError" in inc["explanation"]


def test_constant_fills_the_pipeline_already_had_are_allowed(env):
    pipelines = registry.load(env[0] / "pipelines")
    sql = pipelines["customer_360"]["transform"]
    assert "coalesce(sum(o.amount_usd), 0)" in sql
    patches.validate({"pipeline": "customer_360", "transform": sql.replace("c.tier", "upper(c.tier) AS tier", 1)}, "customer_360", pipelines)
    with pytest.raises(patches.PatchError, match="made-up value"):  # a new one is refused, also downstream of raw data
        patches.validate({"pipeline": "customer_360", "transform": sql.replace("c.region", "coalesce(c.region, 'eu') AS region", 1)}, "customer_360", pipelines)
