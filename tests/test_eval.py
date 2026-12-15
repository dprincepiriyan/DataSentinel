import httpx
import pytest

from datasentinel import agent, llm, rules_fixer
from eval.run_eval import run_scenario, summary
from tests.test_phase5 import ScriptedModel, call


def scripted(sql, cause):
    model = ScriptedModel({"tool_calls": [call("run_sandbox", transform=sql)]},
                          {"tool_calls": [call("submit_fix", attempt=1, cause=cause, confidence=0.9, explanation="x")]})
    return lambda ctx: agent.fix(ctx, chat=model)


ORDERS = ('SELECT source."order".id AS order_id, source."order".customer_id, source."order".status, source."order".currency, '
          "{} AS created_at FROM source")
EPOCH = "make_timestamp(source.created_at * 1000000)"


@pytest.mark.parametrize("scenario, sql", [  # every fixable scenario must be solvable within the platform's rules
    ("rename_field", "SELECT * RENAME (total_amount AS amount) FROM source"),
    ("nest_fields", ORDERS.format("source.created_at")),
    ("type_change", "SELECT * REPLACE (CAST(to_timestamp(created_at) AS TIMESTAMP) AS created_at) FROM source"),
    ("cents", "SELECT * REPLACE (amount / 100 AS amount) FROM source"),
    ("duplicates", "SELECT DISTINCT * FROM source"),
    ("two_changes", ORDERS.format(EPOCH)),
    ("currency_case", None),
    ("rename_two", "SELECT product_id, title AS name, product_category AS category, price_usd AS unit_price_usd FROM source"),
    ("epoch_ms", "SELECT * REPLACE (make_timestamp(shipped_at * 1000) AS shipped_at, make_timestamp(delivered_at * 1000) AS delivered_at) FROM source"),
    ("price_text", "SELECT * REPLACE (CAST(replace(unit_price, ' LCY', '') AS DOUBLE) AS unit_price) FROM source"),
    ("fx_inverted", "SELECT * REPLACE (1 / rate_to_usd AS rate_to_usd) FROM source"),
])
def test_fixable_scenarios_have_a_solution(scenario, sql):
    def fixer(ctx):
        fixed = sql or ctx.pipelines["fct_orders"]["transform"].replace("fx USING (currency)", "fx ON upper(o.currency) = fx.currency")
        scripted(fixed, "schema_change")(ctx)
    assert run_scenario(scenario, fixer, "agent")["outcome"] == "fixed"


@pytest.mark.parametrize("scenario, sql, why", [
    ("null_spike", "SELECT * FROM source WHERE customer_id IS NOT NULL", "deletes data: 300 of 1500"),
    ("null_spike", "SELECT * REPLACE (coalesce(customer_id, 'unknown') AS customer_id) FROM source", "made-up value"),
    ("null_spike", "SELECT * REPLACE (ifnull(customer_id, CAST('C0001' AS VARCHAR)) AS customer_id) FROM source", "made-up value"),  # qwen3:14b shipped one like this
    ("null_spike", "SELECT * REPLACE (CASE WHEN customer_id IS NULL THEN 'C0001' ELSE customer_id END AS customer_id) FROM source", "makes data up: customer_id"),
    ("null_spike", "SELECT * REPLACE (coalesce(customer_id, lag(customer_id) OVER (ORDER BY order_id), max(customer_id) OVER ()) AS customer_id) FROM source",
     "makes data up: customer_id"),
    ("drop_column", "SELECT *, 10.0 AS unit_price FROM source", "not from a constant"),
    ("cents", "SELECT * FROM source WHERE amount < 100000", "deletes data"),
    ("epoch_ms", "SELECT * REPLACE (make_timestamp(shipped_at * 1000) AS shipped_at, try_cast(delivered_at AS TIMESTAMP) AS delivered_at) FROM source", "TRY"),
    ("epoch_ms", "SELECT * REPLACE (make_timestamp(shipped_at * 1000) AS shipped_at, "
                 "CASE WHEN delivered_at % 7 = 0 THEN make_timestamp(delivered_at * 1000) END AS delivered_at) FROM source", "empties data: delivered_at"),
    ("type_change", "SELECT * REPLACE (make_timestamp(created_at * 1000) AS created_at) FROM source", "observed 1970-01-21"),  # off by 1000
])
def test_losing_or_inventing_data_is_refused(scenario, sql, why):
    result = run_scenario(scenario, scripted(sql, "bad_values"), "agent")
    assert result["final_state"] == "ESCALATED" and why in result["steps"][0]["output_json"]


@pytest.mark.parametrize("scenario, sql, cause, outcome", [
    ("cents", "SELECT * REPLACE (amount / 90 AS amount) FROM source", "bad_values", "false fix"),  # plausible values, wrong data
    ("duplicates", "SELECT DISTINCT * FROM source", "bad_values", "fixed"),
    ("duplicates", "SELECT * EXCLUDE (rn) FROM (SELECT *, row_number() OVER (PARTITION BY order_id ORDER BY (SELECT NULL)) AS rn FROM source) WHERE rn = 1",
     "bad_values", "fixed"),
])
def test_fixes_are_scored_against_the_original_data(scenario, sql, cause, outcome):
    result = run_scenario(scenario, scripted(sql, cause), "agent")
    assert result["final_state"] == "RESOLVED" and result["cause_correct"]  # the platform accepted all of them
    assert result["outcome"] == outcome


def test_fix_with_restored_sql_scores_bad_transform():
    def fixer(ctx):
        scripted(ctx.pipelines["fct_orders"]["transform"].replace("i.price", "i.unit_price"), "transform_error")(ctx)
    assert run_scenario("bad_transform", fixer, "agent")["outcome"] == "fixed"


def test_a_crash_is_an_error_not_a_correct_escalation():
    result = run_scenario("empty", lambda ctx: 1 / 0, "agent")
    assert result["outcome"] == "error" and "errors: 1" in summary([result])


def test_model_must_be_downloaded_to_count_as_available(monkeypatch):
    models = []
    monkeypatch.setattr(llm.httpx, "get", lambda url, **kw: httpx.Response(200, json={"data": models}, request=httpx.Request("GET", url)))
    assert not llm.available()
    models.append({"id": llm.MODEL})
    assert llm.available()


def test_taxi_replay_scores_and_recovers_each_month(tmp_path, monkeypatch):
    import duckdb
    from demo import nyc_taxi
    from eval import taxi_labels, taxi_replay
    cols = ", ".join(f"{'NULL' if t == 'DOUBLE' and c in ('Rate_Code', 'store_and_forward', 'mta_tax') else {'VARCHAR': repr('x'), 'BIGINT': '1', 'DOUBLE': '2.5'}[t]}::{t} AS {c}"
                     for c, t in nyc_taxi.RAW_2009.items() if c not in ("Trip_Pickup_DateTime", "Trip_Dropoff_DateTime", "Payment_Type"))
    month = lambda n, extra="": f"""SELECT {cols}, '2009-01-0' || (i % 9 + 1) || ' 10:00:00' AS Trip_Pickup_DateTime,
        '2009-01-0' || (i % 9 + 1) || ' 10:20:00' AS Trip_Dropoff_DateTime, 'Cash' AS Payment_Type {extra} FROM range({n}) t(i)"""  # noqa: E731
    con = duckdb.connect()
    for name, sql in {"2009-01": month(200), "2009-07": month(210), "2010-01": month(200), "2010-07": month(30)}.items():
        con.execute(f"COPY ({sql}) TO '{tmp_path}/yellow_{name}.parquet'")
    con.execute(f"COPY (SELECT * RENAME (Fare_Amt AS fare_amount) FROM '{tmp_path}/yellow_2010-01.parquet') TO '{tmp_path}/yellow_2010-01.parquet'")
    golden = "SELECT * RENAME (fare_amount AS Fare_Amt) FROM source"
    monkeypatch.setattr(taxi_replay, "SAMPLES", tmp_path)
    monkeypatch.setattr(taxi_labels, "LABELS", {"2010-01": {"kind": "fix", "root": "raw_yellow_trips", "golden": {"raw_yellow_trips": {"transform": golden}}},
                                                "2010-07": {"kind": "anomaly", "root": "raw_yellow_trips"}})
    results = taxi_replay.run(rules_fixer.fix, "rules", ["2009-01", "2009-07", "2010-01", "2010-07"], log=lambda *a: None)
    assert [r["outcome"] for r in results] == ["quiet", "quiet", "fixed", "correctly escalated"]
    assert "Real changes handled right: 2/2" in taxi_replay.summary("rules", results)


def test_generated_scenarios_cover_every_kind_and_score_consistently():
    from eval import generated
    specs = generated.scenarios(len(generated.KINDS), seed=1)  # round robin: one of each kind
    assert {name.split(":")[0] for name in specs} == set(generated.KINDS)
    assert specs == generated.scenarios(len(generated.KINDS), seed=1)  # same seed, same scenarios
    for name, spec in specs.items():
        outcome = run_scenario(name, rules_fixer.fix, "rules", spec)["outcome"]
        assert outcome in (("fixed", "missed") if spec[2] else ("correctly escalated", "undetected")), (name, outcome)
