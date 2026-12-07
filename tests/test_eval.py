import httpx
import pytest

from datasentinel import agent, llm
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
    ("null_spike", "SELECT * REPLACE (coalesce(customer_id, 'unknown') AS customer_id) FROM source", "made-up constant"),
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
