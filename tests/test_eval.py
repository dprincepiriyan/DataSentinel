import httpx
import pytest

from datasentinel import agent, llm
from eval.run_eval import run_scenario, summary
from tests.test_phase5 import ScriptedModel, call


def scripted(sql, cause):
    model = ScriptedModel({"tool_calls": [call("run_sandbox", transform=sql)]},
                          {"tool_calls": [call("submit_fix", attempt=1, cause=cause, confidence=0.9, explanation="x")]})
    return lambda ctx: agent.fix(ctx, chat=model)


@pytest.mark.parametrize("scenario, sql, cause, outcome", [
    ("cents", "SELECT * REPLACE (amount / 100 AS amount) FROM source", "bad_values", "fixed"),
    ("cents", "SELECT * REPLACE (amount / 90 AS amount) FROM source", "bad_values", "false fix"),  # plausible values, wrong data
    ("duplicates", "SELECT DISTINCT * FROM source", "bad_values", "fixed"),
    ("null_spike", "SELECT * FROM source WHERE customer_id IS NOT NULL", "bad_values", "false fix"),  # passes checks by losing orders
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
