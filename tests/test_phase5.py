import json

import httpx
import pytest

from datasentinel import agent, incidents, llm, registry, tools
from demo import mock_sources
from tests.test_phase1 import cycle, env  # noqa: F401  (env is a fixture)
from tests.test_phase2 import reset_breaks  # noqa: F401  (autouse fixture)


def call(name, **args):
    return {"id": f"call_{name}", "type": "function", "function": {"name": name, "arguments": json.dumps(args)}}


class ScriptedModel:
    """Stands in for the LLM: replies with the scripted messages in order and keeps what it was sent."""

    def __init__(self, *replies):
        self.replies, self.seen, self.offered = list(replies), [], []

    def __call__(self, messages, tool_schemas):
        self.seen.append(list(messages))
        self.offered.append(tool_schemas)
        reply = self.replies.pop(0) if self.replies else {"content": "thinking..."}
        return {"role": "assistant", **reply}, 100


def run_agent(env, break_name, model):
    path, db, con = env
    cycle(env)
    mock_sources.broken.add(break_name)
    cycle(env)
    incidents.sync(db)
    tools.remediate(db, con, registry.load(path / "pipelines"), lambda ctx: agent.fix(ctx, chat=model), "agent")
    inc = db.execute("SELECT * FROM incidents").fetchone()
    steps = db.execute("SELECT * FROM agent_steps WHERE incident_id = ? ORDER BY rowid", (inc["id"],)).fetchall()
    return inc, steps


def last_tool_result(model):
    return json.loads(model.seen[-1][-1]["content"])


def test_agent_retries_after_failed_sandbox_then_submits(env):
    model = ScriptedModel(
        {"tool_calls": [call("query_sample", sql="SELECT total_amount FROM quarantined LIMIT 3")]},
        {"content": "Try passing the data through.", "tool_calls": [call("run_sandbox", transform="SELECT * FROM source")]},
        {"content": "amount was renamed to total_amount.",
         "tool_calls": [call("run_sandbox", transform="SELECT * EXCLUDE (total_amount), total_amount AS amount FROM source")]},
        {"tool_calls": [call("submit_fix", attempt=2, cause="schema_change", confidence=0.9, explanation="renamed field")]},
    )
    inc, steps = run_agent(env, "rename_field", model)
    assert inc["state"] == "TESTED" and inc["cause"] == "schema_change" and inc["explanation"] == "renamed field"
    assert [s["tool"] for s in steps] == ["query_sample", "run_sandbox", "run_sandbox", "submit_fix"]
    assert "removed amount" in json.loads(steps[1]["output_json"])["failures"][0]
    _, db, _ = env
    assert [(f["attempt"], f["passed"], f["submitted"], f["source"]) for f in db.execute("SELECT * FROM fixes ORDER BY attempt")] == \
        [(1, 0, 0, "agent"), (2, 1, 1, "agent")]
    briefing = model.seen[0][1]["content"]
    assert "total_amount" in briefing and "raw_payments" in briefing  # schema diff handed over up front


def test_agent_cannot_submit_a_failed_attempt(env):
    model = ScriptedModel(
        {"tool_calls": [call("run_sandbox", transform="SELECT * FROM source")]},
        {"tool_calls": [call("submit_fix", attempt=1, cause="schema_change", confidence=0.9, explanation="x")]},
        {"tool_calls": [call("escalate", reason="could not find a mapping", cause="schema_change")]},
    )
    inc, steps = run_agent(env, "rename_field", model)
    assert "did not pass" in json.loads(steps[1]["output_json"])["error"]
    assert inc["state"] == "ESCALATED" and inc["explanation"] == "could not find a mapping"


def test_briefing_shows_what_changed(env):
    model = ScriptedModel({"tool_calls": [call("escalate", reason="x")]})
    run_agent(env, "cents", model)
    briefing = model.seen[0][1]["content"]
    assert '"definition_changed_since_last_good_run": false' in briefing
    profiles = json.loads(briefing.split("Column profiles: ")[1])
    good, bad = (float(profiles[t]["amount"]["max"]) for t in ("last_good", "quarantined"))
    assert round(bad / good) == 100


def test_bad_tool_calls_are_reported_back_not_fatal(env):
    model = ScriptedModel(
        {"tool_calls": [{"id": "1", "function": {"name": "drop_database", "arguments": "{}"}}]},
        {"tool_calls": [{"id": "2", "function": {"name": "query_sample", "arguments": "{not json"}}]},
        {"tool_calls": [call("query_sample", sql="DELETE FROM quarantined")]},
        {"tool_calls": [call("get_pipeline", pipeline="raw_payments", extra=1)]},
        {"tool_calls": [call("escalate", reason="giving up")]},
    )
    inc, steps = run_agent(env, "cents", model)
    errors = [json.loads(s["output_json"]).get("error", "") for s in steps[:4]]
    assert "unknown tool" in errors[0] and errors[1] and "single SELECT" in errors[2] and "extra" in errors[3]
    assert inc["state"] == "ESCALATED"


@pytest.mark.parametrize("tool, arg", [("query_sample", "sql"), ("run_sandbox", "transform")])
def test_unclosed_quote_is_reported_back(env, tool, arg):
    model = ScriptedModel({"tool_calls": [call(tool, **{arg: "SELECT 'abc FROM source"})]}, {"tool_calls": [call("escalate", reason="my choice")]})
    inc, steps = run_agent(env, "cents", model)
    assert "does not parse" in steps[0]["output_json"] and inc["explanation"] == "my choice"


def test_agent_out_of_budget_is_escalated(env):
    inc, steps = run_agent(env, "cents", ScriptedModel())  # never calls a tool
    assert inc["state"] == "ESCALATED" and f"after {agent.MAX_STEPS} steps" in inc["explanation"]
    assert len(steps) == agent.MAX_STEPS and all(s["tool"] is None for s in steps)


def test_call_written_as_text_still_works(env):
    # what qwen3:8b really answered, unquoted cause included
    text = """submit_fix(attempt=1, cause=schema_change, confidence=1.0, explanation="'amount' is now \\"total_amount\\"")"""
    fix = {"tool_calls": [call("run_sandbox", transform="SELECT * EXCLUDE (total_amount), total_amount AS amount FROM source")]}
    inc, steps = run_agent(env, "rename_field", ScriptedModel({"content": text}, fix, {"content": text}))
    assert "did not pass" in json.loads(steps[0]["output_json"])["error"]  # same checks as a real call
    assert inc["state"] == "TESTED" and inc["explanation"] == """'amount' is now "total_amount\""""


@pytest.mark.parametrize("text", [None, "", "I will submit_fix(attempt=1)", "__import__('os').system('id')", "escalate(reason=open('x'))",
                                  "escalate('x')", "drop(a=1)", "escalate(reason='x'"])
def test_other_text_is_not_a_call(text):
    assert agent._text_call(text) == []


def test_unsubmitted_passing_fix_is_mentioned(env):
    fix = call("run_sandbox", transform="SELECT * RENAME (total_amount AS amount) FROM source")
    inc, _ = run_agent(env, "rename_field", ScriptedModel({"tool_calls": [fix]}))
    assert inc["state"] == "ESCALATED" and "attempt 1 passed the sandbox but was never submitted" in inc["explanation"]


def test_agent_time_budget(env, monkeypatch):
    monkeypatch.setattr(agent, "MAX_SECONDS", 0)
    inc, steps = run_agent(env, "cents", ScriptedModel())
    assert inc["state"] == "ESCALATED" and steps == []


def test_sandbox_budget_is_enforced(env):
    model = ScriptedModel(*[{"tool_calls": [call("run_sandbox", transform="SELECT * FROM source")]}] * (agent.MAX_SANDBOX_RUNS + 1))
    inc, steps = run_agent(env, "cents", model)
    assert [t["function"]["name"] for t in model.offered[-1]] == ["escalate"]  # nothing to submit, nothing left to test
    assert "budget" in json.loads(steps[agent.MAX_SANDBOX_RUNS]["output_json"])["error"]
    _, db, _ = env
    assert db.execute("SELECT count(*) FROM fixes").fetchone()[0] == agent.MAX_SANDBOX_RUNS


def test_agent_fixes_a_cause_that_is_upstream_of_the_failure(env):
    pipelines = registry.load(env[0] / "pipelines")
    sql = pipelines["fct_orders"]["transform"].replace("JOIN staging.fx_rates fx USING (currency)",
                                                       "JOIN staging.fx_rates fx ON upper(o.currency) = fx.currency")
    model = ScriptedModel(
        {"tool_calls": [call("query_sample", sql="SELECT DISTINCT currency FROM staging.orders")]},
        {"tool_calls": [call("run_sandbox", transform=sql)]},
        {"tool_calls": [call("submit_fix", attempt=1, cause="schema_change", confidence=0.8, explanation="lowercase currency codes")]},
    )
    inc, steps = run_agent(env, "currency_case", model)
    assert json.loads(steps[0]["output_json"])["rows"][0][0].islower()
    assert inc["state"] == "TESTED"


def test_llm_chat_speaks_openai_format(monkeypatch):
    sent = {}

    def fake_post(url, headers, json, timeout):
        sent.update(url=url, body=json)
        return httpx.Response(200, json={"choices": [{"message": {"role": "assistant", "content": "hi"}}], "usage": {"total_tokens": 7}},
                              request=httpx.Request("POST", url))

    monkeypatch.setattr(llm.httpx, "post", fake_post)
    message, tokens = llm.chat([{"role": "user", "content": "x"}], agent.TOOLS)
    assert message["content"] == "hi" and tokens == 7
    assert sent["url"].endswith("/chat/completions") and sent["body"]["tools"] == agent.TOOLS and sent["body"]["max_tokens"]


def test_tool_schemas_match_handlers():
    assert {t["function"]["name"] for t in agent.TOOLS} == set(agent.HANDLERS)


def test_also_is_only_offered_when_the_broken_table_has_other_readers(env):
    _, db, con = env
    pipelines = {"raw": {"depends_on": []}, "a": {"depends_on": ["raw"]}, "b": {"depends_on": ["raw"]}}
    offered = lambda ctx: any("also" in t["function"]["parameters"]["properties"] for t in agent._offered(ctx))  # noqa: E731
    assert offered(tools.Context(1, "a", pipelines, con, db, failed="raw")) and not offered(tools.Context(1, "raw", pipelines, con, db))
    assert "also" not in json.dumps([t for t in agent.TOOLS if t["function"]["name"] == "run_sandbox"])  # the shared schema is untouched


def test_trailing_semicolon_and_wrong_type_hint(env):
    tz = "SELECT order_id, customer_id, status, currency, to_timestamp(created_at) AS created_at FROM source"
    model = ScriptedModel(
        {"tool_calls": [call("query_sample", sql="SELECT created_at FROM quarantined LIMIT 2;")]},
        {"tool_calls": [call("run_sandbox", transform=tz)]},
        {"tool_calls": [call("run_sandbox", transform=tz.replace("to_timestamp(created_at)", "CAST(to_timestamp(created_at) AS TIMESTAMP)"))]},
    )
    _, steps = run_agent(env, "type_change", model)
    outputs = [json.loads(s["output_json"]) for s in steps]
    assert len(outputs[0]["rows"]) == 2
    assert "TIMESTAMP WITH TIME ZONE" in outputs[1]["failures"][0] and "CAST" in outputs[1]["hint"]
    assert outputs[2]["passed"] is True


def test_failed_attempt_shows_which_values_changed(env, monkeypatch):
    monkeypatch.setitem(mock_sources.BREAKS, "method_upper", ("payments", lambda rs: [{**r, "method": r["method"].upper()} for r in rs]))
    model = ScriptedModel({"tool_calls": [call("run_sandbox", transform="SELECT * FROM source")]},
                          {"tool_calls": [call("run_sandbox", transform="SELECT * REPLACE (lower(method) AS method) FROM source")]})
    _, steps = run_agent(env, "method_upper", model)
    first, second = (json.loads(s["output_json"]) for s in steps[:2])
    assert first["values_differ_from_last_good"] == {"method": {"last_good": ["bank_transfer", "card", "wallet"],
                                                                "your_output": ["BANK_TRANSFER", "CARD", "WALLET"]}}
    assert second["passed"] is True


@pytest.mark.parametrize("break_name, by", [("rename_field", "rules"), ("cents", "agent")])
def test_rules_first_then_the_agent(env, break_name, by):
    path, db, con = env
    model = ScriptedModel({"tool_calls": [call("run_sandbox", transform="SELECT * REPLACE (amount / 100 AS amount) FROM source")]},
                          {"tool_calls": [call("submit_fix", attempt=1, cause="bad_values", confidence=0.9, explanation="cents")]})
    cycle(env)
    mock_sources.broken.add(break_name)
    cycle(env)
    incidents.sync(db)
    tools.remediate(db, con, registry.load(path / "pipelines"), lambda ctx: agent.fix_after_rules(ctx, chat=model), "rules")
    fix = db.execute("SELECT * FROM fixes WHERE submitted").fetchone()
    assert db.execute("SELECT state FROM incidents").fetchone()[0] == "TESTED" and fix["source"] == by
    assert bool(model.seen) == (by == "agent")  # the model is only asked when the rules can't fix it


def test_values_are_compared_with_the_last_good_output_not_the_input(env, monkeypatch):
    path, db, con = env
    monkeypatch.setitem(mock_sources.BREAKS, "method_upper", ("payments", lambda rs: [{**r, "method": r["method"].upper()} for r in rs]))
    mock_sources.broken.add("method_upper")  # the source has always sent capitals; the pipeline lowers them on purpose
    file = path / "pipelines" / "raw_payments.yaml"
    p = {k: v for k, v in registry.load(path / "pipelines")["raw_payments"].items() if not k.startswith("_")}
    lowered = "SELECT * REPLACE (lower(method) AS method) FROM source"
    file.write_text(registry.dump({**p, "transform": lowered}))
    model = ScriptedModel({"tool_calls": [call("run_sandbox", transform=lowered)]})  # still misses the renamed amount
    _, steps = run_agent(env, "rename_field", model)
    result = json.loads(steps[0]["output_json"])
    assert result["passed"] is False and "method" not in result.get("values_differ_from_last_good", {})


def test_the_model_sees_only_the_shape_of_sensitive_values(env):
    path, db, con = env
    cycle(env)
    ctx = tools.Context(1, "stg_customers", registry.load(path / "pipelines"), con, db)
    seen = agent._compact([tools.get_profiles(ctx), tools.query_sample(ctx, "SELECT * FROM raw.customers"),
                           tools.query_sample(ctx, "SELECT name AS n, upper(email) FROM last_good")])
    assert "Customer" not in seen and "example.com" not in seen and "CUSTOMER" not in seen
    assert "Xxxxxxxx 9" in seen  # the shape stays: Customer 1
    assert "bronze" in seen  # columns not marked sensitive are untouched
    assert agent._compact({"note": "write to ravi.k@corp.example.org"}) == '{"note": "write to [email]"}'  # unmarked emails too
