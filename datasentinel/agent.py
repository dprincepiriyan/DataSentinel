"""LLM remediation agent: a tool-use loop over tools.py. The tools, not the model, enforce every safety rule."""
import ast
import json
import re
import time

from . import detector, llm, rules_fixer, sandbox, store, tools

MAX_STEPS = 15          # model calls
MAX_SANDBOX_RUNS = 6
MAX_TOKENS = 80_000
MAX_SECONDS = 900        # the worker waits while the agent thinks
MAX_RESULT_CHARS = 4000  # keep tool results small: small local models have small context windows
_SQL = {"postgres": "Postgres SQL", "bigquery": "DuckDB SQL, which is translated to BigQuery"}  # what a dbt model's fix is written in
EMAIL = re.compile(r"[\w.+-]+@[\w-]+(?:\.[\w-]+)+")

SYSTEM = """You are a data reliability engineer. A data pipeline failed its quality checks: its output was quarantined \
and every pipeline downstream of it is paused. Fix it by rewriting the transform SQL of the failed pipeline, or escalate.

How to work:
1. Read the incident, the pipeline, the schema diff and the column profiles you are given. Compare `last_good` with \
`quarantined` column by column: the size of a change usually shows what happened. Use query_sample to look closer: \
`quarantined` is the failed data, `last_good` is the last good data, and upstream tables keep their schema.table names. \
If the failed pipeline reads warehouse tables, the real cause may be upstream: check those tables too.
2. Write a new transform: one DuckDB SELECT that makes the output match the contract and look like `last_good` again. \
Start from the last SQL that worked, change as little as possible and keep all its output columns.
3. Test it with run_sandbox. It runs your SQL and every downstream pipeline on copies of the data. \
If it fails, even in a downstream pipeline, your output is still wrong: read the failures, compare your output with \
`last_good`, correct the SQL and try again.
4. As soon as an attempt passes, use the submit_fix tool with that attempt number. If it cannot be fixed, use the escalate tool.

Rules:
- Only the failed pipeline's transform can change. The contract cannot change: make the data fit the contract.
- If the schema diff has `convert`, it is the exact SQL that turns a date sent as a number back into the contract's type: use it.
- A raw pipeline reads its landed batch as `source`. Nested JSON objects are STRUCTs: use source."order"."id".
- A warehouse pipeline may only read the tables it already reads.
- Never invent or guess data. If needed data is missing (empty source, column removed with no replacement, outage), escalate.
- Never delete records to make a check pass: that loses real data, and the sandbox refuses it. Removing exact duplicates is fine.
- Every reply must be a tool call. Text is not read by anyone.

Causes:
- schema_change: the source renamed, moved, removed or retyped fields
- source_outage: the source returned an error or nothing at all
- bad_values: the structure is the same but values are wrong (units, format, missing, duplicated)
- volume_anomaly: far fewer or far more rows than normal
- transform_error: the pipeline's own SQL was changed and is wrong (only if definition_changed_since_last_good_run is true)"""


def _fn(name, description, properties=None, required=()):
    return {"type": "function", "function": {"name": name, "description": description,
            "parameters": {"type": "object", "properties": properties or {}, "required": list(required)}}}


PIPELINE = {"pipeline": {"type": "string", "description": "pipeline id"}}
TOOLS = [
    _fn("get_pipeline", "A pipeline's definition: source, depends_on, target, contract, transform SQL.", PIPELINE, ["pipeline"]),
    _fn("get_schema_diff", "Expected schema vs what the latest run saw (for a raw pipeline: the landed batch, read as `source`).", PIPELINE, ["pipeline"]),
    _fn("query_sample", f"Run one read-only DuckDB SELECT on copies of the data. At most {tools.SAMPLE_LIMIT} rows come back.",
        {"sql": {"type": "string"}}, ["sql"]),
    _fn("run_sandbox", "Test a new transform SQL for the failed pipeline, plus everything downstream, on copies of the data.",
        {"transform": {"type": "string", "description": "the complete new SELECT"}}, ["transform"]),
    _fn("submit_fix", "Finish with a fix that passed run_sandbox.",
        {"attempt": {"type": "integer", "description": "the passing run_sandbox attempt number"},
         "cause": {"type": "string", "enum": list(tools.CAUSES)},
         "confidence": {"type": "number", "description": "0 to 1"},
         "explanation": {"type": "string", "description": "what broke and what the fix does, for the human reviewer"}},
        ["attempt", "cause", "confidence", "explanation"]),
    _fn("escalate", "Finish by handing the incident to a human, with what you found.",
        {"reason": {"type": "string"}, "cause": {"type": "string", "enum": list(tools.CAUSES)}}, ["reason"]),
]
FINISH = {"submit_fix", "escalate"}
ALSO = {"type": "object", "additionalProperties": {"type": "string"}, "description": "{pipeline id: its complete new SELECT} for every other reader"}


def _readers(ctx) -> list[str]:
    """Other pipelines that read the broken table and so need their own change (dbt raw tables only)."""
    return [pid for pid, p in ctx.pipelines.items() if ctx.root != ctx.failed and pid != ctx.root and ctx.failed in p["depends_on"]]


def _offered(ctx) -> list[dict]:
    """The tools for the next turn. `also` only where it is needed: offered every time, qwen3:8b filled it with junk for
    healthy pipelines in 27 of 62 attempts, and correct fixes were refused."""
    if _exhausted(ctx):  # nothing left to test and nothing to submit: escalating is the only useful move
        return [t for t in TOOLS if t["function"]["name"] == "escalate"]
    if not _readers(ctx):
        return TOOLS
    offered = json.loads(json.dumps(TOOLS))
    next(t for t in offered if t["function"]["name"] == "run_sandbox")["function"]["parameters"]["properties"]["also"] = ALSO
    return offered


def _submit_fix(ctx, attempt, cause, confidence, explanation):
    row = ctx.db.execute("SELECT patch_json, passed FROM fixes WHERE incident_id = ? AND attempt = ?",
                         (ctx.incident_id, int(attempt))).fetchone()
    if not row or not row["passed"]:
        passed = [r[0] for r in ctx.db.execute("SELECT attempt FROM fixes WHERE incident_id = ? AND passed", (ctx.incident_id,))]
        if passed:
            todo = f"submit attempt {passed[-1]}, which passed"
        else:
            todo = "no attempt has passed yet: " + ("escalate" if _exhausted(ctx) else "correct the SQL and call run_sandbox again, or escalate")
        raise tools.ToolError(f"attempt {attempt} did not pass run_sandbox, so it can't be submitted, whatever the reason; {todo}")
    return tools.submit_fix(ctx, json.loads(row["patch_json"]), cause, confidence, explanation)


def _runs(ctx) -> tuple[int, int]:
    """(sandbox runs so far, how many passed)"""
    return tuple(ctx.db.execute("SELECT count(*), coalesce(sum(passed), 0) FROM fixes WHERE incident_id = ?", (ctx.incident_id,)).fetchone())


def _exhausted(ctx) -> bool:
    runs, passed = _runs(ctx)
    return runs >= MAX_SANDBOX_RUNS and not passed


def _run_sandbox(ctx, transform, also=None):
    if _runs(ctx)[0] >= MAX_SANDBOX_RUNS:
        raise tools.ToolError(f"sandbox budget of {MAX_SANDBOX_RUNS} runs used up: submit a passing attempt or escalate")
    report = tools.run_sandbox(ctx, {"pipeline": ctx.root, "transform": transform, **({"also": also} if also else {})})
    attempt, tested = report["attempt"], report["pipelines"]
    if report["passed"]:
        return {"attempt": attempt, "passed": True, "pipelines_tested": len(tested), "next": f"call submit_fix with attempt {attempt}"}
    # the failure first and nothing else: a long list of healthy pipelines hides it from a small model
    failed = next((p for p in tested if not p["passed"]), None)
    # small models read "TIMESTAMP -> TIMESTAMP WITH TIME ZONE" as a dead end rather than a missing cast
    hint = {"hint": "a column came out as the wrong type: wrap the whole expression in CAST(... AS <the type before ->>)"} \
        if failed and any("type changed" in f for f in failed["failures"]) else {}
    output = tested[0].get("profile") and detector.shape_profile(tested[0]["profile"], tools.sensitive(ctx)) if tested else None
    changed = _values_changed(ctx, output) if failed and output else {}
    return {**hint, "attempt": attempt, "passed": False, "runs_left": MAX_SANDBOX_RUNS - attempt,
            **({"failed_pipeline": failed["id"], "failures": failed["failures"]} if failed else {"error": report["error"]}),
            # small models don't compare value lists across the conversation by themselves: a failure caused by
            # values (codes cut short, capitals) looks like a dead end unless they see what changed
            **({"values_differ_from_last_good": changed, "values_hint": "if these mean the same thing, map them back in your SELECT"} if changed else {}),
            **({"your_output": output} if output else {})}


def _values_changed(ctx, output: dict) -> dict:
    """Columns with few distinct values whose values differ from the last good output: {column: {last_good, your_output}}."""
    # the target table, not the last good input file: a transform may change values on purpose (lower case, say)
    p = ctx.pipelines[ctx.root]
    if p.get("_dbt"):  # a staging view shows live data, not a last good copy
        return {}
    good = detector.shape_profile(detector.profile(ctx.con, p["target"]), tools.sensitive(ctx)) if p["target"] in sandbox.existing_tables(ctx.con) else {}
    return {c: {"last_good": g["values"], "your_output": output[c]["values"]} for c, g in good.items()
            if "values" in g and "values" in output.get(c, {}) and set(g["values"]) != set(output[c]["values"])}


HANDLERS = {
    "get_pipeline": tools.get_pipeline,
    "get_schema_diff": tools.get_schema_diff,
    "query_sample": tools.query_sample,
    "run_sandbox": _run_sandbox,
    "submit_fix": _submit_fix,
    "escalate": tools.escalate,
}


def _compact(value) -> str:
    """A tool result as the model sees it: email addresses left in it are hidden, in case no contract marked them sensitive."""
    text = EMAIL.sub("[email]", json.dumps(value, default=str))
    return text if len(text) <= MAX_RESULT_CHARS else text[:MAX_RESULT_CHARS] + " ...(truncated)"


def _text_call(content: str | None) -> list[dict]:
    """Small models sometimes write a call as text, like submit_fix(attempt=1, cause=schema_change). Read it as the call it is.

    It is only parsed, never evaluated, and goes through the same checks as any other call.
    """
    try:
        node = ast.parse((content or "").strip().strip("`").strip(), mode="eval").body
        if not (isinstance(node, ast.Call) and isinstance(node.func, ast.Name) and node.func.id in HANDLERS) or node.args:
            return []
        args = {k.arg: k.value.id if isinstance(k.value, ast.Name) else ast.literal_eval(k.value) for k in node.keywords}
    except (SyntaxError, ValueError):
        return []
    return [{"id": "text_call", "type": "function", "function": {"name": node.func.id, "arguments": json.dumps(args)}}]


def _briefing(ctx) -> str:
    incident = tools.get_incident(ctx)
    impact = incident.pop("impact")
    incident["impact"] = {"paused_pipelines": [p["id"] for p in impact["pipelines"]],
                          "columns_at_risk": len(impact["columns_at_risk"]), "owners": impact["owners"]}
    parts = [f"Incident: {_compact(incident)}", f"Failed pipeline: {_compact(tools.get_pipeline(ctx, ctx.failed))}",
             *([f"Fix goes in (run_sandbox replaces its transform; write {_SQL[ctx.pipelines[ctx.root]['_dialect']]}): {_compact(tools.get_pipeline(ctx, ctx.root))}"] if ctx.root != ctx.failed else []),
             *(f"Also reads the broken table, so change it in the same run_sandbox call, in `also`: {_compact(tools.get_pipeline(ctx, pid))}" for pid in _readers(ctx)),
             f"Schema diff: {_compact(tools.get_schema_diff(ctx, ctx.failed))}", f"Column profiles: {_compact(tools.get_profiles(ctx))}"]
    return "\n\n".join(parts)


def _log(ctx, step, tool, args, result, reasoning, tokens):
    with ctx.db:
        ctx.db.execute(
            "INSERT INTO agent_steps (incident_id, step, tool, input_json, output_json, reasoning, tokens, at) VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
            (ctx.incident_id, step, tool, json.dumps(args, default=str), _compact(result), reasoning, tokens, store.now()))


def fix(ctx, chat=llm.chat) -> None:
    """Run the loop until the agent submits, escalates or runs out of budget (then it is escalated)."""
    messages = [{"role": "system", "content": SYSTEM}, {"role": "user", "content": _briefing(ctx)}]
    used, step, started = 0, 0, time.monotonic()
    while step < MAX_STEPS and used < MAX_TOKENS and time.monotonic() - started < MAX_SECONDS:
        step += 1
        message, tokens = chat(messages, _offered(ctx))
        used += tokens
        calls = message.get("tool_calls") or _text_call(message.get("content"))
        thought = message.get("content") or message.get("reasoning")  # thinking models may put it in its own field
        messages.append({"role": "assistant", "content": message.get("content") or "", **({"tool_calls": calls} if calls else {})})
        if not calls:
            _log(ctx, step, None, None, None, thought, tokens)
            messages.append({"role": "user", "content": "That reply did nothing: it was text, not a tool call. "
                             "Use the tool-calling interface. If an attempt passed, call submit_fix now; otherwise call run_sandbox or escalate."})
            continue
        for i, call in enumerate(calls):
            name = call["function"]["name"]
            args = call["function"].get("arguments") or {}
            try:
                args = json.loads(args) if isinstance(args, str) else args
                if name not in HANDLERS:
                    raise tools.ToolError(f"unknown tool {name}")
                result, ok = HANDLERS[name](ctx, **args), True
            except (tools.ToolError, TypeError, ValueError) as e:  # bad call: tell the model so it can correct itself
                result, ok = {"error": str(e)}, False
            _log(ctx, step, name, args, result, thought, tokens if i == 0 else 0)
            messages.append({"role": "tool", "tool_call_id": call.get("id", name), "content": _compact(result)})
            if ok and name in FINISH:
                return
    passed = [r[0] for r in ctx.db.execute("SELECT attempt FROM fixes WHERE incident_id = ? AND passed", (ctx.incident_id,))]
    outcome = f"attempt {passed[-1]} passed the sandbox but was never submitted" if passed else "no attempt passed the sandbox"
    tools.escalate(ctx, f"agent stopped after {step} steps and {used} tokens: {outcome}")


def fix_after_rules(ctx, chat=llm.chat) -> None:
    """The rules first, since they are instant and never shipped a wrong fix; the agent gets whatever they can't fix."""
    def agent_takes_over(ctx, reason, cause):
        ctx.source = "agent"  # its fixes always need a person to approve them
        fix(ctx, chat)
    rules_fixer.fix(ctx, then=agent_takes_over)
