"""Rule-based remediator: the baseline the agent is measured against, and the fallback when no model is running.

It only fixes schema changes on pipelines with a contract: renamed or moved fields (same type, similar name)
and type changes (cast back). Everything else is diagnosed and escalated.
"""
from difflib import SequenceMatcher

from . import dbt, tools
from .detector import ident

MIN_SIMILARITY = 0.5


def diagnose(incident: dict, is_raw: bool) -> str:
    error = incident["error"] or ""
    failed = {c["check"]: c for c in incident["failed_checks"]}
    if not error.startswith(("quarantined:", "failed checks:")):  # the pipeline crashed instead of failing a check (dbt says "failed checks")
        if not is_raw:
            return "transform_error"
        return "schema_change" if incident["has_batch"] else "source_outage"  # data arrived but no longer fits the SQL
    if "row_count" in failed and incident["rows"] == 0:
        return "source_outage" if is_raw else "volume_anomaly"
    if "schema" in failed:
        return "schema_change"
    if "row_count" in failed or "volume" in failed:
        return "volume_anomaly"
    return "bad_values"


def _similarity(column: str, candidate: str) -> float:
    return max(SequenceMatcher(None, column, candidate.split(".")[-1]).ratio(),
               SequenceMatcher(None, column, candidate.replace(".", "_")).ratio())


def _cast(expr: str, to: str, observed: str) -> str:
    if to == "TIMESTAMP" and observed in ("BIGINT", "INTEGER"):
        # shortcut: assumes epoch seconds, add a millisecond check if a source ever sends ms
        return f"make_timestamp({expr} * 1000000)"
    return f"CAST({expr} AS {to})"  # fails on a value that doesn't convert; TRY_CAST would silently empty it


def build_mapping(contract: dict, diff: dict, observed: dict, read_as: dict) -> tuple[dict[str, str], list[str], float]:
    """Return ({contract column: SQL expression}, unmapped columns, confidence)."""
    exprs, confidence = {}, 1.0
    for col, spec in contract.items():
        if col in observed:
            exprs[col] = read_as[col] if observed[col] == spec["type"] else _cast(read_as[col], spec["type"], observed[col])
    pairs = sorted(((_similarity(col, cand), col, cand) for col in diff["removed"] if col in contract
                    for cand, typ in diff["added"].items() if typ == contract[col]["type"]), reverse=True)
    used = set()
    for score, col, cand in pairs:  # greedy, best match first, each new field used once
        if col in exprs or cand in used or score < MIN_SIMILARITY:
            continue
        exprs[col], confidence = read_as[cand], min(confidence, score)
        used.add(cand)
    return {c: exprs[c] for c in contract if c in exprs}, [c for c in contract if c not in exprs], round(confidence, 2)


def fix(ctx, then=None) -> None:
    """then(ctx, reason, cause): called instead of escalating, to hand what the rules can't fix to another fixer."""
    incident = tools.get_incident(ctx)
    p = ctx.pipelines[ctx.failed]  # the broken raw table, also when the fix goes in a dbt model that reads it
    is_raw = p["source"]["type"] != "warehouse"
    cause = diagnose(incident, is_raw)
    contract = p.get("contract", {}).get("columns")
    if cause != "schema_change" or not is_raw or not contract:
        (then or tools.escalate)(ctx, f"rules can only fix schema changes on raw pipelines with a contract; diagnosed {cause}: {incident['error']}", cause)
        return
    schema = tools.get_schema_diff(ctx, ctx.failed)
    read_as = schema.get("read_as") or {c: ident(c) for c in schema["observed"]}  # a dbt raw table is read by its column names
    exprs, unmapped, confidence = build_mapping(contract, schema["diff"], schema["observed"], read_as)
    if unmapped:
        (then or tools.escalate)(ctx, f"no replacement found for {', '.join(unmapped)}: {incident['error']}", cause)
        return
    sql = "SELECT " + ",\n       ".join(f"{e} AS {ident(c)}" for c, e in exprs.items()) + "\nFROM source"
    if ctx.root != ctx.failed:  # dbt: keep the staging model as it is, reading the raw table through this mapping
        sql = dbt.shim(ctx.pipelines[ctx.root]["transform"], p["target"], sql.replace("FROM source", f"FROM {p['target']}"))
    patch = {"pipeline": ctx.root, "transform": sql}
    report = tools.run_sandbox(ctx, patch)
    if not report["passed"]:
        first = next((e for e in report["pipelines"] if not e["passed"]), {"id": ctx.root, "failures": [report["error"]]})
        (then or tools.escalate)(ctx, f"rules patch failed in the sandbox at {first['id']}: {'; '.join(first['failures'])}", cause)
        return
    changes = [f"{c} <- {e}" for c, e in exprs.items() if e != read_as.get(c)]
    tools.submit_fix(ctx, patch, cause, confidence, "Map the new source schema back to the contract: " + "; ".join(changes))
