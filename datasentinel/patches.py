"""A patch replaces the transform SQL of the pipeline to fix and, if needed, of pipelines that depend on it.

{"pipeline": <id>, "transform": <SQL>, "also": {<id>: <SQL>}}, also being optional. It can come from an LLM: untrusted input.
"""
import re

import sqlglot
from sqlglot import TokenType, exp
from sqlglot.errors import SqlglotError

from . import lineage, registry

# functions that read files, the network or the environment, or run other SQL: DuckDB's, and the warehouse's,
# as dbt builds a fix in Postgres or BigQuery with its own login
BLOCKED_FUNCTIONS = {"getenv", "glob", "query", "query_table", "sniff_csv", "parquet_metadata", "parquet_schema",
                     "external_query", "query_to_xml", "query_to_xml_and_xmlschema", "cursor_to_xml", "set_config"}
BLOCKED_PREFIXES = ("read_", "pg_", "lo_", "dblink", "postgres_")


class PatchError(ValueError):
    pass


def changes(patch: dict) -> dict[str, str]:
    """{pipeline id: its new transform}, the pipeline to fix first."""
    return {patch["pipeline"]: patch["transform"], **patch.get("also", {})}


def validate(patch: dict, root: str, pipelines: dict, failed: str | None = None) -> dict:
    """Return all pipelines with the patch applied, or raise PatchError saying what's wrong. failed: where the incident opened."""
    if not isinstance(patch, dict) or not {"pipeline", "transform"} <= set(patch) <= {"pipeline", "transform", "also"}:
        raise PatchError('a patch is {"pipeline": <id>, "transform": <SQL>}, optionally with "also", and nothing else')
    if patch["pipeline"] != root:
        raise PatchError(f"only the incident's pipeline {root!r} may be patched, not {patch['pipeline']!r}")
    if not isinstance(patch.get("also", {}), dict):
        raise PatchError('also must be {<pipeline id>: <SQL>}')
    if outside := set(patch.get("also", {})) - set(lineage.chain(pipelines, failed or root, root)) | {root} & set(patch.get("also", {})):
        raise PatchError(f"also may only change other pipelines downstream of the failure, not {sorted(outside)}")
    return {**pipelines, **{pid: _validate_one(pid, sql, pipelines) for pid, sql in changes(patch).items()}}


def _constant_fills(tree) -> set[str]:
    """Every COALESCE or IFNULL that can fall back on a value that doesn't come from the data, however it is written."""
    return {c.sql("duckdb") for c in tree.find_all(exp.Coalesce) if any(not e.find(exp.Column) for e in [c.this, *c.expressions])}


def _validate_one(pid: str, sql: str, pipelines: dict) -> dict:
    if not isinstance(sql, str) or not sql.strip():
        raise PatchError("transform must be a non-empty SQL string")
    try:
        statements = [s for s in sqlglot.parse(sql, read="duckdb") if s is not None]
    except SqlglotError as e:  # ParseError, and TokenError for things like an unclosed quote
        raise PatchError(f"SQL does not parse: {e}") from None
    if len(statements) != 1 or not isinstance(statements[0], exp.Query):
        raise PatchError("transform must be a single SELECT query")
    tree = statements[0]

    p = pipelines[pid]
    allowed = {pipelines[d]["target"] for d in p["depends_on"]} | {cte.alias for cte in tree.find_all(exp.CTE)}
    if p["source"]["type"] != "warehouse":
        allowed.add("source")
    for table in tree.find_all(exp.Table):
        name = f"{table.db}.{table.name}" if table.db else table.name
        if not isinstance(table.this, exp.Identifier) or name not in allowed:
            raise PatchError(f"may only read {sorted(allowed)}, not {table.sql('duckdb')}")
    for func in tree.find_all(exp.Func):
        name = (func.name if isinstance(func, exp.Anonymous) else func.sql_name()).lower()
        if name in BLOCKED_FUNCTIONS or name.startswith(BLOCKED_PREFIXES):
            raise PatchError(f"function {name} is not allowed")
    if made_up := _constant_fills(tree) - _constant_fills(sqlglot.parse_one(p["transform"], read="duckdb")):  # the current SQL's own are fine
        raise PatchError(f"may not fill missing values with a made-up value ({sorted(made_up)[0]}); if the data is missing, escalate")
    if p["source"]["type"] != "warehouse":  # raw data is the record of what happened: a fix may reshape it, never make it up
        if any(re.match(r"try(_|\b)", t.text, re.I) for t in sqlglot.tokenize(sql, read="duckdb") if t.token_type != TokenType.STRING):
            raise PatchError("may not use TRY_CAST or other TRY functions: they silently empty values they can't convert; use CAST or strptime")
        # ORDER BY (SELECT NULL) only says "any order": it is not an output
        if any(not e.is_star and not e.find(exp.Column) for s in tree.find_all(exp.Select) if not s.find_ancestor(exp.Ordered) for e in s.expressions):
            raise PatchError("every output column must come from the source, not from a constant; if the data is missing, escalate")
    try:
        registry.check_reads(sql, p, pipelines)
    except ValueError as e:
        raise PatchError(str(e)) from None
    return {**p, "transform": sql}
