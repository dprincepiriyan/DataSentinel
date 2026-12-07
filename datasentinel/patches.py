"""A patch replaces one pipeline's transform SQL. Patches can come from an LLM, so they are untrusted input."""
import re

import sqlglot
from sqlglot import TokenType, exp
from sqlglot.errors import SqlglotError

from . import registry

# DuckDB functions that read files, the network or the environment
BLOCKED_FUNCTIONS = {"getenv", "glob", "query", "query_table", "sniff_csv", "parquet_metadata", "parquet_schema"}


class PatchError(ValueError):
    pass


def validate(patch: dict, root: str, pipelines: dict) -> dict:
    """Return the patched pipeline definition, or raise PatchError saying what's wrong."""
    if not isinstance(patch, dict) or set(patch) != {"pipeline", "transform"}:
        raise PatchError('a patch is {"pipeline": <id>, "transform": <SQL>} and nothing else')
    if patch["pipeline"] != root:
        raise PatchError(f"only the incident's pipeline {root!r} may be patched, not {patch['pipeline']!r}")
    sql = patch["transform"]
    if not isinstance(sql, str) or not sql.strip():
        raise PatchError("transform must be a non-empty SQL string")
    try:
        statements = [s for s in sqlglot.parse(sql, read="duckdb") if s is not None]
    except SqlglotError as e:  # ParseError, and TokenError for things like an unclosed quote
        raise PatchError(f"SQL does not parse: {e}") from None
    if len(statements) != 1 or not isinstance(statements[0], exp.Query):
        raise PatchError("transform must be a single SELECT query")
    tree = statements[0]

    p = pipelines[root]
    allowed = {pipelines[d]["target"] for d in p["depends_on"]} | {cte.alias for cte in tree.find_all(exp.CTE)}
    if p["source"]["type"] != "warehouse":
        allowed.add("source")
    for table in tree.find_all(exp.Table):
        name = f"{table.db}.{table.name}" if table.db else table.name
        if not isinstance(table.this, exp.Identifier) or name not in allowed:
            raise PatchError(f"may only read {sorted(allowed)}, not {table.sql('duckdb')}")
    for func in tree.find_all(exp.Func):
        name = (func.name if isinstance(func, exp.Anonymous) else func.sql_name()).lower()
        if name in BLOCKED_FUNCTIONS or name.startswith("read_"):
            raise PatchError(f"function {name} is not allowed")
    if p["source"]["type"] != "warehouse":  # raw data is the record of what happened: a fix may reshape it, never make it up
        if any(re.match(r"try(_|\b)", t.text, re.I) for t in sqlglot.tokenize(sql, read="duckdb") if t.token_type != TokenType.STRING):
            raise PatchError("may not use TRY_CAST or other TRY functions: they silently empty values they can't convert; use CAST or strptime")
        if any(isinstance(e, exp.Literal) for c in tree.find_all(exp.Coalesce) for e in [c.this, *c.expressions]):
            raise PatchError("may not fill missing values with a made-up constant; if the data is missing, escalate")
        if any(not e.is_star and not e.find(exp.Column) for s in tree.find_all(exp.Select) for e in s.expressions):
            raise PatchError("every output column must come from the source, not from a constant; if the data is missing, escalate")
    try:
        registry.check_reads(sql, p, pipelines)
    except ValueError as e:
        raise PatchError(str(e)) from None
    return {**p, "transform": sql}
