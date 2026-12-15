"""Pipeline- and column-level lineage, and the impact report for a failed pipeline."""
from collections import defaultdict

from sqlglot import exp, parse_one
from sqlglot.errors import SqlglotError
from sqlglot.lineage import lineage as sql_lineage
from sqlglot.optimizer.qualify import qualify
from sqlglot.optimizer.scope import traverse_scope

from . import registry


def downstream(pipelines: dict, root: str) -> list[str]:
    """Every pipeline that depends on root, directly or not, upstream first."""
    children = defaultdict(set)
    for pid, p in pipelines.items():
        for dep in p["depends_on"]:
            children[dep].add(pid)
    seen, stack = set(), [root]
    while stack:
        for child in children[stack.pop()] - seen:
            seen.add(child)
            stack.append(child)
    return [pid for pid in registry.order(pipelines) if pid in seen]


def chain(pipelines: dict, failed: str, root: str) -> list[str]:
    """What a fix in root has to get right, upstream first: root and everything below it, or, when the incident opened
    in a table root only reads (a dbt raw table), everything below that table, its other readers included."""
    return downstream(pipelines, failed) if failed != root else [root, *downstream(pipelines, root)]


def upstream(pipelines: dict, root: str) -> list[str]:
    """Every pipeline root depends on, directly or not, upstream first."""
    seen, stack = set(), [root]
    while stack:
        for dep in set(pipelines[stack.pop()]["depends_on"]) - seen:
            seen.add(dep)
            stack.append(dep)
    return [pid for pid in registry.order(pipelines) if pid in seen]


def warehouse_schema(con) -> dict:
    """{schema: {table: {column: type}}} as sqlglot expects it."""
    out = {}
    for s, t, c, typ in con.execute(
        "SELECT table_schema, table_name, column_name, data_type FROM information_schema.columns "
        "WHERE table_schema NOT IN ('quarantine', 'information_schema', 'pg_catalog') AND table_name NOT LIKE '\\_%' ESCAPE '\\'"
    ).fetchall():
        out.setdefault(s, {}).setdefault(t, {})[c] = typ
    return out


def column_edges(p: dict, schema: dict) -> dict[str, set[str]]:
    """{target column: source columns} for one pipeline, as 'schema.table.column'.

    Columns only used to filter or join (WHERE, JOIN, GROUP BY) feed every output column: breaking them changes which rows exist.
    """
    if p["source"]["type"] != "warehouse":
        return {}  # raw tables are lineage roots
    target_schema, target_table = p["target"].split(".")
    outputs = schema.get(target_schema, {}).get(target_table, {})
    if not outputs:
        raise LookupError(f"{p['target']} has not been built yet")
    edges = {}
    for col in outputs:
        node = sql_lineage(col, p["transform"], schema=schema, dialect="duckdb")
        edges[f"{p['target']}.{col}"] = {
            f"{n.source.db}.{n.source.name}.{n.name.split('.')[-1]}"
            for n in node.walk() if not n.downstream and isinstance(n.source, exp.Table)
        }
    touched = set()
    for scope in traverse_scope(qualify(parse_one(p["transform"], read="duckdb"), schema=schema, dialect="duckdb")):
        for c in scope.columns:
            if isinstance(src := scope.sources.get(c.table), exp.Table):
                touched.add(f"{src.db}.{src.name}.{c.name}")
    row_level = touched - set().union(*edges.values())
    for sources in edges.values():
        sources |= row_level
    return edges


def impact(pipelines: dict, con, root: str, columns: list[str] | None = None) -> dict:
    """What a failure of root puts at risk. columns=None means the whole table is suspect."""
    affected = downstream(pipelines, root)
    schema = warehouse_schema(con)
    feeds = defaultdict(set)  # source column -> target columns
    unknown = []  # pipelines whose column lineage can't be worked out (target not built yet, SQL sqlglot can't resolve)
    for pid in affected:
        try:
            edges = column_edges(pipelines[pid], schema)
        except (LookupError, SqlglotError):
            unknown.append(pid)
            continue
        for out_col, sources in edges.items():
            for source in sources:
                feeds[source].add(out_col)
    target = pipelines[root]["target"]
    root_schema, root_table = target.split(".")
    start = {f"{target}.{c}" for c in (schema.get(root_schema, {}).get(root_table, {}) if columns is None else columns)}
    reached, stack = set(), list(start)
    while stack:
        for col in feeds[stack.pop()] - reached:
            reached.add(col)
            stack.append(col)
    return {
        "root": root,
        "target": target,
        "columns": columns,
        "pipelines": [{k: pipelines[pid].get(k) for k in ("id", "target", "owner", "criticality")} for pid in affected],
        "columns_at_risk": sorted(reached),
        "lineage_unknown": unknown,  # treat these pipelines' whole output as at risk
        "owners": sorted({pipelines[pid].get("owner") for pid in [root, *affected]} - {None}),
    }
