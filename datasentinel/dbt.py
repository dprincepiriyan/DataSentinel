"""A customer's dbt project as DataSentinel pipelines: dbt builds the tables, DataSentinel checks each one.

dbt models and seeds become pipelines, with dependencies from dbt's manifest and dbt's tests (not_null, unique,
accepted_values) as contract rules. Column types come from datasentinel.yml in the dbt project, which onboard() writes
once while everything is healthy. Each cycle builds one model at a time through dbt, in dependency order, and checks
its table before anything downstream is built from it; paused models are not built at all. Seeds stand in for raw
tables loaded by another tool, so they are only checked, never reloaded.

Postgres and BigQuery warehouses. On BigQuery the models' SQL is shown, validated and fixed as DuckDB SQL, and a fix is
written back to the model file as BigQuery SQL (sqlglot translates both ways); the sandbox build catches what a translation
gets wrong, such as a type that comes back different.
"""
import json
import os
import re
import shutil
import subprocess
import tempfile
import time
from pathlib import Path

import duckdb
import sqlglot
import yaml
from sqlglot import exp

from . import detector, lineage, patches, runner, store
from .connectors import sql_str

DBT = os.environ.get("DATASENTINEL_DBT", "dbt")
CONTRACTS = "datasentinel.yml"


def connect(dsn: str, catalog: str) -> duckdb.DuckDBPyConnection:
    """DuckDB with the customer's Postgres attached read-only as the default database, so tables read as schema.table."""
    con = duckdb.connect()
    con.execute("INSTALL postgres; LOAD postgres")
    # DuckDB leaves its Postgres transaction open after a read, holding a lock that dbt then waits on forever to
    # rebuild that table. Postgres ends any such idle session after a second (set per connection string, so it covers
    # every session DuckDB opens): a monitor must never block its customer.
    dsn += " options='-c idle_in_transaction_session_timeout=1000'"
    con.execute(f"ATTACH {sql_str(dsn)} AS {catalog} (TYPE postgres, READ_ONLY)")
    con.execute(f"USE {catalog}")
    return con


def connect_bigquery(project: str) -> duckdb.DuckDBPyConnection:
    """DuckDB that reads the customer's BigQuery project, read-only. Each dataset is attached under its own name when first
    needed (see _see), so tables read as dataset.table.

    Not the whole project at once: attaching it lists every dataset, and fails if one disappears meanwhile, as dbt CI
    datasets do all the time.
    shortcut: models must be tables, since DuckDB reads BigQuery through the storage API, which refuses views; read views
    with bigquery_query() if a customer needs them.
    """
    con = duckdb.connect()
    con.execute("INSTALL bigquery FROM community; LOAD bigquery")
    con.execute("SET VARIABLE ds_bq_project = ?", [project])
    return con


def _see(con, schemas) -> None:
    """On BigQuery, attach these datasets if they exist and aren't attached yet (attaching a missing one breaks DuckDB)."""
    project = con.execute("SELECT getvariable('ds_bq_project')").fetchone()[0]
    attached = {r[0] for r in con.execute("SELECT database_name FROM duckdb_databases()").fetchall()}
    if project is None or not (wanted := set(schemas) - attached):
        return
    exists = {r[0] for r in con.execute("SELECT schema_name FROM bigquery_query(?, 'SELECT schema_name FROM INFORMATION_SCHEMA.SCHEMATA')", [project]).fetchall()}
    for dataset in sorted(wanted & exists):
        con.execute(f"ATTACH {sql_str(f'project={project} dataset={dataset}')} AS {detector.ident(dataset)} (TYPE bigquery, READ_ONLY)")


def _settle(con, table: str, seconds: float = 30) -> None:
    """Wait until a table dbt just built is visible. BigQuery lists new datasets and tables a few seconds late, and reading
    too early would look like a missing table: a false incident. Gives up quietly, so a table that is really gone still fails its run."""
    deadline = time.monotonic() + seconds
    while True:
        try:
            con.execute(f"SELECT 1 FROM {table} LIMIT 0")
            return
        except duckdb.CatalogException:
            if time.monotonic() > deadline:
                return
            time.sleep(2)
            _see(con, [table.split(".")[0]])
            _refresh(con)


def _refresh(con) -> None:
    """Forget cached table layouts: dbt may have just rebuilt a table with other columns."""
    for (kind,) in con.execute("SELECT DISTINCT type FROM duckdb_databases() WHERE type IN ('postgres', 'bigquery')").fetchall():
        con.execute(f"CALL {kind}_clear_cache()")


def _reads(p: dict) -> str:
    """The dialect of a model's transform as DataSentinel holds it (and the agent writes it)."""
    return "duckdb" if p["_dialect"] == "bigquery" else "postgres"


def dbt(project: Path, *args: str) -> dict:
    """Run a dbt command on the project; returns its run results ({} for commands that write none)."""
    results = project / "target" / "run_results.json"
    results.unlink(missing_ok=True)
    done = subprocess.run([DBT, *args, "--project-dir", str(project), "--profiles-dir", str(project)], capture_output=True, text=True)
    if not results.exists():
        if done.returncode:
            raise RuntimeError(f"dbt {' '.join(args)} failed: {(done.stdout + done.stderr)[-500:]}")
        return {}
    return json.loads(results.read_text())


def _nodes(project: Path) -> dict:
    dbt(project, "compile")  # parse alone leaves models as templates; lineage needs the SQL they compile to
    return json.loads((project / "target" / "manifest.json").read_text())["nodes"]


def onboard(project: Path, con) -> None:
    """Write datasentinel.yml: today's column types of every model and seed, as their contract. Run while healthy."""
    contracts, nodes = {}, _nodes(project)
    _see(con, {n["schema"] for n in nodes.values()})
    for n in nodes.values():
        if n["resource_type"] in ("model", "seed"):
            _settle(con, f"{n['schema']}.{n['alias']}")
            contracts[n["name"]] = {"owner": n["config"].get("meta", {}).get("owner", "analytics"),
                                    "criticality": n["config"].get("meta", {}).get("criticality", "high"),
                                    "columns": detector.schema(con, f"{n['schema']}.{n['alias']}")}
    (project / CONTRACTS).write_text(yaml.safe_dump({"contracts": contracts}, sort_keys=False))


def load(project: Path) -> dict[str, dict]:
    """{pipeline id: definition} for every dbt model and seed, in the shape the rest of DataSentinel uses."""
    nodes = _nodes(project)
    dialect = json.loads((project / "target" / "manifest.json").read_text())["metadata"]["adapter_type"]
    contracts = yaml.safe_load((project / CONTRACTS).read_text())["contracts"]
    names = {uid: n["name"] for uid, n in nodes.items() if n["resource_type"] in ("model", "seed")}
    rules, tests = {}, {}
    for uid, n in nodes.items():
        if n["resource_type"] == "test" and (on := names.get(n.get("attached_node"))):
            tests.setdefault(on, set()).add(uid)
        if n["resource_type"] == "test" and n.get("test_metadata") and (on := names.get(n.get("attached_node"))):
            test, kwargs = n["test_metadata"]["name"], n["test_metadata"]["kwargs"]
            rule = {"not_null": {"not_null": True}, "unique": {"unique": True}}.get(test) or (
                {"accepted": kwargs["values"]} if test == "accepted_values" else {})
            rules.setdefault(on, {}).setdefault(kwargs.get("column_name"), {}).update(rule)
    pipelines = {}
    for uid, name in names.items():
        n, c = nodes[uid], contracts[name]
        model = n["resource_type"] == "model"
        sensitive = {col: {"sensitive": True} for col, spec in n.get("columns", {}).items() if spec.get("meta", {}).get("sensitive")}
        columns = {col: {"type": typ, **rules.get(name, {}).get(col, {}), **sensitive.get(col, {})} for col, typ in c["columns"].items()}
        sql = n.get("compiled_code") or n["raw_code"]
        if model and dialect == "bigquery":
            sql = sqlglot.transpile(sql, read="bigquery", write="duckdb", pretty=True)[0]
        pipelines[name] = {
            "id": name, "target": f"{n['schema']}.{n['alias']}", "owner": c["owner"], "criticality": c["criticality"],
            "source": {"type": "warehouse" if model else "dbt_seed"},  # seeds are lineage roots, like raw tables
            "depends_on": [names[d] for d in n.get("depends_on", {}).get("nodes", []) if d in names],
            # compiled SQL without the database name, so lineage reads schema.table like everywhere else
            "transform": sql.replace(f'"{n["database"]}".', "") if model else "SELECT * FROM source",
            "contract": {"columns": columns},
            # the model file exactly as it is, so a rollback puts back the same file
            "_yaml": (project / n["original_file_path"]).read_text() if model else n["checksum"]["checksum"], "_path": project / n["original_file_path"], "_dbt": n["resource_type"],
            "_tests": tests.get(name, set()), "_project": project, "_dialect": dialect,
        }
    return pipelines


def model_sql(sql: str, pipelines: dict, model: str) -> str:
    """SQL that reads tables by schema.table, as the model's new file: reading them with ref(), with its config blocks kept."""
    current = pipelines[model]["_yaml"]
    if "is_incremental" in current:  # what it does only exists as a template; compiled SQL has lost half of it
        raise patches.PatchError(f"{model} is an incremental model, so rewriting it from its compiled SQL would lose logic: escalate")
    config = "".join(f"{block}\n\n" for block in re.findall(r"\{\{\s*config\(.*?\)\s*\}\}", current, re.DOTALL))
    targets = {p["target"]: pid for pid, p in pipelines.items()}
    tree = sqlglot.parse_one(sql, read=_reads(pipelines[model]))
    for table in list(tree.find_all(exp.Table)):
        if (pid := targets.get(f"{table.db}.{table.name}")) is not None:
            table.replace(exp.Table(this=exp.to_identifier(f"__ref_{pid}__"), alias=table.args.get("alias")))
    out = tree.sql(dialect=pipelines[model]["_dialect"], pretty=True)
    if re.search(r"\{[{%#]", out):  # dbt runs a template even inside a string, with its own login: data must not write the model
        raise patches.PatchError("the SQL may not contain {{, {% or {#: dbt would run it as a template")
    return config + re.sub(r'"?__ref_(\w+?)__"?', r"{{ ref('\1') }}", out)


def accept_shape(pipelines: dict, con, db, raw: str, incident_id: int, after_run: int) -> dict:
    """A deployed fix handles the raw table's new shape, so make it the contract and restart drift history from it.

    Returns the contract file as it was, so a rollback can put it back.
    """
    path = pipelines[raw]["_project"] / CONTRACTS
    before = path.read_text()
    contracts = yaml.safe_load(before)
    _refresh(con)
    contracts["contracts"][raw]["columns"] = detector.schema(con, pipelines[raw]["target"])
    path.write_text(yaml.safe_dump(contracts, sort_keys=False))
    pipelines[raw]["contract"]["columns"] = {c: {**pipelines[raw]["contract"]["columns"].get(c, {}), "type": t}
                                            for c, t in contracts["contracts"][raw]["columns"].items()}
    with db:
        db.executemany("INSERT INTO drift_resets (pipeline, after_run, incident_id) VALUES (?, ?, ?)",
                       [(pid, after_run, incident_id) for pid in [raw, *lineage.downstream(pipelines, raw)]])
    return {"path": str(path), "text": before}


def shim(sql: str, raw: str, mapping: str, p: dict) -> str:
    """Model p's SQL with the raw table read through mapping (a DuckDB SELECT from it), in the dialect of p's transform."""
    tree = sqlglot.parse_one(sql, read=_reads(p))
    for table in list(tree.find_all(exp.Table)):
        if f"{table.db}.{table.name}" == raw:
            table.replace(exp.paren(sqlglot.parse_one(mapping, read="duckdb")).as_(table.alias or table.name))
    return tree.sql(dialect=_reads(p), pretty=True)


def run_one(project: Path, con, db):
    """run(p) for runner.run_cycle: build one model through dbt (with its tests), then check its table."""
    # shortcut: one dbt call per model (a few seconds each); for projects with hundreds of models, build a DAG level per call
    def run(p: dict):
        _see(con, [p["target"].split(".")[0]])
        run_id = db.execute("INSERT INTO runs (pipeline, version, status, started_at) VALUES (?, ?, 'running', ?)",
                            (p["id"], p["_version"], store.now())).lastrowid
        db.commit()
        error = affected = rows = None
        dbt_failures = []
        if p["_dbt"] == "model":
            for r in dbt(project, "build", "--select", p["id"]).get("results", []):
                if r["status"] in ("error", "fail") and r["unique_id"].startswith("model."):
                    error = f"dbt: {r['message']}"
                elif r["status"] in ("error", "fail"):
                    dbt_failures.append({"check": f"dbt:{r['unique_id'].split('.')[2]}", "passed": False,
                                         "observed": r.get("message") or r["status"], "expected": "dbt test passes"})
        if error is None:
            try:
                _refresh(con)
                _settle(con, p["target"])
                observed, results = detector.check(con, db, p, p["target"])
                failed, affected = runner.record_checks(db, run_id, p["id"], observed, results + dbt_failures)
                rows = con.execute(f"SELECT count(*) FROM {p['target']}").fetchone()[0]
                error = failed and f"failed checks: {failed}"
            except duckdb.Error as e:  # the table is gone or unreadable
                error = f"{type(e).__name__}: {e}"
        status = "failed" if error else "success"
        db.execute("UPDATE runs SET status = ?, rows = ?, ended_at = ?, error = ? WHERE id = ?", (status, rows, store.now(), error, run_id))
        db.commit()
        return run_id, status, error, affected
    return run


def sandbox_run(project: Path, pipelines: dict, con, db, failed: str, files: dict[str, str]) -> dict:
    """Test new model files {model: SQL}, the one to fix first, in the shape sandbox.run reports.

    failed: where the incident opened. dbt builds the changed models and everything the failure reaches into the profile's sandbox target, reading everything else from
    production (--defer); then DataSentinel checks each sandbox table against that pipeline's production history.
    """
    model = next(iter(files))
    held_back = runner.blocked(pipelines, db, {failed, model})
    if untested := sorted(held_back & files.keys()):
        return {"passed": False, "error": f"{', '.join(untested)} waits for another open incident, so it can't be tested yet", "pipelines": []}
    chain = [pid for pid in lineage.chain(pipelines, failed, model) if pid not in held_back]
    with tempfile.TemporaryDirectory() as tmp:
        copy, state = Path(tmp) / "project", Path(tmp) / "state"
        shutil.copytree(project, copy, ignore=shutil.ignore_patterns("target", "logs"))
        state.mkdir()
        shutil.copy(project / "target" / "manifest.json", state)  # production, as load() last compiled it
        for pid, sql in files.items():
            (copy / pipelines[pid]["_path"].relative_to(project)).write_text(sql)
        try:
            results = dbt(copy, "build", "--select", *chain, "--exclude", "resource_type:seed", "--target", "sandbox",
                          "--defer", "--state", str(state))
        except RuntimeError as e:  # the SQL doesn't even compile
            return {"passed": False, "error": str(e), "pipelines": []}
    _refresh(con)
    _see(con, {re.sub('["`]', "", r["relation_name"]).split(".")[1] for r in results["results"] if r.get("relation_name")})  # the sandbox dataset
    report = {"passed": True, "error": None, "pipelines": []}
    for pid in chain:
        p = pipelines[pid]
        node = next((r for r in results["results"] if r["unique_id"].split(".")[-1] == pid and r["unique_id"].startswith("model.")), None)
        entry = {"id": pid, "passed": False, "rows": None, "failures": []}
        report["pipelines"].append(entry)
        if node is None or node["status"] != "success":
            entry["failures"].append(f"dbt: {node['message'] if node else 'not built'}")
        else:
            target = re.sub('["`]', "", node["relation_name"].split(".", 1)[1])  # "shop"."schema"."table" -> schema.table
            _settle(con, target)
            _, checks = detector.check(con, db, p, target)
            entry["rows"] = con.execute(f"SELECT count(*) FROM {target}").fetchone()[0]
            entry["failures"] = [detector.describe(r) for r in checks if not r["passed"]] + [
                f"dbt test {r['unique_id'].split('.')[2]}: {r['message']}" for r in results["results"]
                if r["unique_id"] in p["_tests"] and r["status"] in ("fail", "error")]
            if pid == model:
                entry["profile"] = detector.profile(con, target)
                # checks can't tell a repaired table from one with the bad rows deleted; exact duplicates may go
                records = con.execute(f"SELECT count(*) FROM (SELECT DISTINCT * FROM {p['target']})").fetchone()[0]
                if entry["rows"] < records:
                    entry["failures"].append(f"deletes data: {records - entry['rows']} of {records} different rows now in {pid} are missing"
                                             " from the output; if the data is bad or missing, escalate")
                if failed in p["depends_on"]:  # and a column empties or fills up, against the raw table the model reads
                    # shortcut: matches columns by name, so a renamed one isn't compared; a model that filters or joins can be refused wrongly
                    raw = pipelines[failed]["target"]
                    for col, (_, ref) in detector.fields(con, raw).items():
                        if (now := entry["profile"].get(col)) is None:
                            continue
                        nulls, missing = con.execute(f"SELECT (SELECT count(*) - count({ref}) FROM {raw}),"
                                                     f" (SELECT count(*) FROM (SELECT DISTINCT * FROM {raw}) WHERE {ref} IS NULL)").fetchone()
                        if now.get("nulls", 0) > nulls:
                            entry["failures"].append(f"empties data: {col} has {now['nulls']} empty values, {raw} has {nulls}")
                        elif now.get("nulls", 0) < missing:
                            entry["failures"].append(f"makes data up: {col} is empty in {missing} records of {raw} but in only"
                                                     f" {now.get('nulls', 0)} of the output; if the data is missing, escalate")
        entry["passed"] = not entry["failures"]
        if not entry["passed"]:
            report["passed"] = False
            break  # one clear reason is the most useful feedback
    return report
