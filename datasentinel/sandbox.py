"""Try a patch on copies of the data, never on the warehouse."""
import tempfile
import threading
from contextlib import contextmanager
from pathlib import Path

import duckdb

from . import detector, lineage, runner
from .connectors import sql_str


QUERY_SECONDS = 60


@contextmanager
def time_limit(ws):
    """Stop whatever ws is running after QUERY_SECONDS: one forgotten join condition must not hang the platform."""
    timer = threading.Timer(QUERY_SECONDS, ws.interrupt)
    timer.daemon = True
    timer.start()
    try:
        yield
    except duckdb.InterruptException:
        raise duckdb.OperationalError(f"stopped after {QUERY_SECONDS} seconds; is a join condition missing?") from None
    finally:
        timer.cancel()


def workspace(con, copies: dict[str, str]):
    """In-memory DuckDB holding copies of {name: relation in the warehouse connection}, with file and network access locked off."""
    ws = duckdb.connect()
    with tempfile.TemporaryDirectory() as tmp:
        for i, (name, relation) in enumerate(copies.items()):
            path = Path(tmp) / f"{i}.parquet"
            con.execute(f"COPY (SELECT * FROM {relation}) TO {sql_str(path)} (FORMAT parquet)")
            if "." in name:
                ws.execute(f"CREATE SCHEMA IF NOT EXISTS {name.split('.')[0]}")
            ws.execute(f"CREATE TABLE {name} AS SELECT * FROM {sql_str(path)}")
    ws.execute("SET TimeZone = 'UTC'")  # same as the runner, so a date fix gives the same result everywhere
    ws.execute("SET memory_limit = '4GB'")
    ws.execute("SET temp_directory = ''")  # too big for memory is an error, not a full disk
    ws.execute("SET enable_external_access = false")  # patched SQL may come from an LLM
    ws.execute("SET lock_configuration = true")
    return ws


def existing_tables(con) -> set[str]:
    return {f"{s}.{t}" for s, t in con.execute("SELECT schema_name, table_name FROM duckdb_tables() WHERE NOT temporary").fetchall()}


def run(changed: list[str], pipelines: dict, con, db, batch: str | None) -> dict:
    """Run the pipeline to fix and everything healthy downstream of it on copies, with all their checks.

    changed: the pipelines a patch changed, the one to fix first; pipelines: all of them, with the patch applied.
    batch: the landed source file to test a raw pipeline on (the quarantined batch).
    """
    root = changed[0]
    chain = [root, *lineage.downstream(pipelines, root)]
    # a pipeline further down with its own open incident fails whatever this fix does; its own recovery tests that part
    broken = runner.open_breakers(db).keys() & set(chain[1:])
    skipped = broken | {pid for b in broken for pid in lineage.downstream(pipelines, b)}
    if untested := sorted(skipped & set(changed)):
        return {"passed": False, "error": f"{', '.join(untested)} has its own open incident, so it can't be changed here", "pipelines": []}
    chain = [pid for pid in chain if pid not in skipped]
    produced = {pipelines[pid]["target"] for pid in chain}
    inputs = {pipelines[d]["target"] for pid in chain for d in pipelines[pid]["depends_on"]} - produced
    copies = {t: t for t in sorted(inputs & existing_tables(con))}  # a missing input shows up as a clear SQL error below
    if pipelines[root]["source"]["type"] != "warehouse":
        if not batch:
            return {"passed": False, "error": "no source batch to test on (the extract itself failed)", "pipelines": []}
        copies["source"] = sql_str(batch)
    ws = workspace(con, copies)
    report = {"passed": True, "error": None, "pipelines": []}
    try:
        for pid in chain:
            p = pipelines[pid]
            entry = {"id": pid, "passed": False, "rows": None, "failures": []}
            report["pipelines"].append(entry)
            try:
                with time_limit(ws):
                    _run_one(ws, db, p, entry, is_root=pid == root)
            except duckdb.Error as e:
                entry["failures"].append(f"{type(e).__name__}: {e}")
            entry["passed"] = not entry["failures"]
            if not entry["passed"]:
                report["passed"] = False
                break  # one clear reason is the most useful feedback
    finally:
        ws.close()
    return report


def _run_one(ws, db, p: dict, entry: dict, is_root: bool) -> None:
    """Run one pipeline in the workspace, put what it did in entry, and load its output if every check passed."""
    ws.execute(f"CREATE OR REPLACE TEMP TABLE _output AS {p['transform']}")
    _, checks = detector.check(ws, db, p, "_output")
    entry["rows"] = ws.execute("SELECT count(*) FROM _output").fetchone()[0]
    entry["failures"] = [detector.describe(r) for r in checks if not r["passed"]]
    if is_root:
        entry["profile"] = detector.profile(ws, "_output")
        if p["source"]["type"] != "warehouse":  # checks can't tell a repaired batch from one with the bad records deleted
            records = ws.execute("SELECT count(*) FROM (SELECT DISTINCT * FROM source)").fetchone()[0]
            if entry["rows"] < records:
                entry["failures"].append(f"deletes data: {records - entry['rows']} of {records} different source records are missing from the output")
            before = detector.profile(ws, "source")
            entry["failures"] += [f"empties data: {col} has {new} empty values, the source has {old}" for col, now in entry["profile"].items()
                                  if col in before and (new := now.get("nulls", 0)) > (old := before[col].get("nulls", 0))]
            # and the other way round, whatever SQL did it; exact duplicates may go, so count each source record once
            for col, (_, ref) in detector.fields(ws, "source").items():
                missing = ws.execute(f"SELECT count(*) FROM (SELECT DISTINCT * FROM source) WHERE {ref} IS NULL").fetchone()[0] if before[col].get("nulls") else 0
                if (now := entry["profile"].get(col)) and now.get("nulls", 0) < missing:
                    entry["failures"].append(f"makes data up: {col} is empty in {missing} source records but in only {now.get('nulls', 0)} of the output;"
                                             " if the data is missing, escalate")
    if not entry["failures"]:
        ws.execute(f"CREATE SCHEMA IF NOT EXISTS {p['target'].split('.')[0]}")
        ws.execute(f"CREATE OR REPLACE TABLE {p['target']} AS SELECT * FROM _output")
