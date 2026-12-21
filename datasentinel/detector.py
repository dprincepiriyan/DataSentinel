"""Schema drift and data quality checks on a pipeline's output, run before it is loaded."""
import json
from datetime import datetime, timezone
from statistics import median

HISTORY = 7                 # good runs to compare against
VOLUME_BAND = (0.5, 2.0)    # allowed row count ratio vs the median of history
MEAN_BAND = (1 / 3, 3.0)    # allowed mean ratio vs the median of history
MAX_DATE_SHIFT = 366 * 86400  # seconds the average date may move vs the median of history
NUMERIC = ("TINYINT", "SMALLINT", "INTEGER", "BIGINT", "HUGEINT", "FLOAT", "DOUBLE", "DECIMAL")


def ident(name: str) -> str:
    """Quote an identifier: column names come from source data, so they are untrusted."""
    return '"' + name.replace('"', '""') + '"'


def schema(con, table: str) -> dict[str, str]:
    """Column -> DuckDB type, with struct fields flattened to parent.child."""
    return {name: typ for name, (typ, _) in fields(con, table).items()}


def fields(con, table: str) -> dict[str, tuple[str, str]]:
    """Like schema, but column -> (type, SQL that reads it). The name alone can't tell a nested a.b from a field called "a.b"."""
    return _fields(con, f"SELECT * FROM {table}", "", "")


def _fields(con, query: str, prefix: str, path: str) -> dict[str, tuple[str, str]]:
    out = {}
    for name, typ in con.execute(f"SELECT column_name, column_type FROM (DESCRIBE {query})").fetchall():
        if typ.startswith("STRUCT("):  # DuckDB only expands one struct level per star, so recurse via subqueries
            out.update(_fields(con, f"SELECT {ident(name)}.* FROM ({query})", f"{prefix}{name}.", f"{path}{ident(name)}."))
        else:
            out[prefix + name] = typ, path + ident(name)
    return out


def epoch_sql(con, table: str, ref: str, to: str, postgres: bool = False) -> str | None:
    """SQL that turns a whole-number column back into a date or timestamp, or None if it is empty.

    The unit comes from the data: for dates after 1973, seconds, milliseconds and microseconds since 1970 can't overlap.
    """
    largest = con.execute(f"SELECT max(abs(CAST({ref} AS HUGEINT))) FROM {table}").fetchone()[0]
    if largest is None:
        return None
    per_second = 1 if largest < 1e11 else 1_000 if largest < 1e14 else 1_000_000
    if postgres:
        sql = f"to_timestamp({ref} / {per_second}.0) AT TIME ZONE 'UTC'"
    else:
        sql = f"make_timestamp(CAST({ref} AS BIGINT) * {1_000_000 // per_second})"
    return f"CAST({sql} AS DATE)" if to == "DATE" else sql


def shape(text: str) -> str:
    """What a value looks like, not what it says: letters become X or x, digits 9 (Asha.Rao@mail.com -> Xxxx.Xxx@xxxx.xxx).

    For sensitive columns: enough to see capitals, cut-off codes or a number where a date should be, not who anyone is.
    """
    return "".join("9" if c.isnumeric() else ("X" if c.isupper() else "x") if c.isalpha() else c for c in text)


def shape_sql(ref: str) -> str:
    """shape() in SQL."""
    # other letters first (letters that are not upper case), or the X just written would be turned into x
    letters = f"regexp_replace(regexp_replace(CAST({ref} AS VARCHAR), '[^\\P{{L}}\\p{{Lu}}]', 'x', 'g'), '\\p{{Lu}}', 'X', 'g')"
    return f"regexp_replace({letters}, '\\p{{N}}', '9', 'g')"


def shape_profile(profile: dict, columns: set[str]) -> dict:
    """A profile with the values of these columns shaped."""
    def hide(stats):
        return {k: list(dict.fromkeys(map(shape, v))) if k == "values" else shape(v) if k in ("min", "max", "avg") else v for k, v in stats.items()}
    return {c: hide(stats) if c in columns else stats for c, stats in profile.items()}


def diff_schema(expected: dict, observed: dict) -> dict:
    return {
        "removed": sorted(expected.keys() - observed.keys()),
        "added": {c: observed[c] for c in sorted(observed.keys() - expected.keys())},
        "type_changed": {c: [expected[c], observed[c]] for c in sorted(expected.keys() & observed.keys()) if expected[c] != observed[c]},
    }


def describe(result: dict) -> str:
    """One readable line for a failed check."""
    if result["check"].startswith("mean_date:"):
        return f"{result['check']}: observed {_day(result['observed'])}, expected {result['expected']}"
    if result["check"] != "schema":
        return f"{result['check']}: observed {result['observed']}, expected {result['expected']}"
    d = json.loads(result["observed"])
    parts = [f"removed {', '.join(d['removed'])}"] if d["removed"] else []
    parts += [f"added {', '.join(f'{c} {t}' for c, t in d['added'].items())}"] if d["added"] else []
    parts += [f"type changed {c} {a} -> {b}" for c, (a, b) in d["type_changed"].items()]
    return "schema: " + "; ".join(parts)


def _history(db, pipeline: str, check: str) -> list[float]:
    rows = db.execute(
        """SELECT c.observed FROM check_results c JOIN runs r ON r.id = c.run_id
           WHERE r.pipeline = ? AND r.status = 'success' AND c.check_name = ? AND c.observed IS NOT NULL
             AND r.id > coalesce((SELECT max(after_run) FROM drift_resets WHERE pipeline = r.pipeline), 0)
           ORDER BY r.id DESC LIMIT ?""",
        (pipeline, check, HISTORY),
    ).fetchall()
    return [float(r[0]) for r in rows]


def _drift(db, pipeline, check, value, band, error=0.0) -> dict:
    """error: the value's standard error. Being out of the band by less than two of them can be chance."""
    past = _history(db, pipeline, check)
    base = median(past) if past else None
    if value is None or not base:
        return {"check": check, "passed": True, "observed": value, "expected": "no history yet"}
    low, high = sorted((base * band[0], base * band[1]))  # a negative average turns the limits around
    if check == "volume":  # or near the last good run: in a steady climb or fall, such as after a lockdown, the median lags far behind
        low, high = min(low, past[0] * band[0]), max(high, past[0] * band[1])
    # an error over a third of the average means a few rows make it: perhaps one corrupt value, so no benefit of the doubt
    margin = 2 * error if error < abs(value) / 3 else 0
    return {"check": check, "passed": low - margin <= value <= high + margin, "observed": round(value, 4),
            "expected": f"between {low:.4g} and {high:.4g} (median of last {len(past)} good runs: {base:.4g})"}


def _date_drift(db, pipeline, check, value) -> dict:
    # against the last good run, not the median: dates move forward, and a median of runs lags further the rarer the runs
    past = _history(db, pipeline, check)
    if value is None or not past:
        return {"check": check, "passed": True, "observed": value, "expected": "no history yet"}
    return {"check": check, "passed": abs(value - past[0]) <= MAX_DATE_SHIFT, "observed": value,
            "expected": f"within a year of {_day(past[0])}, the last good run's average"}


def _day(epoch: float) -> str:
    return str(datetime.fromtimestamp(epoch, timezone.utc).date()) if abs(epoch) < 2e11 else f"{epoch:.4g} seconds since 1970"


def profile(con, table: str) -> dict:
    """What each column holds: nulls, then all values if there are few, otherwise the range (and average for numbers)."""
    out = {}
    for col, (typ, q) in fields(con, table).items():
        nulls, distinct = con.execute(f"SELECT count(*) - count({q}), count(DISTINCT {q}) FROM {table}").fetchone()
        if distinct <= 8:
            stats = {"values": [str(r[0]) for r in con.execute(f"SELECT DISTINCT {q} AS v FROM {table} WHERE {q} IS NOT NULL ORDER BY v").fetchall()]}
        else:
            low, high = con.execute(f"SELECT min({q}), max({q}) FROM {table}").fetchone()
            stats = {"min": str(low), "max": str(high)}
            if typ.startswith(NUMERIC):
                stats["avg"] = f"{con.execute(f'SELECT avg({q}) FROM {table}').fetchone()[0]:.6g}"
        out[col] = {"type": typ, **({"nulls": nulls} if nulls else {}), **stats}
    return out


def _count(con, table, where, params=()) -> int:
    return con.execute(f"SELECT count(*) FROM {table} WHERE {where}", params).fetchone()[0]


def check(con, db, p: dict, table: str) -> tuple[dict, list[dict]]:
    """Return (observed schema, check results). Each result: check, passed, observed, expected."""
    found = fields(con, table)  # a nested a.b is read as "a"."b"
    observed = {name: typ for name, (typ, _) in found.items()}
    columns = p.get("contract", {}).get("columns", {})
    results = []

    if columns:
        expected = {c: spec["type"] for c, spec in columns.items()}
    else:  # no contract: the last good run's schema is the contract
        row = db.execute(
            """SELECT s.schema_json FROM schema_snapshots s JOIN runs r ON r.id = s.run_id
               WHERE r.pipeline = ? AND r.status = 'success' ORDER BY r.id DESC LIMIT 1""",
            (p["id"],),
        ).fetchone()
        expected = row and json.loads(row[0])
    if expected:
        d = diff_schema(expected, observed)
        results.append({"check": "schema", "passed": not (d["removed"] or d["type_changed"]),
                        "observed": json.dumps(d), "expected": "no removed or retyped columns"})

    key = p.get("contract", {}).get("unique", [])  # rows unique by several columns together, e.g. product and warehouse
    if key and set(key) <= observed.keys():
        n = con.execute(f"SELECT count(*) - count(DISTINCT ({', '.join(found[c][1] for c in key)})) FROM {table}").fetchone()[0]
        results.append({"check": f"unique:{'+'.join(key)}", "passed": n == 0, "observed": f"{n} duplicates", "expected": "0 duplicates"})

    rows = con.execute(f"SELECT count(*) FROM {table}").fetchone()[0]
    results.append({"check": "row_count", "passed": rows >= 1, "observed": rows, "expected": ">= 1"})
    results.append(_drift(db, p["id"], "volume", rows, VOLUME_BAND))

    for col, spec in columns.items():
        if observed.get(col) != spec["type"]:
            continue  # already reported by the schema check, and comparisons on the wrong type are meaningless
        q = found[col][1]
        if spec.get("not_null"):
            n = _count(con, table, f"{q} IS NULL")
            results.append({"check": f"not_null:{col}", "passed": n == 0, "observed": f"{n} nulls", "expected": "0 nulls"})
        if spec.get("unique"):
            n = con.execute(f"SELECT count({q}) - count(DISTINCT {q}) FROM {table}").fetchone()[0]
            results.append({"check": f"unique:{col}", "passed": n == 0, "observed": f"{n} duplicates", "expected": "0 duplicates"})
        if "min" in spec:
            n = _count(con, table, f"{q} < ?", [spec["min"]])
            results.append({"check": f"min:{col}", "passed": n == 0, "observed": f"{n} rows below", "expected": f">= {spec['min']}"})
        if "accepted" in spec:
            n = _count(con, table, f"{q} IS NOT NULL AND {q} NOT IN (SELECT unnest(?))", [spec["accepted"]])
            results.append({"check": f"accepted:{col}", "passed": n == 0, "observed": f"{n} unexpected values",
                            "expected": f"one of {spec['accepted']}"})
        if spec["type"].startswith(NUMERIC):
            mean, error = con.execute(f"SELECT avg({q}), sem({q}) FROM {table}").fetchone()
            results.append(_drift(db, p["id"], f"mean:{col}", mean, MEAN_BAND, error or 0))
        elif spec["type"] in ("TIMESTAMP", "DATE"):
            mean = con.execute(f"SELECT avg(epoch({q})) FROM {table}").fetchone()[0]
            results.append(_date_drift(db, p["id"], f"mean_date:{col}", mean))
    return observed, results


def only_drift(failed_checks: list[str]) -> bool:
    """True if every failed check compares with history, so a person can accept the data as the new normal."""
    return bool(failed_checks) and all(c == "volume" or c.startswith(("mean:", "mean_date:")) for c in failed_checks)


def affected_columns(failed: list[dict]) -> list[str] | None:
    """Columns the failed checks point at, or None when the whole table is suspect."""
    columns = set()
    for r in failed:
        if r["check"] == "schema":
            d = json.loads(r["observed"])
            columns |= set(d["removed"]) | set(d["type_changed"])
        elif r["check"].split(":")[0] in ("not_null", "min", "accepted", "mean", "mean_date"):
            columns.add(r["check"].split(":", 1)[1])
        else:  # row_count, volume, unique: duplicates or missing rows skew every column
            return None
    return sorted(columns)
