"""Extract one batch from a source and land it as a file the warehouse can read."""
import shutil
from pathlib import Path

import duckdb
import httpx

http = httpx.Client(timeout=30)  # module-level so tests can swap in a client for the mock app


def sql_str(value) -> str:
    return "'" + str(value).replace("'", "''") + "'"


def extract(source: dict, dest: Path) -> Path:
    """Land a batch at dest (+ suffix) and return its path."""
    dest.parent.mkdir(parents=True, exist_ok=True)
    kind = source["type"]
    if kind == "rest_api":
        response = http.get(source["url"])
        response.raise_for_status()
        path = dest.with_suffix(".json")
        path.write_bytes(response.content)
    elif kind == "file":  # a file a partner drops somewhere, local or at a URL; DuckDB reads it by its extension
        suffix = Path(source["path"].split("?")[0]).suffix
        if suffix not in (".parquet", ".csv", ".json"):
            raise ValueError(f"file sources must be .parquet, .csv or .json, got {source['path']!r}")
        path = dest.with_suffix(suffix)
        if source["path"].startswith(("http://", "https://")):
            with http.stream("GET", source["path"]) as response, path.open("wb") as out:
                response.raise_for_status()
                for chunk in response.iter_bytes():
                    out.write(chunk)
        else:
            shutil.copyfile(source["path"], path)
    elif kind == "duckdb":  # stands in for an operational database; Postgres would attach the same way
        path = dest.with_suffix(".parquet")
        with duckdb.connect(source["path"], read_only=True) as con:
            con.execute(f"COPY ({source['query']}) TO {sql_str(path)} (FORMAT parquet)")
    else:
        raise ValueError(f"unknown source type {kind!r}")
    return path
