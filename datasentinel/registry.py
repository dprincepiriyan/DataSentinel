"""Loads pipeline YAML definitions, validates them and records versions."""
import re
from graphlib import TopologicalSorter
from pathlib import Path

import yaml
from sqlglot import exp, parse_one
from sqlglot.errors import SqlglotError

from . import store

REQUIRED = {"id", "source", "target"}
NAME = r"[a-z_][a-z0-9_]*"


class Dumper(yaml.SafeDumper):
    def ignore_aliases(self, data):  # write shared contract specs out in full, not as &id001 anchors
        return True


# multi-line SQL as readable YAML blocks
Dumper.add_representer(str, lambda d, s: d.represent_scalar("tag:yaml.org,2002:str", s, style="|" if "\n" in s else None))


def dump(definition: dict) -> str:
    return yaml.dump(definition, Dumper=Dumper, sort_keys=False)


def load(pipelines_dir) -> dict[str, dict]:
    """Return {pipeline_id: definition}. Raises ValueError on any bad definition, including a dependency cycle."""
    pipelines = {}
    for path in sorted(Path(pipelines_dir).glob("*.yaml")):
        text = path.read_text()
        try:
            p = yaml.safe_load(text)
        except yaml.YAMLError as e:
            raise ValueError(f"{path.name}: not valid YAML: {e}") from None
        if not isinstance(p, dict):
            raise ValueError(f"{path.name}: not a mapping")
        if missing := REQUIRED - p.keys():
            raise ValueError(f"{path.name}: missing {sorted(missing)}")
        if not isinstance(p["source"], dict) or "type" not in p["source"] or not isinstance(p["target"], str):
            raise ValueError(f"{path.name}: source needs a type and target must be text")
        if p["id"] in pipelines:
            raise ValueError(f"{path.name}: duplicate id {p['id']}")
        if not isinstance(p["id"], str) or not re.fullmatch(NAME, p["id"]):  # also used as a table and folder name
            raise ValueError(f"{path.name}: id may only have lower-case letters, digits and _, got {p['id']!r}")
        if not re.fullmatch(rf"{NAME}\.{NAME}", p["target"]):
            raise ValueError(f"{path.name}: target must be schema.table, got {p['target']!r}")
        if p["source"]["type"] == "warehouse" and "transform" not in p:
            raise ValueError(f"{path.name}: warehouse pipelines need a transform")
        p.setdefault("transform", "SELECT * FROM source")
        p.setdefault("depends_on", [])
        p["_yaml"], p["_path"] = text, path
        pipelines[p["id"]] = p

    for p in pipelines.values():
        if unknown := set(p["depends_on"]) - pipelines.keys():
            raise ValueError(f"{p['id']}: unknown depends_on {sorted(unknown)}")
        try:
            check_reads(p["transform"], p, pipelines)
        except ValueError as e:
            raise ValueError(f"{p['id']}: {e}") from None
    order(pipelines)  # fail fast on cycles
    return pipelines


def check_reads(sql: str, p: dict, pipelines: dict) -> None:
    """Raise ValueError unless sql reads exactly the tables p's depends_on provide.

    Lineage and the circuit breaker trust depends_on, so it must match what the SQL actually reads.
    """
    try:
        read = {f"{t.db}.{t.name}" for t in parse_one(sql, read="duckdb").find_all(exp.Table) if t.db}
    except SqlglotError as e:  # ParseError, and TokenError for things like an unclosed quote
        raise ValueError(f"transform does not parse: {e}") from None
    declared = {pipelines[d]["target"] for d in p["depends_on"]}
    if read != declared:
        raise ValueError(f"SQL reads {sorted(read)} but depends_on provides {sorted(declared)}")


def order(pipelines: dict) -> list[str]:
    """Pipeline ids, upstream before downstream."""
    return list(TopologicalSorter({pid: p["depends_on"] for pid, p in pipelines.items()}).static_order())


def sync_versions(db, pipelines: dict, created_by: str = "registry") -> None:
    """Record a new active version for every pipeline whose YAML changed; sets p['_version']."""
    for pid, p in pipelines.items():
        active = db.execute(
            "SELECT version, yaml FROM pipeline_versions WHERE pipeline = ? AND active = 1", (pid,)
        ).fetchone()
        if active and active["yaml"] == p["_yaml"]:
            p["_version"] = active["version"]
            continue
        latest = db.execute("SELECT MAX(version) FROM pipeline_versions WHERE pipeline = ?", (pid,)).fetchone()[0]
        p["_version"] = (latest or 0) + 1
        with db:
            db.execute("UPDATE pipeline_versions SET active = 0 WHERE pipeline = ?", (pid,))
            db.execute(
                "INSERT INTO pipeline_versions (pipeline, version, yaml, created_at, created_by) VALUES (?, ?, ?, ?, ?)",
                (pid, p["_version"], p["_yaml"], store.now(), created_by),
            )
