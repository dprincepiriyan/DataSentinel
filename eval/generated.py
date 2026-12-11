"""Generated break scenarios: each kind of break applied to every column of the demo APIs it suits.

None were used to build or tune the fixers, so all of them measure how the fixers do on breaks they haven't seen.
A seed picks the sample, so every fixer and every run gets the same scenarios.
"""
import re
from datetime import datetime, timezone
from random import Random

from demo.generate import CONTRACTS
from demo.mock_sources import BREAKS, ROUTES

RESOURCES = [r for rs in ROUTES.values() for r in rs]  # the API sources; the CRM database isn't served over HTTP


def _epoch(value, scale):
    return value and int(datetime.fromisoformat(value).replace(tzinfo=timezone.utc).timestamp() * scale)


def _field(rs, field, f):
    return [{**r, field: f(r[field])} for r in rs]


# kind: (does a column suit it?, how a column is broken, causes that count as right, can a patch restore the data?)
# A column check gets the column's contract spec, or None for a break of the whole resource.
KINDS = {
    "rename": (lambda s: s is not None, None, {"schema_change"}, True),
    "as_text": (lambda s: s and s["type"] in ("DOUBLE", "BIGINT"), lambda rs, f: _field(rs, f, lambda v: v if v is None else str(v)), {"schema_change"}, True),
    "epoch_s": (lambda s: s and s["type"] == "TIMESTAMP", lambda rs, f: _field(rs, f, lambda v: _epoch(v, 1)), {"schema_change"}, True),
    "epoch_ms": (lambda s: s and s["type"] == "TIMESTAMP", lambda rs, f: _field(rs, f, lambda v: _epoch(v, 1000)), {"schema_change"}, True),
    "times_100": (lambda s: s and s["type"] == "DOUBLE", lambda rs, f: _field(rs, f, lambda v: v if v is None else round(v * 100, 4)), {"bad_values"}, True),
    "nested": (lambda s: s is not None, lambda rs, f: [{**{k: v for k, v in r.items() if k != f}, "details": {f: r[f]}} for r in rs], {"schema_change"}, True),
    "upper_case": (lambda s: s and "accepted" in s, lambda rs, f: _field(rs, f, lambda v: v and v.upper()), {"bad_values", "schema_change"}, True),
    "duplicates": (lambda s: s is None, lambda rs, f: rs + rs[: max(1, len(rs) // 10)], {"bad_values"}, True),
    "dropped": (lambda s: s is not None, lambda rs, f: [{k: v for k, v in r.items() if k != f} for r in rs], {"schema_change"}, False),
    "nulls": (lambda s: s and s.get("not_null"), lambda rs, f: [{**r, f: None} if i % 5 == 0 else r for i, r in enumerate(rs)], {"bad_values"}, False),
    "most_missing": (lambda s: s is None, lambda rs, f: rs[: max(1, len(rs) // 5)], {"volume_anomaly"}, False),
    "empty": (lambda s: s is None, lambda rs, f: [], {"source_outage"}, False),
}


def _renamed(field: str, rng: Random) -> str:
    camel = re.sub(r"_(\w)", lambda m: m.group(1).upper(), field)
    return rng.choice([f for f in (camel, f"{field}_value", f"src_{field}", field.upper()) if f != field])


def all_scenarios() -> list[tuple]:
    """Every (kind, resource, column) a kind suits; column is None for whole-resource breaks."""
    out = []
    for resource in RESOURCES:
        columns = CONTRACTS[f"raw_{resource}"]
        for kind, (suits, *_) in KINDS.items():
            out += [(kind, resource, None)] if suits(None) else [(kind, resource, c) for c, spec in columns.items() if suits(spec)]
    return out


def scenarios(n: int, seed: int = 7) -> dict[str, tuple]:
    """Register n generated breaks with the mock sources; returns {name: (breaks, accepted causes, fixable)} like run_eval."""
    rng = Random(seed)
    everything = all_scenarios()
    by_kind = {k: [s for s in everything if s[0] == k] for k in KINDS}
    for group in by_kind.values():
        rng.shuffle(group)
    picked = []
    while len(picked) < n and any(by_kind.values()):  # round robin, so rare kinds count as much as common ones
        picked += [by_kind[k].pop() for k in KINDS if by_kind[k]][: n - len(picked)]
    out = {}
    for kind, resource, column in sorted(picked):
        name = f"{kind}:{resource}" + (f".{column}" if column else "")
        _, apply, causes, fixable = KINDS[kind]
        if kind == "rename":
            new = _renamed(column, rng)
            BREAKS[name] = (resource, lambda rs, c=column, n=new: [{(n if k == c else k): v for k, v in r.items()} for r in rs])
        else:
            BREAKS[name] = (resource, lambda rs, a=apply, c=column: a(rs, c))
        out[name] = ([name], causes, fixable)
    return out
