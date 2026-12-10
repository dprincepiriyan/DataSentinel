from graphlib import CycleError

import duckdb
import pytest
from fastapi.testclient import TestClient

from datasentinel import connectors, registry, runner, store
from demo import generate, mock_sources


@pytest.fixture
def env(tmp_path, monkeypatch):
    generate.generate(tmp_path / "pipelines", tmp_path / "crm.duckdb", "http://mock")
    monkeypatch.setattr(connectors, "http", TestClient(mock_sources.app))
    db = store.connect(tmp_path / "state.db")
    con = duckdb.connect(str(tmp_path / "warehouse.duckdb"))
    return tmp_path, db, con


def cycle(env, pipelines=None):
    path, db, con = env
    pipelines = pipelines or registry.load(path / "pipelines")
    registry.sync_versions(db, pipelines)
    return runner.run_cycle(pipelines, con, db, path / "landing")


def test_all_50_pipelines_run_green(env):
    results = cycle(env)
    assert len(results) == 50
    assert {pid: s for pid, s in results.items() if s != "success"} == {}
    _, db, con = env
    data = mock_sources.dataset()
    assert con.execute("SELECT count(*) FROM raw.orders").fetchone()[0] == len(data["orders"])
    assert con.execute("SELECT count(*) FROM marts.fct_orders").fetchone()[0] == len(data["orders"])
    assert con.execute("SELECT count(*) FROM staging.customers").fetchone()[0] == len(data["customers"])
    assert all(con.execute(f"SELECT count(*) FROM marts.revenue_daily_{r}").fetchone()[0] > 0 for r in mock_sources.REGIONS)
    assert db.execute("SELECT count(*) FROM runs WHERE status = 'success' AND rows > 0").fetchone()[0] == 50


def test_failed_source_pauses_everything_downstream(env):
    pipelines = registry.load(env[0] / "pipelines")
    pipelines["raw_fx_rates"]["source"]["url"] += "_gone"
    results = cycle(env, pipelines)
    assert results["raw_fx_rates"] == "failed"
    assert results["stg_fx_rates"] == results["fct_orders"] == results["revenue_daily_eu"] == "paused"
    assert results["raw_orders"] == results["inventory_health"] == results["shipment_sla_na"] == "success"
    error = env[1].execute("SELECT error FROM runs WHERE pipeline = 'raw_fx_rates'").fetchone()[0]
    assert "404" in error


def test_failed_transform_keeps_previous_table(env):
    cycle(env)
    pipelines = registry.load(env[0] / "pipelines")
    pipelines["revenue_daily"]["transform"] = "SELECT missing_column FROM marts.fct_orders"
    assert cycle(env, pipelines)["revenue_daily"] == "failed"
    assert env[2].execute("SELECT count(*) FROM marts.revenue_daily").fetchone()[0] > 0


def test_versions_bump_only_when_yaml_changes(env):
    path, db, _ = env
    for _ in range(2):
        registry.sync_versions(db, registry.load(path / "pipelines"))
    file = path / "pipelines" / "revenue_daily.yaml"
    file.write_text(file.read_text().replace("revenue_usd", "revenue"))
    pipelines = registry.load(path / "pipelines")
    registry.sync_versions(db, pipelines)
    assert pipelines["revenue_daily"]["_version"] == 2
    assert pipelines["fct_orders"]["_version"] == 1
    assert db.execute("SELECT count(*) FROM pipeline_versions WHERE pipeline = 'revenue_daily' AND active = 1").fetchone()[0] == 1


@pytest.mark.parametrize("yaml_text, error", [
    ("id: a\nsource: {type: warehouse}\ntarget: m.a\ntransform: SELECT 1\ndepends_on: [nope]\n", ValueError),
    ("id: a\nsource: {type: warehouse}\ntransform: SELECT 1\n", ValueError),
    ("id: raw-a\nsource: {type: warehouse}\ntarget: m.a\ntransform: SELECT 1\n", ValueError),
    ("id: ../a\nsource: {type: warehouse}\ntarget: m.a\ntransform: SELECT 1\n", ValueError),
    ("id: a\nsource: warehouse\ntarget: m.a\ntransform: SELECT 1\n", ValueError),
    ("id: a\nsource: {type: warehouse}\ntarget: no_schema\ntransform: SELECT 1\n", ValueError),
    ("id: a\nsource: {type: warehouse}\ntarget: m.a\n", ValueError),
    ("id: a\nsource: {type: warehouse}\ntarget: m.a\ntransform: SELECT * FROM m.a\ndepends_on: [a]\n", CycleError),
    ("id: a\nsource: {type: warehouse}\ntarget: m.a\ntransform: SELECT * FROM m.b\n", ValueError),  # reads an undeclared table
    ("id: a\nsource: {type: warehouse}\ntarget: m.a\ntransform: SELEC 1 FROM\n", ValueError),
])
def test_registry_rejects_bad_definitions(tmp_path, yaml_text, error):
    (tmp_path / "a.yaml").write_text(yaml_text)
    with pytest.raises(error):
        registry.load(tmp_path)


def test_file_source_local_and_url(tmp_path, monkeypatch):
    import httpx
    (tmp_path / "pipelines").mkdir()
    drop = tmp_path / "drop" / "trips.parquet"
    drop.parent.mkdir()
    (tmp_path / "pipelines" / "raw_trips.yaml").write_text(registry.dump({
        "id": "raw_trips", "source": {"type": "file", "path": str(drop)}, "target": "raw.trips",
        "contract": {"columns": {"fare": {"type": "DOUBLE"}}}}))
    db, con = store.connect(tmp_path / "state.db"), duckdb.connect()
    con.execute(f"COPY (SELECT 1.5::DOUBLE AS fare) TO '{drop}'")
    assert cycle((tmp_path, db, con)) == {"raw_trips": "success"}
    con.execute(f"COPY (SELECT 1.5::DOUBLE AS fare_amount) TO '{drop}'")  # the partner renames a column in the next drop
    assert cycle((tmp_path, db, con)) == {"raw_trips": "failed"}
    assert "removed fare" in db.execute("SELECT error FROM runs ORDER BY id DESC").fetchone()[0]

    body = drop.read_bytes()
    monkeypatch.setattr(connectors, "http", httpx.Client(transport=httpx.MockTransport(lambda req: httpx.Response(200, content=body))))
    landed = connectors.extract({"type": "file", "path": "https://example.com/trips.parquet?v=2"}, tmp_path / "landing" / "1")
    assert landed.suffix == ".parquet" and landed.read_bytes() == body
    with pytest.raises(ValueError, match="must be .parquet"):
        connectors.extract({"type": "file", "path": "trips.xlsx"}, tmp_path / "landing" / "2")
