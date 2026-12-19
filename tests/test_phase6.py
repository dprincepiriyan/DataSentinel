import json

import pytest
from fastapi.testclient import TestClient

from datasentinel.__main__ import reload
from datasentinel import api, deploy, incidents, registry, rules_fixer, runner, tools
from demo import mock_sources
from tests.test_phase1 import cycle, env  # noqa: F401  (env is a fixture)
from tests.test_phase2 import reset_breaks  # noqa: F401  (autouse fixture)


@pytest.fixture
def ui(env, monkeypatch):
    monkeypatch.setattr(api, "DATA", env[0])
    api.add_user("Asha", "a long password")
    client = TestClient(api.app, base_url="http://localhost")
    client.auth = ("Asha", "a long password")
    return client


def step(env):
    path, db, con = env
    return deploy.step(path / "pipelines", con, db, path / "landing")


def remediate(env):
    path, db, con = env
    cycle(env)
    incidents.sync(db)
    tools.remediate(db, con, registry.load(path / "pipelines"), rules_fixer.fix, "rules")
    step(env)


def broken(env, *names):
    cycle(env)
    mock_sources.broken.update(names)
    remediate(env)


def decide(ui, incident_id=1, decision="approved", **kw):
    fix_id = ui.get(f"/api/incidents/{incident_id}").json()["approval"]["fix_id"]
    return ui.post(f"/api/fixes/{fix_id}/decision", json={"decision": decision, "comment": "ok"}, **kw)


def states(db, incident_id=1):
    return [r[0] for r in db.execute("SELECT to_state FROM incident_events WHERE incident_id = ? ORDER BY rowid", (incident_id,))]


def total(con):
    return con.execute("SELECT count(*), round(sum(revenue_usd), 2) FROM marts.revenue_daily").fetchone()


def test_api_change_goes_from_detection_to_resolved_through_the_ui(env, ui):
    path, db, con = env
    cycle(env)
    before = total(con)
    mock_sources.broken.add("nest_fields")
    remediate(env)
    detail = ui.get("/api/incidents/1").json()
    assert detail["state"] == "AWAITING_APPROVAL" and "high-criticality" in detail["approval"]["reasons"][0]
    (change,) = detail["approval"]["diffs"]
    assert change["pipeline"] == "raw_orders" and "-SELECT * FROM source" in change["diff"] and any('"order"."id"' in line for line in change["diff"])
    assert step(env) == []  # nothing deploys without a decision

    assert decide(ui).status_code == 200
    assert step(env) == [1]
    assert states(db) == ["DETECTED", "IMPACT_ASSESSED", "REMEDIATING", "TESTED", "AWAITING_APPROVAL",
                          "DEPLOYED", "RECOVERING", "VALIDATED", "RESOLVED"]
    assert total(con) == before
    version = db.execute("SELECT * FROM pipeline_versions WHERE pipeline = 'raw_orders' AND active").fetchone()
    assert version["version"] == 2 and "approved by Asha" in version["created_by"]
    assert set(cycle(env).values()) == {"success"}  # the API still sends the new shape, and it now works
    assert ui.get("/api/overview").json()["pipelines"] == {"success": 50}


def test_second_api_change_after_a_deployed_fix_is_fixed_too(env, ui):
    _, db, _ = env
    broken(env, "rename_field")
    decide(ui)
    step(env)
    mock_sources.broken.clear()  # the API goes back to the old name, which the deployed SQL can't read
    remediate(env)
    assert db.execute("SELECT cause, state FROM incidents WHERE id = 2").fetchone()[:] == ("schema_change", "AWAITING_APPROVAL")
    decide(ui, 2)
    step(env)
    assert set(cycle(env).values()) == {"success"}


def test_rejected_fix_is_escalated_and_not_deployed(env, ui):
    path, db, _ = env
    broken(env, "rename_field")
    before = (path / "pipelines" / "raw_payments.yaml").read_text()
    decide(ui, decision="rejected")
    step(env)
    assert states(db)[-1] == "ESCALATED" and (path / "pipelines" / "raw_payments.yaml").read_text() == before
    assert decide(ui).status_code == 409


def test_failed_recovery_rolls_back_definition_data_and_history(env, ui, monkeypatch):
    path, db, con = env
    broken(env, "nest_fields")
    file = path / "pipelines" / "raw_orders.yaml"
    before, tables = file.read_text(), total(con)
    decide(ui)
    real = runner.run_pipeline

    def fail_late(p, con, db, landing, replay=None):
        if p["id"] == "revenue_daily":
            con.execute("DROP TABLE marts.revenue_daily")
            return 0, "failed", "boom", None
        return real(p, con, db, landing, replay)

    monkeypatch.setattr(runner, "run_pipeline", fail_late)
    step(env)
    assert states(db)[-4:] == ["DEPLOYED", "RECOVERING", "ROLLED_BACK", "ESCALATED"]
    assert file.read_text() == before and total(con) == tables
    assert db.execute("SELECT version FROM pipeline_versions WHERE pipeline = 'raw_orders' AND active").fetchall()[0][0] == 1
    assert db.execute("SELECT status FROM runs WHERE pipeline = 'raw_orders' ORDER BY id DESC LIMIT 1").fetchone()[0] == "rolled_back"
    assert "raw_orders" in runner.open_breakers(db)


def test_old_batches_are_deleted_but_needed_ones_stay(env, ui, monkeypatch):
    path, db, con = env

    def batches():
        return {f.name for f in (path / "landing" / "raw_orders").iterdir()}

    def newest(status):
        return db.execute("SELECT batch_path FROM runs WHERE pipeline = 'raw_orders' AND status = ? ORDER BY id DESC LIMIT 1", (status,)).fetchone()[0].split("/")[-1]

    cycle(env)
    cycle(env)
    assert batches() == {newest("success")}
    broken(env, "nest_fields")
    cycle(env)
    needed = {newest("success"), newest("failed")}
    assert batches() == needed and len(needed) == 2

    real = runner.run_pipeline
    monkeypatch.setattr(runner, "run_pipeline", lambda p, *a, **kw: (0, "failed", "boom", None) if p["id"] == "fct_orders" else real(p, *a, **kw))
    decide(ui)
    step(env)
    assert states(db)[-1] == "ESCALATED" and batches() == needed  # a rolled back deploy deletes nothing


def test_crash_during_recovery_is_rolled_back_at_startup(env, ui, monkeypatch):
    path, db, con = env
    broken(env, "rename_field")
    file = path / "pipelines" / "raw_payments.yaml"
    before = file.read_text()
    decide(ui)

    def power_cut(*args, **kwargs):
        raise KeyboardInterrupt

    monkeypatch.setattr(runner, "run_pipeline", power_cut)
    with pytest.raises(KeyboardInterrupt):
        step(env)
    assert file.read_text() != before and states(db)[-1] == "RECOVERING"
    deploy.recover_interrupted(path / "pipelines", db)
    assert file.read_text() == before and states(db)[-2:] == ["ROLLED_BACK", "ESCALATED"]


def test_approval_goes_stale_if_source_or_pipeline_changes(env, ui):
    path, db, _ = env
    broken(env, "rename_field", "nest_fields")
    ids = {r["root_pipeline"]: r["id"] for r in db.execute("SELECT * FROM incidents")}
    mock_sources.broken.add("cents")  # payments breaks differently while the fix waits
    cycle(env)
    file = path / "pipelines" / "raw_orders.yaml"
    file.write_text(file.read_text() + "# edited by hand\n")
    for i in ids.values():
        decide(ui, i)
    step(env)
    reason = {r: db.execute("SELECT detail_json FROM incident_events WHERE incident_id = ? AND to_state = 'ESCALATED'", (i,)).fetchone()[0]
              for r, i in ids.items()}
    assert "mean:amount" in reason["raw_payments"] and "was edited" in reason["raw_orders"]
    assert "# edited by hand" in file.read_text()


def test_recovery_leaves_pipelines_of_another_open_incident_paused(env, ui):
    _, db, _ = env
    broken(env, "rename_field", "nest_fields")
    ids = {r["root_pipeline"]: r["id"] for r in db.execute("SELECT * FROM incidents")}

    def recovered(i):
        row = db.execute("SELECT detail_json FROM incident_events WHERE incident_id = ? AND to_state = 'RECOVERING'", (i,)).fetchone()
        return json.loads(row[0])["pipelines"]

    decide(ui, ids["raw_payments"])
    step(env)
    assert recovered(ids["raw_payments"]) == ["raw_payments", "stg_payments"]  # reconciliation also needs orders
    decide(ui, ids["raw_orders"])
    step(env)
    assert "payment_reconciliation" in recovered(ids["raw_orders"])
    assert runner.open_breakers(db) == {}


def test_two_breaks_on_one_path_are_fixed_one_after_the_other(env, ui):
    path, db, _ = env
    cycle(env)
    file = path / "pipelines" / "fct_orders.yaml"
    good = file.read_text()
    file.write_text(good.replace("i.unit_price", "i.price"))
    cycle(env)
    mock_sources.broken.add("nest_fields")
    remediate(env)
    incident = {r["root_pipeline"]: r["id"] for r in db.execute("SELECT * FROM incidents")}
    decide(ui, incident["raw_orders"])
    step(env)
    assert states(db, incident["raw_orders"])[-1] == "RESOLVED"
    assert states(db, incident["fct_orders"])[-1] == "ESCALATED" and "fct_orders" in runner.open_breakers(db)
    file.write_text(good)  # someone corrects the typo
    assert set(cycle(env).values()) == {"success"}


def test_approval_policy(env):
    pipelines = registry.load(env[0] / "pipelines")
    mapping = 'SELECT source."s"."id" AS shipment_id, CAST(source.x AS DOUBLE) AS x FROM source'
    assert deploy.approval_reasons("raw_shipments", mapping, 0.95, "rules", pipelines) == []
    assert deploy.approval_reasons("raw_shipments", mapping, 1.0, "agent", pipelines) == ["written by the AI agent"]
    assert len(deploy.approval_reasons("raw_shipments", mapping, 0.5, "rules", pipelines)) == 1
    for sql in [mapping + " WHERE x > 1", "SELECT 'made up' AS shipment_id FROM source", "SELECT DISTINCT a FROM source", "SELECT x / 100 AS x FROM source"]:
        assert "more than rename" in deploy.approval_reasons("raw_shipments", sql, 0.95, "rules", pipelines)[0]
    assert "stg_payments" in deploy.approval_reasons("raw_payments", mapping, 0.95, "rules", pipelines)[0]


def test_low_risk_fix_deploys_without_a_human(env, monkeypatch):
    _, db, _ = env
    monkeypatch.setitem(mock_sources.BREAKS, "rename_carrier", ("shipments", lambda rs: [
        {**{k: v for k, v in r.items() if k != "carrier"}, "carriers": r["carrier"]} for r in rs]))
    broken(env, "rename_carrier")
    assert states(db)[-5:] == ["TESTED", "DEPLOYED", "RECOVERING", "VALIDATED", "RESOLVED"]
    assert db.execute("SELECT decided_by FROM approvals").fetchone()[0] == "policy"


@pytest.mark.parametrize("bad", ["SELEC 1 FROM", "'open quote", None])
def test_broken_pipeline_file_does_not_stop_the_platform(env, ui, bad):
    path, db, _ = env
    broken(env, "rename_field")
    last_good = registry.load(path / "pipelines")
    file = path / "pipelines" / "revenue_daily_eu.yaml"
    good = file.read_text()
    file.write_text(good.replace("SELECT", bad) if bad else "id: [unclosed")
    assert reload(path / "pipelines", last_good) is last_good
    with pytest.raises(ValueError):
        reload(path / "pipelines", None)  # at startup there is nothing to fall back to
    decide(ui)
    assert step(env) == [] and states(db)[-1] == "AWAITING_APPROVAL"  # the decision waits
    file.write_text(good)
    step(env)
    assert states(db)[-1] == "RESOLVED"


def test_fix_for_a_deleted_pipeline_is_escalated(env, ui):
    path, db, con = env
    cycle(env)
    file = path / "pipelines" / "revenue_daily_eu.yaml"
    sql = registry.load(path / "pipelines")["revenue_daily_eu"]["transform"]
    file.write_text(file.read_text().replace("amount_usd", "amount"))
    cycle(env)
    incidents.sync(db)

    def fixer(ctx):
        patch = {"pipeline": ctx.root, "transform": sql}
        tools.run_sandbox(ctx, patch)
        tools.submit_fix(ctx, patch, "transform_error", 0.5, "typo")

    tools.remediate(db, con, registry.load(path / "pipelines"), fixer, "rules")
    step(env)
    decide(ui)
    file.unlink()
    step(env)
    assert states(db)[-1] == "ESCALATED"


def test_unreadable_values_are_never_emptied_by_a_fix(env, monkeypatch):
    _, db, con = env
    monkeypatch.setitem(mock_sources.BREAKS, "mixed_dates", ("shipments", lambda rs: [
        {**r, "delivered_at": "25.11.2026 10:00"} if r["delivered_at"] and i % 5 < 2 else r for i, r in enumerate(rs)]))
    cycle(env)
    before = con.execute("SELECT count(delivered_at) FROM raw.shipments").fetchone()
    mock_sources.broken.add("mixed_dates")
    remediate(env)
    assert states(db)[-1] == "ESCALATED"
    assert con.execute("SELECT count(delivered_at) FROM raw.shipments").fetchone() == before


def test_passwords_are_stored_hashed_and_checked(env, ui):
    assert "a long password" not in (env[0] / "users").read_text()
    api.add_user("Asha", "a new password")  # a new password replaces the old one
    assert ui.get("/api/me").status_code == 401 and ui.get("/api/me", auth=("Asha", "a new password")).json() == {"name": "Asha"}
    with pytest.raises(ValueError):
        api.add_user("Ravi", "short")


def test_decision_endpoint_refuses_bad_requests(env, ui):
    broken(env, "rename_field")
    assert decide(ui, headers={"Origin": "http://evil.example"}).status_code == 403
    assert decide(ui, headers={"Host": "evil.example"}).status_code == 400
    assert decide(ui, auth=None).status_code == 401 and ui.get("/", auth=None).status_code == 401
    assert decide(ui, auth=("Asha", "a wrong password")).status_code == 401 and decide(ui, auth=("Ravi", "a long password")).status_code == 401
    assert ui.post("/api/fixes/1/decision", json={"decision": "maybe"}).status_code == 422
    assert ui.post("/api/fixes/99/decision", json={"decision": "approved"}).status_code == 409
    assert ui.get("/api/incidents/99").status_code == 404
    assert "DataSentinel" in ui.get("/").text
    assert decide(ui, headers={"Origin": "http://localhost"}).status_code == 200
    assert decide(ui).status_code == 409  # one decision per fix
    assert ui.get("/api/incidents/1").json()["approval"]["decided_by"] == "Asha"  # the signed-in name, not a typed one


def test_a_real_drop_is_accepted_as_the_new_normal(env, ui):
    path, db, con = env
    broken(env, "volume_drop")
    root = db.execute("SELECT root_pipeline FROM incidents").fetchone()[0]
    detail = ui.get("/api/incidents/1").json()
    assert detail["state"] == "ESCALATED" and detail["acceptable"] and detail["acceptance"] is None
    accept = lambda **kw: ui.post("/api/incidents/1/accept", **kw)  # noqa: E731
    assert accept(headers={"Origin": "http://evil.example"}).status_code == 403
    assert accept().status_code == 200 and accept().status_code == 409
    assert step(env) == [1]
    assert states(db)[-1] == "RESOLVED" and ui.get("/api/incidents/1").json()["acceptance"]["result"] == "loaded"
    assert db.execute("SELECT count(*) FROM breakers WHERE closed_at IS NULL").fetchone()[0] == 0
    assert set(cycle(env).values()) == {"success"}  # the lower volume is now what runs are compared with
    assert db.execute("SELECT status FROM runs WHERE pipeline = ? ORDER BY id DESC", (root,)).fetchone()[0] == "success"


def test_a_schema_break_cannot_be_accepted(env, ui):
    broken(env, "drop_column")
    detail = ui.get("/api/incidents/1").json()
    assert detail["state"] == "ESCALATED" and not detail["acceptable"]
    assert ui.post("/api/incidents/1/accept").status_code == 409


def test_the_accepted_batch_is_loaded_not_a_newer_one(env, ui):
    path, db, con = env
    broken(env, "volume_drop")  # 80% of orders missing: the person checks it and accepts it
    assert ui.post("/api/incidents/1/accept").status_code == 200
    mock_sources.broken.clear()
    mock_sources.broken.add("duplicates")
    cycle(env)  # a cycle lands before the worker acts: a newer orders batch, with duplicates, that nobody looked at
    step(env)
    assert ui.get("/api/incidents/1").json()["acceptance"]["result"] == "loaded"
    assert con.execute("SELECT count(*) FROM raw.orders").fetchone()[0] == len(mock_sources.dataset()["orders"]) // 5


def test_a_failed_acceptance_brings_the_drift_checks_back(env, ui):
    path, db, con = env
    broken(env, "volume_drop")
    assert ui.post("/api/incidents/1/accept").status_code == 200
    file = db.execute("SELECT r.batch_path FROM acceptances a JOIN runs r ON r.id = a.run_id").fetchone()[0]  # the accepted batch turns out to hold nulls too
    con.execute(f"COPY (SELECT * REPLACE (NULL AS customer_id) FROM '{file}') TO '{file}' (FORMAT json, ARRAY true)")
    step(env)
    assert ui.get("/api/incidents/1").json()["acceptance"]["result"].startswith("still failing")
    assert db.execute("SELECT count(*) FROM drift_resets").fetchone()[0] == 0  # drift checks stay on for the whole chain
    assert db.execute("SELECT state FROM incidents WHERE id = 1").fetchone()[0] == "ESCALATED"


def two_pipeline_fix(env):
    """One fix that changes raw_payments and stg_payments, tested and waiting for approval. Returns both files as they were."""
    path, db, con = env
    cycle(env)
    mock_sources.broken.add("rename_field")
    cycle(env)
    incidents.sync(db)
    pipelines = registry.load(path / "pipelines")
    patch = {"pipeline": "raw_payments", "transform": "SELECT * EXCLUDE (total_amount), total_amount AS amount FROM source",
             "also": {"stg_payments": pipelines["stg_payments"]["transform"].replace("CAST(amount AS DOUBLE)", "round(CAST(amount AS DOUBLE), 2)")}}

    def fixer(ctx):
        assert tools.run_sandbox(ctx, patch)["passed"]
        tools.submit_fix(ctx, patch, "schema_change", 0.95, "both")
    tools.remediate(db, con, pipelines, fixer, "rules")
    step(env)
    return {pid: (path / "pipelines" / f"{pid}.yaml").read_text() for pid in ("raw_payments", "stg_payments")}


def test_one_fix_changes_several_pipelines(env, ui):
    before = two_pipeline_fix(env)
    path, db, con = env
    approval = ui.get("/api/incidents/1").json()["approval"]
    assert [d["pipeline"] for d in approval["diffs"]] == ["raw_payments", "stg_payments"]
    assert any("round(" in line and line.startswith("+") for line in approval["diffs"][1]["diff"])
    assert "changes 2 pipelines: raw_payments, stg_payments" in approval["reasons"]  # so it always needs a person
    decide(ui)
    step(env)
    assert states(db)[-1] == "RESOLVED" and set(cycle(env).values()) == {"success"}
    for pid, text in before.items():
        assert (path / "pipelines" / f"{pid}.yaml").read_text() != text
        assert "approved by Asha" in db.execute("SELECT created_by FROM pipeline_versions WHERE pipeline = ? AND active", (pid,)).fetchone()[0]


def test_several_pipelines_roll_back_together(env, ui, monkeypatch):
    before = two_pipeline_fix(env)
    path, db, con = env
    decide(ui)
    real = runner.run_pipeline
    monkeypatch.setattr(runner, "run_pipeline", lambda p, *a, **kw: (0, "failed", "boom", None) if p["id"] == "stg_payments" else real(p, *a, **kw))
    step(env)
    assert states(db)[-2:] == ["ROLLED_BACK", "ESCALATED"]
    assert {pid: (path / "pipelines" / f"{pid}.yaml").read_text() for pid in before} == before
    assert dict(map(tuple, db.execute("SELECT pipeline, version FROM pipeline_versions WHERE active AND pipeline IN ('raw_payments', 'stg_payments')"))) \
        == {"raw_payments": 1, "stg_payments": 1}


def test_a_several_pipeline_fix_goes_stale_if_any_of_them_is_edited(env, ui):
    two_pipeline_fix(env)
    path, db, con = env
    file = path / "pipelines" / "stg_payments.yaml"
    file.write_text(file.read_text() + "# edited by hand\n")
    decide(ui)
    step(env)
    assert states(db)[-1] == "ESCALATED" and "stg_payments was edited" in db.execute("SELECT detail_json FROM incident_events ORDER BY rowid DESC").fetchone()[0]
    assert file.read_text().endswith("# edited by hand\n")  # and their edit is untouched


@pytest.mark.parametrize("also", [{"raw_orders": "SELECT * FROM source"}, {"stg_orders": "SELECT 1 AS x"}, {"raw_payments": "SELECT * FROM source"},
                                  {"nope": "SELECT 1 AS x"}, "stg_payments", {"stg_payments": "SELECT * FROM staging.orders"}])
def test_a_fix_cannot_reach_outside_the_failure(env, also):
    from datasentinel import patches
    pipelines = registry.load(env[0] / "pipelines")
    with pytest.raises(patches.PatchError):
        patches.validate({"pipeline": "raw_payments", "transform": "SELECT * FROM source", "also": also}, "raw_payments", pipelines)
