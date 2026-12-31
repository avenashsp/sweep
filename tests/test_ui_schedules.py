"""8.71: the Schedules page - steps are the whitelisted commands of the buttons, only Admins, a second load asks first, the demo works."""
import inspect
import json
import re
import threading
import time
import urllib.error
import urllib.request

import pytest

import engine.monitor.sweep_jobs as sj
import engine.monitor.sweep_schedule as sc
import sweep_ui as ui

JS = ui.APP_JS
WHO = type("Who", (), {"user": "ann", "role": "admin", "__str__": lambda s: "127.0.0.1"})()


def cmds(raw, fe="released"):
    return [" ".join(s["argv"]) for s in ui.sched_steps(raw, fe)[1]]


@pytest.fixture(params=["live", "demo"])
def page(request, tmp_path, monkeypatch):
    """call(what, body): a change like the page makes it; look(q): what the page reads. Live with files of its own, and in the demo."""
    demo = request.param == "demo"
    monkeypatch.setattr(ui, "STATE", {**ui.STATE, "demo": demo})
    for k in ("demo_book", "demo_jobs", "demo_released"):
        ui.STATE.pop(k, None)
    for k, f in (("STORE", "s.json"), ("RUNS", "r.json"), ("BEAT", "b.json")):
        monkeypatch.setattr(sc, k, tmp_path / f)
    monkeypatch.setattr(ui, "AUDIT", tmp_path / "audit.jsonl")
    monkeypatch.setattr(ui, "schedule_tick", lambda: [])
    p = type("P", (), {})()
    p.demo, p.audit = demo, tmp_path / "audit.jsonl"
    p.call = lambda what, **body: ui.schedules_post(what, body, WHO)
    p.look = lambda **q: ui.schedules_view({k: str(v) for k, v in q.items()})
    p.when = {"type": "weekly", "days": [0], "time": "03:00"}
    p.step = {"kind": "step", "params": {"track": "oracle", "step": "load-data", "values": {"--filename": "f1.csv.gz"}}}
    return p


# ---------------------------------------------------------------- steps
def test_the_steps_are_the_commands_of_the_buttons():
    assert cmds([{"kind": "run_all", "params": {"track": "oracle"}}, {"kind": "promote", "params": {"from": "bronze", "to": "silver"}}, {"kind": "models", "params": {"op": "run", "models": "DM01_cusip"}},
                 {"kind": "validate", "params": {"layer": "gold"}}, {"kind": "reconcile", "params": {"from": "silver", "to": "gold"}}, {"kind": "purge", "params": {}}]) == [
        "run-all --track oracle", "promote --from bronze --to silver", "models run --models DM01_cusip", "validate --layer gold", "layers reconcile --from silver --to gold", "promote --purge"]
    s = ui.sched_steps([{"kind": "command", "params": {"track": "vsam", "step": "load-data", "text": "python3 sweep.py vsam load-data --filename a.gz,b.gz"}, "if_fails": "go on"}])[1][0]
    assert (s["kind"], s["title"], s["refresh"], s["if_fails"], s["job"]) == ("step", "Load VSAM files: a.gz,b.gz", ["vsam", "inventory"], "go on", "VSAM_07_Loaddata_Bronze")
    assert ui.sched_steps([{"kind": "step", "params": {"track": "oracle", "step": "gate", "values": {}}}])[1][0]["refresh"] is None


def test_a_chain_into_diamond_becomes_two_steps_and_the_second_waits_for_a_person():
    plain, steps = ui.sched_steps([{"kind": "chain", "params": {"until": "diamond", "skip_models": True}, "if_fails": "stop"}])
    assert [" ".join(s["argv"]) for s in steps] == ["chain --until gold --released-fe --skip-models", "chain --until diamond --from gold"] and [s["ok"] for s in steps] == [False, True]
    assert [p["params"] for p in plain] == [{"until": "gold", "skip_models": True}, {"until": "diamond", "from": "gold"}]
    assert ui.sched_steps(plain)[0] == plain                                                     # saved and opened again: still two
    assert ui.sched_steps([{"kind": "promote", "params": {"from": "gold", "to": "diamond"}}])[1][0]["ok"] and ui.sched_steps([{"kind": "chain", "params": {"until": "diamond", "dry_run": True}}])[1][0]["ok"] is False


def test_fe_files_in_a_schedule_are_released_ones_unless_all_are_wanted():
    chain, fe = [{"kind": "chain", "params": {"until": "silver"}}], [{"kind": "fe", "params": {"op": "apply", "layer": "silver"}}]
    assert cmds(chain) == ["chain --until silver --released-fe"] and cmds(chain, "all") == ["chain --until silver"]
    assert cmds(fe) == ["fe-ddl apply --layer silver --released"] and cmds(fe, "all") == ["fe-ddl apply --layer silver"]


@pytest.mark.parametrize("kind,params,text", [
    ("step", {"track": "layers", "step": "reset-table", "values": {"--tables": "a.b", "--layers": "bronze"}}, "Reset table"), ("reset", {"table": "a.b", "layers": ["bronze"]}, "cannot be scheduled"),
    ("step", {"track": "vsam", "step": "load-data", "values": {"--force-truncate": True}}, "empties tables"), ("fe", {"op": "status"}, "cannot be scheduled"), ("check", {}, "cannot be scheduled"),
    ("command", {"track": "oracle", "step": "gate", "text": "rm -rf /"}, "must start with"), ("step", {"track": "oracle", "step": "load-data", "values": {"--filename": "a; rm"}}, "step 2"), (None, None, "cannot be scheduled")])
def test_what_a_schedule_must_not_do(kind, params, text):
    with pytest.raises(ui.ActionError) as e:
        ui.sched_steps([{"kind": "validate", "params": {"layer": "gold"}}, {"kind": kind, "params": params}])
    assert text in str(e.value) and str(e.value).startswith("step 2:")


def test_every_command_of_a_step_is_known_to_sweep_py(capsys, monkeypatch):
    """The flags the scheduler adds: the real parser accepts them (the handlers are replaced)."""
    import sys

    import sweep
    for name in ("cmd_chain", "cmd_fe_ddl", "cmd_validate", "cmd_models", "cmd_promote", "cmd_layers"):
        monkeypatch.setattr(sweep, name, lambda a: 0)
    monkeypatch.setattr(sweep, "warn_shell_overrides", lambda: None)
    for line in cmds([{"kind": "chain", "params": {"until": "diamond"}}, {"kind": "fe", "params": {"op": "apply", "layer": "silver"}}, {"kind": "purge", "params": {"layer": "gold"}}]) + ["schedule tick"]:
        if line.startswith("schedule"):
            monkeypatch.setattr(sc, "command", lambda a: 0)
        monkeypatch.setattr(sys, "argv", ["sweep.py", *line.split()])
        with pytest.raises(SystemExit) as e:
            sweep.main()
        assert e.value.code == 0, (line, capsys.readouterr().err)


# ---------------------------------------------------------------- the page
def test_save_change_switch_run_and_delete(page):
    r = page.call("save", name="Files", when=page.when, steps=[page.step, page.step], retries=1, wait=5, late=2, fe="released")
    s = next(s for s in page.look()["schedules"] if s["id"] == r["id"])
    assert (s["text"], s["on"], [x["command"] for x in s["steps"]], s["retries"]) == ("Mon, 03:00", True, ["python3 sweep.py oracle load-data --filename f1.csv.gz"] * 2, 1) and s["next"] > time.time()
    page.call("save", id=r["id"], name="Files 2", when={**page.when, "days": [1, 2]}, steps=[page.step])
    s = next(s for s in page.look()["schedules"] if s["id"] == r["id"])
    assert (s["name"], s["text"], len(s["steps"]), s["by"]) == ("Files 2", "Tue, Wed, 03:00", 1, "ann")
    assert page.call("switch", id=r["id"], on=False) == {"on": False}
    run = page.call("run", id=r["id"])["run"]
    assert next(x for x in page.look()["schedules"] if x["id"] == r["id"])["live"]["id"] == run
    with pytest.raises(ui.HttpError) as e:
        page.call("run", id=r["id"])
    assert e.value.status == 400 and "already" in e.value.detail
    page.call("delete", id=r["id"])
    assert r["id"] not in [s["id"] for s in page.look()["schedules"]]
    log = [json.loads(x) for x in page.audit.read_text().splitlines()]
    assert [x["action"] for x in log] == ["add Files", "change Files 2", "off Files 2", "run Files 2", "delete Files 2"] and {x["user"] for x in log} == {"ann"}


def test_a_wrong_change_is_a_400_with_the_reason_and_saves_nothing(page):
    n = len(page.look()["schedules"])
    for body, text in (({"name": "", "when": page.when, "steps": [page.step]}, "enter a name"), ({"name": "x", "when": {"type": "weekly", "days": [], "time": "03:00"}, "steps": [page.step]}, "one day"),
                       ({"name": "x", "when": page.when, "steps": []}, "1 to 20"), ({"name": "x", "when": page.when, "steps": "no"}, "20 steps"), ({"name": "x", "when": page.when, "steps": [{}]}, "step 1")):
        with pytest.raises(ui.HttpError) as e:
            page.call("save", **body)
        assert e.value.status == 400 and text in e.value.detail
    for what in ("switch", "run", "delete", "approve", "decline", "cancel", "maintenance_delete"):
        with pytest.raises(ui.HttpError) as e:
            page.call(what, id="nobody", confirm=ui.CONFIRM_PHRASE)
        assert e.value.status == 400, what
    with pytest.raises(ui.HttpError) as e:
        page.call("explode")
    assert e.value.status == 404 and len(page.look()["schedules"]) == n


def test_the_editor_is_told_the_next_starts_and_every_mistake(page):
    r = page.call("check", steps=[page.step, {"kind": "chain", "params": {"until": "diamond"}}], when={"type": "weekly", "days": [0, 1, 2, 3, 4], "time": "01:30"}, fe="released")
    assert [s["title"] for s in r["steps"]] == ["Load Oracle files: f1.csv.gz", "Load and promote to gold", "Gold to diamond"] and len(r["plain"]) == 3 and [s["ok"] for s in r["steps"]] == [False, False, True]
    assert r["text"] == "Mon to Fri, 01:30" and len(r["next"]) == 4 and r["next"] == sorted(r["next"])
    r = page.call("check", steps=[{"kind": "x"}], when={"type": "once", "date": "2020-01-01", "time": "01:30"})
    assert r["step_error"].startswith("step 1") and r["when_error"] == "this start time is over" and r["steps"] == []
    assert page.call("check")["when_error"] == "choose when it starts"


def test_pause_and_maintenance(page):
    page.call("pause", on=True)
    assert page.look()["paused"]["by"] == "ann"
    page.call("pause", on=False)
    page.call("save", name="Sunday", when={"type": "weekly", "days": [6], "time": "02:30"}, steps=[page.step])
    s = next(s for s in page.look()["schedules"] if s["name"] == "Sunday")
    hits = page.call("maintenance_check", **{"from": s["next"] - 600, "to": s["next"] + 3600})["hits"]
    assert next(h for h in hits if h["sid"] == s["id"])["inside"] is True
    m = page.call("maintenance", **{"from": s["next"] - 600, "to": s["next"] + 3600, "note": "router", "choice": {s["id"]: "after", "nobody": "skip"}})
    d = page.look(**{"from": s["next"] - 3600, "to": s["next"] + 86400})
    p = next(p for p in d["planned"] if p["sid"] == s["id"])
    assert p["start"] == s["next"] + 3600 and "after the server maintenance" in p["note"] and next(x for x in d["maintenance"] if x["id"] == m["id"])["choice"] == {s["id"]: "after"}
    page.call("maintenance_delete", id=m["id"])
    assert m["id"] not in [x["id"] for x in page.look()["maintenance"]]


def test_approving_needs_the_typed_words(page):
    page.call("save", name="Into diamond", when=page.when, steps=[{"kind": "chain", "params": {"from": "gold", "until": "diamond"}}])
    sid = next(s["id"] for s in page.look()["schedules"] if s["name"] == "Into diamond")
    rid = page.call("run", id=sid)["run"]
    if not page.demo:
        sc.tick("test", jobs=lambda: [], launch=lambda *a, **k: None)
    assert next(s for s in page.look()["schedules"] if s["id"] == sid)["live"]["state"] == "approval" and ui.schedules_badge({})["n"] >= 1
    with pytest.raises(ui.HttpError) as e:
        page.call("approve", id=rid, confirm="yes")
    assert e.value.status == 412
    assert page.call("approve", id=rid, confirm=ui.CONFIRM_PHRASE)["state"] == "waiting"
    assert ui.schedules_history({"id": rid})["run"]["steps"][0]["ok_by"] == "ann"


def test_history_filters_and_one_run(page):
    if not page.demo:
        sid = page.call("save", name="Files", when=page.when, steps=[page.step], retries=0)["id"]
        page.call("run", id=sid)
        t = int(time.time())
        sc.tick("t", t, lambda: [], lambda *a, **k: None)
        sc.tick("t", t + 60, lambda: [{"name": n, "alive": False, "status": "ERRORED", "exit_code": 2} for n in re.findall(r"ORACLE_Inventory_\d+", sc.RUNS.read_text())], lambda *a, **k: None)
    d = ui.schedules_history({"state": "failed"})
    assert d["counts"]["failed"] == len(d["rows"]) == 1 and d["run"]["state"] == "failed" and d["run"]["log"] and d["run"]["steps"][0]["command"].startswith("python3 sweep.py ")
    n = ui.schedules_badge({})["n"]
    page.call("seen")
    assert ui.schedules_badge({})["n"] == n - 1


def test_the_demo_shows_a_week_and_its_runs_end(monkeypatch):
    monkeypatch.setattr(ui, "STATE", {**ui.STATE, "demo": True})
    for k in ("demo_book", "demo_jobs"):
        ui.STATE.pop(k, None)
    now = int(time.time())
    d = ui.schedules_view({"from": str(now - 6 * 86400), "to": str(now + 86400)})
    assert len(d["schedules"]) == 6 and {"finished", "failed", "skipped"} <= {r["state"] for r in d["runs"]} and d["planned"] and d["cron"]
    for s in d["schedules"]:
        for x in s["steps"]:
            assert sc.forbidden(x["argv"]) == ""
    json.dumps(d)
    monkeypatch.setattr(ui, "audit", lambda *a, **k: None)
    sid = next(s["id"] for s in d["schedules"] if s["name"] == "Load 2 files")
    ui.schedules_post("run", {"id": sid}, WHO)
    state = lambda: next(s for s in ui.schedules_view({})["schedules"] if s["id"] == sid)      # noqa: E731
    assert state()["live"]["state"] == "running" and ui.STATE["demo_jobs"][0]["command"] == "python3 sweep.py oracle inventory"
    real = time.time
    for k in range(1, 6):
        monkeypatch.setattr(ui.time, "time", lambda k=k: real() + k * 25)
        state()
    assert state()["live"] is None and state()["last"]["state"] == "finished"


# ---------------------------------------------------------------- the server
@pytest.fixture()
def base(monkeypatch):
    srv = ui.make_server("127.0.0.1", 0, demo=True)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    yield f"http://127.0.0.1:{srv.server_address[1]}"
    srv.shutdown()
    srv.server_close()


def _get(url, data=None, **head):
    r = urllib.request.Request(url, data=None if data is None else json.dumps(data).encode(), headers={"X-Requested-With": "sweep-ui", "Content-Type": "application/json", **head})
    try:
        with urllib.request.urlopen(r) as x:
            return x.status, json.load(x)
    except urllib.error.HTTPError as e:
        return e.code, json.load(e)


def test_the_routes_and_that_a_viewer_gets_none_of_them(base):
    for path in ("", "/history", "/badge", "/setup"):
        assert _get(f"{base}/api/schedules{path}")[0] == 200, path
        assert _get(f"{base}/api/schedules{path}", Cookie="sweep_demo_role=viewer")[0] == 403, path
    assert _get(f"{base}/api/schedules/pause", {"on": False})[0] == 200 and _get(f"{base}/api/schedules/pause", {"on": True}, Cookie="sweep_demo_role=viewer")[0] == 403
    assert _get(f"{base}/api/fe/release", {"files": ["FE999_x.sql"], "on": True})[0] == 400 and _get(f"{base}/api/schedules/nothing", {})[0] == 404
    name = ui.demo_fe()["files"][0]["file"]
    assert _get(f"{base}/api/fe/release", {"files": [name], "on": True})[1] == {"released": 1} and name in _get(f"{base}/api/fe")[1]["released"]
    assert _get(f"{base}/api/fe/release", {"files": [name], "on": False})[0] == 200 and name not in _get(f"{base}/api/fe")[1]["released"]


def test_a_job_that_writes_tables_asks_when_another_one_runs(monkeypatch, tmp_path):
    started = []
    monkeypatch.setattr(ui, "STATE", {**ui.STATE, "demo": False})
    monkeypatch.setattr(ui, "AUDIT", tmp_path / "a.jsonl")
    monkeypatch.setattr(ui, "jobs", lambda: [{"name": "VSAM_07_Loaddata_Bronze_1", "alive": True, "command": "python3 sweep.py vsam load-data"}, {"name": "CHAIN_Gold_1", "alive": False, "command": ""},
                                             {"name": "PROMOTE_Bronze_Silver_1", "alive": True, "command": "python3 sweep.py promote --dry-run"}])
    monkeypatch.setattr(sj, "start_background_job", lambda name, cmd, track=None: started.append(name))
    act = lambda kind, params, **kw: ui.api_post("/api/action", {"kind": kind, "params": params, **kw}, WHO)      # noqa: E731
    with pytest.raises(ui.HttpError) as e:
        act("promote", {"from": "bronze", "to": "silver"})
    assert e.value.status == 428 and e.value.detail == "VSAM_07_Loaddata_Bronze_1 is running and writes tables. Start this job at the same time?" and started == []
    act("promote", {"from": "bronze", "to": "silver"}, anyway=True)
    act("promote", {"from": "bronze", "to": "silver", "dry_run": True})
    act("validate", {"layer": "gold"})
    assert len(started) == 3
    assert "e.status !== 428" in JS and "anyway: true" in JS


def test_the_list_of_writing_jobs_is_the_same_everywhere():
    assert ui._DATA_JOB.pattern == sj.DATA_JOB.pattern
    import engine.pipeline.sweep_reset as rs
    assert "DATA_JOB" in inspect.getsource(rs) and not hasattr(rs, "DATA_JOB")


def test_the_page_has_its_buttons_everywhere():
    assert re.search(r'\["day", "Day"\], \["week", "Week"\]', JS) and '["plan", "SCHEDULES"], ["hist", "HISTORY"]' in JS
    assert 'id="pl-sch"' in JS and "data-sch " in JS and 'id="skq"' in JS and 'skQuick("models"' in JS and 'skQuick("purge"' in JS and 'skQuick("fe"' in JS
    assert "INTERRUPTED: \"err\"" in JS and ui._job_state({"status": "INTERRUPTED"}) == "failed"
    loop = inspect.getsource(ui._schedule_loop)
    assert "time.sleep(10)" in loop and "threading.Thread(target=_schedule_loop, daemon=True).start()" in inspect.getsource(ui.main) and "with DB_LOCK" in inspect.getsource(ui.schedule_tick)
