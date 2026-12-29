"""8.56: the Jobs & Logs window on every page, the FE Files page with a list and a detail side, the order of the sidebar."""
import json
import re
import threading
import urllib.request

import pytest

import sweep_ui as ui

JS = ui.APP_JS


@pytest.fixture(scope="module")
def base():
    srv = ui.make_server("127.0.0.1", 0, demo=True)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    yield f"http://127.0.0.1:{srv.server_address[1]}"
    srv.shutdown()
    srv.server_close()


def test_the_order_of_the_sidebar():
    nav = JS.split("let NAV = [", 1)[1].split("]];", 1)[0]
    assert re.findall(r'\["\w+", "[^"]+", "([^"]+)"', nav + "]") == ["Dashboard", "Pipelines", "Promote & Purge", "FE Files", "Data Models", "Live Monitor", "Loads & Deltas", "Table Explorer", "Objects Explorer",
                                                                     "Data Overview", "Validate & Reconcile", "File Explorer", "Settings"]


def test_the_jobs_tab_is_gone_and_a_new_job_does_not_open_the_window():
    assert '["oracle", "vsam", "layers", "reports"]' in JS and "JOBS &amp; LOGS" not in JS and "Pipelines > Jobs" not in JS and 'PL.track = "jobs"' not in JS
    assert "jobsOpen" not in JS.split('document.addEventListener("jobstarted"', 1)[1].split("\n", 1)[0] and "jobsOpen()" not in JS.split("function jobsSet(js)", 1)[1].split("\n}", 1)[0]
    assert "body[data-page=overview] #jfab" in ui.STYLE_CSS                                    # not on the Dashboard


def test_jobs_show_the_command_that_was_started(monkeypatch):
    import engine.monitor.sweep_jobs as sj
    monkeypatch.setattr(sj, "list_jobs", lambda: [{"name": "a", "started_at": "2026-12-01"}, {"name": "b", "started_at": "2026-12-02"}, {"name": "c", "started_at": "2026-12-03"}])
    monkeypatch.setattr(sj, "_load_jobs_registry", lambda: {"a": {"command": "/x/python3 -u /repo/sweep.py oracle gate"}, "b": {}})
    assert [(j["name"], j["command"]) for j in ui.jobs()] == [("c", ""), ("b", ""), ("a", "python3 sweep.py oracle gate")]


def test_fe_files_are_applied_everywhere_never_promoted():
    page = JS.split("V.fe = async () => {", 1)[1].split("\n};\n", 1)[0]
    win = JS.split("function feRun(", 1)[1].split("\n}\n", 1)[0]
    assert ">Apply ${nFiles(n)}</button>" in page and "`Apply ${files} to ${esc(to)}`" in win and "`apply --layer ${to}`" in win
    assert not re.search(r"[Pp]romote|>Run |`Run ", page + win)
    assert '$("#fe-d")) refresh("fe")' in JS and 'id="fe-d"' in page                             # the page looks again after a job


def test_fe_jobs_have_the_layer_in_their_name():
    n = lambda **p: ui.job_name("fe", p, ["fe-ddl", p["op"]]).rsplit("_", 1)[0]  # noqa: E731
    assert (n(op="apply", layer="silver"), n(op="apply", layer="gold"), n(op="check")) == ("FE_Apply_Silver", "FE_Apply_Gold", "FE_Check")
    with pytest.raises(ui.ActionError):
        ui.build("fe", {"op": "promote", "from": "silver", "to": "gold"})


def test_demo_has_the_sql_and_the_changes_of_a_file():
    d = ui.demo_fe()
    for f in d["files"]:
        s, c = ui.demo_fe_sql(f["file"]), ui.demo_fe_changes(f["file"])
        assert s["sql"] and set(c) == {"layers", "rows", "cut"} and all(set(r["layers"]) <= set(c["layers"]) for r in c["rows"])
    lines = ui.demo_fe_sql("FE8_querynotinscripts.sql")["sql"].split("\n")                       # the failed lines of the demo are where the list says
    assert "ALTER TABLE" in lines[108] and "'JOA)" in lines[318]


def test_changes_of_an_fe_file_per_layer(monkeypatch):
    class L:
        def __init__(self, name, extra=False): self.name, self.extra = name, extra
    data = {"silver": [{"action": "added", "kind": "column", "object": "bcs.t.a"}, {"action": "dropped", "kind": "index", "object": "bcs.t.i"}], "gold": [{"action": "added", "kind": "column", "object": "bcs.t.a"}], "diamond": {"error": ui.NOT_SET_UP}}
    seen = []
    monkeypatch.setattr(ui, "_layers", lambda: [L("bronze"), L("silver"), L("gold"), L("diamond"), L("diamond_uat", True)])
    monkeypatch.setattr(ui, "_fe_names", lambda: ["FE1_a.sql"])
    monkeypatch.setattr(ui, "_ro", lambda layer, sql, *a, **k: seen.append((layer, sql)) or data[layer])
    r = ui.fe_changes("FE1_a.sql")
    assert r == {"layers": ["silver", "gold"], "cut": False, "rows": [{"action": "added", "kind": "column", "object": "bcs.t.a", "layers": ["silver", "gold"]}, {"action": "dropped", "kind": "index", "object": "bcs.t.i", "layers": ["silver"]}]}
    assert sorted(x[0] for x in seen) == ["diamond", "gold", "silver"]
    assert "error" in ui.fe_changes("../x.sql") and len(seen) == 3                              # only files of the folder are asked for
    monkeypatch.setattr(ui, "_ro", lambda *a, **k: {"error": ui.NOT_SET_UP})
    assert ui.fe_changes("FE1_a.sql") == {"error": ui.NOT_SET_UP}


def test_changes_on_a_real_database(pg_db, monkeypatch):
    from types import SimpleNamespace
    from engine.core.sweep_common import query_db_dicts, run_psql
    run_psql("INSERT INTO sweep_ctl.fe_ddl_changes (file_name, kind, action, schema_name, object_name) VALUES ('FE1_a.sql','column','added','bcs','t.a'), ('FE1_a.sql','column','added','bcs','t.a'), "
             "('FE1_a.sql','schema','added',NULL,'new_schema'), ('FE1_a.sql','rule','added','*','t'), ('FE2_b.sql','table','added','bcs','x')")
    monkeypatch.setattr(ui, "_layers", lambda: [SimpleNamespace(name="bronze", extra=False), SimpleNamespace(name="silver", extra=False)])
    monkeypatch.setattr(ui, "_fe_names", lambda: ["FE1_a.sql"])
    monkeypatch.setattr(ui, "_ro", lambda ly, sql, ms=0: query_db_dicts(sql))
    assert [(r["kind"], r["object"], r["layers"]) for r in ui.fe_changes("FE1_a.sql")["rows"]] == [("column", "bcs.t.a", ["silver"]), ("schema", "new_schema", ["silver"])]


@pytest.mark.parametrize("path", ["/api/fe/changes?name=FE12_hogan_product_config_history.sql", "/api/fe/sql?name=FE12_hogan_product_config_history.sql"])
def test_routes(base, path):
    d = json.loads(urllib.request.urlopen(base + path).read())
    assert "error" not in d
