"""8.56 to 8.58: the Jobs & Logs window on every page, the FE Files page with a list and a detail side, the order of the sidebar."""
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
    assert re.findall(r'\["\w+", "([^"]+)"', nav + "]") == ["Dashboard", "Pipelines", "Promote & Purge", "Schedules", "FE Files", "Data Models", "Loads & Monitor", "Deltas & Rejects", "Table Explorer", "Objects Explorer",
                                                                     "Data Overview", "Validate & Reconcile", "File Explorer"]      # Settings is in the user menu


def test_the_tabs_of_loads_and_monitor():
    page = JS.split("V.monitor = async", 1)[1].split("/* ---- Data Overview", 1)[0]
    assert re.findall(r'\["\w+", "([^"]+)"\]', page.split("filter", 1)[0]) == ["Live monitor", "Load log", "Load time", "Runs", "Object log"] and 'LM = { tab: "live"' in JS and '["time", "live"].includes' in page      # a Viewer has two of them
    assert '[["deltas", "Delta registry"], ["rejects", "Rejects"]]' in JS and "Loads & Deltas" not in JS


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
    assert ">Apply ${nFiles(due)}…</button>" in page and "`Apply ${files} to `" in win and "fe-ddl apply --layer ${to}" in win
    assert not re.search(r"[Pp]romote|>Run |`Run ", page + win)
    assert '$("#fe-d")) refresh("fe")' in JS and 'id="fe-d"' in page                             # the page looks again after a job


def test_the_fe_page_shows_one_layer():
    page = JS.split("V.fe = async () => {", 1)[1].split("\n};\n", 1)[0]
    assert "data-fl=" in page and "Dry Run…" in page and "fe-check" not in JS and "gbar(" in page
    d = ui.demo_fe()
    for f in d["files"]:                                       # counts and failed statements for every layer that ran the file
        ran = {ly for ly in ui.LAYERS[1:] if f[ly] != "PENDING"}
        assert set(d["stat"].get(f["file"], {})) == ran and set(d["failed"].get(f["file"], {})) == ({ly for ly in ran if f[ly] == "PARTLY"})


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


# ---------------------------------------------------------------- 8.57: log viewer and animations
def test_the_log_opens_with_its_last_part_and_a_file_as_before(base, tmp_path):
    get = lambda p: json.loads(urllib.request.urlopen(base + p).read())      # noqa: E731
    r, full = get("/api/logs?tail=1&n=20000"), get("/api/logs?tail=1")
    assert r["end"] == r["size"] and 19000 < r["end"] - r["start"] <= 20000 and full["text"].endswith(r["text"]) and full["start"] == 0
    p = tmp_path / "x.log"
    p.write_text("".join(f"line {i}\n" for i in range(200000)))
    size = p.stat().st_size
    a, b = ui._file_slice(p, None, None, True, n=5000), ui._file_slice(p, None, None, True, n=10**9)
    assert a["end"] == b["end"] == size and a["text"].startswith("line ") and a["text"].endswith("line 199999\n") and size - 5000 <= a["start"] < size - 4900
    assert ui.CHUNK - 20 < size - b["start"] <= ui.CHUNK                      # never more than one chunk
    assert ui._file_slice(p, None, None, True)["start"] == b["start"]


def test_a_poll_only_adds_the_new_lines():
    v = JS.split("function mountViewer(el, o) {")[1].split("\nconst plTabs")[0]
    poll = v.split("setInterval(async () => {")[1]
    assert "draw()" not in poll and "add(r.text)" in poll and "if (more)" in poll
    assert ".vbl{content-visibility:auto}" in ui.STYLE_CSS
    assert "LAST = 1500" in v and "Showing the latest" in v and "Show full log" in v and "S.follow && all() > LAST + 200 && cut()" in v
    assert "S.size > FBIG ? fvBig(S.size" in v and "FBIG = 20000000" in JS and "Earlier" not in v      # above 20 MB: only the download


def test_the_window_has_only_the_search_the_switch_and_the_full_log_above_the_log():
    w = JS.split("function jobsLog(j) {")[1].split("function jobsClose")[0]
    assert "j.command" not in w and "jobsHead" not in JS and 'down: $("#jp-dl")' in w
    head = JS.split('<div class="card jp"')[1].split("</div>")[0]
    assert head.index('id="jp-dl"') < head.index("data-x")                   # Download at the top right, beside Close
    row = JS.split('return `<div class="jr ')[1].split("</div>`")[0]
    assert "j.command" in row.split('title="')[1].split('"><span')[0]         # the command is in the tooltip of the job


def test_animations_run_everywhere_and_can_be_switched_off():
    css = ui.STYLE_CSS
    assert "prefers-reduced-motion" not in css + JS
    names = set(re.findall(r"@keyframes (\w+)", css))
    used = re.findall(r"animation:(\w+) [^;}]*", css)
    assert set(used) - {"none"} <= names and all("steps(" in x for x in re.findall(r"animation:(?!none)[^;}]*", css))      # few pictures per second
    assert "[data-motion=off] *" in css and "animation:none!important" in css and 'id="motion"' in ui.INDEX_HTML and '<span>Turn ${on ? "off" : "on"} Animation</span><svg' in JS and '"sweep.motion"' in JS
    assert not re.search(r"aside\{[^}]*transition", css)
