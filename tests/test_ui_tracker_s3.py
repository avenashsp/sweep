"""8.69: Query Tracker, S3 bucket (read only, Admins), Data Overview as one list, Object log, version and About."""
import argparse
import gzip
import json
import re
import time

import pytest

import sweep_ui as ui
from chain_support import LAYERS, chain_env, psql  # noqa: F401  (fixture)
from engine.core.sweep_streaming import read_stream_tail
from engine.pipeline.sweep_s3meta import head_object, list_objects
from test_day_loads import env  # noqa: F401  (fixture)

WHO = argparse.Namespace(user="boss", role="admin", must_change=False)


@pytest.fixture()
def bucket(tmp_path, monkeypatch):
    """A folder in place of the bucket, and the audit log in a file of its own."""
    b = tmp_path / "bucket"
    (b / "old" / "2026").mkdir(parents=True)
    rows = lambda a, z: "".join(f"{i},\"n, {i}\",{i * 2}\n" for i in range(a, z))      # noqa: E731
    (b / "A.T_001.csv.gz").write_bytes(gzip.compress(("ID,NAME,AMOUNT\n" + rows(1, 40001)).encode()))
    (b / "A.T_002.csv").write_text("ID,NAME,AMOUNT\n" + rows(1, 4))
    (b / "A.T_010.csv").write_text("7|x|2026-01-01\n8|y|2026-01-02\n")
    (b / "README.md").write_text("hello\n")
    (b / "old" / "2026" / "A.T_000.csv").write_text("ID\n1\n")
    monkeypatch.setitem(ui.STATE, "demo", False)
    monkeypatch.setenv("ORACLE_S3_BUCKET", str(b))
    monkeypatch.setenv("VSAM_S3_BUCKET", "")
    monkeypatch.setattr(ui, "AUDIT", tmp_path / "audit.jsonl")
    monkeypatch.setattr(ui, "BASE_DIR", tmp_path)
    ui.S3_CACHE.clear()
    return b


# ---------------------------------------------------------------- S3 bucket
def test_the_last_lines_of_a_file(bucket):
    f = str(bucket / "A.T_001.csv.gz")
    assert read_stream_tail(f, max_lines=2) == (['39999,"n, 39999",79998', '40000,"n, 40000",80000'], "")
    assert read_stream_tail(f, max_lines=9999, keep=100)[0][0].startswith("399")                         # a line that is cut off at the start is not shown
    f = bucket / "bad.csv.gz"
    f.write_bytes((bucket / "A.T_001.csv.gz").read_bytes()[:5000])                                       # a broken file has no last lines
    lines, err = read_stream_tail(str(f))
    assert lines == [] and err


def test_the_folders_and_files_of_the_bucket(bucket, monkeypatch):
    f = str(bucket / "A.T_002.csv")
    m = head_object(f)
    same = {"s3_last_modified": m["last_modified"], "s3_etag": m["etag"], "s3_size": m["size"], "size_bytes": m["size"], "s": "a", "t": "t"}
    monkeypatch.setattr(ui, "_ro", lambda layer, sql, ms=0: [{**same, "uri": f}, {**same, "uri": str(bucket / "A.T_001.csv.gz")}] if "oracle_load_log" in sql else
                        [{"uri": str(bucket / "A.T_010.csv"), "status": "FAILED", "s": "a", "t": "t", "message": "bad row"}])
    d = ui.s3_list({})
    assert [(x["name"], x["files"]) for x in d["dirs"]] == [("old", 1)] and [(x["name"], x["state"], x["table"], x["message"]) for x in d["files"]] == [
        ("A.T_001.csv.gz", "changed", "a.t", ""), ("A.T_002.csv", "loaded", "a.t", ""), ("A.T_010.csv", "failed", "a.t", "bad row"), ("README.md", "other", "", "")]
    assert d["all"]["files"] == 5 and d["root"] == "oracle" and [r["uri"] != "" for r in d["roots"]] == [True, False]
    assert [x["name"] for x in ui.s3_list({"dir": "old/2026"})["files"]] == ["A.T_000.csv"] and ui.s3_list({"dir": "old/2026"})["files"][0]["state"] == "new"
    assert [x["name"] for x in ui.s3_list({"q": "t_0"})["files"]][-1] == "old/2026/A.T_000.csv" and ui.s3_list({"q": "t_0"})["dirs"] == []
    assert [x["name"] for x in ui.s3_list({"state": "failed"})["files"]] == ["A.T_010.csv"]
    assert ui.s3_list({"root": "vsam"})["unset"] is True
    monkeypatch.setattr(ui, "_ro", lambda *a: 1 / 0)                                                      # no database: the files are listed, their status is not known
    d = ui.s3_list({})
    assert d["status_error"] and {x["state"] for x in d["files"]} == {""}
    monkeypatch.setenv("ORACLE_S3_BUCKET", str(bucket / "nope"))
    assert "no such folder" in ui.s3_list({})["failed"]


def test_the_listing_is_kept_until_it_is_refreshed(bucket, monkeypatch):
    monkeypatch.setattr(ui, "_ro", lambda *a: [])
    n = ui.s3_list({})["all"]["files"]
    (bucket / "new.csv").write_text("x\n")
    assert ui.s3_list({})["all"]["files"] == n and ui.s3_list({"refresh": "1"})["all"]["files"] == n + 1
    assert list_objects(str(bucket), limit=2)[1] is True and len(list_objects(str(bucket), limit=2)[0]) == 2


def test_first_and_last_rows_of_a_file(bucket):
    peek = lambda name, part="first": ui.s3_peek({"root": "oracle", "uri": str(bucket / name), "part": part}, WHO)      # noqa: E731
    a, z = peek("A.T_001.csv.gz"), peek("A.T_001.csv.gz", "last")
    assert a["cols"] == z["cols"] == ["ID", "NAME", "AMOUNT"] and [r[0] for r in a["rows"]] == list("12345") and [r[0] for r in z["rows"]] == ["39996", "39997", "39998", "39999", "40000"] and a["rows"][0][1] == "n, 1"
    assert [r[0] for r in peek("A.T_002.csv", "last")["rows"]] == ["1", "2", "3"]                          # the header is not a row
    assert peek("A.T_010.csv") == {"cols": None, "rows": [["7", "x", "2026-01-01"], ["8", "y", "2026-01-02"]]}      # another separator, no header
    assert "error" in peek("README.md") and "error" in peek("../audit.jsonl") and "error" in ui.s3_peek({"root": "oracle", "uri": "/etc/passwd"}, WHO)
    log = [json.loads(x) for x in ui.AUDIT.read_text().splitlines()]
    assert [(x["event"], x["part"]) for x in log] == [("s3_view", "first"), ("s3_view", "last"), ("s3_view", "last"), ("s3_view", "first")] and "n, 1" not in ui.AUDIT.read_text()


def test_viewers_have_no_way_to_s3_the_query_tracker_or_the_object_log():
    for path in ("/api/s3", "/api/s3/peek", "/api/ddl", "/api/ddl/one", "/api/data", "/api/objects/tree", "/api/objects/table"):
        with pytest.raises(ui.HttpError):
            ui.viewer_get(path, {}, "v")


# ---------------------------------------------------------------- Query Tracker
@pytest.mark.integration
def test_the_changes_of_a_database(env, monkeypatch):  # noqa: F811
    monkeypatch.setitem(ui.STATE, "demo", False)
    b, s = env.dbs["bronze"], env.dbs["silver"]
    psql(b, "SET session_replication_role = replica; TRUNCATE sweep_ctl.ddl_history")          # it is an immutable audit trail
    for i, (tag, obj, sql) in enumerate((("CREATE TABLE", "app.t", "CREATE TABLE app.t (id int)"), ("ALTER TABLE", "app.t", "ALTER TABLE app.t ADD COLUMN it''s int"), ("DROP INDEX", "app.ix", "DROP INDEX app.ix"), ("COMMENT", "app.t", "COMMENT ON TABLE app.t IS ''x''"))):
        psql(b, f"INSERT INTO sweep_ctl.ddl_history (username, client_ip, action_time, command_tag, object_type, object_identity, query_text) VALUES ('{'ann' if i else 'bob'}', '10.0.0.1', localtimestamp - interval '{10 - i} minutes', '{tag}', 'table', '{obj}', '{sql}')")
    d = ui.ddl_list({})
    assert [r["tag"] for r in d["rows"]] == ["COMMENT", "DROP INDEX", "ALTER TABLE", "CREATE TABLE"] and d["counts"] == {"": 4, "CREATE": 1, "ALTER": 1, "DROP": 1} and d["users"] == ["ann", "bob"] and d["rows"][0]["client"] == "10.0.0.1"
    assert [r["tag"] for r in ui.ddl_list({"kind": "ALTER"})["rows"]] == ["ALTER TABLE"] and ui.ddl_list({"kind": "ALTER"})["counts"][""] == 4 and ui.ddl_list({"kind": "x'"})["total"] == 4
    assert ui.ddl_list({"user": "bob"})["total"] == 1 and ui.ddl_list({"q": "it's"})["total"] == 1 and ui.ddl_list({"q": "%';--"})["total"] == 0 and ui.ddl_list({"to": "2000-01-01"})["total"] == 0
    one = ui.ddl_one({"id": d["rows"][2]["id"]})
    assert one["sql"] == "ALTER TABLE app.t ADD COLUMN it's int" and [x["tag"] for x in one["same"]] == ["COMMENT", "ALTER TABLE", "CREATE TABLE"] and one["same_total"] == "3" or one["same_total"] == 3
    assert "error" in ui.ddl_one({"id": "1; DROP TABLE x"}) and "error" in ui.ddl_one({"id": "999999"}) and "error" in ui.ddl_list({"layer": "x"})
    name, text = ui.export_csv({"ds": "ddl", "kind": "DROP"})
    assert name.startswith("sweep_ddl_") and len(text.splitlines()) == 2 and "DROP INDEX app.ix" in text
    # a copied layer: only what was changed in it after the copy
    psql(s, "SET session_replication_role = replica; TRUNCATE sweep_ctl.ddl_history; DELETE FROM sweep_ctl.layer_identity; INSERT INTO sweep_ctl.layer_identity (layer, copied_from, copied_at) VALUES ('silver', 'bronze', localtimestamp - interval '5 minutes');"
            "INSERT INTO sweep_ctl.ddl_history (action_time, command_tag, object_identity) VALUES (localtimestamp - interval '1 hour', 'CREATE TABLE', 'app.t'), (localtimestamp, 'ALTER TABLE', 'app.t')")
    d = ui.ddl_list({"layer": "silver"})
    assert [r["tag"] for r in d["rows"]] == ["ALTER TABLE"] and d["copy"]["from"] == "bronze" and len(ui.ddl_one({"layer": "silver", "id": d["rows"][0]["id"]})["same"]) == 1


@pytest.mark.integration
def test_the_overview_names_the_source_of_a_table(env, monkeypatch):  # noqa: F811
    monkeypatch.setitem(ui.STATE, "demo", False)
    psql(env.dbs["bronze"], "CREATE SCHEMA app; CREATE TABLE app.t (id int); CREATE TABLE app.other (id int)")
    for layer in LAYERS:
        env.manifest(layer, [{"schema": "app", "table": "t"}])
    d = {t["table"]: t for t in ui.overview_tables()["tables"]}
    assert d["t"]["track"] == "oracle" and d["other"]["track"] == "" and d["t"]["bronze"]["rows"] in (None, 0)


# ---------------------------------------------------------------- demo and pages
def test_the_demo_has_the_new_pages(monkeypatch):
    monkeypatch.setitem(ui.STATE, "demo", True)
    monkeypatch.setattr(ui, "audit", lambda *a, **k: None)
    t0 = time.time()
    d = ui.demo_ddl_list({})
    assert d["pages"] == 2 and len(d["rows"]) == ui.DDL_PAGE and "sql" not in d["rows"][0] and ui.demo_ddl_one({"id": d["rows"][0]["id"]})["sql"]
    assert all(r["at"] > ui.demo_ddl_list({"layer": "gold"})["copy"]["at"] for r in ui.demo_ddl_list({"layer": "gold"})["rows"]) and len(ui.demo_ddl_export({"kind": "DROP"})["rows"]) == d["counts"]["DROP"]
    s = ui.demo_s3_list({})
    assert all(s["counts"].values()) and s["dirs"] and ui.demo_s3_list({"root": "vsam", "dir": "archive/2026-11"})["files"]
    big = next(x for x in ui.demo_s3_list({"q": "_007"})["files"])
    assert big["size"] > ui.S3_AUTO
    first, last = (ui.demo_s3_peek({"root": "oracle", "uri": big["uri"], "part": p}, WHO) for p in ("first", "last"))
    assert len(first["rows"]) == len(last["rows"]) == 5 and first["cols"] == last["cols"] and first["rows"] != last["rows"]
    assert {r["layer"] for r in ui.demo_data_page({"ds": "object_log", "layer": "gold"})["rows"]} == {"gold"} and time.time() - t0 < 20


def test_the_data_overview_shows_all_layers_side_by_side():
    page = ui.APP_JS.split("/* one list: the schemas", 1)[1].split("/* live text filter", 1)[0]
    assert 'const OVS = { by: "name"' in ui.APP_JS and 'ldSeg([["name", "Name"], ["size", "Size"]], OVS.by' in page and "OVS.layer" not in ui.APP_JS and "data-ly" not in page
    assert page.count('Tables</th><th class="n">Rows</th><th class="n">Size</th>') == 1 and 'colspan="${2 + 3 * L.length}"' in page


def test_the_menu_the_icons_and_the_light_theme():
    js, css = ui.APP_JS, ui.STYLE_CSS
    nav, viewer = (re.findall(r'\["(\w+)", "[^"]+"\]', js.split(f"{v} = [", 1)[1].split("]];", 1)[0] + "]") for v in ("let NAV", "const VIEWER_NAV"))
    icons = set(re.findall(r"(\w+): '<", js.split("const NIC = {", 1)[1].split("};", 1)[0]))
    assert set(nav) | set(viewer) == icons and "settings" not in nav + viewer and len(nav) == 13
    assert "isAdmin() ? '<button class=\"mi\" id=\"me-st\">Settings'" in js and "#me:hover" not in css and "#me.open .mm{display:block}" in css     # opened by a click, Settings for Admins
    light = dict(re.findall(r"--(\w+):(#\w{6})", css.split("[data-theme=light]{", 1)[1].split("}", 1)[0]))

    def lum(h):
        c = [int(h[i:i + 2], 16) / 255 for i in (1, 3, 5)]
        return sum(w * (x / 12.92 if x <= .03928 else ((x + .055) / 1.055) ** 2.4) for w, x in zip((.2126, .7152, .0722), c))
    ratio = lambda a, b: (max(lum(a), lum(b)) + .05) / (min(lum(a), lum(b)) + .05)      # noqa: E731
    assert max(lum(light[k]) for k in ("bg", "side", "card", "card2")) < .85                                          # no white areas
    assert min(ratio(light[t], light[b]) for t in ("fg", "mut", "ok", "warn", "err", "run", "b", "s", "g", "a", "x") for b in ("bg", "side", "card", "card2")) >= 4.5
    assert min(ratio(light[t], light[t + "bg"]) for t in ("ok", "warn", "err", "run")) >= 4.5 and ratio("#ffffff", light["btn"]) >= 4.5


def test_the_pages():
    js, html = ui.APP_JS, ui.INDEX_HTML
    assert f'data-v="{ui.VERSION}"' in html and f'<div class="ver">v{ui.VERSION}</div>' in html and js.count("esc(VER)") == 2
    assert '["ddl", "Query Tracker"], ["about", "About"]' in js and "DCC Migration Team" in js and '["obj", "Object log"]' in js
    assert "Control tables" not in js and "By schema & table" not in js and "ctl" not in ui.datasets_meta()
    assert set(ui.DATASETS) == {"load_log", "attempts", "deltas", "runs", "rejects", "reject_summary", "object_log"}
    names = js[js.index("const S3T = {") if "const S3T = {" in js else js.index("S3T = {"):].split("};")[0]
    assert all(f"{k}: [" in names for k in ui.S3_STATES)
