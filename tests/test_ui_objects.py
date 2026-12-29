"""Objects Explorer and the Dashboard counts: demo pages, merge rules, viewer rules, and the catalog SQL against a real PostgreSQL (when reachable)."""
import json
import threading
import urllib.error
import urllib.request
from types import SimpleNamespace

import pytest

import sweep_ui as ui


@pytest.fixture()
def get():
    old = dict(ui.STATE)
    ui.STATE.update(demo=True, auth=False)
    srv = ui.ThreadingHTTPServer(("127.0.0.1", 0), ui.Handler)
    threading.Thread(target=srv.serve_forever, daemon=True).start()

    def call(path, viewer=False):
        rq = urllib.request.Request(f"http://127.0.0.1:{srv.server_address[1]}{path}", headers={"Cookie": "sweep_demo_role=viewer"} if viewer else {})
        try:
            with urllib.request.urlopen(rq, timeout=20) as r:
                body = r.read()
                return r.status, json.loads(body) if "json" in r.headers["Content-Type"] else body.decode("utf-8-sig")
        except urllib.error.HTTPError as e:
            return e.code, {}
    yield call
    srv.shutdown()
    srv.server_close()
    ui.STATE.clear()
    ui.STATE.update(old)


def row(typ, name, tables="", d1="", d2="", schema="a", n="0"):
    return {"type": typ, "schema": schema, "name": name, "tables": tables, "d1": d1, "d2": d2, "n": n}


def test_merge_states_counts_and_tracks():
    b = [row("#table", "", n="2"), row("#partition", "", n="3"), row("pk", "p1", "a.t1", "id"), row("view", "v1", "a.t1, a.t2"), row("view", "v2", "a.v1"), row("function", "f", d1="x int"), row("pk", "p9", "a.model", "id")]
    s = [row("#table", "", n="2"), row("view", "v1", "a.t1, a.t2"), row("trigger", "g", "a.t2")]
    d = ui._obj_merge({"bronze": b, "silver": s, "gold": None, "diamond": s}, {"a.t1": {"Oracle"}, "a.t2": {"VSAM"}})
    r = {x["name"]: x for x in d["rows"]}
    assert [r["p1"][ly] for ly in d["layers"]] == ["yes", "missing", "?", "missing"]
    assert [r["g"][ly] for ly in d["layers"]] == ["no", "yes", "?", "yes"]
    assert r["p1"]["track"] == "Oracle" and r["g"]["track"] == "VSAM" and r["v2"]["track"] == "Oracle, VSAM" and r["f"]["track"] == "Oracle" and r["p9"]["track"] == ""
    assert r["v2"]["tables"] == "a.v1" and r["v2"]["real"] == "" and r["v1"]["real"] == "a.t1, a.t2"                    # a view is not a table that can be opened
    d["errors"] = {"gold": "down"}
    n = {x["label"]: x["n"] for x in ui._obj_summary(d)["rows"]}
    assert n["Tables"] == {"bronze": 2, "silver": 2, "gold": None, "diamond": 2} and n["Partitions"]["bronze"] == 3 and n["Schemas"]["bronze"] == 1
    page = lambda **p: ui._obj_page(d, p)  # noqa: E731
    assert page(type="pk", track="none")["total"] == 1 and page(type="view", track="VSAM")["total"] == 2
    assert page(type="view", table="t1")["total"] == 1 and page(type="view", table="a.t")["total"] == 1 and page(type="function", table="t1")["total"] == 1
    assert page(type="pk", missing="silver")["total"] == 2 and page(type="pk")["counts"] == {"bronze": 2, "silver": 0, "gold": None, "diamond": 0}


def test_what_a_table_list_leaves_out_is_not_missing(monkeypatch):
    """VSAM tables that no data model reads stay in bronze, the ones a model reads go to silver only: they, their keys and what needs them are "no" there. "missing" stays for what should be there."""
    from engine.pipeline.sweep_layers import Layer
    r = lambda t, track="oracle", on=True: {"track": track, "schema": "a", "table": t, "enabled": on}      # noqa: E731
    lists = {"bronze": [r("ora"), r("off"), r("new"), r("stay", "vsam"), r("read", "vsam")], "silver": [r("ora"), r("off", on=False), r("new"), r("read", "vsam"), r("model", "model_output")],
             "gold": [r("ora"), r("new"), r("model", "model_output")], "diamond": []}      # diamond has no list yet: nothing is known, so nothing is left out
    monkeypatch.setattr(ui, "_layers", lambda: [Layer(n) for n in lists])
    monkeypatch.setattr(ui, "manifest_rows", lambda ly, include_disabled=False: [x for x in lists[ly.name] if include_disabled or x["enabled"]])
    left = ui._obj_left_out()
    assert left == {"bronze": {"a.model"}, "silver": {"a.off", "a.stay"}, "gold": {"a.off", "a.stay", "a.read"}}
    full = [x for t in ("ora", "off", "new", "stay", "read") for x in (row("#name", t, f"a.{t}"), row("pk", f"pk_{t}", f"a.{t}", "id"))] + [
        row("fk", "fk1", "a.ora", "x", "a.stay (id)"), row("fk", "fk2", "a.ora", "x", "a.new (id)"), row("view", "v1", "a.ora, a.read"), row("view", "v2", "a.v1"), row("index", "i_ora", "a.ora", "x"), row("trigfunc", "f1", "a.ora, a.stay")]
    silver = [row("#name", "ora", "a.ora"), row("#name", "read", "a.read"), row("pk", "pk_read", "a.read", "id")]
    d = ui._obj_merge({"bronze": full, "silver": silver, "gold": [row("#name", "off", "a.off")], "diamond": []}, {}, left)
    got = {x["name"]: "".join({"yes": "+", "no": "-", "missing": "x"}[x[ly]] for ly in d["layers"]) for x in d["rows"]}
    assert got == {"pk_ora": "+xxx", "pk_new": "+xxx",                                  # planned: missing is a problem
                   "pk_stay": "+--x", "pk_read": "++-x", "fk1": "+--x", "fk2": "+xxx", "v1": "+x-x", "v2": "+x-x", "i_ora": "+xxx", "f1": "+xxx",
                   "pk_off": "+-xx"}                                                    # the table is in gold although the list leaves it out: its key is missing there
    assert d["tabs"]["a.stay"] == {"bronze": "yes", "silver": "no", "gold": "no", "diamond": "missing"} and d["tabs"]["a.new"]["silver"] == "missing"
    t = ui._obj_table({**d, "errors": {}}, "a.read")
    assert (t["left"], t["absent"]) == (["gold"], ["diamond"])
    old = ui._obj_merge({"bronze": full, "silver": silver}, {})                         # without lists everything counts as before
    assert {x["name"] for x in old["rows"] if x["silver"] == "missing"} >= {"pk_stay", "pk_off"}


def test_data_overview_uses_the_same_rule(monkeypatch):
    here = {"bronze": ["ora", "stay"], "silver": ["model"], "gold": []}
    monkeypatch.setattr(ui, "_layers", lambda: [SimpleNamespace(name=n) for n in here])
    monkeypatch.setattr(ui, "_ro", lambda ly, sql, ms=0: [{"schema": "a", "table": x, "kind": "r", "est_rows": "1", "size_bytes": "1"} for x in here[ly]])
    lists = {"bronze": ["ora", "stay"], "silver": ["ora", "model"], "gold": ["ora", "model"]}
    monkeypatch.setattr(ui, "manifest_rows", lambda ly, include_disabled=False: [{"schema": "a", "table": x, "track": "", "enabled": True} for x in lists[ly.name]])
    assert {x["table"]: x["left_out"] for x in ui.overview_tables()["tables"]} == {"ora": [], "stay": ["silver", "gold"], "model": ["bronze"]}
    monkeypatch.setattr(ui, "manifest_rows", lambda ly, include_disabled=False: [])                         # no lists yet: nothing is left out
    assert not any(x["left_out"] for x in ui.overview_tables()["tables"])


def test_demo_marks_only_real_gaps(get):
    d = ui._demo_objects()
    vsam = [x for x in d["rows"] if x["track"] == "VSAM"]
    assert vsam and not any(x["type"] == "pk" and x[ly] == "missing" and ly not in ui._demo_has(tuple(x["tables"].split("."))) for x in vsam for ly in d["layers"])
    t = get("/api/objects/table?table=bcs.stg_achfile_v")[1]
    assert (t["left"], t["absent"]) == (["silver", "gold", "diamond"], []) and get("/api/objects/table?table=bcs.stg_mxstbl_rec_v")[1]["left"] == ["gold", "diamond"]
    assert get("/api/objects/table?table=bcs.brokerglpair")[1]["left"] == []             # a table of a data model starts in silver


def test_every_tab_filters_pages_and_exports(get):
    summary = {x["k"]: x["n"] for x in get("/api/objects/summary")[1]["rows"] if x["k"]}
    assert list(summary) == list(ui.OBJ_TYPES)
    for k in ui.OBJ_TYPES:
        d = get(f"/api/objects?type={k}&size=25")[1]
        assert d["total"] and len(d["rows"]) == min(25, d["total"]) and d["counts"] == summary[k], k
    f = get("/api/objects?type=fk&schema=bcs&track=Oracle&q=fk_&size=25")[1]
    assert f["total"] > 0 and {r["schema"] for r in f["rows"]} == {"bcs"} and {r["track"] for r in f["rows"]} == {"Oracle"} and f["counts"]["bronze"] <= f["total"]
    last = get("/api/objects?type=fk&schema=bcs&track=Oracle&q=fk_&size=25&page=999")[1]
    assert last["page"] == last["pages"] == f["pages"]
    code, text = get("/api/export?ds=objects&type=fk&schema=bcs")
    assert code == 200 and text.splitlines()[0] == "Schema,Name,Table,Columns,References,Track,bronze,silver,gold,diamond" and len(text.splitlines()) > 50
    sql = get("/api/objects/sql?id=" + f["rows"][0]["id"])[1]
    assert sql["parts"][0]["sql"] and "error" in get("/api/objects/sql?id=nope")[1]


def test_viewers_see_lists_and_counts_but_no_sql(get):
    assert get("/api/objects/summary", True)[0] == 200 and get("/api/scripts", True)[1]["fe"]["total"] == 17
    chk = get("/api/objects?type=check", True)[1]
    assert [c["k"] for c in chk["cols"]] == ["schema", "name", "tables", "track"] and "CHECK (" not in json.dumps(chk["rows"])
    assert get("/api/objects/sql?id=" + chk["rows"][0]["id"], True)[0] == 403 and get("/api/export?ds=objects&type=pk", True)[0] == 403


def test_viewers_never_get_database_errors(monkeypatch):
    monkeypatch.setitem(ui.STATE, "demo", False)
    d = {**ui._obj_merge({"bronze": [], "silver": None}, {}), "errors": {"silver": "host db-1.internal refused"}}
    monkeypatch.setattr(ui, "objects_load", lambda refresh=False: d)
    monkeypatch.setattr(ui, "scripts", lambda: {"fe": {"error": "/secret/path"}, "models": {"total": 1}})
    out = json.dumps([ui.viewer_get(p, {}, "v") for p in ("/api/objects", "/api/objects/summary", "/api/scripts")])
    assert "db-1" not in out and "secret" not in out


SEED = """
CREATE SCHEMA app; CREATE SCHEMA "odd.x"; CREATE TYPE app.t_status AS ENUM ('open', 'it''s'); CREATE DOMAIN app.d_pos AS int CHECK (VALUE > 0); CREATE TYPE app.t_pair AS (a int, b text);
CREATE TABLE app.bank(bank_id int PRIMARY KEY, code text, region text, CONSTRAINT ak UNIQUE (code, region), CONSTRAINT ck CHECK (code <> 'x'));
CREATE TABLE app.acc(acc_id bigserial PRIMARY KEY, bank_id int CONSTRAINT fk_bank REFERENCES app.bank); CREATE INDEX ix_acc ON app.acc (bank_id);
CREATE TABLE app.ev(id int, d date, CONSTRAINT pk_ev PRIMARY KEY (id, d), CONSTRAINT fk_ev FOREIGN KEY (id) REFERENCES app.bank) PARTITION BY RANGE (d); CREATE INDEX ix_ev ON app.ev (d);
CREATE TABLE app.ev_1 PARTITION OF app.ev FOR VALUES FROM ('2020-01-01') TO ('2021-01-01'); CREATE TABLE "odd.x"."T able"("Id" int PRIMARY KEY);
CREATE VIEW app.v1 AS SELECT a.acc_id, b.code FROM app.acc a JOIN app.bank b USING (bank_id); CREATE MATERIALIZED VIEW app.mv AS SELECT count(*) AS n FROM app.ev; CREATE SEQUENCE app.seq_free;
CREATE FUNCTION app.trg() RETURNS trigger LANGUAGE plpgsql AS $$BEGIN RETURN NEW; END$$; CREATE TRIGGER "t ON x" BEFORE INSERT OR UPDATE ON app.ev FOR EACH ROW EXECUTE FUNCTION app.trg();
CREATE FUNCTION app.f(a int, b text DEFAULT 'x,y') RETURNS int LANGUAGE sql AS 'select 1'; CREATE FUNCTION app.f(a int) RETURNS int LANGUAGE sql AS 'select 1'; CREATE PROCEDURE app.p(a int) LANGUAGE sql AS 'select 1';
"""


def test_catalog_sql_on_a_real_database(pg_db, monkeypatch):
    from engine.core.sweep_common import query_db_dicts, run_psql
    run_psql(SEED)
    monkeypatch.setattr(ui, "_layers", lambda: [SimpleNamespace(name="bronze", objects="apply")])
    monkeypatch.setattr(ui, "_ro", lambda ly, sql, ms=0: query_db_dicts(sql))
    monkeypatch.setattr(ui, "q", lambda ly, sql: query_db_dicts(sql))
    monkeypatch.setattr(ui, "manifest_rows", lambda *a, **k: [{"schema": "app", "table": "bank", "track": "oracle"}])
    monkeypatch.setattr(ui, "OBJ_CACHE", {})
    s = ui.objects_summary({})
    assert not s["errors"] and {r["k"] or r["label"]: r["n"]["bronze"] for r in s["rows"]} == {
        "Schemas": 2, "Tables": 4, "Partitions": 1, "pk": 4, "fk": 2, "uk": 1, "check": 1, "index": 2, "view": 1, "matview": 1, "sequence": 2, "trigger": 1, "trigfunc": 1,
        "function": 2, "procedure": 1, "type": 3}
    d = ui.objects_load()
    fk = next(r for r in d["rows"] if r["name"] == "fk_bank")
    assert (fk["tables"], fk["d1"], fk["d2"]) == ("app.acc", "bank_id", "app.bank (bank_id)")
    assert next(r for r in d["rows"] if r["name"] == "v1")["tables"] == "app.acc, app.bank"
    for r in d["rows"]:
        text = ui.object_sql({"id": r["id"]})["parts"][0]["sql"]
        assert text.startswith(("CREATE ", "ALTER TABLE ")), (r["type"], r["name"], text)
    c = ui._layer_counts(SimpleNamespace(name="bronze", extra=False, upstream=None))
    assert c["tables"] == 4 and c["schemas"] == 2
    # 8.46: the board and the map of one table
    b = ui.objects_board({"type": "fk"})
    assert {x["k"]: (x["n"], x["missing"]) for x in b["types"]}["fk"] == (2, 0) and b["schemas"] == [{"schema": "app", "n": 2, "bad": 0, "yes": [2], "missing": [0]}]
    m = ui.objects_map({"table": "app.bank"})
    assert [o["table"] for o in m["children"]] == ["app.acc", "app.ev"] and m["parents"] == [] and {k: [o["name"] for o in v] for k, v in m["groups"].items() if v} == {"pk": ["bank_pkey"], "uk": ["ak"], "check": ["ck"], "view": ["v1"]}
    assert [(c["name"], c["type"]) for c in m["columns"]] == [("bank_id", "integer"), ("code", "text"), ("region", "text")] and m["layer"] == "bronze"
    acc = ui.objects_map({"table": "APP.acc"})
    assert acc["table"] == "app.acc" and [(o["table"], o["text"]) for o in acc["parents"]] == [("app.bank", "bank_id")]
    assert "columns" not in ui.objects_map({"table": "app.bank"}, viewer=True) and "error" in ui.objects_map({"table": "app.nope"})
    assert ui.objects_tables({"q": "acc"})["tables"] == ["app.acc"]
    # 8.47: schema -> table -> objects. Two layers, the second one lacks some of them; a name with a dot of its own stays whole
    run_psql('CREATE TABLE app.bare(x int); CREATE UNIQUE INDEX ux ON app.bank (lower(code)); CREATE SEQUENCE app.s2 OWNED BY app.bank.code;')
    full = query_db_dicts(ui.OBJ_SQL)
    less = [r for r in full if r["name"] not in ("ix_acc", "v1", "f", "bare", "pk_ev") and r["tables"] != "app.bare"]
    data = {**ui._obj_merge({"bronze": full, "silver": less}, {"app.bank": {"Oracle"}, "app.acc": {"VSAM"}}), "errors": {}}
    tree = {s["s"]: s for s in ui._obj_tree(data)["schemas"]}
    assert set(tree) == {"app", "odd.x"} and tree["odd.x"]["tables"] == [["T able", 1, 0]] and [t[0] for t in tree["app"]["tables"]] == ["acc", "bank", "bare", "ev"]
    assert dict((t[0], t[1:]) for t in tree["app"]["tables"])["bare"] == [0, 0] and tree["app"]["miss"] == 5                     # ix_acc, v1, pk_ev, f, f
    s = ui._obj_schema(data, "app")
    assert [t["t"] for t in s["tables"]] == ["acc", "bank", "ev", "bare"]                                                        # something missing first
    bare = s["tables"][-1]
    assert bare["c"] == {} and bare["in"] == ["yes", "missing"] and bare["miss"] == [0, 0]
    assert {g["k"]: [o["name"] for o in g["rows"]] for g in s["rest"]} == {"sequence": ["seq_free"], "function": ["f", "f"], "procedure": ["p"], "type": ["d_pos", "t_pair", "t_status"]}
    assert sum(t["n"] for t in s["types"]) == tree["app"]["n"] and ui._obj_schema(data, "odd.x")["tables"][0]["t"] == "T able" and "error" in ui._obj_schema(data, "nope")
    b = ui._obj_table(data, "APP.bank")
    assert b["table"] == "app.bank" and [g["k"] for g in b["groups"]] == ["pk", "uk", "check", "index", "sequence", "view"] and [o["tables"] for o in b["kids"]] == ["app.acc", "app.ev"] and b["absent"] == []
    assert ui._obj_table(data, "app.bare")["absent"] == ["silver"] and ui._obj_table(data, "app.bare")["groups"] == [] and "error" in ui._obj_table(data, "app.v1")
    assert ui._obj_table(data, "odd.x.T able")["groups"][0]["rows"][0]["schema"] == "odd.x"
    monkeypatch.setattr(ui, "objects_load", lambda refresh=False: data)
    monkeypatch.setattr(ui, "_layers", lambda: [SimpleNamespace(name="bronze", objects="apply"), SimpleNamespace(name="silver", objects="report")])
    for o in data["rows"]:
        x = ui.object_sql({"id": o["id"]})
        assert x["object"]["name"] == o["name"] and bool(x["fix"]) == (o["silver"] == "missing") and x["parts"][0]["sql"].startswith(("CREATE ", "ALTER TABLE "))


def test_board_and_table_map(get):
    b = get("/api/objects/board?type=fk")[1]
    assert [x["k"] for x in b["types"]] == list(ui.OBJ_TYPES) and sum(h["n"] for h in b["schemas"]) == next(x["n"] for x in b["types"] if x["k"] == "fk")
    red = [(h["schema"], ly) for h in b["schemas"] for ly, m in zip(b["layers"], h["missing"]) if m]
    assert red and all(get(f"/api/objects?type=fk&schema={s}&missing={ly}")[1]["total"] for s, ly in red)           # a red field leads to what is missing
    m = get("/api/objects/map?table=bcs.broker")[1]
    assert m["columns"] and m["groups"]["pk"] and m["children"] and all(o["table"] for o in m["children"] + m["parents"])
    assert get("/api/objects/tables?q=bcs.brok")[1]["tables"][0] == "bcs.broker" and "error" in get("/api/objects/map?table=x.y")[1]
    v = get("/api/objects/map?table=bcs.broker", True)[1]                                                         # a Viewer: no columns, no expressions
    assert "columns" not in v and all(o["text"] == "" for o in v["groups"]["check"] + v["groups"]["index"]) and "CHECK (" not in json.dumps(v)
    assert get("/api/objects/board?type=pk", True)[0] == 200 and get("/api/objects/tables?q=acc", True)[0] == 200


def test_viewers_get_no_errors_from_board_and_map(monkeypatch):
    monkeypatch.setitem(ui.STATE, "demo", False)
    d = {**ui._obj_merge({"bronze": [row("pk", "p", "a.t", "id")], "silver": None}, {}), "errors": {"silver": "host db-1.internal refused"}}
    monkeypatch.setattr(ui, "objects_load", lambda refresh=False: d)
    out = json.dumps([ui.viewer_get(p, {"table": "a.t"}, "v") for p in ("/api/objects/board", "/api/objects/map", "/api/objects/tables")])
    assert "db-1" not in out and '"p"' in out


def test_schemas_tables_and_what_belongs_to_them(get):
    tree = get("/api/objects/tree")[1]
    n = {x["k"]: x for x in get("/api/objects/board?type=pk")[1]["types"]}
    assert sum(s["n"] for s in tree["schemas"]) == sum(x["n"] for x in n.values()) and sum(s["miss"] for s in tree["schemas"]) == sum(x["missing"] for x in n.values())
    s = next(x for x in tree["schemas"] if x["s"] == "bcs")
    d = get("/api/objects/schema?schema=bcs")[1]
    assert len(d["tables"]) == len(s["tables"]) and sum(t["n"] for t in d["types"]) == s["n"] and [g["k"] for g in d["rest"]] == ["function", "procedure", "type"]
    bad = [t["t"] for t in d["tables"] if any(t["miss"])]
    assert bad and [t["t"] for t in d["tables"][:len(bad)]] == bad and {t[0] for t in s["tables"] if t[2]} == set(bad)          # the ones with something missing are first
    t = get(f"/api/objects/table?table=bcs.{bad[0]}")[1]
    assert dict((g["k"], len(g["rows"])) for g in t["groups"]) == d["tables"][0]["c"] and all(f"bcs.{bad[0]}" in o["tables"].split(", ") for g in t["groups"] for o in g["rows"])
    assert "error" in get("/api/objects/table?table=x.y")[1] and "error" in get("/api/objects/schema?schema=nope")[1]
    v = get("/api/objects/table?table=bcs.bankscorecard", True)[1]                                                       # a Viewer: the same lists without expressions
    assert {g["k"] for g in v["groups"]} >= {"check", "index"} and "CHECK (" not in json.dumps(v) and "btree" not in json.dumps(v) and all(o["d1"] for g in v["groups"] for o in g["rows"] if g["k"] == "pk")
    assert get("/api/objects/tree", True)[0] == 200 and "open, closed" not in json.dumps(get("/api/objects/schema?schema=bcs", True)[1])


def test_viewers_get_no_errors_from_the_new_lists(monkeypatch):
    monkeypatch.setitem(ui.STATE, "demo", False)
    d = {**ui._obj_merge({"bronze": [row("pk", "p", "a.t", "id"), row("#name", "t", "a.t")], "silver": None}, {}), "errors": {"silver": "host db-1.internal refused"}}
    monkeypatch.setattr(ui, "objects_load", lambda refresh=False: d)
    out = json.dumps([ui.viewer_get(p, {"table": "a.t", "schema": "a"}, "v") for p in ("/api/objects/tree", "/api/objects/schema", "/api/objects/table")])
    assert "db-1" not in out and out.count('"p"') == 1 and '"?"' in out


@pytest.mark.parametrize("typ, track, tables, report, words", [
    ("fk", "Oracle", "a.t", (), ("ORACLE > load-obj, layer gold, stage fk", "FE Files")), ("check", "Oracle", "a.t", (), ("stage alter",)), ("pk", "VSAM", "a.t", (), ("VSAM > load-obj, layer gold",)),
    ("index", "VSAM", "a.t", (), ("FE file", "data model")), ("trigfunc", "Oracle", "a.t", ("gold",), ("stage triggers",)), ("pk", "", "a.t", (), ("data model",)), ("view", "Oracle", "a.t", (), ("The next chain creates it in gold", "LAYERS > schema-obj, layer gold")),
    ("view", "Oracle", "a.t", ("gold",), ("only reports", "owner of gold")), ("sequence", "Oracle", "", (), ("The next chain creates it in gold",)), ("sequence", "Oracle", "a.t", (), ("created together with the table",))])
def test_how_a_missing_object_is_created(typ, track, tables, report, words, monkeypatch):
    monkeypatch.setitem(ui.STATE, "demo", True)
    o = {"type": typ, "schema": "a", "name": "x", "track": track, "tables": tables, "bronze": "yes", "silver": "yes", "gold": "missing", "diamond": "missing"}
    text = ui._obj_fix(o, ("bronze", "silver", "gold", "diamond"), report)
    assert all(w in text for w in words), text
    assert ui._obj_fix({**o, "gold": "yes", "diamond": "yes"}, ("bronze", "silver", "gold", "diamond"), report) == ""


def test_the_reason_of_a_missing_view_comes_from_the_object_list(monkeypatch):
    monkeypatch.setitem(ui.STATE, "demo", False)
    listed = [{"object_type": "view", "schema": "a", "name": "v", "enabled": True, "note": ""}, {"object_type": "materialized_view", "schema": "a", "name": "mv", "enabled": False, "note": "not translated"}]
    gone = []
    monkeypatch.setattr(ui, "_objects_listed", lambda ly: listed)
    monkeypatch.setattr(ui, "_ro", lambda ly, sql, ms=0: gone)
    fix = lambda name: ui._obj_fix({"type": "view", "track": "", "tables": "", "schema": "A", "name": name, "bronze": "yes", "silver": "missing"}, ("bronze", "silver"))  # noqa: E731
    assert fix("V").startswith("The next chain creates it in silver") and "Objects A.V" in fix("V") and "enabled=false in manifest/silver_objects.csv (not translated)" in fix("mv")
    assert "not in the Oracle dump" in fix("by_hand")
    gone.append({"action": "dropped"})
    assert "An FE file dropped it in silver" in fix("v")


def test_diamond_is_created_by_the_database_team():
    o = {"type": "view", "track": "Oracle", "tables": "a.t", "bronze": "no", "silver": "yes", "gold": "yes", "diamond": "missing"}
    assert "Database team" in ui._obj_fix(o, ("bronze", "silver", "gold", "diamond"), ("diamond",))
