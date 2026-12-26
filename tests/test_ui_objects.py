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
    d["errors"] = {"gold": "down"}
    n = {x["label"]: x["n"] for x in ui._obj_summary(d)["rows"]}
    assert n["Tables"] == {"bronze": 2, "silver": 2, "gold": None, "diamond": 2} and n["Partitions"]["bronze"] == 3 and n["Schemas"]["bronze"] == 1
    page = lambda **p: ui._obj_page(d, p)  # noqa: E731
    assert page(type="pk", track="none")["total"] == 1 and page(type="view", track="VSAM")["total"] == 2
    assert page(type="view", table="t1")["total"] == 1 and page(type="view", table="a.t")["total"] == 1 and page(type="function", table="t1")["total"] == 1
    assert page(type="pk", missing="silver")["total"] == 2 and page(type="pk")["counts"] == {"bronze": 2, "silver": 0, "gold": None, "diamond": 0}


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
    monkeypatch.setattr(ui, "_layers", lambda: [SimpleNamespace(name="bronze")])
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
    c = ui._layer_counts(SimpleNamespace(name="bronze"))
    assert c["tables"] == 4 and c["schemas"] == 2
    # 8.46: the board and the map of one table
    b = ui.objects_board({"type": "fk"})
    assert {x["k"]: (x["n"], x["missing"]) for x in b["types"]}["fk"] == (2, 0) and b["schemas"] == [{"schema": "app", "n": 2, "yes": [2], "missing": [0]}]
    m = ui.objects_map({"table": "app.bank"})
    assert [o["table"] for o in m["children"]] == ["app.acc", "app.ev"] and m["parents"] == [] and {k: [o["name"] for o in v] for k, v in m["groups"].items() if v} == {"pk": ["bank_pkey"], "uk": ["ak"], "check": ["ck"], "view": ["v1"]}
    assert [(c["name"], c["type"]) for c in m["columns"]] == [("bank_id", "integer"), ("code", "text"), ("region", "text")] and m["layer"] == "bronze"
    acc = ui.objects_map({"table": "APP.acc"})
    assert acc["table"] == "app.acc" and [(o["table"], o["text"]) for o in acc["parents"]] == [("app.bank", "bank_id")]
    assert "columns" not in ui.objects_map({"table": "app.bank"}, viewer=True) and "error" in ui.objects_map({"table": "app.nope"})
    assert ui.objects_tables({"q": "acc"})["tables"] == ["app.acc"]


def test_board_and_table_map(get):
    b = get("/api/objects/board?type=fk")[1]
    assert [x["k"] for x in b["types"]] == list(ui.OBJ_TYPES) and sum(h["n"] for h in b["schemas"]) == next(x["n"] for x in b["types"] if x["k"] == "fk")
    red = [(h["schema"], ly) for h in b["schemas"] for ly, m in zip(b["layers"], h["missing"]) if m]
    assert red and all(get(f"/api/objects?type=fk&schema={s}&missing={ly}")[1]["total"] for s, ly in red)           # a red field leads to what is missing
    m = get("/api/objects/map?table=bcs.account")[1]
    assert m["columns"] and m["groups"]["pk"] and m["children"] and all(o["table"] for o in m["children"] + m["parents"])
    assert get("/api/objects/tables?q=bcs.acc")[1]["tables"][0] == "bcs.account" and "error" in get("/api/objects/map?table=x.y")[1]
    v = get("/api/objects/map?table=bcs.account", True)[1]                                                         # a Viewer: no columns, no expressions
    assert "columns" not in v and all(o["text"] == "" for o in v["groups"]["check"] + v["groups"]["index"]) and "CHECK (" not in json.dumps(v)
    assert get("/api/objects/board?type=pk", True)[0] == 200 and get("/api/objects/tables?q=acc", True)[0] == 200


def test_viewers_get_no_errors_from_board_and_map(monkeypatch):
    monkeypatch.setitem(ui.STATE, "demo", False)
    d = {**ui._obj_merge({"bronze": [row("pk", "p", "a.t", "id")], "silver": None}, {}), "errors": {"silver": "host db-1.internal refused"}}
    monkeypatch.setattr(ui, "objects_load", lambda refresh=False: d)
    out = json.dumps([ui.viewer_get(p, {"table": "a.t"}, "v") for p in ("/api/objects/board", "/api/objects/map", "/api/objects/tables")])
    assert "db-1" not in out and '"p"' in out
