"""8.21: load-rejects (Oracle + VSAM), layers reset-table, the level sheet of the inventory report and the fast Excel writer."""
import json
import subprocess
import sys

import pytest

import engine.core.sweep_common as c
import engine.pipeline.sweep_layers as sl
import engine.pipeline.sweep_rejects as rj
import engine.pipeline.sweep_reset as rs
from chain_support import LAYERS, chain_env, psql  # noqa: F401 - fixture
from test_day_loads import BAD, _csv, _detail, _key, _ledger, _promote_all, env  # noqa: F401 - fixture
from test_vsam_e2e import STEPS, repo, run_steps, write_csv  # noqa: F401 - fixture
from track_oracle import oracle_06_order as order


# ---------------------------------------------------------------- pure
def test_level_rows_levels_parents_children_and_cycles():
    f = lambda t, n=1: {"target_schema": "APP", "target_table": t, "size_bytes": n * 1024 * 1024}
    k = lambda t: ("app", t)
    edges = {k("child"): {k("parent"), k("lookup")}, k("grand"): {k("child")}, k("a"): {k("b")}, k("b"): {k("a")}, k("parent"): {k("parent")}}
    rows = {r["table"]: r for r in order.level_rows([f("grand"), f("child", 2), f("child", 3), f("parent"), f("a"), f("b")], edges)}
    assert {t: r["level"] for t, r in rows.items()} == {"parent": 0, "a": 0, "b": 0, "child": 1, "grand": 2}
    assert rows["child"]["parent_tables"] == "app.lookup (no file), app.parent" and rows["child"]["child_tables"] == "app.grand"
    assert rows["child"]["files"] == 2 and rows["child"]["size_mb"] == 5
    assert "circular dependency with app.b" in rows["a"]["note"] and rows["parent"]["note"] == "references itself"


def test_excel_report_reads_the_sheet_size_once_and_looks_the_same(tmp_path, monkeypatch):
    import openpyxl
    from openpyxl.worksheet.worksheet import Worksheet
    calls, real = [], Worksheet.max_column
    monkeypatch.setattr(c, "get_db_name", lambda: "")
    monkeypatch.setattr(Worksheet, "max_column", property(lambda self: calls.append(1) or real.fget(self)))
    c.generate_excel_report(tmp_path / "r.xlsx", {"A": [{"x": i, "y": f"t{i}"} for i in range(300)], "B": [["h1", "h2"], [1, "z"]], "C": []})
    assert len(calls) < 30                                            # not once per row
    monkeypatch.undo()
    wb = openpyxl.load_workbook(tmp_path / "r.xlsx")
    ws = wb["A"]
    assert (ws.max_row, ws.max_column, ws.freeze_panes) == (301, 2, "A2") and wb["C"]["A1"].value == "No data recorded"
    assert ws["A1"].font.bold and ws["B1"].fill.start_color.rgb.endswith("1F4E79")
    assert ws["B301"].value == "t299" and ws["B301"].border.left.style == "thin" and ws["A301"].alignment.horizontal == "right"
    assert ws["A2"].fill.fill_type == "solid" and ws["A3"].fill.fill_type is None and ws.column_dimensions["A"].width == 12


def test_reset_refuses_unclear_table_names():
    for bad in ("", "customer", "a.b.c", "app."):
        with pytest.raises(sl.LayerError):
            rs.parse_tables(bad)
    assert rs.parse_tables("App.T1, app.t2,APP.t1") == [("app", "t1"), ("app", "t2")]


# ---------------------------------------------------------------- load-rejects, Oracle
def _rejects(env, track="oracle", tables=("app.t",), **kw):
    with sl.use_layer("bronze"):
        out, code = rj.load_rejects(track, list(tables), **kw)
    return [r for _, r in out], code


T = "CREATE SCHEMA app; CREATE TABLE app.t (id int PRIMARY KEY, code varchar(3), n int NOT NULL);"
LEFT = "SELECT string_agg(row_no || ':' || reason, ',' ORDER BY row_no) FROM sweep_ctl.load_rejects"
ROWS = "SELECT string_agg(concat_ws(':', id, code, n), ',' ORDER BY id) FROM app.t"


@pytest.mark.integration
def test_rejected_rows_load_after_the_fix_and_promote(env):
    env.everywhere(T)
    env.tables({"table": "t"})
    env.load({"t": {"a.csv.gz": 'id,code,n\n1,abc,1\n2,"lo,ng",2\n3,ok,\n3,x,3\n3,y,4\n5,wayy,5\nbad,q,6\n'}})
    assert env.b(LEFT) == "2:BAD_VALUE,3:NOT_NULL,4:DUP_IN_FILE,6:BAD_VALUE,7:BAD_VALUE"
    _promote_all(env)
    env.everywhere("ALTER TABLE app.t ALTER COLUMN code TYPE varchar(5)")
    before = env.b("SELECT count(*) FROM sweep_ctl.load_history")
    (r,), code = _rejects(env, dry_run=True)
    assert (r.status, r.rows, r.loaded, r.left, code) == ("DRY_RUN", 4, 2, 2, 0) and {x[0] for x in r.reasons} == {"NOT_NULL", "BAD_VALUE"}
    assert env.b(LEFT) == "2:BAD_VALUE,3:NOT_NULL,4:DUP_IN_FILE,6:BAD_VALUE,7:BAD_VALUE" and env.b(ROWS) == "1:abc:1,3:y:4"
    assert env.b("SELECT count(*) FROM sweep_ctl.load_history") == before
    (r,), code = _rejects(env)
    assert (r.loaded, r.left, code) == (2, 2, 0)
    assert env.b(LEFT) == "3:NOT_NULL,4:DUP_IN_FILE,7:BAD_VALUE"
    assert env.b("SELECT loaded_rows FROM sweep_ctl.oracle_load_log") == "4"
    _promote_all(env)
    for l in LAYERS:
        assert psql(env.dbs[l], ROWS) == "1:abc:1,2:lo,ng:2,3:y:4,5:wayy:5", l
        assert _ledger(env, l) == {"t": "LEDGER_MATCH"}, l
    assert _rejects(env, reasons=["NO_SUCH"]) == ([], 0)


@pytest.mark.integration
def test_only_the_chosen_reason_and_missing_parents(env):
    env.everywhere("CREATE SCHEMA app; CREATE TABLE app.p (id int PRIMARY KEY); CREATE TABLE app.t (id int PRIMARY KEY, code text, n int REFERENCES app.p);")
    env.load({"t": {"a.csv.gz": "id,code,n\n1,a,7\nx,b,7\n"}})
    env.b("INSERT INTO app.p VALUES (7)")
    (r,), _ = _rejects(env, reasons=["FK_MISSING"])
    assert r.loaded == 1 and env.b(LEFT) == "2:BAD_VALUE"


@pytest.mark.integration
def test_an_old_rejected_row_never_overwrites_newer_data(env, monkeypatch):
    env.everywhere(T)
    monkeypatch.setenv("SWEEP_RUN_ID", "run1")
    env.load({"t": {"p1.csv.gz": "id,code,n\n1,old1,1\n2,old2,2\n", "p2.csv.gz": "id,code,n\n8,h,8\n"}})
    monkeypatch.setenv("SWEEP_RUN_ID", "run2")
    env.load({"t": {"q.csv.gz": "id,code,n\n1,new,9\n"}})
    env.b("ALTER TABLE app.t ALTER COLUMN code TYPE text")
    (r,), _ = _rejects(env)
    assert (r.loaded, r.left) == (1, 1) and env.b(LEFT) == "1:KEY_EXISTS"
    assert env.b(ROWS) == "1:new:9,2:old2:2,8:h:8"


@pytest.mark.integration
def test_part_files_of_one_run_are_one_delivery_so_an_update_is_applied(env, monkeypatch):
    env.everywhere(T)
    env.b("INSERT INTO app.t VALUES (1, 'a', 0)")
    monkeypatch.setenv("SWEEP_RUN_ID", "run1")
    env.load({"t": {"p1.csv.gz": "id,code,n\n1,today,1\n", "p2.csv.gz": "id,code,n\n2,later,2\n"}})
    env.b("ALTER TABLE app.t ALTER COLUMN code TYPE text")
    monkeypatch.setenv("SWEEP_RUN_ID", "retry")
    res, code = _rejects(env)
    assert [r.loaded for r in res] == [1, 1] and code == 0 and env.b(ROWS) == "1:today:1,2:later:2"


@pytest.mark.integration
def test_insert_only_table_never_updates_and_keeps_the_clash(env):
    _detail(env)
    _key(env)
    env.load({"brokeraccountdetail": {"a.csv.gz": "id,part,v\n1,1,first\n1,1,twin\n2,2,\n"}})
    env.everywhere(f"ALTER TABLE {BAD} ALTER COLUMN v DROP NOT NULL")
    (r,), _ = _rejects(env, tables=[BAD])
    assert (r.loaded, r.left) == (1, 1) and env.b(LEFT) == "2:DUPLICATE_KEY" and env.b(f"SELECT v FROM {BAD} WHERE id = 1") == "first"
    _promote_all(env)
    assert psql(env.dbs["diamond"], f"SELECT count(*) FROM {BAD}") == "2" and _ledger(env, "diamond") == {"brokeraccountdetail": "LEDGER_MATCH"}


@pytest.mark.integration
def test_keyless_table_gets_the_rows_added_unless_a_later_delivery_replaced_it(env, monkeypatch):
    env.everywhere("CREATE SCHEMA app; CREATE TABLE app.t (id int, code varchar(3));")
    env.tables({"table": "t", "promote_mode": "insert_only"})
    monkeypatch.setenv("SWEEP_RUN_ID", "d1")
    env.load({"t": {"a.csv.gz": "id,code\n1,a\n2,long\n"}}, keyless=("t",))
    env.everywhere("ALTER TABLE app.t ALTER COLUMN code TYPE text")
    monkeypatch.setenv("SWEEP_RUN_ID", "d1b")
    monkeypatch.setattr(order, "oracle_key_state", lambda *a: "keyless")
    (r,), _ = _rejects(env)
    assert r.loaded == 1 and env.b("SELECT count(*) FROM app.t") == "2"
    _promote_all(env)
    assert psql(env.dbs["diamond"], "SELECT count(*) FROM app.t") == "2"
    monkeypatch.setenv("SWEEP_RUN_ID", "d2")
    env.load({"t": {"b.csv.gz": "id,code\n3,c\nx,d\n"}}, keyless=("t",))
    monkeypatch.setenv("SWEEP_RUN_ID", "d3")
    env.load({"t": {"c.csv.gz": "id,code\n4,c\n"}}, keyless=("t",))
    (r,), code = _rejects(env)
    assert r.status == "SKIPPED" and code == 0 and env.b("SELECT id FROM app.t") == "4"
    monkeypatch.setattr(order, "oracle_key_state", lambda *a: "keyed")
    (r,), code = _rejects(env)
    assert r.status == "FAILED" and code == 1 and "apply the keys first" in r.message


@pytest.mark.integration
def test_sample_rows_of_a_failed_file_are_not_loaded(env):
    env.everywhere(T)
    env.load({"t": {"a.csv.gz": "id,code,n\n1,long,1\n2,b,2\n"}}, ok=False, max_rejects=1)
    env.b("ALTER TABLE app.t ALTER COLUMN code TYPE text")
    assert _rejects(env) == ([], 0) and env.b("SELECT count(*) FROM sweep_ctl.load_rejects") == "1"


# ---------------------------------------------------------------- load-rejects, VSAM
@pytest.mark.integration
def test_vsam_rules_schema_bytea_and_promote(env):
    env.everywhere("CREATE SCHEMA bcs; CREATE TABLE bcs.v (k varchar(4) PRIMARY KEY, name varchar(3), raw bytea NOT NULL, amt numeric(5,2) NOT NULL);")
    [env.manifest(l, [{"track": "vsam", "schema": "bcs", "table": "v"}]) for l in LAYERS]
    j = lambda **v: "'" + json.dumps(v) + "'::jsonb"
    vals = [(1, "BAD_VALUE", j(k="A1 ", name="long  ", raw="0aFF", amt="1.5", _skip1="z")), (2, "NOT_NULL", j(k="A2", name="b", raw="\\x0b", amt="2")),
            (3, "PK_BLANK", j(k="", name="b", raw="00", amt="1")), (4, "BAD_VALUE", j(k="A4", name="c", raw="0a", amt="x"))]
    env.b("INSERT INTO sweep_ctl.load_rejects (track, uri, target_schema, target_table, row_no, reason, row_data) VALUES " +
          ",".join(f"('vsam', 's3://b/f1', 'bcs', 'v', {n}, '{r}', {d})" for n, r, d in vals))
    env.b("INSERT INTO sweep_ctl.load_history (run_id, track, layer, uri, target_schema, target_table, status, rows_before) VALUES ('r', 'vsam', 'bronze', 's3://b/f1', 'bcs', 'v', 'SUCCESS', 0);"
          "INSERT INTO sweep_ctl.vsam_load_log (uri, target_schema, target_table, loaded_rows, status) VALUES ('s3://b/f1', 'bcs', 'v', 0, 'SUCCESS')")
    env.everywhere("ALTER TABLE bcs.v ALTER COLUMN name TYPE varchar(9)")
    (r,), _ = _rejects(env, "vsam", ["bcs.v"], dry_run=True)
    assert (r.status, r.loaded, r.left) == ("DRY_RUN", 2, 1) and env.b("SELECT count(*) FROM bcs.v") == "0"
    (r,), code = _rejects(env, "vsam", ["v"])
    assert (r.status, r.rows, r.loaded, r.left, code) == ("SUCCESS", 3, 2, 1, 0), r
    assert env.b("SELECT string_agg(concat_ws(':', k, name, encode(raw, 'hex'), amt), ',' ORDER BY k) FROM bcs.v") == "A1:long:0aff:1.50,A2:b:0b:2.00"
    assert env.b(LEFT) == "3:PK_BLANK,4:BAD_VALUE" and env.b("SELECT loaded_rows FROM sweep_ctl.vsam_load_log") == "2"
    _promote_all(env)
    assert psql(env.dbs["diamond"], "SELECT count(*) FROM bcs.v") == "2" and _ledger(env, "bronze") == {"v": "LEDGER_MATCH"}


@pytest.mark.integration
def test_vsam_end_to_end_with_the_command_line(repo):
    repo_dir, data, envv = repo
    q = lambda sql: c.run_psql(sql, tuples_only=True, unaligned=True)
    hdr = ["status_code", "b_korg", "amount", "account_number", "effective_date", "extra_note"]
    write_csv(data / "FDICSWP_FDIC_ACHFILE_FLAT_20240101.csv", hdr, [["A", "104" if i % 2 else "112", "1.5", 1000 + i, "2024-01-01", "n"] for i in range(1, 9)])
    write_csv(data / "FDICSWP_SWP_BCSXREF_FLAT_20240101.csv", ["ref_id", "ref_name", "ref_date"], [[i, f"x{i}", "2024-01-01"] for i in range(1, 6)])
    run_steps(repo_dir, envv, STEPS[:6])
    schemas = q("SELECT table_schema FROM information_schema.tables WHERE table_name = 'stg_achfile_v' AND table_schema NOT LIKE 'sweep%'").split()
    for s in schemas:
        q(f"ALTER TABLE {s}.stg_achfile_v ALTER COLUMN account_number TYPE varchar(3)")
    run_steps(repo_dir, envv, STEPS[6:7])
    assert q("SELECT string_agg(DISTINCT target_schema, ',') FROM sweep_ctl.load_rejects") == "bss01104,bss01112"
    for s in schemas:
        q(f"ALTER TABLE {s}.stg_achfile_v ALTER COLUMN account_number TYPE varchar(12)")
    run = lambda *a: subprocess.run([sys.executable, "sweep.py", *a], cwd=repo_dir, env=envv, capture_output=True, text=True, timeout=120)
    base = ["vsam", "load-rejects", "--layer", "bronze", "--tables", "stg_achfile_v"]
    r = run(*base, "--dry-run")
    assert r.returncode == 0 and "8 would load" in r.stdout + r.stderr, r.stdout + r.stderr
    assert q("SELECT count(*) FROM bss01104.stg_achfile_v") == "0"
    r = run(*base)
    assert r.returncode == 0, r.stdout + r.stderr
    assert q("SELECT (SELECT count(*) FROM bss01104.stg_achfile_v), (SELECT count(*) FROM bss01112.stg_achfile_v), (SELECT count(*) FROM sweep_ctl.load_rejects)") == "4|4|0"
    r = run("oracle", "load-rejects", "--layer", "silver", "--tables", "a.b")
    assert r.returncode != 0


# ---------------------------------------------------------------- reset-table
def _reset(tables="app.t", layers="bronze", **kw):
    return rs.reset_table_cmd(tables, layers, **{"confirm": tables, **kw})


CTL = ("SELECT (SELECT count(*) FROM sweep_ctl.oracle_load_log), (SELECT count(*) FROM sweep_ctl.load_rejects), (SELECT count(*) FROM sweep_ctl.load_history), "
       "(SELECT count(*) FROM sweep_ctl.promote_log), (SELECT count(*) FROM sweep_ctl.delta_registry WHERE status <> 'RESET')")


@pytest.mark.integration
def test_reset_bronze_and_reload_reaches_every_layer(env, capsys):
    env.everywhere(T + "CREATE TABLE app.other (id int PRIMARY KEY)")
    env.tables({"table": "t"}, {"table": "other"})
    env.load({"t": {"a.csv.gz": "id,code,n\n1,a,1\n2,b,2\nx,c,3\n"}, "other": {"o.csv.gz": "id\n1\n"}})
    env.load({"t": {"b.csv.gz": "id,code,n\n1,a2,1\n"}})
    _promote_all(env)
    env.load({"t": {"c.csv.gz": "id,code,n\n3,never,1\n4,p,1\n"}})             # a delta silver never sees
    assert _reset(dry_run=True) == 0 and env.b("SELECT count(*) FROM app.t") == "3"
    assert "load_rejects 2" in capsys.readouterr().out
    for bad in ({"confirm": "app.x"}, {"confirm": ""}):
        with pytest.raises(sl.LayerError):
            _reset(**bad)
    assert env.b("SELECT count(*) FROM app.t") == "3"
    assert _reset() == 0
    assert env.b("SELECT count(*) FROM app.t") == "0" and env.b("SELECT count(*) FROM app.other") == "1"
    assert env.b(CTL) == "1|0|1|0|1"                                            # only app.other is left
    assert env.b("SELECT seq FROM sweep_ctl.delta_registry WHERE status = 'RESET'") == "3"
    env.load({"t": {"d.csv.gz": "id,code,n\n1,z,1\n9,z,9\n"}})
    assert env.promote("bronze", "silver", dry_run=True)[1] == 0

    def promote():                    # row 2 is only in the later layers: promote copies the data and the check at its end reports the gap
        for a, b in zip(LAYERS, LAYERS[1:]):
            res, code = env.promote(a, b)
            assert {r["table"]: r["status"] for r in res}["app.t"] == "SUCCESS" and code == (1 if a == "bronze" else 0), b
    promote()
    env.load({"t": {"e.csv.gz": "id,code,n\n9,y,9\n8,x,8\n"}})
    promote()
    for l in LAYERS:
        assert psql(env.dbs[l], ROWS) == ("1:z:1,8:x:8,9:y:9" if l == "bronze" else "1:z:1,2:b:2,8:x:8,9:y:9"), l     # promote never deletes
        assert _ledger(env, l)["t"] == "LEDGER_MATCH", l
        assert psql(env.dbs[l], "SELECT string_agg(seq || status, ',' ORDER BY seq) FROM sweep_ctl.delta_registry WHERE target_table = 't' AND seq >= 3") == "3RESET,4SUCCESS,5SUCCESS", l


@pytest.mark.integration
def test_reset_of_every_layer_and_of_a_later_layer_only(env):
    _detail(env)
    _key(env)
    env.load({"brokeraccountdetail": {"a.csv.gz": _csv(range(10))}})
    _promote_all(env)
    with pytest.raises(sl.LayerError, match="allow-diamond"):
        _reset(BAD, ",".join(LAYERS))
    assert _reset(BAD, ",".join(LAYERS), allow_final=True) == 0
    assert {psql(env.dbs[l], f"SELECT count(*) FROM {BAD}") for l in LAYERS} == {"0"}
    env.load({"brokeraccountdetail": {"b.csv.gz": _csv(range(5, 17))}})
    _promote_all(env)
    for l in LAYERS:
        assert psql(env.dbs[l], f"SELECT count(*), sum(id) FROM {BAD}") == "12|126" and _ledger(env, l) == {"brokeraccountdetail": "LEDGER_MATCH"}
        assert psql(env.dbs[l], "SELECT count(*) FROM sweep_ctl.load_rejects") == "0"
    env.everywhere("CREATE TABLE app.t (id int PRIMARY KEY, code text, n int)")
    env.tables({"table": "t"})
    env.load({"t": {"x.csv.gz": "id,code,n\n1,a,1\n"}})
    _promote_all(env)
    assert _reset(layers="silver") == 0                                         # bronze is untouched: promote fills silver again
    assert env.promote("bronze", "silver")[1] == 0 and psql(env.dbs["silver"], ROWS) == "1:a:1"


@pytest.mark.integration
def test_reset_refusals_change_nothing(env, monkeypatch, tmp_path):
    env.everywhere("CREATE SCHEMA app; CREATE TABLE app.t (id int PRIMARY KEY); CREATE TABLE app.kid (id int PRIMARY KEY, t int REFERENCES app.t);"
                   "CREATE TABLE app.model (id int PRIMARY KEY); INSERT INTO app.t VALUES (1); INSERT INTO app.kid VALUES (1, 1);")
    env.tables({"table": "t"}, {"table": "kid"}, {"track": "model_output", "table": "model"})
    monkeypatch.setattr(rs, "ORACLE_OUTPUTS_DIR", tmp_path / "none")
    for args, kw, msg in [(("app.t",), {}, "app.kid references app.t"), (("app.model",), {}, "data model"), (("app.nope",), {}, "not in the manifest"),
                          (("app.t,app.kid",), {"reload": True}, "inventory"), (("app.t", "silver"), {"reload": True}, "bronze must be")]:
        with pytest.raises(sl.LayerError, match=msg):
            _reset(*args, **kw)
    assert env.b("SELECT count(*) FROM app.kid") == "1"
    assert _reset("app.t,app.kid") == 0 and env.b("SELECT (SELECT count(*) FROM app.t) + (SELECT count(*) FROM app.kid)") == "0"


@pytest.mark.integration
def test_reload_starts_the_loader_of_the_track(env, monkeypatch):
    env.everywhere(T)
    env.tables({"table": "t"})
    env.load({"t": {"a.csv.gz": "id,code,n\n1,a,1\n"}})
    monkeypatch.setattr(rs, "ORACLE_OUTPUTS_DIR", env.tmp / "outputs")
    seen = []
    assert _reset(reload=True, run=lambda cmd, **k: seen.append(cmd) or subprocess.CompletedProcess(cmd, 0)) == 0
    assert seen[0][2:] == ["oracle", "load-data", "--layer", "bronze", "--tables", "app.t"] and env.b("SELECT count(*) FROM app.t") == "0"
    assert _reset(reload=True, run=lambda cmd, **k: subprocess.CompletedProcess(cmd, 3)) == 3


# ---------------------------------------------------------------- 8.45: Table Explorer and the Reset window of the web UI
@pytest.fixture
def web(env, monkeypatch):
    import sweep_ui as ui
    monkeypatch.setitem(ui.STATE, "demo", False)
    monkeypatch.setattr(ui, "TAB_CACHE", {})
    monkeypatch.setattr(ui, "jobs", lambda: [])
    return ui


@pytest.mark.integration
def test_table_explorer_shows_every_table_and_its_way_through_the_layers(env, web):
    env.everywhere(T + "CREATE TABLE app.new (id int); CREATE TABLE app.model (id int);")
    env.tables({"table": "t"}, {"table": "new"}, {"table": "planned", "enabled": "true"}, {"track": "model_output", "table": "model"})
    env.load({"t": {"a.csv.gz": 'id,code,n\n1,abc,1\n2,"lo,ng",\n3,ok,3\n'}})
    _promote_all(env)
    env.load({"t": {"b.csv.gz": "id,code,n\n4,d,4\n5,toolong,5\n"}})
    env.b("INSERT INTO sweep_ctl.load_rejects (track, uri, target_schema, target_table, row_no, reason, detail, row_data) SELECT track, uri, target_schema, target_table, row_no, 'CHECK', 'x', row_data "
          "FROM sweep_ctl.load_rejects WHERE uri LIKE '%a.csv.gz'")                  # row 2 of file a broke two rules
    d = web.tables(refresh=True)
    by = {x["table"]: x for x in d["tables"]}
    assert d["errors"] == {} and set(by) == {"t", "new", "planned", "model"}
    assert (by["t"]["status"], by["t"]["track"], by["t"]["rejects"], by["t"]["lag"], by["t"]["has"]) == ("SUCCESS", "oracle", True, True, LAYERS)
    assert by["new"]["status"] == by["planned"]["status"] == "" and by["planned"]["has"] == [] and not by["new"]["lag"]
    assert by["model"]["status"] == "MODEL" and by["model"]["has"] == LAYERS
    p = web.table_page({"schema": "app", "table": "t"})
    assert [(x["name"], x["there"], x["seq"], x["behind"]) for x in p["layers"]] == [("bronze", True, 2, None), ("silver", True, 1, 1), ("gold", True, 1, 1), ("diamond", True, 1, 1)]
    assert [x["rows"] for x in p["layers"]] == [3, 2, 2, 2]                       # not analyzed yet: small tables are counted
    assert p["pk"] == ["id"] and [(c["name"], c["type"], c["nullable"]) for c in p["columns"]] == [("id", "integer", False), ("code", "character varying(3)", True), ("n", "integer", False)]
    assert [h["rows_inserted"] for h in p["history"]] == [1, 2] and p["history"][0]["total"] == 2
    assert p["rejects"]["total"] == 2 and {(x["reason"], x["rows"], x["again"]) for x in p["rejects"]["reasons"]} == {("BAD_VALUE", 2, True), ("CHECK", 1, True)}
    assert "row_data" not in str(p) and web.rejects_of({"schema": "app", "table": "t"}) == p["rejects"]
    b = web.deltas_board({})
    x = {x["table"]: x for x in b["tables"]}["t"]
    assert (b["kpi"]["deltas"], b["kpi"]["behind"], x["last"], x["missing"], [y["seq"] for y in x["bars"]]) == (2, 1, 2, 0, [1, 2])
    assert {n: (v["seq"], v["behind"]) for n, v in x["layers"].items()} == {"bronze": (2, 0), "silver": (1, 1), "gold": (1, 1), "diamond": (1, 1)}      # the same as the Table Explorer
    o = web.deltas_overview({})
    assert {n["name"]: (n["ok"], n["behind"]) for n in o["layers"]} == {"bronze": (1, 0), "silver": (0, 1), "gold": (0, 1), "diamond": (0, 1)} and (o["deltas"], o["tables"], sum(n["n"] for n in o["days"])) == (2, 1, 2)
    env.b("UPDATE sweep_ctl.delta_registry SET applied_at = date_trunc('day', applied_at) - interval '3 days' + interval '20 hours' WHERE seq = 1")      # 20:00 UTC is the next day in IST
    off, web._DB_OFF["v"] = web._DB_OFF.get("v"), 0
    first = next(n for n in web.deltas_overview({})["days"] if n["n"])["day"]
    assert first == env.b("SELECT (applied_at::date + 1)::text FROM sweep_ctl.delta_registry WHERE seq = 1") and [r["seq"] for r in web.data_page({"ds": "deltas", "from": first, "to": first})["rows"]] == ["1"]
    web._DB_OFF.pop("v") if off is None else web._DB_OFF.update(v=off)
    day = web.deltas_days({})["days"]
    assert sum(y["n"] for y in day) == 2 and sum(y["rows"] for y in day) == 3 and web.deltas_days({"q": "nothing"})["days"] == []
    one = web.delta_one({"schema": "app", "table": "t", "seq": "2"})
    assert one["rows_total"] == 1 and "b.csv.gz" in one["source_uris"] and [y["seq"] for y in one["layers"]] == [2, 1, 1, 1]
    assert "not in the registry" in web.delta_one({"schema": "app", "table": "t", "seq": "9"})["error"]
    (j,) = web.rejects_board({})["tables"]
    assert (j["table"], j["rows"], j["again"], [(y["reason"], y["rows"]) for y in j["reasons"]]) == ("t", 2, 2, [("BAD_VALUE", 2), ("CHECK", 1)])
    assert web.rejects_board({"from": "2099-01-01"}) == {"tables": []} and web.rejects_board({"layer": "silver"}) == {"tables": []}
    ask = {"schema": "app", "table": "t", "reason": "BAD_VALUE"}
    r = web.reject_rows(ask, "me")
    assert [c["name"] for c in r["cols"]] == ["id", "code", "n"] and r["total"] == 2 and sorted(y["v"][1] for y in r["rows"]) == ["lo,ng", "toolong"] and all(y["bad"] == [1] for y in r["rows"])
    assert [y["v"][0] for y in web.reject_rows({**ask, "q": "TOOL"}, "me")["rows"]] == ["5"] and web.reject_rows({**ask, "q": "' OR 1=1 --"}, "me")["total"] == 0
    assert web.reject_rows({**ask, "uri": r["rows"][0]["uri"], "row": r["rows"][0]["row_no"]}, "me")["total"] == 1
    s = web.table_page({"schema": "app", "table": "t", "layer": "silver"})
    assert s["history"][0]["uri"].startswith("promote://bronze/app.t#") and s["rejects"]["total"] == 0
    assert web.table_page({"schema": "app;x", "table": "t"}) == {"error": "bad table name"} and web.table_page({"schema": "app", "table": "t", "layer": "x"}) == {"error": "bad layer"}
    web.TAB_CACHE.clear()
    assert web.tables()["errors"] == {}
    psql(env.dbs["gold"], "DROP SCHEMA sweep_ctl CASCADE")
    assert web.tables(refresh=True)["errors"] == {}                             # read a moment ago: the same answer
    web.TAB_CACHE.clear()
    assert web.tables()["errors"]["gold"] == web.NOT_SET_UP


@pytest.mark.integration
def test_reset_window_shows_what_goes_and_resets_linked_tables_together(env, web, monkeypatch, tmp_path):
    env.everywhere("CREATE SCHEMA app; CREATE TABLE app.t (id int PRIMARY KEY, n int NOT NULL); CREATE TABLE app.kid (id int PRIMARY KEY, t int REFERENCES app.t);"
                   "CREATE TABLE app.kid2 (id int PRIMARY KEY, k int REFERENCES app.kid); CREATE TABLE app.other (id int PRIMARY KEY); CREATE TABLE app.model (id int);")
    env.tables({"table": "t"}, {"table": "kid"}, {"table": "kid2"}, {"table": "other"}, {"track": "model_output", "table": "model"})
    env.load({"t": {"a.csv.gz": "id,n\n1,1\n2,2\n3,\n"}})
    env.b("INSERT INTO app.kid VALUES (1, 1); INSERT INTO app.kid2 VALUES (1, 1); INSERT INTO app.other VALUES (1)")
    _promote_all(env)
    d = web.reset_check({"table": "app.t"})
    b = d["layers"][0]
    assert b["there"] and b["filled"] and b["rows"] == 2 and b["removed"] == {"oracle_load_log": 1, "load_rejects": 1, "load_history": 1, "delta_registry": 1}
    assert d["linked"] == ["app.kid", "app.kid2"] and d["problem"] == "" and d["layers"][3]["lock"] and not d["layers"][1]["lock"]
    assert "data model" in web.reset_check({"table": "app.model"})["problem"] and web.reset_check({"table": "t"}) == {"error": "bad table name"}
    started = []
    monkeypatch.setattr(web, "audit", lambda *a, **k: None)
    monkeypatch.setattr("engine.monitor.sweep_jobs.start_background_job", lambda job, argv, track=None: started.append((job, argv)))
    act = lambda confirm=None, **p: web.api_post("/api/action", {"kind": "reset", "confirm": confirm, "params": {"table": "app.t", "layers": ["bronze"], **p}}, "x")  # noqa: E731
    for confirm in (None, "t", "app.kid"):
        with pytest.raises(web.HttpError) as e:
            act(confirm, linked=["app.kid", "app.kid2"])
        assert e.value.status == 412
    with pytest.raises(web.HttpError, match="app.other is not linked"):
        act("app.t", linked=["app.kid", "app.kid2", "app.other"])
    assert started == []
    act("app.t", linked=["app.kid", "app.kid2"])
    job, argv = started[0]
    assert job.startswith("LAYERS_ResetTable_Bronze_") and argv[-6:] == ["--tables", "app.t,app.kid,app.kid2", "--layers", "bronze", "--confirm", "app.t,app.kid,app.kid2"]
    assert _reset("app.t,app.kid,app.kid2") == 0                                # what the job runs
    assert env.b("SELECT (SELECT count(*) FROM app.t) + (SELECT count(*) FROM app.kid) + (SELECT count(*) FROM app.kid2) || '|' || (SELECT count(*) FROM app.other)") == "0|1"
    d = web.reset_check({"table": "app.t"})
    assert not d["layers"][0]["filled"] and d["layers"][0]["removed"] == {"delta_registry": 1} and d["layers"][1]["filled"]      # only the RESET marker is left


def test_file_map_gives_the_size_of_the_last_inventory(tmp_path, monkeypatch):
    monkeypatch.setattr(rs, "ORACLE_OUTPUTS_DIR", tmp_path)
    (tmp_path / "oracle_02_s3_file_map.csv").write_text("target_schema,target_table,uri,s3_size,size_bytes,size_mb\nApp,t,s3://b/1,100,,\nApp,t,s3://b/2,,7,\nApp,t,s3://b/1,100,,\nApp,x,s3://b/3,5,,\nApp,t,s3://b/4,,,2\nApp,t,s3://b/5,bad,,\n")
    assert rs.files_in_map("oracle", "app", "t") == {"s3://b/1": 100, "s3://b/2": 7, "s3://b/4": 2 * 1024 ** 2, "s3://b/5": 0}
