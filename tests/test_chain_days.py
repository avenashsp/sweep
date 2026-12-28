"""8.54: day 1 (an empty layer gets a copy of the layer before it), day 2 (deltas, FE files in the right order, new tables and new columns), needs PostgreSQL."""
import csv
import json
import re

import pytest

import engine.core.sweep_common as c
import engine.evolution.sweep_fe_ddl as fd
import engine.pipeline.sweep_copy as sc
import engine.pipeline.sweep_layer_cmds as sweep_layer_cmds
import engine.pipeline.sweep_layers as sl
import engine.pipeline.sweep_newtables as nt
import engine.pipeline.sweep_promote as sp
from chain_support import CUSTOMER, LAYERS, chain_env, psql, rows  # noqa: F401

pytestmark = pytest.mark.integration

LATER = LAYERS[1:]
MORE = ("CREATE TABLE app.orders (id int PRIMARY KEY, customer_id int REFERENCES app.customer, note text); INSERT INTO app.orders VALUES (1, 1, 'x'), (2, 2, 'y');"
        "CREATE TABLE app.raw_v (id int, v text); INSERT INTO app.raw_v VALUES (1, 'only bronze'); CREATE VIEW app.raw_view AS SELECT id FROM app.raw_v;"
        "CREATE TABLE app.read_v (id int, v text); INSERT INTO app.read_v VALUES (7, 'a model reads it');"
        "CREATE TABLE app.part (id int, d int, PRIMARY KEY (id, d)) PARTITION BY RANGE (d); CREATE TABLE app.part1 PARTITION OF app.part FOR VALUES FROM (0) TO (10);"
        "INSERT INTO app.part VALUES (1, 5);")


@pytest.fixture()
def days(chain_env, tmp_path, monkeypatch):  # noqa: F811
    """Bronze is loaded; silver, gold and diamond only have their control tables."""
    d = tmp_path / "fe_ddl"
    d.mkdir()
    monkeypatch.setattr(fd, "FE_DIR", d)
    monkeypatch.setenv("SWEEP_MODELS_DIR", str(tmp_path / "no_models"))
    meta = tmp_path / "tables.csv"
    with open(meta, "w", newline="") as fh:
        w = csv.writer(fh)
        w.writerow(["owner", "table_name", "column_name"])
        w.writerows([["APP", "CUSTOMER", x] for x in ("ID", "NAME", "QTY", "MODIFIEDDATE")])
    monkeypatch.setattr(c, "META_TABLES_CSV", meta)
    monkeypatch.setattr(sweep_layer_cmds, "META_TABLES_CSV", meta)
    env = chain_env
    psql(env.dbs["bronze"], CUSTOMER + MORE)
    ora = [{"schema": "app", "table": t} for t in ("customer", "orders")] + [{"schema": "app", "table": "part", "kind": "partitioned"}, {"schema": "app", "table": "part1", "kind": "partition", "parent": "app.part"}]
    vsam = lambda t: {"track": "vsam", "schema": "app", "table": t, "promote_mode": "replace"}  # noqa: E731
    env.manifest("bronze", ora + [vsam("raw_v"), vsam("read_v")])
    env.manifest("silver", ora + [vsam("read_v")])
    env.manifest("gold", ora)
    env.manifest("diamond", ora)
    env.fe = lambda name, text: (d / name).write_text(text)
    env.chain = lambda **kw: sp.run_chain(**{"skip_models": True, "transport": "program", "workers": 2, **kw})
    env.last = lambda: json.loads((tmp_path / "reports" / sp.CHAIN_FILE).read_text())
    env.stages = lambda: {r["stage"]: (r["state"], r["text"]) for r in env.last()["rows"]}
    return env


def _tables(env, layer):
    return psql(env.dbs[layer], "SELECT string_agg(relname, ',' ORDER BY relname) FROM pg_class r JOIN pg_namespace n ON n.oid = r.relnamespace WHERE n.nspname = 'app' AND relkind IN ('r', 'p', 'v')")


def _cols(env, layer, table="customer"):
    return psql(env.dbs[layer], f"SELECT string_agg(column_name, ',' ORDER BY ordinal_position) FROM information_schema.columns WHERE table_schema = 'app' AND table_name = '{table}' "
                                "AND column_name NOT IN ('createdby', 'createddate', 'modifiedby', 'createddate_m', 'createdby_m', 'modifieddate')")


def test_day_1_copies_every_layer_and_day_2_applies_each_delta_once(days):
    env = days
    env.fe("FE1_struct.sql", "ALTER TABLE app.customer ADD COLUMN region text;\nCREATE TABLE app.fe_only (id int PRIMARY KEY);\nINSERT INTO app.fe_only VALUES (1);\n")
    env.fe("FE2_data.sql", "UPDATE app.customer SET region = 'r' || id;\n")
    assert {l: sc.layer_fill(sl.get_layer(l)) for l in LAYERS} == {"bronze": "filled", "silver": "empty", "gold": "empty", "diamond": "empty"}
    assert env.chain() == 0
    assert _tables(env, "silver") == "customer,fe_only,orders,part,part1,read_v"                 # raw_v is only in the list of bronze, with the view that reads it
    assert _tables(env, "gold") == _tables(env, "diamond") == "customer,fe_only,orders,part,part1"      # VSAM ends in silver, the table of the FE file goes along
    st = env.stages()
    assert re.match(r"the whole layer was copied: \d+ tables, \d+ rows", st["Bronze to silver"][1]) and st["FE files in silver"] == ("ok", "2 file(s), 4 statement(s) ok or skipped")
    assert "FE files in gold" not in st and env.last()["status"] == "DONE" and [r["state"] for r in env.last()["rows"]] == ["ok"] * 4
    for l in LATER:
        assert rows(env, l, cols="id, name, region") == "1:a:r1,2:b:r2,3:c:r3" and psql(env.dbs[l], "SELECT count(*) FROM pg_constraint WHERE contype = 'f' AND conrelid = 'app.orders'::regclass") == "1", l
        assert psql(env.dbs[l], "SELECT layer || ':' || copied_from FROM sweep_ctl.layer_identity") == f"{l}:{LAYERS[LAYERS.index(l) - 1]}" and psql(env.dbs[l], "SELECT to_regnamespace('sweep_copy') IS NULL") == "t"
    assert env.chain() == 0 and env.stages()["Bronze to silver"] == ("ok", "0 table(s) applied")      # nothing new: nothing is copied or run again
    # day 2: a delta, and an FE file that changes rows
    env.bronze_load("id,name,qty\n2,b2,20\n4,d,40\n")
    env.fe("FE3_more.sql", "UPDATE app.customer SET region = 'new' WHERE region IS NULL;\n")
    assert env.chain() == 0
    for l in LATER:
        assert rows(env, l, cols="id, name, region") == "1:a:r1,2:b2:r2,3:c:r3,4:d:new", l
        assert psql(env.dbs[l], "SELECT string_agg(seq || status, ',' ORDER BY seq) FROM sweep_ctl.delta_registry WHERE target_table = 'customer'") == "1SUCCESS", l


def test_a_copy_that_was_stopped_goes_on(days, monkeypatch, grab):
    env = days
    said = grab(sc.logger)
    real, n = sc._copy_piece, []

    def dies(snapshot, a, b, piece, *more):
        n.append(piece[1])
        if piece[1] == "orders":
            raise RuntimeError("connection lost")
        return real(snapshot, a, b, piece, *more)
    monkeypatch.setattr(sc, "_copy_piece", dies)
    assert env.chain(workers=1) == 1 and env.stages()["Bronze to silver"] == ("err", "silver is not copied completely, see the log above") and "Silver to gold" not in env.stages()
    assert sc.layer_fill(sl.get_layer("silver")) == "unfinished" and "did not finish" in sl.identity_problem(sl.get_layer("silver"), dbname=env.dbs["silver"])
    with pytest.raises((sl.LayerError, SystemExit)):
        env.promote("bronze", "silver")                                       # the layer guard
    done = set(psql(env.dbs["silver"], "SELECT t FROM sweep_copy.done WHERE s = 'app'").split("\n"))
    assert "customer" in done and "orders" not in done
    psql(env.dbs["bronze"], "INSERT INTO app.customer VALUES (9, 'later', 90)")      # changed in between: this table is copied again
    n.clear()
    monkeypatch.setattr(sc, "_copy_piece", lambda *a: (n.append(a[3][1]) if a[2] == env.dbs["silver"] else None) or real(*a))
    psql(env.dbs["bronze"], "SELECT pg_stat_force_next_flush()")
    assert env.chain() == 0
    assert "customer" in n and "orders" in n and not (done - {"customer"}) & set(n) and any("an earlier copy did not finish" in x for x in said)
    assert rows(env, "diamond", cols="id, name") == "1:a,2:b,3:c,9:later" and _tables(env, "silver") == "customer,orders,part,part1,read_v"
    # stopped while the keys are created
    psql(env.dbs["gold"], "SELECT 1")
    for l in ("gold",):
        sc.empty_database(env.dbs[l])
    restore, calls = sc._restore, []

    def half(tool, db, archive, section, workers, no_owner):
        calls.append(section)
        if section == "post-data" and calls.count("post-data") == 1:
            c.run_psql("ALTER TABLE app.customer ADD CONSTRAINT customer_pkey PRIMARY KEY (id)", dbname=db)
            return ["server closed the connection"], []
        return restore(tool, db, archive, section, workers, no_owner)
    monkeypatch.setattr(sc, "_restore", half)
    assert sc.copy_layer("silver", "gold", 1) == 1 and sc.copy_layer("silver", "gold", 1) == 0 and calls == ["pre-data", "post-data", "post-data"]
    assert psql(env.dbs["gold"], "SELECT count(*) FROM pg_constraint WHERE conrelid = 'app.customer'::regclass AND contype = 'p'") == "1"


def test_layers_with_data_are_protected(days, capsys):
    env = days
    assert env.chain() == 0
    psql(env.dbs["diamond"], "UPDATE app.customer SET name = 'by the application' WHERE id = 1")
    capsys.readouterr()
    assert sc.copy_layer("gold", "diamond", replace=True) == 1 and "never overwritten" in capsys.readouterr().out
    assert sc.copy_layer("silver", "gold") == 1 and "needs --replace" in capsys.readouterr().out
    assert sc.copy_layer("silver", "gold", dry_run=True, replace=True) == 0 and sc.copy_layer("silver", "gold", replace=True) == 0
    assert rows(env, "diamond", cols="id, name").startswith("1:by the application")
    psql(env.dbs["gold"], "UPDATE sweep_ctl.layer_identity SET layer = 'diamond'")
    assert env.chain() == 1 and "Gold to diamond" not in env.stages() and env.stages()["Silver to gold"][0] == "err"      # the database guard


def test_fe_files_that_change_rows_run_after_the_delta_in_the_later_layers(days):
    env = days
    assert env.chain() == 0
    env.bronze_load("id,name,qty\n4,d,40\n")
    env.fe("FE1_struct.sql", "ALTER TABLE app.customer ADD COLUMN a int;\n")
    env.fe("FE2_rows.sql", "ALTER TABLE app.customer ADD COLUMN b int;\nUPDATE app.customer SET b = id;\n")
    env.fe("FE3_struct.sql", "ALTER TABLE app.customer DROP COLUMN qty;\n")
    assert env.chain() == 0
    for l in LATER:
        assert _cols(env, l) == "id,name,a,b" and rows(env, l, cols="id, name, b") == "1:a:1,2:b:2,3:c:3,4:d:4", l
    assert [r["stage"] for r in env.last()["rows"]] == ["FE files in silver", "Bronze to silver", "FE files in gold", "FE files in gold", "Silver to gold", "FE files in diamond", "FE files in diamond", "Gold to diamond"]


def test_a_table_that_an_fe_file_creates_gets_its_rows_in_the_same_run(days):
    env = days
    assert env.chain() == 0
    out = {"track": "model_output", "schema": "app", "table": "result"}
    for l in LATER:
        rows_ = sl.manifest_rows(sl.get_layer(l), kinds=sl.KINDS)
        sl.write_manifest(sl.get_layer(l), rows_ + [{**rows_[0], **out, "kind": "table", "parent": ""}], force=True)
    env.fe("FE1_rows.sql", "UPDATE app.customer SET name = name;\n")
    env.fe("FE2_table.sql", "CREATE TABLE app.result (id int PRIMARY KEY, v text);\n")          # after a file that changes rows: created after the promote of gold
    assert env.chain(until="silver") == 0
    psql(env.dbs["silver"], "INSERT INTO app.result VALUES (1, 'x')")
    assert env.chain() == 0 and psql(env.dbs["diamond"], "SELECT v FROM app.result") == "x"


def test_a_new_table_and_a_new_column_reach_every_layer(days):
    env = days
    assert env.chain() == 0
    b = env.dbs["bronze"]
    psql(b, "ALTER TABLE app.customer ADD COLUMN score numeric(5,1); CREATE SCHEMA neu; CREATE TABLE neu.fees (id int PRIMARY KEY, customer_id int REFERENCES app.customer, fee numeric(9,2));"
            "CREATE INDEX ix_fees ON neu.fees (customer_id); CREATE TABLE neu.off (id int PRIMARY KEY); CREATE TABLE neu.gone (id int PRIMARY KEY)")
    for l in LAYERS:
        lay = sl.get_layer(l)
        row = {"track": "oracle", "promote_mode": "upsert", "conflict_policy": "source_wins", "enabled": True, "kind": "table", "parent": "", "schema": "neu"}
        sl.write_manifest(lay, sl.manifest_rows(lay, kinds=sl.KINDS) + [{**row, "table": "fees"}, {**row, "table": "off", "enabled": False}], force=True)
    assert nt.waiting() == ["neu.fees"]
    with sl.use_layer("bronze"):
        env.bronze_load("id,name,qty,score\n1,a,10,1.5\n5,e,50,2.5\n")
        env.bronze_load("id,customer_id,fee\n1,1,9.99\n2,5,1.00\n", table="fees", schema="neu")
    env.fe("FE1_rename.sql", "ALTER TABLE neu.fees RENAME COLUMN fee TO fee_amount;\nALTER TABLE app.customer RENAME COLUMN score TO points;\n")
    assert env.chain() == 0
    for l in LATER:
        assert psql(env.dbs[l], "SELECT string_agg(id || ':' || fee_amount, ',' ORDER BY id) FROM neu.fees") == "1:9.99,2:1.00", l
        assert rows(env, l, cols="id, points") == "1:1.5,2,3,5:2.5", l
        assert psql(env.dbs[l], "SELECT count(*) FROM pg_indexes WHERE schemaname = 'neu'") == "2" and psql(env.dbs[l], "SELECT to_regclass('neu.off') IS NULL AND to_regclass('neu.gone') IS NULL") == "t"
    assert env.stages()["New in silver"] == ("ok", "1 table(s) created: neu.fees, 1 column(s) added: app.customer.score") and nt.waiting() == []
    # a table that an FE file dropped is not created again, and a renamed column is not added again
    env.fe("FE2_drop.sql", "DROP TABLE neu.fees;\n")
    assert env.chain() == 0 and nt.waiting() == [] and env.chain() == 0 and "New in silver" not in env.stages()
    assert psql(env.dbs["diamond"], "SELECT to_regclass('neu.fees') IS NULL") == "t" and "score" not in _cols(env, "gold")


def test_dry_run_and_filters(days, grab):
    env = days
    said = grab(sp.logger)
    env.bronze_load("id,name,qty\n4,d,40\n")
    assert env.chain(dry_run=True) == 0 and any("silver is empty: the whole layer would be copied" in x for x in said) and _tables(env, "silver") == ""
    assert not (env.tmp / "reports" / sp.CHAIN_FILE).exists()
    assert env.chain(tables=["app.customer"], until="silver") == 0 and _tables(env, "silver") == "customer,orders,part,part1,read_v"      # no copy: the listed tables are created, the chosen one is filled
    assert psql(env.dbs["silver"], "SELECT count(*) FROM app.customer") == "4" and psql(env.dbs["silver"], "SELECT count(*) FROM app.orders") == "0"      # never filled: the whole table, not only the delta


def test_an_insert_only_table_without_partitions_is_copied_completely(days):
    env = days
    assert env.chain(until="silver") == 0
    psql(env.dbs["bronze"], "CREATE TABLE app.brokeraccountdetail (id int PRIMARY KEY, v text); INSERT INTO app.brokeraccountdetail SELECT i, 'v' || i FROM generate_series(1, 500) i;"
                            "INSERT INTO sweep_ctl.delta_registry (run_id, seq, target_schema, target_table, origin_layer, full_copy, status) VALUES ('r', 1, 'app', 'brokeraccountdetail', 'bronze', true, 'SUCCESS')")
    for l in LAYERS:
        lay = sl.get_layer(l)
        sl.write_manifest(lay, sl.manifest_rows(lay, kinds=sl.KINDS) + [{"track": "oracle", "schema": "app", "table": "brokeraccountdetail", "promote_mode": "insert_only", "conflict_policy": "source_wins",
                                                                         "enabled": True, "kind": "table", "parent": ""}], force=True)
    assert env.chain(until="silver") == 0 and psql(env.dbs["silver"], "SELECT count(*), max(v) FROM app.brokeraccountdetail") == "500|v99"


def test_what_the_web_ui_shows_on_day_1_and_day_2(days, monkeypatch):
    import sweep_ui as ui
    env = days
    monkeypatch.setitem(ui.STATE, "demo", False)
    monkeypatch.setattr(ui, "_commands_running", lambda: {})
    fresh = lambda: ui.NEW_CACHE.clear() or ui.TAB_CACHE.clear() or ui.promote_flow()  # noqa: E731
    state = lambda d: {x["name"]: (x.get("empty"), x.get("unfinished")) for x in d["layers"][1:]}  # noqa: E731
    env.fe("FE1_struct.sql", "ALTER TABLE app.customer ADD COLUMN region text;\n")
    d = fresh()
    assert state(d) == {l: (True, False) for l in LATER} and d["last"] is None and d["new_tables"] == [] and d["fe"] == {"total": 1, "waiting": 1}
    assert d["note"].startswith("Silver, gold and diamond are empty") and "empty" not in d["layers"][0]
    psql(env.dbs["silver"], "CREATE SCHEMA sweep_copy; CREATE TABLE sweep_copy.state (x int)")
    assert state(fresh())["silver"] == (False, True)
    psql(env.dbs["silver"], "DROP SCHEMA sweep_copy CASCADE")
    assert env.chain() == 0
    d = fresh()
    assert state(d) == {l: (False, False) for l in LATER} and all(x["copied_at"][:3] == "202" for x in d["layers"][1:]) and d["note"].startswith("All layers have data") and d["fe"]["waiting"] == 0
    assert d["last"]["title"] == "finished without problems" and not d["last"]["running"] and [x[1] for x in d["last"]["rows"]] == ["Bronze to silver", "FE files in silver", "Silver to gold", "Gold to diamond"]
    assert set(d["waiting"].values()) == {0}
    psql(env.dbs["bronze"], "CREATE TABLE app.neu (id int PRIMARY KEY)")
    for l in LAYERS:
        lay = sl.get_layer(l)
        sl.write_manifest(lay, sl.manifest_rows(lay, kinds=sl.KINDS) + [{"track": "oracle", "schema": "app", "table": "neu", "promote_mode": "upsert", "conflict_policy": "source_wins", "enabled": True,
                                                                         "kind": "table", "parent": ""}], force=True)
    assert fresh()["new_tables"] == ["app.neu"] and [x["table"] for x in ui.tables()["tables"] if x["fresh"]] == ["neu"]
    # a run that goes on, and one that was killed
    path = env.tmp / "reports" / sp.CHAIN_FILE
    rec = {**env.last(), "status": "RUNNING", "finished": ""}
    path.write_text(json.dumps({**rec, "pid": __import__("os").getpid()}))
    assert ui.chain_last()["title"] == "running" and ui.chain_last()["cls"] == "run"
    path.write_text(json.dumps({**rec, "pid": 2 ** 30}))
    assert ui.chain_last()["title"] == "stopped before its end"
    path.write_text("{")
    assert ui.chain_last() is None


def test_the_progress_of_a_copy_for_the_live_monitor(days, monkeypatch):
    import sweep_ui as ui
    env, seen, real = days, [], sc._copy_piece
    monkeypatch.setattr(sc, "_copy_piece", lambda *a: seen.append(ui.copy_now()) or real(*a))
    assert ui.copy_now() is None and env.chain(until="silver", workers=1) == 0 and ui.copy_now() is None
    assert seen[-1]["from"] == "bronze" and seen[-1]["to"] == "silver" and seen[-1]["step"] == 3 and seen[-1]["tables_total"] >= 5 and 0 <= seen[-1]["pct"] <= 100


def test_a_new_dump_is_seen_before_the_chain_reads_it(days, monkeypatch):
    env = days
    for d in ("inputs", "outputs"):
        (env.tmp / "ora" / d).mkdir(parents=True)
    monkeypatch.setattr(c, "ORACLE_INPUTS_DIR", env.tmp / "ora" / "inputs")
    monkeypatch.setattr(c, "ORACLE_OUTPUTS_DIR", env.tmp / "ora" / "outputs")
    old = env.tmp / "ora" / "inputs" / "old.sql"
    old.write_text('CREATE TABLE "APP"."OLD" ("ID" NUMBER);\n')
    __import__("os").utime(old, (1, 1))                       # older than the metadata: it was read
    assert nt.waiting() == []
    more = env.tmp / "ora" / "inputs" / "more.sql"
    more.write_text('  CREATE TABLE "APP"."CUSTOMER" ("ID" NUMBER);\n  CREATE GLOBAL TEMPORARY TABLE app.neu2 (id int);\n -- CREATE TABLE "APP"."NOT_ME"\n')
    later = __import__("time").time() + 60
    __import__("os").utime(more, (later, later))
    assert nt.waiting() == ["app.neu2"]


def test_a_chain_without_bronze_says_what_to_do(days, grab):
    env = days
    said = grab(sp.logger)
    sc.empty_database(env.dbs["bronze"])
    assert env.chain(prepare=["oracle"]) == 1 and any("run-all --track all" in x for x in said) and env.stages() == {"Bronze load": ("err", "bronze has no tables yet")}


def test_what_was_dropped_by_hand_is_reported_and_not_created_again(days):
    env = days
    env.bronze_load("id,note\n1,x2\n", table="orders")
    assert env.chain() == 0
    psql(env.dbs["diamond"], "ALTER TABLE app.customer DROP COLUMN qty; DROP TABLE app.orders")
    env.bronze_load("id,name,qty\n2,b2,20\n")
    assert env.chain() == 1                                                    # the table that lacks a column fails, as before
    st = env.stages()
    assert st["New in diamond"] == ("warn", "not everything could be created") and st["Silver to gold"][0] == "ok" and st["Gold to diamond"][0] == "err"
    detail = next(r["detail"] for r in env.last()["rows"] if r["stage"] == "New in diamond")
    assert "app.orders was in diamond and is gone" in detail and "app.customer lacks qty in diamond" in detail
    assert _cols(env, "diamond") == "id,name" and psql(env.dbs["diamond"], "SELECT to_regclass('app.orders') IS NULL") == "t"


def test_a_table_that_is_enabled_later_arrives_completely(days):
    env = days
    psql(env.dbs["bronze"], "INSERT INTO sweep_ctl.delta_registry (run_id, seq, target_schema, target_table, origin_layer, full_copy, status, purged_at) VALUES ('r', 1, 'app', 'raw_v', 'bronze', false, 'SUCCESS', now())")
    assert env.chain() == 0 and "raw_v" not in _tables(env, "silver")
    assert psql(env.dbs["silver"], "SELECT count(*) FROM sweep_ctl.delta_registry WHERE target_table = 'raw_v'") == "0"
    lay = sl.get_layer("silver")
    sl.write_manifest(lay, sl.manifest_rows(lay, kinds=sl.KINDS) + [{"track": "vsam", "schema": "app", "table": "raw_v", "promote_mode": "replace", "conflict_policy": "source_wins", "enabled": True,
                                                                     "kind": "table", "parent": ""}], force=True)
    assert env.chain() == 0 and psql(env.dbs["silver"], "SELECT string_agg(id || v, ',' ORDER BY id) FROM app.raw_v") == psql(env.dbs["bronze"], "SELECT string_agg(id || v, ',' ORDER BY id) FROM app.raw_v")
