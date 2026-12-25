"""8.36: extra layers after app - settings, rules, the complete copy of gold / app and promote into the copy."""
import argparse
import json
import os
import re
import subprocess
import sys
import threading
import uuid
from pathlib import Path

import pytest

import engine.core.sweep_common as c
import engine.evolution.sweep_fe_ddl as fd
import engine.evolution.sweep_migrate as sm
import engine.pipeline.sweep_copy as sc
import engine.pipeline.sweep_layers as sl
import engine.pipeline.sweep_promote as sp
import sweep_ui as ui
from chain_support import DELTA1, day1, psql, rows
from conftest import write_layers_file

ROOT = Path(__file__).resolve().parent.parent
NAMES = {"bronze": "db_b", "silver": "db_s", "gold": "db_g", "diamond": "db_a"}


@pytest.fixture()
def files(tmp_path, monkeypatch):
    f = write_layers_file(tmp_path / "sweep_layers.json", NAMES)
    monkeypatch.setattr(sl, "LAYERS_FILE", f)
    monkeypatch.setattr(sc, "LAYERS_FILE", f)
    return f


def settings(text=None):
    p = c.settings_file()
    if text is not None:
        p.write_text(p.read_text() + text)
    return p.read_text()


# ---------------------------------------------------------------- settings
def test_an_extra_layer_follows_app(files):
    settings("export LAYER_5=app_1\nexport PGDATABASE_5=db_x\nLAYER_7=uat\nPGDATABASE_7=db_u\n")
    names = [l.name for l in sl.load_layers()]
    assert names == ["bronze", "silver", "gold", "diamond", "app_1", "uat"] and [l.name for l in sl.chain()] == names[:4]
    x, app = sl.get_layer("APP_1"), sl.get_layer("diamond")
    assert (x.database, x.number, x.upstream, x.downstream, x.extra, x.final, x.profile) == ("db_x", 5, "gold", None, True, True, "diamond")
    assert x.manifest_path == app.manifest_path and x.objects_path == app.objects_path and x.allow_ddl is app.allow_ddl is False
    assert app.downstream is None and app.final and not app.extra and not sl.get_layer("gold").final and sl.get_layer("uat").number == 7
    assert c.layer_line_problems() == []


def test_single_rules_of_an_extra_layer_in_the_json(files):
    settings("LAYER_5=app_1\nPGDATABASE_5=db_x\n")
    doc = json.loads(files.read_text())
    doc["layers"].append({"name": "app_1", "statement_timeout": "2h", "database": "never", "manifest": "never"})
    doc["layers"].append({"name": "not_configured", "statement_timeout": "1h"})
    files.write_text(json.dumps(doc))
    x = sl.get_layer("app_1")
    assert x.statement_timeout == "2h" and x.database == "db_x" and x.manifest_path == sl.get_layer("diamond").manifest_path and len(sl.load_layers()) == 5


def test_wrong_lines_are_ignored_and_named(files):
    settings("LAYER_3=x\nLAYER_5=App-1\nPGDATABASE_5=a\nLAYER_6=gold\nLAYER_8=ok\nLAYER_9=ok\nPGDATABASE_10=lost\n")
    assert [l.name for l in sl.load_layers()] == [*NAMES, "ok"]
    text = "\n".join(c.layer_line_problems())
    for part in ("LAYER_3=x is ignored: numbers 1 to 4", "LAYER_5=app-1 is ignored", "LAYER_6=gold is ignored: layer gold already exists", "LAYER_9=ok is ignored", "PGDATABASE_10 is ignored: LAYER_10 is missing"):
        assert part in text
    assert "PGDATABASE_5" not in text and len(c.layer_line_problems()) == 5


def test_add_and_remove_change_only_their_lines(files, monkeypatch):
    monkeypatch.setattr(sc, "database_state", lambda db: "empty")
    p = c.settings_file()
    p.write_text("# head\n" + p.read_text() + "\n# tail\nexport ORACLE_WORKERS=4\n")
    p.chmod(0o640)
    before = p.read_text()
    n, state, backup = sc.add_layer(" App_1 ", "MyDb")
    assert (n, state) == (5, "empty") and (p.parent / backup).read_text() == before and p.stat().st_mode & 0o777 == 0o640
    assert p.read_text() == before.replace("export PGDATABASE_4=db_a\n", "export PGDATABASE_4=db_a\nexport LAYER_5=app_1\nexport PGDATABASE_5=MyDb\n")
    assert sc.add_layer("app_2", "other")[0] == 6
    for name, db, text in (("app_1", "z", "already exists"), ("gold", "z", "already exists"), ("models", "z", "reserved"), ("A b", "z", "lower-case"), ("x", "mydb", "already belongs to layer app_1"),
                           ("x", "DB_A", "already belongs to layer diamond"), ("x", "a;b", "a database name has")):
        with pytest.raises(sl.LayerError, match=re.escape(text)):
            sc.add_layer(name, db)
    doc = json.loads(files.read_text())
    main = list(doc["layers"])
    doc["layers"].append({"name": "app_1", "lock_timeout": "9s"})
    files.write_text(json.dumps(doc))
    sc.remove_layer("app_1")
    assert "LAYER_5" not in p.read_text() and "PGDATABASE_5" not in p.read_text() and "LAYER_6=app_2" in p.read_text() and json.loads(files.read_text())["layers"] == main
    assert sc.add_layer("again", "z")[0] == 5                                # the free number is used again
    for name, text in (("diamond", "main layers"), ("app", "no extra layer"), ("nope", "no extra layer")):
        with pytest.raises(sl.LayerError, match=text):
            sc.remove_layer(name)


def test_an_unreachable_database_is_not_added(files, pg_available):
    if not pg_available:
        pytest.skip("PostgreSQL not reachable")
    before = settings()
    with pytest.raises(sl.LayerError, match="cannot be reached"):
        sc.add_layer("app_1", "no_such_database_" + uuid.uuid4().hex[:6])
    assert settings() == before


def test_fe_files_for_app_also_go_to_a_copy_of_app(files, tmp_path):
    settings("LAYER_5=app_1\nPGDATABASE_5=db_x\n")
    f = tmp_path / "FE1_x.sql"
    f.write_text("-- sweep:layers silver,gold_backup,gold\nSELECT 1;\n")      # written before 8.35
    assert fd.parse_file(f).layers == ("silver", "gold", "diamond") and sl.get_layer("app_1").profile in fd.parse_file(f).layers


def test_pieces_cover_every_block_once():
    t = {"s": "a", "t": "big", "kind": "r", "cols": ["x"], "bytes": 8192 * 1000}
    ps = sc.pieces([t, {**t, "t": "small", "bytes": 10}, {**t, "t": "parent", "kind": "p"}], piece_mb=1)
    big = sorted((lo, hi) for _, name, _, lo, hi in ps if name == "big")
    assert len(big) == 8 and big[0][0] == 0 and big[-1][1] is None and all(a[1] == b[0] for a, b in zip(big, big[1:]))
    assert [p for p in ps if p[1] == "small"] == [("a", "small", ["x"], None, None)] and not [p for p in ps if p[1] == "parent"]


def test_restore_messages_are_sorted_into_errors_and_notes():
    text = ('pg_restore: while PROCESSING TOC:\npg_restore: error: could not execute query: ERROR:  schema "public" already exists\nCommand was: CREATE SCHEMA public;\n'
            'pg_restore: error: could not execute query: ERROR:  role "x" does not exist\nCommand was: GRANT SELECT ON TABLE a.b TO x;\n'
            'pg_restore: error: could not execute query: ERROR:  relation "a.b" does not exist\nCommand was: CREATE INDEX i ON a.b USING btree (c);\npg_restore: warning: errors ignored on restore: 3\n')
    errors, notes = sc.restore_errors(text)
    assert len(errors) == len(notes) == 1 and "CREATE INDEX" in errors[0] and "GRANT SELECT" in notes[0]


def test_the_lowest_suitable_pg_dump_is_used(tmp_path, monkeypatch):
    for v in (15, 16, 18):
        d = tmp_path / str(v)
        d.mkdir()
        for tool in ("pg_dump", "pg_restore"):
            (d / tool).write_text(f"#!/bin/sh\necho '{tool} (PostgreSQL) {v}.3 (Ubuntu {v}.3-1)'\n")
            (d / tool).chmod(0o755)
    real = Path.glob
    monkeypatch.setattr(sc.shutil, "which", lambda t, path=None: str(Path(path) / t) if path and (Path(path) / t).exists() else None)
    monkeypatch.setattr(Path, "glob", lambda self, pattern: [tmp_path / v for v in ("15", "18", "16")] if pattern == "usr/pgsql-*/bin" else [] if self == Path("/") else real(self, pattern))
    assert sc.find_tools(16)[2] == 16 and sc.find_tools(17)[2] == 18 and sc.find_tools(19) is None and "19 or newer" in sc.tools_problem(19)


# ---------------------------------------------------------------- the copy
@pytest.fixture()
def env(chain_env, monkeypatch):
    """bronze -> app filled by a delta, plus an empty database app_1."""
    e = chain_env
    monkeypatch.setattr(sc, "LAYERS_FILE", sl.LAYERS_FILE)
    day1(e)
    for name, db in e.dbs.items():                                           # as `migrate --layer <name>` does
        psql(db, f"INSERT INTO sweep_ctl.layer_identity (layer) VALUES ('{name}')")
    e.dbs["app_1"] = e.dbs["diamond"] + "_1"                                     # dropped with the others
    psql("postgres", f'CREATE DATABASE "{e.dbs["app_1"]}"')
    settings(f"export LAYER_5=app_1\nexport PGDATABASE_5={e.dbs['app_1']}\n")
    e.bronze_load(DELTA1)
    for a, b in (("bronze", "silver"), ("silver", "gold"), ("gold", "diamond")):
        assert e.promote(a, b)[1] == 0
    return e


RICH = '''
CREATE SCHEMA "Odd Schema"; CREATE EXTENSION IF NOT EXISTS pgcrypto SCHEMA public;
CREATE TYPE "Odd Schema"."Mood" AS ENUM ('good', 'so so'); CREATE DOMAIN app.pos AS int CHECK (VALUE > 0);
CREATE FUNCTION app.twice(int) RETURNS int LANGUAGE sql IMMUTABLE AS 'SELECT $1 * 2';
CREATE TABLE "Odd Schema"."Weird ""Table""" (id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY, "Text Col" text, m "Odd Schema"."Mood", twice int GENERATED ALWAYS AS (n * 2) STORED,
    n app.pos, dropped int, b bytea, j jsonb, d double precision, ts timestamptz, arr text[]);
ALTER TABLE "Odd Schema"."Weird ""Table""" DROP COLUMN dropped;
INSERT INTO "Odd Schema"."Weird ""Table""" ("Text Col", m, n, b, j, d, ts, arr) VALUES (E'tab\\there\\nnew\\\\line \\\\. \\r\\u00e9', 'so so', 1, '\\x00ff0a', '{"a": "x\\ny"}', 0.1, '2020-01-01 00:00:00.123456+05:30', ARRAY['a,b', NULL, '"q"']),
    ('', NULL, 2, '', 'null', 'NaN', 'infinity', '{}'), (NULL, 'good', 3, NULL, NULL, '-Infinity', NULL, NULL), ('\\.', 'good', 4, NULL, NULL, 1e-300, NULL, NULL);
CREATE TABLE app.part (k int, day date, PRIMARY KEY (k, day)) PARTITION BY RANGE (day);
CREATE TABLE app.part_a PARTITION OF app.part FOR VALUES FROM ('2020-01-01') TO ('2021-01-01'); CREATE TABLE app.part_b PARTITION OF app.part DEFAULT;
CREATE INDEX part_day ON app.part (day); INSERT INTO app.part SELECT g, date '2020-06-01' + g FROM generate_series(1, 400) g;
CREATE TABLE app.child (id serial PRIMARY KEY, cust int REFERENCES app.customer, v text, CONSTRAINT v_ok CHECK (v <> 'bad')); INSERT INTO app.child (cust, v) VALUES (1, 'x'), (2, 'y');
CREATE TABLE app.big (id int, pad text); INSERT INTO app.big SELECT g, repeat('x', 200) FROM generate_series(1, 20000) g;
CREATE TABLE app.nothing (); DROP TABLE app.nothing;
CREATE SEQUENCE app.never_used START 77; CREATE SEQUENCE app.used; SELECT nextval('app.used'), nextval('app.used');
CREATE VIEW app.v AS SELECT count(*) AS n FROM app.child; CREATE MATERIALIZED VIEW app.mv AS SELECT sum(id) AS s FROM app.big; CREATE UNIQUE INDEX mv_i ON app.mv (s);
CREATE FUNCTION app.trg() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN NEW.v := NEW.v || '!'; RETURN NEW; END $$;
CREATE TRIGGER child_trg BEFORE INSERT ON app.child FOR EACH ROW EXECUTE FUNCTION app.trg();
CREATE FUNCTION app.evt() RETURNS event_trigger LANGUAGE plpgsql AS $$ BEGIN END $$; CREATE EVENT TRIGGER my_evt ON ddl_command_end EXECUTE FUNCTION app.evt();
COMMENT ON TABLE app.big IS 'it''s big'; GRANT SELECT ON app.big TO PUBLIC; ALTER TABLE app.child ENABLE ROW LEVEL SECURITY; ALTER TABLE app.child FORCE ROW LEVEL SECURITY;
CREATE POLICY p ON app.child USING (id > 0);
'''
HASH = "SELECT md5(string_agg(x::text, '|' ORDER BY x::text)) || count(*) FROM {} x"


def copy(*a, **k):
    return sc.copy_layer(*a, **{"workers": 3, **k})


@pytest.mark.integration
def test_a_copy_of_app_is_complete(env, monkeypatch, capsys, grab):
    msgs = grab(sc.logger)
    psql(env.dbs["diamond"], RICH)
    monkeypatch.setattr(sc, "PIECE_MB", 0.5)                                 # app.big is read in several pieces
    src, tgt = env.dbs["diamond"], env.dbs["app_1"]
    assert copy("diamond", "app_1", dry_run=True) == 0
    assert "The copy can start" in capsys.readouterr().out and sc.database_state(tgt) == "empty"
    assert copy("diamond", "app_1") == 0, "\n".join(msgs)
    for t in ('"Odd Schema"."Weird ""Table"""', "app.part", "app.part_a", "app.part_b", "app.child", "app.big", "app.customer", "app.v", "app.mv", "sweep_ctl.load_history", "sweep_ctl.schema_version"):
        if t != "sweep_ctl.load_history":
            assert psql(src, HASH.format(t)) == psql(tgt, HASH.format(t)), t
    count = "SELECT count(*) FROM sweep_ctl.load_history"
    assert psql(src, count) == psql(tgt, count) != "0"
    same = ("SELECT string_agg(i, E'\\n' ORDER BY i) FROM (SELECT indexdef i FROM pg_indexes WHERE schemaname IN ('app', 'Odd Schema') UNION ALL SELECT pg_get_constraintdef(oid) || conname FROM pg_constraint "
            "WHERE connamespace = 'app'::regnamespace UNION ALL SELECT coalesce(relacl::text, '') || relname || relrowsecurity || relforcerowsecurity FROM pg_class WHERE relnamespace = 'app'::regnamespace AND relkind = 'r' "
            "UNION ALL SELECT pg_get_triggerdef(oid) FROM pg_trigger WHERE NOT tgisinternal UNION ALL SELECT evtname FROM pg_event_trigger UNION ALL SELECT policyname FROM pg_policies "
            "UNION ALL SELECT obj_description('app.big'::regclass)) x")
    assert psql(src, same) == psql(tgt, same)
    assert psql(tgt, "SELECT last_value || is_called::text FROM app.never_used") == "77false" and psql(tgt, "SELECT nextval('app.used')") == "3"
    assert psql(tgt, "INSERT INTO \"Odd Schema\".\"Weird \"\"Table\"\"\" (n) VALUES (9) RETURNING id").split()[0] == "5"
    assert psql(tgt, "SELECT count(*) FROM pg_stats WHERE schemaname = 'app' AND tablename = 'big'") != "0"
    assert psql(tgt, "SELECT layer || ' ' || copied_from || ' ' || (copied_rows > 20000) || ' ' || (copied_tables > 10) FROM sweep_ctl.layer_identity") == "app_1 diamond true true"
    assert psql(tgt, "SELECT string_agg(DISTINCT target_layer, ',') FROM sweep_ctl.promote_log") == "app_1"
    assert "no object missing" in msgs[-1] and any("piece(s))" in m for m in msgs)
    assert psql(src, "SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() AND state LIKE 'idle in%'") == "0"


@pytest.mark.integration
def test_promote_from_gold_goes_on_after_a_copy(env, monkeypatch, capsys):
    assert copy("gold", "app_1") == 0
    assert rows(env, "app_1") == rows(env, "gold") and psql(env.dbs["app_1"], "SELECT count(*) FROM pg_class WHERE relnamespace = 'sweep_delta'::regnamespace") == "0"
    env.bronze_load("id,name,qty\n5,e,50\n")
    assert env.promote("bronze", "silver")[1] == env.promote("silver", "gold")[1] == 0
    results, code = env.promote("gold", "app_1")
    assert code == 0 and results[0]["inserted"] == 1 and rows(env, "app_1") == rows(env, "gold") != rows(env, "diamond")
    assert env.promote("gold", "app_1")[0][0]["status"] == "UP_TO_DATE" and rows(env, "diamond") != rows(env, "gold")
    m, layers = sp.promote_status()
    assert layers == ["bronze", "silver", "gold", "diamond", "app_1"] and m[0]["diamond"] == "PENDING" and m[0]["app_1"] == "SUCCESS"
    # the purge does not wait for app_1; after it the message names the copy
    env.bronze_load("id,name,qty\n6,f,60\n")
    for a, b in (("bronze", "silver"), ("silver", "gold"), ("gold", "diamond")):
        assert env.promote(a, b)[1] == 0
    import sweep_ui as ui
    monkeypatch.setitem(ui.STATE, "demo", False)
    monkeypatch.setenv("SWEEP_DELTA_RETENTION_DAYS", "0")
    d = ui._purge_read()
    assert d["behind"] == ["app_1"] and d["unchecked"] == [] and [x["name"] for x in d["layers"]] == ["bronze", "silver", "gold"]      # the confirmation names it
    assert sp.purge_deltas(retention_days=0)
    assert ui._purge_read()["behind"] == []
    results, code = env.promote("gold", "app_1")
    assert code == 1 and "layers copy --from gold --to app_1 --replace" in results[0]["message"]
    with pytest.raises(sl.LayerError, match="filled from 'gold'"):
        env.promote("diamond", "app_1")


@pytest.mark.integration
def test_what_blocks_a_copy(env, capsys):
    src, tgt = env.dbs["diamond"], env.dbs["app_1"]
    for a, b, text in (("diamond", "gold", "never overwritten"), ("silver", "app_1", "--from must be gold or diamond"), ("app_1", "app_1", "--from must be")):
        with pytest.raises(sl.LayerError, match=text):
            copy(a, b)
    # a layer guard: not filled yet
    with pytest.raises(SystemExit):
        sl.ensure_layer(argparse.Namespace(layer="app_1"))
    with pytest.raises((sl.LayerError, SystemExit)):
        env.promote("gold", "app_1")
    capsys.readouterr()
    assert [l.name for l in sl.every_layer()] == list(NAMES) and "app_1: skipped" in capsys.readouterr().out
    # failed promote
    psql(src, "INSERT INTO sweep_ctl.promote_log (run_id, source_layer, target_layer, target_schema, target_table, track, status) VALUES ('r', 'gold', 'diamond', 'app', 'customer', 'oracle', 'FAILED')")
    assert copy("diamond", "app_1") == 1 and "the last promote into diamond failed for 1 table(s): app.customer" in capsys.readouterr().out
    psql(src, "DELETE FROM sweep_ctl.promote_log WHERE status = 'FAILED'")
    # not empty
    psql(tgt, "CREATE TABLE public.mine (a int)")
    assert copy("diamond", "app_1") == 1 and "needs --replace" in capsys.readouterr().out
    for answer in ("", "yes", tgt.upper()):
        assert copy("diamond", "app_1", replace=True, ask=lambda _: answer) == 1 and "Not confirmed" in capsys.readouterr().out
    assert psql(tgt, "SELECT count(*) FROM public.mine") == "0"              # untouched
    # a SWEEP job that writes
    s = sc.Session(src)
    s.ask("BEGIN")
    s.ask("CREATE TEMP TABLE x AS SELECT 1")
    assert copy("diamond", "app_1", replace=True, dry_run=True) == 1 and "a SWEEP job is writing to diamond" in capsys.readouterr().out
    s.close()
    # the settings of the database are named, not copied
    psql("postgres", f'ALTER DATABASE "{src}" SET work_mem = \'9MB\'; REVOKE CONNECT ON DATABASE "{tgt}" FROM PUBLIC')
    assert copy("diamond", "app_1", replace=True, dry_run=True) == 0
    out = capsys.readouterr().out
    assert "work_mem=9MB" in out and "PUBLIC: CONNECT" in out and "1 object(s): everything in it would be replaced" in out


@pytest.mark.integration
def test_replace_empties_the_target_first(env, grab):
    msgs = grab(sc.logger)
    tgt = env.dbs["app_1"]
    psql(tgt, "CREATE TABLE public.mine (a int); CREATE SCHEMA left_over; CREATE TABLE left_over.t (a int); CREATE FUNCTION public.f() RETURNS int LANGUAGE sql AS 'SELECT 1'")
    assert copy("diamond", "app_1", replace=True, confirm=tgt) == 0, msgs
    assert sc.database_state(tgt) == "filled" and psql(tgt, "SELECT to_regnamespace('left_over') IS NULL AND to_regclass('public.mine') IS NULL") == "t"
    psql(env.dbs["diamond"], "INSERT INTO app.customer VALUES (99, 'new', 1, now())")
    psql(tgt, "DELETE FROM app.customer")
    assert copy("diamond", "app_1", replace=True, confirm=tgt) == 0 and rows(env, "app_1") == rows(env, "diamond")
    assert psql(tgt, "SELECT nspowner::regrole::text || has_schema_privilege('public', 'public', 'USAGE') FROM pg_namespace WHERE nspname = 'public'") == "pg_database_ownertrue"


@pytest.mark.integration
def test_an_unfinished_copy_is_never_used(env, monkeypatch, grab):
    msgs = grab(sc.logger)
    real = sc._copy_piece

    def broken(snapshot, a, b, piece, stop, progress):
        if piece[1] == "customer":
            raise RuntimeError("connection lost")
        return real(snapshot, a, b, piece, stop, progress)
    monkeypatch.setattr(sc, "_copy_piece", broken)
    assert copy("diamond", "app_1") == 1 and "connection lost" in " ".join(msgs) and "--replace" in msgs[-1]
    assert "not filled yet" in sl.identity_problem(sl.get_layer("app_1"), dbname=env.dbs["app_1"])
    monkeypatch.setattr(sc, "_copy_piece", real)
    assert copy("diamond", "app_1", replace=True, confirm=env.dbs["app_1"]) == 0


@pytest.mark.integration
def test_the_copy_is_one_point_in_time_and_notices_ddl(env, monkeypatch, grab):
    msgs = grab(sc.logger)
    src = env.dbs["diamond"]
    psql(src, "CREATE TABLE app.a1 (x int); INSERT INTO app.a1 VALUES (1); CREATE TABLE app.a2 (x int); INSERT INTO app.a2 VALUES (1)")
    real, once = sc._copy_rows, threading.Event()
    change = {"sql": "INSERT INTO app.a1 VALUES (2); DELETE FROM app.a2; UPDATE app.customer SET name = 'changed'"}

    def later(*a):
        if not once.is_set():
            once.set()
            psql(src, change["sql"])                                         # the application works on while the copy runs
        return real(*a)
    monkeypatch.setattr(sc, "_copy_rows", later)
    before = rows(env, "diamond")
    assert copy("diamond", "app_1") == 0 and rows(env, "app_1") == before != rows(env, "diamond")
    assert psql(env.dbs["app_1"], "SELECT (SELECT count(*) FROM app.a1) || ',' || (SELECT count(*) FROM app.a2)") == "1,1"
    once.clear()
    change["sql"] = "TRUNCATE app.a1"
    assert copy("diamond", "app_1", replace=True, confirm=env.dbs["app_1"]) == 1 and any("app.a1" in m and "altered, truncated or dropped" in m for m in msgs)


@pytest.mark.integration
def test_a_piece_that_fails_leaves_no_rows(env):
    src, tgt = env.dbs["diamond"], env.dbs["app_1"]
    psql(tgt, "CREATE SCHEMA app; CREATE TABLE app.customer (id int CHECK (id < 4), name text, qty int, modifieddate timestamp)")
    piece = ("app", "customer", ["id", "name"], None, None)
    with pytest.raises(RuntimeError):                                        # the reader fails: no such snapshot
        sc._copy_piece("00000000-00000000-1", src, tgt, piece, threading.Event(), lambda n: None)
    s = sc.Session(src)
    s.ask("BEGIN ISOLATION LEVEL REPEATABLE READ")
    try:
        with pytest.raises(RuntimeError):                                    # the writer fails: the last row breaks the check
            sc._copy_piece(s.ask("SELECT pg_export_snapshot()")[0], src, tgt, piece, threading.Event(), lambda n: None)
    finally:
        s.close()
    assert psql(tgt, "SELECT count(*) FROM app.customer") == "0"


@pytest.mark.integration
def test_the_command_line(env, tmp_path):
    e = {**os.environ, "SWEEP_LAYERS_FILE": str(sl.LAYERS_FILE), "PGPASSWORD": c.PGPASSWORD or ""}

    def run(*a, **k):
        return subprocess.run([sys.executable, str(ROOT / "sweep.py"), *a], env=e, capture_output=True, text=True, timeout=120, **k)
    r = run("layers", "copy", "--from", "diamond", "--to", "app_1", "--workers", "2")
    assert r.returncode == 0, r.stdout + r.stderr
    r = run("layers", "copy", "--from", "diamond", "--to", "app_1", "--replace", input="no\n")
    assert r.returncode == 1 and "Type its name" in r.stdout and "Not confirmed" in r.stdout
    r = run("layers", "copy", "--from", "diamond", "--to", "app_1", "--replace", "--bg")
    assert r.returncode == 2 and "add --confirm" in r.stderr + r.stdout
    out = run("check").stdout
    assert re.search(r"PGDATABASE_5 \(app_1\) -+ SUCCESS", out) and re.search(r"pg_dump check -+ SUCCESS", out)
    assert "app_1 (" in run("migrate", "--all-layers", "--dry-run").stdout
    assert run("layers", "remove", "--name", "app_1").returncode == 0 and "unknown layer" in run("migrate", "--layer", "app_1").stderr
    r = run("layers", "add", "--name", "uat", "--database", env.dbs["app_1"])
    assert r.returncode == 0 and "The database is filled" in r.stdout
    assert "set up as layer 'app_1'" in run("migrate", "--layer", "uat").stdout      # the copy knows whose it is


def test_the_current_migration():
    assert sm.LATEST_VERSION == 10


# ---------------------------------------------------------------- the UI
def api(path, body=None, role="admin"):
    who = argparse.Namespace(user="t", role=role, must_change=False)
    return ui.api_post(path, body, who) if body is not None else ui.api_get(path, {}, who)


def refused(code, path, body):
    with pytest.raises(ui.HttpError) as e:
        api(path, body)
    assert e.value.status == code, e.value.detail
    return str(e.value.detail)


@pytest.fixture()
def demo(monkeypatch):
    monkeypatch.setattr(ui, "STATE", {**{k: v for k, v in ui.STATE.items() if not k.startswith("demo_")}, "demo": True, "auth": False})
    monkeypatch.setattr(ui, "audit", lambda *a, **k: None)


def test_ui_add_copy_promote_and_remove(demo):
    assert api("/api/me")["layers"] == [r["name"] for r in api("/api/databases")["rows"]] == list(NAMES)
    assert "already belongs to layer diamond" in refused(400, "/api/databases/add", {"name": "app_1", "database": "demo_diamond"})
    assert "lower-case" in refused(400, "/api/databases/add", {"name": "A 1", "database": "x"})
    r = api("/api/databases/add", {"name": "app_1", "database": "demo_copy"})
    assert (r["number"], r["state"], r["layers"]) == (5, "empty", [*NAMES, "app_1"])
    assert api("/api/databases")["rows"][4]["state"] == "empty" and "app_1" in api("/api/overview_tables")["errors"]
    # every list knows the new layer
    assert [f for f in api("/api/spec")["fields"]["oracle validate"] if f["flag"] == "--layer"][0]["choices"] == [*NAMES, "app_1"]
    assert "app_1" in [f for f in api("/api/datasets")["datasets"]["promote_log"]["filters"] if f["k"] == "target_layer"][0]["options"]
    for path in ("/api/overview", "/api/settings", "/api/promote/matrix", "/api/fe", "/api/objects/summary", "/api/overview_tables"):
        assert "app_1" in json.dumps(api(path)["layers"]), path
    v = {x["name"]: x for x in api("/api/env")["vars"]}
    assert v["PGDATABASE_5"]["layer"] == "app_1" and "LAYER_5" not in v and api("/api/env")["others"] == []
    # check, copy, copy again
    assert api("/api/copy_check", {"from": "gold", "to": "app_1"})["filled"] is False
    for bad in ({"from": "silver", "to": "app_1"}, {"from": "diamond", "to": "gold"}, {"from": "diamond", "to": "x"}):
        refused(400, "/api/copy_check", bad)
        refused(400, "/api/action", {"kind": "copy", "params": bad})
    r = api("/api/action", {"kind": "copy", "params": {"from": "diamond", "to": "app_1", "workers": 6}})
    assert r["command"] == "python3 sweep.py layers copy --from diamond --to app_1 --workers 6"
    assert api("/api/databases")["rows"][4]["copied_from"] == "diamond" and api("/api/copy_check", {"from": "gold", "to": "app_1"})["filled"] is True
    again = {"kind": "copy", "params": {"from": "diamond", "to": "app_1", "replace": True}}
    assert "demo_copy" in refused(412, "/api/action", again) and refused(412, "/api/action", {**again, "confirm": "app_1"})
    assert api("/api/action", {**again, "confirm": "demo_copy"})["command"].endswith("--replace --confirm demo_copy")
    # promote: from gold only, with the typed confirmation; a dry run without
    p = {"from": "gold", "to": "app_1"}
    assert "app_1" in refused(412, "/api/action", {"kind": "promote", "params": p})
    assert api("/api/action", {"kind": "promote", "params": {**p, "dry_run": True}})["started"] and api("/api/action", {"kind": "promote", "params": p, "confirm": ui.CONFIRM_PHRASE})["started"]
    refused(400, "/api/action", {"kind": "promote", "params": {"from": "diamond", "to": "app_1"}})
    assert ui.build("fe", {"op": "promote", **p})[0][-1] == "--allow-ddl" and ui.job_name("copy", {"from": "diamond", "to": "app_1"}, [], 7) == "COPY_Diamond_App1_7"
    with pytest.raises(ui.ActionError, match="command line"):
        ui.check_reset({"--tables": "a.b", "--layers": "bronze,app_1"})
    r = api("/api/databases/remove", {"name": "app_1"})
    assert r["layers"] == list(NAMES) and "main layers" in refused(400, "/api/databases/remove", {"name": "diamond"}) and refused(400, "/api/databases/remove", {"name": "app_1"})
    assert ui.LAYERS == tuple(NAMES)


def test_ui_environment_keeps_the_lines_of_extra_layers(demo):
    api("/api/databases/add", {"name": "app_1", "database": "demo_copy"})
    e = api("/api/env")
    assert "under Databases" in refused(400, "/api/env/save", {"mtime": e["mtime"], "changes": {"PGDATABASE_5": ""}})
    assert "own database" in refused(400, "/api/env/save", {"mtime": e["mtime"], "changes": {"PGDATABASE_5": "demo_gold"}})
    api("/api/env/save", {"mtime": e["mtime"], "changes": {"PGDATABASE_5": "demo_other", "ORACLE_WORKERS": "7"}})
    lines = [ln for ln in ui._env_read()[0] if "_5=" in ln or "PGDATABASE_4=" in ln]
    assert lines == ["export PGDATABASE_4=demo_diamond", "export LAYER_5=app_1", "export PGDATABASE_5=demo_other"] and api("/api/me")["layers"][-1] == "app_1"


def test_ui_own_rules_of_an_extra_layer(files, monkeypatch):
    settings("LAYER_5=app_1\nPGDATABASE_5=db_x\n")
    monkeypatch.setitem(ui.STATE, "demo", False)
    monkeypatch.setattr(ui, "LAYERS_FILE", files)
    monkeypatch.setattr(ui, "audit", lambda *a, **k: None)
    s = ui.settings()
    assert s["layers"][4]["extra"] and s["layers"][4]["statement_timeout"] == s["layers"][3]["statement_timeout"]
    with pytest.raises(PermissionError, match="confirmed"):
        ui.layers_save({"mtime": s["mtime"], "changes": {"app_1": {"allow_ddl": True}}}, "t")
    ui.layers_save({"mtime": s["mtime"], "changes": {"app_1": {"statement_timeout": "2h"}}}, "t")
    assert json.loads(files.read_text())["layers"][-1] == {"name": "app_1", "statement_timeout": "2h"} and sl.get_layer("app_1").statement_timeout == "2h"


def test_ui_viewers_do_not_get_database_names():
    assert not [p for p in ui.VIEWER_GET if "database" in p or "copy" in p]


@pytest.mark.integration
def test_ui_with_real_databases(env, monkeypatch):
    import engine.monitor.sweep_jobs as sj
    tgt, started = env.dbs["app_1"], []
    monkeypatch.setitem(ui.STATE, "demo", False)
    monkeypatch.setattr(ui, "LAYERS_FILE", sl.LAYERS_FILE)
    monkeypatch.setattr(ui, "audit", lambda *a, **k: None)
    monkeypatch.setattr(sj, "start_background_job", lambda name, cmd, track=None: started.append((name, cmd)))
    monkeypatch.setattr(ui, "_commands_running", lambda: {})
    states = lambda: {r["name"]: r["state"] for r in ui.databases()["rows"]}  # noqa: E731
    assert states() == {"bronze": "ready", "silver": "ready", "gold": "ready", "diamond": "ready", "app_1": "empty"}
    assert ui.overview()["layers"][4]["error"] == ui.NOT_FILLED and "not filled yet" in ui.promote_matrix()["cells"]["app_1"]["error"]
    d = api("/api/copy_check", {"from": "diamond", "to": "app_1"})
    assert d["blockers"] == [] and d["filled"] is False and d["database"] == tgt
    monkeypatch.setattr(ui, "_commands_running", lambda: {"COPY_Diamond_App1_1": "x sweep.py layers copy --from diamond --to app_1 --workers 4", "o": "x sweep.py promote --from gold --to diamond"})
    assert states()["app_1"] == "copying" and "is running" in api("/api/copy_check", {"from": "diamond", "to": "app_1"})["blockers"][0]
    assert "wait until" in refused(409, "/api/databases/remove", {"name": "app_1"})
    monkeypatch.setattr(ui, "_commands_running", lambda: {})
    api("/api/action", {"kind": "copy", "params": {"from": "diamond", "to": "app_1", "workers": 2}})
    name, cmd = started[0]
    assert name.startswith("COPY_Diamond_App1_") and cmd[1:] == ["sweep.py", "layers", "copy", "--from", "diamond", "--to", "app_1", "--workers", "2"]
    e = {**os.environ, "SWEEP_LAYERS_FILE": str(sl.LAYERS_FILE), "PGPASSWORD": c.PGPASSWORD or ""}
    assert subprocess.run(cmd, cwd=ROOT, env=e, capture_output=True, text=True, timeout=120).returncode == 0
    row = ui.databases()["rows"][4]
    assert row["state"] == "ready" and row["copied_from"] == "diamond" and row["copied_rows"] > 0 and row["last_promote"]["status"] == "SUCCESS"
    assert "error" not in ui.overview()["layers"][4] and ui.objects_load(True)["errors"] == {}
    assert refused(412, "/api/action", {"kind": "copy", "params": {"from": "diamond", "to": "app_1", "replace": True}, "confirm": "x"})
    psql(tgt, "DELETE FROM sweep_ctl.layer_identity")
    assert states()["app_1"] == "unfinished"
    api("/api/databases/remove", {"name": "app_1"})
    assert ui.layer_names() == ui.LAYERS and psql(tgt, "SELECT count(*) FROM app.customer") == "4"
    r = api("/api/databases/add", {"name": "copy2", "database": tgt})
    assert r["state"] == "filled" and "cannot be reached" in refused(400, "/api/databases/add", {"name": "y", "database": "no_such_db_1"})
    psql(tgt, "INSERT INTO sweep_ctl.layer_identity (layer) VALUES ('app_1')")
    assert states()["copy2"] == "other"


@pytest.mark.integration
def test_a_copy_does_not_need_a_superuser(env, monkeypatch, grab):
    """Aurora: the master user owns the databases but is no superuser."""
    msgs, role = grab(sc.logger), "sweep_t" + uuid.uuid4().hex[:8]
    src, tgt = env.dbs["diamond"], env.dbs["app_1"]
    psql(src, RICH.replace("CREATE EVENT TRIGGER my_evt ON ddl_command_end EXECUTE FUNCTION app.evt();", "").replace("ALTER TABLE app.child FORCE ROW LEVEL SECURITY;", ""))
    psql("postgres", f"CREATE ROLE {role} LOGIN PASSWORD 'pw'")
    try:
        for db in (src, tgt):
            psql("postgres", f'ALTER DATABASE "{db}" OWNER TO {role}')
        for r in psql(src, "SELECT evtname FROM pg_event_trigger").split():
            psql(src, f"DROP EVENT TRIGGER {r}")                             # rds_superuser may create them, this role may not
        own = ("DO $$ DECLARE r record; BEGIN FOR r IN SELECT format('ALTER SCHEMA %I OWNER TO {0}', nspname) AS x FROM pg_namespace WHERE nspname !~ '^pg_' AND nspname NOT IN ('information_schema', 'public') "
               "UNION ALL SELECT format('ALTER ' || CASE relkind WHEN 'v' THEN 'VIEW' WHEN 'm' THEN 'MATERIALIZED VIEW' WHEN 'S' THEN 'SEQUENCE' ELSE 'TABLE' END || ' %s OWNER TO {0}', oid::regclass) FROM pg_class c "
               "WHERE relkind IN ('r','p','v','m','S') AND relnamespace::regnamespace::text !~ '^(pg_|information_schema)' AND NOT EXISTS (SELECT 1 FROM pg_depend d WHERE d.objid = c.oid AND d.deptype IN ('a', 'i') AND c.relkind = 'S') "
               "UNION ALL SELECT format('ALTER FUNCTION %s OWNER TO {0}', oid::regprocedure) FROM pg_proc f WHERE pronamespace::regnamespace::text !~ '^(pg_|information_schema)' AND NOT EXISTS (SELECT 1 FROM pg_depend d "
               "WHERE d.objid = f.oid AND d.deptype = 'e') UNION ALL SELECT format('ALTER TYPE %s OWNER TO {0}', oid::regtype) FROM pg_type WHERE typtype IN ('e', 'd') AND typnamespace::regnamespace::text !~ '^(pg_|information_schema)' "
               "LOOP EXECUTE r.x; END LOOP; END $$").replace("{0}", role)
        psql(src, own)
        with monkeypatch.context() as m:
            m.setattr(c, "PGUSER", role)
            m.setenv("PGUSER", role)
            m.setattr(c, "PGPASSWORD", "pw")
            m.setenv("PGPASSWORD", "pw")
            assert psql(src, "SELECT current_user::text || (SELECT rolsuper FROM pg_roles WHERE rolname = current_user)") == role + "false"
            assert copy("diamond", "app_1") == 0, "\n".join(msgs)
            assert copy("diamond", "app_1", replace=True, confirm=tgt) == 0, "\n".join(msgs)
        assert psql(src, HASH.format("app.big")) == psql(tgt, HASH.format("app.big"))
        assert psql(tgt, "SELECT DISTINCT tableowner FROM pg_tables WHERE schemaname IN ('app', 'sweep_ctl')") == role
    finally:
        for db in (src, tgt):
            psql(db, f"REASSIGN OWNED BY {role} TO CURRENT_USER; DROP OWNED BY {role}")
        psql("postgres", f"DROP ROLE {role}")
