"""FE SQL files (`sweep.py fe-ddl`): reading a file, statement by statement, what is remembered, retries, pragmas, compatibility check, promote, report."""
import argparse
import csv

import pytest

import engine.core.sweep_common as c
import engine.evolution.sweep_fe_ddl as fd
import engine.evolution.sweep_fe_run as fr
import engine.pipeline.sweep_layers as sl
from chain_support import day1, psql

pytestmark = pytest.mark.integration


# ---------------------------------------------------------------- parsing (no database)
def test_splitter_respects_quotes_comments_and_dollar_quotes():
    text = "-- c; x\nCREATE TABLE a (x text DEFAULT 'a;b'); /* ; */ ALTER TABLE a ADD y int;\nDO $$ BEGIN PERFORM 1; END $$;\nSELECT 1"
    assert [(s.text, s.lines) for s in fd.split_statements(text)] == [
        ("CREATE TABLE a (x text DEFAULT 'a;b');", "2"), ("ALTER TABLE a ADD y int;", "2"), ("DO $$ BEGIN PERFORM 1; END $$;", "3"), ("SELECT 1", "4")]
    cut = lambda t: [s.text for s in fd.split_statements(t)]  # noqa: E731
    assert cut("SELECT E'it\\'s; x'; SELECT 'a\\'; SELECT 3;") == ["SELECT E'it\\'s; x';", "SELECT 'a\\';", "SELECT 3;"]          # a backslash only escapes in E'...'
    assert cut("/* a /* b; */ c; */ SELECT 1; SELECT a$b$c; SELECT $x$ ; $$ $x$;") == ["SELECT 1;", "SELECT a$b$c;", "SELECT $x$ ; $$ $x$;"]
    assert cut("CREATE FUNCTION f() RETURNS int LANGUAGE sql BEGIN ATOMIC SELECT 1; SELECT 2; END; SELECT 3;")[1] == "SELECT 3;"
    copy = fd.split_statements("COPY a FROM stdin;\n1\tit's\n\\.\nSELECT 5;\n")
    assert [s.lines for s in copy] == ["1 to 3", "4"] and copy[0].text.endswith("\\.")
    bad = fd.split_statements("SELECT 1;\nSELECT 'x;\nSELECT 2;\n")
    assert [s.lines for s in bad] == ["1", "2 to 3"] and bad[1].problem == "the quote that opens in line 2 is never closed" and not bad[0].problem


def test_a_statement_is_recognised_by_its_text():
    h = lambda t: fd.split_statements(t)[0].hash  # noqa: E731
    assert h("ALTER TABLE a\n   ADD b int; -- why") == h("/* x */ ALTER   TABLE a ADD b int")
    assert h("SELECT 'a  b'") != h("SELECT 'a b'") and h("SELECT 1") != h("SELECT 2")
    assert [s.nth for s in fd.split_statements("SELECT 1; SELECT 2; SELECT  1;")] == [1, 1, 2]


@pytest.mark.parametrize("sql,kind", [
    ("INSERT INTO a VALUES (1)", "data"), ("update a set x = 1", "data"), ("DELETE FROM a", "data"), ("TRUNCATE a", "data"),
    ("COPY a FROM stdin", "data"), ("WITH x AS (SELECT 1) INSERT INTO a SELECT * FROM x", "data"), ("CREATE TABLE b AS SELECT * FROM a", "data"),
    ("DO $$ BEGIN INSERT INTO a VALUES (1); END $$", "data"), ("BEGIN", "transaction"), ("COMMIT", "transaction"),
    ("ALTER TABLE a ADD COLUMN x int", "ddl"), ("CREATE TABLE b (x int)", "ddl"), ("CREATE TABLE b AS SELECT 1 WITH NO DATA", "ddl"),
    ("SELECT 'insert into a' AS x", "ddl"), ("COMMENT ON TABLE a IS 'delete from a'", "ddl")])
def test_statement_classification(sql, kind):
    assert fd.classify_statement(sql)[0] == kind


def test_destructive_statements_produce_warnings():
    assert fd.classify_statement("DROP TABLE a")[1][0].startswith("destructive: DROP table")
    assert "destructive" in fd.classify_statement("ALTER TABLE a DROP COLUMN x")[1][0]
    assert "type change" in fd.classify_statement("ALTER TABLE a ALTER COLUMN x TYPE bigint")[1][0]
    assert fd.classify_statement("ALTER TABLE a ADD COLUMN x int")[1] == []


def test_pragmas_and_file_name_rules(tmp_path):
    p = tmp_path / "FE12_demo.sql"
    p.write_text("-- sweep:layers Bronze, silver\n-- sweep:ignore-column app.t.old\n-- sweep:rename-column app.t.a -> b\n"
                 "-- sweep:default-column app.t.c = now() + interval '1 day'\n-- sweep:skip-table app.gone\n-- sweep:no-transaction\nALTER TABLE app.t ADD x int;\n")
    f = fd.parse_file(p)
    assert f.order == 12 and f.layers == ("bronze", "silver") and f.problems == []
    assert sorted(f.rules) == sorted([("ignore-column", "app", "t", "old", None, None), ("rename-column", "app", "t", "a", "b", None),
                                      ("default-column", "app", "t", "c", None, "now() + interval '1 day'"), ("skip-table", "app", "gone", None, None, None)])
    for bad, msg in (("-- sweep:layers platinum\n", "line 1: unknown layer"), ("-- sweep:rename-column app.t.a b\n", "rename-column"), ("-- sweep:nothing x\n", "unknown pragma"),
                     ("\\set x 1\n", "line 1: the psql command \\set is left out"), ("BEGIN;\n", "line 1: BEGIN / COMMIT is left out")):
        p.write_text(bad + "SELECT 1;\n")
        f = fd.parse_file(p)
        assert len(f.problems) == 1 and msg in f.problems[0] and [s.text for s in f.statements] == ["SELECT 1;"], bad       # a problem of the file never stops the run
    p.write_bytes("\ufeffSELECT 1;\r\nSELECT 2;".encode("utf-8"))
    assert [s.text for s in fd.parse_file(p).statements] == ["SELECT 1;", "SELECT 2;"]
    p.write_bytes("SELECT '\u20ac';".encode("cp1252"))
    assert "\u20ac" in fd.parse_file(p).text and "UTF-8" in fd.parse_file(p).problems[0]
    with pytest.raises(fd.FeError, match="FE<number>_<description>"):
        fd.parse_file(tmp_path / "bad_name.sql")


# ---------------------------------------------------------------- 6.3.1: file name pattern FE<number>_<description>.sql
def _names(d):
    return [f.name for f in fd.list_files(d)]


def test_the_name_pattern_is_fe_number_underscore_description_capital_fe_only(tmp_path, caplog):
    for n in ("FE1_drop_legacy_column.sql", "FE2_b.sql", "FE10_c.sql", "FE0003_d.sql", "V4__old_style.sql", "fe5_lower.sql", "FE_nonumber.sql", "FE6.sql", "README.md"):
        (tmp_path / n).write_text("SELECT 1;\n")
    assert _names(tmp_path) == ["FE1_drop_legacy_column.sql", "FE2_b.sql", "FE0003_d.sql", "FE10_c.sql"]       # numeric order, FE10 after FE2
    assert fd.parse_file(tmp_path / "FE0003_d.sql").order == 3
    for bad in ("V4__old_style.sql", "fe5_lower.sql", "FE_nonumber.sql", "FE6.sql"):
        with pytest.raises(fd.FeError, match="FE<number>_<description>"):
            fd.parse_file(tmp_path / bad)


def test_a_file_that_does_not_match_is_ignored_with_a_warning_that_names_it(tmp_path, grab):
    (tmp_path / "FE1_ok.sql").write_text("SELECT 1;\n")
    (tmp_path / "V2__old.sql").write_text("SELECT 1;\n")
    msgs = grab(fd.logger)
    assert _names(tmp_path) == ["FE1_ok.sql"]
    assert any("V2__old.sql" in m and "FE<number>_<description>.sql" in m for m in msgs)


def test_two_files_with_the_same_number_run_in_the_order_of_their_names(tmp_path, grab):
    (tmp_path / "FE1_a.sql").write_text("SELECT 1;\n")
    (tmp_path / "FE0001_b.sql").write_text("SELECT 1;\n")
    assert sorted(_names(tmp_path)) == ["FE0001_b.sql", "FE1_a.sql"] and len(_names(tmp_path)) == 2
    (tmp_path / "FE1_other.sql").write_text("SELECT 1;\n")
    msgs = grab(fd.logger)
    assert [n for n in _names(tmp_path) if n.startswith("FE1_")] == ["FE1_a.sql", "FE1_other.sql"] and "have the same number" in msgs[-1]


# ---------------------------------------------------------------- against databases
@pytest.fixture()
def fwd(chain_env, tmp_path, monkeypatch):
    d = tmp_path / "fe_ddl"
    d.mkdir()
    monkeypatch.setattr(fd, "FE_DIR", d)
    day1(chain_env)
    meta = tmp_path / "tables.csv"
    with open(meta, "w", newline="") as fh:
        w = csv.writer(fh)
        w.writerow(["owner", "table_name", "column_name"])
        for col in ("ID", "NAME", "QTY", "MODIFIEDDATE"):
            w.writerow(["APP", "CUSTOMER", col])
    monkeypatch.setattr(c, "META_TABLES_CSV", meta)

    class F:
        env = chain_env
        dir = d

        @staticmethod
        def write(name, text):
            (d / name).write_text(text)

        @staticmethod
        def args(layer="silver", **kw):
            ns = dict(layer=layer, dry_run=False, again=False, file=None, filename=None, tables=None,
                      schemas=None, exclude_tables=None, from_layer=None, to_layer=None)
            ns.update(kw)
            return argparse.Namespace(**ns)

    return F


def _cols(env, layer):
    return psql(env.dbs[layer], "SELECT string_agg(column_name, ',' ORDER BY ordinal_position) FROM information_schema.columns "
                                "WHERE table_schema = 'app' AND table_name = 'customer' "
                                "AND column_name NOT IN ('createdby', 'createddate', 'modifiedby', 'createddate_m', 'createdby_m')")      # 6.3.0 post-step columns


def _log(env, layer="silver", what="file_name || ':' || status"):
    return psql(env.dbs[layer], f"SELECT string_agg({what}, ',' ORDER BY order_no, file_name) FROM sweep_ctl.fe_ddl_log")


def _states(layer="silver"):
    return {x.file.name: (x.state, x.count("PASSED"), x.count("SKIPPED"), x.count("FAILED"), len(x.waiting)) for x in fd.layer_state(sl.get_layer(layer), fd.list_files())}


def test_files_run_in_numeric_order_and_a_corrected_file_runs_only_what_is_new(fwd, capsys):
    fwd.write("FE2_second.sql", "ALTER TABLE app.customer ADD COLUMN b int;\n")
    fwd.write("FE10_tenth.sql", "ALTER TABLE app.customer ADD COLUMN c int;\n")
    fwd.write("FE1_first.sql", "ALTER TABLE app.customer ADD COLUMN a int;\nUPDATE app.customer SET qty = qty + 1;\n")
    assert fd.cmd_apply(fwd.args()) == 0
    assert _cols(fwd.env, "silver") == "id,name,qty,modifieddate,a,b,c"                        # 1, 2, 10 (numeric, not alphabetical)
    assert _log(fwd.env) == "FE1_first.sql:APPLIED,FE2_second.sql:APPLIED,FE10_tenth.sql:APPLIED"
    assert fd.cmd_apply(fwd.args()) == 0 and "no pending FE files" in capsys.readouterr().out
    fwd.write("FE1_first.sql", "-- a comment\nUPDATE app.customer\n   SET qty = qty + 1;\nALTER TABLE app.customer ADD COLUMN d int;\nALTER TABLE app.customer ADD COLUMN a int;\n")
    assert _states()["FE1_first.sql"] == ("CHANGED", 2, 0, 0, 1)
    assert fd.cmd_status(argparse.Namespace(layer="silver")) == 0 and "CHANGED  FE1_first.sql  1 new statement(s) wait" in capsys.readouterr().out
    assert fd.cmd_apply(fwd.args()) == 0 and "FE1_first.sql  1 passed, 0 skipped, 0 failed" in capsys.readouterr().out
    assert _cols(fwd.env, "silver") == "id,name,qty,modifieddate,a,b,c,d"
    assert psql(fwd.env.dbs["silver"], "SELECT string_agg(qty::text, ',' ORDER BY id) FROM app.customer") == "11,21,31"      # the UPDATE ran once
    assert _states()["FE1_first.sql"] == ("APPLIED", 3, 0, 0, 0)
    fwd.write("FE1_first.sql", "-- only comments changed\n" + (fwd.dir / "FE1_first.sql").read_text())
    assert _states()["FE1_first.sql"][0] == "APPLIED"


def test_an_error_does_not_stop_the_file_and_only_failed_statements_run_again(fwd, capsys):
    fwd.write("FE1_mixed.sql", "ALTER TABLE app.customer ADD COLUMN a int;\nALTER TABLE app.customer ADD COLUMN name text;\nALTER TABLE app.nosuch ADD COLUMN x int;\n"
                               "UPDATE app.customer SET a = coalesce(a, 0) + 1;\nALTER TABLE app.customer ADD COLUMN bad NOT NULL;\nCREATE INDEX CONCURRENTLY ix_a ON app.customer (a);\n")
    fwd.write("FE2_next.sql", "ALTER TABLE app.customer ADD COLUMN c int;\n")
    assert fd.cmd_apply(fwd.args()) == 1
    out = capsys.readouterr().out
    assert "FE1_mixed.sql  3 passed, 1 skipped, 2 failed" in out and "2 failed in FE1" in out and "Excel report: " in out
    assert "The column `bad` has no data type. Add one, for example `bigint`." in out
    assert _cols(fwd.env, "silver").endswith("a,c") and _states() == {"FE1_mixed.sql": ("PARTLY", 3, 1, 2, 0), "FE2_next.sql": ("APPLIED", 1, 0, 0, 0)}
    assert _log(fwd.env, what="file_name || ':' || status || ':' || coalesce(message, '')") == "FE1_mixed.sql:PARTLY:2 of 6 statement(s) failed,FE2_next.sql:APPLIED:"
    assert psql(fwd.env.dbs["silver"], "SELECT count(*) FROM pg_indexes WHERE indexname = 'ix_a'") == "1"
    psql(fwd.env.dbs["silver"], "CREATE TABLE app.nosuch (id int)")
    fwd.write("FE1_mixed.sql", (fwd.dir / "FE1_mixed.sql").read_text().replace("bad NOT NULL", "bad int"))
    assert fd.cmd_apply(fwd.args()) == 0 and "FE1_mixed.sql  2 passed, 0 skipped, 0 failed" in capsys.readouterr().out
    assert psql(fwd.env.dbs["silver"], "SELECT DISTINCT a FROM app.customer") == "1" and _states()["FE1_mixed.sql"] == ("APPLIED", 5, 1, 0, 0)
    assert psql(fwd.env.dbs["silver"], "SELECT attempts FROM sweep_ctl.fe_ddl_statements WHERE statement LIKE '%nosuch%'") >= "2"


def test_a_statement_that_needs_a_later_file_is_tried_again(fwd, grab):
    said = grab(fr.logger)
    fwd.write("FE1_early.sql", "CREATE VIEW app.v AS SELECT z FROM app.late;\nALTER TABLE app.mid ADD COLUMN m int;\n")
    fwd.write("FE2_mid.sql", "CREATE TABLE app.mid AS SELECT z FROM app.late;\n")
    fwd.write("FE3_late.sql", "CREATE TABLE app.late (z int);\n")
    assert fd.cmd_apply(fwd.args()) == 0
    assert any("round 2: 3 statement(s) tried again, 2 solved" in x for x in said) or any("round 2: 3 statement(s) tried again, 3 solved" in x for x in said)
    assert {k: v[0] for k, v in _states().items()} == {"FE1_early.sql": "APPLIED", "FE2_mid.sql": "APPLIED", "FE3_late.sql": "APPLIED"}
    assert psql(fwd.env.dbs["silver"], "SELECT string_agg(DISTINCT file_name, ',') FROM sweep_ctl.fe_ddl_changes WHERE object_name IN ('v', 'mid', 'mid.m', 'late')") == "FE1_early.sql,FE2_mid.sql,FE3_late.sql"


def test_a_broken_statement_and_a_set_stay_inside_their_file(fwd):
    db = fwd.env.dbs["silver"]
    fwd.write("FE1_open.sql", "SET search_path TO app;\nALTER TABLE customer ADD COLUMN a int;\nUPDATE customer SET name = 'x;\nALTER TABLE customer ADD COLUMN never int;\n")
    fwd.write("FE2_plain.sql", "CREATE TABLE no_schema (id int);\nCOPY app.customer (id, name) FROM stdin;\n70\tit's :name\n\\.\nALTER TABLE app.customer ADD COLUMN b text DEFAULT ':USER';\n")
    assert fd.cmd_apply(fwd.args()) == 1
    assert _states() == {"FE1_open.sql": ("PARTLY", 2, 0, 1, 0), "FE2_plain.sql": ("APPLIED", 3, 0, 0, 0)}
    assert psql(db, "SELECT to_regclass('public.no_schema') IS NOT NULL AND to_regclass('app.no_schema') IS NULL") == "t"
    assert psql(db, "SELECT name || '|' || b FROM app.customer WHERE id = 70") == "it's :name|:USER"
    fwd.write("FE1_open.sql", "SET search_path TO app;\nALTER TABLE customer ADD COLUMN a int;\nUPDATE customer SET name = 'x' WHERE id = 1;\nALTER TABLE customer ADD COLUMN after int;\n")
    assert fd.cmd_apply(fwd.args()) == 0 and psql(db, "SELECT name FROM app.customer WHERE id = 1") == "x"                # SET ran again for the new statements
    assert _states()["FE1_open.sql"] == ("APPLIED", 4, 0, 0, 0)


def test_what_failed_in_silver_waits_and_moves_on_when_it_is_corrected(fwd, capsys):
    text = "ALTER TABLE app.customer ADD COLUMN a int;\nALTER TABLE app.customer ADD COLUMN b NOT NULL;\nCREATE TABLE app.fe_t (id int);\n"
    fwd.write("FE1_x.sql", text)
    hop = lambda: fd.cmd_apply(fwd.args("gold"))  # noqa: E731
    assert fd.cmd_apply(fwd.args()) == 1 and hop() == 1
    assert "not run: it failed in silver" in capsys.readouterr().out and _cols(fwd.env, "gold").endswith("a") and _states("gold")["FE1_x.sql"] == ("PARTLY", 2, 0, 1, 0)
    out = (hop(), capsys.readouterr().out)
    assert out[0] == 0 and "1 file(s) wait for silver: FE1" in out[1] and "nothing to apply" in out[1]                                   # it does not run until silver has it
    fwd.write("FE1_x.sql", text.replace("b NOT NULL", "b int"))
    assert _states("gold")["FE1_x.sql"][0] == "CHANGED" and hop() == 0 and _cols(fwd.env, "gold").endswith("a")
    assert fd.cmd_apply(fwd.args()) == 0 and hop() == 0 and _cols(fwd.env, "gold").endswith("a,b") and _states("gold")["FE1_x.sql"] == ("APPLIED", 3, 0, 0, 0)


def test_again_runs_a_whole_file_again(fwd, capsys):
    db = fwd.env.dbs["silver"]
    fwd.write("FE1_fill.sql", "ALTER TABLE app.customer RENAME COLUMN name TO full_name;\nALTER TABLE app.customer ADD COLUMN a int;\nUPDATE app.customer SET a = 7 WHERE a IS NULL;\n")
    fwd.write("FE2_other.sql", "UPDATE app.customer SET qty = qty + 1;\n")
    assert fd.cmd_apply(fwd.args()) == 0
    psql(db, "INSERT INTO app.customer (id, full_name, qty) VALUES (50, 'later', 1)")
    assert fd.cmd_apply(fwd.args(again=True)) == 1 and "--again needs --file" in capsys.readouterr().out
    assert fd.cmd_apply(fwd.args(file="FE1_fill.sql", again=True)) == 0
    assert "1 passed, 2 skipped, 0 failed" in capsys.readouterr().out and psql(db, "SELECT a FROM app.customer WHERE id = 50") == "7"
    assert psql(db, "SELECT qty FROM app.customer WHERE id = 1") == "11" and {v[0] for v in _states().values()} == {"APPLIED"}
    assert psql(db, "SELECT count(*) FROM sweep_ctl.fe_ddl_rules WHERE rule = 'rename-column'") == "1"


def test_a_killed_run_goes_on_and_its_changes_are_not_lost(fwd, monkeypatch):
    from engine.evolution.sweep_fe_rules import load_rules
    fwd.write("FE1_long.sql", "ALTER TABLE app.customer DROP COLUMN qty;\nUPDATE app.customer SET name = name || '!';\nALTER TABLE app.customer ADD COLUMN z int;\n")
    real, n = fr._Runner.execute, []

    def dies(self, st):
        n.append(st)
        if len(n) == 3:
            raise fr.SessionLost("the connection to the database was lost")
        return real(self, st)
    monkeypatch.setattr(fr._Runner, "execute", dies)
    assert fd.cmd_apply(fwd.args()) == 1 and _log(fwd.env) == "FE1_long.sql:RUNNING"
    monkeypatch.setattr(fr._Runner, "execute", real)
    assert fd.cmd_apply(fwd.args()) == 0 and _log(fwd.env) == "FE1_long.sql:APPLIED"
    assert psql(fwd.env.dbs["silver"], "SELECT name FROM app.customer WHERE id = 1") == "a!" and _cols(fwd.env, "silver") == "id,name,modifieddate,z"
    with sl.use_layer("silver"):
        assert ("ignore-column", "app", "customer", "qty", "", "") in load_rules()
    assert psql(fwd.env.dbs["silver"], "SELECT count(*) FROM sweep_ctl.fe_ddl_before") == "0"


def test_files_applied_by_8_52_do_not_run_again(fwd):
    db = fwd.env.dbs["silver"]
    fwd.write("FE1_old.sql", "UPDATE app.customer SET qty = 0;\n")
    psql(db, f"INSERT INTO sweep_ctl.fe_ddl_log (file_name, order_no, checksum, status) VALUES ('FE1_old.sql', 1, '{fd.list_files()[0].checksum}', 'APPLIED')")
    psql(db, "DROP TABLE sweep_ctl.fe_ddl_statements, sweep_ctl.fe_ddl_before; DELETE FROM sweep_ctl.schema_version WHERE version >= 11")
    assert _states()["FE1_old.sql"][0] == "APPLIED"
    fwd.write("FE2_new.sql", "ALTER TABLE app.customer ADD COLUMN a int;\n")
    assert fd.cmd_apply(fwd.args()) == 0 and _cols(fwd.env, "silver").endswith("a")                                       # the control tables are updated on the way
    assert psql(db, "SELECT sum(qty) FROM app.customer") == "60" and fd.cmd_promote(fwd.args(from_layer="silver", to_layer="gold")) == 0
    assert psql(fwd.env.dbs["gold"], "SELECT sum(qty) FROM app.customer") == "0"


def test_the_excel_report_lists_files_failures_and_what_to_do(fwd, tmp_path):
    import openpyxl
    fwd.write("FE1_x.sql", "ALTER TABLE app.customer ADD COLUMN name text;\nCREATE TABLE app.t1 (id NOT NULL);\nCREATE INDEX i1 ON app.t1 (id);\n")
    assert fd.cmd_apply(fwd.args()) == 1
    path = fr.write_report([sl.get_layer("silver"), sl.get_layer("gold")], fd.list_files(), tmp_path / "all_fe.xlsx")
    wb = openpyxl.load_workbook(path)
    assert wb.sheetnames == ["Summary", "Files", "Failed", "Skipped", "Statements", "Changes"]
    failed = [[x.value for x in row] for row in wb["Failed"].iter_rows(min_row=2)]
    assert [r[:5] for r in failed] == [["silver", "FE1_x.sql", "2", 'syntax error at or near "NOT"', failed[0][4]],
                                       ["silver", "FE1_x.sql", "3", 'relation "app.t1" does not exist', "This table was not created, because the statement in line 2 failed. Correct that one first."]]
    assert [x.value for x in wb["Files"][2]][:7] == ["silver", "FE1_x.sql", "PARTLY", 3, 0, 1, 2] and [x.value for x in wb["Files"][3]][2] == "PENDING"


@pytest.mark.parametrize("sql,state,message,hint", [
    ("ALTER TABLE bcs.role ADD m text NOT NULL", "23502", 'column "m" of relation "role" contains null values', "`UPDATE bcs.role SET m = ... WHERE m IS NULL;`"),
    ("DELETE FROM a\nALTER TABLE b ADD c int", "42601", 'syntax error at or near "ALTER"\nLINE 2: ALTER TABLE b', "A semicolon is missing before ALTER in line 2."),
    ("SELECT 1\n WHERE x IN ('A','B)\n AND y = 'C'", "42601", 'syntax error at or near "C"\nLINE 3:  AND y', "A quote is not closed. Check line 2: `WHERE x IN ('A','B)`"),
    ("CREATE TABLE a (b varchar2(10))", "42704", 'type "varchar2" does not exist', "Use `varchar`"),
    ("ALTER TABLE a ALTER b TYPE int", "42804", 'column "b" cannot be cast automatically to type integer', "USING b::integer"),
    ("INSERT INTO a VALUES (1)", "23505", 'duplicate key value violates unique constraint "a_pkey"\nDETAIL:  Key (id)=(1) already exists.', "id = 1"),
    ("DROP TABLE a", "2BP01", "cannot drop table a because other objects depend on it\nDETAIL:  view v depends on table a", "view v depends on table a"),
    ("SELECT foo", "42703", 'column "foo" does not exist\nHINT:  Perhaps you meant to reference the column "t.fo".', "Is `t.fo` meant?"),
    ("SELECT 1", "XX000", "something else", "something else")])
def test_solutions_name_what_to_change(sql, state, message, hint):
    assert hint in fr.solution(fd.split_statements(sql)[0], state, message)


def test_dry_run_rolls_back_and_prints_the_catalog_diff_and_warnings(fwd, capsys):
    fwd.write("FE1_x.sql", "-- sweep:ignore-column app.customer.qty\nALTER TABLE app.customer ADD COLUMN a int;\nALTER TABLE app.customer DROP COLUMN qty;\n"
                           "CREATE TABLE app.fe_new (id int PRIMARY KEY);\nCREATE INDEX ix_cust_name ON app.customer (name);\n")
    assert fd.cmd_apply(fwd.args(dry_run=True)) == 0
    out = capsys.readouterr().out
    for needle in ("added    column     app.customer.a", "dropped  column     app.customer.qty", "added    table      app.fe_new",
                   "added    index      app.customer.ix_cust_name", "WARNING FE1_x.sql:3: destructive: ALTER ... DROP column", "REHEARSED", "nothing was changed"):
        assert needle in out, needle
    assert _cols(fwd.env, "silver") == "id,name,qty,modifieddate"                                # nothing changed
    assert psql(fwd.env.dbs["silver"], "SELECT to_regclass('app.fe_new') IS NULL") == "t"
    assert psql(fwd.env.dbs["silver"], "SELECT count(*) FROM sweep_ctl.fe_ddl_log") == "0"
    assert fd.cmd_apply(fwd.args()) == 0
    changes = psql(fwd.env.dbs["silver"], "SELECT string_agg(kind || ':' || action || ':' || object_name, ',' ORDER BY kind, object_name) "
                                          "FROM sweep_ctl.fe_ddl_changes WHERE kind IN ('column', 'table')")
    assert changes == "column:added:customer.a,column:dropped:customer.qty,column:added:fe_new.id,table:added:fe_new"


def test_long_names_are_compared_completely(fwd):
    long = "drawdown_ordering_customer_address_line_of_the_wire_"             # app.customer + this is longer than 63 characters
    fwd.write("FE1_long.sql", f"ALTER TABLE app.customer ADD COLUMN {long}1 int;\nALTER TABLE app.customer ADD COLUMN {long}2 text;\n")
    assert fd.cmd_apply(fwd.args()) == 0
    fwd.write("FE2_other.sql", f"CREATE TABLE app.other (id int PRIMARY KEY);\nALTER TABLE app.customer DROP COLUMN {long}2;\n")
    assert fd.cmd_apply(fwd.args()) == 0
    got = lambda f: psql(fwd.env.dbs["silver"], f"SELECT string_agg(action || ' ' || object_name, ',' ORDER BY object_name) FROM sweep_ctl.fe_ddl_changes WHERE file_name = '{f}' AND object_name LIKE 'customer.%'")      # noqa: E731
    assert got("FE1_long.sql") == f"added customer.{long}1,added customer.{long}2" and got("FE2_other.sql") == f"dropped customer.{long}2"


def test_a_file_may_change_rows_and_every_layer_takes_fe_files(fwd, capsys):
    fwd.write("FE1_data.sql", "ALTER TABLE app.customer ADD COLUMN a int;\nUPDATE app.customer SET a = 1;\n")
    fwd.write("FE2_silver_only.sql", "-- sweep:layers silver\nALTER TABLE app.customer ADD COLUMN b int;\n")
    assert [fd.is_data_file(f) for f in fd.list_files()] == [True, False]
    assert fd.cmd_apply(fwd.args(None)) == 0 and _cols(fwd.env, "silver").endswith("a,b")                    # no --layer: silver
    assert psql(fwd.env.dbs["silver"], "SELECT count(*) FROM app.customer WHERE a = 1") == "3"
    for layer in ("gold", "diamond"):
        assert fd.cmd_apply(fwd.args(layer)) == 0 and _cols(fwd.env, layer) == "id,name,qty,modifieddate,a"      # FE2 is not applicable there
        assert f"FE2_silver_only.sql: not for {layer} (layers pragma: silver)" in capsys.readouterr().out
        assert psql(fwd.env.dbs[layer], "SELECT status || ':' || message FROM sweep_ctl.fe_ddl_log WHERE file_name LIKE 'FE2%'").startswith("APPLIED:not applicable")
    assert fd.cmd_apply(fwd.args("silver")) == 0 and "no pending" in capsys.readouterr().out


def test_the_compatibility_check_warns_and_dropped_or_renamed_columns_need_no_pragma(fwd, capsys):
    import engine.pipeline.sweep_promote as sp
    from engine.evolution.sweep_fe_rules import load_rules, rules_for
    fwd.write("FE1_drop.sql", "ALTER TABLE app.customer DROP COLUMN qty;\nALTER TABLE app.customer RENAME COLUMN name TO n1;\n")
    assert fd.cmd_apply(fwd.args(dry_run=True)) == 0 and "WARNING app.customer" not in capsys.readouterr().out
    assert fd.cmd_apply(fwd.args()) == 0 and "WARNING app.customer" not in capsys.readouterr().out
    fwd.write("FE2_again.sql", 'ALTER TABLE "app"."customer" RENAME n1 TO full_name;\n')                     # renamed a second time
    assert fd.cmd_apply(fwd.args()) == 0 and "WARNING app.customer" not in capsys.readouterr().out
    with sl.use_layer("silver"):
        r = rules_for(load_rules(), "app", "customer")
    assert r.rename == {"name": "full_name"} and "qty" in r.ignore and not r.skip
    fwd.env.bronze_load("id,name,qty\n2,b2,20\n4,d,40\n")
    assert sp.promote("bronze", "silver", transport="program")[1] == 0
    assert psql(fwd.env.dbs["silver"], "SELECT string_agg(id || ':' || full_name, ',' ORDER BY id) FROM app.customer") == "1:a,2:b2,3:c,4:d"
    # a new NOT NULL column without default is absent from the source: a warning
    fwd.write("FE3_nn.sql", "ALTER TABLE app.customer ADD COLUMN must text NOT NULL DEFAULT 'x';\nALTER TABLE app.customer ALTER COLUMN must DROP DEFAULT;\n")
    assert fd.cmd_apply(fwd.args()) == 0 and "WARNING app.customer: NOT NULL column must has no default" in capsys.readouterr().out
    fwd.write("FE4_rule.sql", "-- sweep:default-column app.customer.must = 'x'\nCOMMENT ON COLUMN app.customer.must IS 'from the rule';\n")
    assert fd.cmd_apply(fwd.args()) == 0
    fwd.env.bronze_load("id,name,qty\n5,e,50\n")
    assert sp.promote("bronze", "silver", transport="program")[1] == 0 and psql(fwd.env.dbs["silver"], "SELECT must FROM app.customer WHERE id = 5") == "x"
    # a dropped table is skipped by promote
    fwd.write("FE5_dropt.sql", "DROP TABLE app.customer;\n")
    assert fd.cmd_apply(fwd.args()) == 0
    fwd.env.bronze_load("id,name,qty\n6,f,60\n")
    results, code = sp.promote("bronze", "silver", transport="program")
    assert code == 0 and results[0]["status"] == "SKIPPED"


def test_skip_table_rule_and_new_tables_need_no_source(fwd):
    fwd.write("FE1_new.sql", "CREATE TABLE app.fe_only (id int PRIMARY KEY, v text NOT NULL);\n")
    assert fd.cmd_apply(fwd.args()) == 0                                                                 # FE tables have no source columns
    fwd.write("FE2_gone.sql", "-- sweep:skip-table app.customer\nDROP TABLE app.customer;\n")
    assert fd.cmd_apply(fwd.args()) == 0


def test_no_transaction_files_run_statement_by_statement(fwd, capsys):
    fwd.write("FE1_idx.sql", "-- sweep:no-transaction\nCREATE INDEX CONCURRENTLY ix_cust_name ON app.customer (name);\n")
    assert fd.cmd_apply(fwd.args(dry_run=True)) == 0 and "1 not tried" in capsys.readouterr().out
    assert fd.cmd_apply(fwd.args()) == 0
    assert psql(fwd.env.dbs["silver"], "SELECT count(*) FROM pg_indexes WHERE indexname = 'ix_cust_name'") == "1"
    assert psql(fwd.env.dbs["silver"], "SELECT count(*) FROM sweep_ctl.fe_ddl_changes WHERE kind = 'index'") == "1"


def test_fe_ddl_promote_goes_one_hop_in_order_and_app_follows_gold(fwd, capsys):
    fwd.write("FE1_a.sql", "ALTER TABLE app.customer ADD COLUMN a int;\n")
    fwd.write("FE2_b.sql", "ALTER TABLE app.customer ADD COLUMN b int;\n")
    assert fd.cmd_apply(fwd.args("silver")) == 0
    assert fd.cmd_promote(fwd.args("diamond", from_layer="gold", to_layer="diamond")) == 0              # gold applied nothing: nothing to take
    assert "2 file(s) wait for gold: FE1, FE2" in capsys.readouterr().out and _cols(fwd.env, "diamond") == "id,name,qty,modifieddate"
    assert fd.cmd_promote(fwd.args(from_layer="silver", to_layer="gold")) == 0
    assert _cols(fwd.env, "gold").endswith("a,b") and _cols(fwd.env, "diamond") == "id,name,qty,modifieddate"
    assert fd.cmd_promote(fwd.args(from_layer="gold", to_layer="diamond")) == 0
    assert _cols(fwd.env, "diamond").endswith("a,b")
    assert fd.cmd_promote(fwd.args(from_layer="gold", to_layer="diamond")) == 0 and "no pending FE files" in capsys.readouterr().out
    assert fd.cmd_promote(fwd.args(from_layer="silver", to_layer="diamond")) == 1 and "ONE hop" in capsys.readouterr().out


def test_apply_in_gold_takes_only_what_silver_has_done(fwd, capsys):
    """8.56: `apply --layer gold` is the only command for the next layer; before, it ran every file that waited in gold."""
    fwd.write("FE1_a.sql", "ALTER TABLE app.customer ADD COLUMN a int;\n")
    assert fd.cmd_apply(fwd.args("gold")) == 0 and _cols(fwd.env, "gold") == "id,name,qty,modifieddate"
    assert "1 file(s) wait for silver: FE1. Apply or correct them there first (python3 sweep.py fe-ddl apply --layer silver)" in capsys.readouterr().out
    assert fd.cmd_apply(fwd.args()) == 0
    fwd.write("FE2_b.sql", "ALTER TABLE app.customer ADD COLUMN b int;\n")                    # new, silver has not seen it
    fwd.write("FE3_gold_only.sql", "-- sweep:layers gold,diamond\nALTER TABLE app.customer ADD COLUMN c int;\n")
    assert fd.cmd_apply(fwd.args("gold", dry_run=True)) == 0 and _cols(fwd.env, "gold") == "id,name,qty,modifieddate"
    capsys.readouterr()
    assert fd.cmd_apply(fwd.args("gold")) == 0 and _cols(fwd.env, "gold").endswith("modifieddate,a,c")          # a file that is not for silver does not wait for it
    out = capsys.readouterr().out
    assert "wait for silver: FE2." in out and "2 statement(s) ok or skipped, 0 failed" in out
    assert fd.cmd_apply(fwd.args("gold", file="FE1_a.sql", again=True)) == 0 and "1 skipped" in capsys.readouterr().out


def test_fe_files_never_run_in_bronze(fwd, capsys):
    fwd.write("FE1_a.sql", "ALTER TABLE app.customer ADD COLUMN a int;\n")
    assert fd.cmd_apply(fwd.args("bronze")) == 2
    assert "FE files are never applied in bronze" in capsys.readouterr().out and _cols(fwd.env, "bronze") == "id,name,qty,modifieddate"
    assert psql(fwd.env.dbs["bronze"], "SELECT count(*) FROM sweep_ctl.fe_ddl_log") == "0"
    assert fd.cmd_promote(fwd.args(from_layer="bronze", to_layer="silver")) == 2 and "never applied in bronze" in capsys.readouterr().out
    assert _cols(fwd.env, "silver") == "id,name,qty,modifieddate"
    assert fd.cmd_check(argparse.Namespace(layer="bronze", tables=None, schemas=None, exclude_tables=None,
                                           file=None, filename=None, dry_run=False)) == 2
    assert fd.cmd_status(argparse.Namespace(layer="bronze")) == 0 and "never applied in bronze" in capsys.readouterr().out
    assert fd.cmd_status(argparse.Namespace(layer=None)) == 0
    out = capsys.readouterr().out
    assert "== bronze" not in out and "== silver" in out and "layers behind: silver, gold, diamond" in out
    assert fd.FeIndex is not None and [l.name for l in fd.fe_layers()] == ["silver", "gold", "diamond"]


def test_status_without_layer_is_read_only_and_names_the_layers_that_are_behind(fwd, capsys):
    fwd.write("FE1_a.sql", "ALTER TABLE app.customer ADD COLUMN a int;\n")
    assert fd.cmd_apply(fwd.args("silver")) == 0
    capsys.readouterr()
    assert fd.cmd_status(argparse.Namespace(layer=None)) == 0
    out = capsys.readouterr().out
    assert "== silver" in out and "applied 1, pending 0" in out and "== diamond" in out and "layers behind: gold, diamond" in out
    assert fd.cmd_check(argparse.Namespace(layer=None, tables=None, schemas=None, exclude_tables=None,
                                           file=None, filename=None, dry_run=False)) == 0
    out = capsys.readouterr().out
    assert "== gold: 1 pending file(s)" in out and "== diamond: 1 pending file(s)" in out and "== bronze" not in out
    assert _cols(fwd.env, "gold") == "id,name,qty,modifieddate"                                    # check wrote nothing


def test_several_pending_files_are_rehearsed_in_one_transaction_in_order(fwd, capsys):
    fwd.write("FE1_a.sql", "ALTER TABLE app.customer ADD COLUMN a int;\n")
    fwd.write("FE2_b.sql", "ALTER TABLE app.customer RENAME COLUMN a TO a2;\n")                     # depends on V1
    assert fd.cmd_apply(fwd.args(dry_run=True)) == 0
    assert capsys.readouterr().out.count("REHEARSED") == 2                                              # both files rehearsed, V2 on top of V1
    assert _cols(fwd.env, "silver") == "id,name,qty,modifieddate"
    assert fd.cmd_apply(fwd.args(file="FE2_b.sql")) == 1 and "This column was not added" not in capsys.readouterr().out      # FE1 did not run yet
    assert fd.cmd_apply(fwd.args()) == 0 and _cols(fwd.env, "silver").endswith("a2")


def test_data_promote_between_fe_layers_warns_about_pending_fe_files_and_a_table_that_needs_them_fails(fwd, grab):
    import engine.pipeline.sweep_promote as sp
    fwd.env.bronze_load("id,name,qty\n2,b2,20\n")
    fwd.write("FE1_a.sql", "ALTER TABLE app.customer ADD COLUMN a int;\n")
    assert fd.cmd_apply(fwd.args("silver")) == 0
    assert sp.promote("bronze", "silver", transport="program")[1] == 0                                    # bronze has no FE files: no gate there
    said = grab(sp.logger)
    results, code = sp.promote("silver", "gold", transport="program")
    assert any("gold lacks 1 FE file(s) that silver applied: FE1_a.sql" in x and "fe-ddl apply --layer gold" in x for x in said)
    assert code == 0 and psql(fwd.env.dbs["gold"], "SELECT name FROM app.customer WHERE id = 2") == "b2", results     # the delta does not hold the new column
    assert fd.cmd_promote(fwd.args(from_layer="silver", to_layer="gold")) == 0
    assert sp.promote("silver", "gold", transport="program")[1] == 0                               # gate open now


def test_promote_applies_the_fe_rules_of_silver_to_the_bronze_delta(fwd):
    import engine.pipeline.sweep_promote as sp
    fwd.write("FE1_ignore.sql", "-- sweep:ignore-column app.customer.qty\nALTER TABLE app.customer DROP COLUMN qty;\n")
    fwd.write("FE2_rename.sql", "-- sweep:rename-column app.customer.name -> full_name\nALTER TABLE app.customer RENAME COLUMN name TO full_name;\n")
    fwd.write("FE3_default.sql", "-- sweep:default-column app.customer.must = 'dflt'\nALTER TABLE app.customer ADD COLUMN must text NOT NULL DEFAULT 'x';\n"
                                 "ALTER TABLE app.customer ALTER COLUMN must DROP DEFAULT;\n")
    assert fd.cmd_apply(fwd.args("silver")) == 0
    psql(fwd.env.dbs["silver"], "UPDATE app.customer SET must = 'old'")
    fwd.env.bronze_load("id,name,qty\n2,b2,20\n4,d,40\n")                                                # bronze keeps the raw source structure
    assert _cols(fwd.env, "bronze") == "id,name,qty,modifieddate"
    results, code = sp.promote("bronze", "silver", transport="program")
    assert code == 0 and results[0]["status"] == "SUCCESS", results
    assert psql(fwd.env.dbs["silver"], "SELECT string_agg(id || ':' || full_name || ':' || must, ',' ORDER BY id) FROM app.customer") == "1:a:old,2:b2:old,3:c:old,4:d:dflt"
    assert sp.promote("silver", "gold", transport="program")[1] == 1       # gold lacks the FE files: drift is reported
    assert fd.cmd_promote(fwd.args(from_layer="silver", to_layer="gold")) == 0
    assert sp.promote("silver", "gold", transport="program")[1] == 0
    assert psql(fwd.env.dbs["gold"], "SELECT string_agg(id || ':' || full_name || ':' || must, ',' ORDER BY id) FROM app.customer") == "1:a:x,2:b2:old,3:c:x,4:d:dflt"


def test_a_source_column_that_no_fe_file_dropped_is_still_schema_drift_and_skip_table_skips(fwd):
    import engine.pipeline.sweep_promote as sp
    psql(fwd.env.dbs["silver"], "ALTER TABLE app.customer DROP COLUMN qty")                                # by hand, not by an FE file
    fwd.env.bronze_load("id,name,qty\n2,b2,20\n")
    results, code = sp.promote("bronze", "silver", transport="program")
    assert code == 1 and "schema drift: column(s) qty" in results[0]["message"] and "ignore-column" in results[0]["message"]
    fwd.write("FE2_skip.sql", "-- sweep:skip-table app.customer\nDROP TABLE app.customer;\n")
    assert fd.cmd_apply(fwd.args("silver")) == 0
    results, code = sp.promote("bronze", "silver", transport="program")
    assert code == 0 and results[0]["status"] == "SKIPPED" and "skip-table rule" in results[0]["message"]


def test_chain_loads_bronze_raw_promotes_to_silver_then_applies_fe_and_stops_at_silver(fwd, capsys):
    import engine.pipeline.sweep_promote as sp
    fwd.env.bronze_load("id,name,qty\n2,b2,20\n")
    fwd.write("FE1_a.sql", "ALTER TABLE app.customer ADD COLUMN a int;\n")
    assert sp.run_chain(until="silver", skip_models=True, transport="program") == 0
    assert _cols(fwd.env, "bronze") == "id,name,qty,modifieddate"                                           # bronze never gets FE files
    assert _cols(fwd.env, "silver").endswith("a")
    assert psql(fwd.env.dbs["silver"], "SELECT name FROM app.customer WHERE id = 2") == "b2"
    assert _cols(fwd.env, "gold") == "id,name,qty,modifieddate"                                      # stopped at silver
    assert sp.run_chain(skip_models=True, transport="program") == 0                                  # gold and diamond get the file and the rows, no flag needed
    assert _cols(fwd.env, "diamond").endswith("a") and psql(fwd.env.dbs["diamond"], "SELECT name FROM app.customer WHERE id = 2") == "b2"
    with pytest.raises(sl.LayerError, match="unknown --until"):
        sp.run_chain(until="nowhere")


def test_chain_applies_new_fe_files_in_silver_after_the_data_promote(fwd):
    import engine.pipeline.sweep_promote as sp
    fwd.write("FE1_a.sql", "ALTER TABLE app.customer ADD COLUMN a int;\n")
    assert fd.cmd_apply(fwd.args("silver")) == 0
    fwd.write("FE2_b.sql", "ALTER TABLE app.customer ADD COLUMN b int;\n")                              # a new file
    fwd.env.bronze_load("id,name,qty\n2,b2,20\n")
    assert sp.run_chain(until="gold", skip_models=True, transport="program") == 0
    assert _cols(fwd.env, "silver").endswith("a,b") and _cols(fwd.env, "gold").endswith("a,b")     # silver first, then gold
    assert _cols(fwd.env, "diamond") == "id,name,qty,modifieddate" and _cols(fwd.env, "bronze") == "id,name,qty,modifieddate"


def test_a_failed_statement_is_a_warning_for_the_chain_and_everything_else_moves_on(fwd, grab):
    import engine.pipeline.sweep_promote as sp
    said = grab(sp.logger)
    fwd.write("FE1_a.sql", "ALTER TABLE app.customer ADD COLUMN a int;\nALTER TABLE app.customer ADD COLUMN b NOT NULL;\n")
    fwd.env.bronze_load("id,name,qty\n2,b2,20\n")
    assert sp.run_chain(skip_models=True, transport="program") == 0
    end = [x.strip() for x in said if x.startswith("  ")]
    assert "WARNING FE files in silver: 1 file(s), 1 statement(s) ok or skipped, 1 failed in FE1" in end
    assert "WARNING FE files in diamond: 1 file(s), 1 statement(s) ok or skipped, 1 failed in FE1" in end
    assert _cols(fwd.env, "diamond").endswith("a") and psql(fwd.env.dbs["diamond"], "SELECT name FROM app.customer WHERE id = 2") == "b2"
    fwd.write("FE1_a.sql", "ALTER TABLE app.customer ADD COLUMN a int;\nALTER TABLE app.customer ADD COLUMN b int;\n")
    assert sp.run_chain(skip_models=True, transport="program") == 0 and {_cols(fwd.env, l) for l in ("silver", "gold", "diamond")} == {"id,name,qty,modifieddate,a,b"}


# ---------------------------------------------------------------- 6.3.0: audit post-step
def test_the_audit_post_step_adds_missing_columns_skips_existing_ones_and_creates_the_trigger(fwd, capsys):
    fwd.write("FE1_new_table.sql", "CREATE TABLE app.fresh (id int PRIMARY KEY);\nALTER TABLE app.customer ADD COLUMN extra int;\n")
    assert fd.cmd_apply(fwd.args()) == 0
    db = fwd.env.dbs["silver"]
    six = {"createdby", "createddate", "modifiedby", "modifieddate", "createddate_m", "createdby_m"}
    cols = lambda t: set(psql(db, f"SELECT column_name FROM information_schema.columns WHERE table_schema = 'app' AND table_name = '{t}'").split("\n"))
    assert six <= cols("fresh") and six <= cols("customer")                                           # created AND altered tables
    assert psql(db, "SELECT data_type FROM information_schema.columns WHERE table_schema = 'app' AND table_name = 'customer' AND column_name = 'modifieddate'") \
        == "timestamp without time zone"                                                              # an existing column is skipped, not redefined
    for t in ("fresh", "customer"):
        assert psql(db, f"SELECT count(*) FROM pg_trigger WHERE tgrelid = 'app.{t}'::regclass AND tgname = 'trg_sweep_audit'") == "1"
    # the audit columns are not listed as FE changes, and a table the file did not touch is left alone
    assert psql(db, "SELECT count(*) FROM sweep_ctl.fe_ddl_changes WHERE object_name LIKE 'fresh.created%' OR object_name LIKE 'customer.created%'") == "0"
    # idempotent: the next file touching the table does not duplicate anything
    fwd.write("FE2_more.sql", "ALTER TABLE app.fresh ADD COLUMN more int;\n")
    assert fd.cmd_apply(fwd.args()) == 0
    assert psql(db, "SELECT count(*) FROM pg_trigger WHERE tgrelid = 'app.fresh'::regclass AND tgname = 'trg_sweep_audit'") == "1"
    assert psql(db, "SELECT count(*) FROM information_schema.columns WHERE table_schema = 'app' AND table_name = 'fresh' AND column_name = 'createdby'") == "1"
    # a row inserted by a third party (a plain session) gets the defaults, the _m columns stay NULL
    c.set_loader_tag("")
    psql(db, "INSERT INTO app.fresh (id) VALUES (1)")
    assert psql(db, "SELECT createdby = SESSION_USER AND createdby_m IS NULL AND createddate_m IS NULL FROM app.fresh") == "t"


# ---------------------------------------------------------------- 7.0.0: the post-step normalises an existing audit-named column in silver
def test_the_post_step_normalises_an_existing_audit_column_in_silver_and_is_idempotent(fwd, capsys):
    db = fwd.env.dbs["silver"]
    c.set_loader_tag("")
    psql(db, "INSERT INTO app.customer (id, name) VALUES (90, 'null-dates')")                           # modifieddate IS NULL in the fixture table
    assert psql(db, "SELECT is_nullable FROM information_schema.columns WHERE table_schema = 'app' AND table_name = 'customer' AND column_name = 'modifieddate'") == "YES"
    fwd.write("FE1_touch.sql", "ALTER TABLE app.customer ADD COLUMN extra int;\n")
    assert fd.cmd_apply(fwd.args()) == 0
    assert psql(db, "SELECT is_nullable FROM information_schema.columns WHERE table_schema = 'app' AND table_name = 'customer' AND column_name = 'modifieddate'") == "YES"
    assert psql(db, "SELECT count(*) FROM app.customer WHERE modifieddate IS NULL") == "0"            # NULLs were filled with the default
    assert psql(db, "SELECT pg_get_expr(adbin, adrelid) FROM pg_attrdef WHERE adrelid = 'app.customer'::regclass AND adnum = "
                    "(SELECT attnum FROM pg_attribute WHERE attrelid = 'app.customer'::regclass AND attname = 'modifieddate')") == "now()"
    before = psql(db, "SELECT string_agg(modifieddate::text, ',' ORDER BY id) FROM app.customer")
    fwd.write("FE2_again.sql", "ALTER TABLE app.customer ADD COLUMN extra2 int;\n")
    assert fd.cmd_apply(fwd.args()) == 0
    assert psql(db, "SELECT string_agg(modifieddate::text, ',' ORDER BY id) FROM app.customer") == before      # idempotent


def test_the_post_step_names_table_column_rows_when_createdby_has_overlong_values(fwd, capsys):
    db = fwd.env.dbs["silver"]
    c.set_loader_tag("")
    psql(db, f"ALTER TABLE app.customer ADD COLUMN createdby varchar(100); UPDATE app.customer SET createdby = '{'Z' * 45}' WHERE id = 1")
    fwd.write("FE1_touch.sql", "ALTER TABLE app.customer ADD COLUMN extra int;\nCREATE TABLE app.fine (id int);\n")
    assert fd.cmd_apply(fwd.args()) == 0                                                              # a note: the file itself worked
    out = capsys.readouterr()
    assert "app.customer.createdby" in out.out + out.err and "1 value(s) are longer than 40 characters" in out.out + out.err
    assert psql(db, "SELECT count(*) FROM information_schema.columns WHERE table_schema = 'app' AND table_name = 'customer' AND column_name = 'extra'") == "1"
    assert psql(db, "SELECT count(*) FROM information_schema.columns WHERE table_schema = 'app' AND table_name = 'fine'") == "7"       # the other table got its audit columns
    assert psql(db, "SELECT character_maximum_length FROM information_schema.columns WHERE table_schema = 'app' AND table_name = 'customer' AND column_name = 'createdby'") == "100"


def test_fk_parent_tables_are_found_in_an_fe_file():
    """7.4.2: the tables a FOREIGN KEY references are checked for a key before the file is applied."""
    import engine.evolution.sweep_fe_ddl as fd
    f = fd.FeFile.__new__(fd.FeFile)
    f.statements = fd.split_statements('CREATE TABLE bcs.bank_contact (id int, bankid int, CONSTRAINT fk FOREIGN KEY (bankid) REFERENCES bcs.bank(bankid));'
                                       'ALTER TABLE "bss01001"."x" ADD FOREIGN KEY (a) REFERENCES "bss01001"."customer" (a);'
                                       "SELECT 'REFERENCES bcs.text(id)' -- REFERENCES bcs.ignored(id)\n;")
    assert fd.fk_parents(f) == [("bcs", "bank"), ("bss01001", "customer")]


@pytest.mark.integration
def test_the_board_of_the_web_ui_shows_the_states_of_the_engine(fwd, monkeypatch, capsys):
    import sweep_ui as ui
    monkeypatch.setitem(ui.STATE, "demo", False)
    fwd.write("FE1_create_x.sql", "CREATE TABLE app.fe_x (id int PRIMARY KEY);")
    fwd.write("FE2_alter_x.sql", "ALTER TABLE app.fe_x ADD COLUMN a int;")
    assert fd.cmd_apply(fwd.args()) == 0
    fwd.write("FE3_alter_nope.sql", "ALTER TABLE app.nope ADD COLUMN a int;")
    assert fd.cmd_apply(fwd.args()) == 1
    fwd.write("FE2_alter_x.sql", "ALTER TABLE app.fe_x ADD COLUMN a int; ALTER TABLE app.fe_x ADD COLUMN b int;")
    d = ui.fe()
    assert d["stat"] == {"FE1_create_x.sql": {"silver": [1, 0, 0]}, "FE2_alter_x.sql": {"silver": [1, 0, 0]}, "FE3_alter_nope.sql": {"silver": [0, 0, 1]}} and d["fresh"] == {"FE2_alter_x.sql": {"silver": 1}}
    assert d["failed"] == {"FE3_alter_nope.sql": {"silver": [["1", 'relation "app.nope" does not exist', "`app.nope` does not exist in this layer. Check the name, or create it in an earlier file."]]}}
    name, data = ui.fe_report()
    assert name.endswith(".xlsx") and data[:2] == b"PK" and ui.fe_sql("FE1_create_x.sql")["sql"].startswith("CREATE TABLE") and "error" in ui.fe_sql("../x.sql")
    a = ui.build("fe", {"op": "apply", "layer": "silver", "file": "FE3_alter_nope.sql", "again": True})
    assert a[0] == ["fe-ddl", "apply", "--layer", "silver", "--file", "FE3_alter_nope.sql", "--again"]
    with pytest.raises(ui.ActionError):
        ui.build("fe", {"op": "apply", "layer": "silver", "file": "FE9_none.sql"})
    got = {f["file"]: (f["silver"], f["gold"]) for f in d["files"]}
    assert got == {"FE1_create_x.sql": ("APPLIED", "PENDING"), "FE2_alter_x.sql": ("CHANGED", "PENDING"), "FE3_alter_nope.sql": ("FAILED", "PENDING")}
    assert d["data"] == [] and d["only"] == {}
    fwd.write("FE4_fill_x.sql", "-- sweep:layers silver, gold\nWITH n AS (SELECT 1) INSERT INTO app.fe_x SELECT * FROM n;")
    d = ui.fe()
    assert d["data"] == ["FE4_fill_x.sql"] and d["only"] == {"FE4_fill_x.sql": ["silver", "gold"]}
    assert "1 of 1 statement(s) failed" in d["info"]["FE3_alter_nope.sql"]["silver"]["message"] and d["info"]["FE1_create_x.sql"]["silver"]["at"] and d["errors"] == {}
    # corrected: silver first, then gold shows that it waits again
    (fwd.dir / "FE4_fill_x.sql").unlink()
    state = lambda layer: {f["file"][:3]: f[layer] for f in ui.fe()["files"]}  # noqa: E731
    assert fd.cmd_promote(fwd.args(from_layer="silver", to_layer="gold")) == 1 and state("gold") == {"FE1": "APPLIED", "FE2": "CHANGED", "FE3": "FAILED"}
    d = ui.fe()                                                # every layer has its own counts
    assert set(d["stat"]["FE1_create_x.sql"]) == {"silver", "gold"} and d["fresh"]["FE2_alter_x.sql"].keys() >= {"gold"} and set(d["failed"]["FE3_alter_nope.sql"]) <= {"silver", "gold"}
    psql(fwd.env.dbs["silver"], "CREATE TABLE app.nope (id int)")
    assert fd.cmd_apply(fwd.args()) == 0 and state("silver") == {"FE1": "APPLIED", "FE2": "APPLIED", "FE3": "APPLIED"} and state("gold")["FE3"] == "CHANGED"
