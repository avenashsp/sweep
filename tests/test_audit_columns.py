"""6.3.0: the six canonical audit columns - DDL, trigger, loader session setting, upsert rules, fe-ddl post-step, checks (needs PostgreSQL)."""
import re
from pathlib import Path

import pytest

import engine.core.sweep_audit as au
import engine.core.sweep_common as c
from track_oracle import oracle_06_load_data as o6
from track_oracle import oracle_06_pipeline as pl

ROOT = Path(__file__).resolve().parent.parent
SIX = ("createdby", "createddate", "modifiedby", "modifieddate", "createddate_m", "createdby_m")


# =============================================================== DDL generators (no database needed)
def test_the_six_columns_have_the_exact_types_and_defaults():
    spec = {n: (t, nn, d) for n, t, nn, d in au.AUDIT_COLUMNS}
    assert tuple(spec) == SIX
    assert spec["createdby"] == ("character varying(40)", True, "SESSION_USER")
    assert spec["modifiedby"] == ("character varying(40)", False, "SESSION_USER")
    assert spec["createddate"] == ("timestamp without time zone", True, "now()")
    assert spec["modifieddate"] == ("timestamp without time zone", False, "now()")
    assert spec["createddate_m"][1] is False and spec["createdby_m"][1] is False             # only createdby and createddate are NOT NULL (8.67)
    assert "sweep.loader" in spec["createdby_m"][2] and "sweep.loader" in spec["createddate_m"][2]
    assert not any("CURRENT_USER" in d for _, _, _, d in au.AUDIT_COLUMNS)


def test_vsam_ddl_has_all_six_and_keeps_legacy_variants():
    from track_vsam.common_schema import build_table_ddl
    cols = [{"col_name": "ID", "sql_type": "integer"}, {"col_name": "created_at", "sql_type": "timestamp"},
            {"col_name": "created_by", "sql_type": "text"}]
    pre, _ = build_table_ddl("s", "t", cols, ["id"])
    for name in SIX:
        assert f'"{name}"' in pre
    assert '"created_at" timestamp' in pre and '"created_by" text' in pre                   # legacy variants are never touched
    assert "CURRENT_USER" not in pre
    assert "trg_sweep_audit" in pre


def test_oracle_generator_uses_the_audit_module():
    src = (ROOT / "track_oracle" / "oracle_04_generate_ddl.py").read_text()
    assert "sweep_audit.create_table_lines" in src and "sweep_audit.trigger_sql" in src
    assert "CURRENT_USER" not in src and "fn_update_audit_timestamp" not in src


def test_no_current_user_for_audit_and_no_foreign_literals_anywhere():
    """Grep-style rule: no CURRENT_USER for an audit column in the code, and no literal other than dcc_migration / fe_migration assigned to one."""
    files = [p for p in ROOT.rglob("*.py") if "tests" not in p.parts and "work" not in p.parts and ".git" not in p.parts]
    for p in files:
        text = p.read_text(encoding="utf-8", errors="replace")
        for m in re.finditer(r'["\']?(createdby|modifiedby|createdby_m)["\']?\s*(=|DEFAULT)\s*CURRENT_USER', text):
            pytest.fail(f"{p.relative_to(ROOT)}: CURRENT_USER assigned to {m.group(1)}")
        for m in re.finditer(r'["\']?(createdby_m|createdby|modifiedby)["\']?\s*(?:=|DEFAULT)\s*\'([A-Za-z_]+)\'', text):
            if m.group(2) not in (au.TAG_LOADER, au.TAG_MODEL):
                pytest.fail(f"{p.relative_to(ROOT)}: literal {m.group(2)!r} assigned to {m.group(1)}")


# =============================================================== trigger and defaults
pytestmark_db = pytest.mark.integration


@pytest.fixture()
def tbl(pg_db):
    c.set_loader_tag("")                                                                    # a plain (third-party) session
    c.run_psql("CREATE SCHEMA IF NOT EXISTS ac; DROP TABLE IF EXISTS ac.t; CREATE TABLE ac.t (id int PRIMARY KEY, v text);\n"
               + au.add_columns_sql("ac", "t") + au.trigger_sql("ac", "t"))
    return "ac.t"


def _q(sql, **kw):
    return c.run_psql(sql, tuples_only=True, unaligned=True, **kw)


@pytest.mark.integration
def test_trigger_insert_and_update_rules(tbl):
    c.run_psql("INSERT INTO ac.t (id, v) VALUES (1, 'a')")
    row = _q("SELECT createdby = SESSION_USER, modifiedby = SESSION_USER, createddate = modifieddate, createdby_m IS NULL, createddate_m IS NULL FROM ac.t")
    assert row == "t|t|t|t|t"                                                                  # a third-party insert: both _m columns NULL
    before = _q("SELECT createddate::text FROM ac.t")
    c.run_psql("SELECT pg_sleep(0.05); UPDATE ac.t SET v = 'b', createdby = 'hacker', createddate = '2000-01-01', createdby_m = 'x', createddate_m = now() WHERE id = 1")
    assert _q("SELECT createdby = SESSION_USER, createddate::text FROM ac.t") == f"t|{before}"      # created* never change on an update
    assert _q("SELECT createdby_m IS NULL AND createddate_m IS NULL FROM ac.t") == "t"             # plain session: the _m columns stay as they were
    assert _q("SELECT modifieddate > createddate FROM ac.t") == "t"


@pytest.mark.integration
def test_loader_session_setting_fills_the_m_columns_and_plain_session_does_not(tbl):
    c.run_psql("INSERT INTO ac.t (id) VALUES (1)", extra_env={"PGOPTIONS": au.session_options(au.TAG_LOADER)})
    c.run_psql("INSERT INTO ac.t (id) VALUES (2)")
    assert _q("SELECT createdby_m, createddate_m IS NOT NULL FROM ac.t WHERE id = 1") == "dcc_migration|t"
    assert _q("SELECT createdby_m IS NULL AND createddate_m IS NULL FROM ac.t WHERE id = 2") == "t"


@pytest.mark.integration
def test_model_session_tag_is_fe_migration(tbl):
    c.run_psql("INSERT INTO ac.t (id) VALUES (3)", extra_env={"PGOPTIONS": au.session_options(au.TAG_MODEL)})
    assert _q("SELECT createdby_m FROM ac.t") == "fe_migration"


@pytest.mark.integration
def test_add_columns_is_idempotent_and_keeps_existing_rows_valid(pg_db):
    c.set_loader_tag("")
    c.run_psql("CREATE SCHEMA IF NOT EXISTS ac; DROP TABLE IF EXISTS ac.old; CREATE TABLE ac.old (id int); INSERT INTO ac.old VALUES (1);\n"
               + au.add_columns_sql("ac", "old") + au.add_columns_sql("ac", "old") + au.trigger_sql("ac", "old") + au.trigger_sql("ac", "old"))
    assert _q("SELECT count(*) FROM ac.old WHERE createdby IS NOT NULL AND modifieddate IS NOT NULL AND createdby_m IS NULL") == "1"
    assert _q("SELECT count(*) FROM pg_trigger WHERE tgrelid = 'ac.old'::regclass AND tgname = 'trg_sweep_audit'") == "1"


# =============================================================== staged load / upsert
@pytest.fixture()
def loader(pg_db):
    o6.META_CACHE.clear()
    o6.PK_CACHE.clear()
    pl.ensure_reject_table()
    c.run_psql(f"TRUNCATE {pl.REJECT_TABLE}")
    return pg_db


def _t(schema, table, ddl):
    c.run_psql(f'CREATE SCHEMA IF NOT EXISTS "{schema}"; DROP TABLE IF EXISTS "{schema}"."{table}" CASCADE; CREATE TABLE "{schema}"."{table}" ({ddl});\n'
               + au.add_columns_sql(schema, table) + au.trigger_sql(schema, table))


def _load(gz_file, name, text, schema, table, **kw):
    o6.META_CACHE.clear()
    path = gz_file(name, text)
    job = {"uri": str(path), "target_schema": schema, "target_table": table, "size_bytes": path.stat().st_size, "size_mb": 0.01,
           "filename": path.name, "file_format": "gzip"}
    return o6.load_single_file(job, worker_id=1, **kw)


@pytest.mark.integration
def test_staged_load_marks_rows_dcc_migration_and_an_update_never_touches_created_or_m(loader, gz_file):
    _t("ad", "t", "id int PRIMARY KEY, v text")
    o = _load(gz_file, "a.csv.gz", "id,v\n1,a\n2,b\n", "ad", "t")
    assert (o.status, o.inserted) == ("SUCCESS", 2), o.error
    assert _q("SELECT count(*) FROM ad.t WHERE createdby_m = 'dcc_migration' AND createddate_m IS NOT NULL AND createdby = SESSION_USER") == "2"
    assert _q("SELECT count(*) FROM ad.t WHERE createddate = modifieddate AND modifiedby = SESSION_USER") == "2"
    created = _q("SELECT createddate::text || '|' || createddate_m::text FROM ad.t WHERE id = 1")
    o = _load(gz_file, "b.csv.gz", "id,v\n1,CHANGED\n2,b\n", "ad", "t")
    assert (o.updated, o.unchanged) == (1, 1)
    assert _q("SELECT createddate::text || '|' || createddate_m::text FROM ad.t WHERE id = 1") == created
    assert _q("SELECT createdby_m FROM ad.t WHERE id = 1") == "dcc_migration"
    assert _q("SELECT modifieddate > createddate FROM ad.t WHERE id = 1") == "t"            # only modifiedby / modifieddate move


@pytest.mark.integration
def test_a_source_column_named_like_an_audit_column_is_data_with_nulls_filled(loader, gz_file):
    _t("ae", "t", "id int PRIMARY KEY, v text")
    o = _load(gz_file, "a.csv.gz", "id,v,createdby\n1,a,SRC_USER\n2,b,\n", "ae", "t")
    assert (o.status, o.inserted) == ("SUCCESS", 2), o.error
    assert _q("SELECT createdby FROM ae.t WHERE id = 1") == "SRC_USER"
    assert _q("SELECT createdby = SESSION_USER FROM ae.t WHERE id = 2") == "t"              # the NULL of the file was filled with the default


@pytest.mark.integration
def test_audit_columns_never_count_as_a_change(loader, gz_file):
    _t("af", "t", "id int PRIMARY KEY, v text")
    _load(gz_file, "a.csv.gz", "id,v,modifiedby\n1,a,X\n", "af", "t")
    o = _load(gz_file, "b.csv.gz", "id,v,modifiedby\n1,a,Y\n", "af", "t")
    assert (o.updated, o.unchanged) == (0, 1)


@pytest.mark.integration
def test_fast_bulk_uses_the_session_setting_and_fails_loudly_without_it(loader, gz_file):
    _t("ag", "t", "id int, v text")
    o = _load(gz_file, "a.csv.gz", "id,v\n1,a\n2,b\n", "ag", "t", fast_bulk=True)
    assert (o.status, o.path, o.rows) == ("SUCCESS", "fast bulk", 2), o.error
    assert _q("SELECT count(*) FROM ag.t WHERE createdby_m = 'dcc_migration' AND createddate_m IS NOT NULL") == "2"
    c.set_loader_tag("")                                                                    # a session that did not set sweep.loader
    o = _load(gz_file, "b.csv.gz", "id,v\n3,c\n", "ag", "t", fast_bulk=True)
    assert o.status == "FAILED" and "sweep.loader is not set" in (o.error or "")
    assert _q("SELECT count(*) FROM ag.t") == "2"                                           # nothing was written


@pytest.mark.integration
def test_the_audit_trigger_does_not_block_fast_bulk(loader, gz_file):
    _t("ah", "t", "id int")                                                                   # carries trg_sweep_audit
    o = _load(gz_file, "a.csv.gz", "id\n1\n", "ah", "t", fast_bulk=True)
    assert (o.status, o.path) == ("SUCCESS", "fast bulk"), o.error


# =============================================================== reconcile / check
@pytest.mark.integration
def test_missing_audit_columns_are_reported(pg_db):
    from engine.checks.sweep_reconcile import missing_audit_columns
    c.run_psql("CREATE SCHEMA IF NOT EXISTS ai; DROP TABLE IF EXISTS ai.t; CREATE TABLE ai.t (id int, createdby varchar(40))")
    assert missing_audit_columns("ai", "t", c.PGDATABASE) == sorted(set(SIX) - {"createdby"})
    c.run_psql(au.add_columns_sql("ai", "t"))
    assert missing_audit_columns("ai", "t", c.PGDATABASE) == []


# =============================================================== 7.0.0: a SOURCE column named like an audit column (Oracle staged load)
@pytest.mark.integration
def test_clash_column_values_overlong_createdby_is_rejected_not_truncated_and_the_rest_loads(loader, gz_file):
    _t("ba", "t", "id int PRIMARY KEY, v text")
    long_name = "X" * 41
    o = _load(gz_file, "a.csv.gz", f"id,v,createdby\n1,a,SRC_USER\n2,b,{long_name}\n3,c,{'Y' * 40}\n", "ba", "t")
    assert (o.status, o.inserted, o.rejected) == ("SUCCESS", 2, 1), o.error
    assert _q("SELECT string_agg(id || ':' || createdby, ',' ORDER BY id) FROM ba.t") == f"1:SRC_USER,3:{'Y' * 40}"          # 40 characters fit, 41 do not
    assert _q("SELECT reason || '|' || detail FROM sweep_ctl.load_rejects WHERE target_table = 't' AND target_schema = 'ba'") == \
        f"{au.REJECT_TOO_LONG}|createdby has 41 characters, the limit is 40 (never truncated)"


@pytest.mark.integration
def test_clash_date_columns_are_converted_unparseable_ones_rejected_and_modified_follows_created(loader, gz_file):
    _t("bb", "t", "id int PRIMARY KEY, v text")
    o = _load(gz_file, "a.csv.gz", "id,v,createddate\n1,a,2020-01-15 10:30:00\n2,b,15-JAN-2021\n3,c,not-a-date\n4,d,\n", "bb", "t")
    assert (o.status, o.inserted, o.rejected) == ("SUCCESS", 3, 1), o.error
    assert _q("SELECT createddate::text FROM bb.t WHERE id = 1") == "2020-01-15 10:30:00"
    assert _q("SELECT createddate::text FROM bb.t WHERE id = 2") == "2021-01-15 00:00:00"
    assert _q("SELECT count(*) FROM bb.t WHERE id = 3") == "0"
    assert _q("SELECT reason FROM sweep_ctl.load_rejects WHERE target_schema = 'bb'") == "BAD_VALUE"
    assert _q("SELECT count(*) FROM bb.t WHERE modifieddate = createddate") == "3"                      # first insert: equal (also when only createddate came from the file)
    assert _q("SELECT count(*) FROM bb.t WHERE id = 4 AND createddate = modifieddate AND createddate IS NOT NULL") == "1"         # NULL -> default now()


@pytest.mark.integration
def test_source_m_columns_are_discarded_with_one_warning_per_table(loader, gz_file, grab):
    _t("bc", "t", "id int PRIMARY KEY, v text")
    msgs = grab(o6.logger)
    o = _load(gz_file, "a.csv.gz", "id,v,createdby_m,createddate_m\n1,a,EVIL,2001-01-01 00:00:00\n", "bc", "t")
    assert (o.status, o.inserted) == ("SUCCESS", 1), o.error
    assert _q("SELECT createdby_m || '|' || (createddate_m > now() - interval '1 hour')::text FROM bc.t") == "dcc_migration|true"      # the code wrote them, not the file
    o = _load(gz_file, "b.csv.gz", "id,v,createdby_m,createddate_m\n2,b,EVIL,2001-01-01 00:00:00\n", "bc", "t")
    assert o.status == "SUCCESS"
    assert sum("createdby_m" in m and "discarded" in m for m in msgs) == 1                             # one warning per table


@pytest.mark.integration
def test_clash_case_created_and_m_columns_of_an_existing_row_are_never_overwritten(loader, gz_file):
    _t("bd", "t", "id int PRIMARY KEY, v text")
    _load(gz_file, "a.csv.gz", "id,v,createdby,createddate,modifiedby\n1,a,SRC,2020-01-01 00:00:00,SRC_MOD\n", "bd", "t")
    before = _q("SELECT createdby || createddate::text || createddate_m::text || createdby_m FROM bd.t")
    o = _load(gz_file, "b.csv.gz", "id,v,createdby,createddate,modifiedby\n1,CHANGED,OTHER,2030-01-01 00:00:00,OTHER_MOD\n", "bd", "t")
    assert (o.updated, o.unchanged) == (1, 0)
    assert _q("SELECT createdby || createddate::text || createddate_m::text || createdby_m FROM bd.t") == before
    assert _q("SELECT modifiedby = SESSION_USER FROM bd.t") == "t" and _q("SELECT v FROM bd.t") == "CHANGED"


# =============================================================== 7.0.0: the post-step NORMALISES an existing audit-named column
def _norm(table):
    c.run_psql(au.ensure_for_query_sql(f"SELECT 'na' AS s, '{table}' AS t", normalize=True))


@pytest.mark.integration
def test_post_step_normalises_type_default_and_nulls_and_is_idempotent(pg_db):
    c.set_loader_tag("")
    c.run_psql("CREATE SCHEMA na; CREATE TABLE na.t (id int, createdby varchar(100), modifiedby text, createddate date, modifieddate varchar(30), "
               "createddate_m varchar(10) NOT NULL DEFAULT 'x', createdby_m varchar(40) NOT NULL DEFAULT 'y');"
               "INSERT INTO na.t VALUES (1, 'SRC', 'SRC2', '2020-01-02', '2020-01-03 04:05:06', 'x', 'y'), (2, NULL, NULL, NULL, NULL, 'x', 'y');")
    _norm("t")
    types = _q("SELECT string_agg(column_name || '=' || data_type || coalesce('(' || character_maximum_length || ')', '') || '/' || is_nullable, ',' ORDER BY column_name) "
               "FROM information_schema.columns WHERE table_schema = 'na' AND table_name = 't' AND column_name <> 'id'")
    assert "createdby=character varying(40)/NO" in types and "modifiedby=character varying(40)/YES" in types
    assert "createddate=timestamp without time zone/NO" in types and "modifieddate=timestamp without time zone/YES" in types
    assert "createdby_m=character varying(40)/YES" in types and "createddate_m=character varying(10)/YES" in types      # only default + nullability; the type is only reported
    assert _q("SELECT createdby || '|' || modifiedby || '|' || createddate::text || '|' || modifieddate::text FROM na.t WHERE id = 1") == "SRC|SRC2|2020-01-02 00:00:00|2020-01-03 04:05:06"
    assert _q("SELECT createdby = SESSION_USER AND modifiedby = SESSION_USER AND createddate IS NOT NULL AND modifieddate IS NOT NULL FROM na.t WHERE id = 2") == "t"      # NULLs got the defaults
    assert _q("SELECT pg_get_expr(adbin, adrelid) FROM pg_attrdef WHERE adrelid = 'na.t'::regclass AND adnum = (SELECT attnum FROM pg_attribute WHERE attrelid = 'na.t'::regclass AND attname = 'createdby')") == "SESSION_USER"
    assert _q("SELECT count(*) FROM pg_trigger WHERE tgrelid = 'na.t'::regclass AND tgname = 'trg_sweep_audit'") == "1"
    snapshot = _q("SELECT string_agg(t::text, ';' ORDER BY id) FROM na.t t")
    _norm("t")                                                                                    # idempotent: no change, no error
    assert _q("SELECT string_agg(t::text, ';' ORDER BY id) FROM na.t t") == snapshot


@pytest.mark.integration
def test_post_step_stops_on_a_createdby_longer_than_40_characters_naming_table_column_and_rows(pg_db):
    c.set_loader_tag("")
    c.run_psql(f"CREATE SCHEMA na; CREATE TABLE na.t (id int, createdby varchar(100)); INSERT INTO na.t VALUES (1, '{'Z' * 41}'), (2, '{'Z' * 50}'), (3, 'ok');")
    with pytest.raises(RuntimeError) as e:
        _norm("t")
    assert "na.t.createdby" in str(e.value) and "2 value(s) are longer than 40 characters" in str(e.value)
    assert _q("SELECT data_type || character_maximum_length FROM information_schema.columns WHERE table_schema = 'na' AND table_name = 't' AND column_name = 'createdby'") == "character varying100"   # untouched


@pytest.mark.integration
def test_without_normalize_an_existing_audit_named_column_is_left_alone(pg_db):
    c.set_loader_tag("")
    c.run_psql("CREATE SCHEMA na; CREATE TABLE na.t (id int, createdby varchar(100))")
    c.run_psql(au.ensure_for_query_sql("SELECT 'na' AS s, 't' AS t"))                                       # gold / app: the old skip-existing behaviour
    assert _q("SELECT character_maximum_length FROM information_schema.columns WHERE table_schema = 'na' AND table_name = 't' AND column_name = 'createdby'") == "100"


def test_the_audit_column_scan_ignores_sweep_stage(pg_db):
    c.run_psql("CREATE UNLOGGED TABLE sweep_stage._raw_scan0001 (a int)")
    c.run_psql(au.ensure_for_query_sql("SELECT 'sweep_stage' AS s, '_raw_scan0001' AS t", normalize=True))
    assert c.run_psql("SELECT count(*) FROM information_schema.columns WHERE table_schema = 'sweep_stage' AND table_name = '_raw_scan0001'", tuples_only=True) == "1"
    assert c.run_psql("SELECT count(*) FROM pg_trigger WHERE tgrelid = 'sweep_stage._raw_scan0001'::regclass AND NOT tgisinternal", tuples_only=True) == "0"
    c.run_psql("DROP TABLE sweep_stage._raw_scan0001")
