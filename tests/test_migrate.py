"""Migration 1: log tables, track columns, delta/promote tables; legacy rows are copied, nothing is dropped."""
import pytest

import engine.core.sweep_common as c
import engine.evolution.sweep_migrate as m

pytestmark = pytest.mark.integration

LEGACY_DDL = """
DROP TABLE IF EXISTS sweep_ctl.oracle_load_log, sweep_ctl.vsam_load_log, sweep_ctl.delta_registry, sweep_ctl.promote_log,
  sweep_ctl.schema_version, sweep_ctl.fe_ddl_log, sweep_ctl.fe_ddl_changes, sweep_ctl.fe_ddl_rules, sweep_ctl.load_history,
  sweep_ctl.model_run_log CASCADE;
ALTER TABLE sweep_ctl.load_rejects DROP COLUMN IF EXISTS track;
ALTER TABLE sweep_ctl.load_audit DROP COLUMN IF EXISTS track;
CREATE TABLE sweep_ctl.load_log (
    uri text PRIMARY KEY, target_schema text NOT NULL, target_table text NOT NULL, size_bytes bigint DEFAULT 0,
    loaded_rows bigint DEFAULT 0, seconds numeric DEFAULT 0, file_format text DEFAULT 'gzip', worker_id int DEFAULT 1,
    status text DEFAULT 'SUCCESS', message text, loaded_at timestamptz DEFAULT now());
INSERT INTO sweep_ctl.load_log (uri, target_schema, target_table, loaded_rows) VALUES
  ('s3://b/oracle/a.csv.gz', 's1', 'a', 10),
  ('s3://b/vsam/x#y.csv#bcs', 'bcs', 'x', 3),
  ('s3://b/vsam/x#y.csv#bss01104', 'bss01104', 'x', 4);
"""


def _cols(table):
    return c.query_db_rows(
        "SELECT column_name || ':' || data_type FROM information_schema.columns "
        f"WHERE table_schema = 'sweep_ctl' AND table_name = '{table}' ORDER BY column_name")


def test_migration_copies_legacy_rows_and_renames(pg_db):
    c.run_psql(LEGACY_DDL)
    assert m.migrate_current_database() == [1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12]
    assert c.run_psql("SELECT uri || '|' || loaded_rows FROM sweep_ctl.oracle_load_log", tuples_only=True) == "s3://b/oracle/a.csv.gz|10"
    vs = c.query_db_rows("SELECT uri || '|' || target_schema || '|' || loaded_rows FROM sweep_ctl.vsam_load_log ORDER BY 1")
    assert vs == ["s3://b/vsam/x#y.csv|bcs|3", "s3://b/vsam/x#y.csv|bss01104|4"]      # split at the LAST '#'
    assert c.run_psql("SELECT count(*) FROM sweep_ctl.load_log_legacy", tuples_only=True) == "3"   # kept, not dropped
    assert c.run_psql("SELECT to_regclass('sweep_ctl.load_log') IS NULL", tuples_only=True) == "t"
    assert c.run_psql("SELECT count(*) FROM sweep_ctl.schema_version", tuples_only=True) == "12"
    for t in ("load_rejects", "load_audit"):
        assert any(x.startswith("track:") for x in _cols(t))


def test_migration_is_idempotent(pg_db):
    c.run_psql(LEGACY_DDL)
    assert m.migrate_current_database() == [1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12]
    assert m.migrate_current_database() == []
    assert c.run_psql("SELECT count(*) FROM sweep_ctl.oracle_load_log", tuples_only=True) == "1"
    assert c.run_psql("SELECT count(*) FROM sweep_ctl.schema_version", tuples_only=True) == "12"


def test_dry_run_changes_nothing(pg_db):
    c.run_psql(LEGACY_DDL)
    m.migrate_current_database(dry_run=True)
    assert c.run_psql("SELECT to_regclass('sweep_ctl.oracle_load_log') IS NULL", tuples_only=True) == "t"
    assert c.run_psql("SELECT to_regclass('sweep_ctl.load_log') IS NOT NULL", tuples_only=True) == "t"


def test_failed_migration_rolls_back(pg_db, monkeypatch):
    c.run_psql(LEGACY_DDL)
    monkeypatch.setattr(m, "MIGRATIONS", [(1, "broken", m.CTL_OBJECTS_SQL + "\nSELECT 1/0;\n")])
    with pytest.raises(RuntimeError, match="rolled back"):
        m.migrate_current_database()
    assert c.run_psql("SELECT to_regclass('sweep_ctl.oracle_load_log') IS NULL", tuples_only=True) == "t"
    assert c.run_psql("SELECT count(*) FROM sweep_ctl.schema_version", tuples_only=True) == "0"


def test_fresh_install_and_migrated_database_have_the_same_columns(pg_db):
    fresh = {t: _cols(t) for t in ("oracle_load_log", "vsam_load_log", "load_rejects", "load_audit",
                                    "delta_registry", "promote_log", "schema_version", "fe_ddl_log", "fe_ddl_changes",
                                    "fe_ddl_rules", "load_history", "model_run_log", "object_log")}
    c.run_psql(LEGACY_DDL)
    m.migrate_current_database()
    assert fresh == {t: _cols(t) for t in fresh}
    assert m.migrate_current_database() == []          # nothing left to do


def test_there_is_one_sweep_meta_sql_in_the_root_folder():
    assert c.SWEEP_META_SQL == c.BASE_DIR / "sweep_meta.sql" and c.SWEEP_META_SQL.exists()
    assert not (c.ORACLE_INPUTS_DIR / "sweep_meta.sql").exists() and not (c.VSAM_INPUTS_DIR / "sweep_meta.sql").exists()


def test_migration_2_adds_the_fe_and_history_tables_to_a_version_1_database(pg_db):
    c.run_psql(LEGACY_DDL)
    monkey_all = list(m.MIGRATIONS)
    m.MIGRATIONS[:] = monkey_all[:1]
    try:
        assert m.migrate_current_database() == [1]
    finally:
        m.MIGRATIONS[:] = monkey_all
    c.run_psql("DROP TABLE IF EXISTS sweep_ctl.fe_ddl_log, sweep_ctl.fe_ddl_changes, sweep_ctl.fe_ddl_rules, sweep_ctl.load_history, sweep_ctl.model_run_log")
    assert m.migrate_current_database() == [2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12]                 # only the new migrations run
    assert m.migrate_current_database() == []
    assert c.run_psql("SELECT string_agg(version::text, ',' ORDER BY version) FROM sweep_ctl.schema_version", tuples_only=True) == "1,2,3,4,5,6,7,8,9,10,11,12"
    assert c.run_psql("SELECT count(*) FROM sweep_ctl.oracle_load_log", tuples_only=True) == "1"     # data of migration 1 untouched


def test_migration_4_creates_the_object_log_and_is_idempotent(pg_db):
    assert c.run_psql("SELECT to_regclass('sweep_ctl.object_log') IS NOT NULL", tuples_only=True) == "t"
    c.run_psql("DROP TABLE sweep_ctl.object_log; DELETE FROM sweep_ctl.schema_version WHERE version IN (4, 6)")
    assert m.migrate_current_database() == [4, 6]
    assert m.migrate_current_database() == []
    c.run_psql(m.CTL_OBJECTS_V4_SQL)                                      # the SQL itself can be run again (IF NOT EXISTS)
    cols = c.run_psql("SELECT string_agg(column_name, ',' ORDER BY ordinal_position) FROM information_schema.columns "
                      "WHERE table_schema = 'sweep_ctl' AND table_name = 'object_log'", tuples_only=True)
    assert cols == "id,layer,object_type,schema_name,name,status,message,ddl_sha,applied_at,track,table_schema,table_name,run_id,stage,duration_sec"


def test_migration_5_creates_sweep_stage_redefines_the_event_functions_and_is_idempotent(pg_db):
    assert m.LATEST_VERSION >= 5
    assert c.run_psql("SELECT to_regnamespace('sweep_stage') IS NOT NULL", tuples_only=True) == "t"
    c.run_psql("DROP SCHEMA sweep_stage CASCADE; DELETE FROM sweep_ctl.schema_version WHERE version = 5")
    assert m.migrate_current_database() == [5]
    assert m.migrate_current_database() == []
    c.run_psql(m.CTL_OBJECTS_V5_SQL)                                      # the SQL itself can be run again
    assert c.run_psql("SELECT to_regnamespace('sweep_stage') IS NOT NULL", tuples_only=True) == "t"
    for fn in ("fn_capture_ddl", "fn_record_ddl_history", "fn_record_ddl_drop_history"):
        assert "sweep_stage" in c.run_psql(f"SELECT pg_get_functiondef('sweep_ctl.{fn}'::regproc)", tuples_only=True), fn


def test_migration_5_replaces_an_old_ddl_history_function_and_the_meta_files_skip_sweep_stage(pg_db):
    old = c.SWEEP_META_SQL.read_text()
    assert old.count("'sweep_stage'") >= 3 and "CREATE SCHEMA IF NOT EXISTS sweep_stage" in old
    c.run_psql("CREATE OR REPLACE FUNCTION sweep_ctl.fn_record_ddl_history() RETURNS event_trigger LANGUAGE plpgsql AS $$ BEGIN NULL; END $$; "
               "DELETE FROM sweep_ctl.schema_version WHERE version = 5")
    assert m.migrate_current_database() == [5]
    assert "sweep_stage" in c.run_psql("SELECT pg_get_functiondef('sweep_ctl.fn_record_ddl_history'::regproc)", tuples_only=True)


def test_migration_6_converts_timestamptz_columns_of_the_meta_schemas_without_a_utc_shift(pg_db):
    """7.5.0: timestamp without time zone everywhere in sweep_ctl / sweep_delta / sweep_stage; a plain cast, the session's local wall-clock time."""
    q = lambda sql: c.run_psql(sql, tuples_only=True)
    assert q("SELECT count(*) FROM information_schema.columns WHERE table_schema IN ('sweep_ctl', 'sweep_delta', 'sweep_stage') AND data_type = 'timestamp with time zone'") == "0"
    q("SET timezone = 'Asia/Kolkata'; CREATE TABLE sweep_ctl.old_tz (t timestamptz DEFAULT now()); INSERT INTO sweep_ctl.old_tz VALUES ('2026-01-02 03:04:05+05:30');"
      "DELETE FROM sweep_ctl.schema_version WHERE version = 6")
    q("SET timezone = 'Asia/Kolkata'")
    c.run_psql("SET timezone = 'Asia/Kolkata'; " + m.CTL_OBJECTS_V6_SQL)
    assert q("SELECT data_type FROM information_schema.columns WHERE table_name = 'old_tz'") == "timestamp without time zone"
    assert q("SELECT t::text FROM sweep_ctl.old_tz") == "2026-01-02 03:04:05"
    c.run_psql("DROP TABLE sweep_ctl.old_tz")


def test_migration_7_renames_the_old_fwd_ddl_tables_keeps_their_rows_and_handles_both_names(pg_db):
    """8.12: sweep_ctl.fwd_ddl_* -> fe_ddl_*. Rows stay; a leftover empty twin is dropped; two populated twins stop the migration."""
    q = lambda sql: c.run_psql(sql, tuples_only=True)
    assert m.LATEST_VERSION >= 7 and q("SELECT to_regclass('sweep_ctl.fe_ddl_log') IS NOT NULL AND to_regclass('sweep_ctl.fwd_ddl_log') IS NULL") == "t"
    # a database migrated before 8.12: old names with data
    q("ALTER TABLE sweep_ctl.fe_ddl_log RENAME TO fwd_ddl_log; ALTER TABLE sweep_ctl.fe_ddl_changes RENAME TO fwd_ddl_changes; "
      "ALTER TABLE sweep_ctl.fe_ddl_rules RENAME TO fwd_ddl_rules; ALTER INDEX sweep_ctl.idx_sweep_fe_ddl_rules_table RENAME TO idx_sweep_fwd_ddl_rules_table; "
      "INSERT INTO sweep_ctl.fwd_ddl_log (file_name, order_no, checksum, status) VALUES ('FE1_a.sql', 1, 'x', 'APPLIED'); "
      "DELETE FROM sweep_ctl.schema_version WHERE version = 7")
    assert m.migrate_current_database() == [7]
    assert q("SELECT file_name FROM sweep_ctl.fe_ddl_log") == "FE1_a.sql"
    assert q("SELECT to_regclass('sweep_ctl.fwd_ddl_log') IS NULL AND to_regclass('sweep_ctl.fwd_ddl_rules') IS NULL AND to_regclass('sweep_ctl.idx_sweep_fe_ddl_rules_table') IS NOT NULL") == "t"
    assert m.migrate_current_database() == []
    c.run_psql(m.CTL_OBJECTS_V7_SQL)                                      # the SQL itself can be run again
    # both names exist, the new one is empty (old sweep_meta.sql install + migrate): the empty one goes, the rows stay
    q("CREATE TABLE sweep_ctl.fwd_ddl_log (LIKE sweep_ctl.fe_ddl_log INCLUDING ALL); DELETE FROM sweep_ctl.fe_ddl_log; "
      "INSERT INTO sweep_ctl.fwd_ddl_log (file_name, order_no, checksum, status) VALUES ('FE2_b.sql', 2, 'y', 'APPLIED'); DELETE FROM sweep_ctl.schema_version WHERE version = 7")
    assert m.migrate_current_database() == [7]
    assert q("SELECT file_name FROM sweep_ctl.fe_ddl_log") == "FE2_b.sql"
    # both populated: nothing is renamed, the message says what to do
    q("CREATE TABLE sweep_ctl.fwd_ddl_log (LIKE sweep_ctl.fe_ddl_log INCLUDING ALL); "
      "INSERT INTO sweep_ctl.fwd_ddl_log (file_name, order_no, checksum, status) VALUES ('FE3_c.sql', 3, 'z', 'APPLIED'); DELETE FROM sweep_ctl.schema_version WHERE version = 7")
    with pytest.raises(RuntimeError, match="both hold rows"):
        m.migrate_current_database()
    assert q("SELECT count(*) FROM sweep_ctl.fe_ddl_log") == "1" and q("SELECT count(*) FROM sweep_ctl.fwd_ddl_log") == "1"
