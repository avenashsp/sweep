"""7.1.0: big staging tables as UNLOGGED tables in sweep_stage (cluster volume) instead of TEMP tables (local disk) - no database needed."""
import re

import pytest

import engine.pipeline.sweep_loadpipe as lp
import engine.pipeline.sweep_promote as sp
import track_oracle.oracle_06_pipeline as pl
import track_vsam.vsam_06_pipeline as vp

META = {"columns": {"id": {"type": "integer", "notnull": True, "hasdef": False, "identity": "", "generated": ""},
                    "v": {"type": "text", "notnull": False, "hasdef": False, "identity": "", "generated": ""}},
        "keys": [], "checks": [], "fks": [], "triggers": []}
PLAN = {"present": {"id", "v"}, "arbiter": {"name": "pk", "cols": ["id"]}, "alt_keys": [], "not_null": ["id"], "checks": [], "skipped_checks": [], "fks": [],
        "identity": False}


def _script(stage=None, **kw):
    return pl.build_staged_script("s", "t", ["id", "v"], "cat x", META, PLAN, "replica", 0, "u", "SELECT 1;", stage=stage, **kw)


# ---------------------------------------------------------------- StageNames
def test_temp_mode_is_todays_sql_and_has_nothing_to_drop():
    S = lp.StageNames()
    assert (S.raw, S.stg, S.existing, S.novel, S.raw_i(2), S.s_i(2), S.ex_i(2)) == ("_raw", "_stg", "_existing", "_novel", "_raw2", "_s2", "_ex2")
    assert S.create_table(S.raw, "a int") == "CREATE TEMP TABLE _raw (a int) ON COMMIT DROP;\n"
    assert S.create_as(S.stg) == "CREATE TEMP TABLE _stg ON COMMIT DROP AS" and S.drop_sql() == "" and S.label() == "temp"


def test_cluster_mode_is_unlogged_schema_qualified_unique_per_token_and_dropped_explicitly():
    a, b = lp.StageNames("cluster", "aaaa1111"), lp.StageNames("cluster", "bbbb2222")
    assert a.raw == '"sweep_stage"."_raw_aaaa1111"' and a.raw != b.raw and a.stg != b.stg and a.s_i(3) == '"sweep_stage"."_s3_aaaa1111"'
    assert a.create_table(a.raw, "a int") == 'CREATE UNLOGGED TABLE "sweep_stage"."_raw_aaaa1111" (a int);\n'
    assert a.create_as(a.stg) == 'CREATE UNLOGGED TABLE "sweep_stage"."_stg_aaaa1111" AS' and "ON COMMIT" not in a.create_as(a.stg)
    a.raw_i(1)
    d = a.drop_sql()
    assert d.startswith("DROP TABLE IF EXISTS ") and all(n in d for n in (a.raw, a.stg, a.existing, a.novel, a.raw_i(1))) and d.endswith(";\n")
    assert len(lp.StageNames("cluster").token) == 8 and lp.StageNames("cluster").token != lp.StageNames("cluster").token
    with pytest.raises(ValueError):
        lp.StageNames("disk")


# ---------------------------------------------------------------- the switch
def test_flag_beats_env_beats_default(monkeypatch):
    monkeypatch.delenv("SWEEP_STAGING", raising=False)
    monkeypatch.delenv("SWEEP_STAGING_MIN_MB", raising=False)
    assert lp.staging_settings() == ("auto", 256.0)
    monkeypatch.setenv("SWEEP_STAGING", "temp")
    monkeypatch.setenv("SWEEP_STAGING_MIN_MB", "100")
    assert lp.staging_settings() == ("temp", 100.0)
    assert lp.staging_settings("cluster", 5) == ("cluster", 5.0)
    with pytest.raises(ValueError):
        lp.staging_settings("disk")
    monkeypatch.setenv("SWEEP_STAGING_MIN_MB", "lots")
    with pytest.raises(ValueError):
        lp.staging_settings()


def test_auto_uses_the_cluster_from_the_threshold_and_forced_modes_ignore_the_size():
    assert lp.choose_staging(255.9, "auto", 256)[0].mode == "temp" and lp.choose_staging(256, "auto", 256)[0].mode == "cluster"
    st, why = lp.choose_staging(4600, "auto", 256)
    assert st.cluster and why == "staging: cluster because 4,600 MB >= 256 MB"
    assert lp.choose_staging(1, "auto", 256)[1] == "staging: temp"
    assert lp.choose_staging(1, "cluster", 256)[0].cluster and not lp.choose_staging(99999, "temp", 256)[0].cluster


# ---------------------------------------------------------------- the Oracle / promote script
def test_the_temp_script_is_unchanged_and_has_no_placeholder_left():
    sql = _script()
    assert "CREATE TEMP TABLE _raw (_row_no bigint GENERATED ALWAYS AS IDENTITY" in sql and "CREATE TEMP TABLE _stg ON COMMIT DROP AS" in sql
    assert "CREATE TEMP TABLE _existing ON COMMIT DROP AS" in sql and "sweep_stage" not in sql and "DROP TABLE IF EXISTS" not in sql
    assert not re.search(r"\{(RAW|STG|S)\b", sql) and "\\copy _raw (" in sql


def test_the_cluster_script_stages_in_unlogged_tables_and_keeps_the_small_ones_temp():
    S = lp.StageNames("cluster", "tok12345")
    sql = _script(S)
    assert 'CREATE UNLOGGED TABLE "sweep_stage"."_raw_tok12345" (_row_no bigint GENERATED ALWAYS AS IDENTITY' in sql
    assert 'CREATE UNLOGGED TABLE "sweep_stage"."_stg_tok12345" AS' in sql and 'CREATE UNLOGGED TABLE "sweep_stage"."_existing_tok12345" AS' in sql
    assert '\\copy "sweep_stage"."_raw_tok12345" (' in sql and 'TRUNCATE "sweep_stage"."_raw_tok12345"' in sql
    assert "CREATE TEMP TABLE _c " in sql and "CREATE TEMP TABLE _rej " in sql
    assert not re.search(r"(?<![\w.\"])_(raw|stg|existing)\b", sql.replace("_row_no", ""))            # no bare staging name is left
    tail = sql[sql.rindex("DROP TABLE IF EXISTS"):]
    assert tail.index("DROP TABLE IF EXISTS") < tail.index("COMMIT;") and sql.rstrip().endswith("COMMIT;")
    assert not any("ON COMMIT DROP" in ln and "sweep_stage" in ln for ln in sql.splitlines())


def test_the_chunked_pieces_work_with_cluster_names_and_drop_each_chunks_stg():
    S = lp.StageNames("cluster", "tok12345")
    pro = pl.staged_prologue("s", "t", ["id", "v"], META, "replica", stage=S)
    chunk = pl.staged_chunk("s", "t", ["id", "v"], META, PLAN, 0, 1, stage=S)
    epi = pl.staged_epilogue("s", "t", ["id", "v"], META, "replica", "u", "SELECT 1;", stage=S)
    assert 'CREATE UNLOGGED TABLE "sweep_stage"."_raw_tok12345"' in pro and pl.copy_from_stdin(["id", "v"], S).startswith('\\copy "sweep_stage"."_raw_tok12345"')
    assert 'DROP TABLE "sweep_stage"."_stg_tok12345";' in chunk and "'raw|1'" in chunk
    assert "DROP TABLE IF EXISTS" in epi and epi.index("DROP TABLE IF EXISTS") < epi.rindex("COMMIT;")


def test_plain_if_empty_and_the_dry_run_sql_work_with_cluster_names():
    S = lp.StageNames("cluster", "tok12345")
    sql = _script(S, plain_if_empty=True, audit="copy")
    assert "\\if :tgt_empty" in sql and sql.count('"sweep_stage"."_stg_tok12345"') >= 3
    dry = sp.dry_run_counts_sql('"s"."t"', ["id", "v"], META["columns"], PLAN, False, False, S.stg)
    assert f"FROM {S.stg} s LEFT JOIN" in dry and "_stg " not in dry.replace(S.stg, "")
    assert "FROM _stg s" in sp.dry_run_counts_sql('"s"."t"', ["id", "v"], META["columns"], PLAN, False, False)           # default = today's name


def test_fast_bulk_has_no_staging():
    sql = pl.build_fast_script("s", "t", ["id", "v"], "cat x", META, "replica", "SELECT 1;")
    assert "sweep_stage" not in sql and "_raw" not in sql and "_stg" not in sql


# ---------------------------------------------------------------- the VSAM script
def _unit(arbiter, n_files=1, stage=None):
    cols = {"id": {"type": "integer", "notnull": True, "hasdef": False, "identity": "", "generated": ""},
            "v": {"type": "text", "notnull": False, "hasdef": False, "identity": "", "generated": ""}}
    files = [{"i": i, "uri": f"s3://b/f{i}.csv", "name": f"f{i}.csv", "stream_cmd": "cat x", "raw_cols": ["id", "v"], "present": ["id", "v"],
              "route_col": None, "header": True, "delim_sql": "','", "quote_sql": "", "size_bytes": 1, "s3_meta": None, "snapshot_msg": "m", "worker_id": 1}
             for i in range(1, n_files + 1)]
    unit = {"table": "t", "files": files, "dests": ["bcs"], "cols": cols, "arbiter": arbiter, "route": [], "max_rejects": 0, "replica": False, "encoding": "UTF8"}
    if stage:
        unit["stage"] = stage
    return unit


def test_the_vsam_temp_script_is_unchanged():
    sql = vp.build_unit_script(_unit(["id"], 2))
    assert "CREATE TEMP TABLE _raw1 (" in sql and "CREATE TEMP TABLE _s2 ON COMMIT DROP AS" in sql and "CREATE TEMP TABLE _ex1 ON COMMIT DROP AS" in sql
    assert "sweep_stage" not in sql and "DROP TABLE IF EXISTS" not in sql


def test_the_vsam_cluster_script_stages_every_file_in_its_own_unlogged_tables():
    S = lp.StageNames("cluster", "tok12345")
    sql = vp.build_unit_script(_unit(["id"], 2, S))
    for i in (1, 2):
        assert f'CREATE UNLOGGED TABLE "sweep_stage"."_raw{i}_tok12345" (' in sql and f'CREATE UNLOGGED TABLE "sweep_stage"."_s{i}_tok12345" AS' in sql
        assert f'CREATE UNLOGGED TABLE "sweep_stage"."_ex{i}_tok12345" AS' in sql and f'\\copy "sweep_stage"."_raw{i}_tok12345" (' in sql
    assert "CREATE TEMP TABLE _c " in sql and "CREATE TEMP TABLE _rej " in sql and "CREATE TEMP TABLE _route " in sql
    assert not re.search(r"(?<![\w.\"])_(raw|s|ex)[12]\b", sql)
    assert sql.index("DROP TABLE IF EXISTS") < sql.rindex("COMMIT;") and sql.rstrip().endswith("COMMIT;")
    keyless = vp.build_unit_script(_unit([], 2, S))
    assert 'FROM "sweep_stage"."_s1_tok12345" s' in keyless and "ON CONFLICT" not in keyless
