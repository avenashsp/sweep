"""VSAM Step 06 SQL pipeline: one transaction, staged load, SQL ports of the Python rules (needs PostgreSQL for some)."""
import pytest

import engine.core.sweep_common as c
import track_vsam.vsam_06_load_data as v6
from track_vsam.common_mapping import get_last_3_digits, get_active_schemas_map, match_schema_by_last3
from track_vsam.common_records import is_pk_val_invalid, is_sentinel_or_empty_val
from track_vsam.vsam_06_pipeline import HELPERS, build_unit_script, parse_counts


def _unit(arbiter, n_files=1):
    cols = {"id": {"type": "integer", "notnull": True, "hasdef": False, "identity": "", "generated": ""},
            "v": {"type": "text", "notnull": False, "hasdef": False, "identity": "", "generated": ""}}
    files = [{"i": i, "uri": f"s3://b/f{i}.csv", "name": f"f{i}.csv", "stream_cmd": "cat x", "raw_cols": ["id", "v"],
              "present": ["id", "v"], "route_col": None, "header": True, "delim_sql": "','", "quote_sql": "",
              "size_bytes": 1, "s3_meta": None, "snapshot_msg": "source=A|B;snapshot=1", "worker_id": 1}
             for i in range(1, n_files + 1)]
    return {"table": "t", "files": files, "dests": ["bcs"], "cols": cols, "arbiter": arbiter,
            "route": [("104", "bss01104")], "max_rejects": 0, "replica": False, "encoding": "UTF8"}


def test_a_keyed_file_is_one_transaction_without_insert_values_batches():
    sql = build_unit_script(_unit(["id"]))
    assert sql.count("BEGIN;") == 1 and sql.rstrip().endswith("COMMIT;")
    assert "\\copy _raw1" in sql and "ON CONFLICT (\"id\") DO UPDATE" in sql and "IS DISTINCT FROM" in sql
    assert "INSERT INTO \"bcs\".\"t\" AS t" in sql and " VALUES\n" not in sql.split("INSERT INTO _route")[-1]
    assert "PK_BLANK" in sql and "BAD_VALUE" in sql and "Row count check failed" in sql


def test_all_files_of_a_keyless_table_share_one_transaction_and_replace_it():
    sql = build_unit_script(_unit([], n_files=3))
    assert sql.count("BEGIN;") == 1 and sql.count("\\copy _raw") == 3
    assert sql.count("TRUNCATE TABLE") == 1 and "ON CONFLICT" not in sql and "PK_BLANK" not in sql
    assert sql.index("TRUNCATE TABLE") > sql.index("_raw3") and sql.index("TRUNCATE TABLE") < sql.index("INSERT INTO \"bcs\".\"t\"")


def test_reject_limit_is_checked_per_file_before_anything_is_applied():
    unit = _unit(["id"])
    unit["max_rejects"] = 5
    sql = build_unit_script(unit)
    assert "Too many rejected rows in %" in sql and sql.index("Too many rejected") < sql.index("ON CONFLICT")


def test_parse_counts_groups_by_file_and_destination():
    out = parse_counts({"raw|1": 10, "rejected|1": 2, "dup|1": 1, "inserted|1|bcs": 4, "updated|1|bcs": 1,
                        "unchanged|1|bss01104": 2, "staged|1|bcs": 5, "raw|2": 3})
    assert out[1]["by_dest"]["bcs"] == {"inserted": 4, "updated": 1, "unchanged": 0, "staged": 5}
    assert out[1]["by_dest"]["bss01104"]["unchanged"] == 2 and out[2]["raw"] == 3


@pytest.mark.integration
def test_sql_rules_match_the_python_rules(pg_db):
    c.run_psql(HELPERS.replace("pg_temp.", "public."))
    values = ["", " ", None, "nan", "None", "NULL", "9", "9999", "999999", "9999-99-99", "9999_99_99", "0", "00", "0000-00-00",
              "12", "0012", "9998", "9999-12-31", "abc", " 9999 "]
    for v in values:
        lit = "NULL" if v is None else c.lit(v)
        got = c.run_psql(f"SELECT public.sw_blank({lit}) OR public.sw_nines({lit}), public.sw_sent({lit})", tuples_only=True).replace(" ", "").split("|")
        assert (got[0] == "t") == is_pk_val_invalid(v), f"pk invalid mismatch for {v!r}"
        assert (got[1] == "t") == is_sentinel_or_empty_val(v), f"sentinel mismatch for {v!r}"


@pytest.mark.integration
def test_sql_routing_matches_match_schema_by_last3(pg_db):
    c.run_psql(HELPERS.replace("pg_temp.", "public."))
    route = get_active_schemas_map()
    for v in ["104", "0104", "112.0", "00110", "9999", "0106", "", " 105 ", "A110", "7", "x", "0001", "99"]:
        last3 = c.run_psql(f"SELECT coalesce(public.sw_last3({c.lit(v)}), '')", tuples_only=True)
        assert last3 == get_last_3_digits(v), f"last3 mismatch for {v!r}"
        assert route.get(last3, "bcs") == match_schema_by_last3(v), f"routing mismatch for {v!r}"


@pytest.mark.integration
def test_older_snapshot_is_detected(pg_db):
    c.run_psql(v6.load_log_sql("f_new", "bcs", "t", 1, 1, 0.1, 1, "SUCCESS", "source=SWP|X;snapshot=2024-02-01"))
    assert v6.newer_snapshot_loaded("t", "SWP|X", "2024-01-01") is True
    assert v6.newer_snapshot_loaded("t", "SWP|X", "2024-02-01") is False
    assert v6.newer_snapshot_loaded("t", "OTHER|X", "2024-01-01") is False
    assert v6.newer_snapshot_loaded("t", "SWP|X", "") is False


def _spec(path, i, name):
    return {"i": i, "uri": str(path), "name": name, "table": "kk", "task": {"target_schemas": ["bcs"]}, "source_key": f"A|{name}",
            "cb_display": "NO_COPYBOOK", "sc_display": "NO_KORG", "has_schema_col": False, "route_col": None,
            "columns_meta": [{"col_name": "a", "sql_type": "integer"}, {"col_name": "b", "sql_type": "text"}],
            "raw_cols": ["a", "b"], "header": True, "delim_sql": "','", "quote_sql": "", "size_bytes": path.stat().st_size,
            "size_mb": 0.01, "worker_id": 1, "snapshot_msg": f"source=A|{name};snapshot=1", "expected_key": [], "pk_error": "",
            "s3_meta": None}


@pytest.mark.integration
def test_keyless_table_files_replace_it_together_or_not_at_all(pg_db, tmp_path):
    c.run_psql("CREATE SCHEMA IF NOT EXISTS bcs; CREATE TABLE bcs.kk (a int, b text)")
    run = {"max_rejects": 0, "heads": {}, "replica": False}

    def files(*contents):
        out = []
        for n, text in enumerate(contents, 1):
            p = tmp_path / f"f{n}_{abs(hash(text)) % 9999}.csv"
            p.write_text(text)
            out.append(_spec(p, n, p.name))
        return out

    res = v6.run_unit("kk", files("a,b\n1,x\n2,x\n3,x\n", "a,b\n4,y\n5,y\n"), 1, run, {})
    assert [r["status"] for r in res] == ["SUCCESS", "SUCCESS"] and [r["rows_loaded"] for r in res] == [3, 2]
    assert c.run_psql("SELECT count(*) FROM bcs.kk", tuples_only=True) == "5"

    res = v6.run_unit("kk", files("a,b\n9,new\n", "a,b\n10,new\n"), 1, run, {})
    assert [r["status"] for r in res] == ["SUCCESS", "SUCCESS"]
    assert c.run_psql("SELECT string_agg(b, ',') FROM bcs.kk", tuples_only=True) == "new,new"       # replaced, not appended

    run_strict = dict(run, max_rejects=1)
    res = v6.run_unit("kk", files("a,b\n20,ok\n", "a,b\nnot-int,bad\n"), 1, run_strict, {})
    assert [r["status"] for r in res] == ["FAILED", "FAILED"] and "rolled back together" in res[0]["error"]
    assert c.run_psql("SELECT string_agg(b, ',') FROM bcs.kk", tuples_only=True) == "new,new"       # old snapshot kept
    assert c.run_psql("SELECT count(*) FROM sweep_ctl.vsam_load_log WHERE status = 'SUCCESS' AND target_schema = 'bcs'", tuples_only=True) == "4"   # no row for the failed attempt
    assert c.run_psql("SELECT count(*) FROM sweep_ctl.vsam_load_log WHERE status = 'FAILED'", tuples_only=True) == "2"


@pytest.mark.integration
def test_vsam_row_with_two_not_null_violations_is_one_rejected_row(pg_db, tmp_path):
    c.run_psql("CREATE SCHEMA IF NOT EXISTS bcs; CREATE TABLE bcs.kk (a int NOT NULL, b text NOT NULL)")
    p = tmp_path / "f.csv"
    p.write_text("a,b\n,\n2,x\n,y\n")
    res = v6.run_unit("kk", [_spec(p, 1, p.name)], 1, {"max_rejects": 0, "heads": {}, "replica": False}, {})
    assert res[0]["status"] == "SUCCESS", res[0]["error"]
    assert (res[0]["total_records"], res[0]["rows_loaded"], res[0]["rows_rejected"]) == (3, 1, 2)


# =============================================================== 7.0.0: a copybook / file column named like an audit column
def test_vsam_ddl_keeps_a_data_column_named_like_an_audit_column_as_the_canonical_column(caplog):
    from track_vsam.common_schema import build_table_ddl
    cols = [{"col_name": "ID", "sql_type": "integer"}, {"col_name": "CREATEDBY", "sql_type": "text"}, {"col_name": "createddate", "sql_type": "date"},
            {"col_name": "createdby_m", "sql_type": "text"}]
    pre, _ = build_table_ddl("bcs", "t", cols, ["id"])
    assert pre.count('"createdby"') == 1 and pre.count('"createddate"') == 1 and pre.count('"createdby_m"') == 1          # ONE column each: the canonical one
    assert '"createdby" character varying(40) NOT NULL DEFAULT SESSION_USER' in pre
    assert '"createddate" timestamp without time zone NOT NULL DEFAULT now()' in pre
    assert "createdby_m\" character varying(40) DEFAULT" in pre and "NOT NULL DEFAULT nullif" not in pre
    assert "clash" not in caplog.text and "skipping" not in caplog.text                                                  # the old warning is gone


def _aspec(path, i, name, raw_cols):
    s = _spec(path, i, name)
    s["raw_cols"] = list(raw_cols)
    s["columns_meta"] = [{"col_name": c, "sql_type": "text"} for c in raw_cols]
    return s


@pytest.mark.integration
def test_vsam_clash_columns_keep_data_null_gets_default_overlong_and_bad_dates_rejected_m_columns_discarded(pg_db, tmp_path):
    import engine.core.sweep_audit as au
    c.set_loader_tag(c.TAG_LOADER)
    c.run_psql("CREATE SCHEMA IF NOT EXISTS bcs; CREATE TABLE bcs.kk (a int PRIMARY KEY, b text);\n" + au.add_columns_sql("bcs", "kk"))
    p = tmp_path / "f.csv"
    p.write_text("a,b,createdby,createddate,createdby_m,createddate_m\n"
                 "1,x,SRC_USER,2020-01-15 10:30:00,EVIL,2001-01-01 00:00:00\n"
                 "2,y,,,EVIL,2001-01-01 00:00:00\n"
                 f"3,z,{'Q' * 41},2020-01-15,EVIL,2001-01-01 00:00:00\n"
                 "4,w,OK,not-a-date,EVIL,2001-01-01 00:00:00\n")
    res = v6.run_unit("kk", [_aspec(p, 1, p.name, ["a", "b", "createdby", "createddate", "createdby_m", "createddate_m"])], 1,
                      {"max_rejects": 0, "heads": {}, "replica": False}, {})
    assert res[0]["status"] == "SUCCESS", res[0]["error"]
    assert (res[0]["total_records"], res[0]["rows_loaded"], res[0]["rows_rejected"]) == (4, 2, 2)
    q = lambda sql: c.run_psql(sql, tuples_only=True)
    assert q("SELECT createdby || '|' || createddate::text FROM bcs.kk WHERE a = 1") == "SRC_USER|2020-01-15 10:30:00"       # the data is kept
    assert q("SELECT createdby = SESSION_USER AND createddate = modifieddate FROM bcs.kk WHERE a = 2") == "t"                   # NULL -> default, both from one now()
    assert q("SELECT count(*) FROM bcs.kk WHERE a IN (3, 4)") == "0"                                                           # overlong / unparseable: rejected
    assert q("SELECT string_agg(DISTINCT reason, ',') FROM sweep_ctl.load_rejects WHERE target_table = 'kk'") == "AUDIT_VALUE_TOO_LONG,BAD_VALUE"
    assert q("SELECT count(*) FROM bcs.kk WHERE createdby_m = 'dcc_migration' AND createddate_m > now() - interval '1 hour'") == "2"       # _m source values discarded
    # an existing row: only modifiedby / modifieddate move
    before = q("SELECT createdby || createddate::text || createddate_m::text || createdby_m FROM bcs.kk WHERE a = 1")
    p2 = tmp_path / "g.csv"
    p2.write_text("a,b,createdby,createddate\n1,CHANGED,OTHER,2030-01-01 00:00:00\n")
    res = v6.run_unit("kk", [_aspec(p2, 1, p2.name, ["a", "b", "createdby", "createddate"])], 1, {"max_rejects": 0, "heads": {}, "replica": False}, {})
    assert res[0]["status"] == "SUCCESS", res[0]["error"]
    assert q("SELECT createdby || createddate::text || createddate_m::text || createdby_m FROM bcs.kk WHERE a = 1") == before
    assert q("SELECT b || '|' || (modifiedby = SESSION_USER)::text FROM bcs.kk WHERE a = 1") == "CHANGED|true"


# ================================================================ 7.1.0: cluster staging of a VSAM load group
@pytest.mark.integration
def test_the_vsam_staging_threshold_uses_the_sum_of_the_files_of_the_group(pg_db):
    specs = [{"size_mb": 150.0}, {"size_mb": 150.0}]
    assert v6.unit_staging(specs, {"staging": "auto", "staging_min_mb": 256})[0].cluster                 # 300 MB >= 256 MB although each file is smaller
    assert not v6.unit_staging([{"size_mb": 150.0}], {"staging": "auto", "staging_min_mb": 256})[0].cluster
    st, why = v6.unit_staging(specs, {"staging": "auto", "staging_min_mb": 256})
    assert why == "staging: cluster because 300 MB >= 256 MB"
    assert not v6.unit_staging(specs, {"staging": "temp"})[0].cluster and v6.unit_staging([{"size_mb": 1}], {"staging": "cluster"})[0].cluster


@pytest.mark.integration
def test_the_vsam_cluster_script_runs_and_leaves_nothing_in_sweep_stage(pg_db, tmp_path):
    import engine.pipeline.sweep_loadpipe as lp
    c.run_psql("CREATE SCHEMA bcs; CREATE TABLE bcs.t (id int PRIMARY KEY, v text);")
    unit = _unit(["id"])
    unit["stage"] = lp.StageNames("cluster", "vsam0001")
    (tmp_path / "f.csv").write_text("id,v\n1,a\n2,b\n")
    unit["files"][0]["stream_cmd"] = f"cat {tmp_path / 'f.csv'}"
    unit["cols"] = {"id": {"type": "integer", "notnull": True, "hasdef": False, "identity": "", "generated": ""},
                    "v": {"type": "text", "notnull": False, "hasdef": False, "identity": "", "generated": ""}}
    unit["layer"], unit["run_id"] = "bronze", "t1"
    res = c.run_psql_script(build_unit_script(unit))
    assert res.returncode == 0, res.stderr
    assert c.run_psql("SELECT count(*) FROM bcs.t", tuples_only=True) == "2"
    assert c.run_psql("SELECT count(*) FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace WHERE n.nspname = 'sweep_stage' AND c.relkind IN ('r', 'p')",
                      tuples_only=True) == "0"


# ================================================================ 7.2.0: type-aware conversion of the file columns (the standard)
from track_vsam.vsam_06_pipeline import date_norm_sql, value_exprs  # noqa: E402


def _convert(pg_type, values, fmt=None):
    """[(value, 'BAD' | cast text | 'NULL')] of the Step 06 expressions run by PostgreSQL."""
    valid, cast = value_exprs("v", pg_type, fmt=fmt)
    rows = ",".join("(NULL)" if v is None else "(" + c.lit(v) + ")" for v in values)
    sql = ("SELECT string_agg(coalesce(v, '~NULL~') || '=>' || CASE WHEN " + (f"({valid}) IS FALSE" if valid else "false") + " THEN 'BAD' ELSE coalesce((" + cast
           + ")::text, 'NULL') END, '|' ORDER BY ord) FROM (SELECT row_number() OVER () AS ord, v FROM (VALUES " + rows + ") t(v)) x")
    out = c.run_psql(sql, tuples_only=True, unaligned=True)
    return [tuple(p.split("=>", 1)) for p in out.split("|")]


@pytest.mark.integration
def test_every_date_format_is_parsed_explicitly_sentinels_are_null_and_an_invalid_date_is_bad(pg_db):
    got = dict(_convert("timestamp without time zone", ["20240315", "2024-03-15", "2024_03_15", "03/15/2024", "00000000", "99999999", "0000-00-00", "9999-99-99", "0000_00_00", "9999_99_99",
                                 "9999-99-99 99:99:99", "20241345", "abc", "20230229", "20240229", "  20240315  ", ""]))
    assert [got[k] for k in ("20240315", "2024-03-15", "2024_03_15", "03/15/2024", "20240229", "  20240315  ")] == ["2024-03-15 00:00:00"] * 4 + ["2024-02-29 00:00:00", "2024-03-15 00:00:00"]
    assert all(got[k] == "NULL" for k in ("00000000", "99999999", "0000-00-00", "9999-99-99", "0000_00_00", "9999_99_99", "9999-99-99 99:99:99", ""))
    assert got["20241345"] == "BAD" and got["abc"] == "BAD" and got["20230229"] == "BAD"


@pytest.mark.integration
def test_timestamp_formats_and_their_sentinels(pg_db):
    got = dict(_convert("timestamp without time zone", ["20240315123045", "2024-03-15 10:11:12", "2024-03-15T10:11:12", "2024-03-15 10:11:12.123456", "20240315", "2024_03_15",
                                                       "00000000000000", "99999999999999", "0000-00-00 00:00:00", "9999-99-99 99:99:99", "20240315256099", "xyz"]))
    assert got["20240315123045"] == "2024-03-15 12:30:45" and got["2024-03-15 10:11:12"] == "2024-03-15 10:11:12" and got["2024-03-15T10:11:12"] == "2024-03-15 10:11:12"
    assert got["2024-03-15 10:11:12.123456"] == "2024-03-15 10:11:12.123456" and got["20240315"] == "2024-03-15 00:00:00" and got["2024_03_15"] == "2024-03-15 00:00:00"
    assert all(got[k] == "NULL" for k in ("00000000000000", "99999999999999", "0000-00-00 00:00:00", "9999-99-99 99:99:99"))
    assert got["20240315256099"] == "BAD" and got["xyz"] == "BAD"


@pytest.mark.integration
def test_varchar_is_rtrimmed_char_is_a_plain_cast_bytea_is_decoded_numbers_are_plain_casts(pg_db):
    vc = dict(_convert("character varying(5)", ["ab   ", "  ab", "abcdefg", "", "     "]))
    assert vc["ab   "] == "ab" and vc["  ab"] == "  ab" and vc["abcdefg"] == "BAD" and vc[""] == "NULL" and vc["     "] == "NULL"      # trailing spaces only; leading are kept
    ch = dict(_convert("character(5)", ["ab", "abcde", "     ", "abcdef"]))
    assert ch["ab"] == "ab" and ch["abcde"] == "abcde" and ch["     "] == "NULL" and ch["abcdef"] == "BAD"
    by = dict(_convert("bytea", ["0A1B", "0xFF00", "abc", "ZZ", ""]))
    assert by["0A1B"] == "\\x0a1b" and by["0xFF00"] == "\\xff00" and by["abc"] == "BAD" and by["ZZ"] == "BAD" and by[""] == "NULL"        # decoded, not cast
    assert dict(_convert("smallint", ["12", "-5", "32768", "x"])) == {"12": "12", "-5": "-5", "32768": "BAD", "x": "BAD"}
    assert dict(_convert("numeric(9,2)", ["x", "12.5 ", "1234567890"])) == {"x": "BAD", "12.5 ": "12.50", "1234567890": "BAD"}
    assert dict(_convert("integer", ["2147483647", "2147483648"])) == {"2147483647": "2147483647", "2147483648": "BAD"}
    assert dict(_convert("bigint", ["3000000000"])) == {"3000000000": "3000000000"}


def test_the_audit_columns_keep_the_plain_rules_and_unbounded_text_is_not_validated():
    valid, cast = value_exprs('r."createddate"', "timestamp without time zone", audit=True)
    assert "pg_input_is_valid(NULLIF(btrim(" in valid and "CASE WHEN" not in valid and cast.startswith("NULLIF(btrim(")      # no date normalisation for the six audit names
    assert value_exprs('r."t"', "text")[0] is None and value_exprs('r."t"', "character varying")[0] is None                 # the text shortcut: unbounded only
    assert value_exprs('r."t"', "character varying(10)")[0] and value_exprs('r."t"', "character(10)")[0]                      # bounded ones are validated (length)
    assert "0{1,14}|9{1,14}" in date_norm_sql("v") and "\\d{8}" in date_norm_sql("v") and "\\d{14}" in date_norm_sql("v")


@pytest.mark.integration
def test_a_typed_file_loads_through_the_unit_script_with_bad_values_rejected_per_row(pg_db, tmp_path):
    import engine.pipeline.sweep_loadpipe as lp
    c.run_psql("CREATE SCHEMA bcs; CREATE TABLE bcs.typed (id int PRIMARY KEY, code char(2), name varchar(6), born date, seen timestamp, amt smallint, raw bytea);")
    (tmp_path / "f.csv").write_text("id,code,name,born,seen,amt,raw\n1,AB,ann   ,20240315,20240315123045,12,0A1B\n2,CD,bob,9999-99-99,00000000000000,7,\n"
                                    "3,EF,carl,20241345,20240315000000,5,FF\n4,GH,dee,2024_03_15,2024-03-15 01:02:03,40000,\n")
    cols = {k: {"type": t, "notnull": False, "hasdef": False, "identity": "", "generated": ""} for k, t in
            (("id", "integer"), ("code", "character(2)"), ("name", "character varying(6)"), ("born", "date"), ("seen", "timestamp without time zone"),
             ("amt", "smallint"), ("raw", "bytea"))}
    cols["id"]["notnull"] = True
    unit = _unit(["id"])
    unit["cols"], unit["table"], unit["layer"], unit["run_id"] = cols, "typed", "bronze", "t1"
    unit["stage"] = lp.StageNames("temp")
    f = unit["files"][0]
    f.update(raw_cols=list(cols), present=list(cols), stream_cmd=f"cat {tmp_path / 'f.csv'}")
    res = c.run_psql_script(build_unit_script(unit))
    assert res.returncode == 0, res.stderr
    assert c.run_psql("SELECT string_agg(id || ':' || code || ':' || name || ':' || coalesce(born::text, 'N') || ':' || coalesce(seen::text, 'N') || ':' || amt || ':' || "
                      "coalesce(raw::text, 'N'), ' ' ORDER BY id) FROM bcs.typed", tuples_only=True) == \
        "1:AB:ann:2024-03-15:2024-03-15 12:30:45:12:\\x0a1b 2:CD:bob:N:N:7:N"
    rej = c.run_psql("SELECT string_agg(row_no || ':' || reason || ':' || detail, ' | ' ORDER BY row_no) FROM sweep_ctl.load_rejects WHERE target_table = 'typed'", tuples_only=True)
    assert "3:BAD_VALUE:born = '20241345'" in rej and "4:BAD_VALUE:amt = '40000'" in rej


@pytest.mark.integration
def test_7_3_0_each_column_format_is_parsed_strictly_sentinels_null_other_shapes_bad(pg_db):
    ts = "timestamp without time zone"
    cy = dict(_convert(ts, ["1240315", "0990101", "1230230", "2240315", "0000000", "9999999", "20240315"], fmt="CYYMMDD"))
    assert cy["1240315"] == "2024-03-15 00:00:00" and cy["0990101"] == "1999-01-01 00:00:00"          # C=1 -> 20YY, C=0 -> 19YY
    assert cy["1230230"] == "BAD" and cy["2240315"] == "BAD" and cy["20240315"] == "BAD" and cy["0000000"] == "NULL" and cy["9999999"] == "NULL"
    jl = dict(_convert(ts, ["2024060", "2024366", "2023366", "2024000", "2024367", "0000000", "2024-03-15"], fmt="YYYYDDD"))
    assert jl["2024060"] == "2024-02-29 00:00:00" and jl["2024366"] == "2024-12-31 00:00:00" and jl["0000000"] == "NULL"
    assert jl["2023366"] == "BAD" and jl["2024000"] == "BAD" and jl["2024367"] == "BAD" and jl["2024-03-15"] == "BAD"      # a 7-digit value is never passed through as-is
    yy = dict(_convert(ts, ["991231", "240229", "000000", "999999", "230229"], fmt="YYMMDD"))
    assert yy["991231"] == "1999-12-31 00:00:00" and yy["240229"] == "2024-02-29 00:00:00" and yy["000000"] == "NULL" and yy["999999"] == "NULL" and yy["230229"] == "BAD"
    assert dict(_convert(ts, ["2024/03/15", "2024-03-15"], fmt="YYYY/MM/DD")) == {"2024/03/15": "2024-03-15 00:00:00", "2024-03-15": "BAD"}
    assert dict(_convert(ts, ["20240315", "2024031"], fmt="YYYYMMDD")) == {"20240315": "2024-03-15 00:00:00", "2024031": "BAD"}
    assert dict(_convert(ts, ["1234567"]))["1234567"] == "BAD"                                          # no format known: all-digit values that are no date are bad
