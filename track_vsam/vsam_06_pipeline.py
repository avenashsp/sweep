#!/usr/bin/env python3
"""
track_vsam/vsam_06_pipeline.py - SQL pipeline of the VSAM Step 06 loader.

Same workflow as the Oracle track (see track_oracle/oracle_06_pipeline.py): temp tables, bulk \\copy, set-based
validation, ONE transaction per unit of work.

A unit is one file of a keyed table, or ALL files of one table without a primary key (they replace the table
together, so they share one transaction and one connection):

    BEGIN
      \\copy every file into an all-text temp table (columns named after the table columns, via the Step 02 map)
      rows are routed to a destination schema from the korg column (last 3 digits -> active schema, else bcs)
      keyed tables:  ALL_NULL / PK_BLANK / PK_SENTINEL rows are rejected
      every table:   BAD_VALUE (pg_input_is_valid), NOT_NULL
      typed temp table, duplicates inside the file on the key (last row wins, DUP_IN_FILE)
      keyed:    INSERT ... ON CONFLICT (key) DO UPDATE ... WHERE (target) IS DISTINCT FROM (file)
      keyless:  TRUNCATE the destination tables, INSERT the new snapshot
      row-count check: read = inserted + updated + unchanged + rejected + duplicates, else roll back
      rejected rows -> sweep_ctl.load_rejects, vsam_load_log rows (with the S3 metadata), COMMIT
    END
"""
import engine.core.sweep_audit as sweep_audit
from engine.core.sweep_common import VSAM_LOAD_LOG_TABLE, lit, q
from engine.pipeline.sweep_delta import capture_setup_sql, capture_spec, registry_sql
from engine.pipeline.sweep_loadpipe import (MAX_DUP_ROWS_PRINTED, StageNames, MAX_REJECT_ROWS_PRINTED, REJECT_TABLE, TEXT_TYPES, history_insert_sql,
                            sequence_sql, upsert_statements)
from engine.pipeline.sweep_s3meta import meta_sql_values

WS = "E' \\t\\r\\n'"          # SQL constant holding the whitespace characters that are trimmed

HELPERS = """
CREATE FUNCTION pg_temp.sw_blank(t text) RETURNS boolean LANGUAGE sql IMMUTABLE AS
  $f$ SELECT t IS NULL OR lower(btrim(t, @WS@)) IN ('', 'nan', 'none', 'null') $f$;
CREATE FUNCTION pg_temp.sw_nines(t text) RETURNS boolean LANGUAGE sql IMMUTABLE AS
  $f$ SELECT btrim(t, @WS@) ~ '^9+$' OR btrim(t, @WS@) ~ '^9{4}[-_]9{2}[-_]9{2}$' $f$;
CREATE FUNCTION pg_temp.sw_sent(t text) RETURNS boolean LANGUAGE sql IMMUTABLE AS
  $f$ SELECT pg_temp.sw_blank(t) OR pg_temp.sw_nines(t) OR btrim(t, @WS@) ~ '^0+$' OR btrim(t, @WS@) ~ '^0{4}[-_]0{2}[-_]0{2}$' $f$;
CREATE FUNCTION pg_temp.sw_last3(t text) RETURNS text LANGUAGE sql IMMUTABLE AS
  $f$ SELECT CASE WHEN length(d) >= 3 THEN right(d, 3) ELSE lpad(d, 3, '0') END FROM (SELECT (regexp_match(split_part(btrim(t, @WS@), '.', 1), '(\\d+)\\D*$'))[1] AS d) x $f$;
""".replace("@WS@", WS)


def _is_text(type_name):
    """Unbounded text / character varying: no validation. Bounded character varying(n) / character(n) are NOT text here: their length is validated."""
    return type_name in TEXT_TYPES


# -----------------------------------------------------------------------------
# type-aware conversion of a file column (7.2.0 standard; the formats and sentinels mirror track_vsam/common_types.py)
# -----------------------------------------------------------------------------
_INVALID = "'~invalid~' || "          # marker prefix: the value is NOT a date of the expected format, so the validation rejects it (BAD_VALUE)
_RE = {                              # format -> (postgres regex, SQL building the ISO text from the value @V@); every branch is error-free (no cast that can raise)
    "YYYYMMDD": (r"^\d{8}$", "substr(@V@, 1, 4) || '-' || substr(@V@, 5, 2) || '-' || substr(@V@, 7, 2)"),
    "YYYY-MM-DD": (r"^\d{4}-\d{2}-\d{2}$", "@V@"),
    "YYYY_MM_DD": (r"^\d{4}_\d{2}_\d{2}$", "replace(@V@, '_', '-')"),
    "YYYY/MM/DD": (r"^\d{4}/\d{2}/\d{2}$", "replace(@V@, '/', '-')"),
    "MM/DD/YYYY": (r"^\d{2}/\d{2}/\d{4}$", "substr(@V@, 7, 4) || '-' || substr(@V@, 1, 2) || '-' || substr(@V@, 4, 2)"),
    "YYYYMMDDHHMMSS": (r"^\d{14}$", "substr(@V@, 1, 4) || '-' || substr(@V@, 5, 2) || '-' || substr(@V@, 7, 2) || ' ' || substr(@V@, 9, 2) || ':' || "
                                    "substr(@V@, 11, 2) || ':' || substr(@V@, 13, 2)"),
    "YYYY-MM-DD HH:MM:SS": (r"^\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}(\.\d{1,6})?$", "@V@"),
    "YYYY-MM-DDTHH:MM:SS": (r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(\.\d{1,6})?$", "replace(@V@, 'T', ' ')"),
    "CYYMMDD": (r"^[01]\d{6}$", "(1900 + 100 * substr(@V@, 1, 1)::int + substr(@V@, 2, 2)::int)::text || '-' || substr(@V@, 4, 2) || '-' || substr(@V@, 6, 2)"),
    "YYMMDD": (r"^\d{6}$", "(CASE WHEN substr(@V@, 1, 2)::int < @PIVOT@ THEN 2000 ELSE 1900 END + substr(@V@, 1, 2)::int)::text || '-' || "
                            "substr(@V@, 3, 2) || '-' || substr(@V@, 5, 2)"),
}
_JULIAN = r"^(19\d\d|20\d\d|21\d\d|2200)(00[1-9]|0[1-9]\d|[12]\d\d|3[0-5]\d|36[0-6])$"
_JULIAN_SQL = ("CASE WHEN extract(year FROM make_date(substr(@V@, 1, 4)::int, 1, 1) + (substr(@V@, 5, 3)::int - 1)) = substr(@V@, 1, 4)::int "
               "THEN to_char(make_date(substr(@V@, 1, 4)::int, 1, 1) + (substr(@V@, 5, 3)::int - 1), 'YYYY-MM-DD') ELSE '~invalid~' || @V@ END")
_GENERIC = ("YYYYMMDD", "YYYY_MM_DD", "YYYY/MM/DD", "MM/DD/YYYY", "YYYYMMDDHHMMSS", "YYYY-MM-DDTHH:MM:SS")


def ts_norm_sql(v, fmt=None):
    """
    SQL (text) that turns the trimmed text value `v` into the ISO text PostgreSQL casts to `timestamp without time zone` (time 00:00:00 for a date).
    Sentinel dates (all 0s / all 9s, 0000-00-00, ...) -> NULL. With the column's format `fmt` (from the Step 03 profile) ONLY that format is parsed and
    anything else becomes '~invalid~' || value (rejected as BAD_VALUE). Without a format the plain formats are parsed and other all-digit values are
    refused (a 7-digit value must not be taken as YYYYDDD by accident); anything else is passed through and checked by PostgreSQL.
    """
    from track_vsam.common_types import SENTINEL_RE, YY_PIVOT
    head = f"CASE WHEN {v} IS NULL THEN NULL WHEN {v} ~ '{SENTINEL_RE.pattern}' THEN NULL"
    if fmt == "YYYYDDD":
        body = f" WHEN {v} ~ '{_JULIAN}' THEN {_JULIAN_SQL}"
    elif fmt in _RE:
        rx, expr = _RE[fmt]
        body = f" WHEN {v} ~ '{rx}' THEN {expr.replace('@PIVOT@', str(YY_PIVOT))}"
    else:
        body = "".join(f" WHEN {v} ~ '{_RE[n][0]}' THEN {_RE[n][1]}" for n in _GENERIC)
        body += f" WHEN {v} ~ '^\\d+$' THEN {_INVALID}{v}"
        return (head + body + f" ELSE {v} END").replace("@V@", v)
    return (head + body + f" ELSE {_INVALID}{v} END").replace("@V@", v)


def date_norm_sql(v, timestamp=True):
    """Kept for callers of the older name: every date type is a timestamp since 7.3.0."""
    return ts_norm_sql(v)


def value_exprs(col, pg_type, audit=False, fmt=None):
    """
    (valid, cast) SQL for the file column `col` (for example r."amount") loaded into a table column of format_type `pg_type`; `valid` is None when the
    value needs no validation. varchar(n): trailing spaces are removed (the standard says trim); char(n): the value is cast as it is (an all-blank value
    is NULL); date / timestamp: sentinels -> NULL, the formats parsed explicitly; bytea: hex digits decoded (a plain cast would be wrong); smallint /
    integer / bigint / numeric / real: a plain cast of the trimmed value. The six audit columns keep the plain rules.
    """
    t = (pg_type or "").lower()
    plain = f"NULLIF(btrim({col}, {WS}), '')"
    if audit:
        return (None if _is_text(pg_type) else f"pg_input_is_valid({plain}, {lit(pg_type)})"), f"{plain}::{pg_type}"
    if t.startswith("character varying("):
        v = f"NULLIF(rtrim({col}, {WS}), '')"
        return f"pg_input_is_valid({v}, {lit(pg_type)})", f"{v}::{pg_type}"
    if t.startswith("character("):
        v = f"CASE WHEN btrim({col}, {WS}) = '' THEN NULL ELSE {col} END"
        return f"pg_input_is_valid({v}, {lit(pg_type)})", f"({v})::{pg_type}"
    if t == "date" or t.startswith("timestamp"):
        norm = ts_norm_sql(plain, fmt)
        return f"pg_input_is_valid({norm}, {lit(pg_type)})", f"({norm})::{pg_type}"
    if t == "bytea":
        hx = f"regexp_replace({plain}, '^0[xX]', '')"
        return f"pg_input_is_valid('\\x' || {hx}, 'bytea')", f"decode({hx}, 'hex')"
    return (None if _is_text(pg_type) else f"pg_input_is_valid({plain}, {lit(pg_type)})"), f"{plain}::{pg_type}"


def dest_expr(route_col, alias="r"):
    """SQL expression for the destination schema of a raw row (last 3 digits of the korg value, else bcs)."""
    if not route_col:
        return "'bcs'"
    return (f"COALESCE((SELECT m.schema FROM _route m WHERE m.last3 = pg_temp.sw_last3({alias}.{q(route_col)})), 'bcs')")


def _reject_inserts(i, f, meta_cols, arbiter, keyed, S=None):
    """Statements that reject rows of file i: PK rules (keyed), BAD_VALUE, NOT_NULL. Returns (sql list, typed stage sql)."""
    out = []
    S = S or StageNames()
    raw = S.raw_i(i)
    dest = dest_expr(f["route_col"])
    if keyed:
        all_cols = [c for c in f["raw_cols"] if not c.startswith("_skip")]
        allsent = " AND ".join(f"pg_temp.sw_sent(r.{q(c)})" for c in all_cols) or "false"
        blank_any = " OR ".join(f"pg_temp.sw_blank(r.{q(c)})" for c in arbiter)
        nines_any = " OR ".join(f"pg_temp.sw_nines(r.{q(c)})" for c in arbiter)
        blank_detail = ", ".join(
            f"CASE WHEN pg_temp.sw_blank(r.{q(c)}) THEN {lit('PK column ' + c + ' is NULL / empty / blank')} END" for c in arbiter)
        nines_detail = ", ".join(
            f"CASE WHEN pg_temp.sw_nines(r.{q(c)}) THEN {lit('PK column ' + c + ' contains sentinel value ')} || btrim(r.{q(c)}) END"
            for c in arbiter)
        out.append(
            f"INSERT INTO _rej SELECT {i}, x._dest, x._row_no, x._reason, x._detail, "
            f"to_jsonb(x) - '_row_no' - '_reason' - '_detail' - '_dest' FROM ("
            f"SELECT r.*, {dest} AS _dest, "
            f"CASE WHEN {allsent} THEN 'ALL_NULL' WHEN {blank_any} THEN 'PK_BLANK' WHEN {nines_any} THEN 'PK_SENTINEL' END AS _reason, "
            f"CASE WHEN {allsent} THEN 'All columns of the record are empty, blank or placeholder (0s / 9s) values' "
            f"WHEN {blank_any} THEN array_to_string(ARRAY[{blank_detail}], '; ') "
            f"WHEN {nines_any} THEN array_to_string(ARRAY[{nines_detail}], '; ') END AS _detail "
            f"FROM {raw} r) x WHERE x._reason IS NOT NULL;\n")

    defaults = f.get("defaults") or {}
    audit_names = set(sweep_audit.AUDIT_SET)
    dfmt = f.get("date_formats") or {}
    tests_l = []
    for c in f["present"]:
        if c in defaults or c in sweep_audit.MAX_LENGTH:           # createdby / modifiedby: their own reason below
            continue
        valid, _cast = value_exprs(f"r.{q(c)}", meta_cols[c]["type"], audit=c in audit_names, fmt=dfmt.get(c))
        if valid:
            tests_l.append(f"CASE WHEN NOT {valid} THEN {lit(c + ' = ')} || quote_literal(left(r.{q(c)}, 100)) END")
    if tests_l:
        tests = ", ".join(tests_l)
        out.append(
            f"INSERT INTO _rej SELECT {i}, x._dest, x._row_no, 'BAD_VALUE', array_to_string(x.bad, '; '), "
            f"to_jsonb(x) - '_row_no' - 'bad' - '_dest' FROM ("
            f"SELECT r.*, {dest} AS _dest, array_remove(ARRAY[{tests}], NULL) AS bad FROM {raw} r "
            f"WHERE NOT EXISTS (SELECT 1 FROM _rej b WHERE b.f = {i} AND b.row_no = r._row_no)) x WHERE cardinality(x.bad) > 0;\n")

    longs = [c for c in sweep_audit.MAX_LENGTH if c in f["present"] and c in meta_cols and c not in defaults]
    if longs:                                    # a createdby / modifiedby value from the source longer than varchar(40): REJECTED, never truncated
        tests = ", ".join(f"CASE WHEN char_length(btrim(r.{q(c)}, {WS})) > {sweep_audit.MAX_LENGTH[c]} THEN {lit(c + ' has ')} || "
                          f"char_length(btrim(r.{q(c)}, {WS})) || {lit(' characters, the limit is ' + str(sweep_audit.MAX_LENGTH[c]) + ' (never truncated)')} END"
                          for c in longs)
        out.append(
            f"INSERT INTO _rej SELECT {i}, x._dest, x._row_no, {lit(sweep_audit.REJECT_TOO_LONG)}, array_to_string(x.bad, '; '), "
            f"to_jsonb(x) - '_row_no' - 'bad' - '_dest' FROM ("
            f"SELECT r.*, {dest} AS _dest, array_remove(ARRAY[{tests}], NULL) AS bad FROM {raw} r "
            f"WHERE NOT EXISTS (SELECT 1 FROM _rej b WHERE b.f = {i} AND b.row_no = r._row_no)) x WHERE cardinality(x.bad) > 0;\n")

    sel = ", ".join((f"({defaults[c]})::{meta_cols[c]['type']} AS {q(c)}" if c in defaults else
                     f"{value_exprs(f'r.{q(c)}', meta_cols[c]['type'], audit=c in audit_names, fmt=dfmt.get(c))[1]} AS {q(c)}") for c in f["present"])
    stage = (f"{S.create_as(S.s_i(i))} SELECT r._row_no, {dest} AS _dest, {sel} FROM {raw} r "
             f"WHERE NOT EXISTS (SELECT 1 FROM _rej b WHERE b.f = {i} AND b.row_no = r._row_no);\nDROP TABLE {raw};\n")
    return out, stage


def build_unit_script(unit):
    """
    unit: {table, files, dests, cols (live column meta), arbiter (list, [] = keyless), route [(last3, schema)],
           max_rejects, replica (bool), keyless_replace (bool)}
    file: {i, uri, name, stream_cmd, raw_cols, present, route_col, header, delim_sql, quote_sql, size_bytes,
           s3_meta, snapshot_msg, worker_id}
    """
    table, files, dests, cols = unit["table"], unit["files"], unit["dests"], unit["cols"]
    S = unit.get("stage") or StageNames()            # TEMP staging tables (default) or UNLOGGED tables in sweep_stage (cluster volume)
    arbiter = unit["arbiter"]
    keyed = bool(arbiter)
    s = []
    add = s.append
    add("\\set ON_ERROR_STOP on\n\\pset tuples_only on\n\\pset format unaligned\nBEGIN;\n")
    if unit.get("replica"):
        add("SET LOCAL session_replication_role = replica;\n")
    add(HELPERS)
    add("CREATE TEMP TABLE _c (k text PRIMARY KEY, n bigint NOT NULL DEFAULT 0) ON COMMIT DROP;\n"
        "CREATE TEMP TABLE _rej (f int, dest text, row_no bigint, reason text, detail text, row_data jsonb) ON COMMIT DROP;\n"
        "CREATE INDEX ON _rej (f, row_no);\n"
        "CREATE TEMP TABLE _route (last3 text PRIMARY KEY, schema text NOT NULL) ON COMMIT DROP;\n")
    if unit["route"]:
        add("INSERT INTO _route VALUES " + ", ".join(f"({lit(a)}, {lit(b)})" for a, b in unit["route"]) + ";\n")

    for f in files:
        i = f["i"]
        raw_defs = ", ".join(f"{q(c)} text" for c in f["raw_cols"])
        col_list = ", ".join(q(c) for c in f["raw_cols"])
        add(S.create_table(S.raw_i(i), f"_row_no bigint GENERATED ALWAYS AS IDENTITY, {raw_defs}"))
        add(f"\\copy {S.raw_i(i)} ({col_list}) FROM PROGRAM '{f['stream_cmd']}' WITH (FORMAT csv, HEADER {'true' if f['header'] else 'false'}, "
            f"DELIMITER {f['delim_sql']}{f['quote_sql']}, ENCODING '{unit['encoding']}');\n")
        add(f"INSERT INTO _c SELECT 'raw|{i}', count(*) FROM {S.raw_i(i)};\n")
        stmts, stage = _reject_inserts(i, f, cols, arbiter, keyed, S)
        for st in stmts:
            add(st)
        add(stage)
        nn = [c for c in f["present"] if cols[c]["notnull"] and c not in arbiter and c not in sweep_audit.AUDIT_SET]     # a NULL audit value gets its default
        if nn:
            tests = ", ".join(f"CASE WHEN s.{q(c)} IS NULL THEN {lit(c)} END" for c in nn)
            add(f"INSERT INTO _rej SELECT {i}, s._dest, s._row_no, 'NOT_NULL', col, to_jsonb(s) - '_row_no' - '_dest' "
                f"FROM {S.s_i(i)} s CROSS JOIN LATERAL unnest(array_remove(ARRAY[{tests}], NULL)) AS col;\n"
                f"DELETE FROM {S.s_i(i)} s WHERE EXISTS (SELECT 1 FROM _rej r WHERE r.f = {i} AND r.row_no = s._row_no);\n")
        if keyed:
            kc = ", ".join(q(c) for c in arbiter)
            add(f"WITH d AS (DELETE FROM {S.s_i(i)} s USING (SELECT _row_no FROM (SELECT _row_no, row_number() OVER "
                f"(PARTITION BY _dest, {kc} ORDER BY _row_no DESC) AS rn FROM {S.s_i(i)}) w WHERE rn > 1) l "
                f"WHERE s._row_no = l._row_no RETURNING s._row_no, s._dest, to_jsonb(s) - '_row_no' - '_dest' AS js) "
                f"INSERT INTO _rej SELECT {i}, _dest, _row_no, 'DUP_IN_FILE', {lit('key (' + ','.join(arbiter) + ')')}, js FROM d;\n")
        add(f"INSERT INTO _c SELECT 'rejected|{i}', count(DISTINCT row_no) FROM _rej WHERE f = {i} AND reason <> 'DUP_IN_FILE';\n"
            f"INSERT INTO _c SELECT 'dup|{i}', count(DISTINCT row_no) FROM _rej WHERE f = {i} AND reason = 'DUP_IN_FILE';\n")
        for d in dests:
            add(f"INSERT INTO _c SELECT 'staged|{i}|{d}', count(*) FROM {S.s_i(i)} WHERE _dest = {lit(d)};\n")

    # report what was found (echoed even when the unit then fails), then the reject limit
    add("SELECT '@@COUNTS@@' || json_object_agg(k, n) FROM _c;\n"
        "SELECT '@@REJ_SUMMARY@@' || json_build_object('f', f, 'reason', reason, 'detail', d, 'n', n) FROM "
        "(SELECT f, reason, min(detail) AS d, count(*) AS n FROM _rej GROUP BY f, reason ORDER BY f, n DESC LIMIT 2000) g;\n"
        "SELECT '@@REJ_ROW@@' || json_build_object('f', f, 'dest', dest, 'row_no', row_no, 'reason', reason, 'detail', detail, "
        "'row', row_data) FROM (SELECT *, row_number() OVER (PARTITION BY f ORDER BY row_no) AS rn FROM _rej "
        f"WHERE reason <> 'DUP_IN_FILE') a WHERE rn <= {MAX_REJECT_ROWS_PRINTED};\n"
        "SELECT '@@REJ_ROW@@' || json_build_object('f', f, 'dest', dest, 'row_no', row_no, 'reason', reason, 'detail', detail, "
        "'row', row_data) FROM (SELECT *, row_number() OVER (PARTITION BY f ORDER BY row_no) AS rn FROM _rej "
        f"WHERE reason = 'DUP_IN_FILE') a WHERE rn <= {MAX_DUP_ROWS_PRINTED};\n")
    limit = int(unit.get("max_rejects") or 0)
    if limit > 0:
        names = ", ".join(f"({f['i']}, {lit(f['name'])})" for f in files)
        add("DO $$ DECLARE r record; msg text; BEGIN "
            f"FOR r IN SELECT v.i, v.name, c.n FROM (VALUES {names}) AS v(i, name) "
            "JOIN _c c ON c.k = 'rejected|' || v.i LOOP "
            f"IF r.n >= {limit} THEN "
            "SELECT string_agg('record ' || row_no || ' ' || reason || ' ' || coalesce(detail, ''), '; ') INTO msg "
            "FROM (SELECT * FROM _rej WHERE f = r.i AND reason <> 'DUP_IN_FILE' ORDER BY row_no LIMIT 5) z; "
            f"RAISE EXCEPTION 'Too many rejected rows in %: % (limit {limit}). First: %', r.name, r.n, msg; END IF; END LOOP; END $$;\n")

    # apply. `capture` ({run_id, layer, full}): applied rows of a keyed single-file unit go to sweep_delta per destination schema;
    # a snapshot replace (keyless) and a multi-file unit are registered as a FULL copy (the promote hop copies the whole table).
    cap = unit.get("capture")
    sum_kind = lambda kind, d: (f"(SELECT coalesce(sum(n), 0) FROM _c WHERE split_part(k, '|', 1) = '{kind}' AND split_part(k, '|', 3) = {lit(d)})")
    delta_ok = bool(cap) and keyed and len(files) == 1
    if cap:
        for di, d in enumerate(dests):
            add(capture_setup_sql(d, table, cap.get("full", False) or not delta_ok, name=f"_cap{di}"))
    if keyed:
        a = {"cols": arbiter}
        for f in files:
            for di, d in enumerate(dests):
                spec = capture_spec(d, table, name=f"_cap{di}") if delta_ok else None
                for stmt in upsert_statements(f"{q(d)}.{q(table)}", f["present"], cols, a, set(f["present"]), False,
                                              stg=S.s_i(f["i"]), where=f"WHERE s._dest = {lit(d)}",
                                              sfx=f"|{f['i']}|{d}", existing=S.ex_i(f["i"]), existing_head=S.create_as(S.ex_i(f["i"])), capture=spec,
                                              no_update=set(f.get("defaults") or ()), audit=sweep_audit.TAG_LOADER):
                    add(stmt)
    else:
        for d in dests:       # snapshot replace: a destination that receives rows is emptied first
            add("DO $$ BEGIN IF (SELECT coalesce(sum(n), 0) FROM _c WHERE split_part(k, '|', 1) = 'staged' "
                f"AND split_part(k, '|', 3) = {lit(d)}) > 0 THEN TRUNCATE TABLE {q(d)}.{q(table)}; END IF; END $$;\n")
        for f in files:
            for d in dests:
                for stmt in upsert_statements(f"{q(d)}.{q(table)}", f["present"], cols, None, set(f["present"]), False,
                                              stg=S.s_i(f["i"]), where=f"WHERE s._dest = {lit(d)}", sfx=f"|{f['i']}|{d}", audit=sweep_audit.TAG_LOADER):
                    add(stmt)

    if cap:
        present = files[0]["present"] if files else []
        for di, d in enumerate(dests):
            add(registry_sql(d, table, cap["run_id"], ";".join(f["uri"] for f in files), present, cap.get("layer"),
                             sum_kind("inserted", d), sum_kind("updated", d), seq_sql=f"(SELECT seq FROM _cap{di})",
                             full_sql=f"(SELECT full_copy FROM _cap{di})", keep_delta=delta_ok))

    # nothing may disappear silently
    add("DO $$ DECLARE raw_n bigint; acc bigint; BEGIN "
        "SELECT sum(n) INTO raw_n FROM _c WHERE split_part(k, '|', 1) = 'raw'; "
        "SELECT sum(n) INTO acc FROM _c WHERE split_part(k, '|', 1) IN ('inserted', 'updated', 'unchanged', 'rejected', 'dup'); "
        "IF raw_n IS DISTINCT FROM acc THEN RAISE EXCEPTION 'Row count check failed: % rows read but % accounted for "
        "(inserted + updated + unchanged + rejected + duplicates)', raw_n, acc; END IF; END $$;\n"
        "SELECT '@@COUNTS@@' || json_object_agg(k, n) FROM _c;\n")

    # rejects + load_log rows (inside the transaction: they exist only if the data does)
    done_kinds = "('inserted', 'updated', 'unchanged')"
    for f in files:
        i, uri = f["i"], f["uri"]
        add(f"DELETE FROM {REJECT_TABLE} WHERE uri = {lit(uri)} AND target_table = {lit(table)};\n"
            f"INSERT INTO {REJECT_TABLE} (track, uri, target_schema, target_table, row_no, reason, detail, row_data, file_status) "
            f"SELECT 'vsam', {lit(uri)}, dest, {lit(table)}, row_no, reason, detail, row_data, 'LOADED' FROM "
            f"(SELECT * FROM _rej WHERE f = {i} AND reason <> 'DUP_IN_FILE' UNION ALL "
            f"(SELECT * FROM _rej WHERE f = {i} AND reason = 'DUP_IN_FILE' ORDER BY row_no LIMIT {MAX_REJECT_ROWS_PRINTED})) z;\n")
        lm, etag, sz = meta_sql_values(f["s3_meta"])
        add(f"DELETE FROM {VSAM_LOAD_LOG_TABLE} WHERE uri = {lit(uri)};\n"
            f"INSERT INTO {VSAM_LOAD_LOG_TABLE} (uri, target_schema, target_table, size_bytes, loaded_rows, seconds, worker_id, "
            f"status, message, s3_last_modified, s3_etag, s3_size, loaded_at) "
            f"SELECT {lit(uri)}, d, {lit(table)}, {int(f['size_bytes'])}, n, 0, {int(f['worker_id'])}, 'SUCCESS', "
            f"{lit(f['snapshot_msg'])}, {lm}, {etag}, {sz}, now() FROM ("
            f"SELECT d, n FROM (SELECT split_part(k, '|', 3) AS d, sum(n) AS n FROM _c WHERE split_part(k, '|', 1) IN {done_kinds} "
            f"AND split_part(k, '|', 2) = '{i}' GROUP BY 1) a WHERE n > 0 "
            f"UNION ALL SELECT 'bcs', 0 WHERE NOT EXISTS (SELECT 1 FROM _c WHERE split_part(k, '|', 1) IN {done_kinds} "
            f"AND split_part(k, '|', 2) = '{i}' AND n > 0)) z;\n")
        # load_history: one row per file and destination schema that received rows; the file-level counts (read, rejected,
        # duplicates) sit on the first destination that received rows (dests[0] when none did)
        tot = lambda d: "(" + " + ".join(f"COALESCE((SELECT n FROM _c WHERE k = {lit(f'{kind}|{i}|{d}')}), 0)"
                                         for kind in ("inserted", "updated", "unchanged")) + ")"
        for k, d in enumerate(dests):
            c = lambda kind: f"(SELECT n FROM _c WHERE k = {lit(f'{kind}|{i}|{d}')})"
            earlier = "".join(f" AND {tot(e)} = 0" for e in dests[:k])
            carries = f"({tot(d)} > 0{earlier})"
            none_at_all = "true" + "".join(f" AND {tot(e)} = 0" for e in dests)
            fc = lambda kind: f"(SELECT CASE WHEN {carries} OR ({none_at_all} AND {k} = 0) THEN n END FROM _c WHERE k = {lit(f'{kind}|{i}')})"
            add(history_insert_sql(
                "vsam", unit.get("layer") or "bronze", "s3", unit.get("run_id"), uri, d, table,
                read=fc("raw"), inserted=c("inserted"), updated=c("updated"), unchanged=c("unchanged"),
                rejected=fc("rejected"), dup=fc("dup"), s3_meta=f["s3_meta"],
                reset=not keyed and f is files[0],
                where=f"{tot(d)} > 0 OR ({none_at_all} AND {k} = 0)"))
    for d in dests:                          # explicit ids in the file: the identity / serial sequences follow max(column), in the same transaction
        add(sequence_sql(d, table, {"columns": unit["cols"]}))
    add(S.drop_sql())                        # cluster staging tables go before the commit (TEMP ones drop themselves)
    add("COMMIT;\n")
    return "".join(s)


def parse_counts(counts):
    """
    {'raw|1': 5, 'inserted|1|bcs': 3, ...} -> {file index: {raw, rejected, dup, by_dest: {dest: {inserted, updated,
    unchanged, staged}}}}
    """
    out = {}
    for k, n in counts.items():
        parts = k.split("|")
        kind, i = parts[0], int(parts[1])
        rec = out.setdefault(i, {"raw": 0, "rejected": 0, "dup": 0, "by_dest": {}})
        if kind in ("raw", "rejected", "dup"):
            rec[kind] = n
        elif len(parts) == 3:
            rec["by_dest"].setdefault(parts[2], {"inserted": 0, "updated": 0, "unchanged": 0, "staged": 0})[kind] = n
    return out
