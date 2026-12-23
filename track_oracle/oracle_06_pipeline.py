#!/usr/bin/env python3
"""
track_oracle/oracle_06_pipeline.py - SQL pipeline of the Oracle Step 06 loader (one transaction per file).

Every file takes the same path, whatever the table looks like (the source is a relational database, so its
rows can break the same rules everywhere):

    BEGIN
      triggers off for this transaction only (session_replication_role = replica, or DISABLE TRIGGER fallback)
      \\copy the file into an all-text staging table (identity column = record number)
      validate values with pg_input_is_valid (PostgreSQL 16+)           -> BAD_VALUE
      typed staging table WITHOUT NOT NULL / CHECK / defaults
      NOT NULL and CHECK constraints evaluated on the staged rows       -> NOT_NULL / CHECK
      foreign keys checked against the parent tables                    -> FK_MISSING
      duplicates inside the file on the primary key AND every alternate unique key (last row wins)
                                                                        -> DUP_IN_FILE (not a failure)
      rows that collide on an alternate key with a different existing row -> ALT_KEY_CONFLICT
      too many real rejects? -> the file fails and the whole transaction rolls back
      INSERT ... ON CONFLICT (primary or first unique key) DO UPDATE
      row-count check: read = inserted + updated + unchanged + rejected + duplicates, else roll back
      rejected rows -> sweep_ctl.load_rejects, load_log row, triggers back on, COMMIT
    END

Rejected rows never fail the file unless their number reaches `max_rejects` (default 0 = never).
`fast_bulk` is a direct COPY for an empty table without keys / CHECK / foreign keys (no bad-row isolation; NOT NULL and identity columns are fine).
Big files are staged in CHUNKS inside the same transaction (staged_prologue, staged_chunk per chunk, staged_epilogue). Chunking bounds memory and
sort work, NOT the disk use of TEMP staging tables: PostgreSQL deletes the file of a dropped / truncated temp table only at COMMIT, so the staging of
all chunks is on the instance's local disk at once. The big staging tables (_raw, _stg, _existing) therefore can be UNLOGGED tables in sweep_stage on
the cluster volume (StageNames in sweep_loadpipe; --staging auto|cluster|temp). The default (temp) script is byte-identical to the old one.
"""
import os

import engine.core.sweep_audit as sweep_audit
from engine.core.sweep_common import ORACLE_LOAD_LOG_TABLE, lit, q
from engine.pipeline.sweep_loadpipe import (  # re-exported: the Oracle loader and its tests import these from here
    MAX_DUP_ROWS_PRINTED, MAX_REJECT_ROWS_PRINTED, REJECT_TABLE, REJECT_TABLE_DDL, TEXT_TYPES, _cmp,
    ensure_reject_table, load_table_meta, parse_output, persist_failed_file_rejects, probe_trigger_mode, upsert_statements,
)
from engine.pipeline.sweep_loadpipe import StageNames
from engine.pipeline.sweep_delta import capture_setup_sql, capture_spec, registry_sql
from engine.pipeline.sweep_s3meta import meta_sql_values

__all__ = [
    "MAX_DUP_ROWS_PRINTED", "MAX_REJECT_ROWS_PRINTED", "REJECT_TABLE", "REJECT_TABLE_DDL", "TEXT_TYPES", "_cmp",
    "ensure_reject_table", "load_table_meta", "parse_output", "persist_failed_file_rejects", "probe_trigger_mode", "upsert_statements",
    "build_fast_script", "build_staged_script", "fast_bulk_blockers", "fast_baseline_sql", "FAST_ROWS", "has_constraints", "staged_prologue", "staged_chunk", "staged_epilogue",
    "staged_validate", "counts_echo", "rejects_echo", "max_rejects_sql", "mark_sql", "plan_notice_sql", "MARK_SQL", "probe_guard_begin_sql", "probe_guard_end_sql",
    "copy_from_stdin", "copy_from_program", "csum", "load_log_insert", "load_table_meta", "plan_load",
]

# -----------------------------------------------------------------------------
# Catalog metadata (cached per table by the caller)
# -----------------------------------------------------------------------------
def has_constraints(meta):
    return bool(meta["keys"] or meta["checks"] or meta["fks"]
                or any(c["notnull"] for c in meta["columns"].values()))


# -----------------------------------------------------------------------------
# Script builders
# -----------------------------------------------------------------------------
def _is_text(type_name):
    return type_name in TEXT_TYPES


ALT_KEY_TEMP_LIMIT_GB = int(os.getenv("SWEEP_ALT_KEY_TEMP_LIMIT_GB", "100") or 0)    # temp-file cap (GB) while the alternate-key check runs; 0 = no cap


def _temp_limit_sql(gb):
    """SQL that sets (gb > 0) or removes (gb = 0) the temp_file_limit of the transaction. Changing it needs a privilege some accounts lack on a managed
    service: the failure is swallowed (set the limit in the parameter group instead), it never fails the load."""
    val = f"'{int(gb) * 1024 * 1024}'" if gb > 0 else "'-1'"
    return ("DO $$ BEGIN PERFORM set_config('temp_file_limit', " + val + ", true); EXCEPTION WHEN OTHERS THEN NULL; END $$;\n")


def _trigger_off_on(schema, table, meta, mode):
    tgt = f"{q(schema)}.{q(table)}"
    if mode == "replica":
        return "SET LOCAL session_replication_role = replica;\n", ""
    off = "".join(f"ALTER TABLE {tgt} DISABLE TRIGGER {q(t)};\n" for t in meta["triggers"])
    on = "".join(f"ALTER TABLE {tgt} ENABLE TRIGGER {q(t)};\n" for t in meta["triggers"])
    return off, on


def plan_load(meta, header_cols):
    """Decides keys / validations for this file. Returns (plan, problem) - problem is a message or ''."""
    cols = meta["columns"]
    missing = [c for c in header_cols if c not in cols]
    if missing:
        return None, f"Columns in S3 file not found in table: {', '.join(missing[:5])}"
    generated = [c for c in header_cols if cols[c]["generated"]]
    if generated:
        return None, f"File contains generated column(s) that cannot be loaded: {', '.join(generated)}"
    absent_required = [n for n, c in cols.items()
                       if c["notnull"] and not c["hasdef"] and not c["identity"] and n not in header_cols]
    if absent_required:
        return None, ("NOT NULL column(s) without a default are absent from the file: "
                      + ", ".join(absent_required[:5]))
    present = set(header_cols)
    keys = [k for k in meta["keys"] if set(k["cols"]) <= present]
    arbiter = keys[0] if keys else None
    return {
        "present": present,
        "arbiter": arbiter,
        "alt_keys": [k for k in keys if k is not arbiter],
        "not_null": [c for c in header_cols if cols[c]["notnull"]],
        "checks": [c for c in meta["checks"] if set(c["cols"]) <= present],
        "skipped_checks": [c["name"] for c in meta["checks"] if not set(c["cols"]) <= present],
        "fks": [f for f in meta["fks"] if set(f["cols"]) <= present],
        "identity": any(cols[c]["identity"] for c in header_cols),
    }, ""


FAST_ROWS = ":n"                       # psql variable: the rows COPIED by the file (from ROW_COUNT, right after the \\copy)
FAST_WAS_EMPTY = ":'was_empty'"        # psql variable: 't' when the table held no row before the COPY (a cheap EXISTS probe, never a count)
FAST_HIST0 = ":hist0"                  # psql variable: the highest load_history id of the table when the transaction started


def fast_baseline_sql(schema, table):
    """
    rows_before of the ledger row of a fast-bulk load: 0 ONLY when the table was empty before the COPY and no other load of the table
    has committed its history row since this transaction started (two part files that start together on an empty table: only the first
    to commit holds the baseline); NULL = unknown (the table was not empty). Evaluated under the sequence lock, the table is never counted.
    """
    from engine.pipeline.sweep_loadpipe import HISTORY_TABLE
    return (f"CASE WHEN {FAST_WAS_EMPTY} = 't' AND NOT EXISTS (SELECT 1 FROM {HISTORY_TABLE} h WHERE h.target_schema = {lit(schema)} "
            f"AND h.target_table = {lit(table)} AND h.status = 'SUCCESS' AND h.id > {FAST_HIST0}) THEN 0 END")


def build_fast_script(schema, table, header_cols, stream_cmd, meta, trigger_mode, log_sql):
    """
    Direct COPY into a BARE table (no keys / FK / CHECK / index / trigger), empty or not, in one transaction. `log_sql` runs after the
    COPY and may use :n (rows copied by this file), :'was_empty' and :hist0.
    """
    from engine.pipeline.sweep_loadpipe import HISTORY_TABLE, sequence_sql
    tgt = f"{q(schema)}.{q(table)}"
    off, on = _trigger_off_on(schema, table, meta, trigger_mode)
    col_list = ", ".join(q(c) for c in header_cols)
    return (
        "\\set ON_ERROR_STOP on\nBEGIN;\n" + sweep_audit.assert_loader_sql() + off +
        f"SELECT NOT EXISTS (SELECT 1 FROM {tgt}) AS was_empty, COALESCE((SELECT max(id) FROM {HISTORY_TABLE} "
        f"WHERE target_schema = {lit(schema)} AND target_table = {lit(table)}), 0) AS hist0 \\gset\n"
        f"\\copy {tgt} ({col_list}) FROM PROGRAM '{stream_cmd}' WITH (FORMAT csv, HEADER true, ENCODING 'UTF8');\n"
        "\\set n :ROW_COUNT\n"
        + sequence_sql(schema, table, meta) + on + log_sql + "\nCOMMIT;\n")


def counts_echo(counters="_c"):
    """The @@COUNTS@@ line: every counter summed by name (the chunk suffix after `|` is dropped)."""
    return ("SELECT '@@COUNTS@@' || json_object_agg(kk, nn) FROM (SELECT split_part(k, '|', 1) AS kk, sum(n) AS nn "
            f"FROM {counters} WHERE split_part(k, '|', 1) <> 'lo' GROUP BY 1) x;\n")


def rejects_echo(rej="_rej"):
    """Reject summary and a sample of the rejected / duplicate rows, echoed to the client (even if the file then fails)."""
    return ("SELECT '@@REJ_BEGIN@@';\n"
            "SELECT '@@REJ_SUMMARY@@' || json_build_object('reason', reason, 'detail', detail, 'n', n) "
            f"FROM (SELECT reason, detail, count(*) AS n FROM {rej} GROUP BY 1, 2 ORDER BY 3 DESC LIMIT 200) g;\n"
            "SELECT '@@REJ_ROW@@' || json_build_object('row_no', row_no, 'reason', reason, 'detail', detail, 'row', row_data) "
            f"FROM (SELECT * FROM {rej} WHERE reason <> 'DUP_IN_FILE' ORDER BY row_no LIMIT {MAX_REJECT_ROWS_PRINTED}) a;\n"
            "SELECT '@@REJ_ROW@@' || json_build_object('row_no', row_no, 'reason', reason, 'detail', detail, 'row', row_data) "
            f"FROM (SELECT * FROM {rej} WHERE reason = 'DUP_IN_FILE' ORDER BY row_no LIMIT {MAX_DUP_ROWS_PRINTED}) a;\n")


def max_rejects_sql(max_rejects, counters="_c", rej="_rej"):
    """Fails the transaction when the rejected rows reach `max_rejects` (0 / None = never)."""
    if not (max_rejects and max_rejects > 0):
        return ""
    return ("DO $$ DECLARE nrej bigint; msg text; BEGIN "
            f"SELECT COALESCE(sum(c.n), 0) INTO nrej FROM {counters} c WHERE split_part(c.k, '|', 1) = 'rejected'; "
            f"IF nrej >= {int(max_rejects)} THEN "
            "SELECT string_agg('record ' || row_no || ' ' || reason || ' ' || coalesce(detail, ''), '; ') INTO msg "
            f"FROM (SELECT * FROM {rej} WHERE reason <> 'DUP_IN_FILE' ORDER BY row_no LIMIT 5) f; "
            f"RAISE EXCEPTION 'Too many rejected rows: % (limit {int(max_rejects)}). First: %', nrej, msg; END IF; END $$;\n")


COUNTS_ECHO = counts_echo()


def csum(kind):
    """SQL scalar: the counter `kind` summed over all chunks (a single pass has one unsuffixed counter; a chunked load `kind|<n>`)."""
    return f"(SELECT COALESCE(sum(n), 0) FROM _c WHERE split_part(k, '|', 1) = '{kind}')"


def probe_guard_begin_sql():
    """The statements that make the key probes that follow use the target's index: hash / merge joins and sequential scans off (transaction-local;
    a partition that looks empty or small to the planner must not be read in full for every staged row) and a cap on temporary files."""
    return "SET LOCAL enable_hashjoin = off;\nSET LOCAL enable_mergejoin = off;\nSET LOCAL enable_seqscan = off;\n" + _temp_limit_sql(ALT_KEY_TEMP_LIMIT_GB)


def probe_guard_end_sql():
    """Restores what probe_guard_begin_sql changed."""
    return "SET LOCAL enable_hashjoin TO DEFAULT;\nSET LOCAL enable_mergejoin TO DEFAULT;\nSET LOCAL enable_seqscan TO DEFAULT;\n" + _temp_limit_sql(0)


# Progress messages of a chunked / batched load: each `RAISE NOTICE '@@SWEEP@@ ...'` reaches the loader's log the moment it is raised
# (sweep_common.run_psql_script_stream), so a slow step shows which one it is and how long every step took.
MARK_SQL = (
    "CREATE FUNCTION pg_temp.sw_mark(label text) RETURNS void LANGUAGE plpgsql AS $f$ DECLARE t0 timestamptz := "
    "nullif(current_setting('sweep.mark', true), '')::timestamptz; BEGIN RAISE NOTICE '@@SWEEP@@ % (+% s)', label, "
    "round(extract(epoch FROM clock_timestamp() - coalesce(t0, clock_timestamp()))::numeric, 1); "
    "PERFORM set_config('sweep.mark', clock_timestamp()::text, true); END $f$;\n"
    "DO $$ BEGIN PERFORM set_config('sweep.mark', clock_timestamp()::text, true); END $$;\n")


def mark_sql(label):
    return f"DO $$ BEGIN PERFORM pg_temp.sw_mark({lit(label)}); END $$;\n"


def plan_notice_sql(label, select_sql):
    """A NOTICE with the plan summary (join method, index / seq scans) that the planner picks for `select_sql` in THIS transaction."""
    return ("DO $$ DECLARE l text; j text := ''; ix int := 0; sq int := 0; bm int := 0; sqn text := ''; BEGIN "
            f"FOR l IN EXECUTE 'EXPLAIN (COSTS OFF) ' || {lit(select_sql)} LOOP "
            "IF j = '' AND l ~ '(Nested Loop|Hash Join|Merge Join)' THEN j := btrim(substring(l from '(Nested Loop|Hash Join|Merge Join)')); END IF; "
            "IF l ~ 'Seq Scan' THEN sq := sq + 1; IF sq <= 3 THEN sqn := sqn || ' ' || coalesce(substring(l from 'on ([^ ]+)'), '?'); END IF; "
            "ELSIF l ~ 'Index (Only )?Scan' THEN ix := ix + 1; "
            "ELSIF l ~ 'Bitmap Heap Scan' THEN bm := bm + 1; END IF; "
            "END LOOP; "
            f"RAISE NOTICE '@@SWEEP@@ plan of %: join=%, index scans=%, bitmap scans=%, seq scans=% %', {lit(label)}, coalesce(nullif(j, ''), '?'), ix, bm, sq, "
            "CASE WHEN sq > 0 THEN ' (' || btrim(sqn) || CASE WHEN sq > 3 THEN ' ...' ELSE '' END || ')' ELSE '' END; "
            "END $$;\n")


def staged_prologue(schema, table, raw_cols, meta, trigger_mode, pre_sql="", stage=None, diag=False):
    """BEGIN, lock / statement timeouts, triggers off, the staging tables (raw rows: TEMP or UNLOGGED in sweep_stage, see StageNames) and the TEMP counters / rejects."""
    S = stage or StageNames()
    off, _ = _trigger_off_on(schema, table, meta, trigger_mode)
    raw_defs = ", ".join(f"{q(c)} text" for c in raw_cols)
    return ("\\set ON_ERROR_STOP on\n\\pset tuples_only on\n\\pset format unaligned\nBEGIN;\n" + pre_sql + off +
            (MARK_SQL if diag else "") +
            S.create_table(S.raw, f"_row_no bigint GENERATED ALWAYS AS IDENTITY, {raw_defs}") +
            "CREATE TEMP TABLE _c (k text PRIMARY KEY, n bigint NOT NULL DEFAULT 0) ON COMMIT DROP;\n"
            "CREATE TEMP TABLE _rej (row_no bigint, reason text, detail text, row_data jsonb) ON COMMIT DROP;\n")


def copy_from_program(raw_cols, stream_cmd, stage=None):
    col_list = ", ".join(q(c) for c in raw_cols)
    return f"\\copy {(stage or StageNames()).raw} ({col_list}) FROM PROGRAM '{stream_cmd}' WITH (FORMAT csv, HEADER true, ENCODING 'UTF8');\n"


def copy_from_stdin(raw_cols, stage=None):
    """Chunked loads feed the rows through the script itself (the feeder drops the header record)."""
    col_list = ", ".join(q(c) for c in raw_cols)
    return f"\\copy {(stage or StageNames()).raw} ({col_list}) FROM STDIN WITH (FORMAT csv, HEADER false, ENCODING 'UTF8');\n"


def staged_validate(schema, table, header_cols, meta, plan, ci=None, *, col_map=None, defaults=None, audit=sweep_audit.TAG_LOADER, stage=None,
                    diag=False, label="chunk"):
    """
    First half of staged_chunk, shared with the delta (batched) load (oracle_06_delta): the rows currently in _raw are checked for malformed
    values, copied into the typed staging table (_stg) and checked for NOT NULL / CHECK / foreign keys; every rejected row is removed from
    _stg. The counters `raw|ci` (and `lo|ci`) are written first. `diag` adds the progress NOTICEs of a chunked load ("<label> <ci>: ...").
    """
    col_map, defaults = col_map or {}, defaults or {}
    S = stage or StageNames()
    RAW, STG = S.raw, S.stg
    rawname = lambda c: col_map.get(c, c)
    cols = meta["columns"]
    sfx = f"|{ci}" if ci else ""
    s = []
    add = s.append

    def mark(text):
        if diag:
            add(mark_sql(f"{label} {ci or 1}: {text}"))
    add(f"INSERT INTO _c SELECT 'raw{sfx}', count(*) FROM {RAW};\n")
    if ci:
        add(f"INSERT INTO _c SELECT 'lo{sfx}', coalesce(min(_row_no), 0) FROM {RAW};\n")

    # 1. malformed values (type / length) - one pass over the raw rows
    typed = [c for c in header_cols if not _is_text(cols[c]["type"]) and c not in defaults
             and not (audit and audit != "copy" and c in sweep_audit.MAX_LENGTH)]      # createdby / modifiedby: their own reason below (AUDIT_VALUE_TOO_LONG)
    if typed:
        tests = ", ".join(
            f"CASE WHEN NOT pg_input_is_valid(NULLIF({q(rawname(c))}, ''), {lit(cols[c]['type'])}) THEN {lit(c)} END" for c in typed)
        add("INSERT INTO _rej SELECT _row_no, 'BAD_VALUE', array_to_string(bad, ', '), to_jsonb(x) - '_row_no' - 'bad' "
            f"FROM (SELECT r.*, array_remove(ARRAY[{tests}], NULL) AS bad FROM {RAW} r) x WHERE cardinality(bad) > 0;\n")

    # 1b. a createdby / modifiedby value from the source longer than the canonical varchar(40) is REJECTED (never truncated)
    if audit and audit != "copy":
        longs = [c for c in sweep_audit.MAX_LENGTH if c in header_cols and c not in defaults]
        if longs:
            tests = ", ".join(f"CASE WHEN char_length({q(rawname(c))}) > {sweep_audit.MAX_LENGTH[c]} THEN {lit(c + ' has ')} || char_length({q(rawname(c))}) || "
                              f"{lit(' characters, the limit is ' + str(sweep_audit.MAX_LENGTH[c]) + ' (never truncated)')} END" for c in longs)
            add(f"INSERT INTO _rej SELECT _row_no, {lit(sweep_audit.REJECT_TOO_LONG)}, array_to_string(bad, '; '), to_jsonb(x) - '_row_no' - 'bad' "
                f"FROM (SELECT r.*, array_remove(ARRAY[{tests}], NULL) AS bad FROM {RAW} r) x WHERE cardinality(bad) > 0;\n")

    # 2. typed staging table: no NOT NULL, no CHECK, no defaults
    sel = []
    for c in header_cols:
        t = cols[c]["type"]
        r = q(rawname(c))
        if c in defaults:
            sel.append(f"({defaults[c]})::{t} AS {q(c)}")
        else:
            sel.append(f"{r}::text AS {q(c)}" if _is_text(t) and t == "text"
                       else f"{r}::{t} AS {q(c)}" if _is_text(t)
                       else f"NULLIF({r}, '')::{t} AS {q(c)}")
    add(f"{S.create_as(STG)} SELECT _row_no, {', '.join(sel)} FROM {RAW} r "
        f"WHERE NOT EXISTS (SELECT 1 FROM _rej b WHERE b.row_no = r._row_no);\nTRUNCATE {RAW};\n")

    mark("read, validated and staged")
    # 3. NOT NULL + CHECK in one pass
    tests = [f"CASE WHEN {q(c)} IS NULL THEN {lit('NOT_NULL:' + c)} END" for c in plan["not_null"]
             if not (audit and audit != "copy" and c in sweep_audit.AUDIT_SET)]      # a NULL in a file-carried audit column is filled with the default (COALESCE in the INSERT)
    tests += [f"CASE WHEN (({ck['expr']})) IS FALSE THEN {lit('CHECK:' + ck['name'])} END" for ck in plan["checks"]]
    if tests:
        add("INSERT INTO _rej SELECT x._row_no, split_part(r, ':', 1), substr(r, strpos(r, ':') + 1), x.js FROM "
            f"(SELECT s._row_no, to_jsonb(s) - '_row_no' AS js, array_remove(ARRAY[{', '.join(tests)}], NULL) AS reasons "
            f"FROM {STG} s) x CROSS JOIN LATERAL unnest(x.reasons) AS r;\n")

    # 4. foreign keys
    for fk in plan["fks"]:
        child = " AND ".join(f"s.{q(c)} IS NOT NULL" for c in fk["cols"])
        match = " AND ".join(f"p.{q(pc)} = s.{q(c)}" for c, pc in zip(fk["cols"], fk["parent_cols"]))
        extra = ""
        if fk["self_ref"]:
            extra = (f" AND NOT EXISTS (SELECT 1 FROM {STG} p WHERE "
                     + " AND ".join(f"p.{q(pc)} = s.{q(c)}" for c, pc in zip(fk["cols"], fk["parent_cols"])) + ")")
        add("INSERT INTO _rej SELECT s._row_no, 'FK_MISSING', "
            f"{lit(fk['name'] + ' -> ' + fk['parent'] + '(' + ','.join(fk['parent_cols']) + ')')}, to_jsonb(s) - '_row_no' "
            f"FROM {STG} s WHERE {child} AND NOT EXISTS (SELECT 1 FROM {fk['parent']} p WHERE {match}){extra};\n")
    if plan["fks"]:
        mark("foreign key probes")

    # drop everything rejected so far from the staging table
    add(f"DELETE FROM {STG} s WHERE EXISTS (SELECT 1 FROM _rej r WHERE r.row_no = s._row_no);\n")
    return "".join(s)


def staged_chunk(schema, table, header_cols, meta, plan, max_rejects, ci=None, *, keep_target=False, capture=None, apply_pre_sql="",
                 dry_run_sql=None, col_map=None, defaults=None, audit=sweep_audit.TAG_LOADER, plain_if_empty=False, stage=None, diag=False,
                 guard_sql=""):
    """
    Everything that happens to the rows currently in _raw (the whole file, or one chunk of it): validation, typed staging, key / FK /
    alternate-key handling, the upsert and - for the first chunk - the delta capture set-up. `ci` is the chunk number: counters get
    the suffix `|ci` (`raw|3`, `inserted|3` ...) and are SUMMED by everything that reads them; _raw and _stg are emptied so the next
    chunk starts clean. ci=None is the single pass (counters without suffix). header_cols are TABLE columns; col_map {table column:
    file column} and defaults {table column: SQL expression} come from the FE rules (sweep_fe_rules).
    capture {run_id, layer, full, uris, downstream}: the applied rows go to the delta table - ONE registry entry and ONE sequence number
    per file (set up in the first chunk, registered by the epilogue); `row_base` keeps the delta's _row_no increasing across chunks.
    diag (chunked Step 06 loads): progress NOTICEs - the duration of every step and the plan of every alternate-key probe (see MARK_SQL).
    plain_if_empty (promote, FULL copy of a keyed table, single pass only): the target is locked and probed INSIDE the transaction; when it holds no
    row the apply step is a plain `INSERT ... SELECT FROM _stg` (no ON CONFLICT, no _existing, no IS DISTINCT FROM, no per-key duplicate / alternate-key
    work - a duplicate key then fails the INSERT and rolls everything back); otherwise the normal keyed path runs. Both variants are in the script,
    chosen by psql (an if / else meta-command pair on the tgt_empty variable), like fast bulk does with was_empty. Every other caller keeps the script it always had.
    guard_sql (load-rejects): the last check before the counts - it moves staged rows that must not be applied to _rej.
    """
    col_map, defaults = col_map or {}, defaults or {}
    S = stage or StageNames()
    STG = S.stg
    plain = bool(plain_if_empty and not ci and plan["arbiter"] and dry_run_sql is None)
    tgt = f"{q(schema)}.{q(table)}"
    cols = meta["columns"]
    sfx = f"|{ci}" if ci else ""
    s = []
    add = s.append
    add(staged_validate(schema, table, header_cols, meta, plan, ci, col_map=col_map, defaults=defaults, audit=audit, stage=S, diag=diag))

    def mark(text):
        if diag:
            add(mark_sql(f"chunk {ci or 1}: {text}"))

    if plain:                                          # decided inside the transaction: lock, probe (never count(*)), \gset
        add(f"LOCK TABLE {tgt} IN SHARE ROW EXCLUSIVE MODE;\n"
            f"SELECT NOT EXISTS (SELECT 1 FROM {tgt}) AS tgt_empty \\gset\n"
            "\\if :tgt_empty\n\\else\n")                  # an empty target needs none of the per-key duplicate work below
    # 5. duplicates inside the file: primary key first, then every alternate unique key (last row wins)
    for key in ([plan["arbiter"]] if plan["arbiter"] else []) + plan["alt_keys"]:
        kc = ", ".join(q(c) for c in key["cols"])
        notnull = " AND ".join(f"{q(c)} IS NOT NULL" for c in key["cols"])
        add(f"WITH d AS (DELETE FROM {STG} s USING (SELECT _row_no FROM (SELECT _row_no, row_number() OVER "
            f"(PARTITION BY {kc} ORDER BY _row_no DESC) AS rn FROM {STG} WHERE {notnull}) w WHERE rn > 1) l "
            "WHERE s._row_no = l._row_no RETURNING s._row_no, to_jsonb(s) - '_row_no' AS js) "
            f"INSERT INTO _rej SELECT _row_no, 'DUP_IN_FILE', {lit('key ' + key['name'] + ' (' + ','.join(key['cols']) + ')')}, js FROM d;\n")
    mark("duplicates inside the file")

    # 6. alternate keys already used by a DIFFERENT row of the table
    if plan["alt_keys"] and plan["arbiter"]:
        a_cols = plan["arbiter"]["cols"]
        # 7.3.3: the check must probe the alternate-key INDEX of the target once per staged row. Left to itself the planner hashes the staged chunk and
        # reads the WHOLE target (billions of rows on a big partitioned table), and the batches of that hash join fill the instance's local disk
        # (pgsql_tmp). So: statistics on the chunk, no hash / merge join for this one statement (the unique key of the constraint is an index; on a
        # partitioned target PostgreSQL prunes to the matching partition at run time), and a cap on temporary files so a bad plan fails fast.
        add(f"ANALYZE {STG};\n" + probe_guard_begin_sql())
        for key in plan["alt_keys"]:
            join = " AND ".join(f"t.{q(c)} = s.{q(c)}" for c in key["cols"])
            diff = (f"({', '.join('t.' + q(c) for c in a_cols)}) IS DISTINCT FROM "
                    f"({', '.join('s.' + q(c) for c in a_cols)})")
            if diag:
                add(plan_notice_sql(f"alternate key {key['name']} (chunk {ci or 1})", f"SELECT 1 FROM {STG} s JOIN {tgt} t ON {join} WHERE {diff}"))
            add("INSERT INTO _rej SELECT s._row_no, 'ALT_KEY_CONFLICT', "
                f"{lit('key ' + key['name'] + ' (' + ','.join(key['cols']) + ') is used by another row')}, to_jsonb(s) - '_row_no' "
                f"FROM {STG} s JOIN {tgt} t ON {join} WHERE {diff};\n")
            mark(f"alternate key probe {key['name']}")
        add(probe_guard_end_sql())
        add(f"DELETE FROM {STG} s WHERE EXISTS (SELECT 1 FROM _rej r WHERE r.row_no = s._row_no);\n")

    if plain:
        add("\\endif\n")
    add(guard_sql)
    # 7. report what was found (echoed to the client even if the file then fails), then the reject limit. A source row that breaks several
    #    rules has one entry per reason in _rej but is ONE rejected row. A chunk counts only its own rows (row_no is the file's record number).
    mine = f" AND row_no >= (SELECT n FROM _c WHERE k = 'lo{sfx}')" if ci else ""
    add(f"INSERT INTO _c SELECT 'rejected{sfx}', count(DISTINCT row_no) FROM _rej WHERE reason <> 'DUP_IN_FILE'{mine};\n"
        f"INSERT INTO _c SELECT 'dup{sfx}', count(DISTINCT row_no) FROM _rej WHERE reason = 'DUP_IN_FILE'{mine};\n"
        f"INSERT INTO _c SELECT 'staged{sfx}', count(*) FROM {STG};\n")
    add(counts_echo() + rejects_echo())
    add(max_rejects_sql(max_rejects))

    if dry_run_sql is not None:                       # promote --dry-run: counts only, nothing is applied
        add(dry_run_sql)
        add("ROLLBACK;\n")
        return "".join(s)

    # 8. apply: INSERT ... ON CONFLICT on the arbiter key, updating only rows that differ
    cap_spec = None
    if capture:
        if not ci or ci == 1:                         # the empty-table / --full decision is made BEFORE the first rows are applied
            add(capture_setup_sql(schema, table, capture.get("full", False), seq=capture.get("seq"), strict=capture.get("strict", True)))
        base = f"(SELECT COALESCE(sum(n), 0) FROM _c WHERE split_part(k, '|', 1) = 'raw' AND k <> 'raw{sfx}')" if ci else None
        cap_spec = dict(capture_spec(schema, table), row_base=base) if capture.get("downstream", True) else None
    add(apply_pre_sql)
    if plain:                                          # empty target: the plain insert; else the keyed upsert (same capture, same counters)
        add("\\if :tgt_empty\n")
        for stmt in upsert_statements(tgt, header_cols, cols, None, plan["present"], plan["identity"], capture=cap_spec, sfx=sfx, audit=audit, stg=STG,
                                  existing=S.existing, existing_head=S.create_as(S.existing)):
            add(stmt)
        add("\\else\n")
    for stmt in upsert_statements(tgt, header_cols, cols, plan["arbiter"], plan["present"], plan["identity"],
                                  keep_target=keep_target, capture=cap_spec, no_update=set(defaults), sfx=sfx, audit=audit, stg=STG,
                                  existing=S.existing, existing_head=S.create_as(S.existing)):
        add(stmt)
    if plain:
        add("\\endif\n")
    if ci:
        add(f"DROP TABLE {STG};\n")
    mark("upsert")
    return "".join(s)


def staged_epilogue(schema, table, header_cols, meta, trigger_mode, uri, log_sql, *, track="oracle", capture=None, post_sql="", stage=None, clear_rejects=True):
    """Row-count check over ALL chunks, the rejects, the one registry entry, sequences, triggers back on, log rows, COMMIT (cluster staging tables dropped first)."""
    S = stage or StageNames()
    _, on = _trigger_off_on(schema, table, meta, trigger_mode)
    s = []
    add = s.append
    # 9. nothing may disappear silently
    add("DO $$ DECLARE raw_n bigint; acc bigint; BEGIN "
        f"raw_n := {csum('raw')}; "
        "SELECT sum(n) INTO acc FROM _c WHERE split_part(k, '|', 1) IN ('inserted', 'updated', 'unchanged', 'rejected', 'dup'); "
        "IF raw_n IS DISTINCT FROM acc THEN RAISE EXCEPTION 'Row count check failed: % rows read but % accounted for "
        "(inserted + updated + unchanged + rejected + duplicates)', raw_n, acc; END IF; END $$;\n")
    add(COUNTS_ECHO)
    # 10. persist rejects + log, restore triggers, commit
    if clear_rejects:                                 # load-rejects took exactly the rows it loads: the other rejects of the file stay
        add(f"DELETE FROM {REJECT_TABLE} WHERE uri = {lit(uri)} AND target_schema = {lit(schema)} AND target_table = {lit(table)};\n")
    add(f"INSERT INTO {REJECT_TABLE} (track, uri, target_schema, target_table, row_no, reason, detail, row_data, file_status) "
        f"SELECT {lit(track)}, {lit(uri)}, {lit(schema)}, {lit(table)}, row_no, reason, detail, row_data, 'LOADED' FROM "
        f"(SELECT * FROM _rej WHERE reason <> 'DUP_IN_FILE' UNION ALL "
        f"(SELECT * FROM _rej WHERE reason = 'DUP_IN_FILE' ORDER BY row_no LIMIT {MAX_REJECT_ROWS_PRINTED})) z;\n")
    if capture:
        add(registry_sql(schema, table, capture["run_id"], capture.get("uris", uri), header_cols, capture.get("layer"),
                         csum('inserted'), csum('updated'),
                         keep_delta=capture.get("downstream", True), message=capture.get("message"),
                         always=capture.get("seq") is not None))       # a promote hop records the number even when no row changed: the next delta must follow it
    add(post_sql)
    add(on)
    add(S.drop_sql())
    add(log_sql + "\nCOMMIT;\n")
    return "".join(s)


def build_staged_script(schema, table, header_cols, stream_cmd, meta, plan, trigger_mode, max_rejects, uri, log_sql, *,
                        track="oracle", copy_from=None, keep_target=False, capture=None, pre_sql="", apply_pre_sql="", post_sql="",
                        dry_run_sql=None, raw_cols=None, col_map=None, defaults=None, audit=sweep_audit.TAG_LOADER, plain_if_empty=False, stage=None):
    """
    The staged one-transaction script for a whole file in ONE pass (prologue + one chunk + epilogue; see the module docstring).
    Besides Step 06 it is the apply script of `sweep.py promote` (which never chunks):
      copy_from      replaces the `\\copy _raw ... FROM PROGRAM` line (e.g. FROM STDIN for the streamed transport)
      keep_target    conflict policy keep_target: existing keys are not updated
      capture        {run_id, layer, full, uris, downstream}: copy the applied delta to sweep_delta and register it
      pre_sql        right after BEGIN (lock / statement timeouts), apply_pre_sql right before the apply (e.g. TRUNCATE)
      post_sql       after the apply (sequences) ; dry_run_sql: report counts and ROLLBACK instead of applying
      plain_if_empty promote of a FULL copy into a keyed table: a plain INSERT when the target is empty (see staged_chunk)
      audit          sweep_audit tag of a loader ('dcc_migration') or 'copy' (promote: the six audit columns travel as data)
      stage          StageNames: TEMP staging tables (default, byte-identical to before) or UNLOGGED tables in sweep_stage (cluster volume)
      raw_cols       the columns of the FILE in file order (raw staging); col_map {table column: file column} and defaults
                     {table column: SQL expression} come from the FE loader rules (sweep_fe_rules): header_cols are TABLE columns
    A chunked Step 06 load assembles the same pieces (staged_prologue / staged_chunk per chunk / staged_epilogue) in oracle_06_load_data.
    """
    col_map, defaults = col_map or {}, defaults or {}
    raw_cols = raw_cols or [col_map.get(c, c) for c in header_cols if c not in defaults]
    S = stage or StageNames()
    head = (staged_prologue(schema, table, raw_cols, meta, trigger_mode, pre_sql, stage=S)
            + (copy_from or copy_from_program(raw_cols, stream_cmd, S))
            + staged_chunk(schema, table, header_cols, meta, plan, max_rejects, None, keep_target=keep_target, capture=capture,
                           apply_pre_sql=apply_pre_sql, dry_run_sql=dry_run_sql, col_map=col_map, defaults=defaults, audit=audit,
                           plain_if_empty=plain_if_empty, stage=S))
    if dry_run_sql is not None:
        return head
    return head + staged_epilogue(schema, table, header_cols, meta, trigger_mode, uri, log_sql, track=track, capture=capture, post_sql=post_sql, stage=S)


def fast_bulk_blockers(meta, header_cols, has_rules=False):
    """
    Reasons why a table cannot take the direct-COPY path (empty list = it can). The fast path is for BARE tables only - empty or not (the
    part files of one table load one after the other into the same table). The staged load is used when the table has ANY of: a primary
    key or unique constraint, a foreign key, a CHECK constraint, ANY index (unique or not, partial, expression, valid or invalid, also on
    child partitions), ANY user trigger (enabled or disabled; the tool's own audit trigger trg_sweep_audit does not count), FE column rules, a GENERATED ALWAYS identity column in the file, or any of the four audit columns (createdby / createddate / modifiedby / modifieddate: a NULL needs the default). NOT NULL
    columns (COPY enforces them: a NULL fails the file), identity BY DEFAULT and serial / sequence defaults do NOT block it. Every reason
    names the object that forces the staged path.
    """
    why = []
    if has_rules:
        why.append("FE column rules (ignore / rename / default) apply to this table")
    if meta["keys"]:
        why.append("table has a primary / unique key (" + ", ".join(k["name"] for k in meta["keys"][:3]) + ")")
    if meta["checks"]:
        why.append("table has CHECK constraint(s) (" + ", ".join(c["name"] for c in meta["checks"][:3]) + ")")
    if meta["fks"]:
        why.append("table has foreign key(s) (" + ", ".join(f["name"] for f in meta["fks"][:3]) + ")")
    keyed = {k["name"] for k in meta["keys"]}
    idx = [i for i in meta.get("indexes", []) if i["name"] not in keyed]
    if idx:
        def kind(i):
            return ", ".join(x for x in (("unique" if i["unique"] else ""), ("partial" if i["partial"] else ""), ("expression" if i["expr"] else ""),
                                          ("invalid" if not i["valid"] else ""), f"on {i['on']}") if x)
        why.append("table has index(es): " + "; ".join(f"{i['name']} ({kind(i)})" for i in idx[:3]) + (" ..." if len(idx) > 3 else ""))
    trg = [t for t in meta.get("all_triggers", []) if t["name"] != sweep_audit.TRIGGER_NAME]      # the audit trigger is the tool's own: loaders run with it off and set the six columns
    if trg:
        why.append("table has user trigger(s): " + ", ".join(f"{t['name']}{'' if t['enabled'] else ' (disabled)'} on {t['on']}" for t in trg[:3])
                   + (" ..." if len(trg) > 3 else ""))
    aud = [c for c in header_cols if c in sweep_audit.AUDIT_SET and c not in sweep_audit.DISCARD_COLUMNS]
    if aud:                       # the audit trigger is off in the direct COPY: a NULL in a NOT NULL audit column would fail the whole file, the staged load fills it in
        why.append("file carries audit column(s) (" + ", ".join(aud) + "): a NULL needs the default (staged load)")
    always = [c for c in header_cols if meta["columns"][c]["identity"] == "a"]
    if always:
        why.append("file carries GENERATED ALWAYS identity column(s) (" + ", ".join(always) + ")")
    return why


def load_log_insert(uri, schema, table, size_bytes, file_format, worker_id, s3_meta=None):
    """load_log row of the file (one row per URI, refreshed on a reload) incl. the S3 metadata it was loaded with."""
    lm, etag, size = meta_sql_values(s3_meta)
    return (f"INSERT INTO {ORACLE_LOAD_LOG_TABLE} (uri, target_schema, target_table, size_bytes, file_format, worker_id, status, "
            f"s3_last_modified, s3_etag, s3_size) "
            f"VALUES ({lit(uri)}, {lit(schema)}, {lit(table)}, {size_bytes}, {lit(file_format)}, {worker_id}, 'SUCCESS', "
            f"{lm}, {etag}, {size}) "
            f"ON CONFLICT (uri) DO UPDATE SET loaded_at = now(), status = 'SUCCESS', size_bytes = EXCLUDED.size_bytes, "
            f"s3_last_modified = EXCLUDED.s3_last_modified, s3_etag = EXCLUDED.s3_etag, s3_size = EXCLUDED.s3_size;")

