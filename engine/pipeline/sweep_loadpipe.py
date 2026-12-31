#!/usr/bin/env python3
"""
sweep_loadpipe.py - building blocks shared by the Oracle (Step 06) and VSAM (Step 06) staged loaders.

Both tracks load a file in ONE transaction through temporary tables (raw text -> validated -> typed -> upsert),
report bad rows in sweep_ctl.load_rejects and reconcile the row counts. This module holds the parts that are
identical: the reject table, trigger handling probe, output markers, and the "update only rows that differ" upsert.
"""
import json
import os
import re
import subprocess
import tempfile
import time
import uuid

import engine.core.sweep_audit as sweep_audit
from engine.core.sweep_common import CTL_SCHEMA, lit, q, query_db_dicts, run_psql
from engine.core.sweep_platform import group_popen_kwargs, kill_process_group

REJECT_TABLE = f"{CTL_SCHEMA}.load_rejects"

# -----------------------------------------------------------------------------
# staging of big files: TEMP tables (the instance's small LOCAL disk) or UNLOGGED tables in sweep_stage (the auto-growing cluster volume)
# -----------------------------------------------------------------------------
STAGE_SCHEMA = "sweep_stage"
STAGING_MODES = ("auto", "cluster", "temp")
DEFAULT_STAGING_MIN_MB = 256.0


class StageNames:
    """
    The names (and the CREATE / DROP statements) of the BIG staging tables of ONE staged load or promote apply: raw rows, typed rows, the
    existing-keys table, promote's _novel table (VSAM: one raw / typed / existing table per file). The small bookkeeping tables (_c, _rej,
    _route, ...) always stay TEMP.
      mode "temp"    the names are `_raw`, `_stg`, ... and the SQL is exactly what it always was (CREATE TEMP TABLE ... ON COMMIT DROP)
      mode "cluster" `"sweep_stage"."_raw_<token>"`, ... created UNLOGGED inside the transaction (a failure or a killed connection rolls them
                     back); ON COMMIT is not allowed for them, so the script drops them explicitly before the final COMMIT (drop_sql)
    The token is unique per apply, so parallel workers never meet. Why: a TEMP table's file is deleted only at COMMIT, so the staging of every
    chunk of a file piles up on the instance's local disk; an unlogged table lives on the cluster volume and writes no WAL.
    """
    FIXED = ("_raw", "_stg", "_existing", "_novel")

    def __init__(self, mode="temp", token=None):
        if mode not in ("temp", "cluster"):
            raise ValueError(f"staging mode must be temp or cluster, not {mode!r}")
        self.mode = mode
        self.token = (token or uuid.uuid4().hex)[:8]
        self._extra = []

    @property
    def cluster(self):
        return self.mode == "cluster"

    def _n(self, base):
        return base if not self.cluster else f"{q(STAGE_SCHEMA)}.{q(base + '_' + self.token)}"

    raw = property(lambda self: self._n("_raw"))
    stg = property(lambda self: self._n("_stg"))
    existing = property(lambda self: self._n("_existing"))
    novel = property(lambda self: self._n("_novel"))
    # delta (batched) loads only - committed tables that live across the batch transactions (cluster mode)
    all = property(lambda self: self._n("_all"))            # every valid row of the file, typed, with its record number
    cnt = property(lambda self: self._n("_cnt"))            # counters written by the committed phases / batches
    rejp = property(lambda self: self._n("_rejp"))          # rejected rows of the committed phases / batches

    def delta_names(self):
        """Every cluster table of a delta load (dropped by oracle_06_delta.cleanup_sql)."""
        return (self.raw, self.stg, self.existing, self.all, self.cnt, self.rejp)

    def _tracked(self, base):
        name = self._n(base)
        if self.cluster and name not in self._extra:
            self._extra.append(name)
        return name

    def raw_i(self, i):
        return self._tracked(f"_raw{i}")

    def s_i(self, i):
        return self._tracked(f"_s{i}")

    def ex_i(self, i):
        return self._tracked(f"_ex{i}")

    def create_table(self, name, defs):
        """CREATE statement of a staging table with explicit columns."""
        if self.cluster:
            return f"CREATE UNLOGGED TABLE {name} ({defs});\n"
        return f"CREATE TEMP TABLE {name} ({defs}) ON COMMIT DROP;\n"

    def create_as(self, name):
        """The head of a CREATE TABLE ... AS SELECT statement of a staging table (the caller appends the SELECT)."""
        return f"CREATE UNLOGGED TABLE {name} AS" if self.cluster else f"CREATE TEMP TABLE {name} ON COMMIT DROP AS"

    def drop_sql(self):
        """Explicit drop of every cluster staging table of this apply, right before the final COMMIT ('' in temp mode: ON COMMIT DROP does it)."""
        if not self.cluster:
            return ""
        names = [self._n(b) for b in self.FIXED] + self._extra
        return "DROP TABLE IF EXISTS " + ", ".join(names) + ";\n"

    def label(self):
        return "cluster" if self.cluster else "temp"


def staging_settings(flag_mode=None, flag_min_mb=None):
    """(mode, min_mb) of the staging switch: flag > env (SWEEP_STAGING / SWEEP_STAGING_MIN_MB) > default (auto, 256 MB)."""
    mode = (flag_mode or os.environ.get("SWEEP_STAGING") or "auto").strip().lower()
    if mode not in STAGING_MODES:
        raise ValueError(f"staging must be one of {', '.join(STAGING_MODES)}, not {mode!r}")
    raw = flag_min_mb if flag_min_mb is not None else os.environ.get("SWEEP_STAGING_MIN_MB")
    try:
        min_mb = float(raw) if raw not in (None, "") else DEFAULT_STAGING_MIN_MB
    except ValueError:
        raise ValueError(f"staging min MB must be a number, not {raw!r}")
    return mode, min_mb


def choose_staging(size_mb, mode="auto", min_mb=DEFAULT_STAGING_MIN_MB, token=None):
    """
    (StageNames, reason) for one load / promote apply. auto: cluster when `size_mb` >= `min_mb`, else temp; cluster / temp force it.
    `reason` is the text of the log line, e.g. 'staging: cluster because 4,600 MB >= 256 MB'.
    """
    size_mb = float(size_mb or 0)
    if mode == "cluster":
        return StageNames("cluster", token), "staging: cluster (forced)"
    if mode == "temp":
        return StageNames("temp", token), "staging: temp (forced)"
    if size_mb >= min_mb:
        return StageNames("cluster", token), f"staging: cluster because {size_mb:,.0f} MB >= {min_mb:g} MB"
    return StageNames("temp", token), "staging: temp"


def add_staging_args(parser):
    """--staging / --staging-min-mb of the commands that stage big work (load-data, promote, chain); flag > env > default."""
    parser.add_argument("--staging", choices=list(STAGING_MODES), default=None,
                        help="Where big staging tables live: temp (TEMP tables on the instance's LOCAL disk), cluster (UNLOGGED tables in schema sweep_stage "
                             "on the cluster volume) or auto = cluster for big work, temp for small (default; env SWEEP_STAGING)")
    parser.add_argument("--staging-min-mb", type=float, default=None,
                        help=f"auto staging uses the cluster volume from this size on: compressed MB of an S3 file (load) / uncompressed MB of the source "
                             f"delta or table (promote). Default {DEFAULT_STAGING_MIN_MB:g}; env SWEEP_STAGING_MIN_MB")


def require_stage_schema(dbname=None):
    """Cluster staging needs the schema made by migration 5; it is never created silently. Raises RuntimeError with the fix."""
    rows = query_db_dicts(f"SELECT to_regnamespace({lit(STAGE_SCHEMA)}) IS NOT NULL AS ok", dbname) if dbname else \
        query_db_dicts(f"SELECT to_regnamespace({lit(STAGE_SCHEMA)}) IS NOT NULL AS ok")
    if not rows or str(rows[0]["ok"]).lower() not in ("t", "true"):
        raise RuntimeError(f"schema {STAGE_SCHEMA} does not exist in this database: run `python3 sweep.py migrate --layer <layer>` "
                           f"or use --staging temp")
MAX_REJECT_ROWS_PRINTED = 1000       # rejected rows echoed back per file (and stored when the file fails)
MAX_DUP_ROWS_PRINTED = 200
TEXT_TYPES = ("text", "character varying")                  # unbounded text needs no validation / cast

REJECT_TABLE_DDL = f"""
CREATE TABLE IF NOT EXISTS {REJECT_TABLE} (
    id            bigserial PRIMARY KEY,
    track         text,
    uri           text NOT NULL,
    target_schema text,
    target_table  text,
    row_no        bigint,
    reason        text NOT NULL,
    detail        text,
    row_data      jsonb,
    file_status   text DEFAULT 'LOADED',
    rejected_at   timestamp DEFAULT localtimestamp
);
ALTER TABLE {REJECT_TABLE} ADD COLUMN IF NOT EXISTS track text;
CREATE INDEX IF NOT EXISTS idx_sweep_load_rejects_uri ON {REJECT_TABLE} (uri);
"""


def ensure_reject_table():
    run_psql(REJECT_TABLE_DDL)


# -----------------------------------------------------------------------------
# Catalog metadata of a target table
# -----------------------------------------------------------------------------
def load_table_meta(schema, table):
    """Columns, unique keys, CHECK / FK constraints and enabled user triggers of schema.table."""
    reg = f"to_regclass({lit(q(schema) + '.' + q(table))})"
    cols = query_db_dicts(
        f"SELECT a.attname AS name, format_type(a.atttypid, a.atttypmod) AS type, a.attnotnull AS notnull, "
        f"a.atthasdef AS hasdef, a.attidentity AS identity, a.attgenerated AS generated "
        f"FROM pg_attribute a WHERE a.attrelid = {reg} AND a.attnum > 0 AND NOT a.attisdropped ORDER BY a.attnum")
    keys = query_db_dicts(
        f"SELECT c.relname AS name, i.indisprimary AS is_primary, "
        f"(SELECT string_agg(a.attname, ',' ORDER BY k.ord) FROM unnest(i.indkey::int2[]) WITH ORDINALITY k(attnum, ord) "
        f" JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = k.attnum) AS cols "
        f"FROM pg_index i JOIN pg_class c ON c.oid = i.indexrelid "
        f"WHERE i.indrelid = {reg} AND i.indisunique AND i.indisvalid AND i.indpred IS NULL AND i.indexprs IS NULL "
        f"ORDER BY i.indisprimary DESC, c.relname")
    checks = query_db_dicts(
        f"SELECT conname AS name, pg_get_expr(conbin, conrelid) AS expr, "
        f"(SELECT string_agg(a.attname, ',') FROM pg_attribute a WHERE a.attrelid = conrelid AND a.attnum = ANY(conkey)) AS cols "
        f"FROM pg_constraint WHERE conrelid = {reg} AND contype = 'c' ORDER BY conname")
    fks = query_db_dicts(
        f"SELECT conname AS name, confrelid::regclass::text AS parent, confrelid = conrelid AS self_ref, "
        f"(SELECT string_agg(a.attname, ',' ORDER BY u.ord) FROM unnest(conkey) WITH ORDINALITY u(attnum, ord) "
        f" JOIN pg_attribute a ON a.attrelid = conrelid AND a.attnum = u.attnum) AS cols, "
        f"(SELECT string_agg(a.attname, ',' ORDER BY u.ord) FROM unnest(confkey) WITH ORDINALITY u(attnum, ord) "
        f" JOIN pg_attribute a ON a.attrelid = confrelid AND a.attnum = u.attnum) AS parent_cols, "
        # the parent has a valid, full UNIQUE index on exactly the referenced columns, and the types of both sides can be compared through it
        f"(EXISTS (SELECT 1 FROM pg_index i WHERE i.indrelid = confrelid AND i.indisunique AND i.indisvalid AND i.indpred IS NULL AND i.indexprs IS NULL AND "
        f" (SELECT array_agg(k ORDER BY k) FROM unnest(i.indkey::int2[]) WITH ORDINALITY u(k, o) WHERE o <= i.indnkeyatts) = (SELECT array_agg(k ORDER BY k) FROM unnest(confkey) k)) "
        f" AND NOT EXISTS (SELECT 1 FROM unnest(conkey, confkey) AS u(ck, pk) JOIN pg_attribute ca ON ca.attrelid = conrelid AND ca.attnum = u.ck "
        f" JOIN pg_attribute pa ON pa.attrelid = confrelid AND pa.attnum = u.pk WHERE ca.atttypid <> pa.atttypid "
        f" AND NOT (ca.atttypid IN ('int2'::regtype, 'int4'::regtype, 'int8'::regtype) AND pa.atttypid IN ('int2'::regtype, 'int4'::regtype, 'int8'::regtype)) "
        f" AND NOT (ca.atttypid IN ('text'::regtype, 'varchar'::regtype) AND pa.atttypid IN ('text'::regtype, 'varchar'::regtype)))) AS parent_indexed "
        f"FROM pg_constraint WHERE conrelid = {reg} AND contype = 'f' ORDER BY conname")
    triggers = query_db_dicts(
        f"SELECT tgname AS name FROM pg_trigger WHERE tgrelid = {reg} AND NOT tgisinternal AND tgenabled = 'O' ORDER BY tgname")
    # everything that makes a table NOT bare (the direct-COPY path needs a bare table): ALL indexes and ALL non-internal triggers of the
    # table and of its partitions (any depth), whatever their state - unique or not, partial, expression, valid or invalid; enabled or disabled
    family = (f"WITH RECURSIVE rel(oid, name) AS (SELECT {reg}::oid, {reg}::text WHERE {reg} IS NOT NULL UNION ALL "
              f"SELECT i.inhrelid, i.inhrelid::regclass::text FROM pg_inherits i JOIN rel ON i.inhparent = rel.oid) ")
    indexes = query_db_dicts(
        family + "SELECT c.relname AS name, rel.name AS on_rel, ix.indisunique AS uniq, ix.indpred IS NOT NULL AS partial, "
                 "ix.indexprs IS NOT NULL AS expr, ix.indisvalid AS valid FROM pg_index ix JOIN pg_class c ON c.oid = ix.indexrelid "
                 "JOIN rel ON rel.oid = ix.indrelid ORDER BY c.relname")
    all_triggers = query_db_dicts(
        family + "SELECT t.tgname AS name, rel.name AS on_rel, t.tgenabled AS state FROM pg_trigger t JOIN rel ON rel.oid = t.tgrelid "
                 "WHERE NOT t.tgisinternal ORDER BY t.tgname")
    flag = lambda v: str(v).strip().lower() in ("t", "true", "1")
    return {
        "columns": {c["name"]: {"type": c["type"], "notnull": flag(c["notnull"]), "hasdef": flag(c["hasdef"]),
                                "identity": c["identity"], "generated": c["generated"]} for c in cols},
        "keys": [{"name": k["name"], "primary": flag(k["is_primary"]), "cols": k["cols"].split(",")} for k in keys if k["cols"]],
        "checks": [{"name": c["name"], "expr": c["expr"], "cols": (c["cols"] or "").split(",") if c["cols"] else []} for c in checks],
        "fks": [{"name": f["name"], "parent": f["parent"], "self_ref": flag(f["self_ref"]),
                 "cols": f["cols"].split(","), "parent_cols": f["parent_cols"].split(","),
                 "parent_indexed": flag(f["parent_indexed"])} for f in fks if f["cols"]],
        "triggers": [t["name"] for t in triggers],
        "indexes": [{"name": i["name"], "on": i["on_rel"], "unique": flag(i["uniq"]), "partial": flag(i["partial"]), "expr": flag(i["expr"]),
                     "valid": flag(i["valid"])} for i in indexes],
        "all_triggers": [{"name": t["name"], "on": t["on_rel"], "enabled": t["state"] != "D"} for t in all_triggers],
    }


def tables_with_rows(pairs, chunk=150):
    """
    {(schema, table)} of the given tables that hold at least one row - one query per `chunk` tables. A table that does not
    exist counts as empty. Used by the "already loaded" rule: a file only counts as loaded while its target is not empty
    (a table somebody truncated by hand must be reloaded).
    """
    pairs = list(dict.fromkeys((s.lower(), t.lower()) for s, t in pairs))
    found = set()
    for i in range(0, len(pairs), chunk):
        part = pairs[i:i + chunk]
        sql = " UNION ALL ".join(
            f"SELECT {lit(s)} AS s, {lit(t)} AS t WHERE EXISTS (SELECT 1 FROM {q(s)}.{q(t)})" for s, t in part)
        try:
            found |= {(r["s"], r["t"]) for r in query_db_dicts(sql)}
        except RuntimeError:                         # one missing table must not hide the others: ask table by table
            for s, t in part:
                try:
                    if query_db_dicts(f"SELECT 1 AS x FROM {q(s)}.{q(t)} LIMIT 1"):
                        found.add((s, t))
                except RuntimeError:
                    pass
    return found


def probe_trigger_mode():
    """'replica' when this database user may SET session_replication_role, otherwise 'disable'."""
    try:
        run_psql("BEGIN;\nSET LOCAL session_replication_role = replica;\nROLLBACK;")
        return "replica"
    except RuntimeError:
        return "disable"


# A staging table is never auto-analysed, and without statistics the planner prefers hash / merge joins that read the WHOLE target (or FK parent) and spill
# to the instance's local disk. The loaders therefore ANALYZE the staged rows once and run the key and foreign key probes inside this guard.
ALT_KEY_TEMP_LIMIT_GB = int(os.getenv("SWEEP_ALT_KEY_TEMP_LIMIT_GB", "100") or 0)    # temp-file cap (GB) while the probes run; 0 = no cap


def probe_guard_begin_sql():
    """The statements that make the key probes that follow use the target's index: hash / merge joins and sequential scans off (transaction-local;
    a partition that looks empty or small to the planner must not be read in full for every staged row) and a cap on temporary files. The cap needs a
    privilege some accounts lack on a managed service: the failure is swallowed (set it in the parameter group instead), it never fails the load."""
    sql = "SET LOCAL enable_hashjoin = off;\nSET LOCAL enable_mergejoin = off;\nSET LOCAL enable_seqscan = off;\n"
    if ALT_KEY_TEMP_LIMIT_GB > 0:
        sql += ("DO $$ BEGIN PERFORM set_config('sweep.saved_temp_file_limit', current_setting('temp_file_limit'), true); "
                f"PERFORM set_config('temp_file_limit', '{ALT_KEY_TEMP_LIMIT_GB * 1024 * 1024}', true); EXCEPTION WHEN OTHERS THEN NULL; END $$;\n")
    return sql


def probe_guard_end_sql():
    """Restores what probe_guard_begin_sql changed (the cap to the value that was in force)."""
    sql = "SET LOCAL enable_hashjoin TO DEFAULT;\nSET LOCAL enable_mergejoin TO DEFAULT;\nSET LOCAL enable_seqscan TO DEFAULT;\n"
    if ALT_KEY_TEMP_LIMIT_GB > 0:
        sql += ("DO $$ BEGIN PERFORM set_config('temp_file_limit', coalesce(nullif(current_setting('sweep.saved_temp_file_limit', true), ''), '-1'), true); "
                "EXCEPTION WHEN OTHERS THEN NULL; END $$;\n")
    return sql


def _cmp(expr, type_name):
    """Comparison operand: types without an equality operator (json, xml) are compared as text."""
    return f"{expr}::text" if type_name in ("json", "xml") or type_name.startswith("point") else expr


def insert_items(header_cols, cols, audit=None):
    """
    (columns, SELECT items over the alias `s`) of an INSERT from the staging table. A loader tag adds the six audit columns explicitly (a value the
    file carries wins unless it is NULL); audit="copy" (promote) copies them and fills
    only an empty createdby / createddate, which are NOT NULL; None copies the columns as they are.
    """
    header_cols = list(header_cols)
    sel_items = [f"s.{q(c)}" for c in header_cols]
    if audit and audit != "copy":
        exprs = sweep_audit.insert_exprs(audit)
        for i, c in enumerate(header_cols):
            if c in exprs:
                sel_items[i] = f"COALESCE(s.{q(c)}, {exprs[c]})"
                if c == "modifieddate" and "createddate" in header_cols:        # like the trigger: modifieddate falls back to createddate, so a first insert has them equal
                    sel_items[i] = f"COALESCE(s.{q(c)}, s.{q('createddate')}, {exprs[c]})"
        file_cols_in = list(header_cols)
        for c in sweep_audit.AUDIT_NAMES:
            if c in cols and c not in header_cols:
                header_cols.append(c)
                # modifieddate falls back to createddate (like the trigger), so a first insert has them equal even when only createddate is in the file
                sel_items.append(f"COALESCE(s.{q('createddate')}, {exprs[c]})" if c == "modifieddate" and "createddate" in file_cols_in else exprs[c])
    elif audit == "copy":
        # localtimestamp, not now(): COALESCE with a time zone type would shift a time that daylight saving skips by one hour
        fill = {**sweep_audit.REQUIRED, "createddate": "localtimestamp"}
        sel_items = [f"COALESCE(s.{q(c)}, {fill[c]})" if c in sweep_audit.REQUIRED else x for c, x in zip(header_cols, sel_items)]
    return header_cols, sel_items


def upsert_statements(tgt, header_cols, cols, arbiter, present, identity, stg="_stg", where="", sfx="", existing="_existing",
                      keep_target=False, capture=None, no_update=(), audit=None, existing_head=None, plain_keys=None):
    """
    SQL statements that apply the staged rows `stg` to `tgt`:
      INSERT ... ON CONFLICT (key) DO UPDATE ... WHERE (target columns) IS DISTINCT FROM (file columns)
    and record 'inserted' / 'updated' / 'unchanged' (keys suffixed with `sfx`) in the temp table _c(k, n).
    `where` restricts the staged rows (e.g. one destination schema). Columns that come FROM the file (modifieddate /
    modifiedby included) are source data and count as a change; audit values the tool sets itself are not compared.
    Inserts and updates are told apart by which staged keys existed BEFORE the statement (RETURNING xmax would not
    work on partitioned tables).

    keep_target=True (conflict policy keep_target): rows whose key already exists are left alone (ON CONFLICT DO NOTHING).
    no_update: columns that are inserted but never overwritten on a conflict (FE default-column values).
    existing_head: the head of the CREATE statement of the existing-keys table (StageNames.create_as); default = a TEMP table.
    audit: the six canonical audit columns (sweep_audit). A loader passes its tag ('dcc_migration'): an INSERT lists the six
    explicitly (createdby / modifiedby SESSION_USER, createddate / modifieddate / createddate_m = now(), createdby_m = the tag; a value
    the file carries wins unless it is NULL) and an UPDATE sets only modifiedby / modifieddate - created* and the _m columns of an
    existing row are never overwritten and the six never count as a change. audit="copy" (promote) copies the six as data and an
    UPDATE refreshes modifiedby / modifieddate / createdby_m / createddate_m from the source row (never createdby / createddate).
    capture = {"delta": '"sweep_delta"."s__t"', "seq": "<sql>", "skip": "<sql boolean>"}: the rows that were really applied
    (inserted or changed, after the only-if-different filter) are also written to the delta table with _op 'I' / 'U',
    unless `skip` is true (empty target / full copy: the next hop copies the whole table instead). An optional "row_base" (SQL
    expression) is added to the delta's _row_no: a chunked load applies the file in several statements, and promote reads the delta
    ORDER BY _row_no, so the numbers must keep increasing from chunk to chunk (a key in two chunks: the later row wins).

    plain_keys (delta batches with --plain-insert): the key columns of the table. `arbiter` must be None. ONE statement: the staged rows with a
    complete key go in with INSERT ... ON CONFLICT DO NOTHING (no conflict target: a clash on the primary key or on any alternate key skips that
    row and the insert goes on); the rows that went in are deleted from `stg`, counter `plain<sfx>` = rows inserted (written to the delta too when
    `capture` is given). What is left in `stg` (clashes, rows with a NULL key column) is applied by a normal call of this function afterwards.
    """
    out = []
    header_cols, sel_items = insert_items(header_cols, cols, audit)
    head = ", ".join(q(c) for c in header_cols)
    ins_cols = f"INSERT INTO {tgt} AS t ({head})" + (" OVERRIDING SYSTEM VALUE" if identity else "")
    select = f"SELECT {', '.join(sel_items)} FROM {stg} AS s {where}"
    on_conflict = ""
    cap_cols = ", ".join(q(c) for c in header_cols)
    rown = f"row_number() OVER () + {capture['row_base']}" if capture and capture.get("row_base") else "row_number() OVER ()"
    if plain_keys:
        notnull = " AND ".join(f"s.{q(c)} IS NOT NULL" for c in plain_keys)
        k_join = " AND ".join(f"x.{q(c)} = i.{q(c)}" for c in plain_keys)
        k_list = ", ".join(q(c) for c in plain_keys)
        delta_cte = ""
        if capture:
            delta_cte = (f", d AS (INSERT INTO {capture['delta']} ({cap_cols}, _seq, _op, _row_no) SELECT {cap_cols}, {capture['seq']}, 'I', "
                         f"{rown} FROM ins WHERE NOT {capture['skip']} RETURNING 1)")
        out.append(f"WITH ins AS ({ins_cols} {select} {'AND' if where else 'WHERE'} {notnull} ON CONFLICT DO NOTHING RETURNING {cap_cols if capture else k_list}), "
                   f"g AS (DELETE FROM {stg} x USING ins i WHERE {k_join} RETURNING 1){delta_cte} "
                   f"INSERT INTO _c SELECT 'plain{sfx}', count(*) FROM g;\n")
        return out
    if arbiter:
        a_set = set(arbiter["cols"])
        skip = sweep_audit.AUDIT_SET if audit else ()
        upd = [c for c in header_cols if c not in a_set and cols[c]["identity"] != "a" and c not in no_update and c not in skip]
        if audit == "copy":                                  # the _m columns are compared too (a changed label is a change)
            cmp_cols = upd + [c for c in ("createdby_m", "createddate_m") if c in header_cols and c not in no_update]
            sets = [f"{q(c)} = EXCLUDED.{q(c)}" for c in cmp_cols] + [f"{q(c)} = EXCLUDED.{q(c)}" for c in ("modifiedby", "modifieddate") if c in header_cols]
        else:
            cmp_cols = upd
            sets = [f"{q(c)} = EXCLUDED.{q(c)}" for c in upd]
            # triggers are off, so set what the audit trigger would set on an update: modifiedby / modifieddate only
            if audit:
                sets += [f'"{c}" = {e}' for c, e in (("modifiedby", "SESSION_USER"), ("modifieddate", "now()")) if c in cols]
        arb_list = ", ".join(q(c) for c in arbiter["cols"])
        if keep_target or not cmp_cols:
            on_conflict = f" ON CONFLICT ({arb_list}) DO NOTHING"
        else:
            old = ", ".join(_cmp(f"t.{q(c)}", cols[c]["type"]) for c in cmp_cols)
            new = ", ".join(_cmp(f"EXCLUDED.{q(c)}", cols[c]["type"]) for c in cmp_cols)
            on_conflict = (f" ON CONFLICT ({arb_list}) DO UPDATE SET {', '.join(sets)} "
                           f"WHERE ({old}) IS DISTINCT FROM ({new})")
        key_join = " AND ".join(f"t.{q(c)} = s.{q(c)}" for c in arbiter["cols"])
        # through the key's index of the target; the INSERT ... ON CONFLICT below uses it anyway
        out.append(probe_guard_begin_sql() +
                   f"{existing_head or f'CREATE TEMP TABLE {existing} ON COMMIT DROP AS'} SELECT {', '.join('s.' + q(c) for c in arbiter['cols'])} "
                   f"FROM {stg} s {where} {'AND' if where else 'WHERE'} EXISTS (SELECT 1 FROM {tgt} t WHERE {key_join});\n" + probe_guard_end_sql())
        ret = cap_cols if capture else ", ".join(q(c) for c in arbiter["cols"])
        e_join = " AND ".join(f"i.{q(c)} = e.{q(c)}" for c in arbiter["cols"])
        e_first = q(arbiter["cols"][0])
        delta_cte = ""
        if capture:
            icols = ", ".join(f"i.{q(c)}" for c in header_cols)
            delta_cte = (f", d AS (INSERT INTO {capture['delta']} ({cap_cols}, _seq, _op, _row_no) SELECT {icols}, {capture['seq']}, "
                         f"CASE WHEN e.{e_first} IS NULL THEN 'I' ELSE 'U' END, {rown} "
                         f"FROM ins i LEFT JOIN {existing} e ON {e_join} WHERE NOT {capture['skip']} RETURNING 1)")
        out.append(f"WITH ins AS ({ins_cols} {select}{on_conflict} RETURNING {ret}), "
                   f"x AS (SELECT count(*) AS tot, count(e.{e_first}) AS upd FROM ins i LEFT JOIN {existing} e ON {e_join}){delta_cte} "
                   f"INSERT INTO _c SELECT 'inserted{sfx}', tot - upd FROM x UNION ALL SELECT 'updated{sfx}', upd FROM x;\n")
        out.append(f"DROP TABLE {existing};\n")
    else:
        delta_cte = ""
        if capture:
            delta_cte = (f", d AS (INSERT INTO {capture['delta']} ({cap_cols}, _seq, _op, _row_no) SELECT {cap_cols}, {capture['seq']}, 'I', "
                         f"{rown} FROM ins WHERE NOT {capture['skip']} RETURNING 1)")
        ret = cap_cols if capture else "1"
        out.append(f"WITH ins AS ({ins_cols} {select} RETURNING {ret}){delta_cte} "
                   f"INSERT INTO _c SELECT 'inserted{sfx}', count(*) FROM ins UNION ALL SELECT 'updated{sfx}', 0;\n")
    out.append(f"INSERT INTO _c SELECT 'unchanged{sfx}', (SELECT n FROM _c WHERE k = 'staged{sfx}') - "
               f"(SELECT sum(n) FROM _c WHERE k IN ('inserted{sfx}', 'updated{sfx}'));\n")
    return out


_M_WARNED = set()


def discard_audit_m_columns(res, schema, table, log):
    """
    Step 06 loaders: a source column named createddate_m / createdby_m is DISCARDED (the code is the only writer of the two _m columns). The
    columns leave the typed staging like an FE ignore-column rule; one warning per table. `res` is a sweep_fe_rules.Resolution (changed in place).
    """
    dropped = [c for c in sweep_audit.DISCARD_COLUMNS if c in res.col_map]
    for c in dropped:
        res.table_cols.remove(c)
        res.ignored.append(res.col_map.pop(c))
    if dropped and (schema, table) not in _M_WARNED:
        _M_WARNED.add((schema, table))
        log.warning(f"{schema}.{table}: source column(s) {', '.join(dropped)} are discarded - only the code writes createddate_m / createdby_m")
    return dropped


def sequence_sql(schema, table, meta):
    """
    Advances the identity / serial sequences of a touched table to GREATEST(current value, max(column)). A sequence is never
    moved backwards (the application's own inserts depend on that). Used by every loader (Step 06, bronze: a file may carry explicit
    ids) and by promote, inside the same transaction as the rows, so a failed file rolls its sequence move back too.
    """
    out = []
    for col, info in meta["columns"].items():
        if info["type"] not in ("integer", "bigint", "smallint"):
            continue
        if not (info["identity"] in ("a", "d") or info["hasdef"]):
            continue
        out.append(
            f"DO $seq$ DECLARE s text; m bigint; lv bigint; ic boolean; BEGIN "
            f"s := pg_get_serial_sequence({lit(q(schema) + '.' + q(table))}, {lit(col)}); "
            f"IF s IS NOT NULL THEN "
            f"EXECUTE format('SELECT max(%I) FROM %I.%I', {lit(col)}, {lit(schema)}, {lit(table)}) INTO m; "
            f"EXECUTE format('SELECT last_value, is_called FROM %s', s) INTO lv, ic; "
            f"IF m IS NOT NULL AND (m > lv OR (m = lv AND NOT ic)) THEN PERFORM setval(s, m, true); END IF; "
            f"END IF; END $seq$;\n")
    return "".join(out)


def parse_output(stdout):
    """
    Counts (last @@COUNTS@@ wins), reject summary and sample rows echoed by the staged script. A chunked load echoes after every
    chunk: @@REJ_BEGIN@@ starts a fresh (cumulative) summary and a sample row echoed again is kept once.
    """
    counts, summary, rows, seen = {}, [], [], set()
    for line in (stdout or "").splitlines():
        if line.startswith("@@COUNTS@@"):
            counts = {k: int(v) for k, v in json.loads(line[10:]).items()}
        elif line.startswith("@@REJ_BEGIN@@"):
            summary = []
        elif line.startswith("@@REJ_SUMMARY@@"):
            summary.append(json.loads(line[15:]))
        elif line.startswith("@@REJ_ROW@@"):
            r = json.loads(line[11:])
            key = (r.get("f"), r.get("row_no"), r.get("reason"), r.get("detail"))
            if key not in seen:
                seen.add(key)
                rows.append(r)
    return counts, summary, rows


def persist_failed_file_rejects(uri, schema, table, rows, track="oracle"):
    """When a file fails (e.g. too many rejects) its transaction rolled back; keep the reject sample for review."""
    if not rows:
        return
    values = ",\n".join(
        f"({lit(track)}, {lit(uri)}, {lit(schema)}, {lit(table)}, {int(r['row_no'])}, {lit(r['reason'])}, {lit(r.get('detail'))}, "
        f"{lit(json.dumps(r.get('row')))}::jsonb, 'FILE_FAILED')" for r in rows)
    run_psql(f"DELETE FROM {REJECT_TABLE} WHERE uri = {lit(uri)} AND target_schema = {lit(schema)} AND target_table = {lit(table)};\n"
             f"INSERT INTO {REJECT_TABLE} (track, uri, target_schema, target_table, row_no, reason, detail, row_data, file_status) "
             f"VALUES {values};")


# -----------------------------------------------------------------------------
# load_history: the append-only ledger of every load attempt (migration 2)
# -----------------------------------------------------------------------------
HISTORY_TABLE = f"{CTL_SCHEMA}.load_history"


def started_sql(started=None):
    """The start of a load as an SQL expression: `started` (time.time() of this host, or an SQL expression), or without it the start of the transaction.
    now() is no end time: it is the start of the transaction too, so the logs use clock_timestamp() for the end."""
    return "now()" if started is None else started if isinstance(started, str) else f"LEAST(to_timestamp({float(started):.3f}), clock_timestamp())"


def history_insert_sql(track, layer, source, run_id, uri, schema, table, *, read, inserted, updated, unchanged, rejected, dup,
                       s3_meta=None, reset=False, status="SUCCESS", message=None, count_target=None, where="true", before_sql=None, started=None):
    """
    One load_history row. The counts are SQL scalar expressions evaluated INSIDE the load transaction, so the row exists only if
    the data does. rows_before (the ledger baseline) is stored on the first row of a table - the rows it already held - or as 0 when
    the load replaced the table (`reset`). `before_sql` overrides the baseline with an SQL expression (the fast-bulk path, which never counts
    the target table). started: see started_sql.
    """
    from engine.pipeline.sweep_s3meta import meta_sql_values
    tgt = f"{q(schema)}.{q(table)}"
    lm, etag, size = meta_sql_values(s3_meta)
    ins = f"COALESCE({inserted}, 0)"
    if before_sql is not None:
        before = before_sql
    elif reset:
        before = "0"
    else:
        before = (f"CASE WHEN NOT EXISTS (SELECT 1 FROM {HISTORY_TABLE} h WHERE h.target_schema = {lit(schema)} "
                  f"AND h.target_table = {lit(table)} AND h.status = 'SUCCESS') THEN (SELECT count(*) FROM {count_target or tgt}) - {ins} END")
    n = lambda e: f"COALESCE({e}, 0)"
    return (f"INSERT INTO {HISTORY_TABLE} (run_id, track, layer, source, uri, target_schema, target_table, status, rows_read, "
            f"rows_inserted, rows_updated, rows_unchanged, rows_rejected, rows_duplicates, rows_before, s3_last_modified, s3_etag, "
            f"s3_size, message, started_at, finished_at) SELECT {lit(run_id)}, {lit(track)}, {lit(layer)}, {lit(source)}, {lit(uri)}, "
            f"{lit(schema)}, {lit(table)}, {lit(status)}, {n(read)}, {ins}, {n(updated)}, {n(unchanged)}, {n(rejected)}, {n(dup)}, "
            f"{before}, {lm}, {etag}, {size}, {lit(message) if message else 'NULL'}, {started_sql(started)}, clock_timestamp() WHERE {where};\n")


def record_history_failure(track, layer, source, run_id, uri, schema, table, message, read=0, started=None):
    """FAILED row (autocommit): the data transaction rolled back, the attempt stays on record. Never raises."""
    try:
        run_psql(f"INSERT INTO {HISTORY_TABLE} (run_id, track, layer, source, uri, target_schema, target_table, status, rows_read, "
                 f"message, started_at, finished_at) VALUES ({lit(run_id)}, {lit(track)}, {lit(layer)}, {lit(source)}, {lit(uri)}, {lit(schema)}, "
                 f"{lit(table)}, 'FAILED', {int(read or 0)}, {lit(str(message)[:2000])}, "
                 f"{'NULL' if started is None else started_sql(started)}, clock_timestamp());")
    except Exception:       # noqa: BLE001 - the failure itself is already reported; a lost history row must not hide it
        pass


# -----------------------------------------------------------------------------
# Chunked loads: the file is fed through the psql script in blocks of N records
# -----------------------------------------------------------------------------
def csv_chunks(stream, chunk_rows, flush_bytes=4 << 20):
    """
    Splits a CSV byte stream (header record first) into chunks of `chunk_rows` records. Yields ("data", bytes) pieces and
    ("end", records) when a chunk is complete. A record may span lines (quoted newlines): a line ends a record only when the
    number of double quotes since the record started is even. The header record is not data and is dropped.
    """
    pieces, size, records, quotes, header_seen = [], 0, 0, 0, False

    def take():
        nonlocal pieces, size
        data = b"".join(pieces)
        pieces, size = [], 0
        return data

    for line in iter(stream.readline, b""):
        quotes += line.count(b'"')
        if header_seen:
            pieces.append(line)
            size += len(line)
        if quotes % 2:                                    # inside a quoted field: the record goes on
            if size >= flush_bytes:
                yield "data", take()
            continue
        quotes = 0
        if not header_seen:
            header_seen = True
            continue
        records += 1
        if records >= chunk_rows:
            yield "data", take()
            yield "end", records
            records = 0
        elif size >= flush_bytes:
            yield "data", take()
    if pieces:
        data = take()
        yield "data", data if data.endswith(b"\n") else data + b"\n"
    if records or pieces:
        yield "end", records


def chunked_script(prologue, copy_stdin_sql, chunk_sql, epilogue, argv, chunk_rows, on_chunk=None):
    """
    Generator of script pieces for run_psql_script_stream: the prologue, then for every chunk the \\copy command, its rows, the end
    marker and the SQL of the chunk (`chunk_sql(n)`), finally the epilogue. If the source stream fails it raises: the transaction
    rolls back and nothing is committed.
    """
    yield prologue
    with tempfile.TemporaryFile() as errf:
        proc = subprocess.Popen(argv, stdout=subprocess.PIPE, stderr=errf, **group_popen_kwargs())
        try:
            n, copy_open = 0, False
            for kind, payload in csv_chunks(proc.stdout, chunk_rows):
                if kind == "data":
                    if not copy_open:
                        yield copy_stdin_sql
                        copy_open = True
                    yield payload
                else:
                    n += 1
                    yield "\\.\n"
                    copy_open = False
                    yield chunk_sql(n)
                    if on_chunk:
                        on_chunk(n, payload)
            rc = proc.wait()
            if rc != 0:
                errf.seek(0)
                raise RuntimeError(f"source stream failed (exit {rc}): {errf.read().decode('utf-8', 'replace').strip()[:500]}")
        finally:
            if proc.poll() is None:
                kill_process_group(proc)
                proc.wait()
    yield epilogue


# -----------------------------------------------------------------------------
# automatic file retry (7.4.4): a file that failed on a stream error or a lost connection is loaded again from the start
# -----------------------------------------------------------------------------
TRANSIENT_ERROR = re.compile(
    r"source stream failed|download failed|connection reset|connection broken|connection to server (?:on socket .*)?(?:was lost|failed)|"
    r"terminating connection|ssl connection has been closed|ssl syscall error|server closed the connection|could not connect to server|"
    r"connection timed out|read timed out|broken pipe|unexpected eof|unexpected end of file|connection refused|could not receive data|"
    r"the database system is (?:starting up|shutting down)|stream transport failed|no route to host|temporary failure in name resolution", re.I)


def is_transient_error(message):
    """True for a stream / network / connection failure (a retry from the start can succeed); data errors (rejects, constraints, row counts) are never transient."""
    return bool(message) and bool(TRANSIENT_ERROR.search(str(message)))


def file_retry_settings():
    """(retries, pause seconds) from SWEEP_FILE_RETRIES (default 2; 0 = no retry) and SWEEP_FILE_RETRY_PAUSE (default 30 s, doubled after every try)."""
    def num(name, default, cast):
        try:
            return max(cast(os.environ.get(name, default)), 0)
        except (TypeError, ValueError):
            return cast(default)
    return num("SWEEP_FILE_RETRIES", "2", int), num("SWEEP_FILE_RETRY_PAUSE", "30", float)


def retry_file_load(fn, label, error_of, log, retries=None, pause=None, sleep=time.sleep):
    """
    Calls fn() and, when it failed on a transient error, calls it again from the start (up to `retries` more times, `pause` seconds apart, doubling).
    error_of(result) -> the error text of a failed result ('' = success). The transaction of a failed attempt rolled back, so a retry is safe.
    Returns (result, attempts). A RuntimeError raised by fn is treated like a failed result and re-raised when it is not retried.
    """
    if retries is None or pause is None:
        d_retries, d_pause = file_retry_settings()
        retries = d_retries if retries is None else retries
        pause = d_pause if pause is None else pause
    attempt = 0
    while True:
        exc, result = None, None
        try:
            result = fn()
            err = error_of(result)
        except RuntimeError as e:
            exc, err = e, str(e)
        if not err or attempt >= retries or not is_transient_error(err):
            if exc is not None:
                raise exc
            return result, attempt + 1
        wait = pause * (2 ** attempt)
        first = str(err).strip().splitlines()[0][:200] if str(err).strip() else ""
        log.warning(f"{label}: transient error (retry {attempt + 1}/{retries} in {wait:g}s, the file is reloaded from the start): {first}")
        sleep(wait)
        attempt += 1
