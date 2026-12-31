#!/usr/bin/env python3
"""
sweep_promote.py - `sweep.py promote`, `chain`: moving data ONE hop along bronze -> silver -> gold -> diamond.

S3 is read once, into bronze. Every other layer is filled from the previous one over the cluster network:

  * transport: the target psql runs `\\copy _raw FROM PROGRAM 'psql -d <source> -c "COPY (...) TO STDOUT"'` (client side, no
    extension needed). If that is not possible, `--transport stream` (or SWEEP_PROMOTE_TRANSPORT=stream, also picked
    automatically when the program transport cannot start) pipes the source psql into the target psql's stdin from Python.
    postgres_fdw was considered and not used: it needs an extension, a server object and user mappings in every database
    (CREATE EXTENSION is DDL the Database team would have to grant on diamond), while the pipe needs nothing but psql.
  * the target applies the rows with the SAME staged script as Oracle Step 06 (validation, rejects, only-if-different upsert,
    row-count check, ONE transaction per table), writes sweep_ctl.promote_log and records its own delta for the next hop.
  * deltas are applied per table in strict sequence order; a layer only takes a table when the previous layer applied that
    delta successfully; a failure stops that table's chain, other tables continue; re-running is idempotent and resumable.
  * nothing here deletes rows, with ONE exception: a table that has no key to match rows on is replaced (TRUNCATE + INSERT in one
    transaction). VSAM keyless tables (`replace`) in silver only; Oracle tables without a key (full snapshots) in every layer, gold and
    diamond included (8.20, is_snapshot).
  * an insert-only table (SWEEP_INSERT_ONLY_TABLES) is moved with plain inserts in committed chunks (8.20, apply_insert_only). Model output tables (track model_output) are upserted on their key, changed rows only.
"""
import json
import re
import os
import shlex
import subprocess
import time
from pathlib import Path
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone

import engine.core.sweep_audit as sweep_audit
import engine.core.sweep_common as c
from engine.pipeline.sweep_insert_only import is_insert_only
from engine.pipeline.sweep_loadpipe import choose_staging, require_stage_schema, staging_settings
from engine.core.sweep_common import CTL_SCHEMA, clip_error, get_logger, lit, psql_base_args, psql_env, q, query_db_dicts, run_psql, run_psql_script
from engine.pipeline.sweep_delta import REGISTRY, ensure_delta_table, reset_marker_sql
from engine.pipeline.sweep_layers import (DATA_KINDS, KINDS, LayerError, chain, every_layer, get_layer, layer_conn, manifest_rows, read_manifest, same_credentials, use_layer, validate_manifest_rows)
from engine.pipeline.sweep_loadpipe import (ensure_reject_table, history_insert_sql, load_table_meta, parse_output, persist_failed_file_rejects,
                            probe_trigger_mode, record_history_failure, sequence_sql, started_sql)
from engine.evolution.sweep_fe_rules import load_rules, resolve_columns, rules_for
from engine.core.sweep_merge import current_run_id
from engine.pipeline.sweep_s3meta import canon_time
from engine.core.sweep_platform import group_popen_kwargs, kill_process_group

logger = get_logger("sweep_promote", "sweep_promote")

RETENTION_DAYS = int(os.getenv("SWEEP_DELTA_RETENTION_DAYS", "14"))
STREAM_MARK = "-- @@STREAM_DATA@@"
LOCK_RETRIES = 5
EXIT_FAILED = 1


class PromoteError(RuntimeError):
    """A table cannot be promoted (message says why); other tables are unaffected."""


# -----------------------------------------------------------------------------
# helpers
# -----------------------------------------------------------------------------
def timeout_sql(layer):
    """SET LOCAL lock / statement timeouts of the layer (one small transaction per table, never held across tables)."""
    sql = ""
    if layer.lock_timeout and str(layer.lock_timeout) != "0":
        sql += f"SET LOCAL lock_timeout = {lit(layer.lock_timeout)};\n"
    if layer.statement_timeout and str(layer.statement_timeout) != "0":
        sql += f"SET LOCAL statement_timeout = {lit(layer.statement_timeout)};\n"
    return sql


def source_copy_sql(cols, schema, table, seq=None, delta_table=None, fmt="csv"):
    """COPY (...) TO STDOUT that reads the delta rows of `seq` (or the whole source table) in the source database. fmt "text" (the stream transport,
    7.4.2): the text format escapes every backslash, so no data line can ever be taken for the end-of-data marker `\\.`; one line = one row."""
    col_list = ", ".join(q(x) for x in cols)
    if delta_table:
        inner = f"SELECT {col_list} FROM {delta_table} WHERE _seq = {int(seq)} ORDER BY _row_no"
    else:
        inner = f"SELECT {col_list} FROM {q(schema)}.{q(table)}"
    if fmt == "text":
        return f"COPY ({inner}) TO STDOUT WITH (FORMAT text, ENCODING 'UTF8')"
    return f"COPY ({inner}) TO STDOUT WITH (FORMAT csv, HEADER true, ENCODING 'UTF8')"


def source_argv(src_conn, copy_sql):
    return [c.PSQL_BIN, "-X", "-w", "-h", src_conn.host, "-p", str(src_conn.port), "-U", src_conn.user, "-d", src_conn.dbname,
            "-v", "ON_ERROR_STOP=1", "-c", copy_sql]


def program_literal(argv):
    """Shell command for psql `\\copy ... FROM PROGRAM '<this>'`: shell-quoted, single quotes doubled for psql."""
    return shlex.join(argv).replace("'", "''")


def dry_run_counts_sql(tgt, header_cols, cols, plan, keep_target, replace, stg="_stg"):
    """Read-only counts for `promote --dry-run`: how many staged rows would be inserted, updated and left alone."""
    if plan["arbiter"] and not replace:
        a = plan["arbiter"]["cols"]
        join = " AND ".join(f"t.{q(k)} = s.{q(k)}" for k in a)
        upd = [x for x in header_cols if x not in set(a) and cols[x]["identity"] != "a"]
        if keep_target or not upd:
            changed = "false"
        else:
            old = ", ".join(f"t.{q(x)}::text" for x in upd)
            new = ", ".join(f"s.{q(x)}::text" for x in upd)
            changed = f"({old}) IS DISTINCT FROM ({new})"
        first = q(a[0])
        return (f"SELECT '@@DRY@@' || json_build_object('inserted', count(*) FILTER (WHERE t.{first} IS NULL), "
                f"'updated', count(*) FILTER (WHERE t.{first} IS NOT NULL AND {changed}), "
                f"'unchanged', count(*) FILTER (WHERE t.{first} IS NOT NULL AND NOT ({changed})), "
                f"'rejected', (SELECT n FROM _c WHERE k = 'rejected')) FROM {stg} s LEFT JOIN {tgt} t ON {join};\n")
    return (f"SELECT '@@DRY@@' || json_build_object('inserted', (SELECT count(*) FROM {stg}), 'updated', 0, 'unchanged', 0, "
            "'rejected', (SELECT n FROM _c WHERE k = 'rejected'));\n")


def _parse_dry(stdout):
    for line in (stdout or "").splitlines():
        if line.startswith("@@DRY@@"):
            return {k: int(v or 0) for k, v in json.loads(line[7:]).items()}
    return {}


def _is_lock_timeout(text):
    return "lock timeout" in (text or "").lower() or "could not obtain lock" in (text or "").lower()


# -----------------------------------------------------------------------------
# running a script with one of the two transports
# -----------------------------------------------------------------------------
def run_with_stream(script, src_argv, options, timeout):
    """
    Fallback transport: the script's `\\copy _raw ... FROM STDIN` is fed by the source psql through a pipe made here, so no
    `FROM PROGRAM` is needed. `script` contains STREAM_MARK where the data goes. The target transaction only commits when the
    source finished cleanly (otherwise psql sees EOF in the middle of COPY and the transaction rolls back).
    """
    head, _, tail = script.partition(STREAM_MARK + "\n")
    env = psql_env(options=options)
    tgt = subprocess.Popen(psql_base_args() + ["-v", "ON_ERROR_STOP=1", "-f", "-"], stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                           stderr=subprocess.PIPE, text=False, env=env, **group_popen_kwargs())
    src = subprocess.Popen(src_argv, stdout=subprocess.PIPE, stderr=subprocess.PIPE, env=psql_env(), **group_popen_kwargs())
    deadline = time.time() + timeout if timeout else None
    src_ok = False
    sent_lines = 0                    # lines the source sent (text format: one line = one row), so a caller can compare it with what the target loaded
    try:
        tgt.stdin.write(head.encode("utf-8"))
        while True:
            chunk = src.stdout.read(1 << 20)
            if not chunk:
                break
            sent_lines += chunk.count(b"\n")
            tgt.stdin.write(chunk)
            if deadline and time.time() > deadline:
                raise RuntimeError(f"promote transport timed out after {timeout}s")
        src.wait()
        src_ok = src.returncode == 0
        if src_ok:
            tgt.stdin.write(b"\\.\n" + tail.encode("utf-8"))
        out, err = tgt.communicate(timeout=timeout or None)       # closes the pipe (an explicit close() breaks communicate on 3.9)
    except (OSError, RuntimeError, subprocess.TimeoutExpired) as e:
        kill_process_group(tgt)
        kill_process_group(src)
        raise RuntimeError(f"stream transport failed: {e}")
    if not src_ok:
        src_err = (src.stderr.read() or b"").decode("utf-8", "replace")
        return subprocess.CompletedProcess(tgt.args, 1, out.decode("utf-8", "replace"), f"source read failed: {src_err}")
    res = subprocess.CompletedProcess(tgt.args, tgt.returncode, out.decode("utf-8", "replace"), err.decode("utf-8", "replace"))
    res.source_lines = sent_lines
    return res


def run_apply_script(script, transport, src_argv, options, timeout=None):
    """Runs the apply script, retrying on a lock timeout (short lock_timeout on diamond) with exponential backoff."""
    last = None
    for attempt in range(LOCK_RETRIES):
        if transport == "stream":
            res = run_with_stream(script, src_argv, options, timeout or c.LOAD_TIMEOUT)
        else:
            res = run_psql_script(script, options=options, timeout=timeout)
        if res.returncode == 0 or not _is_lock_timeout(res.stderr or res.stdout):
            return res
        last = res
        wait = min(2 ** attempt, 30)
        logger.warning(f"lock timeout, retry {attempt + 1}/{LOCK_RETRIES - 1} in {wait}s")
        time.sleep(wait)
    return last


def with_lock_retry(fn):
    """Runs fn, retrying with exponential backoff when it fails on a lock timeout (short lock_timeout on diamond)."""
    for attempt in range(LOCK_RETRIES):
        try:
            return fn()
        except RuntimeError as e:
            if not _is_lock_timeout(str(e)) or attempt == LOCK_RETRIES - 1:
                raise
            wait = min(2 ** attempt, 30)
            logger.warning(f"lock timeout, retry {attempt + 1}/{LOCK_RETRIES - 1} in {wait}s")
            time.sleep(wait)


def pick_transport(requested):
    """program (default) | stream. `auto` falls back to stream when `\\copy ... FROM PROGRAM` cannot run."""
    requested = (requested or os.environ.get("SWEEP_PROMOTE_TRANSPORT") or "auto").lower()
    if requested in ("program", "stream"):
        return requested
    try:
        res = run_psql_script("\\copy (SELECT 1) TO PROGRAM 'cat > /dev/null'\n", timeout=60, retries=0)
        return "program" if res.returncode == 0 else "stream"
    except RuntimeError:
        return "stream"


# -----------------------------------------------------------------------------
# registry / planning
# -----------------------------------------------------------------------------
def source_deltas(src, schema, table, after_seq):
    """Registry rows of the source layer with seq > after_seq (SUCCESS only), oldest first."""
    rows = query_db_dicts(
        f"SELECT seq, run_id, columns, delta_table, full_copy, purged_at, source_uris, origin_layer, message FROM {REGISTRY} "
        f"WHERE target_schema = {lit(schema)} AND target_table = {lit(table)} AND status = 'SUCCESS' AND seq > {int(after_seq)} "
        f"ORDER BY seq", dbname=src.database)
    for r in rows:
        r["seq"] = int(r["seq"])
        r["full_copy"] = str(r["full_copy"]).lower() in ("t", "true")
    return rows


def target_last_seq(schema, table):
    rows = query_db_dicts(f"SELECT COALESCE(max(seq), 0) AS n FROM {REGISTRY} WHERE target_schema = {lit(schema)} "
                          f"AND target_table = {lit(table)} AND status IN ('SUCCESS', 'RESET')")
    return int(rows[0]["n"])


def source_reset_seq(src, schema, table):
    """Sequence number of the last `layers reset-table` marker of the source layer (0 = never reset): the deltas up to it no longer exist."""
    return int(query_db_dicts(f"SELECT COALESCE(max(seq), 0) AS n FROM {REGISTRY} WHERE target_schema = {lit(schema)} AND target_table = {lit(table)} "
                              f"AND status = 'RESET'", dbname=src.database)[0]["n"])


def table_columns(schema, table, dbname):
    """[(name, generated)] of a table in `dbname` (empty when the table does not exist)."""
    rows = query_db_dicts(
        f"SELECT a.attname AS name, a.attgenerated AS generated FROM pg_attribute a WHERE a.attrelid = "
        f"to_regclass({lit(q(schema) + '.' + q(table))}) AND a.attnum > 0 AND NOT a.attisdropped ORDER BY a.attnum", dbname=dbname)
    return [(r["name"], r["generated"]) for r in rows]


# -----------------------------------------------------------------------------
# data-model DDL replay (6.3.0)
# -----------------------------------------------------------------------------
def model_ddl_captured(src, schema, table):
    """True when a SUCCESS run of a data model in the source layer captured DDL on schema.table (sweep_ctl.model_run_log.ddl_capture)."""
    rows = query_db_dicts(
        f"SELECT 1 AS x FROM {CTL_SCHEMA}.model_run_log WHERE status = 'SUCCESS' AND ddl_capture IS NOT NULL "
        f"AND position({lit(json.dumps(schema + '.' + table))} IN ddl_capture) > 0 LIMIT 1", dbname=src.database)
    return bool(rows)


def model_ddl_replay_sql(src, schema, table, target_columns):
    """
    Idempotent statements that make schema.table of the target look like the source after a data model changed it: the table when it
    is missing, the columns the target lacks (NOT NULL only with a default), primary / unique / check constraints and plain indexes by
    name (IF NOT EXISTS / existence checks), then the audit trigger. Generated from the SOURCE catalog, so a column a model added (DM02's
    bank_statement_mnemonic) or a table it created arrives before the rows are copied. Never drops anything.
    """
    tgt = f"{q(schema)}.{q(table)}"
    qn = lit(tgt)
    cols = query_db_dicts(
        f"SELECT a.attname AS n, format_type(a.atttypid, a.atttypmod) AS t, a.attnotnull AS nn, pg_get_expr(d.adbin, d.adrelid) AS dflt, "
        f"a.attidentity AS idn, a.attgenerated AS gen FROM pg_attribute a LEFT JOIN pg_attrdef d ON d.adrelid = a.attrelid AND d.adnum = a.attnum "
        f"WHERE a.attrelid = to_regclass({qn}) AND a.attnum > 0 AND NOT a.attisdropped ORDER BY a.attnum", dbname=src.database)
    if not cols:
        return []

    def coldef(col, adding):
        text = f"{q(col['n'])} {col['t']}"
        if col["idn"] in ("a", "d"):
            text += f" GENERATED {'ALWAYS' if col['idn'] == 'a' else 'BY DEFAULT'} AS IDENTITY"
        elif col["gen"] == "s":
            text += f" GENERATED ALWAYS AS ({col['dflt']}) STORED"
        elif col["dflt"]:
            text += f" DEFAULT {col['dflt']}"
        if col["nn"] and (not adding or col["dflt"] or col["idn"]):
            text += " NOT NULL"
        return text

    out = []
    have = {x.lower() for x in target_columns}
    if not target_columns:
        out.append(f"CREATE TABLE IF NOT EXISTS {tgt} (\n  " + ",\n  ".join(coldef(col, False) for col in cols) + "\n);")
    else:
        for col in cols:
            if col["n"].lower() not in have:
                out.append(f"ALTER TABLE {tgt} ADD COLUMN IF NOT EXISTS {coldef(col, True)};")
    for k in query_db_dicts(
            f"SELECT conname AS n, pg_get_constraintdef(oid) AS d FROM pg_constraint WHERE conrelid = to_regclass({qn}) AND contype IN ('p', 'u', 'c') ORDER BY contype, conname",
            dbname=src.database):
        out.append(f"DO $r$ BEGIN IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conrelid = to_regclass({qn}) AND conname = {lit(k['n'])}) "
                   f"THEN ALTER TABLE {tgt} ADD CONSTRAINT {q(k['n'])} {k['d']}; END IF; END $r$;")
    for i in query_db_dicts(
            f"SELECT pg_get_indexdef(i.indexrelid) AS d FROM pg_index i WHERE i.indrelid = to_regclass({qn}) AND NOT i.indisprimary "
            f"AND NOT EXISTS (SELECT 1 FROM pg_constraint k WHERE k.conindid = i.indexrelid) ORDER BY 1", dbname=src.database):
        out.append(re.sub(r"^CREATE (UNIQUE )?INDEX ", lambda m: f"CREATE {m.group(1) or ''}INDEX IF NOT EXISTS ", i["d"], count=1) + ";")
    if all(n in {col["n"] for col in cols} for n in sweep_audit.AUDIT_NAMES):
        out.append(sweep_audit.trigger_sql(schema, table))
    return out


def replay_model_ddl(src, tgt, mrow, opts):
    """
    Runs BEFORE the rows of a table are copied. When a data model changed the table in the source layer (DDL captured in model_run_log) the
    idempotent replay is applied to the target first. The replayed
    statements are recorded in the target's model_run_log, so the next hop replays them too. Returns the number of statements applied.
    """
    schema, table = mrow["schema"], mrow["table"]
    if not model_ddl_captured(src, schema, table):
        return 0
    have = [c for c, _ in table_columns(schema, table, tgt.database)]
    stmts = model_ddl_replay_sql(src, schema, table, have)
    if not stmts:
        return 0
    if opts["dry_run"]:
        logger.info(f"{schema}.{table}: [dry run] would replay {len(stmts)} model DDL statement(s) in {tgt.name}")
        # the columns the replay WOULD add count as present for the drift check that follows (a dry run must predict the real run)
        added = re.findall(r'ADD COLUMN IF NOT EXISTS ("(?:[^"]|"")+"|[A-Za-z_][A-Za-z0-9_]*)', "\n".join(stmts))
        opts.setdefault("dry_added", {})[(schema, table)] = {a.strip('"').replace('""', '"') for a in added}
        return 0
    script = ("\\set ON_ERROR_STOP on\nBEGIN;\n" + "\n".join(stmts) + "\n" +
              f"INSERT INTO {CTL_SCHEMA}.model_run_log (run_id, model, status, mode, ended_at, message, ddl_capture) VALUES ({lit(opts['run_id'])}, "
              f"{lit('promote:' + src.name)}, 'SUCCESS', 'ddl-replay', now(), {lit('DDL replayed from ' + src.name)}, "
              f"{lit(json.dumps([{'command': 'REPLAY', 'type': 'table', 'schema': schema, 'identity': f'{schema}.{table}'}]))});\nCOMMIT;\n")
    res = run_psql_script(script, dbname=tgt.database, options=sweep_audit.session_options(sweep_audit.TAG_LOADER))
    if res.returncode != 0:
        raise PromoteError("model DDL replay failed: " + clip_error(res.stderr or res.stdout or "psql failed"))
    logger.info(f"{schema}.{table}: replayed {len(stmts)} model DDL statement(s) in {tgt.name}")
    return len(stmts)


def has_rows(schema, table, dbname):
    return bool(query_db_dicts(f"SELECT 1 AS x FROM {q(schema)}.{q(table)} LIMIT 1", dbname=dbname))


# -----------------------------------------------------------------------------
# staging of the apply: TEMP tables (local disk) or UNLOGGED tables in sweep_stage (cluster volume), decided by size
# -----------------------------------------------------------------------------
def staged_volume_mb(src, schema, table, delta):
    """Estimated volume one apply stages, in MB (UNCOMPRESSED): the SOURCE delta table, or the SOURCE table of a full copy (a partitioned
    table counts its partitions). Read in the source layer database."""
    rel = delta.get("delta_table") if (not delta["full"] and delta.get("delta_table")) else f"{q(schema)}.{q(table)}"
    rows = query_db_dicts(
        f"SELECT (pg_relation_size(to_regclass({lit(rel)})) + COALESCE((SELECT sum(pg_relation_size(relid)) FROM "
        f"pg_partition_tree(to_regclass({lit(rel)})) WHERE relid <> to_regclass({lit(rel)})), 0))::bigint AS b", dbname=src.database)
    try:
        return int(rows[0]["b"] or 0) / (1024 * 1024)
    except (IndexError, KeyError, ValueError, TypeError):
        return 0.0


def pick_staging(src, schema, table, delta, opts):
    """(StageNames, reason) of one apply: --staging / SWEEP_STAGING and --staging-min-mb / SWEEP_STAGING_MIN_MB (flag > env > default)."""
    mode, min_mb = staging_settings(opts.get("staging"), opts.get("staging_min_mb"))
    size = staged_volume_mb(src, schema, table, delta) if mode == "auto" else 0.0
    stage, why = choose_staging(size, mode, min_mb)
    if stage.cluster:
        try:
            require_stage_schema()
        except RuntimeError as e:
            raise PromoteError(str(e))
    return stage, why


# -----------------------------------------------------------------------------
# one delta of one table
# -----------------------------------------------------------------------------
# -----------------------------------------------------------------------------
# keyless tables: replaced as a whole (8.20)
# -----------------------------------------------------------------------------
def is_snapshot(src, tgt, mrow, delta):
    """
    True when this apply REPLACES the table (TRUNCATE + INSERT in one transaction), in every layer, gold and diamond included: a full copy of an
    Oracle table without any key in the source AND in the target layer (each delivery is the full table, there is nothing to match rows on). A key
    that only one of the two layers has means the keys are not applied everywhere yet: never a TRUNCATE.
    """
    schema, table = mrow["schema"], mrow["table"]
    if mrow["track"] != "oracle" or mrow["promote_mode"] == "upsert" or not delta["full"] or is_insert_only(schema, table):
        return False
    has_key = lambda db: bool(query_db_dicts(f"SELECT 1 AS x FROM pg_index WHERE indrelid = to_regclass({lit(q(schema) + '.' + q(table))}) AND indisunique LIMIT 1", dbname=db))
    if has_key(src.database) or has_key(tgt.database):
        return False
    if not table_columns(schema, table, src.database):
        return False
    if not has_rows(schema, table, src.database) and has_rows(schema, table, tgt.database):
        raise PromoteError(f"{schema}.{table} is empty in {src.name} but holds rows in {tgt.name}: it was NOT replaced (empty it by hand if the source is really empty)")
    return True


# -----------------------------------------------------------------------------
# insert-only tables: plain inserts in committed chunks (8.20)
# -----------------------------------------------------------------------------
def copy_ranges(src, schema, table, batch_rows):
    """[(partition, file node, first page, end page)] that cut the source table into pieces of about `batch_rows` rows: page ranges are read without a
    sort or an index, and the same range always holds the same rows, so an interrupted copy can go on after the last committed piece."""
    rel = lit(q(schema) + "." + q(table))
    out = []
    for r in query_db_dicts(f"SELECT t.relid::regclass::text AS rel, pg_relation_filenode(t.relid) AS node, "
                            f"(pg_relation_size(t.relid) / current_setting('block_size')::int)::bigint AS pages "
                            f"FROM (SELECT relid FROM pg_partition_tree(to_regclass({rel})) WHERE isleaf UNION SELECT to_regclass({rel}) "      # a table without partitions has no partition tree
                            f"WHERE NOT EXISTS (SELECT 1 FROM pg_partition_tree(to_regclass({rel})))) t WHERE t.relid IS NOT NULL ORDER BY t.relid::regclass::text", dbname=src.database):
        pages = int(r["pages"])
        if not pages:
            continue
        probe = min(pages, 200)
        n = int(query_db_dicts(f"SELECT count(*) AS n FROM {r['rel']} WHERE ctid < '({probe},0)'::tid", dbname=src.database)[0]["n"])
        step = max(1, int(batch_rows * probe / n)) if n else pages
        out += [(r["rel"], int(r["node"]), a, min(a + step, pages)) for a in range(0, pages, step)]
    return out


COPY_TAG = "insert-only copy"


def committed_ranges(uri, schema, table):
    """{(partition, file node): end page} and the last delta number of an interrupted copy into this layer (from load_history); ({}, None) = none."""
    done, last = {}, None
    for r in query_db_dicts(f"SELECT message FROM {CTL_SCHEMA}.load_history WHERE uri = {lit(uri)} AND target_schema = {lit(schema)} AND target_table = {lit(table)} "
                            f"AND status = 'SUCCESS' AND message LIKE '{COPY_TAG} %' ORDER BY id"):
        m = re.fullmatch(COPY_TAG + r" up to delta (\S+): (.+)@(\d+) pages (\d+)-(\d+)", r["message"])
        if m:
            last = m.group(1)
            key = (m.group(2), int(m.group(3)))
            done[key] = max(done.get(key, 0), int(m.group(5)))
    return done, last


def apply_insert_only(src, tgt, mrow, delta, opts, meta_cache):
    """
    One delta - or the full copy - of an insert-only table: plain INSERTs, no upsert, no sort, no search for duplicates; a row whose key is taken goes to
    sweep_ctl.load_rejects (DUPLICATE_KEY). A delta (one batch of the bronze load) is one transaction. A full copy (Day 1) needs an EMPTY target and is
    committed piece by piece (about SWEEP_DELTA_BATCH_ROWS rows each); the deltas count as applied only after the last piece, and a run that was
    interrupted goes on after the last committed piece.
    """
    from track_oracle.oracle_06_delta import DEFAULT_DELTA_BATCH_ROWS, delta_batch_rows
    from track_oracle.oracle_06_plain import HEADER, chunk_apply_sql, chunk_begin_sql
    schema, table, track, seq = mrow["schema"], mrow["table"], mrow["track"], delta["seq"]
    name = f"{schema}.{table}"
    tmeta, plan, raw_cols, resolution = resolve_move(src, tgt, mrow, delta, opts, meta_cache)
    stage, stage_why = pick_staging(src, schema, table, delta, opts)
    uri = f"promote://{src.name}/{name}#{seq if seq is not None else 'full'}"
    origin = delta.get("origin_layer") or src.name
    downstream = tgt.downstream is not None
    transport = opts["transport"]
    trig = probe_trigger_mode() if tgt.trigger_mode == "auto" else tgt.trigger_mode
    col_list = ", ".join(q(x) for x in raw_cols)
    fmt = "FORMAT text" if transport == "stream" else "FORMAT csv, HEADER true"
    options = "-c synchronous_commit=off " + sweep_audit.session_options(sweep_audit.TAG_LOADER)
    n = lambda kind: f"(SELECT COALESCE(sum(n), 0) FROM _c WHERE k = '{kind}')"
    out = {"inserted": 0, "updated": 0, "unchanged": 0, "rejected": 0, "staging": stage.label(), "staging_why": stage_why}
    if downstream:
        ensure_delta_table(schema, table)
    batch, begun = delta_batch_rows() or DEFAULT_DELTA_BATCH_ROWS, time.time()

    def promote_log(inserted, rejected):
        return (f"INSERT INTO {CTL_SCHEMA}.promote_log (run_id, source_layer, target_layer, target_schema, target_table, track, seq, mode, inserted, updated, "
                f"unchanged, rejected, status, started_at, finished_at) VALUES ({lit(opts['run_id'])}, {lit(src.name)}, {lit(tgt.name)}, {lit(schema)}, {lit(table)}, "
                f"{lit(track)}, {'NULL' if seq is None else int(seq)}, 'insert_only', {inserted}, 0, 0, {rejected}, 'SUCCESS', {started_sql(begun)}, clock_timestamp());\n")

    def piece(select_sql, message, capture, before_sql, tail):
        """One committed transaction: the rows of `select_sql` from the source database."""
        argv = source_argv(layer_conn(src), f"COPY ({select_sql}) TO STDOUT WITH ({fmt}, ENCODING 'UTF8')")
        if transport == "stream":
            copy = f"\\copy {stage.raw} ({col_list}) FROM STDIN WITH (FORMAT text, ENCODING 'UTF8');\n{STREAM_MARK}\n"
        else:
            copy = f"\\copy {stage.raw} ({col_list}) FROM PROGRAM '{program_literal(argv)}' WITH (FORMAT csv, HEADER true, ENCODING 'UTF8');\n"
        script = (HEADER + chunk_begin_sql(schema, table, raw_cols, tmeta, trig, stage, pre_sql=timeout_sql(tgt)) + copy +
                  chunk_apply_sql(schema, table, resolution.table_cols, tmeta, plan, trig, stage, uri, capture=capture, col_map=resolution.col_map,
                                  defaults=resolution.defaults, audit="copy", track=track, message=message, always_register=True) +
                  history_insert_sql(track, tgt.name, "promote", opts["run_id"], uri, schema, table, read=n("raw"), inserted=n("inserted"), updated="0",
                                     unchanged="0", rejected=n("rejected"), dup="0", message=message, before_sql=before_sql) + tail +
                  "SELECT '@@COUNTS@@' || json_object_agg(k, n) FROM _c;\nCOMMIT;\n")
        res = run_apply_script(script, transport, argv, options)
        if res.returncode != 0:
            raise PromoteError(clip_error(res.stderr or res.stdout or "psql failed"))
        counts = parse_output(res.stdout)[0]
        sent = getattr(res, "source_lines", None)
        if transport == "stream" and sent is not None and int(counts.get("raw", 0)) != sent:
            raise PromoteError(f"stream transport defect on {name}: the source sent {sent} row(s) but {counts.get('raw')} were staged in {tgt.name}")
        out["inserted"] += counts.get("inserted", 0)
        out["rejected"] += counts.get("rejected", 0)
        return counts

    filled = has_rows(schema, table, tgt.database)
    baseline = "NULL" if filled else "0"                          # rows before the first recorded load: 0, or not counted (never a count(*) of a big table)
    if not delta["full"]:
        run_psql(f"DELETE FROM {CTL_SCHEMA}.load_rejects WHERE uri = {lit(uri)} AND target_schema = {lit(schema)} AND target_table = {lit(table)}")
        capture = {"run_id": opts["run_id"], "layer": origin, "uris": uri, "downstream": downstream, "seq": seq, "strict": delta.get("strict", True)}
        piece(f"SELECT {col_list} FROM {delta['delta_table']} WHERE _seq = {int(seq)} ORDER BY _row_no", delta.get("message"), capture, baseline,
              promote_log(n("inserted"), n("rejected")) + sequence_sql(schema, table, tmeta))
        return out

    # ---- full copy, piece by piece
    covers = delta.get("covers") or ([seq] if seq is not None else [])
    upto = str(covers[-1]) if covers else "none"
    done, was = committed_ranges(uri, schema, table)
    if done and not filled:                                       # somebody emptied the target to start again
        run_psql(f"UPDATE {CTL_SCHEMA}.load_history SET status = 'DISCARDED' WHERE uri = {lit(uri)} AND target_schema = {lit(schema)} AND target_table = {lit(table)} "
                 f"AND message LIKE '{COPY_TAG} %'")
        done = {}
    ranges = copy_ranges(src, schema, table, batch)
    if done:
        nodes = {(rel, node) for rel, node, _a, _b in ranges}
        if was != upto or not set(done) <= nodes:
            raise PromoteError(f"the full copy of {name} into {tgt.name} was interrupted and {src.name} changed since then (new loads or a rewritten table): it cannot be "
                               f"resumed. TRUNCATE {name} in {tgt.name} and promote again")
        logger.info(f"{name}: the full copy into {tgt.name} goes on after the pieces an earlier run committed")
    elif filled:
        raise PromoteError(f"{name} is an insert-only table and already holds rows in {tgt.name}: a full copy would insert them twice. "
                           f"TRUNCATE it in {tgt.name} first when it really has to be copied again")
    else:
        run_psql(f"DELETE FROM {CTL_SCHEMA}.load_rejects WHERE uri = {lit(uri)} AND target_schema = {lit(schema)} AND target_table = {lit(table)}")
    t0, first = time.time(), not done
    for i, (rel, node, a, b) in enumerate(ranges, 1):
        a = max(a, done.get((rel, node), 0))
        if a >= b:
            continue
        counts = piece(f"SELECT {col_list} FROM {rel} WHERE ctid >= '({a},0)'::tid AND ctid < '({b},0)'::tid", f"{COPY_TAG} up to delta {upto}: {rel}@{node} pages {a}-{b}",
                       None, baseline if first else "NULL", "")
        first = False
        logger.info(f"{name}: piece {i}/{len(ranges)} -> {tgt.name} committed: {counts.get('inserted', 0):,} inserted, {counts.get('rejected', 0):,} rejected "
                    f"({out['inserted']:,} rows in {time.time() - t0:.0f}s)")
    tot = lambda col: (f"(SELECT COALESCE(sum({col}), 0) FROM {CTL_SCHEMA}.load_history WHERE uri = {lit(uri)} AND target_schema = {lit(schema)} "
                       f"AND target_table = {lit(table)} AND status = 'SUCCESS' AND message LIKE '{COPY_TAG} %')")
    fin = f"BEGIN;\nSELECT pg_advisory_xact_lock(hashtextextended({lit('sweep_delta:' + schema + '.' + table)}, 0));\n"
    if covers:
        if delta.get("strict", True):
            fin += (f"DO $chk$ DECLARE l bigint; BEGIN SELECT COALESCE(max(seq), 0) INTO l FROM {REGISTRY} WHERE target_schema = {lit(schema)} AND target_table = {lit(table)}; "
                    f"IF l + 1 <> {int(covers[0])} THEN RAISE EXCEPTION 'sequence gap: delta {int(covers[0])} of {name} cannot be applied after delta %', l; END IF; END $chk$;\n")
        for x in covers:
            rows = tot("rows_inserted") if x == covers[0] else "0"
            fin += (f"INSERT INTO {REGISTRY} (run_id, seq, target_schema, target_table, origin_layer, source_uris, rows_inserted, rows_updated, rows_total, full_copy, "
                    f"delta_table, columns, status, message) VALUES ({lit(opts['run_id'])}, {int(x)}, {lit(schema)}, {lit(table)}, {lit(origin)}, {lit(uri)}, {rows}, 0, {rows}, "
                    f"true, NULL, {lit(','.join(resolution.table_cols))}, 'SUCCESS', {lit(f'full copy in pieces of about {batch:,} rows')});\n")
    run_psql(HEADER + fin + promote_log(tot("rows_inserted"), tot("rows_rejected")) + sequence_sql(schema, table, tmeta) + "COMMIT;\n", timeout=c.LOAD_TIMEOUT)
    return out


def resolve_move(src, tgt, mrow, delta, opts, meta_cache):
    """(target table meta, load plan, columns read from the source, column resolution) of one move; raises PromoteError on schema drift BEFORE any data is read."""
    from track_oracle.oracle_06_pipeline import plan_load
    schema, table = mrow["schema"], mrow["table"]
    rules = rules_for(opts.get("fe_rules") or [], schema, table)       # the FE rules of the TARGET layer (sweep_ctl.fe_ddl_rules)
    tmeta = meta_cache.get((schema, table)) or load_table_meta(schema, table)
    meta_cache[(schema, table)] = tmeta
    would_add = (opts.get("dry_added") or {}).get((schema, table)) if opts.get("dry_run") else None
    if would_add:                    # dry run: the columns of a model DDL replay count as present (copied from the source column)
        src_meta = {n: g for n, g in table_columns(schema, table, src.database)}
        tmeta = dict(tmeta)
        tmeta["columns"] = dict(tmeta["columns"])
        for n in would_add:
            if n not in tmeta["columns"] and n in src_meta:
                tmeta["columns"][n] = {"type": "text", "notnull": False, "hasdef": True, "identity": "", "generated": ""}
    if rules.skip:
        raise PromoteError(f"SKIP table {schema}.{table} was dropped by an FE file in {tgt.name} (skip-table rule)")
    if not tmeta["columns"]:
        raise PromoteError(f"table {schema}.{table} does not exist in {tgt.database}: tables are created by Steps 04/05 or a "
                           f"controlled migration, never by promote")

    # ---- columns to move and the schema drift check (BEFORE any data is read)
    if delta["full"]:
        src_cols = table_columns(schema, table, src.database)
        if not src_cols:
            raise PromoteError(f"table {schema}.{table} does not exist in the source layer {src.name}")
        file_cols = [n for n, g in src_cols if not g]          # the six audit columns travel as data
    else:
        file_cols = [x for x in delta["columns"] if x]
    # the columns of the source map onto the table through the FE rules of the target layer (ignore / rename / default);
    # a source column the table lacks and no rule covers is still schema drift - an unexpected change is never hidden
    missing = [x for x in file_cols if x not in rules.ignore and rules.rename.get(x, x) not in tmeta["columns"]]
    if missing:
        raise PromoteError(f"schema drift: column(s) {', '.join(missing)} of {src.name}.{schema}.{table} are missing in {tgt.name}; "
                           f"no automatic ALTER is ever made - the Database team adds them with a controlled migration, "
                           f"or an FE file maps them (`-- sweep:ignore-column` / `rename-column`, docs/fe_ddl.md)")
    resolution = resolve_columns(file_cols, tmeta["columns"], rules)
    if resolution.problem:
        raise PromoteError(f"schema drift: {resolution.problem}")
    raw_cols = [x for x in file_cols if x not in resolution.ignored]          # what is copied from the source
    plan, problem = plan_load(tmeta, resolution.table_cols)
    if problem:
        raise PromoteError(f"schema drift: {problem}" if "NOT NULL" in problem else problem)
    return tmeta, plan, raw_cols, resolution


def apply_one(src, tgt, mrow, delta, opts, meta_cache):
    """
    Applies one delta (or a full copy) of schema.table to the target layer in ONE transaction.
    delta: {"seq": int | None, "full": bool, "columns": [..], "delta_table": str | None, "origin_layer": str}
    Returns {"inserted", "updated", "unchanged", "rejected"}; raises PromoteError.
    """
    from track_oracle.oracle_06_pipeline import build_staged_script
    schema, table, track = mrow["schema"], mrow["table"], mrow["track"]
    mode, policy = mrow["promote_mode"], mrow["conflict_policy"]
    if is_insert_only(schema, table, track) and track == "oracle" and not opts["dry_run"]:
        return apply_insert_only(src, tgt, mrow, delta, opts, meta_cache)
    snapshot = is_snapshot(src, tgt, mrow, delta)
    tmeta, plan, raw_cols, resolution = resolve_move(src, tgt, mrow, delta, opts, meta_cache)
    header_cols = resolution.table_cols                                       # the table columns that are loaded (incl. default columns)

    stage, stage_why = pick_staging(src, schema, table, delta, opts)
    keyed = plan["arbiter"] is not None
    if mode == "upsert" and not keyed:
        # a full copy into an EMPTY keyless table (the keys come later, from Step 07) is a plain insert: nothing to match on, nothing to overwrite -
        # for every track, a model_output row included (7.4.2)
        empty = delta["full"] and query_db_dicts(f"SELECT NOT EXISTS (SELECT 1 FROM {q(schema)}.{q(table)}) AS e")[0]["e"].lower() in ("t", "true")
        if not empty and track == "model_output":
            logger.warning(f"{schema}.{table}: no primary key, the whole table is replaced in {tgt.name}" + (" (rows the application changed there are lost)" if tgt.final else ""))
            mode = "replace"
        elif not empty:
            raise PromoteError(f"{schema}.{table} has no key in {tgt.name} but promote_mode is upsert and the table already has rows: "
                               f"use insert_only or replace (or add the primary key first)")
        else:
            mode = "insert_only"
    keep_target = policy == "keep_target" or (mode == "insert_only" and keyed)
    replace = mode == "replace" or snapshot
    tgt_sql = f"{q(schema)}.{q(table)}"
    apply_pre = ""
    if replace:
        apply_pre = f"TRUNCATE TABLE {tgt_sql};\n"
    elif mode == "insert_only" and not keyed and delta["full"]:      # keyless: only rows the target does not have yet
        cl = ", ".join(q(x) for x in header_cols)
        apply_pre = (f"{stage.create_as(stage.novel)} SELECT {cl} FROM {stage.stg} EXCEPT ALL SELECT {cl} FROM {tgt_sql};\n"
                     f"DELETE FROM {stage.stg};\nINSERT INTO {stage.stg} (_row_no, {cl}) SELECT row_number() OVER (), {cl} FROM {stage.novel};\n")

    if delta.get("model"):
        # existing rows only, and every other column keeps the value it has here (the table is locked: see plain_if_empty)
        filled = [x for x in delta["model"] if x in header_cols]
        if not keyed or not filled:
            logger.warning(f"{schema}.{table}: the changes of the data model cannot be compared in {tgt.name}: " + ("no primary key" if not keyed else f"no column {', '.join(delta['model'])}"))
            return {"inserted": 0, "updated": 0, "unchanged": 0, "rejected": 0}
        keys = plan["arbiter"]["cols"]
        same = " AND ".join(f"t.{q(k)} = s.{q(k)}" for k in keys)
        rest = [x for x in header_cols if x not in {*keys, *filled, "modifiedby", "modifieddate"}]
        apply_pre = f"DELETE FROM {stage.stg} s WHERE NOT EXISTS (SELECT 1 FROM {tgt_sql} t WHERE {same});\n"
        if rest:
            apply_pre += f"UPDATE {stage.stg} s SET {', '.join(f'{q(x)} = t.{q(x)}' for x in rest)} FROM {tgt_sql} t WHERE {same};\n"
        mode = "upsert"
    seq = delta["seq"]
    uri = f"promote://{src.name}/{schema}.{table}#{seq if seq is not None else 'model' if delta.get('model') else 'full'}"
    capture = {"run_id": opts["run_id"], "layer": delta.get("origin_layer") or src.name,
               "full": (delta["full"] and track != "model_output") or replace, "uris": uri,
               "downstream": tgt.downstream is not None, "seq": seq, "strict": delta.get("strict", True)}
    if delta.get("model") or seq is None and track != "model_output":
        capture = None                     # a full copy that covers no registered delta leaves only the promote_log row
    log_sql = (f"INSERT INTO {CTL_SCHEMA}.promote_log (run_id, source_layer, target_layer, target_schema, target_table, track, seq, mode, "
               f"inserted, updated, unchanged, rejected, status, finished_at) VALUES ({lit(opts['run_id'])}, {lit(src.name)}, {lit(tgt.name)}, "
               f"{lit(schema)}, {lit(table)}, {lit(track)}, {'NULL' if seq is None else int(seq)}, {lit(mode)}, "
               f"(SELECT n FROM _c WHERE k = 'inserted'), (SELECT n FROM _c WHERE k = 'updated'), (SELECT n FROM _c WHERE k = 'unchanged'), "
               f"(SELECT n FROM _c WHERE k = 'rejected'), 'SUCCESS', clock_timestamp());")            # started_at: the start of the transaction (default)
    _c = lambda k: f"(SELECT n FROM _c WHERE k = '{k}')"
    log_sql += "\n" + history_insert_sql(track, tgt.name, "promote", opts["run_id"], uri, schema, table,
                                         read=_c("raw"), inserted=_c("inserted"), updated=_c("updated"), unchanged=_c("unchanged"),
                                         rejected=_c("rejected"), dup=_c("dup"), reset=replace)
    transport = opts["transport"]
    argv = source_argv(layer_conn(src), source_copy_sql(raw_cols, schema, table, seq, delta["delta_table"], fmt="text" if transport == "stream" else "csv"))
    if transport == "stream":
        col_list = ", ".join(q(x) for x in raw_cols)
        # text format on both sides (7.4.2): never a row for the end-of-data marker `\\.` (a PostgreSQL 18 server loaded it as a data row of a CSV copy)
        copy_from, stream_cmd = f"\\copy {stage.raw} ({col_list}) FROM STDIN WITH (FORMAT text, ENCODING 'UTF8');\n{STREAM_MARK}\n", ""
    else:
        copy_from, stream_cmd = None, program_literal(argv)
    trig = probe_trigger_mode() if tgt.trigger_mode == "auto" else tgt.trigger_mode
    dry = opts["dry_run"]
    if capture and capture["downstream"] and not dry:
        ensure_delta_table(schema, table)          # this layer records its own delta for the next hop
    script = build_staged_script(
        schema, table, header_cols, stream_cmd, tmeta, plan, trig, 0, uri, log_sql, track=track, copy_from=copy_from,
        keep_target=keep_target, capture=None if dry else capture, pre_sql=timeout_sql(tgt), apply_pre_sql=apply_pre,
        post_sql=sequence_sql(schema, table, tmeta) + (covered_registry_sql(schema, table, opts["run_id"], uri, header_cols,
                                                                            delta.get("origin_layer") or src.name, seq, delta["covers"])
                                                       if capture and len(delta.get("covers") or ()) > 1 else ""),
        raw_cols=raw_cols, col_map=resolution.col_map, defaults=resolution.defaults, audit="copy",
        plain_if_empty=bool(delta["full"]) and keyed and not replace, stage=stage,
        dry_run_sql=(apply_pre if delta.get("model") else "") + dry_run_counts_sql(tgt_sql, header_cols, tmeta["columns"], plan, keep_target, replace, stage.stg) if dry else None)
    tag_opt = sweep_audit.session_options(sweep_audit.TAG_MODEL if track == "model_output" else sweep_audit.TAG_LOADER)      # session tag by track
    res = run_apply_script(script, transport, argv, ("-c synchronous_commit=off" if not dry else "-c statement_timeout=0") + " " + tag_opt)
    if os.environ.get("SWEEP_PROMOTE_DEBUG_DIR"):          # keeps the generated script and its output for troubleshooting
        d = Path(os.environ["SWEEP_PROMOTE_DEBUG_DIR"])
        d.mkdir(parents=True, exist_ok=True)
        (d / f"{tgt.name}_{schema}.{table}_{seq if seq is not None else 'full'}.sql").write_text(
            script + "\n-- STDOUT\n" + (res.stdout or "") + "\n-- STDERR\n" + (res.stderr or ""))
    counts, summary, reject_rows = parse_output(res.stdout)
    sent = getattr(res, "source_lines", None)
    if transport == "stream" and res.returncode == 0 and sent is not None and counts.get("raw") is not None and int(counts["raw"]) != sent:
        raise PromoteError(f"stream transport defect on {schema}.{table}: the source sent {sent} row(s) but {int(counts['raw'])} were staged in {tgt.name}")
    if res.returncode != 0:
        if reject_rows and not dry:
            try:
                persist_failed_file_rejects(uri, schema, table, reject_rows, track=track)
            except RuntimeError as e:
                logger.warning(f"could not store the rejected rows of {uri}: {e}")
        raise PromoteError(clip_error(res.stderr or res.stdout or "psql failed"))
    if dry:
        counts = _parse_dry(res.stdout)
    out = {k: int(counts.get(k, 0)) for k in ("inserted", "updated", "unchanged", "rejected")}
    out["staging"], out["staging_why"] = stage.label(), stage_why
    return out


# -----------------------------------------------------------------------------
# planning the deltas of one table
# -----------------------------------------------------------------------------
def plan_deltas(src, tgt, mrow, opts):
    """
    The deltas to apply to schema.table in order. Raises PromoteError for a gap (a delta that cannot be applied yet) or a purged delta. [] means the table is up to date.
    A table that this layer never got and that is empty gets a copy of the whole source table when the deltas alone would not be complete.
    """
    schema, table, track = mrow["schema"], mrow["table"], mrow["track"]
    last = target_last_seq(schema, table)
    reset = source_reset_seq(src, schema, table)
    if reset > last:                       # the source table was reset: what this layer had not applied yet is gone, the numbering goes on after the marker
        if not opts["dry_run"]:
            run_psql(reset_marker_sql(schema, table, reset, opts["run_id"], src.name))
        last, had = reset, last
    else:
        had = last
    pending = source_deltas(src, schema, table, last)
    everything = query_db_dicts(f"SELECT 1 AS x FROM {REGISTRY} WHERE target_schema = {lit(schema)} AND target_table = {lit(table)} LIMIT 1",
                                dbname=src.database)
    if track == "model_output" and not everything:
        # the data-model scripts write these tables directly: compare the whole source table, apply only what differs
        return [{"seq": None, "full": True, "columns": [], "delta_table": None, "origin_layer": src.name}]
    whole = lambda seq: [{"seq": seq, "full": True, "columns": [], "delta_table": None, "origin_layer": src.name, "strict": False,      # noqa: E731
                          **({"covers": [seq] if seq is not None else []} if is_insert_only(schema, table, track) else {})}]
    if opts["full"]:
        return whole(pending[-1]["seq"] if pending else None) if (pending or opts["force_full_without_delta"]) else []
    if not pending:
        return []
    first = pending[0]
    if had == 0 and not first["full_copy"] and not (is_insert_only(schema, table, track) and "(empty table)" in (first["message"] or "")) \
            or had == 0 and (first["seq"] != last + 1 or any(d["purged_at"] for d in pending)):
        if not has_rows(schema, table, tgt.database) and has_rows(schema, table, src.database):
            logger.info(f"{schema}.{table}: {tgt.name} never got this table and it is empty: the whole table is copied")
            return whole(pending[-1]["seq"])
    expect = last + 1
    out = []
    for d in pending:
        if d["seq"] != expect:
            raise PromoteError(f"sequence gap: expected delta {expect} of {schema}.{table} but the source offers {d['seq']}; the "
                               f"table has no baseline in {tgt.name} yet - run `promote --full` for it first")
        if d["purged_at"]:
            how = (f"make a new copy: `python3 sweep.py layers copy --from {src.name} --to {tgt.name} --replace`" if tgt.extra
                   else "run `promote --full` to resynchronize")
            raise PromoteError(f"delta {d['seq']} of {schema}.{table} was purged from {src.name}; {how}")
        out.append({"seq": d["seq"], "full": d["full_copy"], "columns": (d["columns"] or "").split(","),
                    "delta_table": d["delta_table"] or None, "origin_layer": d["origin_layer"] or src.name, "message": d["message"]})
        expect += 1
    if is_insert_only(schema, table, track):
        # the source table already holds the rows of EVERY pending delta: with a full copy among them one copy covers them all (a delta applied after it
        # would insert its rows twice)
        if any(d["full"] for d in out):
            return [dict(out[0], full=True, delta_table=None, covers=[d["seq"] for d in out])]
        if had == 0 and out[0]["seq"] == last + 1 and "(empty table)" in (out[0]["message"] or ""):
            return out                                       # the table was empty before its first delta: the deltas are the whole table
    return collapse_full_copies(out)


def filled_twice(src, mrow):
    """
    The columns a data model fills in a table that a load fills too (bcs.bank: Oracle and DM02), in a hop after silver; [] for every other table. The registry knows only the
    loads, so what the model changed in silver needs a comparison of its own (8.61). A table that only models write is compared as a whole anyway (plan_deltas).
    """
    from engine.evolution.sweep_models import discover
    if src.upstream is None or is_insert_only(mrow["schema"], mrow["table"], mrow.get("track")):
        return []
    schema, table = mrow["schema"], mrow["table"]
    try:
        if not any((r["schema"], r["table"]) == (schema, table) and r["track"] == "model_output" for r in manifest_rows(get_layer("silver"))):
            return []
        models = [m for m in discover() if f"{schema}.{table}" in m.outputs]
    except LayerError:
        return []
    if not models or not query_db_dicts(f"SELECT 1 AS x FROM {REGISTRY} WHERE target_schema = {lit(schema)} AND target_table = {lit(table)} LIMIT 1", dbname=src.database):
        return []
    names = sorted({x for m in models for x in m.output_columns.get(f"{schema}.{table}", [])})
    if not names:
        logger.warning(f"{schema}.{table}: filled by a load and by {', '.join(m.name for m in models)}, which does not say in output_columns which columns it fills: "
                       "its changes stay in silver")
    return names


def collapse_full_copies(deltas):
    """
    A run of CONSECUTIVE full-copy registry entries of one table (the part files of a --fast-bulk load: part1, part2, ...) is ONE apply: a full
    copy takes the whole source table, so copying it once per part would repeat the same work. The collapsed entry keeps the first sequence
    number (the next one the target expects) and lists every covered one in `covers`; apply_one registers them all in the target, so the strict
    sequence order of the next hop holds. Captured deltas and a lone full copy are untouched.
    """
    out = []
    for d in deltas:
        if out and d["full"] and out[-1]["full"] and d["seq"] is not None and out[-1]["seq"] is not None:
            out[-1]["covers"].append(d["seq"])
            continue
        out.append(dict(d, covers=[d["seq"]]) if d["full"] and d["seq"] is not None else d)
    return out


def covered_registry_sql(schema, table, run_id, uri, columns, origin, seq, covers):
    """Registry rows for the sequences a collapsed full copy covers besides its own (written only when the copy itself was registered)."""
    return "".join(
        f"INSERT INTO {REGISTRY} (run_id, seq, target_schema, target_table, origin_layer, source_uris, rows_inserted, rows_updated, rows_total, "
        f"full_copy, delta_table, columns, status, message) SELECT {lit(run_id)}, {int(s)}, {lit(schema)}, {lit(table)}, {lit(origin)}, {lit(uri)}, "
        f"0, 0, 0, true, NULL, {lit(','.join(columns))}, 'SUCCESS', {lit(f'covered by the full copy of delta {int(seq)} (one copy for several parts)')} "
        f"WHERE EXISTS (SELECT 1 FROM {REGISTRY} WHERE target_schema = {lit(schema)} AND target_table = {lit(table)} AND seq = {int(seq)});\n"
        for s in covers if s != seq)


def record_failure(src, tgt, mrow, delta, message, opts, started=None):
    """FAILED row in promote_log (autocommit, the data transaction rolled back)."""
    try:
        run_psql(f"INSERT INTO {CTL_SCHEMA}.promote_log (run_id, source_layer, target_layer, target_schema, target_table, track, seq, mode, "
                 f"status, message, started_at, finished_at) VALUES ({lit(opts['run_id'])}, {lit(src.name)}, {lit(tgt.name)}, {lit(mrow['schema'])}, "
                 f"{lit(mrow['table'])}, {lit(mrow['track'])}, {'NULL' if delta.get('seq') is None else int(delta['seq'])}, "
                 f"{lit(mrow['promote_mode'])}, 'FAILED', {lit(message)}, {started_sql(started)}, clock_timestamp());")
    except RuntimeError as e:
        logger.error(f"could not record the failure of {mrow['schema']}.{mrow['table']}: {e}")
    seq = delta.get("seq")
    record_history_failure(mrow["track"], tgt.name, "promote", opts["run_id"],
                           f"promote://{src.name}/{mrow['schema']}.{mrow['table']}#{seq if seq is not None else 'full'}",
                           mrow["schema"], mrow["table"], message, started=started)


def check_partition_children(tgt, mrow, partition_children):
    """Before any row of a partitioned parent is moved: every child the manifest lists under it must exist under that parent in the target database."""
    parent = f"{mrow['schema']}.{mrow['table']}"
    want = partition_children.get(parent, [])
    if not want:
        return
    have = {(r["cs"].lower(), r["ct"].lower()) for r in query_db_dicts(
        f"SELECT cn.nspname AS cs, c.relname AS ct FROM pg_inherits i JOIN pg_class c ON c.oid = i.inhrelid JOIN pg_namespace cn ON cn.oid = c.relnamespace "
        f"WHERE i.inhparent = to_regclass({lit(q(mrow['schema']) + '.' + q(mrow['table']))})", dbname=tgt.database)}
    missing = [f"{s}.{t}" for s, t in want if (s, t) not in have]
    if missing:
        raise PromoteError(f"partition(s) {', '.join(missing[:5])}{' ...' if len(missing) > 5 else ''} listed in the {tgt.name} manifest under {parent} "
                           f"do not exist in {tgt.database}: nothing was copied (create them: the DDL of Step 04 / a controlled migration)")


def promote_table(src, tgt, mrow, opts, meta_cache):
    """Applies every pending delta of one table in sequence order; stops at the first failure. Returns a result dict."""
    name = f"{mrow['schema']}.{mrow['table']}"
    res = {"table": name, "track": mrow["track"], "mode": mrow["promote_mode"], "inserted": 0, "updated": 0, "unchanged": 0,
           "rejected": 0, "deltas": 0, "status": "UP_TO_DATE", "message": ""}
    if rules_for(opts.get("fe_rules") or [], mrow["schema"], mrow["table"]).skip:     # dropped by an FE file of the target layer
        res.update(status="SKIPPED", message=f"table {name} was dropped by an FE file in {tgt.name} (skip-table rule)")
        logger.warning(f"{name}: {res['message']}")
        return res
    try:
        deltas = with_lock_retry(lambda: plan_deltas(src, tgt, mrow, opts))
        mine = [] if any(d["seq"] is None for d in deltas) else filled_twice(src, mrow)
        if mine:                                # last: every row is read, only the columns of the data model can change
            deltas = deltas + [{"seq": None, "full": True, "columns": [], "delta_table": None, "origin_layer": src.name, "model": mine}]
    except (PromoteError, RuntimeError) as e:
        res.update(status="FAILED", message=clip_error(e))
        return res
    if deltas and mrow.get("kind") == "partitioned" and not opts["dry_run"]:
        try:
            check_partition_children(tgt, mrow, opts.get("partition_children") or {})
        except (PromoteError, RuntimeError) as e:
            res.update(status="FAILED", message=clip_error(e))
            logger.error(f"{name}: {res['message']}")
            return res
    if deltas:
        try:                                    # a data model's DDL (new table / column / index) arrives before the rows
            if replay_model_ddl(src, tgt, mrow, opts):
                meta_cache.pop((mrow["schema"], mrow["table"]), None)
        except (PromoteError, RuntimeError) as e:
            res.update(status="FAILED", message=clip_error(e))
            logger.error(f"{name}: {res['message']}")
            return res
    for d in deltas:
        t0 = time.time()
        try:
            r = apply_one(src, tgt, mrow, d, opts, meta_cache)
        except PromoteError as e:
            if str(e).startswith("SKIP"):
                res.update(status="SKIPPED", message=str(e)[5:].strip())
                logger.warning(f"{name}: {res['message']}")
            else:
                res.update(status="FAILED", message=clip_error(e))
                logger.error(f"{name}: delta {d['seq']} failed - {res['message']}")
                if not opts["dry_run"]:
                    record_failure(src, tgt, mrow, d, res["message"], opts, t0)
            return res
        except RuntimeError as e:
            res.update(status="FAILED", message=clip_error(e))
            logger.error(f"{name}: delta {d['seq']} failed - {res['message']}")
            if not opts["dry_run"]:
                record_failure(src, tgt, mrow, d, res["message"], opts, t0)
            return res
        for k in ("inserted", "updated", "unchanged", "rejected"):
            res[k] += r[k]
        res["deltas"] += 1
        res["cluster_staged"] = res.get("cluster_staged", 0) + (1 if r.get("staging") == "cluster" else 0)
        res["status"] = "DRY_RUN" if opts["dry_run"] else "SUCCESS"
        logger.info(f"{name}: {'changes of the data model' if d.get('model') else 'delta ' + str(d['seq'] if d['seq'] is not None else 'full')} -> {tgt.name}: inserted {r['inserted']}, updated {r['updated']}, "
                    f"unchanged {r['unchanged']}, rejected {r['rejected']} ({time.time() - t0:.1f}s; {r.get('staging_why', 'staging: temp')})")
    return res


# -----------------------------------------------------------------------------
# one hop
# -----------------------------------------------------------------------------
def check_hop(from_layer, to_layer):
    src, tgt = get_layer(from_layer), get_layer(to_layer)
    if tgt.upstream != src.name:
        raise LayerError(f"promote moves data ONE hop: {tgt.name!r} is filled from {tgt.upstream!r}, not from {src.name!r} "
                         f"(use --from {tgt.upstream} --to {tgt.name})" if tgt.upstream else f"{tgt.name!r} is the first layer; it is loaded from S3")
    return src, tgt


def select_rows(src, tgt, tables, logger_=logger, schemas=None):
    """Manifest rows of the target (enabled) that the source layer also owns, narrowed by --tables and --schemas."""
    from engine.core.sweep_targeting import Selector, SelectorError, parse_table_ref, split_list
    all_rows = manifest_rows(tgt, kinds=KINDS)             # every kind, to validate the manifest and to resolve partition children to their parent
    tgt_rows = [r for r in all_rows if r["kind"] in DATA_KINDS]        # promote moves tables and partitioned parents only: data goes ONCE, through the parent
    if not tgt_rows:
        raise LayerError(f"layer {tgt.name} has no enabled tables: {tgt.manifest_path} is missing or empty "
                         f"(python3 sweep.py layers init-manifests)")
    validate_manifest_rows(manifest_rows(tgt, kinds=KINDS, include_disabled=True), str(tgt.manifest_path))
    child_parent = {(r["schema"], r["table"]): r["parent"] for r in all_rows if r["kind"] == "partition"}
    resolved = []
    for t in (tables or []):                     # --tables naming a child: the parent runs instead (a child on its own would copy the data twice)
        sch, name = parse_table_ref(t)
        hit = [(k, par) for k, par in child_parent.items() if k[1] == name and (sch is None or k[0] == sch)]
        if hit:
            for k, par in hit:
                logger_.info(f"{k[0]}.{k[1]} is a partition of {par}: promote runs {par} (the data moves once, through the parent)")
                resolved.append(par)
        else:
            resolved.append(t)
    tables = list(dict.fromkeys(resolved))
    src_keys = {(r["schema"], r["table"]) for r in read_manifest(src)}
    sel = Selector(tables=[parse_table_ref(t) for t in (tables or [])], schemas={x.lower() for x in split_list(schemas)})
    try:
        sel.validate_tables([(r["schema"], r["table"]) for r in tgt_rows], what=f"the {tgt.name} manifest")
    except SelectorError as e:
        raise LayerError(str(e))
    rows = []
    for r in tgt_rows:
        if not sel.matches(r["schema"], r["table"]):
            continue
        if (r["schema"], r["table"]) not in src_keys:
            logger_.warning(f"{r['schema']}.{r['table']} is in the {tgt.name} manifest but not in the {src.name} manifest: skipped")
            continue
        rows.append(r)
    return rows


def fe_pending_between(src, tgt, failed=False):
    """
    Names of the FE files with statements that are done in the source layer and never ran in the target layer (None when a layer cannot be read); with `failed`
    also files whose statements failed there, which are tried again.
    """
    from engine.evolution.sweep_fe_ddl import due_statements, layer_state, list_files
    files = list_files()
    a, b = layer_state(src, files), layer_state(tgt, files)
    if a is None or b is None:
        return None
    return [y.file.name for x, y in zip(a, b) if y.applicable and any(failed or s.key not in y.rows for s in due_statements(y, x))]


def promote(from_layer, to_layer, tables=None, full=False, dry_run=False, workers=4, transport=None, force_full_without_delta=False,
            staging=None, staging_min_mb=None, schemas=None):
    """
    Moves data one hop (`schemas` / `tables` narrow it; every selected schema must be in the target manifest). Returns (results, exit_code). Tables are processed parent-first, level by level (all tables of a level
    finish before the next level starts, workers in parallel inside a level); every table is its own transaction. FE files the target layer still lacks
    and models without a success on the current data are named in the log, they do not stop the promote (8.52).
    """
    from track_oracle.oracle_06_order import plan_levels
    from engine.evolution.sweep_migrate import LATEST_VERSION
    src, tgt = check_hop(from_layer, to_layer)
    rows = select_rows(src, tgt, tables, schemas=schemas)
    if src.upstream is not None:                       # FE files start in silver, bronze has none
        pending = fe_pending_between(src, tgt)
        if pending:
            logger.warning(f"{tgt.name} lacks {len(pending)} FE file(s) that {src.name} applied: {', '.join(pending[:5])}{' ...' if len(pending) > 5 else ''}. A table that needs "
                           f"them fails, the others move on (python3 sweep.py fe-ddl apply --layer {tgt.name})")
    if src.name == "silver" and any(r["track"] == "model_output" for r in rows):
        import engine.evolution.sweep_models as sweep_models
        stale = sweep_models.stale_outputs(src)
        for r in rows:
            t = f"{r['schema']}.{r['table']}"
            if r["track"] == "model_output" and t in stale:
                logger.warning(f"{t}: {stale[t]}; the rows of its last successful run are promoted")
    sconn, tconn = layer_conn(src), layer_conn(tgt)
    if not same_credentials(sconn, tconn):
        raise LayerError("source and target layer must use the same host, port, user and password for the cross-database transfer "
                         "(the source psql inherits the target's credentials); check the connection in the settings file")
    results = []
    pc = {}
    for r in manifest_rows(tgt, kinds=("partition",)):
        pc.setdefault(r["parent"], []).append((r["schema"], r["table"]))
    opts = {"partition_children": pc, "run_id": current_run_id(), "full": full, "dry_run": dry_run, "transport": None, "force_full_without_delta": force_full_without_delta,
            "staging": staging, "staging_min_mb": staging_min_mb}
    with use_layer(tgt):
        from engine.pipeline.sweep_layers import identity_problem, verify_database
        verify_database(tgt)
        problem = identity_problem(src, dbname=src.database)
        if problem:
            raise LayerError(f"layer guard: {problem}. Nothing was changed.")
        try:
            c.check_postgres_version()      # the staged script validates values with pg_input_is_valid (PostgreSQL 16+)
        except RuntimeError as e:
            raise LayerError(str(e))
        for lay, dbname in ((src, src.database), (tgt, tgt.database)):
            done = {int(r["version"]) for r in query_db_dicts("SELECT version FROM sweep_ctl.schema_version", dbname=dbname)} \
                if _has_version_table(dbname) else set()
            if LATEST_VERSION not in done:
                raise LayerError(f"{dbname} (layer {lay.name}) is not migrated: run `python3 sweep.py migrate --layer {lay.name}` first")
        opts["transport"] = pick_transport(transport)
        ensure_reject_table()
        opts["fe_rules"] = load_rules()
        logger.info(f"promote {src.name} -> {tgt.name}: {len(rows)} table(s), transport {opts['transport']}, run {opts['run_id']}"
                    + (" [DRY RUN]" if dry_run else "") + (" [FULL]" if full else ""))
        jobs = [{"target_schema": r["schema"], "target_table": r["table"], "size_bytes": 0, "filename": f"{r['schema']}.{r['table']}", "row": r}
                for r in rows]
        levels = plan_levels(jobs) if jobs else []
        meta_cache = {}
        failed_tables = set()
        for level, files in levels:
            logger.info(f"level {level}: {len(files)} table(s)")
            with ThreadPoolExecutor(max_workers=max(1, int(workers))) as pool:
                futures = [pool.submit(promote_table, src, tgt, j["row"], opts, meta_cache) for j in files]
                for fut in futures:
                    r = fut.result()
                    results.append(r)
                    if r["status"] == "FAILED":
                        failed_tables.add(r["table"])
    failed = [r for r in results if r["status"] == "FAILED"]
    ok = sum(1 for r in results if r["status"] in ("SUCCESS", "DRY_RUN"))
    logger.info(f"promote {src.name} -> {tgt.name} finished: {ok} table(s) applied, {sum(1 for r in results if r['status'] == 'UP_TO_DATE')} up to date, "
                f"{sum(1 for r in results if r['status'] == 'SKIPPED')} skipped, {len(failed)} failed")
    n_cluster = sum(r.get("cluster_staged", 0) for r in results)
    if n_cluster:
        logger.info(f"promote {src.name} -> {tgt.name}: {n_cluster} apply(ies) staged in sweep_stage on the cluster volume (the others in temp tables)")
    for r in failed:
        logger.error(f"  FAILED {r['table']}: {r['message']}")
    code = EXIT_FAILED if failed else 0
    if not dry_run and results:                                    # post-promote verification: counts per table and partition, partition indexes, default partitions
        try:
            from engine.checks.sweep_reconcile import verify_hop
            gaps, extra = verify_hop(src, tgt, results)
        except (RuntimeError, LayerError) as e:
            gaps, extra = {"(verification)": f"could not run: {clip_error(e)}"}, {}
        for table, found in sorted(extra.items()):             # e.g. rows an FE file added: nothing is missing
            logger.warning(f"  EXTRA {table}: {found}")
            for r in results:
                if r["table"] == table:
                    r["message"] = (r["message"] + "; " if r["message"] else "") + found
        if gaps:
            logger.error(f"post-promote verification {src.name} -> {tgt.name}: {len(gaps)} table(s) with gaps (the data was NOT rolled back):")
            for table, found in sorted(gaps.items()):
                logger.error(f"  GAP {table}: {found}")
                for r in results:
                    if r["table"] == table:
                        r["message"] = (r["message"] + "; " if r["message"] else "") + "verification: " + found
            code = EXIT_FAILED
        else:
            logger.info(f"post-promote verification {src.name} -> {tgt.name}: "
                        + ("no row is missing, partitions and indexes match" if extra else "counts, partitions and indexes match"))
    return results, code


def _has_version_table(dbname):
    rows = query_db_dicts("SELECT to_regclass('sweep_ctl.schema_version') IS NOT NULL AS ok", dbname=dbname)
    return bool(rows) and rows[0]["ok"] in ("t", "true")


def write_promote_report(results, src, tgt, dry_run):
    from engine.core.sweep_common import ORACLE_REPORTS_DIR, generate_excel_report, get_timestamp
    report = ORACLE_REPORTS_DIR / f"{tgt.database.lower()}_promote_{src.name}_to_{tgt.name}_{get_timestamp()}.xlsx"
    summary = [{"Metric": "Hop", "Value": f"{src.name} -> {tgt.name}"}, {"Metric": "Dry run", "Value": dry_run},
               {"Metric": "Tables", "Value": len(results)},
               {"Metric": "Failed", "Value": sum(1 for r in results if r["status"] == "FAILED")}]
    generate_excel_report(report, {"Summary": summary, "Tables": results or [{"status": "nothing to do"}]})
    return report


# -----------------------------------------------------------------------------
# status matrix, purge, chain
# -----------------------------------------------------------------------------
def promote_status(tables=None, limit=10, schemas=None):
    """
    The delta x layer status matrix: for every table the latest `limit` deltas with their state in each layer
    (SUCCESS = applied, FAILED = last attempt failed, BLOCKED = previous layer has not applied it, PENDING = can be promoted).
    Returns (rows, layers).
    """
    layers = every_layer()
    reg = {}
    failures = {}
    for lay in layers:
        try:
            rows = query_db_dicts(f"SELECT target_schema AS s, target_table AS t, seq, status FROM {REGISTRY}", dbname=lay.database)
            fails = query_db_dicts(f"SELECT DISTINCT ON (target_schema, target_table, seq) target_schema AS s, target_table AS t, seq, status "
                                   f"FROM {CTL_SCHEMA}.promote_log WHERE target_layer = {lit(lay.name)} ORDER BY target_schema, target_table, seq, id DESC",
                                   dbname=lay.database)
        except RuntimeError as e:
            logger.warning(f"layer {lay.name}: registry not readable ({clip_error(e)})")
            rows, fails = [], []
        for r in rows:
            reg[(lay.name, r["s"], r["t"], int(r["seq"]))] = r["status"]
        for r in fails:
            if r["seq"] not in ("", None) and r["status"] == "FAILED":
                failures[(lay.name, r["s"], r["t"], int(r["seq"]))] = "FAILED"
    keys = sorted({(s, t, sq) for (_, s, t, sq) in reg})
    from engine.core.sweep_targeting import Selector, parse_table_ref, split_list
    sel = Selector(tables=[parse_table_ref(t) for t in (tables or [])], schemas={x.lower() for x in split_list(schemas)})
    per_table = defaultdict(list)
    for s, t, sq in keys:
        if sel.matches(s, t):
            per_table[(s, t)].append(sq)
    out = []
    for (s, t), seqs in sorted(per_table.items()):
        for sq in sorted(seqs, reverse=True)[:limit]:
            row = {"table": f"{s}.{t}", "seq": sq}
            fine = {None: True}
            for lay in layers:
                prev_ok = fine.get(lay.upstream, True)
                st = reg.get((lay.name, s, t, sq)) or failures.get((lay.name, s, t, sq))
                if st:
                    row[lay.name] = st
                else:
                    row[lay.name] = "PENDING" if prev_ok else "BLOCKED"
                fine[lay.name] = prev_ok and row[lay.name] == "SUCCESS"
            out.append(row)
    return out, [l.name for l in layers]


def format_status(rows, layers):
    if not rows:
        return "No deltas registered yet."
    w = max(len(r["table"]) for r in rows)
    lines = [f"{'table'.ljust(w)}  {'seq':>5}  " + "  ".join(l.ljust(11) for l in layers)]
    for r in rows:
        lines.append(f"{r['table'].ljust(w)}  {r['seq']:>5}  " + "  ".join(str(r[l]).ljust(11) for l in layers))
    return "\n".join(lines)


PURGE_COLS = "target_schema, target_table, seq, delta_table, purged_at, status, applied_at"


def registry_map(rows):
    """{(schema, table, seq): row} of delta_registry rows read with PURGE_COLS."""
    return {(r["target_schema"], r["target_table"], int(r["seq"])): r for r in rows}


def purge_state(source, later, days, now=None):
    """
    Sorts the stored deltas of one layer: `source` is its registry_map, `later` the registry_map of every main layer after it.
    {"ready": [(key, delta_table)], "needed": [key], "new": [key]}: ready = every later layer applied it at least `days` days ago,
    needed = a later layer has not applied it, new = every later layer applied it, but not long enough ago. The UI shows the same three groups.
    """
    now = now or datetime.now(timezone.utc)
    out = {"ready": [], "needed": [], "new": []}
    for key, r in source.items():
        if not r["delta_table"] or r["purged_at"]:
            continue
        applied = [m.get(key) for m in later]
        if any(a is None or a["status"] != "SUCCESS" for a in applied):
            out["needed"].append(key)
            continue
        last = max((datetime.strptime(canon_time(a["applied_at"]), "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=timezone.utc) if a["applied_at"] else now for a in applied), default=now)
        if (now - last).days >= days:
            out["ready"].append((key, r["delta_table"]))
        else:
            out["new"].append(key)
    return out


def purge_deltas(dry_run=False, retention_days=None, layer=None):
    """
    Removes delta rows once EVERY later layer applied them and SWEEP_DELTA_RETENTION_DAYS have passed since the last
    application, in every layer or only in `layer`. The registry row stays (purged_at is set); the data tables themselves are never touched.
    """
    days = RETENTION_DAYS if retention_days is None else int(retention_days)
    layers = chain()
    if layer is not None:
        layer = get_layer(layer).name
        if layer not in [l.name for l in layers[:-1]]:
            raise LayerError(f"--purge --layer: choose {', '.join(l.name for l in layers[:-1])} ({layer} has no deltas to purge: no main layer comes after it)")
    regs = {lay.name: registry_map(query_db_dicts(f"SELECT {PURGE_COLS} FROM {REGISTRY}", dbname=lay.database)) for lay in layers}
    now = datetime.now(timezone.utc)
    purged = []
    for i, lay in enumerate(layers[:-1]):
        if layer not in (None, lay.name):
            continue
        todo = purge_state(regs[lay.name], [regs[l.name] for l in layers[i + 1:]], days, now)["ready"]
        if not todo:
            continue
        logger.info(f"layer {lay.name}: {len(todo)} delta(s) can be purged" + (" [dry run]" if dry_run else ""))
        purged.extend((lay.name, k[0], k[1], k[2]) for k, _ in todo)
        if dry_run:
            continue
        with use_layer(lay):
            for (s, t, sq), table in todo:
                run_psql(f"DELETE FROM {table} WHERE _seq = {sq};\n"
                         f"UPDATE {REGISTRY} SET purged_at = now() WHERE target_schema = {lit(s)} AND target_table = {lit(t)} AND seq = {sq};")
    return purged


def format_purge(purged, dry_run=False):
    """The result of purge_deltas for the screen / job log; a dry run lists the deltas of every table."""
    lines = []
    for name in dict.fromkeys(p[0] for p in purged):
        per = defaultdict(list)
        for _, s, t, sq in (p for p in purged if p[0] == name):
            per[f"{s}.{t}"].append(sq)
        lines.append(f"{name}: {sum(map(len, per.values()))} delta(s) in {len(per)} table(s)")
        if dry_run:
            lines += [f"  {t}: delta {', '.join(map(str, sorted(sq)))}" for t, sq in sorted(per.items())]
    return "\n".join(lines + [f"{len(purged)} delta(s) " + ("would be purged (dry run: nothing was deleted)" if dry_run else "purged")])


CHAIN_STAGES = ("bronze", "silver", "models", "gold", "diamond")


CHAIN_FILE = "chain_last.json"        # in the Oracle reports folder: what the web UI shows as "Last run"


class ChainLog:
    """What a chain run did, stage by stage: in the log, in CHAIN_FILE while it runs, and as the summary at its end."""
    WORDS = {"ok": "OK", "warn": "WARNING", "err": "FAILED"}

    def __init__(self, until, dry_run, released_fe=False):
        self.dry, self.rows, self.released_fe = dry_run, [], released_fe
        self.head = {"until": until or "diamond", "started": self._now(), "finished": "", "status": "RUNNING", "pid": os.getpid()}
        self._write()

    def __call__(self, state, stage, text, detail=""):
        self.rows.append({"state": state, "stage": stage, "text": text, "detail": detail})
        {"ok": logger.info, "warn": logger.warning, "err": logger.error}[state](f"chain: {stage}: {text}" + (f" - {detail}" if detail else ""))
        self._write()

    def finish(self):
        """The summary; returns the exit code."""
        bad = sum(1 for r in self.rows if r["state"] == "err")
        logger.info(f"chain finished{' [DRY RUN]' if self.dry else ''}: " + ("no problems" if not bad else f"{bad} stage(s) with failures; the next run tries them again"))
        for r in self.rows:
            logger.info(f"  {self.WORDS[r['state']]:<7} {r['stage']}: {r['text']}")
        self.head.update(status="DONE", finished=self._now())
        self._write()
        return EXIT_FAILED if bad else 0

    @staticmethod
    def _now():
        return time.strftime("%Y-%m-%d %H:%M", c.ist_time(time.time()))      # like the log files

    def _write(self):
        if self.dry:
            return
        path = c.ORACLE_REPORTS_DIR / CHAIN_FILE
        tmp = path.with_name(f".{path.name}.{os.getpid()}")
        try:
            tmp.write_text(json.dumps({**self.head, "rows": self.rows}), encoding="utf-8")
            os.replace(tmp, path)
        except OSError:                                          # only the picture in the web UI
            pass


def _fe_stage(note, layer, source=None, dry_run=False, names=None):
    """The FE files of a layer inside the chain (`names`: only these). A failed statement is a warning: it waits until its file is corrected, everything else moves on.
    Returns True when statements ran."""
    from engine.evolution import sweep_fe_run as fr
    from engine.evolution.sweep_fe_ddl import _numbers, list_files, print_result
    stage = f"FE files in {layer.name}"
    try:
        files = list_files()
        todo = [f for f in files if names is None or f.name in names]
        if source is None and getattr(note, "released_fe", False):              # silver in a scheduled run: only files a person has released
            from engine.evolution.sweep_fe_release import split
            todo, left = split(layer, todo)
            if left:
                note("warn", stage, f"{len(left)} file(s) are not released for scheduled runs and wait: {_numbers(left)}", "Release them in FE Files, or apply them there.")
        res = fr.run_files(layer, todo, source=source, dry=dry_run)
        if not res.files:
            return False
        print_result(res)
        if not dry_run:
            logger.info(f"chain: Excel report of the FE files: {fr.write_report([layer], files)}")
    except (LayerError, RuntimeError, OSError) as e:
        note("err", stage, clip_error(e))
        return False
    bad = sorted({o.file for o in res.failed}, key=res.files.index)
    note("warn" if bad else "ok", stage, f"{len(res.files)} file(s), {len(res.outcomes) - len(res.failed)} statement(s) ok or skipped" + (f", {len(res.failed)} failed in {_numbers(bad)}" if bad else ""),
         "See FE Files for the errors and the solutions. Everything else moves on." if bad else "")
    return True


def _fe_order(src, tgt):
    """
    The FE files that are due in gold / diamond as two lists of names, in their order: those before the first file that changes rows run before the delta (the delta may need their columns),
    that file and the later ones after it (their rows arrive with the delta).
    """
    from engine.evolution.sweep_fe_ddl import due_statements, layer_state, list_files
    files = list_files()
    a, b = layer_state(src, files), layer_state(tgt, files)
    if a is None or b is None:
        return None, []
    first, rest = [], []
    for x, y in zip(a, b):
        due = due_statements(y, x) if y.applicable else []
        if due or y.applicable and any(s.key not in y.rows for s in x.failed) or not y.applicable and y.log is None:
            (rest if rest or any(s.kind == "data" for s in due) else first).append(y.file.name)
    return first, rest


def _objects_stage(note, layer, dry_run):
    """The views and other schema-level objects of one layer inside the chain (`layers schema-obj`, 7.0.0). Never fails the chain: a failed or ineligible object is only reported."""
    import engine.pipeline.sweep_objects as sweep_objects
    from engine.pipeline.sweep_layers import verify_database
    try:
        with use_layer(layer):
            verify_database(layer)
            results = sweep_objects.apply_objects(layer, dry_run=dry_run)
    except (LayerError, RuntimeError, SystemExit) as e:
        logger.warning(f"chain: objects of {layer.name} not processed: {clip_error(e) if not isinstance(e, SystemExit) else 'layer guard'}")
        return
    bad = [r for r in results if r["status"] in ("FAILED", "NOT_ELIGIBLE", "NO_DDL", "FE_MISSING", "MISSING")]
    logger.info(f"chain: objects of {layer.name} ({layer.objects}): {sweep_objects.summary_line(results)}")
    for r in bad[:10]:
        logger.warning(f"chain: object {r['schema']}.{r['name']} ({r['object_type']}) {r['status']}: {r['message']}")
    made, failed = ([f"{r['schema']}.{r['name']}" for r in results if r["status"] == s] for s in ("APPLIED", "FAILED"))
    few = lambda l: ", ".join(l[:5]) + (" ..." if len(l) > 5 else "")      # noqa: E731
    if made or failed:
        note("warn" if failed else "ok", f"Views in {layer.name}", ", ".join([f"{len(made)} view(s) and sequence(s) created or changed: {few(made)}"] * bool(made) + [f"{len(failed)} could not be created: {few(failed)}"] * bool(failed)),
             "See the log for the reason. The next run tries them again." if failed else "")


def _key_stage(layer, dry_run):
    """7.4.2: the Oracle tables of a layer get their primary / unique keys (`oracle load-obj --stage pk`, run in-process) BEFORE the layer's FE files are
    applied: an FE file may create a table with a FOREIGN KEY to a table whose key does not exist yet (gold / diamond right after the DDL).
    Idempotent. Returns True when ok."""
    if dry_run:
        logger.info(f"chain: [dry run] would create the keys of {layer.name} (oracle load-obj --stage pk) before its FE files")
        return True
    from engine.pipeline.sweep_layers import verify_database
    try:
        from track_oracle.oracle_07_load_objects import apply_post_load
        logger.info(f"chain: keys of {layer.name} before its FE files (oracle load-obj --layer {layer.name} --stage pk)")
        with use_layer(layer):
            verify_database(layer)
            return bool(apply_post_load(stages_to_run=["pk"], layer=layer))
    except (LayerError, RuntimeError, SystemExit) as e:
        logger.error(f"chain: key stage of {layer.name} failed: {clip_error(e) if not isinstance(e, SystemExit) else 'layer guard'}")
        return False


def _title(layer):
    return layer.name.capitalize()


def _delta_hop(note, src, tgt, dry_run, skip_objects, options):
    """
    One layer that has data already: new tables and columns, FE files that change the structure, the deltas, the other FE files, and once more the tables that failed (an FE file may have
    created what they need). In silver all FE files run after the delta. Returns False when the layer cannot be used at all.
    """
    from engine.checks.sweep_reconcile import manifest_completeness       # the same completeness rules as `layers check`, before a hop starts
    from engine.pipeline.sweep_layers import verify_database
    from engine.pipeline.sweep_newtables import complete_layer
    hop, first, rest = f"{_title(src)} to {tgt.name}", [], None
    try:
        with use_layer(tgt):
            verify_database(tgt)
        made, added, problems = complete_layer(tgt, dry_run)
        if made or added or problems:
            would = "would be " if dry_run else ""
            note("warn" if problems else "ok", f"New in {tgt.name}", ", ".join([f"{len(made)} table(s) {would}created: {', '.join(made[:5])}{' ...' if len(made) > 5 else ''}"] * bool(made)
                 + [f"{len(added)} column(s) {would}added: {', '.join(added[:5])}{' ...' if len(added) > 5 else ''}"] * bool(added)) or "not everything could be created", "; ".join(problems[:3]))
    except SystemExit:
        note("err", hop, f"the connected database is not the one of {tgt.name}. The later layers were not touched")
        return False
    except (RuntimeError, LayerError) as e:
        note("warn", f"New in {tgt.name}", f"new tables and columns could not be checked: {clip_error(e)}")
    if src.upstream is not None:                                   # FE files start in silver
        first, rest = _fe_order(src, tgt)
        if first is None:
            note("warn", f"FE files in {tgt.name}", "could not be read")
            first = []
        if (first or rest) and not _key_stage(tgt, dry_run):
            note("warn", f"Keys of {tgt.name}", "could not be created before the FE files (oracle load-obj --stage pk)")
        if first:
            _fe_stage(note, tgt, src, dry_run, first)
    try:
        with use_layer(tgt):
            problems = manifest_completeness(tgt, scope="chain")
    except (RuntimeError, LayerError) as e:
        problems = [f"could not be checked: {clip_error(e)}"]
    if problems:
        note("warn", f"Table list of {tgt.name}", f"{len(problems)} difference(s) to {src.name}: " + "; ".join(problems[:3]) + (" ..." if len(problems) > 3 else ""))
    try:
        results, code = promote(src.name, tgt.name, dry_run=dry_run, **options)
    except LayerError as e:
        note("err", hop, f"{e}. The later layers were not touched")
        return False
    failed = lambda: [r["table"] for r in results if r["status"] == "FAILED"]      # noqa: E731
    ran = _fe_stage(note, tgt, src if src.upstream is not None else None, dry_run, rest) if rest is None or rest else False
    if ran and failed() and not dry_run:                           # e.g. rows for a table or column that one of these files created
        logger.info(f"chain: {hop}: {len(failed())} table(s) once more after the FE files")
        try:
            again, code = promote(src.name, tgt.name, dry_run=dry_run, **{**options, "tables": failed(), "schemas": None})
            later = {r["table"]: r for r in again}
            results = [later.get(r["table"], r) for r in results]
        except LayerError as e:
            logger.warning(f"chain: {hop}: {e}")
    bad, extra = failed(), [r["table"] for r in results if "more row(s) in" in (r["message"] or "")]
    moved = sum(1 for r in results if r["status"] in ("SUCCESS", "DRY_RUN"))
    gaps = [r["table"] for r in results if "verification:" in (r["message"] or "")]
    text = f"{moved} table(s) {'would be ' if dry_run else ''}applied" + (f", {len(bad)} failed: {', '.join(bad[:5])}{' ...' if len(bad) > 5 else ''}" if bad else "")
    if gaps:
        note("err", hop, text + f", rows are missing in {', '.join(gaps[:5])}", "See GAP in the log.")
    elif bad:
        note("err", hop, text, "The deltas stay open and the next run tries them again. All other tables moved on.")
    elif code:
        note("err", hop, text + ", but the check at the end failed")
    elif extra:
        note("warn", hop, text + f", extra rows in {', '.join(extra[:5])}", "Added in the target, for example by an FE file. No row is missing.")
    else:
        note("ok", hop, text)
    if src.upstream is not None and not skip_objects:
        _objects_stage(note, tgt, dry_run)                              # gold / diamond: after their promote; silver: after the models
    return True


def _copy_hop(note, src, tgt, fill, workers, dry_run):
    """Day 1: an empty layer gets a copy of the whole layer before it. Returns False when it is not usable afterwards."""
    from engine.pipeline.sweep_copy import copy_layer, layer_fill
    from engine.evolution.sweep_fe_run import _migrated
    hop = f"{_title(src)} to {tgt.name}"
    if dry_run:
        n = len(manifest_rows(tgt))
        note("ok", hop, (f"{tgt.name} is empty: the whole layer would be copied" if fill == "empty" else "the copy that did not finish would go on") + (f" ({n:,} table(s) in its list)" if n else ""))
        return True
    try:
        if layer_fill(src) != "filled":
            note("err" if src.upstream is None else "warn", hop, f"{src.name} has no tables{' yet' if src.upstream is None else ''}, so there is nothing to copy")
            return False
        with use_layer(src):
            _migrated(src)
        t0 = time.time()
        code = copy_layer(src.name, tgt.name, workers)
        done = {} if code else (query_db_dicts("SELECT copied_tables AS t, copied_rows AS r FROM sweep_ctl.layer_identity", dbname=tgt.database) or [{}])[0]
    except (RuntimeError, LayerError) as e:
        note("err", hop, f"the copy could not be made: {clip_error(e)}", "The next run goes on where it ended.")
        return False
    if code:
        note("err", hop, f"{tgt.name} is not copied completely, see the log above", "The next run goes on where it ended.")
        return False
    note("ok", hop, f"the whole layer was copied: {int(done['t']):,} tables, {int(done['r']):,} rows in {(time.time() - t0) / 60:.0f} min")
    return True


def run_chain(until=None, load_cmds=None, workers=4, transport=None, tables=None, dry_run=False, skip_models=False,
              models_args=None, skip_objects=False, staging=None, staging_min_mb=None, schemas=None, prepare=(), inventory=True, start=None, released_fe=False):
    """
    Moves the data through all layers with one command. A layer that is empty gets a COPY of the whole layer before it (day 1), a layer with data gets the DELTAS (day 2):
      the table lists when there are none -> new definitions, file list, new tables, views and columns in bronze (`prepare` = the tracks) -> load bronze from S3 (raw, no FE files ever) ->
      silver: copy or deltas -> FE files -> RUN THE DATA MODELS -> gold: copy, or FE files that change the structure, deltas (Oracle and model outputs), other FE files -> diamond
    The FE rules of silver (ignore / rename / default / skip) are applied by the bronze -> silver promote.
    A failure does not stop the run (8.52): what failed stays open and is tried again by the next run, everything else moves on. Only a layer that cannot be used
    at all (wrong database, not migrated, no manifest, a copy that did not finish) ends it. `until` is one of bronze, silver, models, gold, diamond. `skip_models` promotes without the
    models; with `tables` / `schemas` an empty layer is not copied. `start` = a layer: nothing before it is touched (gold with until diamond is one hop with its FE files and views).
    `released_fe`: silver gets only FE files that a person has released (scheduled runs). Returns the exit code: 0, or 1 when something failed. The last lines of the log list every stage with its result.
    """
    from engine.pipeline.sweep_copy import layer_fill
    from engine.pipeline.sweep_newtables import ensure_lists, prepare_bronze
    layers = chain()
    names = [l.name for l in layers]
    if until and until not in CHAIN_STAGES:
        raise LayerError(f"unknown --until {until!r}: choose one of {', '.join(CHAIN_STAGES)}{c.old_name_hint(until)}")
    stop_after = CHAIN_STAGES.index(until) if until else len(CHAIN_STAGES)
    if start:
        if start not in names[:-1]:
            raise LayerError(f"unknown --from {start!r}: choose one of {', '.join(names[:-1])}")
        if CHAIN_STAGES.index(start) >= stop_after:
            raise LayerError(f"--from {start} --until {until}: there is nothing between them")
        load_cmds, prepare = None, ()                          # the files belong to bronze, before it
    reached = lambda stage: CHAIN_STAGES.index(stage) <= stop_after      # noqa: E731
    note = ChainLog(until, dry_run, released_fe)
    options = {"workers": workers, "transport": transport, "staging": staging, "staging_min_mb": staging_min_mb, "tables": tables, "schemas": schemas}
    if prepare:
        try:
            if layer_fill(layers[0]) == "empty":
                note("err", f"{_title(layers[0])} load", f"{names[0]} has no tables yet", "Run the first load once: python3 sweep.py run-all --track all")
                return note.finish()
        except LayerError as e:
            note("err", f"{_title(layers[0])} load", str(e))
            return note.finish()
    try:
        if layer_fill(layers[0]) == "filled":
            ensure_lists(note, dry_run)
    except LayerError as e:                                    # said again where the layer is used
        logger.warning(f"chain: {e}")
    if prepare:
        prepare_bronze(prepare, note, dry_run, inventory)
    for cmd in (load_cmds or []):
        logger.info(f"chain: loading {names[0]}: {' '.join(cmd)}")
        track = next((x for x in ("oracle", "vsam") if x in cmd), "files")
        code = subprocess.run(cmd, cwd=str(c.BASE_DIR), env=os.environ.copy()).returncode
        note("err" if code else "ok", f"{_title(layers[0])} load ({'Oracle' if track == 'oracle' else track.upper()})", "some files failed, see the load report" if code else "finished",
             "The loaded files move on. The next run tries the others again." if code else "")
    if load_cmds and not skip_objects:
        _objects_stage(note, layers[0], dry_run)                    # bronze: after the loads
    for src, tgt in zip(layers, layers[1:]):                  # bronze -> silver, silver -> gold, gold -> diamond
        if start and names.index(src.name) < names.index(start):
            continue
        if src.name == "silver":
            if not skip_models and reached("models"):
                _models_stage(models_args, dry_run, note)
            if reached("models") and not skip_objects:
                _objects_stage(note, src, dry_run)                  # silver: after the models ran, so views on model outputs are created in the same run
        if not reached(tgt.name):
            break
        try:
            fill = layer_fill(tgt)
        except LayerError as e:
            note("err", f"{_title(src)} to {tgt.name}", f"{e}. The later layers were not touched")
            break
        if fill == "unfinished" or fill == "empty" and not (tables or schemas):
            if not _copy_hop(note, src, tgt, fill, workers, dry_run):
                break
            if dry_run:
                continue
            _fe_stage(note, tgt, src if src.upstream is not None else None, dry_run)
        elif not _delta_hop(note, src, tgt, dry_run, skip_objects, options):
            break
    return note.finish()


def _models_stage(models_args, dry_run, note):
    """Runs the data models in silver (K)."""
    import engine.evolution.sweep_models as sweep_models
    got = {}
    code = sweep_models.run_models_cmd(**{**(models_args or {}), "dry_run": dry_run, "outcome": got})
    names = lambda *k: [n for n, s in got.items() if s in k]      # noqa: E731
    short = lambda l: ", ".join((re.match(r"dm\d+", n) or [n])[0].upper() if n.startswith("dm") else n for n in l[:8]) + (" ..." if len(l) > 8 else "")      # noqa: E731
    bad, left, ok = names("FAILED"), names("SKIPPED"), names("SUCCESS", "UP_TO_DATE")
    if not got and not code:
        return
    text = ", ".join([f"{len(ok)} ok"] * bool(got) + [f"{len(bad)} failed: {short(bad)}"] * bool(bad) + [f"{len(left)} skipped: {short(left)}"] * bool(left)) or "could not run, see the log above"
    note("err" if code else "ok", "Data models", text, "The next run starts them again. The other models are not affected." if bad else "")
