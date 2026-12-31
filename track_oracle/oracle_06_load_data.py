#!/usr/bin/env python3
"""
oracle_06_load_data.py - High-Throughput Multi-Worker S3 Streaming Ingestion Engine
Streams data directly from S3 through Unix pipes into PostgreSQL with zero local disk buffering
and zero Python memory deserialization.

Features:
  - Takes GZIP files (*.gz) with priority; falls back to CSV (*.csv) if no gzip exists.
  - Parent tables first; inside a level small tables first. One worker per table, the files of a table in filename order.
  - Per-file transactional atomicity: atomic COPY and sweep_ctl.oracle_load_log insert (big keyed files: committed batches).
  - Skips already completed files on re-runs or retries.
  - Multi-threaded worker pool (default: 4 workers, tuned for 2 vCPU Aurora db.t4g.large).
  - Supports --gate-pass to load ONLY tables that passed the pre-flight type gateway.

Generates: track_oracle/reports/<db>_oracle_06_load_data_report_<timestamp>.xlsx
"""
import re
import sys
import csv
import json
import time
import argparse
import queue
import threading
from typing import NamedTuple
from pathlib import Path
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait
import engine.core.sweep_common as sweep_common
from engine.core.sweep_common import (
    log_summary,
    ORACLE_OUTPUTS_DIR,
    ORACLE_REPORTS_DIR,
    ORACLE_LOGS_DIR,
    AWS_REGION,
    DEFAULT_WORKERS,
    ORACLE_LOAD_LOG_TABLE,
    has_db_auth,
    AUTH_HELP,
    check_postgres_version,
    clip_error,
    get_logger,
    get_timestamp,
    get_db_name,
    generate_excel_report,
    query_db_dicts,
    run_psql,
    run_psql_script,
    run_psql_script_stream,
    log_stall,
    stall_seconds,
    norm_col,
    q,
    LAYER,
    lit,
    format_size_actual,
    DB_ERRORS,
)
from track_oracle.oracle_06_pipeline import (
    FAST_ROWS, build_fast_script, build_staged_script, copy_from_stdin, csum, ensure_reject_table, fast_baseline_sql, fast_bulk_blockers,
    load_log_insert,
    load_table_meta, parse_output, persist_failed_file_rejects, plan_load, probe_trigger_mode, staged_chunk, staged_epilogue,
    staged_prologue,
)
from track_oracle.oracle_06_delta import DEFAULT_DELTA_BATCH_ROWS, delta_applicable, delta_batch_rows, delta_names, ksum, run_delta_load
from track_oracle.oracle_06_plain import run_insert_only_load, run_snapshot_load, snapshot_script
from engine.pipeline.sweep_insert_only import entries, is_insert_only
from engine.pipeline.sweep_insert_only import problems as insert_only_problems
from engine.pipeline.sweep_loadpipe import add_staging_args, choose_staging, chunked_script, require_stage_schema, staging_settings
from engine.pipeline.sweep_s3meta import classify_loaded, head_many, head_object, make_meta, meta_from_row
from track_oracle.oracle_06_order import KEYED, KEYLESS, filename_key, oracle_key_state, plan_levels
from engine.core.sweep_csvfix import xml_field_positions
from engine.core.sweep_streaming import read_stream_head, stream_argv, stream_program_literal
from engine.pipeline.sweep_heartbeat import Heartbeat
from engine.core.sweep_targeting import Selector, add_targeting_args, selector_or_exit, validate_or_exit
from engine.pipeline.sweep_layers import add_layer_arg, ensure_layer, require_bronze, restrict_to_manifest
from engine.pipeline.sweep_delta import ensure_delta_table, fast_registry_sql
from engine.evolution.sweep_fe_rules import resolve_columns, rules_for
from engine.pipeline.sweep_loadpipe import discard_audit_m_columns, history_insert_sql, record_history_failure, sequence_sql, tables_with_rows
from engine.evolution.sweep_migrate import require_migrated
from engine.core.sweep_merge import current_run_id
logger = get_logger("oracle_06_load_data", "oracle_06_load_data")
LOCK = threading.Lock()
DEFAULT_CHUNK_ROWS = 1_000_000    # a staged load of a big file runs in chunks of this many records (0 = never chunk)
DEFAULT_CHUNK_MIN_MB = 256         # files at least this big (compressed size) are loaded in chunks
MAX_REJECT_ROWS_IN_REPORT = 10000   # rows shown in the Rejected_Rows sheet; all are in sweep_ctl.load_rejects
FULL_LOAD = False              # --full: promote copies the whole table instead of a captured delta
DEFAULT_TRIGGER_MODE = "auto"
DEFAULT_FAST_BULK = False
DEFAULT_PLAIN_INSERT = False
DEFAULT_MAX_REJECTS = 0       # 0 = valid rows always load; the file fails only on technical errors (--max-rejects N to fail at N rejects)
COL_CACHE = {}
PK_CACHE = {}


def get_table_pk_columns(schema, table):
    """Retrieves primary key column list from PostgreSQL catalog."""
    key = (schema.lower(), table.lower())
    with LOCK:
        if key in PK_CACHE:
            return PK_CACHE[key]

    sql = (f"SELECT a.attname "
           f"FROM pg_index i "
           f"JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = ANY(i.indkey) "
           f"JOIN pg_class c ON c.oid = i.indrelid "
           f"JOIN pg_namespace n ON n.oid = c.relnamespace "
           f"WHERE n.nspname = {lit(schema.lower())} AND c.relname = {lit(table.lower())} "
           f"  AND i.indisprimary "
           f"ORDER BY array_position(i.indkey, a.attnum);")
    # A lookup failure must NOT be treated as "no primary key": that would silently turn an
    # upsert into a blind append and create duplicates. Let the error fail this file instead.
    out = run_psql(sql, tuples_only=True, unaligned=True)
    cols = [norm_col(c) for c in out.splitlines() if c.strip()]
    with LOCK:
        PK_CACHE[key] = cols
    return cols


def is_table_empty(schema, table):
    """Checks whether the target table currently has zero rows. Raises on lookup failure (never guesses)."""
    sql = f"SELECT EXISTS (SELECT 1 FROM {q(schema)}.{q(table)} LIMIT 1);"
    out = run_psql(sql, tuples_only=True, unaligned=True).strip().lower()
    return out in ("f", "false", "0")


ACTIVE_WORKERS_FILE = ORACLE_LOGS_DIR / "active_workers.json"
HEARTBEAT = Heartbeat(ACTIVE_WORKERS_FILE, logger)


def record_stream_start(worker_id, job, size_mb_val, files=None):
    """files: [(uri, bytes)] when the worker loads several files in one go."""
    HEARTBEAT.start(worker_id, files or [(job.get("uri", ""), int(size_mb_val * 1024**2))], mb=size_mb_val,
                    filename=job.get("filename", Path(job.get("uri", "")).name),
                    table=f"{job.get('target_schema', '')}.{job.get('target_table', '')}".strip("."))


def record_stream_end(worker_id):
    HEARTBEAT.end(worker_id)


def get_loaded_rows():
    """{uri: rows loaded} of every SUCCESS row (used to tell an empty file from a truncated table)."""
    try:
        return {r["uri"]: int(r["loaded_rows"] or 0) for r in
                query_db_dicts(f"SELECT uri, loaded_rows FROM {ORACLE_LOAD_LOG_TABLE} WHERE status = 'SUCCESS'")}
    except (RuntimeError, ValueError, KeyError):
        return {}


def get_loaded_log():
    """
    {uri: stored S3 metadata} of every file with a SUCCESS row in sweep_ctl.load_log. Rows loaded before the
    metadata columns existed carry empty metadata (see classify_job).
    """
    try:
        rows = query_db_dicts(f"SELECT uri, s3_last_modified, s3_etag, s3_size FROM {ORACLE_LOAD_LOG_TABLE} WHERE status = 'SUCCESS'")
        return {r["uri"]: make_meta(r.get("s3_last_modified"), r.get("s3_etag"), r.get("s3_size")) for r in rows}
    except DB_ERRORS as e:
        logger.warning(f"Could not read S3 metadata from {ORACLE_LOAD_LOG_TABLE} ({e}); falling back to URIs only. "
                       f"Apply the control DDL (Step 05) to add the s3_* columns.")
    try:
        return {r["uri"]: make_meta("", "", "")
                for r in query_db_dicts(f"SELECT uri FROM {ORACLE_LOAD_LOG_TABLE} WHERE status = 'SUCCESS'")}
    except DB_ERRORS as e:
        logger.warning(f"Could not read loaded URIs from {ORACLE_LOAD_LOG_TABLE} (table might be new): {e}")
        return {}


def classify_job(job, stored, live):
    """('skip' | 'load' | 'reload', reason) - see sweep_s3meta.classify_loaded; `live` = HEAD result, else the file map."""
    return classify_loaded([] if stored is None else [stored], live or meta_from_row(job))


def get_target_columns(schema, table):
    """Retrieves target table column list from PostgreSQL catalog."""
    key = (schema.lower(), table.lower())
    with LOCK:
        if key in COL_CACHE:
            return COL_CACHE[key]

    sql = (f"SELECT column_name FROM information_schema.columns "
           f"WHERE table_schema = {lit(schema.lower())} AND table_name = {lit(table.lower())} "
           f"ORDER BY ordinal_position;")
    out = run_psql(sql)
    cols = [norm_col(c) for c in out.splitlines() if c.strip()]
    with LOCK:
        COL_CACHE[key] = cols
    return cols


def extract_file_header(uri, region=AWS_REGION):
    """Reads the CSV header line of the (decompressed) S3/local file and returns normalised column names."""
    lines, err = read_stream_head(uri, region, max_lines=1)
    line = lines[0] if lines else ""
    if not line.strip():
        raise RuntimeError(f"Cannot read header line from {uri}: {err or 'empty file'}")
    return [norm_col(c) for c in next(csv.reader([line]))]


class LoadOutcome(NamedTuple):
    """Result of one file load. The first four fields keep the old (status, rows, seconds, error) meaning."""
    status: str
    rows: int
    seconds: float
    error: str
    inserted: int = 0
    updated: int = 0
    unchanged: int = 0
    rejected: int = 0
    duplicates: int = 0
    read: int = 0
    reject_summary: tuple = ()
    reject_rows: tuple = ()
    trigger_mode: str = ""
    path: str = ""            # how the file was loaded: fast bulk / staged / staged, chunked
    staging: str = ""         # where the big staging tables lived: temp / cluster ("" = fast bulk, no staging)
    attempts: int = 1         # how many tries the file needed (SWEEP_FILE_RETRIES, 7.4.4)
    skipped: int = 0          # rows of batches not loaded (--skip-batches: assumed committed by an earlier run; --stop-after-batches: left for later)
    batch_modes: str = ""     # delta loads: how the batches were loaded (plain insert / probe + upsert / skipped)


def load_with_retry(job, worker_id, **kwargs):
    """load_single_file with the automatic retry of 7.4.4: a stream error or a lost connection reloads the file from the start (SWEEP_FILE_RETRIES)."""
    from engine.pipeline.sweep_loadpipe import retry_file_load
    # a delta (batched) load retries its own steps (a failed batch is re-run alone): a failed delta load is not started again from scratch
    out, attempts = retry_file_load(lambda: load_single_file(job, worker_id, **kwargs), f"[Worker {worker_id}] {job['filename']}",
                                    lambda o: o.error if o.status == "FAILED" and "delta" not in (o.path or "") else "", logger)
    return out._replace(attempts=attempts)


META_CACHE = {}


def get_table_meta(schema, table):
    key = (schema.lower(), table.lower())
    with LOCK:
        if key in META_CACHE:
            return META_CACHE[key]
    meta = load_table_meta(schema, table)
    with LOCK:
        META_CACHE[key] = meta
    return meta


def _failed(error, sec=0.0, **extra):
    return LoadOutcome("FAILED", 0, sec, error, **extra)


FE_RULES = None


def fe_rules():
    """
    Step 06 loads BRONZE, the raw mirror of the source: FE files are never applied there (they run in silver and move on to gold and
    diamond), so a bronze load has no loader rules. The FE rules are applied by `promote` (bronze -> silver). Always empty; the file header is
    still checked against the table, and an unknown column fails the file.
    """
    return []


def plan_file(job, region):
    """
    Reads the header of the file and checks it against the target table and the FE loader rules WITHOUT loading.
    Returns (skip_reason, file_cols, meta, resolution, plan, problem): skip_reason is set for a skip-table rule, problem for anything
    that would make the real load fail (unknown column, missing required column, missing table).
    """
    schema, table = job["target_schema"].lower(), job["target_table"].lower()
    rules = rules_for(fe_rules(), schema, table)
    if rules.skip:
        return f"table {schema}.{table} was dropped by an FE file (skip-table rule)", [], None, None, None, ""
    file_cols = extract_file_header(job["uri"], region)
    meta = get_table_meta(schema, table)
    if not meta["columns"]:
        return "", file_cols, meta, None, None, f"Target table {schema}.{table} does not exist in PostgreSQL."
    res = resolve_columns(file_cols, meta["columns"], rules)
    if res.problem:
        return "", file_cols, meta, res, None, res.problem
    discard_audit_m_columns(res, schema, table, logger)       # createddate_m / createdby_m of the source are never loaded
    plan, problem = plan_load(meta, res.table_cols)
    return "", file_cols, meta, res, plan, problem


def name_of(job, uri):
    return job.get("filename", Path(uri).name)


def load_single_file(job, worker_id, region=AWS_REGION, dry_run=False, max_rejects=DEFAULT_MAX_REJECTS,
                     fast_bulk=False, trigger_mode="replica", chunk_rows=DEFAULT_CHUNK_ROWS, chunk_min_mb=DEFAULT_CHUNK_MIN_MB,
                     staging=None, staging_min_mb=None, delta_rows=None, plain_insert=False, skip_batches=0, stop_after_batches=0):
    """
    Loads one S3 file in ONE database transaction (see oracle_06_pipeline for the steps).
    Bad rows are rejected and reported; the file fails (and rolls back completely) only when the number of
    rejected rows reaches `max_rejects` or the row-count check does not add up.
    A big file whose table has a primary / unique key (the chunked path) is loaded in committed batches instead - see oracle_06_delta
    (`delta_rows` rows per batch, default SWEEP_DELTA_BATCH_ROWS = 5,000,000, 0 = one transaction as before): it is then no longer
    all-or-nothing, but every batch registers its own delta for promote.
    fast_bulk on a table without keys is the Day 1 load (8.20): direct COPY, or - when something needs staging - one staged transaction without chunks;
    either way ONE bad row fails the file and the file is registered as a full copy. An insert-only table (SWEEP_INSERT_ONLY_TABLES) that has its keys is
    loaded with plain inserts in committed batches (oracle_06_plain).
    """
    uri = job["uri"]
    schema = job["target_schema"].lower()
    table = job["target_table"].lower()
    size_bytes = int(job.get("size_bytes") or 0)
    file_format = job.get("file_format", "gzip")

    if dry_run:      # reads the file header and runs the same plan check as the real load, without loading
        try:
            skip, _fc, _m, res, _plan, problem = plan_file(job, region)
        except (RuntimeError, OSError, ValueError) as e:
            return _failed(f"dry-run check: {clip_error(e)}")
        if skip:
            return LoadOutcome("SKIPPED", 0, 0.0, skip)
        if problem:
            return _failed(f"dry-run check: {problem}")
        note = f"; FE rules: {len(res.ignored)} ignored, {sum(1 for t, f in res.col_map.items() if t != f)} renamed, {len(res.defaults)} default" \
            if (res.ignored or res.defaults or any(t != f for t, f in res.col_map.items())) else ""
        return LoadOutcome("DRY_RUN", 0, 0.0, note)

    t0 = time.time()
    size_mb_val = float(job.get("size_mb") or (size_bytes / (1024**2)))

    def refused(error):
        """The file fails before anything is loaded; the attempt is in load_history like every other one."""
        record_history_failure("oracle", LAYER or "bronze", "s3", current_run_id(), uri, schema, table, error, started=t0)
        return _failed(error, round(time.time() - t0, 2))
    record_stream_start(worker_id, job, size_mb_val)
    try:
        skip, file_cols, meta, resolution, plan, problem = plan_file(job, region)
        if skip:
            logger.info(f"[Worker {worker_id}] SKIPPED {job.get('filename', uri)}: {skip}")
            return LoadOutcome("SKIPPED", 0, round(time.time() - t0, 2), skip)
        if problem:
            return refused(problem)
        header_cols = resolution.table_cols
        for ign in resolution.ignored:
            logger.info(f"[Worker {worker_id}] INFO column {ign} of {job.get('filename', uri)} is ignored (FE ignore-column rule)")
        has_rules = bool(resolution.ignored or resolution.defaults or any(t != f for t, f in resolution.col_map.items()))

        # Re-check the object right before loading: the load_log row stores exactly what was loaded, so a stale
        # file map cannot cause a skipped or mis-recorded reload.
        s3_meta = head_object(uri, region)
        # a column named xmlnode / of type xml: Oracle does not double the quotes inside the XML value, so that field is repaired in the stream
        # (sweep_csvfix); any other file is streamed as it is
        xml_cols = xml_field_positions(file_cols, meta["columns"], resolution.col_map)
        if xml_cols:
            logger.info(f"[Worker {worker_id}] {name_of(job, uri)}: XML field(s) at position {', '.join(str(i + 1) for i in xml_cols)} - unescaped inner quotes are repaired in the stream")
        stream_cmd = stream_program_literal(uri, region, xml_cols, len(file_cols))
        stream_args = stream_argv(uri, region, xml_cols, len(file_cols))
        log_sql = load_log_insert(uri, schema, table, size_bytes, file_format, worker_id, s3_meta)
        _c = csum                                  # counters are summed over all chunks (a single pass has one)
        hist = lambda **kw: history_insert_sql("oracle", LAYER or "bronze", "s3", current_run_id(), uri, schema, table, s3_meta=s3_meta, started=t0, **kw)
        name = job.get("filename", Path(uri).name)

        use_fast = False
        day1 = fast_bulk and not meta["keys"]            # Day 1 (8.20): a table without its keys yet - no chunks, one bad row fails the file, promote copies the whole table
        if day1:
            max_rejects = 1
        insert_only = is_insert_only(schema, table) and not day1
        if insert_only and not meta["keys"] and oracle_key_state(job.get("owner") or schema, job.get("table_name") or table) != KEYLESS:
            return refused(f"{schema}.{table} has no primary key in PostgreSQL: use --fast-bulk for the Day 1 load, or apply the keys first "
                           f"(python3 sweep.py oracle load-obj) for a Day 2 load")
        if fast_bulk:
            why = fast_bulk_blockers(meta, header_cols, has_rules)
            use_fast = not why
            if why:
                logger.warning(f"[Worker {worker_id}] --fast-bulk skipped for {schema}.{table} - using the staged load: {'; '.join(why)}")
        chunked = (not use_fast) and (not day1) and (not insert_only) and chunk_rows > 0 and size_mb_val >= chunk_min_mb
        delta_rows = delta_batch_rows() if delta_rows is None else delta_rows
        delta = (not use_fast) and delta_applicable(plan, chunked, delta_rows)
        if (plain_insert or skip_batches or stop_after_batches) and not delta and not insert_only:
            logger.warning(f"[Worker {worker_id}] {job.get('filename', uri)}: --plain-insert / --skip-batches / --stop-after-batches only apply to batched loads "
                           f"(a big file whose table has a primary / unique key); this file is loaded the normal way")
        if use_fast:
            path = "fast bulk"
            logger.info(f"[Worker {worker_id}] Started stream: {name} ({format_size_actual(size_mb_val)}) -> {schema}.{table} (fast bulk - direct COPY into a bare table, no staging)")
            # the rows of THIS file come from the \\copy itself (psql ROW_COUNT -> :n), inside the transaction: the target table is never counted.
            # Registry: always a full copy of this file's rows; ledger: rows_read = rows_inserted = the file's rows, baseline 0 only when the
            # table was empty (see fast_baseline_sql), otherwise unknown
            script = build_fast_script(schema, table, header_cols, stream_cmd, meta, trigger_mode,
                                       fast_registry_sql(schema, table, current_run_id(), uri, header_cols, LAYER or "bronze") + log_sql
                                       + hist(read=FAST_ROWS, inserted=FAST_ROWS, updated="0", unchanged="0", rejected="0", dup="0",
                                              before_sql=fast_baseline_sql(schema, table)))
        elif insert_only:
            path = "plain insert, delta batches"
            batch_rows = delta_rows if delta_rows > 0 else DEFAULT_DELTA_BATCH_ROWS
            try:
                stage, stage_why = choose_staging(size_mb_val, *staging_settings(staging, staging_min_mb))
                if stage.cluster:
                    require_stage_schema()
            except (RuntimeError, ValueError) as e:
                return refused(str(e))
            logger.info(f"[Worker {worker_id}] Started stream: {name} ({format_size_actual(size_mb_val)}) -> {schema}.{table} (insert-only table: plain insert "
                        f"in committed batches of {batch_rows:,} rows, a row whose key is taken is rejected; triggers off via {trigger_mode}; {stage_why})")
            ensure_delta_table(schema, table)
        else:
            how = f"upsert on {', '.join(plan['arbiter']['cols'])}" if plan["arbiter"] else "append - no key"
            path = "staged, delta batches" if delta else "staged, chunked" if chunked else "staged"
            try:        # big staging tables: UNLOGGED in sweep_stage (cluster volume) or TEMP (local disk) - by the compressed size of the file
                smode, smin = staging_settings(staging, staging_min_mb)
                stage, stage_why = choose_staging(size_mb_val, smode, smin)
                if delta:                                          # a delta load always stages in committed cluster tables (named after the file)
                    stage, stage_why = delta_names(uri, schema, table), "staging: cluster (committed delta tables in sweep_stage)"
                if stage.cluster:
                    require_stage_schema()
                if delta:
                    _c = lambda kind: ksum(stage, kind)            # the counters of a delta load are summed over its batches (staging.cnt)
            except (RuntimeError, ValueError) as e:
                return refused(str(e))
            logger.info(f"[Worker {worker_id}] Started stream: {name} ({format_size_actual(size_mb_val)}) -> {schema}.{table} "
                        f"({path} load, {how}; triggers off via {trigger_mode}{f'; chunks of {chunk_rows:,} rows' if chunked else ''}"
                        f"{f'; batches of {delta_rows:,} rows, the last version of a key wins' if delta else ''}; {stage_why})")
            for skipped in plan["skipped_checks"]:
                logger.warning(f"[Worker {worker_id}] CHECK {skipped} references columns that are not in the file; the table still enforces it")
            ensure_delta_table(schema, table)        # applied rows are captured for `promote` (unless the table is empty / --full)
            capture = {"run_id": current_run_id(), "layer": "bronze", "full": FULL_LOAD or day1, "uris": uri, "downstream": True}
            log_sql += "\n" + hist(read=_c("raw"), inserted=_c("inserted"), updated=_c("updated"), unchanged=_c("unchanged"),
                                    rejected=_c("rejected"), dup=_c("dup"))
            if not chunked:
                script = build_staged_script(schema, table, header_cols, stream_cmd, meta, plan, trigger_mode, max_rejects, uri, log_sql,
                                             capture=capture, raw_cols=file_cols, col_map=resolution.col_map, defaults=resolution.defaults,
                                             post_sql=sequence_sql(schema, table, meta), stage=stage)

        # High-performance bulk load options. psql runs in its own process group, with a hard
        # timeout (SWEEP_LOAD_TIMEOUT) that also kills the S3/gzip pipeline it spawned.
        load_options = "-c synchronous_commit=off -c statement_timeout=0 -c lock_timeout=0"
        progress = HEARTBEAT.progress(worker_id)
        HEARTBEAT.loading(worker_id, "insert" if insert_only else "delta" if delta else "chunks" if chunked else "one",
                          *(("none", "fast bulk: direct COPY into a table without keys") if use_fast else (stage.label(), stage_why)))
        if insert_only:
            res = run_insert_only_load(uri=uri, schema=schema, table=table, raw_cols=file_cols, header_cols=header_cols, meta=meta, plan=plan,
                                       trigger_mode=trigger_mode, max_rejects=max_rejects, size_bytes=size_bytes, file_format=file_format, worker_id=worker_id,
                                       s3_meta=s3_meta, argv=stream_args, batch_rows=batch_rows, options=load_options, label=f"[Worker {worker_id}] {name}",
                                       log=logger, stage=stage, run_id=current_run_id(), layer=LAYER or "bronze", full=FULL_LOAD, col_map=resolution.col_map,
                                       defaults=resolution.defaults, skip_batches=skip_batches, stop_after_batches=stop_after_batches, progress=progress)
        elif delta:
            # committed batches: every batch is its own transaction with its own delta registry row (see oracle_06_delta)
            res = run_delta_load(uri=uri, schema=schema, table=table, raw_cols=file_cols, header_cols=header_cols, meta=meta, plan=plan,
                                 trigger_mode=trigger_mode, max_rejects=max_rejects, log_sql=log_sql, argv=stream_args,
                                 chunk_rows=chunk_rows, batch_rows=delta_rows, options=load_options, label=f"[Worker {worker_id}] {name}",
                                 log=logger, names=stage, capture=capture, col_map=resolution.col_map, defaults=resolution.defaults,
                                 post_sql=sequence_sql(schema, table, meta),
                                 on_chunk=lambda ci, n: logger.info(f"[Worker {worker_id}] {name}: chunk {ci} staged ({n:,} rows)"),
                                 plain_insert=plain_insert, skip_batches=skip_batches, stop_after_batches=stop_after_batches, progress=progress)
        elif chunked:
            # still ONE transaction: the rows are staged chunk by chunk (bounds memory and sort work; a TEMP table's FILE is deleted only at COMMIT,
            # so for DISK space use cluster staging); the delta is
            # captured under one sequence number and registered once; the counters of all chunks are summed
            applied = [0]

            def on_chunk(ci, n):
                applied[0] = n if ci == 1 else applied[0] + n
                logger.info(f"[Worker {worker_id}] {name}: chunk {ci} applied ({n:,} rows)")
                progress.batch(ci, rows=applied[0])

            def on_notice(text):
                logger.info(f"[Worker {worker_id}] {name}: {text}")
                progress.step()
            res = run_psql_script_stream(
                chunked_script(staged_prologue(schema, table, file_cols, meta, trigger_mode, stage=stage, diag=True), copy_from_stdin(file_cols, stage),
                               lambda ci: staged_chunk(schema, table, header_cols, meta, plan, max_rejects, ci, capture=capture,
                                                       col_map=resolution.col_map, defaults=resolution.defaults, stage=stage, diag=True),
                               staged_epilogue(schema, table, header_cols, meta, trigger_mode, uri, log_sql, capture=capture,
                                               post_sql=sequence_sql(schema, table, meta), stage=stage),
                               stream_args, chunk_rows, on_chunk=on_chunk),
                options=load_options, on_notice=on_notice,
                stall_after=stall_seconds(), on_stall=lambda idle: log_stall(logger, f"[Worker {worker_id}] {name}", idle))
        else:
            res = run_psql_script(script, options=load_options)
        sec = round(time.time() - t0, 2)
        counts, summary, reject_rows = parse_output(res.stdout)
        extra = dict(rejected=counts.get("rejected", 0), duplicates=counts.get("dup", 0), read=counts.get("raw", 0),
                     reject_summary=tuple(summary), reject_rows=tuple(reject_rows), trigger_mode=trigger_mode, path=path, staging=stage.label() if path != "fast bulk" else "")
        if delta or insert_only:
            extra.update(skipped=counts.get("skipped", 0),
                         batch_modes=", ".join(f"{k} {v}" for k, v in (getattr(res, "batch_modes", None) or {}).items()))

        if res.returncode != 0:
            err = clip_error(res.stderr or res.stdout or "psql failed")
            if reject_rows:       # the transaction rolled back; keep the rejected rows for review
                try:
                    persist_failed_file_rejects(uri, schema, table, reject_rows)
                except RuntimeError as e:
                    logger.warning(f"[Worker {worker_id}] Could not store the rejected rows of {uri}: {e}")
            record_history_failure("oracle", LAYER or "bronze", "s3", current_run_id(), uri, schema, table, err, counts.get("raw", 0), started=t0)
            return _failed(err, sec, **extra)

        if use_fast:
            m = re.search(r"COPY\s+(\d+)", res.stdout)
            rows = int(m.group(1)) if m else 0
            counts = {"raw": rows, "inserted": rows}
            extra.update(read=rows)
        inserted, updated = counts.get("inserted", 0), counts.get("updated", 0)
        rows = inserted + updated

        # Update loaded_rows and seconds
        try:
            update_sql = f"UPDATE {ORACLE_LOAD_LOG_TABLE} SET loaded_rows = {rows}, seconds = {sec} WHERE uri = {lit(uri)};"
            run_psql(update_sql)
        except RuntimeError as e:
            # Data and its load_log row are already committed; only the stats update failed.
            logger.warning(f"[Worker {worker_id}] Could not record row count for {uri}: {e}")

        if extra["rejected"]:
            logger.warning(f"[Worker {worker_id}] {name}: {extra['rejected']} row(s) rejected (see sweep_ctl.load_rejects / the report)")
        return LoadOutcome("SUCCESS", rows, sec, "", inserted=inserted, updated=updated,
                           unchanged=counts.get("unchanged", 0), **extra)
    except Exception as e:  # noqa: BLE001 - a worker must report any failure, never crash the pool
        logger.error(f"[Worker {worker_id}] Load failed for {uri}: {e}")
        record_history_failure("oracle", LAYER or "bronze", "s3", current_run_id(), uri, schema, table, clip_error(e), started=t0)
        return _failed(clip_error(e), round(time.time() - t0, 2))
    finally:
        record_stream_end(worker_id)


def load_snapshot_table(jobs, worker_id, region=AWS_REGION, max_rejects=DEFAULT_MAX_REJECTS, trigger_mode="replica", staging=None, staging_min_mb=None):
    """
    Day 2 of a table without a key in Oracle: TRUNCATE + ALL its files (`jobs`, in filename order) in ONE transaction. Returns [LoadOutcome] per job:
    all SUCCESS, or all FAILED with the old rows still in the table.
    """
    schema, table = jobs[0]["target_schema"].lower(), jobs[0]["target_table"].lower()
    t0 = time.time()
    size_mb = sum(float(j.get("size_mb") or int(j.get("size_bytes") or 0) / (1024**2)) for j in jobs)
    label = f"[Worker {worker_id}] {schema}.{table}"

    def fail(error, parts=(), **extra):
        for j in jobs:
            record_history_failure("oracle", LAYER or "bronze", "s3", current_run_id(), j["uri"], schema, table, error, started=t0)
        sec = round(time.time() - t0, 2)
        out = []
        for i, j in enumerate(jobs):
            counts, summary, rows = parts[i] if i < len(parts) else ({}, [], [])
            if rows:
                try:
                    persist_failed_file_rejects(j["uri"], schema, table, rows)
                except RuntimeError as e:
                    logger.warning(f"{label}: could not store the rejected rows of {j['uri']}: {e}")
            out.append(_failed(error, sec, rejected=counts.get("rejected", 0), read=counts.get("raw", 0), reject_summary=tuple(summary),
                               reject_rows=tuple(rows), path="truncate and load", **extra))
        return out

    record_stream_start(worker_id, {**jobs[0], "filename": f"{jobs[0].get('filename', '')}{f' + {len(jobs) - 1} more' if len(jobs) > 1 else ''}"}, size_mb,
                        [(j["uri"], int(j.get("size_bytes") or 0)) for j in jobs])
    try:
        files = []
        for j in jobs:
            _skip, file_cols, meta, resolution, plan, problem = plan_file(j, region)
            if not problem and files and set(resolution.table_cols) != set(files[0]["header_cols"]):
                problem = f"its columns differ from those of {jobs[0].get('filename')}"
            if problem:
                return fail(f"{j.get('filename', j['uri'])}: {problem} (the table was not touched)")
            xml_cols = xml_field_positions(file_cols, meta["columns"], resolution.col_map)
            files.append({"uri": j["uri"], "raw_cols": file_cols, "header_cols": resolution.table_cols, "plan": plan, "resolution": resolution,
                          "stream_cmd": stream_program_literal(j["uri"], region, xml_cols, len(file_cols)), "s3_meta": head_object(j["uri"], region),
                          "size_bytes": int(j.get("size_bytes") or 0), "file_format": j.get("file_format", "gzip")})
        stage, stage_why = choose_staging(size_mb, *staging_settings(staging, staging_min_mb))
        if stage.cluster:
            require_stage_schema()
        logger.info(f"{label}: no key in Oracle - TRUNCATE and load {len(jobs)} file(s) ({format_size_actual(size_mb)}) in one transaction ({stage_why})")
        ensure_delta_table(schema, table)
        script = snapshot_script(schema, table, files, meta, trigger_mode, max_rejects, current_run_id(), worker_id, stage, LAYER or "bronze")
        HEARTBEAT.loading(worker_id, "one", stage.label(), stage_why)
        res, parts = run_snapshot_load(script, "-c synchronous_commit=off -c statement_timeout=0 -c lock_timeout=0", label, logger)
        if res.returncode != 0:
            return fail(clip_error(res.stderr or res.stdout or "psql failed"), parts, staging=stage.label())
        sec = round(time.time() - t0, 2)
        out = []
        for j, (counts, summary, rows) in zip(jobs, parts):
            n = counts.get("inserted", 0)
            try:
                run_psql(f"UPDATE {ORACLE_LOAD_LOG_TABLE} SET loaded_rows = {n}, seconds = {sec} WHERE uri = {lit(j['uri'])};")
            except RuntimeError as e:
                logger.warning(f"{label}: could not record the row count of {j['uri']}: {e}")
            out.append(LoadOutcome("SUCCESS", n, sec, "", inserted=n, rejected=counts.get("rejected", 0), read=counts.get("raw", 0),
                                   reject_summary=tuple(summary), reject_rows=tuple(rows), trigger_mode=trigger_mode, path="truncate and load",
                                   staging=stage.label()))
        return out
    except Exception as e:  # noqa: BLE001 - a worker must report any failure, never crash the pool
        logger.error(f"{label}: load failed: {e}")
        return fail(clip_error(e))
    finally:
        record_stream_end(worker_id)


def table_of(job):
    return job["target_schema"].lower(), job["target_table"].lower()


def plan_units(jobs, map_jobs, fast_bulk, dry_run):
    """
    The work units of one level: [{"mode", "jobs", "error"}], one per table, small tables first, the files of a table in filename order.
      files     one file after the other - only ONE worker loads a table at a time
      parallel  its files may load side by side: an insert-only table on Day 1 (--fast-bulk, no keys yet)
      snapshot  Day 2 of a table without a key in Oracle: every file of the table in the file map, one transaction
      refuse    the table lost (or never got) the key it has in Oracle and already holds rows: appending would duplicate them, a TRUNCATE could destroy them
    """
    groups = {}
    for j in jobs:
        groups.setdefault(table_of(j), []).append(j)
    units = []
    for key, files in groups.items():
        unit = {"mode": "files", "jobs": sorted(files, key=filename_key), "error": ""}
        units.append(unit)
        if dry_run:
            continue
        meta = get_table_meta(*key)
        if meta["keys"] or not meta["columns"]:
            continue
        if fast_bulk:
            unit["mode"] = "parallel" if is_insert_only(*key) else "files"
            continue
        if is_insert_only(*key):
            continue
        state = oracle_key_state(files[0].get("owner") or key[0], files[0].get("table_name") or key[1])
        if state == KEYLESS:
            every = sorted((dict(j) for j in map_jobs if table_of(j) == key), key=filename_key)
            for j in every:
                j["load_level"] = files[0].get("load_level", "")
            unit.update(mode="snapshot", jobs=every)
        elif not is_table_empty(*key):
            why = "has a primary / unique key in Oracle that is missing in PostgreSQL" if state == KEYED else \
                "has no key in PostgreSQL and the Oracle metadata does not say whether it has one (run `python3 sweep.py oracle extract`)"
            unit.update(mode="refuse", error=f"{key[0]}.{key[1]} {why}, and the table already holds rows: nothing was loaded or truncated. Apply the keys "
                                             f"(python3 sweep.py oracle load-obj) for a Day 2 load, or use --fast-bulk for a Day 1 load")
    units.sort(key=lambda u: sum(int(j.get("size_bytes") or 0) for j in u["jobs"]))
    return units


def run_units(units, workers, load_file, load_snapshot):
    """
    Generator of (job, LoadOutcome) in completion order. A free worker takes the next file of a table nobody is loading; the next file of a table is
    queued behind the other tables when its previous file is done. load_file(job, worker_id) -> LoadOutcome, load_snapshot(jobs, worker_id) -> [LoadOutcome].
    """
    ids = queue.Queue()
    for i in range(1, workers + 1):
        ids.put(i)

    def work(fn, arg):
        wid = ids.get()
        try:
            return fn(arg, wid)
        finally:
            ids.put(wid)

    with ThreadPoolExecutor(max_workers=workers) as executor:
        running = {}

        def submit_file(job, rest):
            running[executor.submit(work, load_file, job)] = ([job], rest)
        for u in units:
            if u["mode"] == "refuse":
                for j in u["jobs"]:
                    yield j, _failed(u["error"])
            elif u["mode"] == "snapshot":
                running[executor.submit(work, load_snapshot, u["jobs"])] = (u["jobs"], None)
            elif u["mode"] == "parallel":
                for j in u["jobs"]:
                    submit_file(j, [])
            elif u["jobs"]:
                submit_file(u["jobs"][0], u["jobs"][1:])
        while running:
            finished, _ = wait(running, return_when=FIRST_COMPLETED)
            for f in finished:
                jobs, rest = running.pop(f)
                out = f.result()
                if rest:
                    submit_file(rest[0], rest[1:])
                yield from zip(jobs, out if rest is None else [out])


def _legacy_selector(tables_filter, exclude_tables, file_uri, filename, dry_run):
    """Selector for callers that still pass the old set / string arguments."""
    ref = lambda t: (None, t.lower()) if "." not in t else tuple(t.lower().split(".", 1))
    return Selector(tables=[ref(t) for t in (tables_filter or ())], exclude=[ref(t) for t in (exclude_tables or ())],
                    files=[f for f in (file_uri, filename) if f], dry_run=bool(dry_run))


def run_stream_load(workers=DEFAULT_WORKERS, tables_filter=None, exclude_tables=None, file_uri=None, filename=None, limit_files=None, max_size_mb=None, min_size_mb=None, dry_run=False, gate_pass=False, reload=False,
                    max_rejects=DEFAULT_MAX_REJECTS, fast_bulk=False, trigger_mode="auto", selector=None, layer=None,
                    chunk_rows=DEFAULT_CHUNK_ROWS, chunk_min_mb=DEFAULT_CHUNK_MIN_MB, staging=None, staging_min_mb=None,
                    plain_insert=False, skip_batches=0, stop_after_batches=0):
    ts = get_timestamp()
    sel = selector or _legacy_selector(tables_filter, exclude_tables, file_uri, filename, dry_run)
    dry_run = dry_run or sel.dry_run
    global FE_RULES
    FE_RULES = None                       # the FE loader rules and the table layouts are read again for every run
    META_CACHE.clear()
    COL_CACHE.clear()
    if not has_db_auth():
        logger.error(AUTH_HELP)
        return False
    map_path = ORACLE_OUTPUTS_DIR / "oracle_02_s3_file_map.csv"
    if not map_path.exists():
        map_path = ORACLE_OUTPUTS_DIR / "s3_file_map.csv"

    if not map_path.exists():
        logger.error(f"File map not found at {map_path}. Run 02_s3Inventory.py first.")
        return False

    with open(map_path, "r", encoding="utf-8") as f:
        all_jobs = list(csv.DictReader(f))

    if not all_jobs:
        logger.error("No jobs found in s3_file_map.csv.")
        return False

    map_jobs = list(all_jobs)               # every file of the map: a table that is replaced (snapshot) always needs ALL its files

    # Apply Gate-Pass filter if requested
    if gate_pass:
        gate_txt = ORACLE_OUTPUTS_DIR / "oracle_03_gate_pass_tables.txt"
        if not gate_txt.exists():
            gate_txt = ORACLE_OUTPUTS_DIR / "gate_pass_tables.txt"
        gate_csv = ORACLE_OUTPUTS_DIR / "gate_results.csv"
        passed_tables = set()

        if gate_txt.exists():
            with open(gate_txt, "r", encoding="utf-8") as f:
                passed_tables = {line.strip().upper() for line in f if line.strip()}
        elif gate_csv.exists():
            with open(gate_csv, "r", encoding="utf-8") as f:
                for r in csv.DictReader(f):
                    if r.get("status", "").upper() in ("PASS", "WARN") or int(r.get("blocks", 1) or 0) == 0:
                        passed_tables.add(f"{r['owner']}.{r['table_name']}".upper())
                        passed_tables.add(r['table_name'].upper())
        else:
            # Check latest report in reports/
            gate_reports = sorted(ORACLE_REPORTS_DIR.glob("*type*gate*report*.xlsx"), reverse=True)
            if gate_reports:
                try:
                    import openpyxl
                    wb = openpyxl.load_workbook(gate_reports[0], data_only=True)
                    if "Table_Results" in wb.sheetnames:
                        ws = wb["Table_Results"]
                        rows = list(ws.iter_rows(values_only=True))
                        if rows:
                            h = [str(x).lower() if x else "" for x in rows[0]]
                            o_idx = h.index("owner") if "owner" in h else -1
                            t_idx = h.index("table_name") if "table_name" in h else -1
                            s_idx = h.index("status") if "status" in h else -1
                            b_idx = h.index("blocks") if "blocks" in h else -1
                            for r in rows[1:]:
                                is_pass = False
                                if s_idx != -1 and str(r[s_idx]).upper() in ("PASS", "WARN"):
                                    is_pass = True
                                elif b_idx != -1 and int(r[b_idx] or 0) == 0:
                                    is_pass = True
                                if is_pass:
                                    o = str(r[o_idx]).upper() if o_idx != -1 else ""
                                    t = str(r[t_idx]).upper() if t_idx != -1 else ""
                                    passed_tables.add(f"{o}.{t}")
                                    passed_tables.add(t)
                except (OSError, ValueError, KeyError, IndexError) as e:
                    logger.warning(f"Could not read gate report: {e}")

        if not passed_tables:
            logger.error("No passed tables found from type gate! Run 'python3 sweep.py oracle gate' first.")
            return False

        logger.info(f"Gate-Pass Active: Filtering ingestion to only the {len(passed_tables)} table(s) that PASSED the type gate.")
        all_jobs = [j for j in all_jobs if f"{j['owner']}.{j['table_name']}".upper() in passed_tables
                    or f"{j['target_schema']}.{j['target_table']}".upper() in passed_tables
                    or j['table_name'].upper() in passed_tables]

    # Selectors (--tables / --schemas / --exclude-tables / --file / --filename): validated BEFORE anything runs
    names = [(j["owner"], j["table_name"]) for j in all_jobs] + [(j["target_schema"], j["target_table"]) for j in all_jobs]
    validate_or_exit(sel.validate_tables, names, what="the file map", logger=logger)
    validate_or_exit(sel.validate_files, [j["uri"] for j in all_jobs], what="the file map", logger=logger)
    all_jobs = [j for j in all_jobs
                if (sel.matches(j["owner"], j["table_name"]) or sel.matches(j["target_schema"], j["target_table"]))
                and (not sel.files or sel.matches_file(j["uri"]) or sel.matches_file(j.get("filename", "")))]
    file_uri = filename = sel.files[0] if sel.files else None     # a named file is always loaded (like --reload)

    if layer is not None and layer.manifest_path.exists():      # a layer only ever touches the tables of its own manifest
        keep = set(restrict_to_manifest(layer, [(j["target_schema"], j["target_table"]) for j in all_jobs], logger, "the load"))
        all_jobs = [j for j in all_jobs if (j["target_schema"], j["target_table"]) in keep]

    # Filter by size range if specified
    if max_size_mb is not None:
        all_jobs = [j for j in all_jobs if float(j.get("size_mb") or (int(j.get("size_bytes") or 0) / (1024**2))) <= max_size_mb]

    if min_size_mb is not None:
        all_jobs = [j for j in all_jobs if float(j.get("size_mb") or (int(j.get("size_bytes") or 0) / (1024**2))) >= min_size_mb]

    # Small to large inside a level (and overall with --fast-bulk); the level order itself is decided below
    all_jobs.sort(key=lambda x: (int(x.get("size_bytes") or 0), x.get("filename", "")))

    if limit_files:
        all_jobs = all_jobs[:limit_files]

    total_candidates = len(all_jobs)
    changed_count = 0
    if not reload and not file_uri and not filename and not dry_run:
        stored_log = get_loaded_log()
        known = [j["uri"] for j in all_jobs if j["uri"] in stored_log and any(stored_log[j["uri"]].values())]
        live = head_many(known, region=AWS_REGION) if known else {}
        pending_jobs, legacy, would_skip = [], 0, []
        for j in all_jobs:
            action, why = classify_job(j, stored_log.get(j["uri"]), live.get(j["uri"]))
            if action == "skip":
                legacy += "without S3 metadata" in why
                would_skip.append(j)
                continue
            if action == "reload":
                changed_count += 1
                logger.info(f"Reloading {j['filename']}: {why}")
            pending_jobs.append(j)
        if would_skip:     # loaded and unchanged - but only while the target table still holds rows (not truncated by hand)
            loaded_rows = get_loaded_rows()
            nonempty = tables_with_rows({(j["target_schema"], j["target_table"]) for j in would_skip if loaded_rows.get(j["uri"], 1) > 0})
            for j in would_skip:
                if loaded_rows.get(j["uri"], 1) > 0 and (j["target_schema"].lower(), j["target_table"].lower()) not in nonempty:
                    changed_count += 1
                    logger.info(f"Reloading {j['filename']}: target table {j['target_schema']}.{j['target_table']} is empty")
                    pending_jobs.append(j)
        skipped_count = total_candidates - len(pending_jobs)
        if legacy:
            logger.warning(f"{legacy} file(s) were loaded before S3 metadata was recorded and are treated as loaded "
                           f"(run with --reload to load them again and record their metadata).")
    else:
        pending_jobs = all_jobs
        skipped_count = 0

    if fast_bulk:
        # fast bulk loads are not FK-ordered: smallest to largest
        for j in pending_jobs:
            j["load_level"] = 0
        level_plan = [(0, pending_jobs)]
        order_text = "Small tables first, one worker per table, files in filename order (--fast-bulk)"
    else:
        level_plan = plan_levels(pending_jobs) if pending_jobs else []
        order_text = "Parent tables first, level by level; one worker per table, files in filename order"
        pending_jobs = [j for _, files in level_plan for j in files]

    logger.info("=" * 70)
    logger.info(f"SWEEP Ingestion Engine: {len(pending_jobs)} pending file(s) ({skipped_count} already loaded, {changed_count} re-delivered)")
    logger.info(f"Order: {order_text} | Workers: {workers} | Gate-Pass: {gate_pass} | Dry-Run: {dry_run}")
    if len(level_plan) > 1 or (level_plan and not fast_bulk):
        for lv, files in level_plan:
            logger.info(f"  level {lv}: {len({(f['target_schema'], f['target_table']) for f in files}):>5} table(s), {len(files):>5} file(s)")
    logger.info("=" * 70)

    if not pending_jobs:
        logger.info("All planned files have already been loaded into PostgreSQL. Nothing to do.")
        return True

    if not dry_run:
        try:
            check_postgres_version()
        except RuntimeError as e:
            logger.error(str(e))
            return False
        ensure_reject_table()
        if trigger_mode == "auto":
            trigger_mode = probe_trigger_mode()
        logger.info(f"Staged loads of files >= {chunk_min_mb:g} MB run in chunks of {chunk_rows:,} rows" if chunk_rows > 0
                    else "Chunked staging is off (--chunk-rows 0)")
        d_rows = delta_batch_rows()
        logger.info(f"Delta mode: big files (>= {chunk_min_mb:g} MB, table with a primary / unique key) are loaded in committed batches of {d_rows:,} rows"
                    f"{' (plain insert with ON CONFLICT DO NOTHING)' if plain_insert else ''}; every batch registers its own delta for promote"
                    if d_rows > 0 and chunk_rows > 0 else "Delta mode is off (SWEEP_DELTA_BATCH_ROWS=0 or --chunk-rows 0): big files load in one transaction")
        only = entries()
        logger.info("Inserts only, no updates (SWEEP_INSERT_ONLY_TABLES): " + (", ".join(only) or "no table"))
        for text in insert_only_problems():
            logger.warning(f"SWEEP_INSERT_ONLY_TABLES: {text}" if not text.startswith("SWEEP_") else text)
        if skip_batches or stop_after_batches:
            logger.warning(f"Batch window: --skip-batches {skip_batches}" + (f", --stop-after-batches {stop_after_batches}" if stop_after_batches else "")
                           + " - applies to every batched file of this run; use --file for one file")
        logger.info(f"Triggers are switched off per load transaction via: {trigger_mode} "
                    f"({'session_replication_role = replica' if trigger_mode == 'replica' else 'ALTER TABLE ... DISABLE TRIGGER (table lock until commit)'})")
        logger.info(("A file fails when " + str(max_rejects) + " rejected rows are reached"
                     if max_rejects else "Rejected rows never fail a file (only technical errors roll it back)")
                    + f"; fast bulk: {fast_bulk}")
    else:
        trigger_mode = trigger_mode if trigger_mode != "auto" else "replica"

    results = []
    reject_summary_rows = []
    reject_rows_all = []
    completed_files = 0
    planned = len(pending_jobs)           # grows when a replaced table needs files that were already loaded
    total_loaded_rows = 0
    total_loaded_bytes = 0
    t_start = time.time()

    for level, level_jobs in level_plan:
        if not level_jobs:
            continue
        if not fast_bulk:
            logger.info(f"--- level {level}: loading {len(level_jobs)} file(s); the next level starts when all of them are done ---")
        units = plan_units(level_jobs, map_jobs, fast_bulk, dry_run)
        for u in units:
            for j in u["jobs"] if u["mode"] == "refuse" else ():                 # never in a dry run (plan_units)
                record_history_failure("oracle", LAYER or "bronze", "s3", current_run_id(), j["uri"], *table_of(j), u["error"], started=time.time())
            if u["mode"] == "snapshot" and len(u["jobs"]) > sum(1 for j in level_jobs if table_of(j) == table_of(u["jobs"][0])):
                logger.info(f"{'.'.join(table_of(u['jobs'][0]))}: the table is replaced, so all {len(u['jobs'])} file(s) of the file map are loaded")

        def load_file(job, worker_id):
            return load_with_retry(job, worker_id, dry_run=dry_run, max_rejects=max_rejects, fast_bulk=fast_bulk, trigger_mode=trigger_mode,
                                   chunk_rows=chunk_rows, chunk_min_mb=chunk_min_mb, staging=staging, staging_min_mb=staging_min_mb,
                                   plain_insert=plain_insert, skip_batches=skip_batches, stop_after_batches=stop_after_batches)

        def load_snapshot(jobs, worker_id):
            return load_snapshot_table(jobs, worker_id, max_rejects=max_rejects, trigger_mode=trigger_mode, staging=staging, staging_min_mb=staging_min_mb)
        planned += sum(len(u["jobs"]) for u in units) - len(level_jobs)
        for job, out in run_units(units, workers, load_file, load_snapshot):
            status, rows, sec, msg = out.status, out.rows, out.seconds, out.error
            completed_files += 1

            if status == "SUCCESS":
                total_loaded_rows += rows
                total_loaded_bytes += int(job.get("size_bytes") or 0)
                rate = round(rows / sec) if sec > 0 else 0
                logger.info(f"[{completed_files}/{planned}] OK: {job['filename']} -> "
                            f"{job['target_schema']}.{job['target_table']} ({rows:,} rows in {sec}s ~ {rate:,} r/s; "
                            f"inserted {out.inserted:,}, updated {out.updated:,}, rejected {out.rejected:,}, duplicates dropped {out.duplicates:,})")
            elif status == "DRY_RUN":
                logger.info(f"[{completed_files}/{planned}] DRY-RUN OK: {job['filename']} -> "
                            f"{job['target_schema']}.{job['target_table']} ({job['size_mb']} MB){msg}")
            elif status == "SKIPPED":
                logger.warning(f"[{completed_files}/{planned}] SKIPPED: {job['filename']} -> {msg}")
            else:
                logger.error(f"[{completed_files}/{planned}] FAILED: {job['filename']} -> {msg}")

            results.append({
                "load_level": job.get("load_level", ""),
                "load_path": out.path,
                "staging": out.staging,
                "attempts": out.attempts,
            "load_order_rank": job.get("load_order_rank", ""),
                "target_schema": job["target_schema"],
                "target_table": job["target_table"],
                "filename": job["filename"],
                "size_mb": job["size_mb"],
                "file_format": job.get("file_format", "gzip"),
                "status": status,
                "loaded_rows": rows,
                "rows_read": out.read,
                "rows_inserted": out.inserted,
                "rows_updated": out.updated,
                "rows_unchanged": out.unchanged,
                "rows_rejected": out.rejected,
                "duplicates_dropped": out.duplicates,
                "rows_in_skipped_batches": out.skipped,
                "batch_modes": out.batch_modes,
                "duration_seconds": sec,
                "error_message": msg,
                "uri": job["uri"]
            })
            for g in out.reject_summary:
                reject_summary_rows.append({"filename": job["filename"], "target_table": f"{job['target_schema']}.{job['target_table']}",
                                            "reason": g.get("reason"), "detail": g.get("detail"), "rows": g.get("n"),
                                            "file_status": status})
            for r in out.reject_rows:
                reject_rows_all.append({"filename": job["filename"], "target_table": f"{job['target_schema']}.{job['target_table']}",
                                        "record_no": r.get("row_no"), "reason": r.get("reason"), "detail": r.get("detail"),
                                        "row_data": clip_error(json.dumps(r.get("row"), ensure_ascii=False, default=str)),
                                        "file_status": status})

    total_time = round(time.time() - t_start, 2)
    success_count = sum(1 for r in results if r["status"] == "SUCCESS")
    failed_count = sum(1 for r in results if r["status"] == "FAILED")

    logger.info("=" * 70)
    logger.info(f"Ingestion finished in {total_time}s. Loaded: {success_count}, Failed: {failed_count}, Rows: {total_loaded_rows:,}")
    n_cluster = sum(1 for r in results if r.get("staging") == "cluster")
    if n_cluster:
        logger.info(f"{n_cluster} file(s) were staged in sweep_stage on the cluster volume (the others in temp tables)")
    logger.info("=" * 70)

    # Generate Excel Report
    report_file = ORACLE_REPORTS_DIR / f"{get_db_name()}_oracle_06_load_data_report_{ts}.xlsx"
    summary_sheet = [
        {"Metric": "Ingestion Timestamp", "Value": ts},
        {"Metric": "Gate-Pass Filter Applied", "Value": "YES (Passed Tables Only)" if gate_pass else "NO (All Ingestion Tables)"},
        {"Metric": "Total Candidate Files", "Value": total_candidates},
        {"Metric": "Files Executed This Run", "Value": planned},
        {"Metric": "Successfully Loaded Files", "Value": success_count},
        {"Metric": "Failed Files", "Value": failed_count},
        {"Metric": "Skipped (Already Completed)", "Value": skipped_count},
        {"Metric": "Total Rows Loaded", "Value": total_loaded_rows},
        {"Metric": "Total Volume Ingested (GB)", "Value": round(total_loaded_bytes / (1024**3), 2)},
        {"Metric": "Total Ingestion Time (s)", "Value": total_time},
        {"Metric": "Overall Throughput", "Value": f"{round(total_loaded_rows / max(total_time, 0.1)):,} rows/sec"}
    ]

    total_rejected = sum(r.get("rows_rejected", 0) for r in results)
    total_dups = sum(r.get("duplicates_dropped", 0) for r in results)
    summary_sheet += [
        {"Metric": "Rows Rejected (bad rows)", "Value": total_rejected},
        {"Metric": "Duplicate Rows Dropped (in-file, last row wins)", "Value": total_dups},
        {"Metric": "Reject Limit Per File", "Value": max_rejects if max_rejects else "none"},
        {"Metric": "Trigger Handling", "Value": trigger_mode},
    ]
    empty_summary = [{"filename": "NONE", "target_table": "NONE", "reason": "No rows were rejected or dropped", "detail": "", "rows": 0, "file_status": ""}]
    empty_rows = [{"filename": "NONE", "target_table": "NONE", "record_no": 0, "reason": "No rows were rejected", "detail": "", "row_data": "", "file_status": ""}]
    sheets = {
        "Summary": summary_sheet,
        "File_Execution_Details": results,
        "Reject_Summary": reject_summary_rows or empty_summary,
        "Rejected_Rows": reject_rows_all[:MAX_REJECT_ROWS_IN_REPORT] or empty_rows,
    }
    generate_excel_report(report_file, sheets)
    logger.info(f"Excel report generated: {report_file}")
    record_stream_end(None)

    total_inserted = sum(r.get("rows_inserted", 0) for r in results)
    total_updated = sum(r.get("rows_updated", 0) for r in results)
    total_unchanged = sum(r.get("rows_unchanged", 0) for r in results)
    log_summary(logger, Path(__file__).name, [
        "Files",
        ("candidate files planned", total_candidates),
        ("skipped (already loaded, unchanged)", skipped_count),
        ("executed this run", planned),
        ("  - loaded", success_count),
        ("  - failed", failed_count),
        "Rows",
        ("loaded (inserted + updated)", total_loaded_rows),
        ("  - inserted", total_inserted),
        ("  - updated (value changed)", total_updated),
        ("unchanged (identical, not touched)", total_unchanged),
        ("rejected (see Rejected_Rows sheet)", total_rejected),
        ("duplicates dropped", total_dups),
        ("in batches not loaded (--skip-batches / --stop-after-batches)", sum(r.get("rows_in_skipped_batches", 0) for r in results)),
        "Performance",
        ("volume loaded (GB)", round(total_loaded_bytes / (1024**3), 2)),
        ("elapsed (seconds)", total_time),
        ("throughput (rows/sec)", round(total_loaded_rows / max(total_time, 0.1))),
    ])

    return failed_count == 0


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="06_loadData.py - Multi-Worker S3 Streaming Ingestion")
    parser.add_argument("--workers", type=int, default=DEFAULT_WORKERS, help=f"Parallel workers (default: {DEFAULT_WORKERS})")
    add_targeting_args(parser, schemas="--owners", file=True)
    add_layer_arg(parser)
    parser.add_argument("--gate-pass", action="store_true", help="Load only tables that passed the pre-flight type gate")
    parser.add_argument("--limit-files", type=int, help="Limit number of files to load (for testing)")
    parser.add_argument("--max-size-mb", type=float, help="Filter files with size <= max_size_mb")
    parser.add_argument("--min-size-mb", type=float, help="Filter files with size >= min_size_mb")
    parser.add_argument("--reload", action="store_true", help="Force reloading/upserting files even if previously loaded")
    parser.add_argument("--full", action="store_true",
                        help="Do not capture the applied delta of this load: the promote hop copies the whole table instead")
    # defaults of the flags: command line > shell > settings file (SWEEP_MAX_REJECTS, SWEEP_CHUNK_ROWS, ...) > built-in; a wrong value is a clear message
    d_rejects = sweep_common.env_int("SWEEP_MAX_REJECTS", DEFAULT_MAX_REJECTS)
    d_chunk_rows = sweep_common.env_int("SWEEP_CHUNK_ROWS", DEFAULT_CHUNK_ROWS)
    d_chunk_min = sweep_common.env_float("SWEEP_CHUNK_MIN_MB", DEFAULT_CHUNK_MIN_MB)
    d_trigger = sweep_common.env_choice("SWEEP_TRIGGER_MODE", ("auto", "replica", "disable"), DEFAULT_TRIGGER_MODE)
    d_fast = sweep_common.env_bool("SWEEP_FAST_BULK", DEFAULT_FAST_BULK)
    d_plain = sweep_common.env_bool("SWEEP_PLAIN_INSERT", DEFAULT_PLAIN_INSERT)
    parser.add_argument("--max-rejects", type=int, default=d_rejects,
                        help=f"Fail (and roll back) a file when this many rows are rejected (default {d_rejects}; 0 = never, only technical errors fail a file; SWEEP_MAX_REJECTS)")
    parser.add_argument("--fast-bulk", action="store_true", default=d_fast,
                        help="Direct COPY (no temp staging) into a BARE table - no key, foreign key, CHECK, index or trigger - empty or not (the part files of one "
                             "table); NOT NULL and identity columns are fine. Registered as a full copy. One bad row fails the file. Otherwise the staged "
                             "load is used and the log names the object that forced it")
    parser.add_argument("--chunk-rows", type=int, default=d_chunk_rows,
                        help=f"Staged loads of big files run in chunks of this many records inside the one transaction (bounds memory and sort work; "
                             f"it does NOT bound the DISK of TEMP staging tables, see --staging). Default {d_chunk_rows:,}; 0 = never chunk (SWEEP_CHUNK_ROWS)")
    parser.add_argument("--chunk-min-mb", type=float, default=d_chunk_min,
                        help=f"Only files at least this big (compressed size, MB) are loaded in chunks (default {d_chunk_min:g}; SWEEP_CHUNK_MIN_MB)")
    add_staging_args(parser)
    parser.add_argument("--plain-insert", action="store_true", default=d_plain,
                        help="Delta batches: INSERT ... ON CONFLICT DO NOTHING of the batch (sorted by partition key + primary key); only the rows that clash "
                             "are probed and upserted. Fastest for a first load / mostly new rows")
    parser.add_argument("--skip-batches", type=int, default=0, metavar="N",
                        help="Delta batches: do not load the first N batches (assumed committed by an earlier run of the same file)")
    parser.add_argument("--stop-after-batches", type=int, default=0, metavar="N",
                        help="Delta batches: stop after batch N (a PARTIAL load; load the rest later with --skip-batches N). 0 = all")
    parser.add_argument("--trigger-mode", choices=["auto", "replica", "disable"], default=d_trigger,
                        help="How triggers are switched off during a load: session_replication_role=replica (no table lock), "
                             "or ALTER TABLE DISABLE TRIGGER (needs table ownership, locks the table). auto = replica if allowed")
    args = parser.parse_args()
    if args.skip_batches < 0 or args.stop_after_batches < 0:
        parser.error("--skip-batches and --stop-after-batches must be 0 or more")

    layer = ensure_layer(args, logger)
    sweep_common.set_loader_tag(sweep_common.TAG_LOADER)      # createdby_m = 'dcc_migration' for every row this run loads
    require_bronze(layer, logger, "Oracle Step 06")
    require_migrated(logger)
    FULL_LOAD = args.full
    ok = run_stream_load(
        workers=args.workers,
        limit_files=args.limit_files,
        max_size_mb=args.max_size_mb,
        min_size_mb=args.min_size_mb,
        gate_pass=args.gate_pass,
        reload=args.reload,
        max_rejects=args.max_rejects,
        fast_bulk=args.fast_bulk,
        trigger_mode=args.trigger_mode,
        chunk_rows=args.chunk_rows,
        chunk_min_mb=args.chunk_min_mb,
        staging=args.staging, staging_min_mb=args.staging_min_mb,
        plain_insert=args.plain_insert, skip_batches=args.skip_batches, stop_after_batches=args.stop_after_batches,
        selector=selector_or_exit(args, logger),
        layer=layer,
    )
    sys.exit(0 if ok else 1)
