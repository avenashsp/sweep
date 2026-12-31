#!/usr/bin/env python3
"""
track_oracle/oracle_06_plain.py - the two Day 2 loads that never upsert (8.20).

  insert-only   the tables of SWEEP_INSERT_ONLY_TABLES: the source only ever delivers NEW rows. The file is streamed in chunks of
                SWEEP_DELTA_BATCH_ROWS rows (default 5,000,000); every chunk is ONE transaction: staging table -> validation -> plain
                INSERT -> delta for promote -> load_history row -> COMMIT. No sort and no search for duplicates: the insert skips a row whose
                key is taken (ON CONFLICT DO NOTHING) and only a chunk that really has such rows looks up which ones they are; they go to
                sweep_ctl.load_rejects as DUPLICATE_KEY. A failure keeps the committed chunks; the message names the --skip-batches to resume.
                The last chunk is committed only after the source stream ended cleanly, so a broken download never commits half a chunk.

  snapshot      a table WITHOUT a key in Oracle: every delivery is the full table. TRUNCATE + ALL files of the table in ONE transaction
                (a failure in any file keeps the old rows), registered as a full copy, so promote replaces the table in the next layer.

`chunk_apply_sql` (the insert-only chunk) is also what `promote` runs for these tables, see engine/pipeline/sweep_promote.
"""
import re
import subprocess
import uuid

import engine.core.sweep_audit as sweep_audit
from engine.core.sweep_common import lit, log_stall, q, query_db_dicts, run_psql, run_psql_script, run_psql_script_stream, stall_seconds
from engine.core.sweep_platform import group_popen_kwargs, kill_process_group
from engine.pipeline.sweep_delta import capture_setup_sql, capture_spec, registry_sql
from engine.pipeline.sweep_heartbeat import Progress
from engine.pipeline.sweep_loadpipe import (HISTORY_TABLE, REJECT_TABLE, csv_chunks, history_insert_sql, insert_items, parse_output,
                                            retry_file_load, sequence_sql)
from track_oracle.oracle_06_pipeline import (_trigger_off_on, copy_from_program, copy_from_stdin, load_log_insert, max_rejects_sql,
                                             probe_guard_begin_sql, probe_guard_end_sql, rejects_echo, staged_chunk, staged_prologue, staged_validate)

HEADER = "\\set ON_ERROR_STOP on\n\\pset tuples_only on\n\\pset format unaligned\n"
DUPLICATE_KEY = "DUPLICATE_KEY"            # reason in sweep_ctl.load_rejects: the key is already in the table (or earlier in the same chunk)
CHUNK_TAG = "insert-only chunk"            # message of the load_history row of every committed chunk


def _n(kind):
    return f"(SELECT COALESCE(sum(n), 0) FROM _c WHERE k = '{kind}')"


# -----------------------------------------------------------------------------
# insert-only: one chunk (shared by Step 06 and promote)
# -----------------------------------------------------------------------------
def chunk_begin_sql(schema, table, raw_cols, meta, trigger_mode, stage, first_row=1, pre_sql=""):
    """BEGIN + the staging tables of one chunk; `first_row` keeps the record number of the FILE in load_rejects."""
    off, _on = _trigger_off_on(schema, table, meta, trigger_mode)
    raw_defs = ", ".join(f"{q(c)} text" for c in raw_cols)
    return ("BEGIN;\n" + pre_sql + off +
            stage.create_table(stage.raw, f"_row_no bigint GENERATED ALWAYS AS IDENTITY (START WITH {int(first_row)}), {raw_defs}") +
            "CREATE TEMP TABLE _c (k text PRIMARY KEY, n bigint NOT NULL DEFAULT 0) ON COMMIT DROP;\n"
            "CREATE TEMP TABLE _rej (row_no bigint, reason text, detail text, row_data jsonb) ON COMMIT DROP;\n")


def chunk_apply_sql(schema, table, header_cols, meta, plan, trigger_mode, stage, uri, *, capture=None, col_map=None, defaults=None,
                    audit=sweep_audit.TAG_LOADER, track="oracle", max_rejects=0, message=None, always_register=False):
    """
    Everything between the COPY and the COMMIT of one insert-only chunk. Counters in _c: raw, staged, clash, inserted, rejected.
    capture {run_id, layer, uris, downstream, full, seq, strict}: the inserted rows go to the delta table under one sequence number.
    """
    tgt = f"{q(schema)}.{q(table)}"
    stg = stage.stg
    _off, on = _trigger_off_on(schema, table, meta, trigger_mode)
    cols, items = insert_items(header_cols, meta["columns"], audit)
    head = ", ".join(q(c) for c in cols)
    keys = meta["keys"]
    s = [staged_validate(schema, table, header_cols, meta, plan, None, col_map=col_map, defaults=defaults, audit=audit, stage=stage),
         f"INSERT INTO _c SELECT 'staged', count(*) FROM {stg};\n"]
    add = s.append
    if capture:
        add(capture_setup_sql(schema, table, capture.get("full", False), seq=capture.get("seq"), strict=capture.get("strict", True), empty_is_full=False))
    add(f"INSERT INTO {tgt} ({head}){' OVERRIDING SYSTEM VALUE' if plan['identity'] else ''} SELECT {', '.join(items)} FROM {stg} AS s"
        f"{' ON CONFLICT DO NOTHING' if keys else ''};\n\\set n_ins :ROW_COUNT\nINSERT INTO _c VALUES ('inserted', :n_ins);\n")
    if keys:
        arb = plan["arbiter"] or keys[0]
        kc = arb["cols"]
        names = "; ".join(f"{k['name']} ({','.join(k['cols'])})" for k in keys)
        notnull = " AND ".join(f"s.{q(c)} IS NOT NULL" for c in kc)
        join = " AND ".join(f"t.{q(c)} = s.{q(c)}" for c in kc)
        # only when rows are missing: a staged row went in when the table holds its key in a row THIS transaction wrote (and it is the first of that key)
        add(f"SELECT {_n('staged')} <> :n_ins AS has_clash \\gset\n\\if :has_clash\n"
            f"ANALYZE {stg};\n" + probe_guard_begin_sql() +
            "CREATE TEMP TABLE _clash ON COMMIT DROP AS SELECT _row_no FROM (SELECT s._row_no, t.hit, row_number() OVER (PARTITION BY "
            f"{', '.join('s.' + q(c) for c in kc)} ORDER BY s._row_no) AS rn FROM {stg} s LEFT JOIN LATERAL (SELECT true AS hit FROM {tgt} t "
            f"WHERE {join} AND t.xmin = pg_current_xact_id()::xid LIMIT 1) t ON true WHERE {notnull}) x WHERE hit IS NULL OR rn > 1;\n"
            + probe_guard_end_sql() +
            f"INSERT INTO _rej SELECT s._row_no, '{DUPLICATE_KEY}', {lit('already in the table: ' + names)}, to_jsonb(s) - '_row_no' "
            f"FROM {stg} s JOIN _clash x ON x._row_no = s._row_no;\n"
            f"DELETE FROM {stg} s USING _clash x WHERE x._row_no = s._row_no;\n"
            "INSERT INTO _c SELECT 'clash', count(*) FROM _clash;\n\\endif\n")
    add("INSERT INTO _c SELECT 'rejected', count(DISTINCT row_no) FROM _rej;\n"
        "DO $$ DECLARE r bigint; i bigint; x bigint; BEGIN "
        f"r := {_n('raw')}; i := {_n('inserted')}; x := {_n('rejected')}; "
        "IF r <> i + x THEN RAISE EXCEPTION 'Row count check failed: % rows read but % inserted + % rejected', r, i, x; END IF; END $$;\n")
    if capture:
        if capture.get("downstream", True):
            spec = capture_spec(schema, table)
            add(f"INSERT INTO {spec['delta']} ({head}, _seq, _op, _row_no) SELECT {', '.join(items)}, {spec['seq']}, 'I', s._row_no "
                f"FROM {stg} AS s WHERE NOT {spec['skip']};\n")
        add(registry_sql(schema, table, capture["run_id"], capture["uris"], header_cols, capture.get("layer"), _n("inserted"), "0",
                         keep_delta=capture.get("downstream", True), message=message, always=always_register))
    add(f"INSERT INTO {REJECT_TABLE} (track, uri, target_schema, target_table, row_no, reason, detail, row_data, file_status) "
        f"SELECT {lit(track)}, {lit(uri)}, {lit(schema)}, {lit(table)}, row_no, reason, detail, row_data, 'LOADED' FROM _rej;\n")
    if max_rejects and max_rejects > 0:                 # the limit counts the whole file: the chunks before this one are in _tot
        add(max_rejects_sql(max_rejects, "(SELECT 'rejected' AS k, n FROM _c WHERE k = 'rejected' UNION ALL SELECT 'rejected', rejected FROM _tot)"))
    add(on)
    add(f"DROP TABLE {stage.raw}, {stg};\n")
    return "".join(s)


# -----------------------------------------------------------------------------
# insert-only: one S3 file (Step 06, Day 2)
# -----------------------------------------------------------------------------
def committed_chunks(uri, schema, table, token=None, s3_meta=None):
    """
    (last committed chunk, rows per chunk) of this file: of the load `token`, or - without a token - of an earlier load of the same object
    (same ETag) that did not finish. (0, 0) = none.
    """
    where = f"uri = {lit(uri)} AND target_schema = {lit(schema)} AND target_table = {lit(table)} AND status = 'SUCCESS' AND message LIKE '{CHUNK_TAG} %'"
    if token:
        where += f" AND message LIKE '%load {token}'"
    elif s3_meta and s3_meta.get("etag"):
        where += f" AND s3_etag = {lit(s3_meta['etag'])}"
    rows = query_db_dicts(f"SELECT split_part(message, ' ', 3)::bigint AS no, split_part(message, ' ', 5)::bigint AS size FROM {HISTORY_TABLE} "
                          f"WHERE {where} ORDER BY 1 DESC LIMIT 1")
    return (int(rows[0]["no"]), int(rows[0]["size"])) if rows else (0, 0)


def feed_chunks(argv, batch_rows, skip, stop, begin, apply, last_commit, commit, errf, state):
    """
    Script pieces of one file. A chunk is committed when the NEXT record arrives or when the stream ended with exit code 0 (`last_commit`):
    the end of a broken download is never taken for the end of the file. `state` receives partial.
    """
    proc = subprocess.Popen(argv, stdout=subprocess.PIPE, stderr=errf, **group_popen_kwargs())
    no, offset, copying, pending = 1, 0, False, False
    try:
        for kind, payload in csv_chunks(proc.stdout, batch_rows):
            if no > skip and kind == "data" and not copying:
                if stop and no > stop:
                    state["partial"] = True
                    break
                if pending:
                    yield commit(no - 1)
                    pending = False
                yield begin(offset + 1)
                copying = True
            if kind == "data":
                if copying:
                    yield payload
                continue
            offset += payload
            if copying:
                yield "\\.\n" + apply(no)
                copying, pending = False, True
            no += 1
        if not state["partial"]:
            rc = proc.wait()
            if rc != 0:
                errf.seek(0)
                raise RuntimeError(f"source stream failed (exit {rc}): {errf.read().decode('utf-8', 'replace').strip()[:500]}")
            if skip and no - 1 <= skip:
                raise RuntimeError(f"--skip-batches {skip}: the file has only {no - 1} batch(es) (of {batch_rows:,} rows); nothing would be left to load")
        yield ("" if pending else "BEGIN;\n") + last_commit(no - 1 if pending else 0)
    finally:
        if proc.poll() is None:
            kill_process_group(proc)
            proc.wait()


def run_insert_only_load(*, uri, schema, table, raw_cols, header_cols, meta, plan, trigger_mode, max_rejects, size_bytes, file_format, worker_id,
                         s3_meta, argv, batch_rows, options, label, log, stage, run_id, layer="bronze", full=False, col_map=None, defaults=None,
                         skip_batches=0, stop_after_batches=0, progress=None):
    """
    Loads one file of an insert-only table (see the module docstring). Returns a CompletedProcess whose stdout carries the counts / reject echo
    of everything THIS call committed (also when it failed half way).
    """
    import tempfile
    progress = progress or Progress()
    token = uuid.uuid4().hex[:8]
    rows_in = {}                                        # {batch: rows read}, for the progress display
    tgt = f"{q(schema)}.{q(table)}"
    state = {"partial": False}
    if stop_after_batches and skip_batches >= stop_after_batches:
        return subprocess.CompletedProcess([], 1, "", f"--skip-batches {skip_batches} with --stop-after-batches {stop_after_batches}: nothing would be left to load")
    if skip_batches:
        log.info(f"{label}: skipping batches 1-{skip_batches}: assumed committed by an earlier run of this file, not loaded and not checked again")
    else:
        done, size = committed_chunks(uri, schema, table, s3_meta=s3_meta)
        logged = query_db_dicts(f"SELECT 1 AS x FROM sweep_ctl.oracle_load_log WHERE uri = {lit(uri)} AND status = 'SUCCESS'")
        if done and not logged:
            log.warning(f"{label}: an earlier run already committed batches 1-{done} of this file ({size:,} rows each); their rows will be rejected as "
                        f"{DUPLICATE_KEY}. Stop and use --skip-batches {done} to resume instead")
        run_psql(f"DELETE FROM {REJECT_TABLE} WHERE uri = {lit(uri)} AND target_schema = {lit(schema)} AND target_table = {lit(table)}")

    # "(empty table)" tells promote that the deltas are the whole table (no baseline is missing)
    empty = not skip_batches and not query_db_dicts(f"SELECT 1 AS x FROM {tgt} LIMIT 1")

    def message(no):
        return f"{CHUNK_TAG} {no} of {batch_rows} rows{' (empty table)' if empty and no == 1 else ''}, load {token}"

    def begin(first_row):
        return chunk_begin_sql(schema, table, raw_cols, meta, trigger_mode, stage, first_row) + copy_from_stdin(raw_cols, stage)

    def apply(no):
        capture = {"run_id": run_id, "layer": layer, "uris": uri, "downstream": True, "full": full}
        meta_row = s3_meta if no == 1 else {**(s3_meta or {}), "size": ""}            # the file size counts once in the history
        return (chunk_apply_sql(schema, table, header_cols, meta, plan, trigger_mode, stage, uri, capture=capture, col_map=col_map, defaults=defaults,
                                max_rejects=max_rejects, message=message(no)) +
                history_insert_sql("oracle", layer, "s3", run_id, uri, schema, table, read=_n("raw"), inserted=_n("inserted"), updated="0", unchanged="0",
                                   rejected=_n("rejected"), dup="0", s3_meta=meta_row, message=message(no), before_sql="0" if empty and no == 1 else "NULL") +
                f"INSERT INTO _tot SELECT {no}, {_n('raw')}, {_n('inserted')}, {_n('rejected')};\n")

    def commit(no):
        return ("COMMIT;\n" + f"DO $$ DECLARE t record; BEGIN SELECT * INTO t FROM _tot WHERE chunk = {no}; RAISE NOTICE "
                f"'@@SWEEP@@ batch {no} committed: % rows read, % inserted, % rejected', t.raw, t.inserted, t.rejected; END $$;\n")

    def last_commit(no):
        return (sequence_sql(schema, table, meta) + load_log_insert(uri, schema, table, size_bytes, file_format, worker_id, s3_meta) + "\n"
                + (commit(no) if no else "COMMIT;\n"))

    def on_notice(text):
        log.info(f"{label}: {text}")
        m = re.match(r"batch (\d+) committed: (\d+) rows read", text)
        if m:
            rows_in[int(m.group(1))] = int(m.group(2))
            progress.batch(int(m.group(1)), rows=sum(rows_in.values()), skipped=skip_batches)
        else:
            progress.step()

    def attempt():
        done = committed_chunks(uri, schema, table, token=token)[0]
        state.update(partial=False)

        def script(errf):
            yield (HEADER + "CREATE TEMP TABLE _tot (chunk bigint, raw bigint, inserted bigint, rejected bigint);\n"
                   # the rejects of the chunks an interrupted attempt of this call committed count towards the limit too
                   f"INSERT INTO _tot SELECT 0, 0, 0, COALESCE(sum(rows_rejected), 0) FROM {HISTORY_TABLE} WHERE uri = {lit(uri)} AND message LIKE '%load {token}';\n")
            yield from feed_chunks(argv, batch_rows, max(skip_batches, done), stop_after_batches, begin, apply, last_commit, commit, errf, state)
        with tempfile.TemporaryFile() as errf:
            return run_psql_script_stream(script(errf), options=options, on_notice=on_notice,
                                          stall_after=stall_seconds(), on_stall=lambda idle: log_stall(log, label, idle))

    # a lost connection / broken stream continues after the last committed chunk
    res, _tries = retry_file_load(attempt, label, lambda r: ((r.stderr or r.stdout or "failed") if r.returncode != 0 else ""), log)
    t = query_db_dicts(f"SELECT COALESCE(sum(rows_read), 0) AS r, COALESCE(sum(rows_inserted), 0) AS i, COALESCE(sum(rows_rejected), 0) AS x, count(*) AS n "
                       f"FROM {HISTORY_TABLE} WHERE uri = {lit(uri)} AND status = 'SUCCESS' AND message LIKE '%load {token}'")[0]
    done = max(committed_chunks(uri, schema, table, token=token)[0], skip_batches)
    if res.returncode != 0:
        if int(t["n"]) or skip_batches:
            res.stderr = (f"{(res.stderr or '').rstrip()}\nBatches 1-{done} of this file are committed in {schema}.{table} (their delta is registered for "
                          f"promote); the file is not marked as loaded. Fix the cause and resume with: python3 sweep.py oracle load-data --layer {layer} "
                          f"--file {uri} --skip-batches {done}  (keep SWEEP_DELTA_BATCH_ROWS={batch_rows})")
        return res
    skipped = skip_batches * batch_rows                 # a batch that was followed by another one is always full
    if state["partial"]:
        log.warning(f"{label}: PARTIAL LOAD - batches after {stop_after_batches} are not loaded (--stop-after-batches). The file is recorded as loaded: load "
                    f"the rest later with --file {uri} --skip-batches {stop_after_batches}")
    clash = int(query_db_dicts(f"SELECT count(*) AS n FROM {REJECT_TABLE} WHERE uri = {lit(uri)} AND target_schema = {lit(schema)} AND target_table = {lit(table)} "
                               f"AND reason = {lit(DUPLICATE_KEY)}")[0]["n"]) if int(t["x"]) else 0
    if clash * 100 >= int(t["r"]):                      # 1 percent and more: new rows only is not what this table gets
        log.warning(f"{label}: {clash:,} of {int(t['r']):,} rows have a key that {schema}.{table} already holds ({DUPLICATE_KEY}). Either this file was loaded before, or the table "
                    f"gets changed rows: then take it out of SWEEP_INSERT_ONLY_TABLES and load the file again")
    echo = run_psql(HEADER + rejects_echo(f"(SELECT row_no, reason, detail, row_data FROM {REJECT_TABLE} WHERE uri = {lit(uri)} AND target_schema = "
                                          f"{lit(schema)} AND target_table = {lit(table)}) r0"))
    res.stdout = (f'@@COUNTS@@{{"raw": {int(t["r"]) + skipped}, "inserted": {t["i"]}, "updated": 0, "unchanged": 0, "rejected": {t["x"]}, '
                  f'"dup": 0, "skipped": {skipped}}}\n{echo}\n')
    res.batch_modes = {"plain insert": int(t["n"]), **({"skipped": skip_batches} if skip_batches else {})}
    return res


# -----------------------------------------------------------------------------
# snapshot: TRUNCATE + every file of a keyless table in one transaction
# -----------------------------------------------------------------------------
def snapshot_script(schema, table, files, meta, trigger_mode, max_rejects, run_id, worker_id, stage, layer="bronze"):
    """files: [{uri, raw_cols, header_cols, plan, resolution, stream_cmd, s3_meta, size_bytes, file_format}] in load order, all with the same columns."""
    tgt = f"{q(schema)}.{q(table)}"
    first = files[0]
    _off, on = _trigger_off_on(schema, table, meta, trigger_mode)
    capture = {"run_id": run_id, "layer": layer, "full": True, "uris": first["uri"], "downstream": True}
    replace = f"CREATE TEMP TABLE _had ON COMMIT DROP AS SELECT EXISTS (SELECT 1 FROM {tgt}) AS had;\nTRUNCATE TABLE {tgt};\n"
    s = [staged_prologue(schema, table, first["raw_cols"], meta, trigger_mode, stage=stage)]
    add = s.append
    for i, f in enumerate(files, 1):
        res = f["resolution"]
        k = lambda kind, i=i: f"(SELECT COALESCE(sum(n), 0) FROM _c WHERE k = '{kind}|{i}')"
        add("DO $$ BEGIN PERFORM set_config('sweep.file_start', clock_timestamp()::text, true); END $$;\n")      # every file has its own time
        add(copy_from_program(f["raw_cols"], f["stream_cmd"], stage))
        add(staged_chunk(schema, table, f["header_cols"], meta, f["plan"], 0, i, capture=capture, apply_pre_sql=replace if i == 1 else "",
                         col_map=res.col_map, defaults=res.defaults, stage=stage))
        add(f"UPDATE _rej SET row_no = row_no - {k('lo')} + 1;\n"                       # the record number inside this file
            f"SELECT '@@FILE@@{i}';\n"
            f"SELECT '@@COUNTS@@' || json_object_agg(split_part(k, '|', 1), n) FROM _c WHERE split_part(k, '|', 2) = '{i}' AND k NOT LIKE 'lo|%';\n"
            + rejects_echo() + "SELECT '@@FILEEND@@';\n")
        add(max_rejects_sql(max_rejects, f"(SELECT * FROM _c WHERE split_part(k, '|', 2) = '{i}')"))
        add(f"DELETE FROM {REJECT_TABLE} WHERE uri = {lit(f['uri'])} AND target_schema = {lit(schema)} AND target_table = {lit(table)};\n"
            f"INSERT INTO {REJECT_TABLE} (track, uri, target_schema, target_table, row_no, reason, detail, row_data, file_status) SELECT 'oracle', "
            f"{lit(f['uri'])}, {lit(schema)}, {lit(table)}, row_no, reason, detail, row_data, 'LOADED' FROM _rej;\nTRUNCATE _rej;\n")
        add(load_log_insert(f["uri"], schema, table, f["size_bytes"], f["file_format"], worker_id, f["s3_meta"]) + "\n")
        add(history_insert_sql("oracle", layer, "s3", run_id, f["uri"], schema, table, read=k("raw"), inserted=k("inserted"), updated="0", unchanged="0",
                               rejected=k("rejected"), dup="0", s3_meta=f["s3_meta"], message="truncate and load", before_sql="0" if i == 1 else "NULL",
                               started="current_setting('sweep.file_start')::timestamptz"))
    total = lambda kind: f"(SELECT COALESCE(sum(n), 0) FROM _c WHERE split_part(k, '|', 1) = '{kind}')"
    add("DO $$ DECLARE r bigint; a bigint; i bigint; BEGIN "
        f"r := {total('raw')}; i := {total('inserted')}; a := i + {total('rejected')}; "
        "IF r <> a THEN RAISE EXCEPTION 'Row count check failed: % rows read but % accounted for', r, a; END IF; "
        "IF i = 0 AND (SELECT had FROM _had) THEN RAISE EXCEPTION 'The snapshot holds no loadable row but the table has data: the table was NOT replaced "
        "(empty it by hand if the source is really empty)'; END IF; END $$;\n")
    add(registry_sql(schema, table, run_id, ", ".join(f["uri"] for f in files), first["header_cols"], layer, total("inserted"), "0", message="truncate and load"))
    add(sequence_sql(schema, table, meta) + on + stage.drop_sql() + "COMMIT;\n")
    return "".join(s)


def run_snapshot_load(script, options, label, log):
    """Runs the script (retried from the start on a transient error). Returns (CompletedProcess, [(counts, summary, reject rows) per file reached])."""
    res, _tries = retry_file_load(lambda: run_psql_script(script, options=options), label,
                                  lambda r: ((r.stderr or r.stdout or "failed") if r.returncode != 0 else ""), log)
    parts = []
    for seg in (res.stdout or "").split("@@FILE@@")[1:]:
        parts.append(parse_output(seg.split("@@FILEEND@@", 1)[0]))
    return res, parts
