#!/usr/bin/env python3
"""
sweep_migrate.py - versioned, idempotent, transactional migrations of the sweep_ctl control schema.

`python3 sweep.py migrate [--layer X | --all-layers] [--dry-run]` applies every migration that sweep_ctl.schema_version
does not list yet. Each migration runs in ONE transaction together with its schema_version row, so a failure leaves
the database exactly as it was. Re-running is a no-op.

Migration 12 (v8.66): how long the copy of a layer took (sweep_ctl.layer_identity).
Migration 11 (v8.53): sweep_ctl.fe_ddl_statements, every statement of the FE files.
Migration 10 (v8.40): the layer app is called diamond; the stored layer names are changed.
Migration 9 (v8.36): where an extra layer was copied from (sweep_ctl.layer_identity).
Migration 8 (v8.35): sweep_ctl.layer_identity, the layer this database belongs to.
Migration 7 (v8.12): the FE tables are renamed fwd_ddl_* -> fe_ddl_* (rows kept).
Migration 2 (v6.0.0): sweep_ctl.fe_ddl_log / fe_ddl_changes / fe_ddl_rules (FE SQL), load_history, model_run_log.

Migration 1 (v6.0.0)
  * sweep_ctl.oracle_load_log (PK uri) and sweep_ctl.vsam_load_log (PK uri, target_schema) with the s3_* columns
  * rows of the old sweep_ctl.load_log are copied (uri LIKE '%#%' = VSAM, split at the LAST '#'; others = Oracle) and
    the old table is renamed load_log_legacy (never dropped)
  * `track` column on load_rejects and load_audit
  * sweep_ctl.delta_registry, promote_log, schema_version and the sweep_delta schema

CREATE TABLE IF NOT EXISTS does not add columns to an existing table, so every column that older versions of a table
may lack is also added with ALTER TABLE ... ADD COLUMN IF NOT EXISTS. sweep_meta.sql (root folder) creates the
same objects for a fresh install; a test keeps both in step.
"""
from engine.core.sweep_common import get_logger, lit, query_db_dicts, run_psql, run_psql_script

logger = get_logger("sweep_migrate", to_file=False)

# -----------------------------------------------------------------------------
# Objects of the 6.0.0 control schema (every statement is idempotent)
# -----------------------------------------------------------------------------
_LOG_COLUMNS = """
    target_schema   text NOT NULL,
    target_table    text NOT NULL,
    size_bytes      bigint DEFAULT 0,
    loaded_rows     bigint DEFAULT 0,
    seconds         numeric DEFAULT 0,
    rows_per_sec    numeric GENERATED ALWAYS AS (
        CASE WHEN seconds > 0 THEN ROUND(loaded_rows / seconds, 2) ELSE 0 END
    ) STORED,
    file_format     text DEFAULT 'gzip',
    worker_id       int DEFAULT 1,
    status          text DEFAULT 'SUCCESS',
    message         text,
    loaded_at       timestamp DEFAULT localtimestamp,
    s3_last_modified text,
    s3_etag          text,
    s3_size          bigint"""

CTL_OBJECTS_SQL = f"""
CREATE SCHEMA IF NOT EXISTS sweep_ctl;
CREATE SCHEMA IF NOT EXISTS sweep_delta;

CREATE TABLE IF NOT EXISTS sweep_ctl.oracle_load_log (
    uri             text PRIMARY KEY,{_LOG_COLUMNS}
);
CREATE INDEX IF NOT EXISTS idx_sweep_oracle_load_log_target ON sweep_ctl.oracle_load_log (target_schema, target_table);
CREATE INDEX IF NOT EXISTS idx_sweep_oracle_load_log_status ON sweep_ctl.oracle_load_log (status);

CREATE TABLE IF NOT EXISTS sweep_ctl.vsam_load_log (
    uri             text NOT NULL,{_LOG_COLUMNS},
    PRIMARY KEY (uri, target_schema)
);
CREATE INDEX IF NOT EXISTS idx_sweep_vsam_load_log_target ON sweep_ctl.vsam_load_log (target_schema, target_table);
CREATE INDEX IF NOT EXISTS idx_sweep_vsam_load_log_status ON sweep_ctl.vsam_load_log (status);
ALTER TABLE sweep_ctl.oracle_load_log ADD COLUMN IF NOT EXISTS s3_last_modified text;
ALTER TABLE sweep_ctl.oracle_load_log ADD COLUMN IF NOT EXISTS s3_etag          text;
ALTER TABLE sweep_ctl.oracle_load_log ADD COLUMN IF NOT EXISTS s3_size          bigint;
ALTER TABLE sweep_ctl.vsam_load_log   ADD COLUMN IF NOT EXISTS s3_last_modified text;
ALTER TABLE sweep_ctl.vsam_load_log   ADD COLUMN IF NOT EXISTS s3_etag          text;
ALTER TABLE sweep_ctl.vsam_load_log   ADD COLUMN IF NOT EXISTS s3_size          bigint;

-- Rows rejected during Step 06 loads (bad rows are reported, not fatal); shared by both tracks
CREATE TABLE IF NOT EXISTS sweep_ctl.load_rejects (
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
ALTER TABLE sweep_ctl.load_rejects ADD COLUMN IF NOT EXISTS track text;
CREATE INDEX IF NOT EXISTS idx_sweep_load_rejects_uri ON sweep_ctl.load_rejects (uri);

-- Run-level execution history and audit log; shared by both tracks
CREATE TABLE IF NOT EXISTS sweep_ctl.load_audit (
    id              bigserial PRIMARY KEY,
    track           text,
    run_id          text NOT NULL,
    step_name       text NOT NULL,
    status          text NOT NULL,
    total_files     int DEFAULT 0,
    total_rows      bigint DEFAULT 0,
    total_bytes     bigint DEFAULT 0,
    duration_sec    numeric DEFAULT 0,
    message         text,
    started_at      timestamp DEFAULT localtimestamp,
    completed_at    timestamp DEFAULT localtimestamp
);
ALTER TABLE sweep_ctl.load_audit ADD COLUMN IF NOT EXISTS track text;

-- Applied deltas of this database (one row per table and strictly increasing sequence number). The row exists in the
-- layer that captured the delta (bronze: while loading from S3) and in every layer that received it by `promote`.
CREATE TABLE IF NOT EXISTS sweep_ctl.delta_registry (
    delta_id        bigserial PRIMARY KEY,
    run_id          text NOT NULL,
    seq             bigint NOT NULL,
    target_schema   text NOT NULL,
    target_table    text NOT NULL,
    origin_layer    text,
    source_uris     text,
    rows_inserted   bigint DEFAULT 0,
    rows_updated    bigint DEFAULT 0,
    rows_total      bigint DEFAULT 0,
    full_copy       boolean DEFAULT false,
    delta_table     text,
    columns         text,
    purged_at       timestamp,
    status          text NOT NULL DEFAULT 'SUCCESS',
    message         text,
    created_at      timestamp DEFAULT localtimestamp,
    applied_at      timestamp DEFAULT localtimestamp,
    UNIQUE (target_schema, target_table, seq)
);

CREATE TABLE IF NOT EXISTS sweep_ctl.promote_log (
    id              bigserial PRIMARY KEY,
    run_id          text NOT NULL,
    source_layer    text NOT NULL,
    target_layer    text NOT NULL,
    target_schema   text NOT NULL,
    target_table    text NOT NULL,
    track           text,
    seq             bigint,
    mode            text,
    inserted        bigint DEFAULT 0,
    updated         bigint DEFAULT 0,
    unchanged       bigint DEFAULT 0,
    rejected        bigint DEFAULT 0,
    status          text NOT NULL,
    message         text,
    started_at      timestamp DEFAULT localtimestamp,
    finished_at     timestamp
);
CREATE INDEX IF NOT EXISTS idx_sweep_promote_log_table ON sweep_ctl.promote_log (target_schema, target_table);

CREATE TABLE IF NOT EXISTS sweep_ctl.schema_version (
    version     int PRIMARY KEY,
    name        text NOT NULL,
    applied_at  timestamp NOT NULL DEFAULT localtimestamp,
    applied_by  text NOT NULL DEFAULT CURRENT_USER
);
"""

# Migration 2 (FE SQL, load history, model runs)
CTL_OBJECTS_V2_SQL = """
-- Forward-engineering (FE) SQL files applied to this database (`sweep.py fe-ddl`)
CREATE TABLE IF NOT EXISTS sweep_ctl.fe_ddl_log (
    file_name     text PRIMARY KEY,
    order_no      bigint NOT NULL,
    checksum      text NOT NULL,
    status        text NOT NULL,                 -- APPLIED / FAILED
    applied_by    text NOT NULL DEFAULT CURRENT_USER,
    applied_at    timestamp NOT NULL DEFAULT localtimestamp,
    duration_sec  numeric,
    message       text
);
-- Structured before / after catalog diff of every applied file
CREATE TABLE IF NOT EXISTS sweep_ctl.fe_ddl_changes (
    id            bigserial PRIMARY KEY,
    file_name     text NOT NULL,
    kind          text NOT NULL,                 -- table / column / constraint / index / view / trigger / sequence / rule
    action        text NOT NULL,                 -- added / dropped / changed
    schema_name   text,
    object_name   text,
    detail        jsonb,
    recorded_at   timestamp NOT NULL DEFAULT localtimestamp
);
CREATE INDEX IF NOT EXISTS idx_sweep_fe_ddl_changes_file ON sweep_ctl.fe_ddl_changes (file_name);
-- Loader rules registered from the pragmas of FE files
CREATE TABLE IF NOT EXISTS sweep_ctl.fe_ddl_rules (
    id            bigserial PRIMARY KEY,
    file_name     text NOT NULL,
    rule          text NOT NULL,                 -- ignore-column / rename-column / default-column / skip-table
    schema_name   text NOT NULL,                 -- '*' = every schema
    table_name    text NOT NULL,
    column_name   text,
    new_name      text,
    expression    text,
    created_at    timestamp NOT NULL DEFAULT localtimestamp
);
CREATE INDEX IF NOT EXISTS idx_sweep_fe_ddl_rules_table ON sweep_ctl.fe_ddl_rules (table_name);
-- Append-only load history: one row per load attempt (the load log keeps ONE row per file and is overwritten on a reload)
CREATE TABLE IF NOT EXISTS sweep_ctl.load_history (
    id               bigserial PRIMARY KEY,
    run_id           text,
    track            text NOT NULL,              -- oracle / vsam
    layer            text,
    source           text NOT NULL DEFAULT 's3', -- s3 / promote
    uri              text,
    target_schema    text NOT NULL,
    target_table     text NOT NULL,
    status           text NOT NULL,              -- SUCCESS / FAILED
    rows_read        bigint DEFAULT 0,
    rows_inserted    bigint DEFAULT 0,
    rows_updated     bigint DEFAULT 0,
    rows_unchanged   bigint DEFAULT 0,
    rows_rejected    bigint DEFAULT 0,
    rows_duplicates  bigint DEFAULT 0,
    rows_before      bigint,                     -- rows in the table before the first recorded load (ledger baseline)
    s3_last_modified text,
    s3_etag          text,
    s3_size          bigint,
    message          text,
    started_at       timestamp,
    finished_at      timestamp NOT NULL DEFAULT localtimestamp
);
CREATE INDEX IF NOT EXISTS idx_sweep_load_history_table ON sweep_ctl.load_history (target_schema, target_table);
-- One row per data-model run (used in silver)
CREATE TABLE IF NOT EXISTS sweep_ctl.model_run_log (
    id            bigserial PRIMARY KEY,
    run_id        text NOT NULL,
    model         text NOT NULL,
    status        text NOT NULL,                 -- SUCCESS / FAILED / SKIPPED
    mode          text,                          -- full / delta
    started_at    timestamp,
    ended_at      timestamp DEFAULT localtimestamp,
    exit_code     int,
    log_file      text,
    input_seqs    jsonb,                         -- delta sequences processed per input table
    result        jsonb,                         -- the SWEEP_MODEL_RESULT line
    message       text
);
CREATE INDEX IF NOT EXISTS idx_sweep_model_run_log_model ON sweep_ctl.model_run_log (model, id);
"""

# Migration 3 (v6.3.0): canonical audit trigger function, DDL capture of data models (model_ddl_history)
from engine.core.sweep_audit import FUNCTION_SQL as _AUDIT_FUNCTION_SQL
CTL_OBJECTS_V3_SQL = _AUDIT_FUNCTION_SQL + """
-- DDL a data model ran in silver (captured by the event trigger below, replayed by promote into gold / diamond)
CREATE TABLE IF NOT EXISTS sweep_ctl.model_ddl_history (
    id            bigserial PRIMARY KEY,
    capture_tag   text NOT NULL,                 -- '<run_id>:<model>'
    command_tag   text,
    object_type   text,
    schema_name   text,
    object_identity text,
    captured_by   text NOT NULL DEFAULT SESSION_USER,
    captured_at   timestamp NOT NULL DEFAULT localtimestamp
);
CREATE INDEX IF NOT EXISTS idx_sweep_model_ddl_history_tag ON sweep_ctl.model_ddl_history (capture_tag);
ALTER TABLE sweep_ctl.model_run_log ADD COLUMN IF NOT EXISTS ddl_capture text;
CREATE OR REPLACE FUNCTION sweep_ctl.fn_capture_ddl() RETURNS event_trigger AS $fn$
DECLARE r record; tag text := nullif(current_setting('sweep.capture', true), '');
BEGIN
    IF tag IS NULL THEN RETURN; END IF;
    FOR r IN SELECT * FROM pg_event_trigger_ddl_commands() LOOP
        CONTINUE WHEN r.schema_name IN ('sweep_ctl', 'sweep_delta', 'pg_temp') OR r.in_extension;
        INSERT INTO sweep_ctl.model_ddl_history (capture_tag, command_tag, object_type, schema_name, object_identity)
        VALUES (tag, r.command_tag, r.object_type, r.schema_name, r.object_identity);
    END LOOP;
END
$fn$ LANGUAGE plpgsql;
DO $ev$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_event_trigger WHERE evtname = 'sweep_capture_ddl') THEN
        BEGIN
            CREATE EVENT TRIGGER sweep_capture_ddl ON ddl_command_end EXECUTE FUNCTION sweep_ctl.fn_capture_ddl();
        EXCEPTION WHEN insufficient_privilege THEN
            RAISE NOTICE 'sweep: event trigger not created (needs rds_superuser); data-model DDL capture is unavailable';
        END;
    END IF;
END
$ev$;
"""

# Migration 4 (v7.0.0): the log of `layers schema-obj`
CTL_OBJECTS_V4_SQL = """
CREATE TABLE IF NOT EXISTS sweep_ctl.object_log (
    id            bigserial PRIMARY KEY,
    layer         text NOT NULL,
    object_type   text NOT NULL,                 -- view / materialized_view / sequence / function / procedure / trigger / type
    schema_name   text NOT NULL,
    name          text NOT NULL,
    status        text NOT NULL,                 -- APPLIED / FAILED
    message       text,
    ddl_sha       text,                          -- first 16 hex characters of the SHA-256 of the DDL file that was run
    applied_at    timestamp NOT NULL DEFAULT localtimestamp
);
CREATE INDEX IF NOT EXISTS idx_sweep_object_log_object ON sweep_ctl.object_log (layer, schema_name, name, id);
"""


# Migration 5 (v7.1.0): the schema of the big staging tables (UNLOGGED, on the cluster volume - see sweep_loadpipe.StageNames) and the DDL event
# functions that must never record the create / drop of a staging table (thousands of events would fill the immutable ddl_history).
# The ddl_history functions exist only where sweep_meta.sql was installed: they are replaced only there.
_FN_RECORD_DDL_HISTORY = """CREATE OR REPLACE FUNCTION sweep_ctl.fn_record_ddl_history()
RETURNS event_trigger
LANGUAGE plpgsql
SECURITY DEFINER
AS $$
DECLARE
    r RECORD;
    found_cmd BOOLEAN := false;
BEGIN
    FOR r IN SELECT * FROM pg_event_trigger_ddl_commands()
    LOOP
        found_cmd := true;
        CONTINUE WHEN r.schema_name = 'sweep_stage';
        INSERT INTO sweep_ctl.ddl_history (username, sessionuser, client_ip, action_time, command_tag, object_type, object_identity, query_text)
        VALUES (CURRENT_USER, SESSION_USER, inet_client_addr(), clock_timestamp(), r.command_tag, r.object_type, r.object_identity, current_query());
    END LOOP;

    IF NOT found_cmd THEN
        INSERT INTO sweep_ctl.ddl_history (username, sessionuser, client_ip, action_time, command_tag, object_type, object_identity, query_text)
        VALUES (CURRENT_USER, SESSION_USER, inet_client_addr(), clock_timestamp(), TG_TAG, 'UNKNOWN', NULL, current_query());
    END IF;
END;
$$;"""
_FN_RECORD_DDL_DROP_HISTORY = """CREATE OR REPLACE FUNCTION sweep_ctl.fn_record_ddl_drop_history()
RETURNS event_trigger
LANGUAGE plpgsql
SECURITY DEFINER
AS $$
DECLARE
    r RECORD;
BEGIN
    FOR r IN SELECT * FROM pg_event_trigger_dropped_objects()
    LOOP
        CONTINUE WHEN r.schema_name = 'sweep_stage';
        IF r.original THEN
            INSERT INTO sweep_ctl.ddl_history (username, sessionuser, client_ip, action_time, command_tag, object_type, object_identity, query_text)
            VALUES (CURRENT_USER, SESSION_USER, inet_client_addr(), clock_timestamp(), TG_TAG, r.object_type, r.object_identity, current_query());
        END IF;
    END LOOP;
END;
$$;"""
CTL_OBJECTS_V5_SQL = """
CREATE SCHEMA IF NOT EXISTS sweep_stage;
CREATE OR REPLACE FUNCTION sweep_ctl.fn_capture_ddl() RETURNS event_trigger AS $fn$
DECLARE r record; tag text := nullif(current_setting('sweep.capture', true), '');
BEGIN
    IF tag IS NULL THEN RETURN; END IF;
    FOR r IN SELECT * FROM pg_event_trigger_ddl_commands() LOOP
        CONTINUE WHEN r.schema_name IN ('sweep_ctl', 'sweep_delta', 'sweep_stage', 'pg_temp') OR r.in_extension;
        INSERT INTO sweep_ctl.model_ddl_history (capture_tag, command_tag, object_type, schema_name, object_identity)
        VALUES (tag, r.command_tag, r.object_type, r.schema_name, r.object_identity);
    END LOOP;
END
$fn$ LANGUAGE plpgsql;
DO $m5$
BEGIN
    IF to_regprocedure('sweep_ctl.fn_record_ddl_history()') IS NOT NULL THEN
        BEGIN
            EXECUTE $f1$""" + _FN_RECORD_DDL_HISTORY + """$f1$;
            EXECUTE $f2$""" + _FN_RECORD_DDL_DROP_HISTORY + """$f2$;
        EXCEPTION WHEN insufficient_privilege THEN
            RAISE NOTICE 'sweep: the ddl_history event functions are not owned by this role and still record sweep_stage';
        END;
    END IF;
END
$m5$;
"""

# Migration 6 (v7.5.0): the object_log records EVERY object (constraints, keys, indexes, views, triggers, sequences, functions ...) of both tracks, and the
# timestamp columns of the three meta schemas are `timestamp without time zone` (a plain cast: the session's local wall-clock time, no UTC conversion).
CTL_OBJECTS_V6_SQL = """
ALTER TABLE sweep_ctl.object_log ADD COLUMN IF NOT EXISTS track         text;               -- oracle / vsam / layer
ALTER TABLE sweep_ctl.object_log ADD COLUMN IF NOT EXISTS table_schema  text;               -- the table of a table-level object
ALTER TABLE sweep_ctl.object_log ADD COLUMN IF NOT EXISTS table_name    text;
ALTER TABLE sweep_ctl.object_log ADD COLUMN IF NOT EXISTS run_id        text;
ALTER TABLE sweep_ctl.object_log ADD COLUMN IF NOT EXISTS stage         text;               -- pk / alter / index / fk / validate / triggers / schema
ALTER TABLE sweep_ctl.object_log ADD COLUMN IF NOT EXISTS duration_sec  numeric;
DO $m6$
DECLARE r record;
BEGIN
    FOR r IN SELECT c.table_schema AS s, c.table_name AS t, c.column_name AS col
               FROM information_schema.columns c
               JOIN information_schema.tables tb ON tb.table_schema = c.table_schema AND tb.table_name = c.table_name AND tb.table_type = 'BASE TABLE'
              WHERE c.table_schema IN ('sweep_ctl', 'sweep_delta', 'sweep_stage') AND c.data_type = 'timestamp with time zone' LOOP
        EXECUTE format('ALTER TABLE %I.%I ALTER COLUMN %I TYPE timestamp without time zone USING %I::timestamp', r.s, r.t, r.col, r.col);
    END LOOP;
END
$m6$;
"""

# Copies the rows of the old single load_log into the two new tables and renames it. Runs only while the old table
# exists and has not been renamed yet, so a second run (or a fresh install) does nothing.
LEGACY_COPY_SQL = """
DO $mig$
BEGIN
    IF to_regclass('sweep_ctl.load_log') IS NOT NULL AND to_regclass('sweep_ctl.load_log_legacy') IS NULL THEN
        ALTER TABLE sweep_ctl.load_log ADD COLUMN IF NOT EXISTS s3_last_modified text;
        ALTER TABLE sweep_ctl.load_log ADD COLUMN IF NOT EXISTS s3_etag          text;
        ALTER TABLE sweep_ctl.load_log ADD COLUMN IF NOT EXISTS s3_size          bigint;

        INSERT INTO sweep_ctl.oracle_load_log
               (uri, target_schema, target_table, size_bytes, loaded_rows, seconds, file_format, worker_id, status,
                message, loaded_at, s3_last_modified, s3_etag, s3_size)
        SELECT uri, target_schema, target_table, size_bytes, loaded_rows, seconds, file_format, worker_id, status,
               message, loaded_at, s3_last_modified, s3_etag, s3_size
          FROM sweep_ctl.load_log WHERE uri NOT LIKE '%#%'
        ON CONFLICT (uri) DO NOTHING;

        INSERT INTO sweep_ctl.vsam_load_log
               (uri, target_schema, target_table, size_bytes, loaded_rows, seconds, file_format, worker_id, status,
                message, loaded_at, s3_last_modified, s3_etag, s3_size)
        SELECT regexp_replace(uri, '#[^#]*$', ''), target_schema, target_table, size_bytes, loaded_rows, seconds,
               file_format, worker_id, status, message, loaded_at, s3_last_modified, s3_etag, s3_size
          FROM sweep_ctl.load_log WHERE uri LIKE '%#%'
        ON CONFLICT (uri, target_schema) DO NOTHING;

        ALTER TABLE sweep_ctl.load_log RENAME TO load_log_legacy;
    END IF;
END
$mig$;
"""

# Migration 7 (v8.12): the FE tables were called fwd_ddl_* before the rename to fe_ddl_*. A database migrated earlier keeps its rows: the tables and
# their indexes are renamed in place. Where both names exist (an old sweep_meta.sql install followed by `migrate`) the empty one is dropped; two
# populated tables stop the migration with a clear message (nothing is lost, nothing is renamed).
CTL_OBJECTS_V7_SQL = """
DO $mig$
DECLARE
    t text;
    old_rows bigint;
    new_rows bigint;
BEGIN
    FOREACH t IN ARRAY ARRAY['log', 'changes', 'rules'] LOOP
        IF to_regclass('sweep_ctl.fwd_ddl_' || t) IS NULL THEN
            CONTINUE;
        END IF;
        IF to_regclass('sweep_ctl.fe_ddl_' || t) IS NOT NULL THEN
            EXECUTE format('SELECT count(*) FROM sweep_ctl.fwd_ddl_%s', t) INTO old_rows;
            EXECUTE format('SELECT count(*) FROM sweep_ctl.fe_ddl_%s', t) INTO new_rows;
            IF new_rows = 0 THEN
                EXECUTE format('DROP TABLE sweep_ctl.fe_ddl_%s', t);
            ELSIF old_rows = 0 THEN
                EXECUTE format('DROP TABLE sweep_ctl.fwd_ddl_%s', t);
                CONTINUE;
            ELSE
                RAISE EXCEPTION 'sweep_ctl.fwd_ddl_% and sweep_ctl.fe_ddl_% both hold rows: merge them by hand, then run migrate again', t, t;
            END IF;
        END IF;
        EXECUTE format('ALTER TABLE sweep_ctl.fwd_ddl_%s RENAME TO fe_ddl_%s', t, t);
    END LOOP;
    IF to_regclass('sweep_ctl.idx_sweep_fwd_ddl_changes_file') IS NOT NULL THEN
        ALTER INDEX sweep_ctl.idx_sweep_fwd_ddl_changes_file RENAME TO idx_sweep_fe_ddl_changes_file;
    END IF;
    IF to_regclass('sweep_ctl.idx_sweep_fwd_ddl_rules_table') IS NOT NULL THEN
        ALTER INDEX sweep_ctl.idx_sweep_fwd_ddl_rules_table RENAME TO idx_sweep_fe_ddl_rules_table;
    END IF;
END
$mig$;
"""

# Migration 8 (v8.35): which layer this database is. One row, written by `migrate` for the layer it was called with; the layer guard compares it.
CTL_OBJECTS_V8_SQL = """
CREATE TABLE IF NOT EXISTS sweep_ctl.layer_identity (
    only_row    boolean PRIMARY KEY DEFAULT true CHECK (only_row),
    layer       text NOT NULL,
    set_at      timestamp NOT NULL DEFAULT localtimestamp
);
"""

# Migration 9 (v8.36): where an extra layer was copied from. Written by `layers copy` as its last step.
CTL_OBJECTS_V9_SQL = """
ALTER TABLE sweep_ctl.layer_identity ADD COLUMN IF NOT EXISTS copied_from    text;
ALTER TABLE sweep_ctl.layer_identity ADD COLUMN IF NOT EXISTS copied_at      timestamp;
ALTER TABLE sweep_ctl.layer_identity ADD COLUMN IF NOT EXISTS copied_tables  bigint;
ALTER TABLE sweep_ctl.layer_identity ADD COLUMN IF NOT EXISTS copied_rows    bigint;
"""

# Migration 10 (v8.40): the layer app is called diamond. Only stored names change; a fresh install has none, so sweep_meta.sql needs nothing.
CTL_OBJECTS_V10_SQL = """
UPDATE sweep_ctl.delta_registry SET origin_layer = 'diamond' WHERE origin_layer = 'app';
UPDATE sweep_ctl.promote_log    SET source_layer = 'diamond' WHERE source_layer = 'app';
UPDATE sweep_ctl.promote_log    SET target_layer = 'diamond' WHERE target_layer = 'app';
UPDATE sweep_ctl.load_history   SET layer        = 'diamond' WHERE layer        = 'app';
UPDATE sweep_ctl.object_log     SET layer        = 'diamond' WHERE layer        = 'app';
UPDATE sweep_ctl.layer_identity SET layer        = 'diamond' WHERE layer        = 'app';
UPDATE sweep_ctl.layer_identity SET copied_from  = 'diamond' WHERE copied_from  = 'app';
"""

# Migration 11 (v8.53): FE files run statement by statement
CTL_OBJECTS_V11_SQL = """
-- Every statement of an FE file and its last result; recognised by its text (stmt_hash), nth = 2 for the second statement of the file with the same text
CREATE TABLE IF NOT EXISTS sweep_ctl.fe_ddl_statements (
    file_name    text NOT NULL,
    stmt_hash    text NOT NULL,
    nth          int NOT NULL DEFAULT 1,
    line_no      int,
    status       text NOT NULL,                 -- PASSED / SKIPPED (exists already) / FAILED
    sqlstate     text,
    message      text,
    attempts     int NOT NULL DEFAULT 1,
    duration_ms  bigint,
    statement    text,
    applied_by   text NOT NULL DEFAULT CURRENT_USER,
    applied_at   timestamp NOT NULL DEFAULT localtimestamp,
    PRIMARY KEY (file_name, stmt_hash, nth)
);
-- The structure before the file that runs now (empty between runs): a run that was killed still gets its changes recorded by the next one
CREATE UNLOGGED TABLE IF NOT EXISTS sweep_ctl.fe_ddl_before (
    kind     text,
    schema   text,
    object   text,
    tbl      text,
    detail   jsonb
);
"""

# Migration 12 (v8.66): how long the copy of a layer took (empty when it was interrupted and went on later)
CTL_OBJECTS_V12_SQL = """
ALTER TABLE sweep_ctl.layer_identity ADD COLUMN IF NOT EXISTS copied_seconds bigint;
"""

# (version, name, sql) - append new migrations here; never edit one that has been released.
MIGRATIONS = [
    (1, "log_tables_delta_registry_promote_log", CTL_OBJECTS_SQL + LEGACY_COPY_SQL),
    (2, "fwd_ddl_load_history_model_runs", CTL_OBJECTS_V2_SQL),
    (3, "audit_trigger_function_ddl_capture", CTL_OBJECTS_V3_SQL),
    (4, "object_log", CTL_OBJECTS_V4_SQL),
    (5, "sweep_stage_schema", CTL_OBJECTS_V5_SQL),
    (6, "object_log_all_objects_timestamp", CTL_OBJECTS_V6_SQL),
    (7, "fe_ddl_tables_renamed", CTL_OBJECTS_V7_SQL),
    (8, "layer_identity", CTL_OBJECTS_V8_SQL),
    (9, "layer_identity_copy", CTL_OBJECTS_V9_SQL),
    (10, "layer_app_is_diamond", CTL_OBJECTS_V10_SQL),
    (11, "fe_ddl_statements", CTL_OBJECTS_V11_SQL),
    (12, "layer_copy_seconds", CTL_OBJECTS_V12_SQL),
]
CTL_ALL_SQL = CTL_OBJECTS_SQL + CTL_OBJECTS_V2_SQL + CTL_OBJECTS_V3_SQL + CTL_OBJECTS_V4_SQL + CTL_OBJECTS_V5_SQL + CTL_OBJECTS_V6_SQL + CTL_OBJECTS_V7_SQL + CTL_OBJECTS_V8_SQL + CTL_OBJECTS_V9_SQL + CTL_OBJECTS_V11_SQL + CTL_OBJECTS_V12_SQL      # the state a fresh install (sweep_meta.sql) creates
LATEST_VERSION = MIGRATIONS[-1][0]

_VERSION_TABLE_SQL = """
CREATE SCHEMA IF NOT EXISTS sweep_ctl;
CREATE TABLE IF NOT EXISTS sweep_ctl.schema_version (
    version     int PRIMARY KEY,
    name        text NOT NULL,
    applied_at  timestamp NOT NULL DEFAULT localtimestamp,
    applied_by  text NOT NULL DEFAULT CURRENT_USER
);
"""


def applied_versions():
    """Set of applied migration versions (empty when sweep_ctl.schema_version does not exist yet)."""
    try:
        return {int(r["version"]) for r in query_db_dicts("SELECT version FROM sweep_ctl.schema_version")}
    except RuntimeError:
        return set()


def pending_migrations():
    done = applied_versions()
    return [m for m in MIGRATIONS if m[0] not in done]


def apply_migration(version, name, sql):
    """Runs one migration and its schema_version row in a single transaction."""
    script = ("\\set ON_ERROR_STOP on\nBEGIN;\n" + sql +
              f"\nINSERT INTO sweep_ctl.schema_version (version, name) VALUES ({int(version)}, {lit(name)});\nCOMMIT;\n")
    res = run_psql_script(script, timeout=600)
    if res.returncode != 0:
        raise RuntimeError(f"migration {version} ({name}) failed and was rolled back: {(res.stderr or res.stdout).strip()}")


def migrate_current_database(dry_run=False, layer=None):
    """Applies the pending migrations to the database the process is connected to and records which layer it is (once). Returns the versions applied."""
    done = _apply_pending(dry_run)
    if layer and not dry_run:
        run_psql(f"INSERT INTO sweep_ctl.layer_identity (layer) VALUES ({lit(layer)}) ON CONFLICT DO NOTHING")
    return done


def audit_not_null_rule(dry_run=False, tries=3, pause=5):
    """
    Brings the tables that exist to the NOT NULL rule of the audit columns (createdby and createddate NOT NULL, the other four nullable; sweep_audit.not_null_sql). Returns
    (columns changed, [tables that are left]). Taking NOT NULL off changes only the catalog; setting it fills empty values and reads the table once, which happens only for tables
    of 8.64 - 8.66. Every table is its own transaction with a short wait for its lock: a table the application uses is tried again, and the next `migrate` takes what is left.
    """
    import time
    from engine.core.sweep_audit import AUDIT_NAMES, NOT_NULL_DIFF, not_null_sql
    from engine.core.sweep_common import EXCLUDED_SCHEMAS_SQL
    find = ("SELECT n.nspname AS s, c.relname AS t, count(*) AS cols FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace "
            f"JOIN pg_attribute att ON att.attrelid = c.oid WHERE c.relkind IN ('r', 'p') AND NOT c.relispartition AND n.nspname NOT IN {EXCLUDED_SCHEMAS_SQL} AND n.nspname !~ '^pg_' "
            f"AND {NOT_NULL_DIFF} AND (SELECT count(*) FROM pg_attribute x WHERE x.attrelid = c.oid AND NOT x.attisdropped AND x.attname IN ({', '.join(lit(a) for a in AUDIT_NAMES)})) = "
            f"{len(AUDIT_NAMES)} GROUP BY 1, 2 ORDER BY 1, 2")
    count = lambda rows: sum(int(r["cols"]) for r in rows)      # noqa: E731
    left = first = query_db_dicts(find)
    if dry_run or not left:
        return count(first), []
    errors = []
    for n in range(tries):
        if n:
            time.sleep(pause)
        res = run_psql_script("\\set ON_ERROR_STOP off\nSET lock_timeout = '3s';\nSET statement_timeout = 0;\n" + "".join(not_null_sql(r["s"], r["t"]) for r in left), timeout=0)
        errors = [x for x in (res.stderr or "").splitlines() if "ERROR:" in x and "lock timeout" not in x]
        left = query_db_dicts(find)
        if not left:
            break
    for x in errors[:5]:                                       # not a busy table: say what it is
        logger.warning(f"audit columns: {x.split('ERROR:', 1)[1].strip()}")
    return count(first) - count(left), [f"{r['s']}.{r['t']}" for r in left]


def _apply_pending(dry_run):
    if not dry_run:
        run_psql(_VERSION_TABLE_SQL)  # the version table exists before anything is recorded in it
    todo = pending_migrations()
    if not todo:
        logger.info(f"sweep_ctl is up to date (schema version {LATEST_VERSION})")
        return []
    for version, name, sql in todo:
        if dry_run:
            logger.info(f"[dry-run] would apply migration {version}: {name}")
            continue
        apply_migration(version, name, sql)
        logger.info(f"applied migration {version}: {name}")
    return [m[0] for m in todo]



def require_migrated(log=None):
    """Ends the process with a clear message when the connected database has not been migrated to the current version."""
    if LATEST_VERSION in applied_versions():
        return
    (log or logger).error(f"sweep_ctl of database {query_db_dicts('SELECT current_database() AS d')[0]['d']} is not at schema version "
                          f"{LATEST_VERSION}: run `python3 sweep.py migrate --layer <layer>` first (it also copies the old load_log).")
    raise SystemExit(2)
