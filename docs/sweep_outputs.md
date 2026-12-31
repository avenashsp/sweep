# SWEEP Migration Framework - Operational Monitoring & Output Reference

This page shows sample outputs of the **SWEEP Unified Data Migration Framework** across CLI commands, real-time dashboards, background logs, and multi-tab Excel reports.

---

## 1. CLI Diagnostic & Monitoring Outputs

### 1.1 Pre-Flight Environment & Connectivity Check (`python3 sweep.py check`)

Executes comprehensive diagnostics verifying local prerequisites, database connectivity, cloud storage, and required input files:

```text
Pre-flight environment and connectivity diagnostics:

===========================================================================
SWEEP UNIFIED PRE-FLIGHT ENVIRONMENT & CONNECTIVITY CHECK (v8.68)
===========================================================================
[+] Framework Version ----------- SWEEP v8.68

[+] Python Version -------------- 3.12.4 on linux
[+] Module openpyxl ------------- AVAILABLE
[+] Module pandas --------------- AVAILABLE
[+] Module boto3 ---------------- AVAILABLE
[+] Module dateutil ------------- AVAILABLE
[+] Module sqlparse ------------- AVAILABLE   (informational; not needed)

[+] PSQL CLI check -------------- SUCCESS (/usr/bin/psql)
[+] Host & Port ----------------- SUCCESS (aurora-cluster.xyz.us-east-2.rds.amazonaws.com:8432)
[+] Username -------------------- SUCCESS (qardsuser)
[+] Target Database ------------- SUCCESS (demo_bronze) (SSL: prefer)
[+] Connection ------------------ SUCCESS

[+] Region ---------------------- us-east-2
[+] Oracle S3 Bucket ------------ SUCCESS (s3://your-migration-bucket/oracle-migration/)
[+] VSAM S3 Bucket -------------- SUCCESS (s3://your-migration-bucket/vsam-migration/)
[+] Boto3 SDK Check ------------- SUCCESS
[+] AWS CLI Check --------------- SUCCESS

[+] Settings file --------------- settings/sweep_settings.env
[+] PGDATABASE_1 (bronze) ------- demo_bronze
[+] PGDATABASE_2 (silver) ------- demo_silver
[+] PGDATABASE_3 (gold) --------- demo_gold
[+] PGDATABASE_4 (diamond) ------ demo_diamond

  Workers & tools
[+] ORACLE_WORKERS -------------- 4
[+] VSAM_WORKERS ---------------- 4
...                               (the other variables the settings file sets, by section; "(shell)" when the shell overrides one)

[+] Workstation Dirs ------------ /home/ec2-user/sweep
[+] sweep_meta.sql -------------- AVAILABLE (root folder)
[+] track_oracle/inputs --------- AVAILABLE
    - oracle_master_ddl.sql
[+] track_vsam/inputs ----------- AVAILABLE
    - vsam_master_mapping.xlsx
    - vsam_master_overrides.xlsx
    - copybooks (49)
===========================================================================
```

`check` exits with status **1** when `psql` is missing, no database credentials are configured, or the connection test fails, and `0` otherwise. A failed connection is reported as, for example:

```text
[+] Connection ------------------ FAILED (psql execution failed (code 2): psql: error: connection to server at "10.0.0.5", port 5432 failed: Connection refused)
[+] Connection ------------------ FAILED (no credentials: set PGPASSWORD in settings/sweep_settings.env, or use ~/.pgpass / PGSERVICE)
```

---

### 1.2 Live Process Status (`python3 sweep.py status`)

Inspects active background daemons, start timestamps, process IDs (PIDs), runtimes, and final statuses (`RUNNING`, `FINISHED`, `ERRORED` when the job's exit code was non-zero, `STOPPED` after `sweep.py stop`). A registered PID only counts as running while its command line still identifies the SWEEP supervisor:

```text
================================================================================
DATE     PID        JOB NAME                 RUNTIME        STATUS
--------------------------------------------------------------------------------
Oct-11   2393632    oracle_03_type_gate      4m 28s         FINISHED
Oct-12   2396817    oracle_06_load_data      7h 31m         FINISHED
Oct-26   2198158    oracle_07_load_objects   1d 1h          STOPPED
Oct-28   2247354    vsam_02_inventory        9h 13m         STOPPED
Nov-01   2348514    vsam_07_load_data        3h 4m          STOPPED
Nov-04   2396587    oracle_05_apply_ddl      2m 33s         FINISHED
================================================================================
```

---

### 1.3 Real-Time Ingestion Dashboard (`python3 sweep.py monitor -w`)

`python3 sweep.py monitor --layer silver` prefixes the header with three lines: `LAYER: silver    DATABASE: <db>`, `last promote: bronze>silver <time>  N table(s)  +I inserted  ~U updated  F failed  (run <id>)` (or `none`) and `pending FE files: N (names)` (bronze shows `n/a`: FE files are applied in silver, never in bronze).

Dynamic terminal dashboard providing real-time streaming throughput, volume, file counts, and completed stream metrics across both tracks:

#### Unified Dual-Track View:
```text
=============================================================================================
                                SWEEP LIVE DATALOAD DASHBOARD
=============================================================================================
-- ORACLE TRACK -----------------------------------------------------------------------------
Active Daemon : oracle_06_load_data             Status         : RUNNING (4 workers)
Progress      : 470/704 files (66.8%)           Runtime        : 3h 39m
Volume        : 85.90/127.72 GB                 Committed Rows : 1.6 Billion
Average Speed : ~18.7K rows/sec                 PID            : 61358
-- VSAM TRACK -------------------------------------------------------------------------------
Active Daemon : vsam_07_load_data               Status         : RUNNING (4 workers)
Progress      : 911/2,881 files (31.6%)         Runtime        : 3h 57m
Volume        : 125.25/50.62 GB                 Committed Rows : 8.3 Billion
Average Speed : ~178 rows/sec                   PID            : 279890
-- COMBINED MIGRATION SUMMARY ---------------------------------------------------------------
Total Progress: 1,381/3,585 files (38.5%)       Committed Rows : 9.9 Billion
Total Volume  : 211.15/178.34 GB                Current Time   : 2026-11-08 19:41:50
---------------------------------------------------------------------------------------------
                                 CURRENTLY RUNNING STREAMS
---------------------------------------------------------------------------------------------
PID    FILENAME                                       SIZE           STREAMING
279890 bss01105.stg_transcodedescptrec_v              12.4 MB        24s
279890 bss01112.stg_ftxref_v                          5.1 MB         12s
---------------------------------------------------------------------------------------------
                                   TOP 5 COMPLETED STREAMS
---------------------------------------------------------------------------------------------
TABLENAME                                            ROWS           TIME           SPEED
bss01105.stg_transcodedescptrec_v                    40             1s             34 r/s
bss01105.stg_transactionaccessrec_v                  342            1s             283 r/s
bss01105.stg_tradeprocessingparametersrec_v          8              1s             7 r/s
bss01105.stg_taxstatuscoderec_v                      61             1s             50 r/s
bss01105.stg_statement_msg_rec_v                     25             1s             21 r/s
=============================================================================================
(Press Ctrl+C to exit dashboard - background ingestion will continue running)
```

---

### 1.4 Live Execution Logs (`python3 sweep.py logs -f`)

Real-time streaming log feed from worker threads and loaders:

```text
--- Tailing: mydb_vsam_07_load_data_20261108_154430.log (last 40 lines; following with -f, Ctrl+C to exit) ---
[2026-11-08 16:44:37] [INFO] [vsam_07_load_data] [SUCCESS] bss01115.stg_ftxref_v (FDICSWP_FINTEC...)
[2026-11-08 16:44:55] [INFO] [vsam_07_load_data] [SUCCESS] bss01116.stg_ftxref_v (FDICSWP_FINTEC...)
[2026-11-08 16:45:34] [INFO] [vsam_07_load_data] [SUCCESS] bss01104,bss01112.vsamkorg <- FDICSWP_FDIC_VSAMKORG_FLAT_20260901.csv.gz (1840221 rows, 24.1s)
[2026-11-08 16:45:35] [ERROR] [vsam_07_load_data] [Worker 2] Load failed for FDICSWP_SWP_ACHFILE_FLAT_20260901.csv.gz: bcs.stg_achfile_v already contains rows and has no primary key. Refusing to TRUNCATE it without --force-truncate ...
[2026-11-08 16:45:35] [INFO] [vsam_07_load_data] [FAILED] bcs.stg_achfile_v <- FDICSWP_SWP_ACHFILE_FLAT_20260901.csv.gz (0 rows, 0.1s)
```

---

## 2. Structured Excel Reports

### 2.0 VSAM Step 03: type decisions of the datatype standard
The Step 03 log and report show every decision that departs from the plain copybook type, with its reason (sample excerpts):

```text
[DYNAMIC-TYPES] FDIC|TYPEFILE: 5 column type decision(s) from the data (typ_code->varchar(12), typ_big->bigint)
[REVIEW] FDIC|TYPEFILE: POSSIBLE_BYTEA typ_hex - PIC X(2): every value is exactly 4 hex digits (add a type_overrides row `bytea` to apply it)
[OVERRIDE_APPLIED] FDIC|TYPEFILE: 1 type(s) fixed by the type_overrides sheet (typ_id->varchar(4))
[AUTO-DISCOVERED KEY] AGILETIC|ACHFILE: status_code, b_korg is APPLIED as the primary key by Step 04 - unique over all 4 rows read; review it BEFORE Step 04 and override it with a korg_overrides row
```

(Step 04 only plans the key; Step 06 `load-obj` creates it. Keys are discovered only with `--agile-mode infer`.)

| Sheet | Row (example) |
| :--- | :--- |
| `TypeDecisions` | `FDIC \| TYPEFILE`, `typ_code`, `char(2)`, `ALL_VALUES_EXACTLY_N` |
| `TypeDecisions` | `FDIC \| TYPEFILE`, `typ_code`, `varchar(12)`, `WIDENED:6->12 (longest value 10)` |
| `TypeDecisions` | `FDIC \| TYPEFILE`, `typ_big`, `bigint`, `BIGINT: a COMP field of 5-9 digits holds 3,000,000,000 (> 2147483647)` |
| `TypeDecisions` | `FDIC \| TYPEFILE`, `typ_hex`, `varchar(8)`, `WIDENED:2->8` |
| `TypeReview` | `FDIC \| TYPEFILE`, `typ_hex`, `POSSIBLE_BYTEA`, `PIC X(2): every value is exactly 4 hex digits (add a type_overrides row bytea to apply it)` |
| `OverridesApplied` | `FDIC \| TYPEFILE`, `typ_id`, `varchar(4)`, `OVERRIDE_APPLIED` |
| `AutoDiscoveredKeys` | `AGILETIC \| ACHFILE`, `status_code, b_korg`, `AUTO_DISCOVERED(2)`, `all 4 rows read`, applied by Step 04 `YES`, override with `a korg_overrides row (company, filename, pkey)` |

`TypeDecisions` rows of a column the `type_overrides` sheet fixed are listed in `OverridesApplied` instead (the sheet wins). Details of the rules: [commands_vsam.md](commands_vsam.md#datatype-standard-copybook---postgresql).

### 2.1 VSAM Step 03: Type Gate Report
* **Path:** `track_vsam/reports/<db>_vsam_03_type_gate_report_<timestamp>.xlsx` - sheets `TypeGateSummary`, `GateSummary`, `PKVerification`, `SchemaColumnDetect`, `TypeIssues`, `TypeDecisions`, `TypeReview`, `OverridesApplied`, `AutoDiscoveredKeys`.
* **`TypeGateSummary` layout (13 columns):** `S3 file name`, `source key`, `schema`, `copybook`, `table`, `has PK?`, `PK Columns`, `is PK valid`, `has schema_col?`, `schema_col`, `Full S3 URI`, `agile mode` (`cpy` / `infer` for AGILETIC, `n/a` otherwise), `key source` (`COPYBOOK`, `KORG_OVERRIDE`, `AUTO_DISCOVERED`, `NONE`).

| Column | Description | Example |
| :--- | :--- | :--- |
| `S3 file name` | Latest discovered file basename for the source | `FDICSWP_FDIC_VSAMKORG_FLAT_20260901.csv.gz` |
| `source key` | `<company> \| <source file>` | `FDIC \| VSAMKORG` |
| `schema` | Target schema(s) the source maps to | `bss01104, bss01112` |
| `copybook` | Mapped copybook name | `VSAMKORG` *(or `NO_COPYBOOK`)* |
| `table` | Target destination table | `vsamkorg` |
| `has PK?` | Whether a valid primary key was established | `YES` / `NO` |
| `PK Columns` | Primary key column list | `korg, account_id` |
| `is PK valid` | Uniqueness check outcome | `YES` / `NO` |
| `has schema_col?` | Whether a schema (korg) column was detected | `YES` / `NO` |
| `schema_col` | The detected schema column | `b_korg` *(or `NO_KORG`)* |
| `Full S3 URI` | Full path of the profiled file | `s3://migration-bucket/vsam/FDICSWP_...` |

The `GateSummary` sheet adds per-source detail: `company`, `source_file`, `version_date`, `is_latest_version`, `rows_checked`, `status` (`PASS` / `BLOCKED` / `EMPTY_NO_DATA` ...), `pk_type`, `schema_col_is_pk`, `schema_map`, `type_issues_count`, `issues`.

---

### 2.1b VSAM Step 02: Inventory Report and Column Mapping
* **Path:** `track_vsam/reports/<db>_vsam_02_inventory_report_<timestamp>.xlsx` - sheets `Summary`, `FileInventory`, `LatestFileHeaders`, **`ColumnMapping`**; the same mapping is written to `track_vsam/outputs/vsam_02_column_map.csv`.
* **`FileInventory`** adds: `key source` (`OVERRIDE`, `COPYBOOK`, `COPYBOOK_UNMAPPED`, `NONE`), `mapped columns`, `review columns`, `unmapped columns`.
* **`ColumnMapping`** (one row per S3 header, plus one row per copybook column that is not in the file):

| Column | Description |
| :--- | :--- |
| `source_company`, `source_filename`, `latest_filename`, `copybook_name` | which source / file / copybook the row belongs to |
| `header_position`, `header` | position and normalised name in the S3 file (`0` / blank for `COPYBOOK_ONLY` rows) |
| `table_column` | the column name used in the PostgreSQL table (`--tbl-col headers` = the header, `copybook` = the mapped copybook name) |
| `copybook_field`, `copybook_col`, `pic`, `usage` | the matched copybook field as written / normalised, with its PICTURE and USAGE |
| `copybook_type`, `pg_type` | datatype of the copybook column and the type used for the table (`text` for unmapped headers) |
| `is_key` | `YES` when the column is part of the planned key |
| `score`, `confidence`, `status`, `method` | similarity 0-1; `EXACT`/`HIGH`/`MEDIUM`/`STICKY`/`OVERRIDE`/`UNMAPPED`; `ACCEPTED`/`REVIEW`/`UNMAPPED`/`COPYBOOK_ONLY`; how it was matched (`OVERRIDE`, `STICKY`, `EXACT_NAME`, `ALGORITHM`, `NONE`) |
| `tbl_col_mode` | `headers` or `copybook` |

Rows with status `REVIEW` or `UNMAPPED` are the ones to check; correct them in the `column_overrides` sheet of `vsam_master_overrides.xlsx` and re-run Step 02.

---

### 2.2 VSAM Step 07: Ingestion Load Report
* **Path:** `track_vsam/reports/<db>_vsam_07_load_data_report_<timestamp>.xlsx` (plus `track_vsam/outputs/<db>_vsam_07_load_log_<run_id>.csv`)
* **Sheets:** `LoadSummary` (one row per file), `SchemaBreakdown` (rows per file and schema), `Reject_Summary`, `Rejected_Rows` and `RunOverview` (run id, task / success / failed counts, rows loaded and skipped, workers).

#### Sheet 1: `LoadSummary`

| Column | Description |
| :--- | :--- |
| `s3 filename`, `tablename` | file name and target table |
| `copybook` | copybook name, or `NO_COPYBOOK` |
| `korg column` | column that decides the schema, or `NO_KORG` |
| `total recs` | records in the file |
| `loaded recs`, `inserted`, `updated`, `unchanged` | what happened to the accepted records |
| `skipped recs`, `rejected by reason`, `duplicates dropped` | records that were not loaded, and why |
| `records loaded in mapped schema` / `unmapped schema` | records per destination schema, e.g. `bss01104 = 20, bss01112 = 34` |
| `records loaded in bcs schema` | records that went to the fallback schema `bcs` |
| `load %` | share of records loaded into mapped schemas |
| `has PK?`, `PK columns` | the primary key of the table |
| `skipped/failed reason` | error message or reason, up to 1,000 characters |
| `duration`, `status`, `full s3 uri` | seconds; `SUCCESS`, `SKIPPED` or `FAILED`; the complete S3 path |

#### Sheet 2: `SchemaBreakdown` (Pivot Matrix)
Cross-tabulates rows against schemas:
- **Rows:** `s3 filename` and `tablename`.
- **Columns:** Dynamic destination schemas (`bcs`, `bss01104`, `bss01105`, `bss01112`, etc.) + `Total` column.
- **Intersections:** Total records committed to that specific schema for that file.
- **Summary:** Bottom `TOTAL` row consolidating all schema commits.

---

### 2.3 VSAM Step 08 & Oracle Step 08: Validation Reports

Both reports have the ledger check (`ledger_rows`, `ledger_status` = `LEDGER_MATCH` / `LEDGER_MISMATCH`, `ledger_note` in `Row_Count_Audit` / `RowCounts`; VSAM also a `Ledger` sheet) and an `FE_Changes` sheet with the differences an applied FE file explains (`FE_ADDED` / `FE_CHANGED` / `FE_DROPPED`; they count as PASS).

The row count check of Oracle Step 08 (`Row_Count_Audit`) takes `expected_rows` from the load history: rows before + inserted rows. A row that a later file updates is therefore counted once. `s3_loaded_rows` is the sum of the rows of all files and may be higher. Only a table the history has no baseline for (`LEDGER_BASELINE_UNKNOWN`) is still compared with that sum.

* **Oracle:** `track_oracle/reports/<db>_oracle_08_validate_report_<timestamp>.xlsx` (12 sheets: `Executive_Summary`, `Schema_Comparison`, `Table_Comparison`, `Column_Comparison`, `Constraints_Comparison`, `Index_Comparison`, `Sequence_Comparison`, `Views_and_Triggers`, `Row_Count_Audit`, `Partitions`, `FE_Changes`, `Discrepancies`). The step exits `0` only for a full-parity verdict.
* **VSAM:** `track_vsam/reports/<db>_vsam_08_validate_report_<timestamp>.xlsx` (7 sheets: `FileReconciliation`, `RowCounts`, `ColumnAudit`, `TypeAudit`, `PKAudit`, `Ledger`, `FE_Changes`). The step exits `1` when files are not loaded, columns are missing or types mismatch.

Includes side-by-side reconciliation of:
- `Executive_Summary`: High-level counts, pass/fail status, and audit KPIs.
- `Schema_Comparison`: Schema object parity.
- `Table_Comparison`: Table presence, partition hierarchies.
- `Column_Comparison`: Column datatypes, lengths, precision, nullability (`oracle_nullable` is `N` when the CREATE TABLE or a `NOT_NULL` constraint row says so).
- `Constraints_Comparison`: `status` is `MATCH`, `MISSING_IN_PG`, `EXTRA_IN_PG`, `UNVALIDATED` (a foreign key that is still `NOT VALID`) or `NOT_VALIDATED_BY_POLICY` (a CHECK constraint added `NOT VALID` on purpose - informational); `NOT_NULL` / `DEFAULT` / `RAW_ALTER` rows are not constraints and are not listed.
- `Partitions`: child partitions with exact counts and indexes.
- `Row_Count_Audit`: Exact `COUNT(*)` vs `sweep_ctl.oracle_load_log` vs Oracle catalog metadata.

---

## 3. PostgreSQL Audit Tables (`sweep_ctl.oracle_load_log` / `vsam_load_log`)

File loads are recorded in `sweep_ctl.oracle_load_log` (one row per Oracle file) and `sweep_ctl.vsam_load_log` (one row per VSAM file and destination schema; the same columns, PK `uri, target_schema`), both created by `sweep_meta.sql` / `sweep.py migrate`:

```sql
CREATE TABLE sweep_ctl.oracle_load_log (          -- vsam_load_log: same columns, PRIMARY KEY (uri, target_schema)
    uri             text PRIMARY KEY,        -- the real file URI (VSAM: one row per destination schema)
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
    status          text DEFAULT 'SUCCESS',  -- 'SUCCESS' or 'FAILED'
    message         text,                    -- error text for FAILED rows; VSAM SUCCESS rows: source=<co|file>;snapshot=<version>
    loaded_at       timestamp DEFAULT localtimestamp,
    s3_last_modified text,                   -- S3 object metadata as loaded (UTC ISO 8601, ETag without quotes, bytes);
    s3_etag          text,                   -- a file is 'already loaded' only while all three still match S3
    s3_size          bigint
);
```

* **Oracle track:** the `SUCCESS` row is inserted in the *same transaction* as the data, so a row exists if and only if the data was committed.
* **VSAM track:** the `SUCCESS` rows (one per destination schema) are written in the *same transaction* as the data as well. `FAILED` rows carry the error in `message`.
* `sweep_ctl.load_rejects` holds the rejected rows of both tracks: `track` (`oracle` / `vsam`), `uri`, `target_schema`, `target_table`, `row_no`, `reason`, `detail`, `row_data` (jsonb), `file_status` (`LOADED`, or `FILE_FAILED` for the sample kept from a rolled-back file), `rejected_at`.
* Run-level history lives in `sweep_ctl.load_audit` (with a `track` column). In databases of old versions the former single `load_log` is kept as `load_log_legacy`.

## 4. Reject reporting and end-of-step summary

The load reports `track_oracle/reports/<db>_oracle_06_load_data_report_<timestamp>.xlsx` (Oracle Step 06) and `track_vsam/reports/<db>_vsam_07_load_data_report_<timestamp>.xlsx` (VSAM Step 07) have the sheets `Reject_Summary` (file, table, reason, detail, row count) and `Rejected_Rows` (record number, reason, detail, row as JSON, up to 10,000 rows; all rows are kept in `sweep_ctl.load_rejects`). Oracle's `File_Execution_Details` carries `load_level`, `load_path` (`fast bulk` / `staged` / `staged, chunked`), `rows_read`, `rows_inserted`, `rows_updated`, `rows_unchanged`, `rows_rejected`, `duplicates_dropped`; the VSAM `LoadSummary` carries `inserted`, `updated`, `unchanged`, `skipped recs`, `rejected by reason`, `duplicates dropped`.

Every step ends its log with one compact summary block (a single log record, aligned, dotted leaders), for example:

```
[2026-11-19 21:40:12] [INFO] [oracle_06_load_data] SUMMARY - oracle_06_load_data.py
  ==============================================================
  Files
  candidate files planned ...................................... 120
  skipped (already loaded, unchanged) ..........................  20
  executed this run ............................................ 100
    - loaded ...................................................  99
    - failed ...................................................   1
  Rows
  loaded (inserted + updated) ........................... 18,204,331
  ...
  ==============================================================
```


---

## 5. Control tables and layer outputs

| Object | Purpose |
|---|---|
| `sweep_ctl.load_history` | append-only row per load attempt (Oracle Step 06, VSAM Step 07, promote; ledger status `LEDGER_BASELINE_UNKNOWN` is informational: a fast-bulk load into a table that already had rows): run id, track, layer, source (`s3` / `promote`), uri, table, status, rows read / inserted / updated / unchanged / rejected / duplicates, `rows_before` (ledger baseline), S3 metadata, message, `started_at` and `finished_at` (a copied layer also holds the rows of its source layer from before the copy) |
| `sweep_ctl.fe_ddl_log` / `fe_ddl_statements` / `fe_ddl_changes` / `fe_ddl_rules` | FE files (SHA-256, status), every statement with its last result, the catalog changes each file made, the loader rules |
| `sweep_ctl.model_run_log` | one row per model run: status (`SUCCESS` / `FAILED` / `SKIPPED`), mode, exit code, log file, input sequences, result line, `ddl_capture` (the DDL the model ran, replayed by promote) |
| `sweep_ctl.model_ddl_history` | DDL commands captured in a model session (event trigger `sweep_capture_ddl`), keyed by `<run_id>:<model>` |
| `data_models/logs/<db>_<model>_<ts>.log`, `data_models/work/<model>/<run_id>/` | output and generated files of a model run (git-ignored) |
| `track_oracle/reports/<db>_validate_<layer>_<ts>.xlsx` | `validate`: sheets `Summary`, `Reconcile`, `Partitions`, `Schema`, `Ledger`, `Objects`, `FE_Changes` |
| `sweep_ctl.oracle_load_log` / `sweep_ctl.vsam_load_log` | one row per Oracle file / per VSAM file and destination schema (S3 LastModified, ETag, size as loaded) |
| `sweep_ctl.load_rejects`, `sweep_ctl.load_audit` | shared by both tracks, `track` column (`oracle` / `vsam`) |
| `sweep_ctl.delta_registry` | applied deltas: sequence number per table, source URI(s), rows inserted / updated, `full_copy`, captured columns, `purged_at` |
| `sweep_delta."<schema>__<table>"` | unlogged delta rows: the table's columns + `_seq`, `_op` (`I` / `U`), `_row_no` |
| `sweep_ctl.promote_log` | one row per promoted table and delta: run id, source / target layer, mode, inserted / updated / unchanged / rejected, status, timestamps |
| `sweep_ctl.object_log` | one row per object (key, index, view, ...) a run looked at, with the outcome |
| `sweep_ctl.layer_identity` | which layer this database is |
| `sweep_ctl.schema_version` | applied migrations (version, name, applied_at, applied_by) |
| `manifest/<layer>_tables.csv`, `manifest/*.draft.csv`, `manifest/models_scan.json` | manifests and the human-review drafts of `layers scan-models` |
| `<outputs>/ddl_fragments/<layer>/fragments/<schema>/<table>.<kind>.sql` + `manifest.json` | per-table generated DDL; the per-schema scripts are assembled from them |
| `outputs/.../<file>.csv.bak`, `*.lock` | the one backup kept before every merge and the lock files (git-ignored) |
| `track_oracle/reports/<db>_promote_<from>_to_<to>_<ts>.xlsx`, `track_oracle/reports/<db>_layers_reconcile_<from>_to_<to>_<ts>.xlsx` | per-run Excel reports of `promote` and `layers reconcile` |


## 6. What the summaries count

* Oracle Step 05 `tables deployed in postgres` counts base tables of the layer manifest only (never `public`). Oracle Step 07 shows `objects applied (created)`, `statements re-applied (idempotent)`, `objects skipped (changed / dropped by FE files)` and lists every failed object under the block. Oracle Step 08 `columns audited` counts only Oracle-owned tables.
* VSAM Step 01: `fields extracted (excluding FILLER)`; Step 02: `files in S3 (all dated copies)` and `sources discovered (latest copy of each)`; Step 08: `STEP 08` header, `tables audited (load pairs + bcs fallback copies)`, `PK issues` without keyless-on-purpose tables (`KEYLESS_OK` in the `PKAudit` sheet).
