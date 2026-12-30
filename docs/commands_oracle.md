# SWEEP CLI Command Reference - Oracle Migration Track

Complete command reference for the **Oracle Migration Track** of the SWEEP Unified Data Migration Framework. For a guided run read the [end-to-end guide](end_to_end_guide.md); every flag is listed in [flag_arguments.md](flag_arguments.md).

**Good to know**

* **Layers.** The steps work on **bronze** and need no `--layer`: the later layers are filled by `promote`. `--layer silver|gold|diamond` is still possible for Steps 04, 05, 07 and 08, for example to build the tables of a later layer; Step 06 reads S3 and accepts only bronze. Step 04 writes its files to a folder per layer and touches no database. See [layers_and_promote.md](layers_and_promote.md).
* **Selection.** Every step accepts `--tables`, `--schemas` / `--owners`, `--exclude-tables` and `--dry-run`; Steps 02, 03 and 06 also `--file` / `--filename`. A run with a selection changes only its own entries in the output files. See [targeting_and_outputs.md](targeting_and_outputs.md).
* **FE files.** Bronze never has FE files, so Step 06 loads the raw files; an unknown column fails the file. Steps 05 and 07 report `FE_CHANGED` for objects an applied FE file dropped or changed. Step 08 counts differences that an FE file explains (`FE_ADDED` / `FE_CHANGED` / `FE_DROPPED`) as PASS. See [fe_ddl.md](fe_ddl.md).
* **Views and sequences** of the dump are created at the end of Step 07 (8.55), unless `--tables` is given; alone with `--stage views`. A view that cannot be created is a warning in Step 07 and a discrepancy in Step 08. Functions, procedures, types and materialized views are not translated: the summary says how many there are.

---

## 1. Universal Operations & Diagnostics

### Pre-Flight Diagnostics (`check`)
Validates python dependencies, RDS Aurora PostgreSQL connectivity, AWS CLI/Boto3 credentials, S3 bucket access, and required input files:

```bash
# Standard pre-flight diagnostic check
python3 sweep.py check

# Check against a custom Oracle S3 bucket URI
python3 sweep.py check --s3 s3://your-migration-bucket/oracle-migration-qa/
```

`check` also lists **every setting of the settings file** in the same format as its other lines - `[+] NAME ---- value  (default | settings file | shell)` - grouped by section (workers, timeouts / retries / stall watch, Oracle Step 06, layers / promote / models, VSAM, security), followed by any other variable of that file. The database name of every layer is listed (`PGDATABASE_4 (diamond)`); the connection, AWS region and buckets are shown in their own lines above. A variable whose name contains PASSWORD, SECRET, TOKEN or CREDENTIAL is shown as `****`. **Precedence: command-line flag > shell (`export` / `VAR=x python3 ...`) > settings file > built-in default** (for the PostgreSQL connection and database names the file wins over the shell). A wrong value (`SWEEP_CHUNK_ROWS=lots`, `SWEEP_TRIGGER_MODE=bogus`) stops the run with a message that names the variable. The list lives in `ENV_REGISTRY` (`engine/core/sweep_common.py`); `tests/test_env_registry.py` keeps it, the code and `settings/sweep_settings.env.sample` in step.

The Oracle dump is found the same way by Steps 01 and 04 and by `check`: `--file` if given, else `oracle_master_ddl.sql` in `track_oracle/inputs/`, else the first `*.sql` / `*.ddl` / `*.txt` file there (sorted by name).

### Live Process Status (`status`)
Inspects active background daemons, start timestamps, PIDs, elapsed execution times, and exit statuses:

```bash
python3 sweep.py status
```

### Real-Time Ingestion Dashboard (`monitor`)
Renders a live terminal dashboard showing active workers, streaming file progress, committed rows, throughput (rows/sec), and in-flight streams:

```bash
# Dual-track live dashboard (single snapshot render)
python3 sweep.py monitor

# Continuous live refresh (every 3 seconds; press Ctrl+C to exit)
python3 sweep.py monitor -w

# Monitor Oracle track only with custom refresh interval (e.g. 5 seconds)
python3 sweep.py monitor --track oracle --interval 5
```

### Execution Log Viewer (`logs`)
Follows live logs or inspects recent execution output:

```bash
# Tail and follow the latest active background log across all tracks
python3 sweep.py logs -f

# Follow logs filtered strictly to the Oracle migration track
python3 sweep.py logs --track oracle -f

# View the last 100 lines of the latest Oracle log
python3 sweep.py logs --track oracle -n 100

# View a specific log file in the oracle logs directory
python3 sweep.py logs --file track_oracle/logs/mydb_oracle_06_load_data_20261108_154430.log
```

### Stop Jobs (`stop`)
Safely terminates running background jobs *and every child process they started* (psql, aws, gzip), after verifying each PID still belongs to a SWEEP supervisor:

```bash
# Stop all running background migration processes
python3 sweep.py stop

# Stop a specific job by name
python3 sweep.py stop --name oracle_06_load_data

# Stop the background jobs AND end their database sessions (add --name JOB for one job).
# Loads started in a terminal or on another server are left alone.
python3 sweep.py stop --kill-db

# Emergency: end EVERY SWEEP session on the database server. Lists them and asks for a typed confirmation.
python3 sweep.py stop --all-sessions
```

### Automated Full Pipeline (`run-all`)
Executes the Oracle pipeline end-to-end (Steps 01 through 08) in sequence:

```bash
# Run Oracle pipeline end-to-end in background daemon with 4 workers
python3 sweep.py oracle run-all --layer bronze --workers 4 --bg

# Run in the foreground; stops at the first step that exits non-zero
python3 sweep.py oracle run-all --layer bronze --workers 4
```

> Every step exits **non-zero on failure** (missing inputs, failed DDL, failed file loads, failed parity audit), so a pipeline never continues past a failed step.

---

## 2. Oracle Migration Step-by-Step Command Reference

### Step 01: Extract Metadata from Oracle DDL Dump (`extract`)
Parses Oracle SQL DDL dumps to extract table structures, columns, datatypes, primary keys, and indexes:

```bash
# Standard extraction across all schemas
python3 sweep.py oracle extract

# Run extraction in background daemon
python3 sweep.py oracle extract --bg

# Filter extraction to specific Oracle schema owners
python3 sweep.py oracle extract --owners BSS01001,BSS01002

# Specify a custom Oracle DDL dump file path
python3 sweep.py oracle extract --file track_oracle/inputs/oracle_master_ddl.sql

# Standalone module equivalent (run from the repository root):
python3 -m track_oracle.oracle_01_extract_mtd --owners BSS01001 --bg
```

* **Inputs**: `track_oracle/inputs/*.sql` (or `--file`)
* **Outputs**: `track_oracle/outputs/oracle_metadata/oracle_01_metadata_{tables,constraints,indexes,partitions,table_stats,sequences,objects}.csv`
* **NOT NULL**: every NOT NULL column gets ONE `NOT_NULL` row (`NN_<table>_<column>`) in `oracle_01_metadata_constraints.csv` - whether the dump declares it inline in `CREATE TABLE` (`"BALANCE" NUMBER(15,2) DEFAULT 0 NOT NULL ENABLE`) or later with `ALTER TABLE ... MODIFY ("STATUS" DEFAULT 'A' NOT NULL ENABLE)`. A column that both declare is written once. Primary-key and identity columns get none (the key / the identity already enforces it). The `nullable` flag of `oracle_01_metadata_tables.csv` still shows the `CREATE TABLE` definition only.
* **Report**: `track_oracle/reports/<db>_oracle_01_extract_mtd_report_<timestamp>.xlsx`
* **Log**: `track_oracle/logs/<db>_oracle_01_extract_mtd_<timestamp>.log`

---

### Step 02: S3 Inventory (`inventory`)
Scans `ORACLE_S3_BUCKET`, maps S3 CSV files to Oracle tables, matches column headers, and lists the files by size. This is not the load order: Step 06 loads parent tables first, level by level, and the files of a table in filename order. The sheet **`Load_Order_By_Level`** of the report shows that order: per table its level (0 = no parent table), parent and child tables, number of files, size and a note on circular references.

```bash
# Standard inventory discovery
python3 sweep.py oracle inventory

# Run inventory in background daemon
python3 sweep.py oracle inventory --bg

# Scan a custom S3 URI prefix
python3 sweep.py oracle inventory --s3 "s3://your-migration-bucket/oracle-migration-qa/"

# Restrict scan to specific schema owners or tables
python3 sweep.py oracle inventory --owners BSS01001 --tables BROKERACCOUNTDETAIL

# Standalone module equivalent (run from the repository root):
python3 -m track_oracle.oracle_02_inventory --owners BSS01001
```

* **Inputs**: `ORACLE_S3_BUCKET`, Step 01 metadata extracts
* **Outputs**: `track_oracle/outputs/oracle_02_s3_file_map.csv` (file-to-table map, sorted by size; a legacy copy `s3_file_map.csv` is also written)
* **Report**: `track_oracle/reports/<db>_oracle_02_inventory_report_<timestamp>.xlsx`
* **Log**: `track_oracle/logs/<db>_oracle_02_inventory_<timestamp>.log`

---

### Step 03: Pre-Flight Data Quality Gate (`gate`)
Samples S3 CSV data rows and compares actual values against expected PostgreSQL data types to catch anomalies prior to loading:

```bash
# Standard type gate (sample 1,000 rows per file)
python3 sweep.py oracle gate

# Sample 2,000 rows per file in background
python3 sweep.py oracle gate --rows 2000 --bg

# Test a subset of specific tables
python3 sweep.py oracle gate --tables BROKERACCOUNTDETAIL,SECURITYMASTER

# Limit testing to the first 10 tables
python3 sweep.py oracle gate --max-tables 10

# Standalone module equivalent (run from the repository root):
python3 -m track_oracle.oracle_03_type_gate --rows 1000
```

* **Inputs**: S3 CSV files, Step 01 extracts, `oracle_02_s3_file_map.csv`
* **Outputs**: `track_oracle/outputs/oracle_03_gate_results.csv`, `oracle_03_gate_pass_tables.txt` (tables with no BLOCK findings; unprefixed legacy copies are also written)
* **Report**: `track_oracle/reports/<db>_oracle_03_type_gate_report_<timestamp>.xlsx`
* **Log**: `track_oracle/logs/<db>_oracle_03_type_gate_<timestamp>.log`

---

### Step 04: Generate Target DDL (`gen-ddl` / `ddl`)
Generates PostgreSQL DDL split into pre-load bare tables (with the six canonical audit columns and the `trg_sweep_audit` trigger, see [audit_columns.md](audit_columns.md)) and post-load objects (keys, checks, indexes, foreign keys, triggers):

```bash
# Generate DDL for all discovered tables
python3 sweep.py oracle gen-ddl --layer bronze

# Run DDL generation in background
python3 sweep.py oracle gen-ddl --layer bronze --bg

# Generate DDL for specific schema owners or tables
python3 sweep.py oracle gen-ddl --layer bronze --owners BSS01001 --tables BROKERACCOUNTDETAIL

# Standalone module equivalent (run from the repository root):
python3 -m track_oracle.oracle_04_generate_ddl --layer bronze --owners BSS01001
```

* **Inputs**: Step 01 metadata extracts (and the dump file for view/trigger translation)
* **Outputs** (one set per schema, in a folder per layer; without `--layer` directly in `pre_load/` and `post_load/`):
  - `track_oracle/outputs/pre_load/<layer>/<schema>_tables.sql` (bare tables + partitions)
  - `track_oracle/outputs/post_load/<layer>/<schema>_unique_and_pk.sql`, `_alter_statements.sql`, `_indexes.sql`, `_fk_not_valid.sql`, `_fk_validate.sql`, `_triggers.sql` (table-level objects, applied by Step 07)
  - `track_oracle/outputs/objects/<schema>/<name>.<type>.sql`: views, materialized views, sequences, functions, procedures and types, created by `layers schema-obj`
  - every `NOT_NULL` row of Step 01 (inline and `MODIFY`) becomes `ALTER TABLE ... ALTER COLUMN ... SET NOT NULL` in `_alter_statements.sql`; the bare tables of `pre_load` carry no NOT NULL, so the loader can reject bad rows instead of failing on them. CHECK constraints are added `NOT VALID` on purpose (validation is skipped per policy).
* **Report**: `track_oracle/reports/<db>_oracle_04_generate_ddl_report_<timestamp>.xlsx`
* **Log**: `track_oracle/logs/<db>_oracle_04_generate_ddl_<timestamp>.log`

---

### Step 05: Apply DDL & Provision Target Tables (`apply-ddl`)
Executes the pre-load DDL in PostgreSQL: creates the target schemas, the control tables (`sweep_ctl`) and the bare tables of the layer's manifest. `tables deployed in postgres` in the summary counts the base tables (partitions included) of the Oracle rows of the manifest; the `public` schema is never counted.

```bash
# Apply DDL for all schemas
python3 sweep.py oracle apply-ddl --layer bronze

# Apply DDL in background daemon
python3 sweep.py oracle apply-ddl --layer bronze --bg

# Apply DDL for specific schemas only
python3 sweep.py oracle apply-ddl --layer bronze --schemas BSS01001,BSS01002

# Skip re-applying sweep_meta.sql
python3 sweep.py oracle apply-ddl --layer bronze --skip-meta

# Standalone module equivalent (run from the repository root):
python3 -m track_oracle.oracle_05_apply_ddl --layer bronze --schemas BSS01001
```

* **Inputs**: `sweep_meta.sql` (repository root), `track_oracle/outputs/pre_load/<layer>/*_tables.sql`
* **Target DB**: Provisions the `sweep_ctl` control tables (`oracle_load_log`, `vsam_load_log`, ...), target schemas, and bare tables
* **Exit code**: non-zero if any DDL script failed (the remaining scripts are still attempted and listed in the report)
* **Report**: `track_oracle/reports/<db>_oracle_05_apply_ddl_report_<timestamp>.xlsx`
* **Log**: `track_oracle/logs/<db>_oracle_05_apply_ddl_<timestamp>.log`

---

### Step 06: Multi-Worker Streaming Bulk Load (`load-data` / `load`)
Streams CSV files directly from S3 into PostgreSQL using zero-disk Unix pipes via `sweep_stream.sh`:

```bash
# Day 1: first load into tables that have no keys yet
python3 sweep.py oracle load-data --layer bronze --fast-bulk --workers 4 --bg

# Day 2: later deliveries (tables with a key are upserted; never with --fast-bulk)
python3 sweep.py oracle load-data --layer bronze --workers 4 --bg

# Load ONLY tables that passed the pre-flight type gate
python3 sweep.py oracle load-data --layer bronze --gate-pass --workers 4 --bg

# Smoke test: Ingest only the first 2 small files
python3 sweep.py oracle load-data --layer bronze --limit-files 2

# Dry-run: read each file header and check table and columns, load nothing
python3 sweep.py oracle load-data --layer bronze --dry-run

# Load a specific table
python3 sweep.py oracle load-data --layer bronze --tables BROKERACCOUNTDETAIL --workers 2

# Exclude specific heavy tables from a run
python3 sweep.py oracle load-data --layer bronze --exclude-tables AUDITLOG,TRANSACTIONDETAIL

# Ingest a specific S3 file URI directly
python3 sweep.py oracle load-data --layer bronze --file "s3://your-migration-bucket/oracle-migration-qa/BSS01001.BROKERACCOUNTDETAIL_001.csv.gz"

# Re-load files even though S3 shows no change since the last load (upserts on the key, replaces the table when Oracle has none)
python3 sweep.py oracle load-data --layer bronze --reload --tables BROKERACCOUNTDETAIL

# Ingest only small reference files (<= 100 MB)
python3 sweep.py oracle load-data --layer bronze --max-size-mb 100 --workers 4 --bg

# Ingest only large chunk files (>= 1000 MB)
python3 sweep.py oracle load-data --layer bronze --min-size-mb 1000 --workers 2 --bg

# Standalone module equivalent (run from the repository root):
python3 -m track_oracle.oracle_06_load_data --layer bronze --workers 4 --bg
```

* **Inputs**: S3 CSV files, `track_oracle/outputs/oracle_02_s3_file_map.csv`, the foreign keys of `track_oracle/outputs/oracle_metadata/oracle_01_metadata_constraints.csv`, `sweep_stream.sh`
* **Outputs**: Data committed to Aurora PostgreSQL; audit logged in `sweep_ctl.oracle_load_log`; rejected rows in `sweep_ctl.load_rejects`
* **Load order**: parent tables first. The dependency graph comes from the foreign keys extracted in Step 01 (the target tables have none yet on Day-1) plus any live foreign keys in PostgreSQL. Tables are loaded **level by level** (level 0 = tables that reference nobody); all files of a level finish before the next level starts, with parallel workers inside a level. Self-references and cycles share one level. Foreign keys stay enabled and the `FK_MISSING` check stays; the ordering removes the false orphans. With `--fast-bulk` small tables come first instead.
* **One worker per table**: the files of a table load one after the other in **filename order** (`part2` before `part10`); free workers take other tables. Only the insert-only tables (`SWEEP_INSERT_ONLY_TABLES`, default `brokeraccountdetail`) load several files side by side on Day 1.
* **Day 1 and Day 2**:

  | Table | Day 1 (`--fast-bulk`, no keys yet) | Day 2 (no `--fast-bulk`, keys applied) |
  |---|---|---|
  | with a primary / unique key | direct `COPY`; a file with audit columns is staged (one transaction, no chunks). One bad row fails the file | staged upsert; bad rows go to `sweep_ctl.load_rejects`; files >= 256 MB in committed batches |
  | in `SWEEP_INSERT_ONLY_TABLES` (default `brokeraccountdetail`) | direct `COPY`, several files at once | batches of 5,000,000 rows: stage, plain insert, commit. A row whose key is taken is rejected as `DUPLICATE_KEY` |
  | no key in Oracle | direct `COPY` | `TRUNCATE` + all files of the table in one transaction; a failure keeps the old rows |

  Do **not** use `--fast-bulk` (or `SWEEP_FAST_BULK=1`) on Day 2: a table without a key would get its snapshot appended. "No key in Oracle" comes from the Step 01 metadata; a table whose key is only missing in PostgreSQL is refused, never truncated.
* **Insert-only tables** (`SWEEP_INSERT_ONLY_TABLES="brokeraccountdetail,bss01104.cashflow"`): tables for which Oracle only sends **new** rows. `table` counts in every schema, `schema.table` in one. Never put a table here because it is big: a changed row is not applied, it is rejected as `DUPLICATE_KEY`, and big files with changes are loaded in batches anyway. VSAM tables and tables without a key in Oracle are loaded the normal way. The list can change between two loads.
* **Resuming an insert-only table**: a file that stops half way keeps its committed batches. Run the command in the error message (`--file <uri> --skip-batches N`, same `SWEEP_DELTA_BATCH_ROWS`). Loading the file again without `--skip-batches` sends every committed row to `load_rejects`.
* **Alternate-key check:** a staged chunk is checked against the target's other unique keys (`ALT_KEY_CONFLICT`). For that one statement the loader analyzes the chunk, turns hash / merge joins off (so the unique-key index of the target is probed once per staged row; partitioned targets are pruned to the matching partition) and caps temporary files (`SWEEP_ALT_KEY_TEMP_LIMIT_GB`, default 100; 0 = no cap; skipped silently if the account may not set it - use the `temp_file_limit` parameter of the Aurora parameter group). Without this a big partitioned target is read in full and the hash batches fill the instance's local disk. The check "does this key exist already" and the foreign key check run the same way (a foreign key only when the parent has a matching unique index and the column types fit); VSAM loads and promote too.
* **Chunked load**: files of at least `--chunk-min-mb` (default 256 MB compressed) of a table without batches (`SWEEP_DELTA_BATCH_ROWS=0`, see next point) are staged in chunks of `--chunk-rows` records (default 1,000,000) **inside the same single transaction**: each chunk is validated and applied, then its staging tables are emptied. Chunking bounds **memory and sort work**; it does **not** bound the **disk** use of TEMP staging tables, because PostgreSQL deletes the file of a dropped or truncated temp table only at COMMIT, so the staging of all chunks is on the instance's local disk at once. For disk space use cluster staging (see *Staging* below).
* **Committed batches (big files)**: a chunked file whose table has a primary / unique key is staged once in committed cluster tables and then loaded in **committed batches** of `SWEEP_DELTA_BATCH_ROWS` rows (default 5,000,000; `SWEEP_DELTA_WORK_MEM`, default 1GB; `0` = off, one transaction as before). The last version of a key wins across the file. Each batch logs a progress / time-left line and the duration of its steps; the alternate-key probe logs its plan and runs with sequential scans off. A failure in batch N keeps batches 1..N-1 and the file is **not** marked as loaded: run it again (an upsert is idempotent). `--plain-insert` inserts each batch with `ON CONFLICT DO NOTHING` (sorted by partition key + primary key) and probes / upserts only the clashing rows; `--skip-batches N` skips the first N batches (already committed by an earlier run); `--stop-after-batches N` stops after batch N (PARTIAL load, continue with `--skip-batches N`). These three options only apply to batched files (a warning says so otherwise). **Promote:** every batch takes its own delta sequence number and registry row (`delta batch i/N`), so promote applies the batches one after the other; the first batch into an empty table is a full copy. `load_history` and `load_log` get one row per file when the last batch is done. `SWEEP_STALL_WARN_MIN` (default 20) logs the running query when a step shows no progress.
* **Staging (`--staging auto|cluster|temp`, `--staging-min-mb N`)**: where the big staging tables live. `temp` = TEMP tables on the instance's small local disk; `cluster` = UNLOGGED tables in schema `sweep_stage` on the auto-growing cluster volume (no WAL; created inside the transaction, so a failed file rolls them back and a successful one drops them); `auto` (default) = cluster when the compressed size of the file is at least `--staging-min-mb` (default 256 MB), else temp. Env: `SWEEP_STAGING`, `SWEEP_STAGING_MIN_MB` (flag > env > default). Cluster staging needs `python3 sweep.py migrate` (migration 5 creates `sweep_stage`); without it the file fails with that instruction (or use `--staging temp`). The "Started stream" log line names the choice (`staging: cluster because 4,600 MB >= 256 MB`) and the end-of-step summary counts the files staged on the cluster volume. Leftovers of a killed process: `python3 sweep.py layers cleanup-stage --layer bronze`. Counts, rejects, the reject limit, the ledger (`load_history`) and the row-count check are cumulative over all chunks; the delta is captured under **one sequence number and one `delta_registry` entry per file** (the union of all chunks; an empty target table or `--full` is still registered as one full copy); FE column rules work in chunks too. One difference from a single pass: a duplicate key that appears in two different chunks is applied as an update (last row wins) instead of being dropped as `DUP_IN_FILE`; the loaded data is the same. `promote` never chunks. The report column `load_path` shows `fast bulk`, `staged` or `staged, chunked` per file.
* **`--fast-bulk`**: direct `COPY` into a **bare** table, **no temp staging**. Bare = no primary key / unique constraint, no foreign key, no CHECK constraint, **no index at all** (unique or not, partial, expression, valid or invalid, also on child partitions of a partitioned table) and **no user trigger** (enabled or disabled). The table may be **empty or not**: a table that arrives as several part files (`..._202345.csv.gz`, `..._202350.csv.gz`, ...) takes every part through the fast path (two workers may load two parts at the same time). FE column rules and a `GENERATED ALWAYS` identity column in the file also send a table to the staged path; the log names the object that forced it (`--fast-bulk skipped for schema.table - using the staged load: table has index(es): ix_x (partial, on ...)`). NOT NULL columns, identity `BY DEFAULT` and serial / sequence defaults do not block it (COPY enforces NOT NULL itself - one NULL fails the file and rolls it back). Note: Step 04 attaches an audit trigger and Step 07 applies indexes, keys and triggers after the first load, so a reload of such a table uses the staged load. A table whose file carries any of the four audit columns (`createdby`, `createddate`, `modifiedby`, `modifieddate`) is **not** loaded this way: the trigger is off in the direct COPY, so a NULL in a NOT NULL audit column would fail the whole file; the staged load fills the default. The log says why.
* **Fast-bulk registry and ledger**: the rows of a file are the rows the `\copy` itself reports (psql `ROW_COUNT`, in the same transaction) - the target table is **never counted** (no `count(*)`, so a table with billions of rows costs nothing extra). Every fast-bulk file is registered in `delta_registry` as a **full copy** (`rows_inserted` = rows of the file, `rows_updated` 0, no delta table, strictly increasing sequence number per table, assigned under the same lock as the staged path), also when the table was not empty. The ledger row (`load_history`) has `rows_read` = `rows_inserted` = the rows of the file; `rows_before` is 0 only when the table was empty before the COPY (and no other load of the table committed in the meantime), otherwise NULL: the ledger check then reports the table as informational `LEDGER_BASELINE_UNKNOWN` (not `LEDGER_MISMATCH`). `oracle_load_log.loaded_rows`, the report and the console summary show the rows of the file. A bad row fails only its file: nothing is loaded, no registry or ledger row is written (a `FAILED` history row stays) and a retry works. `promote` copies a table whose pending registry entries are all full copies (the parts) **once** per hop and registers every covered sequence in the target.
* **Rejected rows are counted once per source row:** a row that breaks several rules (two empty NOT NULL columns, NOT NULL + CHECK, ...) has one entry per reason in `sweep_ctl.load_rejects` but is ONE rejected row in the counts, so `read = inserted + updated + unchanged + rejected + duplicates` always balances (also in VSAM Step 07 and `promote`).
* **Which files**: a file counts as already loaded only when `sweep_ctl.oracle_load_log` has a `SUCCESS` row whose stored S3 `LastModified`, `ETag` and size (columns `s3_last_modified`, `s3_etag`, `s3_size`) all equal what S3 reports now **and the target table is not empty** (a table somebody truncated by hand is loaded again). Step 02 writes them to the file map; Step 06 re-checks the object (HEAD) right before loading and stores what it saw, so a stale file map does not matter. A re-delivered file (same name and path, different metadata) is loaded again; `--reload`, `--file` and `--filename` force a load. Rows from earlier versions without metadata are treated as loaded (use `--reload` to re-verify them). `oracle_load_log` keeps one row per URI.
* **Triggers**: switched off for the load transaction (`SET LOCAL session_replication_role = replica`, or `DISABLE TRIGGER` / `ENABLE TRIGGER` inside the transaction as a fallback - `--trigger-mode`), so the loaders set the audit columns explicitly: an INSERT lists all six (`createdby_m = 'dcc_migration'`), an update sets only `modifiedby` / `modifieddate` ([audit_columns.md](audit_columns.md)). `--fast-bulk` relies on the column defaults, asserts the session setting `sweep.loader` and does not treat the tool's own `trg_sweep_audit` as a blocker.
* **Upsert**: `INSERT ... ON CONFLICT (key) DO UPDATE ... WHERE (target columns) IS DISTINCT FROM (file columns)` - only rows that actually differ are updated. The six canonical audit columns never count as a change: a file value for one of them is used for a new row (a NULL is filled with the default) and ignored on an update, which sets only `modifiedby = SESSION_USER` and `modifieddate = now()` and never touches `created*` or the `_m` columns. Counts: `inserted`, `updated`, `unchanged` (identical rows, not touched), `rejected`, `duplicates` (in-file, last row wins); `read = inserted + updated + unchanged + rejected + duplicates` is checked before the commit.
* **NOT NULL columns**: when the table has them (Step 07 applies `SET NOT NULL` after the first load, so a reload meets them), the staged and chunked loads reject a row with a NULL there as `NOT_NULL` (one entry per column in `sweep_ctl.load_rejects`, ONE rejected row in the counts); `--fast-bulk` is a direct `COPY`, so one NULL in a NOT NULL column **fails the whole file** (nothing is loaded) - by design.
* **Bad rows**: `NOT_NULL`, `CHECK`, `BAD_VALUE`, `FK_MISSING` and `ALT_KEY_CONFLICT` rows are rejected, not fatal; they are listed in `sweep_ctl.load_rejects` and the `Reject_Summary` / `Rejected_Rows` sheets. **By default (`--max-rejects 0`) rejected rows never fail a file**; only technical errors (a row-count mismatch, a broken stream) roll it back. `--max-rejects N` fails and rolls back a file at N rejected rows.
* **Atomicity**: each file is one transaction, except the committed batches described above (staging, validation, upsert, `oracle_load_log` row, delta capture, `COMMIT`); a failed or truncated stream leaves no rows behind. File names are shell-quoted, so keys with spaces, quotes or `;` are safe.
* **Automatic file retry**: a file that fails on a stream error or a lost connection is reloaded from the start (`SWEEP_FILE_RETRIES`, default 2, `SWEEP_FILE_RETRY_PAUSE`, default 30 s, doubled each try); each retry is logged and the result row has `attempts`. Data errors are never retried.
* **Safety**: a failed "is the table empty?" / "does it have a PK?" lookup fails the file instead of guessing. A file load has NO time limit by default (`SWEEP_LOAD_TIMEOUT=0`); set `SWEEP_LOAD_TIMEOUT=<seconds>` in `settings/sweep_settings.env` to bound it. PostgreSQL 16 or later is required (`pg_input_is_valid`).
* **XML fields**: Oracle writes an `XMLTYPE` value as a quoted CSV field but does not double the quotes inside it (`"<?xml version="1.0"?> ... ","file.xml"`); PostgreSQL's CSV reader would drop those quotes and the value is no longer XML. For every file whose table has a column named `xmlnode` or of type `xml` the stream runs through `engine/core/sweep_csvfix.py`, which doubles the unescaped inner quotes of that field only (the field ends at the comma that really separates the columns; multi-line values stay one value; `""` pairs are kept). It applies to the fast, staged, chunked and delta loads alike, needs no setting, and any other file is streamed exactly as before. The log says `XML field(s) at position N`. Limit: a value that itself contains `",` is cut there - ask the exporter to double the quotes.
* **Exit code**: non-zero if any file failed
* **Report**: `track_oracle/reports/<db>_oracle_06_load_data_report_<timestamp>.xlsx`
* **Log**: `track_oracle/logs/<db>_oracle_06_load_data_<timestamp>.log`

---

### Load the rejected rows again (`load-rejects`)

Rows a load could not store are kept, complete, in `sweep_ctl.load_rejects`. After the cause is fixed (a longer column, a missing parent row ...) load only those rows; S3 is not read.

```bash
python3 sweep.py oracle load-rejects --layer bronze --tables bss.account --dry-run      # does the load and rolls it back: how many rows would load
python3 sweep.py oracle load-rejects --layer bronze --tables bss.account
python3 sweep.py oracle load-rejects --layer bronze --tables bss.account --reason BAD_VALUE,NOT_NULL
```

* `--tables` is required; `--schemas`, `--reason` (comma-separated) and `--dry-run` are optional. Bronze only; promote carries the rows on as a new delta.
* The rows go through the same checks as a normal load, one transaction per file and table. Loaded rows are removed from `load_rejects`; the others stay with their new reason (exit code 0).
* **Not loaded again:** `DUP_IN_FILE` and the sample rows of a file that failed completely (`file_status = FILE_FAILED`): load that file again.
* **Old rows never overwrite newer data.** When a later run loaded another file of the table, only keys the table does not have are inserted; the others stay as `KEY_EXISTS`. The files of one run count as one delivery, so there a rejected row does update the existing row.
* An insert-only table (`SWEEP_INSERT_ONLY_TABLES`) only gets inserts: a row whose key exists stays as `DUPLICATE_KEY`.
* A table without a key gets the rows added, unless a later delivery has replaced the table: then they are skipped.
* In the UI: **Deltas & Rejects > Rejects > Reload rejected rows** (choose the track and the table in the filters first).

### Step 07: Post-Load table-level objects: Keys, Checks, Indexes, Foreign Keys & Triggers (`load-obj` / `post-load`)
Builds primary and unique keys, checks and NOT NULL, indexes, foreign keys and triggers of the target tables. Objects that exist already are left alone, so the step can be run again.

The end-of-step summary separates `objects applied (created)` (objects that did not exist before) from `statements re-applied (idempotent)` (alter / validate / attach statements that are re-run every time) and counts the objects skipped because an FE file changed or dropped them (`FE_CHANGED`). Every failed object is listed directly under the summary (`schema.object (type): first line of the error`; a foreign key whose parent table has no rows says so) and the exit code is non-zero.

```bash
# Build all objects across all loaded tables in background
python3 sweep.py oracle load-obj --layer bronze --stage all --bg

# Execute a specific object stage:
python3 sweep.py oracle load-obj --layer bronze --stage pk        # Primary keys / unique constraints only
python3 sweep.py oracle load-obj --layer bronze --stage alter     # Check constraints and ALTER statements only
python3 sweep.py oracle load-obj --layer bronze --stage index     # Secondary indexes only
python3 sweep.py oracle load-obj --layer bronze --stage fk        # Foreign keys only (added NOT VALID, which is quick)
python3 sweep.py oracle load-obj --layer bronze --stage validate  # Validate the foreign keys
python3 sweep.py oracle load-obj --layer bronze --stage triggers  # Triggers only

# Restrict object build to specific schemas
python3 sweep.py oracle load-obj --layer bronze --stage all --schemas BSS01001 --bg

# Only build objects for tables that actually have loaded data
python3 sweep.py oracle load-obj --layer bronze --stage all --only-loaded

# Standalone module equivalent (run from the repository root):
python3 -m track_oracle.oracle_07_load_objects --layer bronze --stage all --bg
```

* **Inputs**: `track_oracle/outputs/post_load/<layer>/<schema>_*.sql` (parsed by `track_oracle/oracle_07_parser.py`)
* **Time limit**: none; a key or index build on a very large table can take hours. Every `SWEEP_STALL_WARN_MIN` minutes (default 20) the log says what the database sessions are doing and what blocks them.
* **Log table**: every object is recorded with its outcome in `sweep_ctl.object_log`
* **Report**: `track_oracle/reports/<db>_oracle_07_load_objects_report_<timestamp>.xlsx`
* **Log**: `track_oracle/logs/<db>_oracle_07_load_objects_<timestamp>.log`

---

### Step 08: End-to-End Oracle Dump vs PostgreSQL Parity Audit (`validate` / `verify`)
Compares the Oracle dump with PostgreSQL: row counts, columns, datatypes, keys, indexes, sequences, views, triggers and partitions. Only tables of the Oracle track are counted (the schemas are shared with the VSAM tables); `public` is never compared. The ledger check compares each table with the rows the loads recorded in `sweep_ctl.load_history` (`LEDGER_MATCH` / `LEDGER_MISMATCH` in the sheet `Row_Count_Audit`).

```bash
# Fast validation using PostgreSQL system catalog approximations (instant execution)
python3 sweep.py oracle validate --layer bronze

# Full exact parity audit using live COUNT(*) queries
python3 sweep.py oracle validate --layer bronze --exact-counts --bg

# Validate specific schemas
python3 sweep.py oracle validate --layer bronze --schemas BSS01001

# Validate specific tables
python3 sweep.py oracle validate --layer bronze --tables BROKERACCOUNTDETAIL,SECURITYMASTER

# Specify custom master Oracle SQL dump file (auto-extracts if metadata CSVs are missing)
python3 sweep.py oracle validate --layer bronze --file track_oracle/inputs/oracle_master_ddl.sql

# Standalone module equivalent (run from the repository root):
python3 -m track_oracle.oracle_08_validate --layer bronze --exact-counts
```

* **Inputs**: Oracle metadata extracts, PostgreSQL catalog, `sweep_ctl.oracle_load_log`
* **Outputs**: Multi-tab parity audit Excel report (12 sheets, see [sweep_outputs.md](sweep_outputs.md))
* **Nullability**: a column is NOT NULL in Oracle when its `CREATE TABLE` says so OR a `NOT_NULL` constraint row exists (from `ALTER ... MODIFY ... NOT NULL` and the rows Step 01 writes for the inline ones); PostgreSQL is compared with that combined value (`NULLABILITY_MISMATCH` otherwise; the FE overlay still turns an FE-explained difference into `FE_CHANGED`). The constraint comparison skips the `NOT_NULL`, `DEFAULT` and `RAW_ALTER` rows - they are column rules, checked by the column comparison, not constraints of `pg_constraint`. A CHECK constraint that is `NOT VALID` by policy is reported `NOT_VALIDATED_BY_POLICY` (informational, not a discrepancy, counted as matched, counted in the Executive Summary); an unvalidated foreign key stays `CONSTRAINT_NOT_VALIDATED`.
* **Exit code**: `0` only when the audit verdict is `PASS - 100% PARITY ACHIEVED`; `1` otherwise
* **Report**: `track_oracle/reports/<db>_oracle_08_validate_report_<timestamp>.xlsx`
* **Log**: `track_oracle/logs/<db>_oracle_08_validate_<timestamp>.log`

---

## 3. Practical Operational Recipes

### Recipe 1: Recovering from Network Interruption
```bash
# 1. Inspect status
python3 sweep.py status

# 2. If needed, cancel stale sessions:
python3 sweep.py stop --kill-db

# 3. Resume ingestion:
# The loader automatically checks sweep_ctl.oracle_load_log and skips already loaded files!
python3 sweep.py oracle load-data --layer bronze --workers 4 --bg
```

### Recipe 2: Load in Stages by File Size
```bash
# Stage 1: Load all small reference files (<= 100 MB)
python3 sweep.py oracle load-data --layer bronze --max-size-mb 100 --workers 4

# Stage 2: Load medium files (100 MB to 1000 MB)
python3 sweep.py oracle load-data --layer bronze --min-size-mb 100 --max-size-mb 1000 --workers 4 --bg

# Stage 3: Load large chunk files (> 1000 MB) with lower concurrency
python3 sweep.py oracle load-data --layer bronze --min-size-mb 1000 --workers 2 --bg
```

### Step 06 options

```bash
python3 sweep.py oracle load-data --layer bronze                           # default: rejected rows never fail a file (--max-rejects 0)
python3 sweep.py oracle load-data --layer bronze --max-rejects 10          # fail and roll back a file that reaches 10 rejected rows
python3 sweep.py oracle load-data --layer bronze --fast-bulk               # direct COPY (no temp staging) for bare tables (no key / FK / CHECK / index / trigger), empty or not; the Day 1 load
python3 sweep.py oracle load-data --layer bronze --chunk-rows 1000000      # chunk size for big staged files (default 1,000,000; 0 = never chunk)
# The defaults of --max-rejects, --trigger-mode, --fast-bulk, --plain-insert, --chunk-rows and --chunk-min-mb can be set in the settings file:
# SWEEP_MAX_REJECTS, SWEEP_TRIGGER_MODE, SWEEP_FAST_BULK, SWEEP_PLAIN_INSERT, SWEEP_CHUNK_ROWS, SWEEP_CHUNK_MIN_MB (the flag wins)
python3 sweep.py oracle load-data --layer bronze --file big.csv.gz --plain-insert                    # delta batches: INSERT ... ON CONFLICT DO NOTHING per batch
python3 sweep.py oracle load-data --layer bronze --file big.csv.gz --stop-after-batches 3            # PARTIAL load: batches 1-3
python3 sweep.py oracle load-data --layer bronze --file big.csv.gz --skip-batches 3                  # ... then the rest
python3 sweep.py oracle load-data --layer bronze --chunk-min-mb 100        # chunk files of 100 MB (compressed) and up (default 256)
python3 sweep.py oracle load-data --layer bronze --trigger-mode disable    # when session_replication_role is not permitted
```
