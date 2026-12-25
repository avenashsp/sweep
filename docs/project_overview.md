# SWEEP Unified Data Migration Framework (v7.4.4)

> **7.2.0 - the VSAM datatype standard, the `type_overrides` sheet and `--agile-mode cpy|infer`.** 7.1.0 - staging of big files and big promotes in UNLOGGED cluster-volume tables (`--staging`, `sweep_stage`, `layers cleanup-stage`). 7.0.0 - repository layout (engine/, track_oracle/, track_vsam/), partition and object manifests, validators that count them, plain-INSERT promote, FE file names and audit columns.** FE SQL files are named `FE<number>_<description>.sql`; every table carries the six canonical audit columns (`docs/audit_columns.md`); the real data models DM01-DM11 run in silver and their DDL is replayed to gold / diamond (`docs/data_models.md`).
>
> **6.1.0 - FE SQL files, validation and data models.** `sweep.py fe-ddl` applies the forward-engineering SQL files of `fe_ddl/` in silver and moves them on to gold and diamond - never in bronze, the raw source mirror (immutable, one transaction per file, pragmas the loaders obey); every load attempt is a row of `sweep_ctl.load_history` and the ledger check compares each table with it; `sweep.py validate --layer L` gives one report and a verdict per layer; the data models are scripts of `data_models/` that `sweep.py models run` runs in silver (only silver credentials, delta mode, update in place) between the silver and gold promotes. See `fe_ddl.md` and `data_models.md`.

> **6.0.0 - medallion layers.** The target is four databases in one Aurora cluster (bronze -> silver -> gold -> diamond). S3 is read once, into bronze; `sweep.py promote` / `chain` move the applied deltas one hop at a time (strict sequence order, gated by gold, never deleting rows, never touching diamond's schema). Every step takes `--layer`, the uniform targeting flags and writes merge-safe outputs. See [layers_and_promote.md](layers_and_promote.md) and [targeting_and_outputs.md](targeting_and_outputs.md).

## 1. Executive Summary

**SWEEP** (v7.4.4) is an enterprise-grade, high-throughput unified database migration framework built to migrate multi-terabyte financial datasets from both **Oracle SQL DDL dumps** and **VSAM flat files (COBOL copybooks)** into **AWS RDS Aurora PostgreSQL** with per-file transactional atomicity on the Oracle track, loud failures instead of silent data loss, and high ingestion velocity.

Unlike traditional migration tools that stage gigabytes or terabytes of CSV data onto local bastion disks or perform slow row-by-row ORM inserts, SWEEP uses a **zero-disk streaming pipeline** that pulls compressed data directly from Amazon S3, uncompresses it in memory via Unix pipes, and streams it into PostgreSQL with the CSV `\copy` protocol (Oracle track; the VSAM track routes rows by schema and sends them as batched `INSERT`s - see "Reliability & Safety Guarantees").

```
                               ┌────────────────────────────────────────────────────────┐
                               │                    sweep.py (Root)                     │
                               │               Single Unified Master CLI                │
                               └───────────────────────────┬────────────────────────────┘
                                                           │
                      ┌────────────────────────────────────┼────────────────────────────────────┐
                      ▼                                    ▼                                    ▼
       ┌──────────────────────────────┐     ┌──────────────────────────────┐     ┌──────────────────────────────┐
       │     python3 sweep.py oracle  │     │      python3 sweep.py vsam   │     │      Shared Operations       │
       └──────────────┬───────────────┘     └──────────────┬───────────────┘     └──────────────┬───────────────┘
                      │                                    │                                    │
                      ▼                                    ▼                                    ▼
       ┌──────────────────────────────┐     ┌──────────────────────────────┐     ┌─────────────────────────┐
       │        track_oracle/         │     │         track_vsam/          │     │  • sweep.py check       │
       │ • oracle_01_extract_mtd.py   │     │ • vsam_01_extract_copybooks. │     │  • sweep.py status      │
       │ • oracle_02_inventory.py     │     │ • vsam_02_inventory.py      │     │  • sweep.py monitor     │
       │ • oracle_03_type_gate.py     │     │ • vsam_03_type_gate.py      │     │  • sweep.py logs -f     │
       │ • oracle_04_generate_ddl.py  │     │ • vsam_04_generate_ddl.py   │     │  • sweep.py stop        │
       │ • oracle_05_apply_ddl.py     │     │ • vsam_05_apply_ddl.py      │     │  • sweep.py run-all     │
       │ • oracle_06_load_data.py     │     │ • vsam_07_load_data.py      │     └─────────────────────────┘
       │ • oracle_07_load_objects.py  │     │ • vsam_08_validate.py       │
       │ • oracle_08_validate.py      │     │                             │
       └──────────────────────────────┘     └──────────────────────────────┘
```

---

## 2. Core Architectural Principles & Innovations

### 1. Zero-Disk S3 Streaming Pipe (`sweep_stream.sh`)
- Direct Unix pipe `aws s3 cp s3://... - | gzip -dc | psql ... "\copy ..."` streams multi-gigabyte S3 chunks directly into Aurora PostgreSQL without writing a single byte to local disk or consuming Python RAM.
- Employs streaming sub-processes that decouple S3 transfer speeds from database write commit latency.

### 2. Pre-Load vs. Post-Load Object Splitting
To achieve maximum ingestion velocity, heavy database constraints and indexes are decoupled from data loading:
- **Phase A (Pre-Load)**: Target tables are provisioned in PostgreSQL with column definitions and the six canonical audit columns (and their trigger), but *without* secondary indexes, foreign keys, views, or triggers.
- **Phase B (Streaming Load)**: Raw data streams into the unindexed tables at native Aurora storage speeds (up to 20,000+ rows/sec per worker).
- **Phase C (Post-Load)**: Secondary indexes, unique constraints, foreign keys, views, and triggers are compiled in parallel across available workers once data ingestion is complete.

### 3. Merged Ingestion Step in VSAM
In the VSAM pipeline, Step 06 (`vsam load-obj`, optional) creates the primary keys and Step 07 (`vsam load-data`) loads with the same staged, one-transaction-per-file workflow as the Oracle track: bad rows (`BAD_VALUE`, `NOT_NULL`, `PK_BLANK`, `PK_SENTINEL`, `ALL_NULL`) are rejected and reported, and valid rows are upserted via `ON CONFLICT (pk_cols) DO UPDATE ... WHERE ... IS DISTINCT FROM ...`. Only the newest file version per (company, source file) is loaded.
- **VSAM files are full snapshots.** A table **with** a primary key is upserted in place (rows missing from a newer snapshot are not deleted). A table **without** one is **replaced** by each new snapshot: all files of the table are loaded in a single transaction on one connection (temp staging, `TRUNCATE` + `INSERT`, `vsam_load_log` rows, `COMMIT`); if any file fails the table keeps its old data. Partial runs (`--company`, `--tables`, `--limit-files`) need `--force-truncate` to replace a populated table, because other source files of a shared table may be missing.
- **Keys are never guessed.** A primary key comes only from a person: the `pkey` column of the `copybook_mapping` sheet or the `korg_overrides` sheet (which wins); a blank `pkey` is a keyless table. A key the data cannot carry is not applied (warning); the table is then loaded keyless.
- **A failed VSAM file leaves no partial data** (one transaction per file); a file is reloaded only when its S3 LastModified / ETag / size changed (or with `--reload`).

### 3a. VSAM datatype standard (7.2.0)
**Raw bronze (7.4.0):** the type of a VSAM column **always comes from the matched copybook field**: `PIC X(n)`, plain `PIC 9(n)` / `S9(n)` and packed `PIC S9(n) COMP-3` integers -> `varchar(n)` (leading zeros kept; 7.4.4); packed `COMP-3` and zoned `DISPLAY` `9(p)V9(s)` with a decimal part -> `numeric(p+s, s)`; binary `COMP` / `COMP-4` / `COMP-5` / `BINARY` -> `smallint` (1-4 digits), `integer` (5-9), `bigint` (10-18), `numeric(p,0)` (>18); `COMP-1` / `COMP-2` -> `real` / `double precision`; edited pictures -> `text`. The **data** decides only: widening of a `varchar(n)` to the longest value + 2, `bigint` for a `COMP` field that holds a value > 2147483647, and the review-only flag `POSSIBLE_BYTEA`. **There is no date / timestamp detection or conversion**: dates are loaded as the text the file holds; conversions are done in silver by the data models. A person decides last through the **`type_overrides` sheet** (precedence: sheet > data > copybook). Full table and rules: [commands_vsam.md](commands_vsam.md#datatype-standard-copybook---postgresql-740---raw-bronze).

### 3b. Header-to-Copybook Column Mapping (VSAM Step 02)
VSAM files always have a header row, but its names and column order differ from the copybook. Step 02 maps every S3 header to a copybook column (overrides sheet -> previous run -> exact name -> similarity + Hungarian optimal assignment) and writes the result to `vsam_02_column_map.csv` and a `ColumnMapping` sheet. **Table columns are named after the S3 headers by default (`--tbl-col headers`); datatypes come from the mapped copybook column**, and `--tbl-col copybook` names the columns after the copybook instead. A column whose data does not fit its copybook type is loaded as `text`, so a wrong match can never turn values into NULL.

### 4. Dynamic Schema Segregation & Suffix Matching
- **VSAM Schema Segregation**: Flat files mapped to multiple schemas are segregated dynamically by matching the trailing 3 digits of the schema discriminator column (`schema_col` / `korg`) to the target active schemas (e.g. `104` $\to$ `bss01104`, `112` $\to$ `bss01112`).
- **Direct `bcs` Loading Rule**: When a file has no copybook mapping and no `korg` column in the mapping sheet (and no `korg` column detected in data), it is routed 100% directly into the fallback `bcs` schema (`bcs.<table_name>`).
- **KORG Segregation Rule**: When a file has no copybook but a `korg` column is present, columns and types are inferred directly from data, key columns are auto-discovered sequentially, and records are segregated by `korg` trailing digits into active company schemas (unmatched/sentinels to `bcs`).
- **Active Schema Cross-Routing**: If a record contains an active schema identifier from Agiletics (even if not explicitly mapped to that file, e.g. FDIC file containing `110` / `bss01110`), records route directly into that active schema. Inactive schemas and invalid sentinel values route to `bcs`.

### 5. Keys (7.60)
- A key becomes a primary key only when it is written in the `pkey` column of `copybook_mapping` or in `korg_overrides` (every key column an ACCEPTED match); nothing is detected from the copybook KEY groups or from the data (except `--agile-mode infer`).
- A key that cannot be applied (duplicates / NULLs in the data, key columns missing from the file) is reported by Step 03 (`PK_ERROR`) and **not applied** by Step 06: the table is loaded keyless. A file without a copybook is loaded without a key.
- For the **AGILETIC** source company the default `--agile-mode cpy` handles it like every other company (columns, key, types from the copybook); `--agile-mode infer` ignores the copybook (columns = headers, types inferred, key = `korg_overrides` row or the unique combination found in the data, applied as `AUTO_DISCOVERED(n)` after review). Steps 02-04 must use the same mode (7.2.0).

### 6. Transaction Logging & Idempotency (`sweep_ctl.oracle_load_log` / `vsam_load_log`)
- **Both tracks work the same way:** each file is loaded in **one transaction** through temp staging tables - bulk `\copy` into an all-text temp table, set-based validation in SQL (`pg_input_is_valid`, NOT NULL, CHECK, FK, key rules), upsert, row-count check (`read = inserted + updated + unchanged + rejected + duplicates`), `load_rejects` and load log rows, delta capture, `COMMIT`. A truncated or corrupt stream, a count mismatch or any error rolls the whole file back and leaves no rows behind.
- **Bad rows are reported, not fatal:** they are stored in `sweep_ctl.load_rejects` and shown in the `Reject_Summary` / `Rejected_Rows` sheets. The default (`--max-rejects 0`) never fails a file for rejected rows; `--max-rejects N` fails a file that reaches N.
- **Upserts update only rows that differ:** `ON CONFLICT (key) DO UPDATE ... WHERE (target) IS DISTINCT FROM (file)`; identical rows are counted as `unchanged` and not touched.
- **A file is "already loaded" only while its S3 `LastModified`, `ETag` and size still equal the values stored in its log row** (`s3_last_modified`, `s3_etag`, `s3_size`) **and its target table is not empty**. A re-delivered file with the same name and path is loaded again; `--reload` forces a reload.
- **Oracle load order:** parent tables first, level by level, from the foreign keys extracted in Step 01 (plus live FKs); `--fast-bulk` ignores the foreign keys. One worker per table, the files of a table in filename order (8.20). Triggers are switched off for the load.
- **NOT NULL (6.2.2):** Step 01 writes a `NOT_NULL` constraint row for every NOT NULL column (inline or `MODIFY`), Step 04 turns them into `SET NOT NULL` (applied after the load by Step 07), Step 08 compares Postgres with the combined nullability and treats CHECK constraints that are `NOT VALID` by policy as informational.
- **Oracle big files:** big files are staged in chunks (default 1,000,000 records, files of 256 MB+) inside the one transaction (bounds memory and sort work; a TEMP table's file is deleted only at COMMIT, so for **disk** space the big staging tables go to UNLOGGED tables in `sweep_stage` on the cluster volume: `--staging auto|cluster|temp`, 7.1.0) (one delta sequence and one ledger total per file); `--fast-bulk` loads BARE tables (no key / FK / CHECK / index / trigger), empty or not - the part files of one table - directly with no staging at all (NOT NULL and identity columns are fine); each file is registered as a full copy and `promote` copies several of them once. A row that breaks several rules is counted once as rejected.
- **VSAM:** a `vsam_load_log` row per destination schema (PK `uri, target_schema`, the real URI) is written inside the file's transaction. Tables without a key are replaced by the newest snapshot: all files of the table load in a single transaction, or the table keeps its old data. Rows missing from a newer snapshot of a keyed table are never deleted.
- PostgreSQL **16 or later** is required (`pg_input_is_valid`); the loaders and `sweep.py check` verify it.
- The primary key of `sweep_ctl.oracle_load_log` is `uri` (`vsam_load_log`: `uri, target_schema`); see `docs/sweep_outputs.md` for the full column list.

### 7. Reliability & Safety Guarantees (v7.4.4)
- **Exit codes:** every step exits non-zero when it cannot do its job (missing inputs, failed loads, failed DDL, failed validation), so `run-all` and CI stop at the first failing step.
- **No shell injection:** S3 keys and file names are never interpolated into shell command lines. Python callers use argument lists; the one `\copy ... FROM PROGRAM '...'` command string is built with `shlex.quote`. Keys containing spaces, quotes, `;` or `$()` load correctly.
- **Stream errors are visible:** S3 / gzip failures surface as errors (not as "empty file"); header and sample peeks check the pipeline's exit status and stderr.
- **Timeouts and retries:** every `psql` call has a timeout (`SWEEP_PSQL_TIMEOUT`, default 2 h) except the statements of `load-obj`, which have none (8.39: a key or index build can take hours); file loads have NO time limit by default (`SWEEP_LOAD_TIMEOUT=0`, 7.4.3; set seconds in `settings/sweep_settings.env` to bound one) and, when a limit is set, are killed together with their S3/gzip child processes. Connection-establishment failures (statement never ran) are retried with backoff (`SWEEP_CONNECT_RETRIES`, default 3).
- **Credentials:** a password is no longer mandatory - `~/.pgpass`, `PGPASSFILE`, `PGSERVICE` or `SWEEP_ALLOW_NO_PASSWORD=1` (trust/peer auth) also work. The connection comes from the settings file; other values exported in the shell override it. `python3 sweep.py check` lists every registered setting with its value and source (default / settings file / shell) - 8.01.
- **Safe job control:** background jobs run in their own process group; `stop` verifies the PID still belongs to a SWEEP supervisor (no killing of re-used PIDs), terminates the whole group, and `--kill-db` only ends the database sessions of those jobs (each job has its own `application_name`, `sweep/<id>`); `--all-sessions` ends every SWEEP session after a typed confirmation. The job registry is updated under a file lock with atomic writes.
- **Lookup failures never guess:** a failed "is the table empty?" or "does it have a PK?" query fails the file instead of falling back to a bulk append that could create duplicates.

- **Audit trail on every row (6.3.0):** six canonical audit columns on every table of every layer (`createdby` / `modifiedby` = `SESSION_USER`, `createddate` / `modifieddate`, and the nullable `createdby_m` / `createddate_m` that tell tool-written rows - `dcc_migration` loaders, `fe_migration` models - from application rows). Updates change only `modifiedby` / `modifieddate`. See [audit_columns.md](audit_columns.md).
- **Model DDL travels with the data (6.3.0):** DDL a data model runs in silver is captured and replayed by promote into gold and diamond before the rows (`--allow-ddl` on the live layers).

### 8. Dual-Track Operational Monitoring
- `python3 sweep.py monitor --layer L` adds the layer and database name, the last promote into the layer and the pending FE files to the header.
- `python3 sweep.py validate --layer L`: one Excel report and a verdict per layer (bronze: Oracle 08 + VSAM 07 + ledger; others: reconcile / superset check + schema comparison + ledger; differences explained by FE files are `FE_*` and pass).
- `python3 sweep.py monitor`: Real-time dashboard showing live throughput, in-flight streams, progress bars, committed row totals, and average speeds across Oracle and VSAM tracks simultaneously.
- `python3 sweep.py status`: Real-time process table showing background daemon state, runtime, PIDs, and finish codes.
- `python3 sweep.py check`: Pre-flight environment diagnostics validating Python modules, PostgreSQL connectivity, AWS CLI/Boto3, and input directory structures.

---

## 3. Unified Directory Structure

```
sweep/
├── sweep.py                     # Root unified CLI entrypoint (v7.2.0)
├── make_package.py              # builds the encoded docx package of the codebase (without tests/)
├── sweep_stream.sh              # Zero-disk S3-to-PostgreSQL streaming Unix pipe
├── sweep_layers.json            # layer profiles (rules and guards; the database names are in the settings file)
├── settings/                                # sweep_settings.env (the one settings file) + certificate, key, users and logs of the web UI (only the README and the sample are in git)
├── .gitattributes               # LF line endings for every text file (a Windows copy must not add CR characters)
├── pyproject.toml               # Packaging (`pip install -e .`), pytest config
├── requirements.txt             # Runtime dependencies (requirements-dev.txt adds pytest, pyflakes)
│
├── engine/                      # SHARED ENGINE used by both tracks (a package; the repo root must be importable)
│   ├── core/                    # shared code
│   │   ├── sweep_common.py      #   config/env loading, psql helpers (timeouts, retries), logging, Excel, type mapping; BASE_DIR (the repo root)
│   │   ├── sweep_platform.py    #   ALL OS-specific code: process groups, PID checks, file locks, atomic writes
│   │   ├── sweep_audit.py       #   the six canonical audit columns, trigger, loader session setting (single source of truth)
│   │   ├── sweep_targeting.py   #   uniform selectors
│   │   ├── sweep_merge.py / sweep_ddlfrag.py   # merge-safe outputs, per-table DDL fragments
│   │   ├── sweep_streaming.py   #   safe S3 -> stdout helpers (argument lists, shlex quoting, stderr/exit checks)
│   │   └── sweep_csvfix.py      #   doubles the unescaped inner quotes of an XML field in the CSV stream (8.04)
│   ├── pipeline/                # layers and loading
│   │   ├── sweep_layers.py      #   layer profiles, --layer guard, manifests (sweep_layers.json stays in the root)
│   │   ├── sweep_layer_cmds.py  #   layers init-manifests / scan-models / sync-manifests / schema-obj
│   │   ├── sweep_objects.py     #   object manifests (kind / parent) and schema-obj
│   │   ├── sweep_loadpipe.py    #   shared by both Step 06 loaders: reject table, upsert SQL, table metadata, output markers
│   │   ├── sweep_s3meta.py      #   S3 LastModified / ETag / size: capture, HEAD, 'already loaded' comparison
│   │   ├── sweep_delta.py       #   delta capture and registry
│   │   ├── sweep_promote.py     #   promote / chain / status / purge
│   │   └── sweep_copy.py        #   extra layers: add / remove / copy
│   ├── evolution/               # schema and model evolution
│   │   ├── sweep_fe_ddl.py / sweep_fe_rules.py   # fe-ddl: FE SQL files, compatibility check, loader rules
│   │   ├── sweep_models.py      #   data-model runner: models list / run / status
│   │   └── sweep_migrate.py     #   versioned sweep_ctl migrations
│   ├── checks/                  # validation
│   │   ├── sweep_reconcile.py   #   layers reconcile / check / validate
│   │   └── sweep_validate.py    #   ledger check (load_history) and the FE overlay of the validation reports
│   └── monitor/                 # background jobs and the monitor
│       ├── sweep_bg.py          #   facade + background supervisor entry point (`_runner`, run by path)
│       ├── sweep_jobs.py        #   job registry (locked, atomic), start / status / logs / stop
│       ├── sweep_metrics.py     #   throughput & progress metrics for the monitor
│       ├── sweep_dashboard.py   #   terminal rendering of the live dashboard
│       └── sweep_format.py      #   duration / number / size formatters
│
├── track_oracle/                      # ORACLE MIGRATION TRACK (Steps 01-08)
│   ├── oracle_01_extract_mtd.py # Step 01: Extract metadata from Oracle dump SQL
│   ├── oracle_02_inventory.py   # Step 02: Scan S3, match tables, list the files by size
│   ├── oracle_03_type_gate.py   # Step 03: Profile S3 CSVs against Oracle DDL types
│   ├── oracle_04_generate_ddl.py# Step 04: Generate PostgreSQL DDL
│   ├── oracle_05_apply_ddl.py   # Step 05: Provision target schemas and bare tables
│   ├── oracle_06_load_data.py   # Step 06: Multi-worker S3 streaming ingestion (one transaction per file)
│   ├── oracle_06_pipeline.py    #   - SQL pipeline: staging, validation, upsert, reconciliation
│   ├── oracle_06_order.py       #   - parent-first load levels from foreign keys
│   ├── oracle_07_load_objects.py# Step 07: Compile post-load PKs, indexes, FKs, views, triggers
│   ├── oracle_07_parser.py      #   - splits generated post-load SQL into executable object blocks
│   ├── oracle_08_validate.py    # Step 08: Parity audit orchestration (returns pass/fail)
│   ├── oracle_08_catalog.py     #   - PostgreSQL catalog queries (one function per catalog)
│   ├── oracle_08_audit.py       #   - comparison levels: schemas, tables, columns, constraints, indexes, ...
│   ├── inputs/                  # Oracle DDL SQL dumps, sweep_meta.sql
│   ├── outputs/                 # CSV outputs, generated SQL scripts (git-ignored)
│   ├── reports/                 # Formatted Excel audit reports (git-ignored)
│   └── logs/                    # Timestamped execution logs (git-ignored)
│
├── track_vsam/                        # VSAM MIGRATION TRACK (Steps 01-07)
│   ├── vsam_01_extract_copybooks.py # Step 01: Parse COBOL copybooks (*.txt)
│   ├── vsam_02_inventory.py     # Step 02: Discover S3 files, map copybooks & schemas, map headers to copybook columns
│   ├── vsam_03_type_gate.py     # Step 03: Verify PK uniqueness & extract schema_col (korg)
│   ├── vsam_04_generate_ddl.py  # Step 04: Generate PostgreSQL DDL in gen_ddl/
│   ├── vsam_05_apply_ddl.py     # Step 05: Provision target schemas and bare tables
│   ├── vsam_06_load_obj.py     # Step 06: Create the primary keys (optional)
│   ├── vsam_07_load_data.py     # Step 07: Schema-segregated staged ingestion & upsert (one transaction per file)
│   ├── vsam_07_pipeline.py      #   - SQL pipeline: staging, routing, validation, upsert / snapshot replace
│   ├── vsam_08_validate.py      # Step 08: Post-migration catalog & parity validation
│   ├── vsam_common.py           # Compatibility facade re-exporting the modules below
│   ├── common_cobol.py          #   copybook text -> field tree (sequence areas, :TAG: names, multi-line statements)
│   ├── common_colmap.py         #   header -> copybook column mapping (Hungarian), overrides, --tbl-col, effective columns
│   ├── common_config.py         #   paths, settings, folder discovery, Excel reads
│   ├── common_mapping.py        #   master mapping / override workbooks, schema routing
│   ├── common_records.py        #   record validation, key discovery, schema-column detection
│   ├── common_copybook.py       #   copybook parsing, SQL types, profile merging
│   ├── common_schema.py         #   target DDL and live PostgreSQL inspection
│   ├── common_files.py          #   S3/local file access, delimiters, CSV/JSON helpers
│   ├── common_types.py          #   the datatype standard helpers: varchar widening, the bytea review flag, the type_overrides whitelist, --agile-mode
│   ├── inputs/                  # vsam_master_mapping.xlsx, overrides, copybooks/
│   ├── outputs/                 # CSV outputs, gen_ddl/ consolidated SQL scripts (git-ignored)
│   ├── reports/                 # Formatted Excel audit reports (git-ignored)
│   └── logs/                    # Timestamped execution logs (git-ignored)
│
├── fe_ddl/                     # FE SQL files FE<n>_<description>.sql (applied by `sweep.py fe-ddl`)
├── data_models/                 # data models (DM01-DM11 + _dm_support.py), config/ (edited by people), work/ + logs/ (git-ignored)
├── layers/                      # layer manifests <layer>_tables.csv, drafts
├── tests/                       # pytest suite (unit + PostgreSQL integration tests)
├── .github/workflows/ci.yml     # CI: compile, pyflakes, pytest against PostgreSQL 16
├── docs/                        # DOCUMENTATION (v7.2.0)
│   ├── project_overview.md      # Architecture, executive summary, design principles
│   ├── commands_oracle.md       # Complete CLI command reference for Oracle track
│   ├── commands_vsam.md         # Complete CLI command reference for VSAM track
│   ├── flag_arguments.md        # Comprehensive CLI flags & environment variables reference
│   ├── sweep_outputs.md         # Operational monitoring sample outputs & Excel structures
│   ├── layers_and_promote.md    # Layers, manifests, delta capture, promote, chain, migrate, reconcile, validate
│   ├── targeting_and_outputs.md # Uniform targeting flags, merge-safe outputs, log tables
│   ├── fe_ddl.md               # FE SQL files: fe-ddl, pragmas, compatibility check
│   ├── data_models.md           # Data models: runner contract, header, delta mode, rules R1-R13, DM01-DM11, DDL capture and replay
│   └── audit_columns.md         # The six canonical audit columns: rules, trigger, sweep.loader, who sets what
└── CHANGELOG_v8.40.md                 # Release changelog and version history (newest first)
```

> **How steps are launched.** Steps are modules run from the repository root: `python3 -m track_oracle.oracle_06_load_data ...`
> (`python3 sweep.py oracle load-data ...` does exactly this for you). Running `python3 track_oracle/oracle_06_load_data.py`
> directly is not supported: the shared code lives in the `engine/` package, which needs the repository root on `sys.path` (running from the root with `-m` does that; so does `pip install -e .`). Scripts started by path (`engine/monitor/sweep_bg.py`, `data_models/*.py`) add the root themselves.

---

## 4. Pipeline Execution Summary

### Oracle Pipeline Workflow
| Step | Command | Focus Area | Output Artifacts |
| :---: | :--- | :--- | :--- |
| **01** | `python3 sweep.py oracle extract` | Parse Oracle DDL SQL | Table, column, type, PK, index metadata CSVs |
| **02** | `python3 sweep.py oracle inventory` | S3 discovery & queue | `oracle_02_inventory.csv`, `load_matrix.csv` |
| **03** | `python3 sweep.py oracle gate` | Pre-flight quality gate | `oracle_03_type_gate.json`, Excel report |
| **04** | `python3 sweep.py oracle gen-ddl` | Generate PostgreSQL DDL | `pre_load/<schema>_tables.sql`, `post_load/*.sql` |
| **05** | `python3 sweep.py oracle apply-ddl`| Provision DB schemas | Target schemas and bare tables in PostgreSQL |
| **06** | `python3 sweep.py oracle load-data` | Multi-worker streaming | Data committed via `\copy`; `sweep_ctl.oracle_load_log` |
| **07** | `python3 sweep.py oracle load-obj`  | Compile DB objects | PKs, indexes, FKs, views, triggers compiled |
| **08** | `python3 sweep.py oracle validate`  | Parity reconciliation | Multi-tab reconciliation audit Excel report (ledger columns, `FE_Changes`) |

### VSAM Pipeline Workflow
| Step | Command | Focus Area | Output Artifacts |
| :---: | :--- | :--- | :--- |
| **01** | `python3 sweep.py vsam extract` | Parse COBOL copybooks | `vsam_01_copybook_extracts.csv`, Excel report |
| **02** | `python3 sweep.py vsam inventory` | S3 discovery, mapping, **column mapping** | `vsam_02_inventory.csv`, `load_matrix.csv`, `vsam_02_column_map.csv`, Excel report incl. `ColumnMapping` |
| **03** | `python3 sweep.py vsam type-gate` | PK & KORG validation | `vsam_03_type_gate.json`, 11-column Excel report |
| **04** | `python3 sweep.py vsam gen-ddl` | Consolidated DDL | `gen_ddl/all_tables.sql`, `all_pk.sql`, per-schema SQL |
| **05** | `python3 sweep.py vsam apply-ddl`| Provision DB schemas | Schemas & bare tables in PostgreSQL |
| **06** | `python3 sweep.py vsam load-data` | Staged load & upsert| Data committed; `LoadSummary`, `SchemaBreakdown`, `Reject_Summary`, `Rejected_Rows` |
| **07** | `python3 sweep.py vsam validate`  | Parity reconciliation | Multi-tab reconciliation audit Excel report (`Ledger`, `FE_Changes`) |

### Day-2 stages after bronze (6.1.0)

| Stage | Command | What |
| :--- | :--- | :--- |
| Promote | `python3 sweep.py promote --from bronze --to silver` | the captured deltas; the FE rules of silver are applied here |
| FE files | `python3 sweep.py fe-ddl apply --layer silver`, then `fe-ddl promote --from silver --to gold` and `--from gold --to diamond` | structure, never in bronze |
| Models | `python3 sweep.py models run` | the `data_models/` scripts in silver (only when an input changed) |
| Promote | `promote --from silver --to gold`, then `--to diamond` | deltas and model outputs |
| Validate | `python3 sweep.py validate --layer L` | one report and a verdict per layer |
| All of it | `python3 sweep.py chain [--until ...]` | stops at the first failure |
