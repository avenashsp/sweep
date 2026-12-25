# SWEEP Migration Framework - Complete CLI Flags Reference (v7.4.4)

Complete flags reference for all CLI commands and python scripts in the **SWEEP Unified Data Migration Framework** across both **Oracle** and **VSAM** tracks.

Steps can be invoked in two ways:
1. **Via Master CLI**: `python3 sweep.py <track> <command> [flags]` *(Recommended: includes `--bg` daemon management, logging, and unified environment configuration)*
2. **As standalone modules** from the repository root: `python3 -m track_<track>.<script> [flags]` (for example `python3 -m track_oracle.oracle_06_load_data --workers 4`). The `--bg` flag is only honoured by `sweep.py`. Running the file path directly (`python3 track_oracle/oracle_06_load_data.py`) is not supported because the steps use package imports; alternatively run `pip install -e .` once.

Every step exits with **status 0 on success and non-zero on failure**, so shell scripts, CI and `run-all` can rely on the exit code.

---

## 1. Quick Flag Reference Matrix

### Oracle Migration Track (8 Steps)

| Step | Script / Command | Available Flags |
| :---: | :--- | :--- |
| **01** | `oracle.oracle_01_extract_mtd`<br>`python3 sweep.py oracle extract` | `'-h, --help'`, `'--file FILE'`, `'--tables TABLES'`, `'--owners, --schemas SCHEMAS'`, `'--exclude-tables EXCLUDE_TABLES'`, `'--dry-run'` |
| **02** | `oracle.oracle_02_inventory`<br>`python3 sweep.py oracle inventory` | `'-h, --help'`, `'--s3 S3'`, `'--tables TABLES'`, `'--owners, --schemas SCHEMAS'`, `'--exclude-tables EXCLUDE_TABLES'`, `'--file FILE'`, `'--filename FILENAME'`, `'--dry-run'` |
| **03** | `oracle.oracle_03_type_gate`<br>`python3 sweep.py oracle gate` | `'-h, --help'`, `'--rows ROWS'`, `'--max-tables MAX_TABLES'`, `'--tables TABLES'`, `'--owners, --schemas SCHEMAS'`, `'--exclude-tables EXCLUDE_TABLES'`, `'--file FILE'`, `'--filename FILENAME'`, `'--dry-run'` |
| **04** | `oracle.oracle_04_generate_ddl`<br>`python3 sweep.py oracle gen-ddl` | `'-h, --help'`, `'--tables TABLES'`, `'--owners, --schemas SCHEMAS'`, `'--exclude-tables EXCLUDE_TABLES'`, `'--dry-run'`, `'--layer LAYER'`, `'--allow-ddl'` |
| **05** | `oracle.oracle_05_apply_ddl`<br>`python3 sweep.py oracle apply-ddl` | `'-h, --help'`, `'--skip-meta'`, `'--tables TABLES'`, `'--schemas, --owners SCHEMAS'`, `'--exclude-tables EXCLUDE_TABLES'`, `'--dry-run'`, `'--layer LAYER'`, `'--allow-ddl'` |
| **06** | `oracle.oracle_06_load_data`<br>`python3 sweep.py oracle load-data` | `'-h, --help'`, `'--workers WORKERS'`, `'--tables TABLES'`, `'--owners, --schemas SCHEMAS'`, `'--exclude-tables EXCLUDE_TABLES'`, `'--file FILE'`, `'--filename FILENAME'`, `'--dry-run'`, `'--layer LAYER'`, `'--allow-ddl'`, `'--gate-pass'`, `'--limit-files LIMIT_FILES'`, `'--max-size-mb MAX_SIZE_MB'`, `'--min-size-mb MIN_SIZE_MB'`, `'--reload'`, `'--full'`, `'--max-rejects MAX_REJECTS'`, `'--fast-bulk'`, `'--chunk-rows CHUNK_ROWS'`, `'--chunk-min-mb CHUNK_MIN_MB'`, `'--plain-insert'`, `'--skip-batches N'`, `'--stop-after-batches N'`, `'--trigger-mode {auto,replica,disable}'` |
| **07** | `oracle.oracle_07_load_objects`<br>`python3 sweep.py oracle load-obj` | `'-h, --help'`, `'--stage {all,pk,alter,index,fk,validate,triggers}'`, `'--only-loaded'`, `'--tables TABLES'`, `'--schemas, --owners SCHEMAS'`, `'--exclude-tables EXCLUDE_TABLES'`, `'--dry-run'`, `'--layer LAYER'`, `'--allow-ddl'` |
| **08** | `oracle.oracle_08_validate`<br>`python3 sweep.py oracle validate` | `'-h, --help'`, `'--exact-counts'`, `'--file FILE'`, `'--bg'`, `'--tables TABLES'`, `'--schemas, --owners SCHEMAS'`, `'--exclude-tables EXCLUDE_TABLES'`, `'--dry-run'`, `'--layer LAYER'`, `'--allow-ddl'` |
| **All** | `python3 sweep.py oracle run-all` | `'-h, --help'`, `'--workers WORKERS'`, `'--bg'`, `'--tables TABLES'`, `'--owners, --schemas SCHEMAS'`, `'--exclude-tables EXCLUDE_TABLES'`, `'--dry-run'`, `'--layer LAYER'`, `'--allow-ddl'` |

---

### VSAM Migration Track (7 Steps)

| Step | Script / Command | Available Flags |
| :---: | :--- | :--- |
| **01** | `vsam.vsam_01_extract_copybooks`<br>`python3 sweep.py vsam extract` | `'-h, --help'`, `'--bg'`, `'--copybook COPYBOOK'`, `'--dry-run'` |
| **02** | `vsam.vsam_02_inventory`<br>`python3 sweep.py vsam inventory` | `'-h, --help'`, `'--s3 S3'`, `'--tables TABLES'`, `'--schemas, --owners SCHEMAS'`, `'--exclude-tables EXCLUDE_TABLES'`, `'--file FILE'`, `'--filename FILENAME'`, `'--company COMPANY'`, `'--dry-run'`, `'--tbl-col {headers,copybook}'`, `'--agile-mode {cpy,infer}'`, `'--bg'` |
| **03** | `vsam.vsam_03_type_gate`<br>`python3 sweep.py vsam type-gate` | `'-h, --help'`, `'--workers WORKERS'`, `'--rows N|all'`, `'--agile-mode {cpy,infer}'`, `'--bg'`, `'--tables TABLES'`, `'--schemas, --owners SCHEMAS'`, `'--exclude-tables EXCLUDE_TABLES'`, `'--file FILE'`, `'--filename FILENAME'`, `'--company COMPANY'`, `'--dry-run'` |
| **04** | `vsam.vsam_04_generate_ddl`<br>`python3 sweep.py vsam gen-ddl` | `'-h, --help'`, `'--execute'`, `'--agile-mode {cpy,infer}'`, `'--bg'`, `'--tables TABLES'`, `'--schemas, --owners SCHEMAS'`, `'--exclude-tables EXCLUDE_TABLES'`, `'--company COMPANY'`, `'--dry-run'`, `'--layer LAYER'`, `'--allow-ddl'` |
| **05** | `vsam.vsam_05_apply_ddl`<br>`python3 sweep.py vsam apply-ddl` | `'-h, --help'`, `'--skip-meta'`, `'--bg'`, `'--tables TABLES'`, `'--schemas, --owners SCHEMAS'`, `'--exclude-tables EXCLUDE_TABLES'`, `'--dry-run'`, `'--layer LAYER'`, `'--allow-ddl'` |
| **06** | `vsam.vsam_06_load_obj`<br>`python3 sweep.py vsam load-obj` | `'-h, --help'`, `'--exclude EXCLUDE_TABLES'`, `'--tables TABLES'`, `'--schemas, --owners SCHEMAS'`, `'--exclude-tables EXCLUDE_TABLES'`, `'--dry-run'`, `'--layer LAYER'`, `'--allow-ddl'`, `'--bg'` |
| **07** | `vsam.vsam_07_load_data`<br>`python3 sweep.py vsam load-data` | `'-h, --help'`, `'--workers WORKERS'`, `'--tables TABLES'`, `'--schemas, --owners SCHEMAS'`, `'--exclude-tables EXCLUDE_TABLES'`, `'--file FILE'`, `'--filename FILENAME'`, `'--company COMPANY'`, `'--dry-run'`, `'--layer LAYER'`, `'--allow-ddl'`, `'--limit-files LIMIT_FILES'`, `'--force-truncate'`, `'--reload'`, `'--full'`, `'--max-rejects MAX_REJECTS'`, `'--bg'` |
| **08** | `vsam.vsam_08_validate`<br>`python3 sweep.py vsam validate` | `'-h, --help'`, `'--exact-counts'`, `'--bg'`, `'--tables TABLES'`, `'--schema, --schemas SCHEMA'`, `'--exclude-tables EXCLUDE_TABLES'`, `'--company COMPANY'`, `'--dry-run'`, `'--layer LAYER'`, `'--allow-ddl'` |
| **All** | `python3 sweep.py vsam run-all` | `'-h, --help'`, `'--workers WORKERS'`, `'--force-truncate'`, `'--tbl-col {headers,copybook}'`, `'--agile-mode {cpy,infer}'`, `'--bg'`, `'--tables TABLES'`, `'--schemas, --owners SCHEMAS'`, `'--exclude-tables EXCLUDE_TABLES'`, `'--company COMPANY'`, `'--dry-run'`, `'--layer LAYER'`, `'--allow-ddl'` |

---

### Universal Framework Operations

| Command | Available Flags |
| :--- | :--- |
| `python3 sweep.py --version` | `'-v, --version'` |
| `python3 sweep.py check` | `'--s3 S3'`, `'-h, --help'` |
| `python3 sweep.py status` | `'-h, --help'` |
| `python3 sweep.py monitor` | `'-w, --watch'`, `'--interval INTERVAL'`, `'--track {all,oracle,vsam}'`, `'--no-color'`, `'-h, --help'` |
| `python3 sweep.py logs` | `'-f, --follow'`, `'-n, --lines LINES'`, `'--track {oracle,vsam}'`, `'--file FILE'`, `'-h, --help'` |
| `python3 sweep.py stop` | `'--name NAME'`, `'--kill-db'`, `'--all-sessions'`, `'-h, --help'` |
| `python3 sweep.py run-all` | `'-h, --help'`, `'--track {oracle,vsam,all}'`, `'--workers WORKERS'`, `'--force-truncate'`, `'--tbl-col {headers,copybook}'`, `'--agile-mode {cpy,infer}'`, `'--bg'`, `'--tables TABLES'`, `'--schemas, --owners SCHEMAS'`, `'--exclude-tables EXCLUDE_TABLES'`, `'--company COMPANY'`, `'--dry-run'`, `'--layer LAYER'`, `'--allow-ddl'` |

---

## 2. Oracle Track Detailed Flag Specifications

### Step 01: Extract Metadata
* **Script:** `track_oracle/oracle_01_extract_mtd.py`
* **CLI:** `python3 sweep.py oracle extract`

| Flag | Type | Default | Description | Example |
| :--- | :--- | :--- | :--- | :--- |
| `-h, --help` | flag | - | Show help message and exit | `python3 sweep.py oracle extract -h` |
| `--file FILE` | string | `inputs/*.sql` | Specific master Oracle SQL dump file path | `--file track_oracle/inputs/master_dump.sql` |
| `--owners OWNERS`| string | all owners | Comma-separated Oracle schema owners to filter | `--owners BSS01001,BSS01104` |
| `--bg` | flag | false | Run as detached background daemon *(CLI only)* | `python3 sweep.py oracle extract --bg` |

---

### Step 02: S3 Inventory & Ordering
* **Script:** `track_oracle/oracle_02_inventory.py`
* **CLI:** `python3 sweep.py oracle inventory`

| Flag | Type | Default | Description | Example |
| :--- | :--- | :--- | :--- | :--- |
| `-h, --help` | flag | - | Show help message and exit | `python3 sweep.py oracle inventory -h` |
| `--s3 S3` | string | `ORACLE_S3_BUCKET` | S3 URI prefix to scan | `--s3 s3://my-bucket/prefix/` |
| `--owners OWNERS`| string | all owners | Comma-separated schema owners to filter | `--owners BSS01001` |
| `--tables TABLES`| string | all tables | Comma-separated table names to filter | `--tables BROKERACCOUNTDETAIL,SECURITY` |
| `--bg` | flag | false | Run as detached background daemon *(CLI only)* | `python3 sweep.py oracle inventory --bg` |

---

### Step 03: Pre-Flight Data Quality Gate
* **Script:** `track_oracle/oracle_03_type_gate.py`
* **CLI:** `python3 sweep.py oracle gate`

| Flag | Type | Default | Description | Example |
| :--- | :--- | :--- | :--- | :--- |
| `-h, --help` | flag | - | Show help message and exit | `python3 sweep.py oracle gate -h` |
| `--rows ROWS` | integer | `1000` | Number of uncompressed rows to sample per file | `--rows 2000` |
| `--tables TABLES`| string | all tables | Comma-separated table names to validate | `--tables BROKERACCOUNTDETAIL` |
| `--max-tables N` | integer | none | Limit total number of tables sampled | `--max-tables 10` |
| `--bg` | flag | false | Run as detached background daemon *(CLI only)* | `python3 sweep.py oracle gate --bg` |

---

### Step 04: Generate Target DDL
* **Script:** `track_oracle/oracle_04_generate_ddl.py`
* **CLI:** `python3 sweep.py oracle gen-ddl` *(alias: `ddl`)*

| Flag | Type | Default | Description | Example |
| :--- | :--- | :--- | :--- | :--- |
| `-h, --help` | flag | - | Show help message and exit | `python3 sweep.py oracle gen-ddl -h` |
| `--owners OWNERS`| string | all owners | Comma-separated owners to generate DDL for | `--owners BSS01001` |
| `--tables TABLES`| string | all tables | Comma-separated tables to generate DDL for | `--tables BROKERACCOUNTDETAIL` |
| `--bg` | flag | false | Run as detached background daemon *(CLI only)* | `python3 sweep.py oracle gen-ddl --bg` |

---

### Step 05: Apply DDL & Provision Target Tables
* **Script:** `track_oracle/oracle_05_apply_ddl.py`
* **CLI:** `python3 sweep.py oracle apply-ddl`

| Flag | Type | Default | Description | Example |
| :--- | :--- | :--- | :--- | :--- |
| `-h, --help` | flag | - | Show help message and exit | `python3 sweep.py oracle apply-ddl -h` |
| `--schemas SCHEMAS`| string | all schemas | Comma-separated target schemas to apply | `--schemas bss01001,bss01104` |
| `--skip-meta` | flag | false | Skip re-executing `sweep_meta.sql` | `--skip-meta` |
| `--bg` | flag | false | Run as detached background daemon *(CLI only)* | `python3 sweep.py oracle apply-ddl --bg` |

---

### Step 06: Multi-Worker Streaming Bulk Load
* **Script:** `track_oracle/oracle_06_load_data.py`
* **CLI:** `python3 sweep.py oracle load-data` *(alias: `load`)*

| Flag | Type | Default | Description | Example |
| :--- | :--- | :--- | :--- | :--- |
| `-h, --help` | flag | - | Show help message and exit | `python3 sweep.py oracle load-data -h` |
| `--workers WORKERS`| integer | `4` | Parallel ingestion workers | `--workers 8` |
| `--tables TABLES`| string | all tables | Comma-separated tables to load | `--tables BROKERACCOUNTDETAIL` |
| `--exclude-tables`| string | none | Comma-separated tables to exclude | `--exclude-tables AUDITLOG` |
| `--file S3_URI` | string | none | Ingest a single specific S3 file URI | `--file "s3://.../file.csv.gz"` |
| `--filename NAME`| string | none | Ingest a specific file by filename | `--filename "file.csv.gz"` |
| `--gate-pass` | flag | false | Load ONLY tables that passed Step 03 Gate | `--gate-pass` |
| `--limit-files N`| integer | all files | Limit total number of files loaded (testing) | `--limit-files 2` |
| `--max-size-mb MB`| float | none | Only load files with size <= MB | `--max-size-mb 100` |
| `--min-size-mb MB`| float | none | Only load files with size >= MB | `--min-size-mb 1000` |
| `--dry-run` | flag | false | List the files that would load without inserting to DB | `--dry-run` |
| `--reload` | flag | false | Load files again even when their S3 LastModified / ETag / size are unchanged since the last load (upsert on the key; a table without a key in Oracle is replaced) | `--reload` |
| `--max-rejects` | int | 0 | Oracle Step 06: fail and roll back a file when this many rows are rejected (NOT NULL / CHECK / bad value / FK / alternate-key conflict). `0` (default) = rejected rows never fail a file (default from `SWEEP_MAX_REJECTS`) | `--max-rejects 50` |
| `--fast-bulk` | flag | false | Oracle Step 06, the **Day 1** load (never on Day 2): direct COPY (no temp staging, no bad-row isolation: one bad row fails the file) into a BARE table - no key, foreign key, CHECK, index or user trigger, no FE column rules - empty or not (part files of one table); NOT NULL, identity BY DEFAULT and serial defaults are allowed. Registered as a full copy, the rows of the file come from the COPY itself (the target is never counted). Otherwise the staged path is used and the log names the object that forced it. Also loads smallest to largest instead of parent tables first | `--fast-bulk` |
| `--chunk-rows` | int | 1000000 | Oracle Step 06: records per chunk when a big file is staged (one transaction, staging tables emptied after each chunk, one delta sequence per file; bounds memory and sort work, NOT the disk use of TEMP staging - see `--staging`); `0` = never chunk (default from `SWEEP_CHUNK_ROWS`) | `--chunk-rows 1000000` |
| `--plain-insert` | flag | off | Oracle Step 06, delta batches (big keyed files): each batch is `INSERT ... ON CONFLICT DO NOTHING` sorted by partition key + primary key; only the clashing rows are probed and upserted (default from `SWEEP_PLAIN_INSERT`) | `--plain-insert` |
| `--skip-batches` | int | 0 | Oracle Step 06, delta batches: do not load the first N batches (committed by an earlier run); their rows are counted as `skipped` | `--skip-batches 3` |
| `--stop-after-batches` | int | 0 | Oracle Step 06, delta batches: stop after batch N (PARTIAL load, logged); `0` = all batches | `--stop-after-batches 3` |
| `--chunk-min-mb` | float | 256 | Oracle Step 06: only files at least this big (compressed size) are loaded in chunks (default from `SWEEP_CHUNK_MIN_MB`) | `--chunk-min-mb 100` |
| `--staging` | choice | auto | Oracle Step 06 / VSAM Step 07, `promote`, `chain`: where the big staging tables live: `temp` (TEMP tables, the instance's local disk), `cluster` (UNLOGGED tables in `sweep_stage`, the cluster volume) or `auto` (cluster for big work). Flag > env `SWEEP_STAGING` > default | `--staging cluster` |
| `--staging-min-mb` | float | 256 | The `auto` threshold: compressed MB of an S3 file (load; VSAM: sum of the group's files) or uncompressed MB of the source delta / table (promote). Env `SWEEP_STAGING_MIN_MB` | `--staging-min-mb 100` |
| `--agile-mode` | choice: `cpy`, `infer` | `cpy` (or `SWEEP_AGILE_MODE`) | VSAM Steps 02, 03, 04, `vsam run-all`, `run-all` - AGILETIC source company only. `cpy`: handled like every other company (columns, key, types from the copybook). `infer`: the copybook is ignored: columns = file headers, types inferred from the data, key = `korg_overrides` row or the unique column combination found in the data (applied as `AUTO_DISCOVERED(n)`; review it before Step 04). Steps 02-04 must use the same mode (Step 04 refuses a different one) | `python3 sweep.py vsam type-gate --agile-mode infer` |
| `--skip-load-obj` | flag | false | `vsam run-all`, `run-all`: skip VSAM Step 06 (primary keys): every VSAM table is loaded keyless | `python3 sweep.py vsam run-all --skip-load-obj` |
| `--trigger-mode` | choice | auto | Oracle Step 06: how triggers are switched off while loading: `replica` (session_replication_role, no lock), `disable` (ALTER TABLE DISABLE TRIGGER), `auto` | `--trigger-mode disable` |
| `--bg` | flag | false | Run as detached background daemon *(CLI only)* | `python3 sweep.py oracle load-data --bg` |

---

### Step 07: Post-Load Keys, Indexes, Foreign Keys & Triggers (table-level objects)
* **Script:** `track_oracle/oracle_07_load_objects.py`
* **CLI:** `python3 sweep.py oracle load-obj` *(alias: `post-load`)*

| Flag | Type | Default | Description | Example |
| :--- | :--- | :--- | :--- | :--- |
| `-h, --help` | flag | - | Show help message and exit | `python3 sweep.py oracle load-obj -h` |
| `--stage STAGE` | choice | `all` | Specific stage: `all`, `pk`, `alter`, `index`, `fk`, `validate`, `triggers` | `--stage pk` |
| `--schemas SCHEMAS`| string | all schemas | Comma-separated schemas to build objects for | `--schemas bss01001` |
| `--only-loaded` | flag | false | Only build objects for tables that have loaded data | `--only-loaded` |
| `--bg` | flag | false | Run as detached background daemon *(CLI only)* | `python3 sweep.py oracle load-obj --bg` |

---

### Step 08: End-to-End Parity Audit
* **Script:** `track_oracle/oracle_08_validate.py`
* **CLI:** `python3 sweep.py oracle validate` *(alias: `verify`)*

| Flag | Type | Default | Description | Example |
| :--- | :--- | :--- | :--- | :--- |
| `-h, --help` | flag | - | Show help message and exit | `python3 sweep.py oracle validate -h` |
| `--exact-counts` | flag | false | Execute live `COUNT(*)` queries on PostgreSQL | `--exact-counts` |
| `--tables TABLES`| string | all tables | Comma-separated tables to validate | `--tables BROKERACCOUNTDETAIL` |
| `--schemas SCHEMAS`| string | all schemas | Comma-separated schemas to validate | `--schemas bss01001,bss01104` |
| `--file FILE` | string | `inputs/*.sql` | Master Oracle SQL dump file | `--file track_oracle/inputs/master_dump.sql` |
| `--bg` | flag | false | Run as detached background daemon *(CLI only)* | `python3 sweep.py oracle validate --bg` |

---

## 3. VSAM Track Detailed Flag Specifications

### Step 01: Extract Copybook Metadata
* **Script:** `track_vsam/vsam_01_extract_copybooks.py`
* **CLI:** `python3 sweep.py vsam extract` *(alias: `extract-copybooks`)*

| Flag | Type | Default | Description | Example |
| :--- | :--- | :--- | :--- | :--- |
| `-h, --help` | flag | - | Show help message and exit | `python3 sweep.py vsam extract -h` |
| `--bg` | flag | false | Run as detached background daemon *(CLI only)* | `python3 sweep.py vsam extract --bg` |

---

### Step 02: S3 Discovery & Inventory Mapping
* **Script:** `track_vsam/vsam_02_inventory.py`
* **CLI:** `python3 sweep.py vsam inventory`

| Flag | Type | Default | Description | Example |
| :--- | :--- | :--- | :--- | :--- |
| `-h, --help` | flag | - | Show help message and exit | `python3 sweep.py vsam inventory -h` |
| `--s3 S3` | string | `VSAM_S3_BUCKET`| S3 prefix to discover flat files | `--s3 s3://my-bucket/vsam/` |
| `--company COMPANY`| string | all companies | Comma-separated company tokens to filter | `--company FDIC` |
| `--tbl-col MODE` | choice: `headers`, `copybook` | `headers` (or `VSAM_TBL_COL`) | Table column names: the S3 file headers, or the mapped copybook column names. Datatypes always come from the mapped copybook column. Stored in `vsam_02_column_map.csv` for Steps 03-07 | `--tbl-col copybook` |
| `--agile-mode MODE` | choice: `cpy`, `infer` | `cpy` (or `SWEEP_AGILE_MODE`) | AGILETIC source company only: `cpy` = like every other company, `infer` = copybook ignored, columns / types / key from the file. Same mode in Steps 02-04 | `--agile-mode infer` |
| `--bg` | flag | false | Run in background daemon *(CLI only)* | `python3 sweep.py vsam inventory --bg` |

---

### Step 03: Type Gate, PK Verification & Schema Column Detection
* **Script:** `track_vsam/vsam_03_type_gate.py`
* **CLI:** `python3 sweep.py vsam type-gate` *(alias: `gate`)*

| Flag | Type | Default | Description | Example |
| :--- | :--- | :--- | :--- | :--- |
| `-h, --help` | flag | - | Show help message and exit | `python3 sweep.py vsam type-gate -h` |
| `--workers WORKERS`| integer | `4` | Parallel profiling worker threads | `--workers 8` |
| `--rows N\|all` | integer or `all` | 1000 | Rows read per file (default: 1000, `all` reads every row; the old env variable `VSAM_ANALYZE_MAX_ROWS` is no longer used). Only the first N rows are checked, so a key unique there may still have later duplicates | `--rows 1000` |
| `--company COMPANY`| string | all companies | Comma-separated company tokens to filter | `--company FDIC` |
| `--agile-mode MODE` | choice: `cpy`, `infer` | `cpy` (or `SWEEP_AGILE_MODE`) | AGILETIC source company only: `cpy` = like every other company, `infer` = copybook ignored, columns / types / key from the file. Same mode in Steps 02-04 | `--agile-mode infer` |
| `--bg` | flag | false | Run in background daemon *(CLI only)* | `python3 sweep.py vsam type-gate --bg` |

---

### Step 04: Generate Target DDL (Tables + PK in gen_ddl)
* **Script:** `track_vsam/vsam_04_generate_ddl.py`
* **CLI:** `python3 sweep.py vsam gen-ddl` *(alias: `ddl`)*

| Flag | Type | Default | Description | Example |
| :--- | :--- | :--- | :--- | :--- |
| `-h, --help` | flag | - | Show help message and exit | `python3 sweep.py vsam gen-ddl -h` |
| `--company COMPANY`| string | all companies | Comma-separated company filter | `--company FDIC` |
| `--execute` | flag | false | Apply table DDL immediately to PostgreSQL | `--execute` |
| `--agile-mode MODE` | choice: `cpy`, `infer` | `cpy` (or `SWEEP_AGILE_MODE`) | AGILETIC source company only. Must be the mode Step 03 recorded, otherwise Step 04 stops (re-run Step 03). In `infer` the DDL uses the inferred columns / types and the AUTO_DISCOVERED key (`-- key source: AUTO_DISCOVERED(n)`) | `--agile-mode infer` |
| `--bg` | flag | false | Run in background daemon | `python3 sweep.py vsam gen-ddl --bg` |

---

### Step 05: Apply Table DDL & Provision Target Tables
* **Script:** `track_vsam/vsam_05_apply_ddl.py`
* **CLI:** `python3 sweep.py vsam apply-ddl`

| Flag | Type | Default | Description | Example |
| :--- | :--- | :--- | :--- | :--- |
| `-h, --help` | flag | - | Show help message and exit | `python3 sweep.py vsam apply-ddl -h` |
| `--skip-meta` | flag | false | Skip re-deploying `sweep_meta.sql` | `--skip-meta` |
| `--bg` | flag | false | Run in background daemon | `python3 sweep.py vsam apply-ddl --bg` |

---

### Step 06: Apply Primary Keys (`load-obj`, new in 7.60)
* **Script:** `track_vsam/vsam_06_load_obj.py`
* **CLI:** `python3 sweep.py vsam load-obj` *(alias: `apply-pk`)*

| Flag | Type | Default | Description | Example |
| :--- | :--- | :--- | :--- | :--- |
| `-h, --help` | flag | - | Show help message and exit | `python3 sweep.py vsam load-obj -h` |
| `--tables TABLES` | string | all keyed tables | Create the keys of these tables only | `--tables stg_achfile_v` |
| `--exclude TABLES` / `--exclude-tables TABLES` | string | none | Tables that stay keyless | `--exclude stg_notefile_v` |
| `--schemas SCHEMAS` | string | all | Schemas to touch | `--schemas bss01104` |
| `--dry-run` | flag | false | Check and list the keys that would be created | `--dry-run` |
| `--layer LAYER` | string | required | bronze (and the other layers; diamond needs `--allow-ddl`) | `--layer bronze` |
| `--bg` | flag | false | Run in background daemon | `--bg` |

Skip the step (`vsam run-all --skip-load-obj`, or simply do not run it) and every table stays keyless.

---

### Step 07: Schema-Segregated Streaming Ingestion & Dynamic Upsert (Merged Step)
* **Script:** `track_vsam/vsam_07_load_data.py`
* **CLI:** `python3 sweep.py vsam load-data` *(alias: `load`)*

| Flag | Type | Default | Description | Example |
| :--- | :--- | :--- | :--- | :--- |
| `-h, --help` | flag | - | Show help message and exit | `python3 sweep.py vsam load-data -h` |
| `--workers WORKERS`| integer | `4` | Parallel ingestion workers | `--workers 8` |
| `--company COMPANY`| string | all companies | Comma-separated company filter | `--company FDIC` |
| `--tables TABLES`| string | all tables | Comma-separated target tables to load | `--tables vsamkorg` |
| `--limit-files N`| integer | all files | Limit total number of files loaded (testing) | `--limit-files 2` |
| `--force-truncate` | flag | false | Tables without a PK are replaced by the newest snapshot automatically in a full run. In a PARTIAL run (`--company`, `--tables`, `--limit-files`) replacing a table that already has rows needs this flag, because other source files of the table may be missing | `--force-truncate` |
| `--reload` | flag | false | VSAM Step 07: load files again even when their S3 LastModified / ETag / size are unchanged | `--reload` |
| `--max-rejects` | int | 0 | VSAM Step 07: fail and roll back a file when this many rows are rejected (`BAD_VALUE`, `NOT_NULL`, `PK_BLANK`, `PK_SENTINEL`, `ALL_NULL`). `0` (default) = rejected rows never fail a file | `--max-rejects 25` |
| `--dry-run` | flag | false | List the files that would be loaded; no database changes | `--dry-run` |
| `--bg` | flag | false | Run in background daemon | `python3 sweep.py vsam load-data --bg` |

---

### Step 08: End-to-End Validation & Parity Audit
* **Script:** `track_vsam/vsam_08_validate.py`
* **CLI:** `python3 sweep.py vsam validate` *(alias: `verify`)*

| Flag | Type | Default | Description | Example |
| :--- | :--- | :--- | :--- | :--- |
| `-h, --help` | flag | - | Show help message and exit | `python3 sweep.py vsam validate -h` |
| `--exact-counts` | flag | false | Perform exact `COUNT(*)` queries on PostgreSQL | `--exact-counts` |
| `--tables TABLES`| string | all tables | Comma-separated tables to validate | `--tables vsamkorg` |
| `--schema SCHEMA` | string | all schemas | Validate only this schema | `--schema bss01001` |
| `--bg` | flag | false | Run in background daemon | `python3 sweep.py vsam validate --bg` |

---

## 4. Universal Framework Operations: Detailed Flag Specifications

### `python3 sweep.py check`
Pre-flight host environment, AWS S3, and RDS Aurora diagnostic check. Exits non-zero when `psql` is missing, credentials are absent, or the database connection fails.

| Flag | Type | Default | Description | Example |
| :--- | :--- | :--- | :--- | :--- |
| `-h, --help` | flag | - | Show help message and exit | `python3 sweep.py check -h` |
| `--s3 S3` | string | `ORACLE_S3_BUCKET`| Custom S3 bucket URI to test connectivity against | `python3 sweep.py check --s3 s3://my-bucket/` |

Since 8.01 `check` lists every setting as `[+] NAME ---- value  (default | settings file | shell)`; precedence flag > shell > settings file > default (see `docs/commands_oracle.md`).

---

### `python3 sweep.py monitor`
Live operational throughput and streaming ingestion dashboard.

| Flag | Type | Default | Description | Example |
| :--- | :--- | :--- | :--- | :--- |
| `-h, --help` | flag | - | Show help message and exit | `python3 sweep.py monitor -h` |
| `-w, --watch` | flag | false | Continuously refresh dashboard (Ctrl+C to exit) | `python3 sweep.py monitor -w` |
| `--interval SEC` | integer | `3` | Refresh interval in seconds when `--watch` is used | `python3 sweep.py monitor -w --interval 5` |
| `--track TRACK` | choice | `all` | Filter monitor to `all`, `oracle`, or `vsam` | `python3 sweep.py monitor --track vsam -w` |
| `--no-color` | flag | false | Disable ANSI colors in dashboard | `python3 sweep.py monitor --no-color` |

---

### `python3 sweep.py logs` *(alias: `log`)*
View or stream execution logs.

| Flag | Type | Default | Description | Example |
| :--- | :--- | :--- | :--- | :--- |
| `-h, --help` | flag | - | Show help message and exit | `python3 sweep.py logs -h` |
| `-f, --follow` | flag | false | Stream and follow live output | `python3 sweep.py logs -f` |
| `-n, --lines N` | integer | `40` | Number of lines to tail | `python3 sweep.py logs -n 100` |
| `--track TRACK` | choice | all | Filter logs to specific track (`oracle` or `vsam`) | `python3 sweep.py logs --track oracle -f` |
| `--file FILE` | string | latest active | Specific log file path to view | `python3 sweep.py logs --file track_oracle/logs/job.log -f` |

---

### `python3 sweep.py stop`
Terminate running background migration jobs cleanly: each registered PID is verified to be a SWEEP supervisor (a stale/re-used PID is never signalled), then the supervisor's whole process group (psql, aws, gzip children included) is terminated.

| Flag | Type | Default | Description | Example |
| :--- | :--- | :--- | :--- | :--- |
| `-h, --help` | flag | - | Show help message and exit | `python3 sweep.py stop -h` |
| `--name NAME` | string | all jobs | Specific background job name to terminate | `python3 sweep.py stop --name vsam_07_load_data` |
| `--kill-db` | flag | false | Also end the database sessions of the stopped jobs (each background job labels its sessions `sweep/<id>`). Loads started in a terminal or on another server are left alone. Jobs started before 8.34 have no label: a message says so | `python3 sweep.py stop --kill-db` |
| `--all-sessions` | flag | false | Also end **every** SWEEP session on the database server. Lists them first and asks you to type `END ALL SESSIONS`; without that nothing is stopped. Not available in the UI | `python3 sweep.py stop --all-sessions` |

---

### `python3 sweep.py run-all`
Automated end-to-end execution across tracks.

| Flag | Type | Default | Description | Example |
| :--- | :--- | :--- | :--- | :--- |
| `-h, --help` | flag | - | Show help message and exit | `python3 sweep.py run-all -h` |
| `--track TRACK` | choice | `all` | Track to execute: `oracle`, `vsam`, or `all` | `python3 sweep.py run-all --track oracle` |
| `--workers WORKERS`| integer | `4` | Parallel workers for ingestion steps | `python3 sweep.py run-all --workers 8` |
| `--force-truncate` | flag | false | Forwarded to the VSAM load step (see Step 06) | `python3 sweep.py run-all --force-truncate` |
| `--tbl-col MODE` | choice | `headers` | Forwarded to VSAM Step 02 | `python3 sweep.py run-all --tbl-col copybook` |
| `--bg` | flag | false | Run full pipeline as one detached background job (stops at the first failing step) | `python3 sweep.py run-all --track all --bg` |

---

## 5a. New in 6.0.0 and 6.1.0: targeting flags, layers, promote, chain, migrate, fe-ddl, validate, models

### Uniform targeting flags (every step)

| Flag | Meaning |
| :--- | :--- |
| `--tables a,b` | `SCHEMA.TABLE` or bare table name, case-insensitive |
| `--schemas s1,s2` | Schemas / owners (aliases `--owners` for Oracle steps, `--schema` for VSAM Step 08) |
| `--exclude-tables a,b` | Tables to leave out (same syntax as `--tables`) |
| `--file F` / `--filename F` | One S3 file (URI, key suffix or file name): Oracle 02, 03, 06; VSAM 02, 03, 06 |
| `--company C` | VSAM company tokens |
| `--copybook C` | VSAM Step 01 copybook files |
| `--dry-run` | Print what would be touched; write nothing |

Invalid selectors (unknown table / schema / file / company / copybook, unparseable value) end with a clear message and **exit code 2** before anything runs. See [targeting_and_outputs.md](targeting_and_outputs.md).

### Layer flags (steps that touch a database)

| Flag | Meaning |
| :--- | :--- |
| `--layer {bronze,silver,gold,diamond}` | **Required** (or `SWEEP_LAYER`, except for `diamond`, which must always be named with `--layer diamond`). Exit code 2 when missing, 3 when the connected database is not the layer's database |
| `--allow-ddl` | Allow a DDL step (Oracle 04 / 05 / 07, VSAM 04 / 05) on a layer with `allow_ddl=false` (gold, diamond); ignored elsewhere |
| `--full` (Oracle Step 06 / VSAM Step 07) | Do not capture the applied delta of this load: the promote hop copies the whole table |

### `python3 sweep.py promote | chain | migrate | layers`

| Command | Flags |
| :--- | :--- |
| `promote` | `--from L`, `--to L`, `--tables`, `--schemas` (alias `--owners`, `--schema`; 8.02), `--full`, `--dry-run`, `--workers N`, `--transport {auto,program,stream}`, `--status`, `--purge` (with `--layer L`: one layer; 8.38), `--limit N`, `--ignore-pending-fe`, `--ignore-model-status`, `--allow-ddl` (replay the DDL a data model ran in silver on gold / diamond) |
| `chain` | `--schemas` (8.02: one schema through every layer; limits the bronze loads too), `--until {bronze,silver,models,gold,diamond}`, `--skip-models`, `--models a,b`, `--force-models`, `--allow-ddl`, `--tracks oracle,vsam`, `--skip-load`, `--workers N`, `--transport`, `--tables`, `--dry-run` |
| `fe-ddl status` / `check` | `--layer L` (optional: all layers), `--allow-ddl` (check on diamond / gold) |
| `fe-ddl apply` | `--layer L` (required; silver, gold or diamond - bronze is refused), `--file F`, `--dry-run`, `--allow-data`, `--force`, `--allow-ddl` (required on diamond / gold) |
| `fe-ddl promote` | `--from L`, `--to L` (required; silver -> gold -> diamond), `--dry-run`, `--allow-data`, `--force`, `--allow-ddl` |
| `validate` | `--layer L` (required), `--tables a,b`, `--exact`, `--tracks oracle,vsam` (bronze only) |
| `models list` / `status` | - |
| `models run` | `--models a,b`, `--with-deps`, `--full`, `--force`, `--workers N`, `--dry-run`, `--skip-promote-check` |
| `monitor` | `-w`, `--interval S`, `--no-color`, `--track {all,oracle,vsam}`, `--layer L` |
| `migrate` | `--layer L` or `--all-layers`, `--dry-run` |
| `layers init-manifests` | `--force` |
| `layers scan-models` | `--models-dir PATH` (default `data_models/`) |
| `layers reconcile` | `--from L`, `--to L` (required), `--tables`, `--exact` |
| `layers check` | `--layer L` (default: all layers) |
| `layers add` (8.36) | `--name N`, `--database DB` (both required) |
| `layers remove` (8.36) | `--name N` (required) |
| `layers copy` (8.36) | `--from gold\|diamond`, `--to N` (both required), `--dry-run`, `--workers N`, `--replace`, `--confirm DB`, `--bg` |
| `layers cleanup-stage` | `--layer L` or `--all-layers` (required), `--dry-run`, `--lock-timeout 2s` |
| `layers reset-table` | `--tables S.T,...` (required), `--layers bronze` (default), `--reload`, `--dry-run`, `--allow-diamond` (alias `--allow-app`), `--confirm S.T,...` |
| `oracle load-rejects` / `vsam load-rejects` | `--layer bronze`, `--tables S.T,...` (required), `--schemas`, `--reason R1,R2`, `--dry-run`, `--bg` |

Details: [layers_and_promote.md](layers_and_promote.md).

### Additional environment variables

| Variable | Description | Default |
| :--- | :--- | :--- |
| `SWEEP_LAYER` | Layer for steps without `--layer` (never selects `diamond`) | unset |
| `SWEEP_LAYERS_FILE` | Alternative layer profile file | `sweep_layers.json` |
| `SWEEP_DELTA_RETENTION_DAYS` | Days a delta table is kept after every layer applied it (`promote --purge`) | `14` |
| `SWEEP_AGILE_MODE` | `cpy` or `infer`: the default of `--agile-mode` (AGILETIC source company only) | `cpy` |
| `SWEEP_STAGING` | `auto`, `cluster` or `temp`: where big staging tables live (see `--staging`) | `auto` |
| `SWEEP_STAGING_MIN_MB` | The `auto` staging threshold in MB | `256` |
| `SWEEP_ALT_KEY_TEMP_LIMIT_GB` | Oracle Step 06: cap (GB) on temporary files while the key and foreign key checks of a load run (`0` = no cap; skipped when the account may not set `temp_file_limit`) | `100` |
| `SWEEP_PROMOTE_TRANSPORT` | `program`, `stream` or `auto` | `auto` |
| `SWEEP_PROMOTE_DEBUG_DIR` | Keep the generated apply script and its output of every promote step in this folder | unset |
| `SWEEP_MERGE_LOCK_TIMEOUT` | Seconds a merge waits for the lock of an output file | `60` |
| `SWEEP_FE_DDL_DIR` | Folder of the FE files (`FE<number>_<description>.sql`) | `fe_ddl/` |
| `SWEEP_LOADER_TAG` | Set by the loaders (`dcc_migration`) for their worker processes: every psql session then runs with `-c sweep.loader=<tag>` (audit columns, see [audit_columns.md](audit_columns.md)); not meant to be set by hand | unset |
| `SWEEP_MODELS_DIR` | Folder of the data models (`config/`, `work/`, `logs/` live below it) | `data_models/` |
| `SWEEP_MODEL_TIMEOUT` | Seconds a data model may run (a header `timeout` wins); the process group is killed on expiry | `21600` |
| `SWEEP_MODEL_PGUSER` / `SWEEP_MODEL_PGPASSWORD` | Optional account of the silver database used by the models instead of the layer's (set in `settings/sweep_settings.env`) | unset |

---

## 5. Environment Variables (`settings/sweep_settings.env`)

All parameters can be set in `settings/sweep_settings.env`, the one settings file of all layers (copy `settings/sweep_settings.env.sample`; since 8.35).
**Order:** for the PostgreSQL connection (`PG*`) and the database names the file wins over your shell, so a forgotten `export` cannot send a job to another server; `PGPASSWORD` may stay empty in the file and come from the shell or `~/.pgpass`. For every other variable the shell wins, so `VAR=value python3 sweep.py ...` always works; a job, the UI at its start and `sweep.py check` name the variables whose shell value overrides a different value of the file (names only).
`settings/sweep_settings.env` is git-ignored; never commit it.

`PGDATABASE_1` = bronze, `PGDATABASE_2` = silver, `PGDATABASE_3` = gold, `PGDATABASE_4` = diamond. There is no default. Commands without `--layer` (for example `check`) use bronze. `AWS_*` and the S3 buckets are used by bronze only.

| Variable | Description | Example / Default |
| :--- | :--- | :--- |
| `PGHOST` | Target Aurora PostgreSQL host address | `aurora-cluster.xyz.us-east-2.rds.amazonaws.com` |
| `PGPORT` | Target PostgreSQL port | `5432` |
| `PGDATABASE` | Target database name | `sweep` |
| `PGUSER` | Target database master user | `postgres` |
| `PGPASSWORD` | Target database password. Optional if `~/.pgpass`, `PGPASSFILE` or `PGSERVICE` is configured | `secret_password` |
| `PGSSLMODE` | PostgreSQL SSL connection mode | `prefer` (or `require`) |
| `SWEEP_ALLOW_NO_PASSWORD` | Set to `1` for trust / peer authentication (no password, no `.pgpass`) | unset |
| `SWEEP_PSQL_TIMEOUT` | Timeout in seconds for every `psql` call (queries, DDL files); the statements of `load-obj` have no limit (8.39) | `7200` |
| `SWEEP_FILE_RETRIES` | Automatic file retry (7.4.4), Oracle Step 06 and VSAM Step 07: a file that fails on a stream error or a lost connection (S3 download reset, `connection to server was lost`, `terminating connection`, `unexpected end of file`, ...) is reloaded from the start up to this many times; `0` = no retry. Data errors (rejected rows, constraint violations, row-count mismatches) are never retried. The failed attempt's transaction rolled back, so a retry is safe | `2` |
| `SWEEP_FILE_RETRY_PAUSE` | Seconds before the first retry; doubled after every try (30, 60, ...) | `30` |
| `SWEEP_LOAD_TIMEOUT` | Timeout in seconds for one file load (`\copy` pipeline); `0` = NO limit (default since 7.4.3: a single file takes as long as it needs). Set it in `settings/sweep_settings.env` to cap a file; the load and its S3/gzip children are killed on expiry. Listed in the `.sample` | `0` |
| `SWEEP_HEAD_THREADS` | Parallel S3 `HEAD` requests used to compare LastModified / ETag / size of already-loaded files before a load | `16` |
| `SWEEP_CONNECT_RETRIES` | Retries (exponential backoff) for connection-establishment failures only; statements that actually ran are never retried | `3` |
| `AWS_DEFAULT_REGION` | AWS Region for S3 buckets | `us-east-2` |
| `ORACLE_S3_BUCKET` | S3 URI for Oracle track flat files | `s3://your-migration-bucket/oracle-migration-qa/` |
| `VSAM_S3_BUCKET` | S3 URI for VSAM track flat files | `s3://your-migration-bucket/vsam-migration-qa/` |
| `ORACLE_WORKERS` / `SWEEP_WORKERS` / `VSAM_WORKERS` | Default worker threads (first one set wins, in that order) | `4` |
| `VSAM_DELIM` / `VSAM_QUOTE` / `VSAM_ENCODING` | Delimiter / quoting / encoding handling for VSAM files | `auto` |
| `VSAM_TBL_COL` | Default for `--tbl-col`: `headers` (S3 file headers) or `copybook` (copybook column names) | `headers` |
| `VSAM_MAP_ACCEPT` / `VSAM_MAP_MIN` | Column-mapping thresholds: scores >= ACCEPT are ACCEPTED, >= MIN are REVIEW, below MIN UNMAPPED | `0.70` / `0.35` |
| `VSAM_COMMON_SCHEMA_CASE` | Case of the shared fallback schema name | `lower` |
| `VSAM_FOLDERS` | Comma-separated S3/local folders to scan (overrides discovery) | unset |
| `VSAM_BASE` | Local directory scanned for VSAM files when not using S3 | repository root |
| `VSAM_COPYBOOK_DIR` | Directory holding the COBOL copybooks | `track_vsam/inputs/copybooks` |
| `VSAM_MASTER_MAPPING` / `VSAM_MASTER_OVERRIDES` | Paths of the mapping / override workbooks | `track_vsam/inputs/vsam_master_mapping.xlsx` / `vsam_master_overrides.xlsx` |
| `PSQL` | `psql` executable to use | `psql` |
| `NO_COLOR` | Disable ANSI colours in the dashboard | unset |

> The sample and the UI list the usual variables. The others are optional: add the line yourself when you need one.

