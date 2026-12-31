# SWEEP Migration Framework - Complete CLI Flags Reference

Flags of all commands and all settings of the **SWEEP Unified Data Migration Framework** across both **Oracle** and **VSAM** tracks.

Steps can be invoked in two ways:
1. **Via Master CLI**: `python3 sweep.py <track> <command> [flags]` *(Recommended: includes `--bg` daemon management, logging, and unified environment configuration)*
2. **As standalone modules** from the repository root: `python3 -m track_<track>.<script> [flags]` (for example `python3 -m track_oracle.oracle_06_load_data --workers 4`). The `--bg` flag is only honoured by `sweep.py`. Running the file path directly (`python3 track_oracle/oracle_06_load_data.py`) is not supported because the steps use package imports; alternatively run `pip install -e .` once.

Every step exits with **status 0 on success and non-zero on failure**, so shell scripts, CI and `run-all` can rely on the exit code. `-h` / `--help` works on every command and is not listed below. `--bg` starts the command as a background job (`status`, `monitor`, `logs`, `stop`).

---

## 1. Quick Flag Reference Matrix

### Oracle Migration Track (8 Steps)

| Step | Module / Command | Flags |
| :---: | :--- | :--- |
| **01** | `track_oracle.oracle_01_extract_mtd`<br>`python3 sweep.py oracle extract` | `--tables TABLES`, `--owners, --schemas SCHEMAS`, `--exclude-tables EXCLUDE_TABLES`, `--file FILE`, `--dry-run`, `--bg` |
| **02** | `track_oracle.oracle_02_inventory`<br>`python3 sweep.py oracle inventory` | `--s3 S3`, `--tables TABLES`, `--owners, --schemas SCHEMAS`, `--exclude-tables EXCLUDE_TABLES`, `--file FILE`, `--filename FILENAME`, `--dry-run`, `--bg` |
| **03** | `track_oracle.oracle_03_type_gate`<br>`python3 sweep.py oracle gate` | `--rows ROWS`, `--max-tables MAX_TABLES`, `--tables TABLES`, `--owners, --schemas SCHEMAS`, `--exclude-tables EXCLUDE_TABLES`, `--file FILE`, `--filename FILENAME`, `--dry-run`, `--bg` |
| **04** | `track_oracle.oracle_04_generate_ddl`<br>`python3 sweep.py oracle gen-ddl`<br>(alias `ddl`) | `--tables TABLES`, `--owners, --schemas SCHEMAS`, `--exclude-tables EXCLUDE_TABLES`, `--dry-run`, `--layer LAYER`, `--bg` |
| **05** | `track_oracle.oracle_05_apply_ddl`<br>`python3 sweep.py oracle apply-ddl` | `--skip-meta`, `--tables TABLES`, `--schemas, --owners SCHEMAS`, `--exclude-tables EXCLUDE_TABLES`, `--dry-run`, `--layer LAYER`, `--bg` |
| **06** | `track_oracle.oracle_06_load_data`<br>`python3 sweep.py oracle load-data`<br>(alias `load`) | `--workers WORKERS`, `--gate-pass`, `--limit-files LIMIT_FILES`, `--max-size-mb MAX_SIZE_MB`, `--min-size-mb MIN_SIZE_MB`, `--reload`, `--max-rejects MAX_REJECTS`, `--fast-bulk`, `--chunk-rows CHUNK_ROWS`, `--chunk-min-mb CHUNK_MIN_MB`, `--staging {auto,cluster,temp}`, `--staging-min-mb STAGING_MIN_MB`, `--plain-insert`, `--skip-batches N`, `--stop-after-batches N`, `--full`, `--trigger-mode {auto,replica,disable}`, `--tables TABLES`, `--owners, --schemas SCHEMAS`, `--exclude-tables EXCLUDE_TABLES`, `--file FILE`, `--filename FILENAME`, `--dry-run`, `--layer LAYER`, `--bg` |
| **-** | `python3 sweep.py oracle load-rejects` | `--reason REASON`, `--tables TABLES` (required), `--schemas SCHEMAS`, `--dry-run`, `--layer LAYER`, `--bg` |
| **07** | `track_oracle.oracle_07_load_objects`<br>`python3 sweep.py oracle load-obj`<br>(alias `post-load`) | `--stage {all,pk,alter,index,fk,validate,views,triggers}`, `--only-loaded`, `--tables TABLES`, `--schemas, --owners SCHEMAS`, `--exclude-tables EXCLUDE_TABLES`, `--dry-run`, `--layer LAYER`, `--bg` |
| **08** | `track_oracle.oracle_08_validate`<br>`python3 sweep.py oracle validate`<br>(alias `verify`) | `--exact-counts`, `--tables TABLES`, `--schemas, --owners SCHEMAS`, `--exclude-tables EXCLUDE_TABLES`, `--file FILE`, `--dry-run`, `--layer LAYER`, `--bg` |
| **All** | `python3 sweep.py oracle run-all` | `--workers WORKERS`, `--tables TABLES`, `--owners, --schemas SCHEMAS`, `--exclude-tables EXCLUDE_TABLES`, `--dry-run`, `--layer LAYER`, `--bg` |

---

### VSAM Migration Track (8 Steps)

| Step | Module / Command | Flags |
| :---: | :--- | :--- |
| **01** | `track_vsam.vsam_01_extract_copybooks`<br>`python3 sweep.py vsam extract`<br>(alias `extract-copybooks`) | `--copybook COPYBOOK`, `--dry-run`, `--bg` |
| **02** | `track_vsam.vsam_02_inventory`<br>`python3 sweep.py vsam inventory` | `--s3 S3`, `--tbl-col {headers,copybook}`, `--agile-mode {cpy,infer}`, `--tables TABLES`, `--schemas, --owners SCHEMAS`, `--exclude-tables EXCLUDE_TABLES`, `--file FILE`, `--filename FILENAME`, `--company COMPANY`, `--dry-run`, `--bg` |
| **03** | `track_vsam.vsam_03_type_gate`<br>`python3 sweep.py vsam type-gate`<br>(alias `gate`) | `--workers WORKERS`, `--rows N\|all`, `--agile-mode {cpy,infer}`, `--tables TABLES`, `--schemas, --owners SCHEMAS`, `--exclude-tables EXCLUDE_TABLES`, `--file FILE`, `--filename FILENAME`, `--company COMPANY`, `--dry-run`, `--bg` |
| **04** | `track_vsam.vsam_04_generate_ddl`<br>`python3 sweep.py vsam gen-ddl`<br>(alias `ddl`) | `--execute`, `--agile-mode {cpy,infer}`, `--tables TABLES`, `--schemas, --owners SCHEMAS`, `--exclude-tables EXCLUDE_TABLES`, `--company COMPANY`, `--dry-run`, `--layer LAYER`, `--bg` |
| **05** | `track_vsam.vsam_05_apply_ddl`<br>`python3 sweep.py vsam apply-ddl` | `--skip-meta`, `--tables TABLES`, `--schemas, --owners SCHEMAS`, `--exclude-tables EXCLUDE_TABLES`, `--dry-run`, `--layer LAYER`, `--bg` |
| **06** | `track_vsam.vsam_06_load_obj`<br>`python3 sweep.py vsam load-obj`<br>(alias `apply-obj`, `apply-pk`) | `--exclude EXCLUDE_TABLES`, `--tables TABLES`, `--schemas, --owners, --schema SCHEMAS`, `--exclude-tables EXCLUDE_TABLES`, `--dry-run`, `--layer LAYER`, `--bg` |
| **07** | `track_vsam.vsam_07_load_data`<br>`python3 sweep.py vsam load-data`<br>(alias `load`) | `--workers WORKERS`, `--limit-files LIMIT_FILES`, `--force-truncate`, `--reload`, `--full`, `--max-rejects MAX_REJECTS`, `--staging {auto,cluster,temp}`, `--staging-min-mb STAGING_MIN_MB`, `--tables TABLES`, `--schemas, --owners SCHEMAS`, `--exclude-tables EXCLUDE_TABLES`, `--file FILE`, `--filename FILENAME`, `--company COMPANY`, `--dry-run`, `--layer LAYER`, `--bg` |
| **-** | `python3 sweep.py vsam load-rejects` | `--reason REASON`, `--tables TABLES` (required), `--schemas SCHEMAS`, `--dry-run`, `--layer LAYER`, `--bg` |
| **08** | `track_vsam.vsam_08_validate`<br>`python3 sweep.py vsam validate`<br>(alias `verify`) | `--exact-counts`, `--tables TABLES`, `--schemas, --schema SCHEMAS`, `--exclude-tables EXCLUDE_TABLES`, `--company COMPANY`, `--dry-run`, `--layer LAYER`, `--bg` |
| **All** | `python3 sweep.py vsam run-all` | `--workers WORKERS`, `--force-truncate`, `--agile-mode {cpy,infer}`, `--skip-load-obj, --skip-apply-obj`, `--tbl-col {headers,copybook}`, `--rows N\|all`, `--tables TABLES`, `--schemas, --owners SCHEMAS`, `--exclude-tables EXCLUDE_TABLES`, `--company COMPANY`, `--dry-run`, `--layer LAYER`, `--bg` |

The old command `vsam load-objects` (alias `post-load`) runs Step 07.

---

### Universal Framework Operations

| Command | Flags |
| :--- | :--- |
| `python3 sweep.py --version` | `-v, --version` |
| `python3 sweep.py check` | `--s3 S3` |
| `python3 sweep.py status` | - |
| `python3 sweep.py monitor` | `-w, --watch`, `--interval INTERVAL`, `--no-color`, `--track {all,oracle,vsam}`, `--layer LAYER` |
| `python3 sweep.py logs` (alias `log`) | `-n, --lines LINES`, `-f, --follow`, `--track {oracle,vsam}`, `--file FILE` |
| `python3 sweep.py stop` | `--name NAME`, `--kill-db`, `--all-sessions` |
| `python3 sweep.py run-all` | `--track {oracle,vsam,all}`, `--workers WORKERS`, `--force-truncate`, `--agile-mode {cpy,infer}`, `--skip-load-obj, --skip-apply-obj`, `--tbl-col {headers,copybook}`, `--rows N\|all`, `--tables TABLES`, `--schemas, --owners SCHEMAS`, `--exclude-tables EXCLUDE_TABLES`, `--company COMPANY`, `--dry-run`, `--layer LAYER`, `--bg` |
| `python3 sweep.py promote`, `chain`, `migrate`, `fe-ddl`, `models`, `validate`, `layers` | see [section 6](#6-layers-promote-fe-files-models) |

---

## 2. Oracle Track Detailed Flag Specifications

The tables below explain the flags that are special to a step. The flags `--tables`, `--schemas` / `--owners`, `--exclude-tables`, `--file`, `--filename`, `--company`, `--copybook`, `--dry-run` and `--layer` mean the same everywhere, see [section 6](#6-layers-promote-fe-files-models).

### Step 01: Extract Metadata
* **Script:** `track_oracle/oracle_01_extract_mtd.py`
* **CLI:** `python3 sweep.py oracle extract`

| Flag | Type | Default | Description | Example |
| :--- | :--- | :--- | :--- | :--- |
| `--file FILE` | string | the dump in `track_oracle/inputs/` | Specific master Oracle SQL dump file path | `--file track_oracle/inputs/oracle_master_ddl.sql` |
| `--owners OWNERS`| string | all owners | Comma-separated Oracle schema owners to filter | `--owners BSS01001,BSS01104` |
| `--bg` | flag | false | Run as detached background daemon *(CLI only)* | `python3 sweep.py oracle extract --bg` |

---

### Step 02: S3 Inventory
* **Script:** `track_oracle/oracle_02_inventory.py`
* **CLI:** `python3 sweep.py oracle inventory`

| Flag | Type | Default | Description | Example |
| :--- | :--- | :--- | :--- | :--- |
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
| `--owners OWNERS`| string | all owners | Comma-separated owners to generate DDL for | `--owners BSS01001` |
| `--tables TABLES`| string | all tables | Comma-separated tables to generate DDL for | `--tables BROKERACCOUNTDETAIL` |
| `--bg` | flag | false | Run as detached background daemon *(CLI only)* | `python3 sweep.py oracle gen-ddl --bg` |

---

### Step 05: Apply DDL & Provision Target Tables
* **Script:** `track_oracle/oracle_05_apply_ddl.py`
* **CLI:** `python3 sweep.py oracle apply-ddl`

| Flag | Type | Default | Description | Example |
| :--- | :--- | :--- | :--- | :--- |
| `--schemas SCHEMAS`| string | all schemas | Comma-separated target schemas to apply | `--schemas bss01001,bss01104` |
| `--skip-meta` | flag | false | Skip re-executing `sweep_meta.sql` | `--skip-meta` |
| `--bg` | flag | false | Run as detached background daemon *(CLI only)* | `python3 sweep.py oracle apply-ddl --bg` |

---

### Step 06: Multi-Worker Streaming Bulk Load
* **Script:** `track_oracle/oracle_06_load_data.py`
* **CLI:** `python3 sweep.py oracle load-data` *(alias: `load`)*

| Flag | Type | Default | Description | Example |
| :--- | :--- | :--- | :--- | :--- |
| `--workers WORKERS`| integer | `4` | Parallel ingestion workers | `--workers 8` |
| `--tables TABLES`| string | all tables | Comma-separated tables to load | `--tables BROKERACCOUNTDETAIL` |
| `--exclude-tables`| string | none | Comma-separated tables to exclude | `--exclude-tables AUDITLOG` |
| `--file FILE` | string | none | Ingest a single specific S3 file URI | `--file "s3://.../file.csv.gz"` |
| `--filename NAME`| string | none | Ingest a specific file by filename | `--filename "file.csv.gz"` |
| `--gate-pass` | flag | false | Load ONLY tables that passed Step 03 Gate | `--gate-pass` |
| `--limit-files N`| integer | all files | Limit total number of files loaded (testing) | `--limit-files 2` |
| `--max-size-mb MB`| float | none | Only load files with size <= MB | `--max-size-mb 100` |
| `--min-size-mb MB`| float | none | Only load files with size >= MB | `--min-size-mb 1000` |
| `--dry-run` | flag | false | List the files that would load without inserting to DB | `--dry-run` |
| `--reload` | flag | false | Load files again even when their S3 LastModified / ETag / size are unchanged since the last load (upsert on the key; a table without a key in Oracle is replaced) | `--reload` |
| `--max-rejects` | int | 0 | Oracle Step 06: fail and roll back a file when this many rows are rejected (NOT NULL / CHECK / bad value / FK / alternate-key conflict). `0` (default) = rejected rows never fail a file (default from `SWEEP_MAX_REJECTS`) | `--max-rejects 50` |
| `--fast-bulk` | flag | false | Oracle Step 06, the **Day 1** load (never on Day 2): direct COPY (no temp staging, no bad-row isolation: one bad row fails the file) into a BARE table - no key, foreign key, CHECK, index or user trigger, no FE column rules - empty or not (part files of one table); NOT NULL, identity BY DEFAULT and serial defaults are allowed. Registered as a full copy, the rows of the file come from the COPY itself (the target is never counted). Otherwise the staged path is used and the log names the object that forced it. Small tables come first instead of parent tables | `--fast-bulk` |
| `--chunk-rows` | int | 1000000 | Oracle Step 06: records per chunk when a big file is staged (one transaction, staging tables emptied after each chunk, one delta sequence per file; bounds memory and sort work, NOT the disk use of TEMP staging - see `--staging`); `0` = never chunk (default from `SWEEP_CHUNK_ROWS`) | `--chunk-rows 1000000` |
| `--plain-insert` | flag | off | Oracle Step 06, delta batches (big keyed files): each batch is `INSERT ... ON CONFLICT DO NOTHING` sorted by partition key + primary key; only the clashing rows are probed and upserted (default from `SWEEP_PLAIN_INSERT`) | `--plain-insert` |
| `--skip-batches` | int | 0 | Oracle Step 06, delta batches: do not load the first N batches (committed by an earlier run); their rows are counted as `skipped` | `--skip-batches 3` |
| `--stop-after-batches` | int | 0 | Oracle Step 06, delta batches: stop after batch N (PARTIAL load, logged); `0` = all batches | `--stop-after-batches 3` |
| `--chunk-min-mb` | float | 256 | Oracle Step 06: only files at least this big (compressed size) are loaded in chunks (default from `SWEEP_CHUNK_MIN_MB`) | `--chunk-min-mb 100` |
| `--staging` | choice | auto | Oracle Step 06 / VSAM Step 07, `promote`, `chain`: where the big staging tables live: `temp` (TEMP tables, the instance's local disk), `cluster` (UNLOGGED tables in `sweep_stage`, the cluster volume) or `auto` (cluster for big work). Flag > env `SWEEP_STAGING` > default | `--staging cluster` |
| `--staging-min-mb` | float | 256 | The `auto` threshold: compressed MB of an S3 file (load; VSAM: sum of the group's files) or uncompressed MB of the source delta / table (promote). Env `SWEEP_STAGING_MIN_MB` | `--staging-min-mb 100` |
| `--full` | flag | false | Do not capture the applied delta: the next promote copies the whole table | `--full` |
| `--trigger-mode` | choice | auto | Oracle Step 06: how triggers are switched off while loading: `replica` (session_replication_role, no lock), `disable` (ALTER TABLE DISABLE TRIGGER), `auto` | `--trigger-mode disable` |
| `--bg` | flag | false | Run as detached background daemon *(CLI only)* | `python3 sweep.py oracle load-data --bg` |

---

### Load the rejected rows again (`load-rejects`)
* **CLI:** `python3 sweep.py oracle load-rejects` and `python3 sweep.py vsam load-rejects`

| Flag | Type | Default | Description | Example |
| :--- | :--- | :--- | :--- | :--- |
| `--tables TABLES` | string | required | Tables whose rejected rows are loaded again | `--tables bss01001.account` |
| `--schemas SCHEMAS` | string | all | Only these schemas | `--schemas bss01001` |
| `--reason REASONS` | string | every reason that can be loaded again | Comma-separated reject reasons | `--reason BAD_VALUE,NOT_NULL` |
| `--dry-run` | flag | false | Does the whole load and rolls it back: shows how many rows would load | `--dry-run` |
| `--layer LAYER` | string | required | Only `bronze` | `--layer bronze` |

---

### Step 07: Post-Load Keys, Indexes, Foreign Keys & Triggers (table-level objects)
* **Script:** `track_oracle/oracle_07_load_objects.py`
* **CLI:** `python3 sweep.py oracle load-obj` *(alias: `post-load`)*

| Flag | Type | Default | Description | Example |
| :--- | :--- | :--- | :--- | :--- |
| `--stage STAGE` | choice | `all` | `all`, `pk` (primary and unique keys), `alter` (checks, NOT NULL), `index`, `fk` (foreign keys, not validated yet), `validate` (validates them), `triggers`, `views` (views and sequences of the dump). Views are left out when `--tables` is given | `--stage pk` |
| `--schemas SCHEMAS`| string | all schemas | Comma-separated schemas to build objects for | `--schemas bss01001` |
| `--only-loaded` | flag | false | Only build objects for tables that have loaded data | `--only-loaded` |
| `--bg` | flag | false | Run as detached background daemon *(CLI only)* | `python3 sweep.py oracle load-obj --bg` |

---

### Step 08: End-to-End Parity Audit
* **Script:** `track_oracle/oracle_08_validate.py`
* **CLI:** `python3 sweep.py oracle validate` *(alias: `verify`)*

| Flag | Type | Default | Description | Example |
| :--- | :--- | :--- | :--- | :--- |
| `--exact-counts` | flag | false | Execute live `COUNT(*)` queries on PostgreSQL | `--exact-counts` |
| `--tables TABLES`| string | all tables | Comma-separated tables to validate | `--tables BROKERACCOUNTDETAIL` |
| `--schemas SCHEMAS`| string | all schemas | Comma-separated schemas to validate | `--schemas bss01001,bss01104` |
| `--file FILE` | string | the dump in `track_oracle/inputs/` | Master Oracle SQL dump file | `--file track_oracle/inputs/oracle_master_ddl.sql` |
| `--bg` | flag | false | Run as detached background daemon *(CLI only)* | `python3 sweep.py oracle validate --bg` |

---

## 3. VSAM Track Detailed Flag Specifications

The tables below explain the flags that are special to a step. The flags `--tables`, `--schemas` / `--owners`, `--exclude-tables`, `--file`, `--filename`, `--company`, `--copybook`, `--dry-run` and `--layer` mean the same everywhere, see [section 6](#6-layers-promote-fe-files-models).

### Step 01: Extract Copybook Metadata
* **Script:** `track_vsam/vsam_01_extract_copybooks.py`
* **CLI:** `python3 sweep.py vsam extract` *(alias: `extract-copybooks`)*

| Flag | Type | Default | Description | Example |
| :--- | :--- | :--- | :--- | :--- |
| `--copybook COPYBOOK` | string | all copybooks | Only these copybook files (name with or without extension) | `--copybook ACHFILE` |
| `--bg` | flag | false | Run as detached background daemon *(CLI only)* | `python3 sweep.py vsam extract --bg` |

---

### Step 02: S3 Discovery & Inventory Mapping
* **Script:** `track_vsam/vsam_02_inventory.py`
* **CLI:** `python3 sweep.py vsam inventory`

| Flag | Type | Default | Description | Example |
| :--- | :--- | :--- | :--- | :--- |
| `--s3 S3` | string | `VSAM_S3_BUCKET`| S3 prefix to discover flat files | `--s3 s3://my-bucket/vsam/` |
| `--company COMPANY`| string | all companies | Comma-separated company tokens to filter | `--company FDIC` |
| `--tbl-col MODE` | choice: `headers`, `copybook` | `headers` (or `VSAM_TBL_COL`) | Table column names: the S3 file headers, or the mapped copybook column names. Datatypes always come from the mapped copybook column. Stored in `vsam_02_column_map.csv` for Steps 03, 04, 07 and 08 | `--tbl-col copybook` |
| `--agile-mode MODE` | choice: `cpy`, `infer` | `cpy` (or `SWEEP_AGILE_MODE`) | AGILETIC source company only: `cpy` = like every other company, `infer` = copybook ignored, columns / types / key from the file. Same mode in Steps 02-04 | `--agile-mode infer` |
| `--bg` | flag | false | Run in background daemon *(CLI only)* | `python3 sweep.py vsam inventory --bg` |

---

### Step 03: Type Gate, PK Verification & Schema Column Detection
* **Script:** `track_vsam/vsam_03_type_gate.py`
* **CLI:** `python3 sweep.py vsam type-gate` *(alias: `gate`)*

| Flag | Type | Default | Description | Example |
| :--- | :--- | :--- | :--- | :--- |
| `--workers WORKERS`| integer | `4` | Parallel profiling worker threads | `--workers 8` |
| `--rows N\|all` | integer or `all` | 1000 | Rows read per file (`all` reads every row). Only the first N rows are checked, so a key unique there may still have later duplicates | `--rows 1000` |
| `--company COMPANY`| string | all companies | Comma-separated company tokens to filter | `--company FDIC` |
| `--agile-mode MODE` | choice: `cpy`, `infer` | `cpy` (or `SWEEP_AGILE_MODE`) | AGILETIC source company only: `cpy` = like every other company, `infer` = copybook ignored, columns / types / key from the file. Same mode in Steps 02-04 | `--agile-mode infer` |
| `--bg` | flag | false | Run in background daemon *(CLI only)* | `python3 sweep.py vsam type-gate --bg` |

---

### Step 04: Generate Target DDL (Tables + PK in gen_ddl)
* **Script:** `track_vsam/vsam_04_generate_ddl.py`
* **CLI:** `python3 sweep.py vsam gen-ddl` *(alias: `ddl`)*

| Flag | Type | Default | Description | Example |
| :--- | :--- | :--- | :--- | :--- |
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
| `--skip-meta` | flag | false | Skip re-deploying `sweep_meta.sql` | `--skip-meta` |
| `--bg` | flag | false | Run in background daemon | `python3 sweep.py vsam apply-ddl --bg` |

---

### Step 06: Apply Primary Keys (`load-obj`)
* **Script:** `track_vsam/vsam_06_load_obj.py`
* **CLI:** `python3 sweep.py vsam load-obj` *(aliases: `apply-obj`, `apply-pk`)*

| Flag | Type | Default | Description | Example |
| :--- | :--- | :--- | :--- | :--- |
| `--tables TABLES` | string | all keyed tables | Create the keys of these tables only | `--tables stg_achfile_v` |
| `--exclude TABLES` / `--exclude-tables TABLES` | string | none | Tables that stay keyless | `--exclude stg_notefile_v` |
| `--schemas SCHEMAS` | string | all | Schemas to touch | `--schemas bss01104` |
| `--dry-run` | flag | false | Check and list the keys that would be created | `--dry-run` |
| `--layer LAYER` | string | bronze | Any layer | `--layer silver` |
| `--bg` | flag | false | Run in background daemon | `--bg` |

Skip the step (`vsam run-all --skip-load-obj`, or simply do not run it) and every table stays keyless.

---

### Step 07: Schema-Segregated Streaming Ingestion & Upsert
* **Script:** `track_vsam/vsam_07_load_data.py`
* **CLI:** `python3 sweep.py vsam load-data` *(alias: `load`)*

| Flag | Type | Default | Description | Example |
| :--- | :--- | :--- | :--- | :--- |
| `--workers WORKERS`| integer | `4` | Parallel ingestion workers | `--workers 8` |
| `--company COMPANY`| string | all companies | Comma-separated company filter | `--company FDIC` |
| `--tables TABLES`| string | all tables | Comma-separated target tables to load | `--tables vsamkorg` |
| `--limit-files N`| integer | all files | Limit total number of files loaded (testing) | `--limit-files 2` |
| `--force-truncate` | flag | false | Tables without a PK are replaced by the newest snapshot automatically in a full run. In a PARTIAL run (`--company`, `--tables`, `--limit-files`) replacing a table that already has rows needs this flag, because other source files of the table may be missing | `--force-truncate` |
| `--staging`, `--staging-min-mb` | choice, float | `auto`, 256 | As for Oracle Step 06; `auto` compares the sum of the files of a table | `--staging cluster` |
| `--full` | flag | false | Do not capture the applied delta: the next promote copies the whole table | `--full` |
| `--reload` | flag | false | VSAM Step 07: load files again even when their S3 LastModified / ETag / size are unchanged | `--reload` |
| `--max-rejects` | int | 0 | VSAM Step 07: fail and roll back a file when this many rows are rejected (`BAD_VALUE`, `NOT_NULL`, `PK_BLANK`, `PK_SENTINEL`, `ALL_NULL`). `0` (default) = rejected rows never fail a file | `--max-rejects 25` |
| `--dry-run` | flag | false | Read each file header and check columns and target tables; no database changes | `--dry-run` |
| `--bg` | flag | false | Run in background daemon | `python3 sweep.py vsam load-data --bg` |

---

### Step 08: End-to-End Validation & Parity Audit
* **Script:** `track_vsam/vsam_08_validate.py`
* **CLI:** `python3 sweep.py vsam validate` *(alias: `verify`)*

| Flag | Type | Default | Description | Example |
| :--- | :--- | :--- | :--- | :--- |
| `--exact-counts` | flag | false | Perform exact `COUNT(*)` queries on PostgreSQL | `--exact-counts` |
| `--tables TABLES`| string | all tables | Comma-separated tables to validate | `--tables vsamkorg` |
| `--schemas`, `--schema` | string | all schemas | Validate only these schemas | `--schema bss01001` |
| `--bg` | flag | false | Run in background daemon | `python3 sweep.py vsam validate --bg` |

---

## 4. Universal Framework Operations: Detailed Flag Specifications

### `python3 sweep.py check`
Pre-flight host environment, AWS S3, and RDS Aurora diagnostic check. Exits non-zero when `psql` is missing, credentials are absent, or the database connection fails.

| Flag | Type | Default | Description | Example |
| :--- | :--- | :--- | :--- | :--- |
| `--s3 S3` | string | `ORACLE_S3_BUCKET`| Custom S3 bucket URI to test connectivity against | `python3 sweep.py check --s3 s3://my-bucket/` |

`check` lists every setting as `[+] NAME ---- value  (default | settings file | shell)`; precedence flag > shell > settings file > default (see [commands_oracle.md](commands_oracle.md)).

---

### `python3 sweep.py monitor`
Live operational throughput and streaming ingestion dashboard.

| Flag | Type | Default | Description | Example |
| :--- | :--- | :--- | :--- | :--- |
| `-w, --watch` | flag | false | Continuously refresh dashboard (Ctrl+C to exit) | `python3 sweep.py monitor -w` |
| `--interval SEC` | integer | `3` | Refresh interval in seconds when `--watch` is used | `python3 sweep.py monitor -w --interval 5` |
| `--track TRACK` | choice | `all` | Filter monitor to `all`, `oracle`, or `vsam` | `python3 sweep.py monitor --track vsam -w` |
| `--layer LAYER` | string | none | Adds the layer, its database, the last promote and the pending FE files to the header | `python3 sweep.py monitor --layer silver` |
| `--no-color` | flag | false | Disable ANSI colors in dashboard | `python3 sweep.py monitor --no-color` |

---

### `python3 sweep.py logs` *(alias: `log`)*
View or stream execution logs.

| Flag | Type | Default | Description | Example |
| :--- | :--- | :--- | :--- | :--- |
| `-f, --follow` | flag | false | Stream and follow live output | `python3 sweep.py logs -f` |
| `-n, --lines N` | integer | `40` | Number of lines to tail | `python3 sweep.py logs -n 100` |
| `--track TRACK` | choice | all | Filter logs to specific track (`oracle` or `vsam`) | `python3 sweep.py logs --track oracle -f` |
| `--file FILE` | string | latest active | Specific log file path to view | `python3 sweep.py logs --file track_oracle/logs/job.log -f` |

---

### `python3 sweep.py stop`
Terminate running background migration jobs cleanly: each registered PID is verified to be a SWEEP supervisor (a stale/re-used PID is never signalled), then the supervisor's whole process group (psql, aws, gzip children included) is terminated.

| Flag | Type | Default | Description | Example |
| :--- | :--- | :--- | :--- | :--- |
| `--name NAME` | string | all jobs | Specific background job name to terminate | `python3 sweep.py stop --name vsam_07_load_data` |
| `--kill-db` | flag | false | Also end the database sessions of the stopped jobs (each background job labels its sessions `sweep/<id>`). Loads started in a terminal or on another server are left alone. | `python3 sweep.py stop --kill-db` |
| `--all-sessions` | flag | false | Also end **every** SWEEP session on the database server. Lists them first and asks you to type `END ALL SESSIONS`; without that nothing is stopped. Not available in the UI | `python3 sweep.py stop --all-sessions` |

---

### `python3 sweep.py run-all`
Automated end-to-end execution across tracks. It accepts the selection flags and `--layer` (needed from Step 05 on). `oracle run-all` and `vsam run-all` run one track.

| Flag | Type | Default | Description | Example |
| :--- | :--- | :--- | :--- | :--- |
| `--track TRACK` | choice | `all` | Track to execute: `oracle`, `vsam`, or `all` | `python3 sweep.py run-all --track oracle` |
| `--workers WORKERS`| integer | `4` | Parallel workers for ingestion steps | `python3 sweep.py run-all --workers 8` |
| `--force-truncate` | flag | false | Forwarded to the VSAM load step (Step 07) | `python3 sweep.py run-all --force-truncate` |
| `--tbl-col MODE` | choice | `headers` | Forwarded to VSAM Step 02 | `python3 sweep.py run-all --tbl-col copybook` |
| `--rows N\|all` | integer or `all` | 1000 | Forwarded to VSAM Step 03 | `python3 sweep.py run-all --rows all` |
| `--agile-mode` | choice: `cpy`, `infer` | `cpy` (or `SWEEP_AGILE_MODE`) | VSAM Steps 02, 03, 04, `vsam run-all`, `run-all` - AGILETIC source company only. `cpy`: handled like every other company (columns, key, types from the copybook). `infer`: the copybook is ignored: columns = file headers, types inferred from the data, key = `korg_overrides` row or the unique column combination found in the data (applied as `AUTO_DISCOVERED(n)`; review it before Step 04). Steps 02-04 must use the same mode (Step 04 refuses a different one) | `python3 sweep.py vsam type-gate --agile-mode infer` |
| `--skip-load-obj` | flag | false | `vsam run-all`, `run-all`: skip VSAM Step 06 (primary keys): every VSAM table is loaded keyless | `python3 sweep.py vsam run-all --skip-load-obj` |
| `--bg` | flag | false | Run full pipeline as one detached background job (stops at the first failing step) | `python3 sweep.py run-all --track all --bg` |

---

## 5. Environment Variables (`settings/sweep_settings.env`)

All settings are in `settings/sweep_settings.env`, the one settings file of all layers (copy `settings/sweep_settings.env.sample`, or edit it in the UI: Settings > ENVIRONMENT). It is git-ignored; never commit it.

**Which value is used:**

* PostgreSQL connection (`PG*`) and database names: the file wins over your shell, so a forgotten `export` cannot send a job to another server. `PGPASSWORD` may stay empty in the file and come from the shell or `~/.pgpass`.
* Every other variable: command-line flag, then shell, then the file, then the default. So `VAR=value python3 sweep.py ...` always works. A job, the UI at its start and `sweep.py check` name the variables whose shell value overrides a different value of the file (names only).

`python3 sweep.py check` prints the variables that the settings file sets, with the value in force; `(shell)` means that the shell overrides it. Variables that are not set, and their defaults, are only listed here.

### Connection, databases, S3

| Variable | Description | Example / Default |
| :--- | :--- | :--- |
| `PGHOST`, `PGPORT`, `PGUSER` | Server, port and user, the same for all layers | port `5432` |
| `PGPASSWORD` | Password. Optional if `~/.pgpass`, `PGPASSFILE` or `PGSERVICE` is configured (`PG_PASSWORD` and `DB_PASSWORD` are read too) | - |
| `PGSSLMODE` | PostgreSQL SSL connection mode | `prefer` (or `require`) |
| `PGDATABASE_1` ... `PGDATABASE_4` | Database of bronze, silver, gold and diamond. There is no default. Commands without `--layer` (for example `check`) use bronze | - |
| `LAYER_n`, `PGDATABASE_n` (n = 5 or higher) | Name and database of an extra layer; written by `layers add`. Read from the file only | - |
| `AWS_DEFAULT_REGION` (else `AWS_REGION`) | AWS region of the S3 buckets (bronze only) | `us-east-2` |
| `ORACLE_S3_BUCKET` | S3 URI of the Oracle files (bronze only) | `s3://your-migration-bucket/oracle-migration-qa/` |
| `VSAM_S3_BUCKET` | S3 URI of the VSAM files (bronze only) | `s3://your-migration-bucket/vsam-migration-qa/` |

### Workers & tools

| Variable | Description | Default |
| :--- | :--- | :--- |
| `ORACLE_WORKERS` | Parallel workers of the Oracle track (also the default of --workers) | `4` |
| `VSAM_WORKERS` | Parallel workers of the VSAM track | `4` |
| `PSQL` | psql binary used for every database call | `psql` |
| `SWEEP_HEAD_THREADS` | Threads that read S3 object metadata (HEAD) in Step 02 | `16` |
| `NO_COLOR` | Set to any value to turn the colours of the dashboard off | not set |

### Timeouts, retries & stall watch

| Variable | Description | Default |
| :--- | :--- | :--- |
| `SWEEP_PSQL_TIMEOUT` | Seconds a single psql call may run (0 = no limit); load-obj statements never have one | `0` |
| `SWEEP_LOAD_TIMEOUT` | Seconds one file load may run (0 = no limit); a timeout kills the load and its S3 / gzip processes | `0` |
| `SWEEP_CONNECT_RETRIES` | Retries of a psql call that could not connect (the statement never ran) | `3` |
| `SWEEP_FILE_RETRIES` | Automatic restarts of a file load that fails on a transient network / server error (0 = none) (stream error, lost connection). The file starts again from the beginning. Data errors are never retried | `2` |
| `SWEEP_FILE_RETRY_PAUSE` | Seconds to wait before such a restart (doubled after every try) | `30` |
| `SWEEP_STALL_WARN_MIN` | Minutes without progress before a warning that names the running query is logged (0 = off) | `20` |
| `SWEEP_MERGE_LOCK_TIMEOUT` | Seconds to wait for the lock that serialises writes to shared output files | `60` |
| `SWEEP_MODEL_TIMEOUT` | Seconds a data model script may run | `21600` |

### Oracle Step 06 - load behaviour

| Variable | Description | Default |
| :--- | :--- | :--- |
| `SWEEP_MAX_REJECTS` | Default of --max-rejects: fail a file at this many rejected rows (0 = never fail on rejects) | `0` |
| `SWEEP_TRIGGER_MODE` | Default of --trigger-mode: auto / replica / disable | `auto` |
| `SWEEP_FAST_BULK` | 1 = default of --fast-bulk (direct COPY for bare tables) | `0` |
| `SWEEP_INSERT_ONLY_TABLES` | Oracle tables that only get new rows, comma-separated: table (every schema) or schema.table. Rows are inserted in batches, never updated; a row whose key exists is rejected | `brokeraccountdetail` |
| `SWEEP_PLAIN_INSERT` | 1 = default of --plain-insert (batched loads insert first, only clashing rows are probed) | `0` |

### Oracle Step 06 - staging & batches

| Variable | Description | Default |
| :--- | :--- | :--- |
| `SWEEP_STAGING` | Default of --staging: auto / cluster / temp | `auto` |
| `SWEEP_STAGING_MIN_MB` | Default of --staging-min-mb: auto staging uses the cluster volume for files of at least this many compressed MB | `256` |
| `SWEEP_CHUNK_ROWS` | Default of --chunk-rows: rows per chunk of a big file (0 = never chunk). Used when a file is not loaded in committed batches | `1000000` |
| `SWEEP_CHUNK_MIN_MB` | Default of --chunk-min-mb: files of at least this many compressed MB are chunked | `256` |
| `SWEEP_DELTA_BATCH_ROWS` | Rows per committed batch of a big keyed file (0 = one transaction per file) | `5000000` |
| `SWEEP_DELTA_WORK_MEM` | work_mem of the batch transactions | `1GB` |
| `SWEEP_ALT_KEY_TEMP_LIMIT_GB` | Cap in GB on temporary files while the key and foreign key probes run (0 = no cap); skipped when the account may not set `temp_file_limit` | `100` |

### Layers, promote & models

| Variable | Description | Default |
| :--- | :--- | :--- |
| `SWEEP_LAYER` | Layer the run works on (the --layer flag wins): bronze / silver / gold / diamond; never selects diamond | not set |
| `SWEEP_LAYERS_FILE` | Path of the layer definitions (blank = settings/sweep_layers.json) | not set |
| `SWEEP_PROMOTE_TRANSPORT` | How promote copies rows between layers: auto / stream / program | `auto` |
| `SWEEP_DELTA_RETENTION_DAYS` | Days a captured delta is kept before `promote --purge` may remove it (counted after every later main layer has it) | `14` |
| `SWEEP_PROMOTE_DEBUG_DIR` | Folder where promote keeps every generated script and its output (troubleshooting) | not set |
| `SWEEP_MODELS_DIR` | Folder of the data model scripts (blank = data_models in the repository folder) | not set |
| `SWEEP_MODEL_PGUSER` | Database user of the data model scripts (blank = the connection user) | not set |
| `SWEEP_MODEL_PGPASSWORD` | Password of that user (shown as ****) | not set |
| `SWEEP_OBJECTS_DDL_DIR` | Folder of the Oracle object DDL (blank = track_oracle/outputs/objects) | not set |
| `SWEEP_FE_DDL_DIR` | Folder of the FE files (blank = fe_ddl in the repository folder) | not set |
| `SWEEP_FWD_DDL_DIR` | Deprecated alias of SWEEP_FE_DDL_DIR (read only when that one is not set) | not set |

### VSAM track

| Variable | Description | Default |
| :--- | :--- | :--- |
| `SWEEP_AGILE_MODE` | Default of --agile-mode: cpy (copybook) / infer (types, columns and keys from the data) | `cpy` |
| `VSAM_TBL_COL` | Table column names: headers (S3 file headers) / copybook | `headers` |
| `VSAM_DELIM` | Delimiter of the S3 files (auto = detect) | `auto` |
| `VSAM_QUOTE` | Quote character of the S3 files (auto = detect) | `auto` |
| `VSAM_ENCODING` | Client encoding of the VSAM load | `UTF8` |
| `VSAM_COMMON_SCHEMA_CASE` | Case of the schema names: lower / upper | `lower` |
| `VSAM_MAP_ACCEPT` | Column match score at or above which a header is ACCEPTED | `0.70` |
| `VSAM_MAP_MIN` | Column match score at or above which a header is mapped for REVIEW (below: UNMAPPED) | `0.35` |
| `VSAM_S3_ASSUME_DEFAULTS` | 1 = assume the delimiter / header defaults for S3 files instead of reading them | `0` |
| `VSAM_FOLDERS` | Comma-separated S3 folders to scan (blank = discover them) | not set |
| `VSAM_BASE` | Base folder of the VSAM data (blank = the repository folder) | not set |
| `VSAM_COPYBOOK_DIR` | Folder of the copybooks (blank = track_vsam/inputs/copybooks) | not set |
| `VSAM_MASTER_MAPPING` | Path of vsam_master_mapping.xlsx (blank = track_vsam/inputs/vsam_master_mapping.xlsx) | not set |
| `VSAM_MASTER_OVERRIDES` | Path of vsam_master_overrides.xlsx (blank = track_vsam/inputs/vsam_master_overrides.xlsx) | not set |

### Security

| Variable | Description | Default |
| :--- | :--- | :--- |
| `SWEEP_ALLOW_NO_PASSWORD` | 1 = allow trust / peer authentication without a password | `0` |

The staging, retry and `SWEEP_MAX_REJECTS` settings also apply to the VSAM load, the staging settings to `promote` too.

### Set by SWEEP itself

`SWEEP_LOADER_TAG`, `SWEEP_RUN_ID`, `SWEEP_DAEMON`, `SWEEP_JOB_NAME`, `SWEEP_LOG_FILE` and `PGAPPNAME` are set for child processes; do not set them. A data model gets `SWEEP_MODEL`, `SWEEP_MODE`,
`SWEEP_MODEL_CONFIG`, `SWEEP_MODEL_WORKDIR` and `SWEEP_INPUT_DELTAS`, see [data_models.md](data_models.md). `SWEEP_SETTINGS_FILE` in the shell points to another settings file (used by the tests).

> The sample and the UI list the usual variables. The others are optional: add the line yourself when you need one.

---

## 6. Layers, promote, FE files, models

### Uniform targeting flags (every step)

| Flag | Meaning |
| :--- | :--- |
| `--tables a,b` | `SCHEMA.TABLE` or bare table name, case-insensitive |
| `--schemas s1,s2` | Schemas / owners (aliases `--owners` for Oracle steps, `--schema` for VSAM Step 08) |
| `--exclude-tables a,b` | Tables to leave out (same syntax as `--tables`) |
| `--file F` / `--filename F` | One S3 file (URI, key suffix or file name): Oracle 02, 03, 06; VSAM 02, 03, 07 |
| `--company C` | VSAM company tokens |
| `--copybook C` | VSAM Step 01 copybook files |
| `--dry-run` | Print what would be touched; write nothing |

Invalid selectors (unknown table / schema / file / company / copybook, unparseable value) end with a clear message and **exit code 2** before anything runs. See [targeting_and_outputs.md](targeting_and_outputs.md).

### Layer flags (steps that touch a database)

| Flag | Meaning |
| :--- | :--- |
| `--layer LAYER` | `bronze`, `silver`, `gold`, `diamond` or an extra layer. The Oracle and VSAM steps and `run-all` work on **bronze** without it, `fe-ddl apply` on silver; the other commands need it (or `SWEEP_LAYER`, except for `diamond`, which must always be named with `--layer diamond`). Exit code 2 when missing, 3 when the connected database is not the layer's database |
| *flags of 8.51 and older* | `--allow-ddl`, `--allow-data`, `--ignore-pending-fe`, `--ignore-model-status`, `--skip-promote-check`, `--allow-diamond`, `--confirm` and `--force` of `fe-ddl` are still accepted, so old scripts keep running, but they have no effect: what they switched off no longer exists (8.52) |
| `--full` (Oracle Step 06 / VSAM Step 07) | Do not capture the applied delta of this load: the promote hop copies the whole table |

### `python3 sweep.py schedule`

Schedules are made in the web UI (page Schedules). The command line lists and steers them.

| Command | Meaning |
| :--- | :--- |
| `schedule` / `schedule list` | all schedules with their steps, next start and last run, the maintenance times and the pause |
| `schedule history` | the newest runs, `--limit N` (default 30) |
| `schedule run --name N` | start a schedule now |
| `schedule on --name N` / `off --name N` | switch a schedule on or off |
| `schedule pause` / `resume` | nothing new starts, running jobs go on / end of the pause |
| `schedule approve --name N` / `decline --name N` | the step into diamond a run waits for; `approve` asks for the typed `CONFIRM PROMOTE` |
| `schedule tick` | does what is due now and ends. cron calls it every minute |
| `schedule setup` | prints the two lines for cron, with the paths of this installation |

### `python3 sweep.py promote | chain | migrate | layers`

| Command | Flags |
| :--- | :--- |
| `promote` | `--from L`, `--to L`, `--tables`, `--schemas` (aliases `--owners`, `--schema`), `--full`, `--dry-run`, `--workers N`, `--transport {auto,program,stream}`, `--staging {auto,cluster,temp}`, `--staging-min-mb MB`, `--status` (with `--limit N`: deltas per table), `--purge` (with `--layer L`: one layer) |
| `chain` | `--schemas` (limits the bronze loads too), `--until {bronze,silver,models,gold,diamond}`, `--skip-models`, `--models a,b`, `--force-models`, `--tracks oracle,vsam`, `--skip-load` (no S3, no new tables), `--skip-inventory` (use the last file list), `--workers N`, `--transport`, `--staging`, `--staging-min-mb`, `--tables`, `--skip-objects` (do not create views and other schema-level objects), `--dry-run` |
| `chain --from L` | start at `silver` or `gold`: nothing before it is loaded, promoted or changed. `chain --from gold --until diamond` is the one hop into diamond with its FE files and views |
| `chain --released-fe` | silver gets only FE files that were released for scheduled runs; schedules use this |
| `fe-ddl release` | `--file F1,F2` releases FE files for scheduled runs, `--withdraw` takes it back; without `--file` the list of all files |
| `fe-ddl status` / `check` / `report` | `--layer L` (optional: all layers); `check` also `--file F` |
| `fe-ddl apply` | `--layer L` (silver, gold or diamond; default silver, bronze is refused; gold and diamond get what the layer before has done), `--file F1,F2`, `--again` (with `--file`: every statement of the files again), `--released` (silver: only released files), `--dry-run` |
| `fe-ddl promote` | the name before 8.56: `--from L --to L` is the same as `fe-ddl apply --layer L` of the target |
| `validate` | `--layer L` (required), `--tables a,b`, `--exact`, `--tracks oracle,vsam` (bronze only) |
| `models list` / `status` | - |
| `models run` | `--models a,b`, `--with-deps`, `--full`, `--force`, `--workers N`, `--dry-run` |
| `monitor` | `-w`, `--interval S`, `--no-color`, `--track {all,oracle,vsam}`, `--layer L` |
| `migrate` | `--layer L` or `--all-layers`, `--dry-run`. Also brings the audit columns of existing tables to the rule: `createdby` and `createddate` `NOT NULL`, the other four nullable |
| `layers init-manifests` | `--force` |
| `layers scan-models` | `--models-dir PATH` (default `data_models/`) |
| `layers accept-drafts` | `--layers silver,gold,diamond` (default), `--dry-run` |
| `layers sync-manifests` | `--layer L` or `--all-layers` |
| `layers schema-obj` | `--layer L` (required), `--objects s.n,...` (default: all), `--dry-run` |
| `layers reconcile` | `--from L`, `--to L` (required), `--tables`, `--exact` |
| `layers check` | `--layer L` (default: all layers) |
| `layers add` | `--name N`, `--database DB` (both required) |
| `layers remove` | `--name N` (required) |
| `layers copy` | `--from L`, `--to N` (both required), `--dry-run`, `--workers N`, `--replace`, `--bg`. Main layers: bronze to silver, silver to gold, gold to diamond; `--replace` works for silver and gold, never for diamond. Extra layers: from gold or diamond. Run it again after a stop: it goes on |
| `layers cleanup-stage` | `--layer L` or `--all-layers` (required), `--dry-run`, `--lock-timeout 2s` |
| `layers reset-table` | `--tables S.T,...` (required), `--layers bronze` (default), `--reload`, `--dry-run` |
| `oracle load-rejects` / `vsam load-rejects` | `--layer bronze`, `--tables S.T,...` (required), `--schemas`, `--reason R1,R2`, `--dry-run`, `--bg` |

The old command name `fwd-ddl` works like `fe-ddl`. Details: [layers_and_promote.md](layers_and_promote.md), [fe_ddl.md](fe_ddl.md), [data_models.md](data_models.md).
