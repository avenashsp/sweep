# SWEEP CLI Command Reference - VSAM Migration Track (v7.4.4)

> **7.4.0 (raw bronze):** no date / timestamp handling any more, plain `PIC 9(n)` is `varchar(n)` (leading zeros kept), a `varchar` is widened to the longest value + 2 - see the [datatype standard](#datatype-standard-copybook---postgresql-740---raw-bronze). **7.2.0:** the VSAM **datatype standard** (copybook -> PostgreSQL types, `bigint` decision, `POSSIBLE_BYTEA` review), the **`type_overrides` sheet** wired in (sheet > data > copybook) and **`--agile-mode cpy|infer`** for the AGILETIC source company - see [Datatype standard](#datatype-standard-copybook---postgresql-740---raw-bronze) and [`--agile-mode`](#--agile-mode-cpyinfer-agiletic-source-company-720).

> **6.0.0:** Steps 05-07 need `--layer` (Step 06 only `--layer bronze`); VSAM 04 / 05 refuse gold / gold_backup without `--allow-ddl`; VSAM 01 has `--copybook`, VSAM 04 / 05 accept `--tables` / `--schemas`, VSAM 06 accepts `--file` / `--filename` / `--exclude-tables`; every step accepts `--dry-run`; targeted runs merge their outputs. Step 06 writes `sweep_ctl.vsam_load_log` (PK `uri, target_schema`, real URI), registers a delta per destination schema (a keyless snapshot replace is registered as a full copy) and loads again when a table it loaded into is empty. Step 04 never applies a key taken from the Step 03 profile. See [layers_and_promote.md](layers_and_promote.md) and [targeting_and_outputs.md](targeting_and_outputs.md).
>
> **FE files and validation (6.1.0):** Step 06 loads bronze, which never has FE files and therefore no loader rules (the FE rules are applied by `promote` bronze -> silver); an unknown column fails the file and the message points to docs/fe_ddl.md; `--dry-run` reads each file header and checks table, columns and rules; every load attempt is a row of `sweep_ctl.load_history`. Steps 05 reports `FE_CHANGED` for a table an applied FE file dropped and does not recreate it. Step 07 adds the ledger check (`ledger_*` columns in `RowCounts`, sheet `Ledger`, a keyless table is compared with its latest snapshot) and the `FE_Changes` sheet. See [fe_ddl.md](fe_ddl.md) and [layers_and_promote.md](layers_and_promote.md).

Complete command reference for the **VSAM Migration Track** of the SWEEP Unified Data Migration Framework.

---

## 1. Universal Operations & Diagnostics

### Pre-Flight Diagnostics (`check`)
Validates python dependencies, RDS Aurora PostgreSQL connectivity, AWS CLI/Boto3 credentials, S3 bucket access, and required input files:

```bash
# Standard pre-flight diagnostic check
python3 sweep.py check

# Check against a custom VSAM S3 bucket URI
python3 sweep.py check --s3 s3://your-migration-bucket/vsam-migration-qa/
```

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

# Monitor VSAM track only with custom refresh interval (e.g. 5 seconds)
python3 sweep.py monitor --track vsam --interval 5
```

### Execution Log Viewer (`logs`)
Follows live logs or inspects recent execution output:

```bash
# Tail and follow the latest active background log across all tracks
python3 sweep.py logs -f

# Follow logs filtered strictly to the VSAM migration track
python3 sweep.py logs --track vsam -f

# View the last 100 lines of the latest VSAM log
python3 sweep.py logs --track vsam -n 100

# View a specific log file in the vsam logs directory
python3 sweep.py logs --file track_vsam/logs/SWEEPB_vsam_07_load_data_20261108_154430.log
```

### Clean Cancellation (`stop`)
Safely terminates running background jobs *and every child process they started* (psql, aws, gzip), after verifying each PID still belongs to a SWEEP supervisor:

```bash
# Stop all running background migration processes
python3 sweep.py stop

# Stop a specific job by name
python3 sweep.py stop --name vsam_07_load_data

# Stop the background jobs AND end their database sessions (add --name JOB for one job).
# Loads started in a terminal or on another server are left alone.
python3 sweep.py stop --kill-db

# Emergency: end EVERY SWEEP session on the database server. Lists them and asks for a typed confirmation.
python3 sweep.py stop --all-sessions
```

### Automated Full Pipeline (`run-all`)
Executes the VSAM pipeline end-to-end (Steps 01 through 07) in sequence:

```bash
# Run VSAM pipeline end-to-end in background daemon with 4 workers
python3 sweep.py vsam run-all --workers 4 --bg

# AGILETIC sources inferred from the data instead of the copybook (passed to steps 02, 03 and 04); `--skip-load-obj` leaves out Step 06 (every table keyless)
python3 sweep.py vsam run-all --agile-mode infer
```

---

## 2. VSAM Step-by-Step Command Reference (Steps 01 - 08)

> **7.4.2 labels:** Step 01 logs `Saved: ... (106 fields = 93 columns + 13 FILLER)` and the summary line is `fields extracted (excluding FILLER)`. Step 02 counts `files in S3 (all dated copies)` and `sources discovered (latest copy of each)` (the inventory has one row per source; older dated copies of a source follow it). Step 08 prints `STEP 08`, counts `tables audited (load pairs + bcs fallback copies)` (the (schema, table) pairs that receive data plus the `bcs` copy of each table, not the other provisioned schemas) and treats a table with no expected key and no key present as `KEYLESS_OK` (not a PK issue); only a missing or different key is. The `public` schema is never counted.

### Step 01: Extract Copybook Metadata (`extract` / `extract-copybooks`)
Parses all COBOL copybooks (`.txt`, `.cbl`, `.cob`) in `track_vsam/inputs/copybooks/` (or `VSAM_COPYBOOK_DIR`) to extract column metadata, Cobol PICTURE datatypes, and mark the primary key fields named in the **`pkey` column** of the `copybook_mapping` sheet (the copybook `KEY` / `KEM` groups are no longer used to detect keys).

The reader (`track_vsam/common_cobol.py`) copes with real mainframe layouts:
- fixed-format **sequence areas** - line/change numbers in columns 1-6 (`106618`) and in columns 73-80 (`00040001`), including numbers glued to the closing period (`VALUE SPACE.00050001`);
- comment lines (`*` / `/` in column 7, `*>` inline comments) and banner lines (`=====`);
- `COPY ... REPLACING` placeholders such as `:USA090:-KORG` or `:NEXT-MODEL:-KEY` (the colons are removed: `USA090-KORG`);
- statements that continue over several lines (`VALUE LOW-VALUES.` on the next line), quoted literals containing periods, fields that start with digits (`06BALCUR`), `COMP-3`, `OCCURS`, and `REDEFINES` (the redefining field is not duplicated).

```bash
# Extract metadata from all copybooks
python3 sweep.py vsam extract

# Run extraction in background daemon
python3 sweep.py vsam extract --bg

# Standalone module equivalent (run from the repository root):
python3 -m track_vsam.vsam_01_extract_copybooks
```

* **Outputs Generated**:
  - `track_vsam/outputs/vsam_01_copybook_extracts.csv`: every copybook field (SQL type, lengths, key / filler flags).
  - `track_vsam/reports/<db>_vsam_01_extract_report_<timestamp>.xlsx`: sheets `Summary` (per copybook) and `FieldExtract`.
* **Exit code**: non-zero if any copybook failed to parse or the copybook directory is missing.

---

### Datatype standard (copybook -> PostgreSQL, 7.4.0 - RAW bronze)
Bronze holds the data **as the file has it**. The type of a column **always comes from the matched copybook field** (Step 01 `sql_type`); the data may only widen a `varchar` (or promote a big `COMP` field to `bigint`), and a person (the `type_overrides` sheet) decides last. **There is no date / timestamp detection or conversion**: a date is loaded as the text the file holds; conversions (timestamps, numbers) are done later, in silver, by the data models. `p` and `s` count **digits only** (the sign `S` and the `V` are not digits).

| Copybook field | PostgreSQL type |
| :--- | :--- |
| `PIC X(n)`, `A(n)` | `varchar(n)` (trailing spaces are trimmed on load; the data may widen it, see below) |
| plain `PIC 9(n)` / `S9(n)` `DISPLAY` (no `V`) | `varchar(n)` - **leading zeros are kept** (`0012345` stays `0012345`) |
| packed `COMP-3` integer `S9(n) COMP-3` / `9(n) COMP-3` (no decimal part) | `varchar(n)` (7.4.4: such fields hold codes and dates too, for example `STMTDT PIC S9(07) COMP-3` holding `2024-01-15`; Step 03 widens the column to the longest value + 2) |
| zoned `DISPLAY` `9(p)V9(s)` / `S9(p)V9(s)` and packed `COMP-3` `S9(p)V9(s)` (with a decimal part) | `numeric(p+s, s)`; never `real` / float |
| binary `COMP` / `COMP-4` / `COMP-5` / `BINARY`, no `V` | 1-4 digits `smallint`, 5-9 digits `integer`, 10-18 digits `bigint`, more than 18 `numeric(p,0)` |
| binary with `V` (implied decimals) | `numeric(p+s, s)` |
| `COMP-1` / `COMP-2` | `real` / `double precision` |
| anything else (edited pictures `Z` / `$` / comma / point, unknown) | `text` |

**Data-driven decisions (Step 03 reads 1000 rows per file by default, `--rows N|all` to change it; Step 04 applies them through the Step 03 output `type_overrides`; no column name is ever looked at).** Listed in the `TypeDecisions` sheet of the Step 03 report with the reason:
1. **Widening:** when a value is longer than `n` (trailing spaces ignored), the `varchar(n)` column becomes `varchar(longest value + 2)` - for `PIC X(n)` and for plain `PIC 9(n)` alike (a `PIC 9(7)` field holding `2003_01_13` becomes `varchar(12)`). Never `char(n)`: everything stays `varchar`.
2. **`POSSIBLE_BYTEA` (review only, never applied automatically):** every non-empty value of a `PIC X(n)` column is exactly `2n` hex digits and at least one contains a letter A-F. The flag is in the report (`TypeReview` sheet, the profile `issues`); `bytea` is applied only through the `type_overrides` sheet.
3. **`bigint` promotion:** a `COMP` field of 5-9 digits becomes `bigint` when an observed value is greater than 2147483647 (an unsigned `9(9)`).

**Step 07 conversion of the file columns** (the typed staging validates with `pg_input_is_valid` and casts; a bad value is rejected per row as `BAD_VALUE`):

| Table column type | Conversion |
| :--- | :--- |
| `varchar(n)` | trailing spaces removed; an empty value is `NULL`; leading zeros and leading spaces are kept; longer than `n` -> `BAD_VALUE` (a later snapshot with longer values needs Step 03 to be re-run and the table widened) |
| `bytea` | the hex digits (with or without `0x`) decoded with `decode(..., 'hex')` - a plain cast would be wrong |
| `smallint` / `integer` / `bigint` / `numeric` / `real` | plain cast of the trimmed value |
| `timestamp` / `date` (only an audit column or a `type_overrides` row) | plain cast of the trimmed value (no format parsing, no sentinels) |

The six audit columns (`createdby`, `modifiedby`, ...) and their rules are not touched by the type rules. Bounded `character varying(n)` columns are validated (their length); only unbounded `text` / `character varying` skip the validation.

> **Existing bronze tables keep their old types** (Step 05 never alters a column). After upgrading to 7.4.0 drop and re-create the VSAM bronze tables (Step 04 + Step 05) and reload.

**The `type_overrides` sheet** (`track_vsam/inputs/vsam_master_overrides.xlsx`, sheet `type_overrides`, columns `sourcecompany`, `filename`, `column`, `datatype`) fixes the type of one column. **Precedence: sheet (a person decided) > Step 03 data-driven decision > standard copybook mapping.** It is applied in Step 04 (the DDL), used by Step 03 (`validate_types`, reported as `OVERRIDE_APPLIED`, `OverridesApplied` sheet) and by Step 07 (which compares against the *effective* type). A row matches like `korg_overrides` (company + source filename, or the S3 filename, case-insensitive); `column` is the **table** column (header or copybook name, per `--tbl-col`). `datatype` must be one of `varchar` / `char` / `text` / `smallint` / `integer` / `bigint` / `numeric` / `real` / `double precision` / `date` / `timestamp` / `bytea` / `boolean` with an optional `(n[,m])`; an invalid row, or a column the table does not have, is **ignored with a WARNING that names the row** - never silently. Sample rows:

| sourcecompany | filename | column | datatype |
| :--- | :--- | :--- | :--- |
| FDIC | ACHFILE | account_number | varchar(9) |
| FDIC | ACHFILE | raw_key | bytea |

Existing tables are **not migrated** by a type change: reload fresh in bronze and promote through the layers (the other layers get their structure from the same generated DDL / FE files).

### `--agile-mode cpy|infer` (AGILETIC source company, 7.2.0)
Only source companies matching `AGILETIC` are affected; every other company is untouched. Option on `vsam inventory` (Step 02), `vsam type-gate` (Step 03), `vsam gen-ddl` (Step 04), `vsam run-all` and `run-all` (passed to steps 02-04); default `cpy`; env `SWEEP_AGILE_MODE` (flag > env > default). **Steps 02, 03 and 04 must use the same mode.**

| Mode | Columns | Types | Key |
| :--- | :--- | :--- | :--- |
| **`cpy`** (default) | from the copybook, exactly like every other company; a file with no copybook follows the normal "no copybook" path (headers become columns, types inferred from the data by Step 03) | the standard (above) | `korg_overrides`, then the `pkey` column |
| **`infer`** | the file headers (the copybook is ignored, also when one exists; Step 02 skips the copybook mapping like `no_copybook_entries`) | inferred from the data (`infer_columns_from_df`, 7.4.0: every column is raw `varchar(longest value + 2)`, `text` when empty or very long), then the `type_overrides` sheet | a `korg_overrides` row (it wins), otherwise the unique column combination found in the data (positional search over the first 8 columns, over all rows read; with `--rows N` it is marked as a **SAMPLE** result). It is **applied** by Step 04 (tag `AUTO_DISCOVERED(n)`) and listed prominently by Step 03 (`AutoDiscoveredKeys` sheet, WARNING in the log) so a person can review it **before Step 04** and override it with a `korg_overrides` row. If nothing is unique the table is created without a key |

**Behaviour change in 7.2.0:** until now an AGILETIC file with a copybook was always inferred and a data-found key was never applied. That is now `--agile-mode infer`; the default `cpy` treats AGILETIC like every other company.

Consistency: Step 03 writes the mode into `vsam_03_type_gate.json` (`agile_mode` per source) and the status CSV; if Step 04 is given a different mode it stops with "re-run Step 03 with the same mode". Every reader of the key sees the same key (Step 03 profile -> Step 04 DDL -> database): the Step 02 load matrix `key_columns` is updated by Step 03, and `layers init-manifests` reads the Step 03 profile when the load matrix has no key, so an applied `AUTO_DISCOVERED` key drafts `promote_mode=upsert`, not `replace`.

```bash
python3 sweep.py vsam inventory --agile-mode infer
python3 sweep.py vsam type-gate --agile-mode infer --rows all     # list the AUTO_DISCOVERED keys, review them
python3 sweep.py vsam gen-ddl   --agile-mode infer
```

### Step 02: S3 Discovery, Inventory Mapping & Column Mapping (`inventory`)
Discovers all S3 VSAM flat files, maps them to copybooks and target schemas/tables using `vsam_master_mapping.xlsx`. Evaluates multiple file versions and prunes older versions so only the single latest version per file is retained in the load matrix.

File names are `FDICSWP_<COMPANY>_<SOURCE>_FLAT_<timestamp>.csv[.gz]`; the timestamp may be `MMDDYYYY`, `YYYYMMDD`, `YYMMDD`, `YYYYMMDDHHMMSS`, `YYYYMMDD_HHMMSS` or `YYYY-MM-DD[THH:MM:SS]` and decides which file is the newest snapshot.

#### Column mapping (S3 headers -> copybook columns)
Every VSAM file has a header row, but the header names and their order do **not** match the copybook. Step 02 therefore maps each S3 header to a copybook column:

1. **`column_overrides` sheet** of `vsam_master_overrides.xlsx` (`sourcecompany`, `filename` = source name or S3 file name, `header`, `copybook_column`; blank `copybook_column` forces *unmapped*) - a human decision always wins.
2. **Sticky**: headers that were matched in the previous run keep their match, so a new file version cannot silently re-shuffle columns.
3. **Exact name** after normalisation.
4. **Similarity + optimal assignment** (Kuhn-Munkres / Hungarian) over the remaining headers and copybook columns: name segmentation, mainframe abbreviations (`ACCT`, `NBR`, `DT`...), acronyms, `PREV`/`TODAY`/`FEE`/`DIV`/`STM` guards, occurrence-index checks, optional single-letter prefixes (`b_korg` = `KORG`).

Each match carries a score and a status: **ACCEPTED** (score >= 0.70, exact, override or sticky), **REVIEW** (0.35-0.70, mapped but flagged), **UNMAPPED** (header with no copybook column - loaded as its own column, type inferred from data), and **COPYBOOK_ONLY** (copybook column that is not in the file). Thresholds can be tuned with `VSAM_MAP_ACCEPT` / `VSAM_MAP_MIN`.

#### Table column names: `--tbl-col`
| Value | Table column names | Datatype |
| :--- | :--- | :--- |
| `headers` (default) | the S3 file headers | from the mapped copybook column |
| `copybook` | the mapped copybook column names (unmapped headers keep their own name) | from the mapped copybook column |

The default can also be set with `VSAM_TBL_COL`. The choice is stored in `track_vsam/outputs/vsam_02_column_map.csv`, which Steps 03, 04, 07 and 08 read, so they cannot disagree. Switching later means re-running Steps 02-05 on fresh tables (existing tables are not renamed).

#### Keys
Since 7.60 the key is **written by a person**: the `pkey` column of the `copybook_mapping` sheet of `vsam_master_mapping.xlsx` (blank = keyless), or the `korg_overrides` sheet of `vsam_master_overrides.xlsx`, which wins over `pkey`. The copybook `KEY` / `KEM` groups are not read and unique columns are no longer discovered (only `--agile-mode infer` discovers keys from the data). Every key column must be an ACCEPTED match of the file; otherwise the key is dropped and reported (`KEY_COLUMN_*`). Step 04 plans the key, **Step 06 (`load-obj`) creates it**. Tables without a key are replaced by each new snapshot (see Step 07).

```bash
# Standard discovery and inventory mapping
python3 sweep.py vsam inventory

# Scan a custom S3 bucket prefix in background
python3 sweep.py vsam inventory --s3 "s3://your-migration-bucket/vsam-flat-files/" --bg

# Restrict discovery to a specific source company (e.g. FDIC or AGILETIC)
python3 sweep.py vsam inventory --company FDIC

# Name the table columns after the copybook instead of the S3 headers (default: --tbl-col headers)
python3 sweep.py vsam inventory --tbl-col copybook

# Standalone module equivalent (run from the repository root):
python3 -m track_vsam.vsam_02_inventory --company FDIC
```

* **Outputs Generated**:
  - `track_vsam/outputs/vsam_02_inventory.csv`, `vsam_02_load_matrix.csv`, `vsam_02_latest_file_headers.csv` (unprefixed legacy copies are also written).
  - `track_vsam/outputs/vsam_02_column_map.csv`: one row per header (and per unused copybook column) - see the `ColumnMapping` sheet below.
  - `track_vsam/reports/<db>_vsam_02_inventory_report_<timestamp>.xlsx`: sheets `Summary`, `FileInventory` (adds `key source` - `OVERRIDE`, `COPYBOOK` or `NONE` -, `mapped / review / unmapped columns`), `LatestFileHeaders` and **`ColumnMapping`** (`source_company`, `source_filename`, `latest_filename`, `copybook_name`, `header_position`, `header`, `table_column`, `copybook_field`, `copybook_col`, `pic`, `usage`, `copybook_type`, `pg_type`, `is_key`, `score`, `confidence`, `status`, `method`, `tbl_col_mode`).

> Only the newest file version per (company, source file) is kept, always (VSAM files are full snapshots). `sweep.py vsam inventory` exposes `--s3` and `--company`.

---

### Step 03: Type Gate, PK Verification & Schema Column Detection (`type-gate` / `gate`)
Reads actual CSV data from S3 to verify candidate primary keys, profile data types using exact column headers from line 1 (`header=0`), and classify schema columns. Processes the single latest version per file:
- **Sentinel & Blank Record Filtering**: Completely ignores and purges records where all column values are NULL, empty strings `""`, whitespace `'   '`, sentinel placeholder values (`"9"`, `"9999"`, `"9999-99-99"`, `"9999_99_99"`, `"999999"`), or literal nulls (`nan`, `none`, `null`). They are excluded from analysis, never counted in `rows_checked` or `rows_total`, and never evaluated for PK uniqueness or type errors. Files with only invalid/sentinel data rows are classified as **`EMPTY_NO_DATA`**.
- **No Synthetic `col_1`/`col_2`**: Reads line 1 as headers (`header=0`) to map true column names directly.
- **Standard type decisions (7.2.0)**: the data-driven decisions of the [datatype standard](#datatype-standard-copybook---postgresql-740---raw-bronze) (`varchar` widening to the longest value + 2, `bigint` promotion of 5-9 digit `COMP` fields, the `POSSIBLE_BYTEA` review flag - never applied; no date detection since 7.4.0) and the `type_overrides` sheet on top. Zero hardcoded column names. The report has the sheets `TypeDecisions`, `TypeReview`, `OverridesApplied` and `AutoDiscoveredKeys`.
- **Dynamic Varchar Auto-Widening**: Automatically widens varchar / char columns when actual data lengths exceed declared copybook widths (`varchar(max(declared, actual_max + 4))`).
- **`--agile-mode cpy|infer`** (AGILETIC source company only, see the next section): the mode used is written to `vsam_03_type_gate.json` (`agile_mode` per source) and to the status CSV; Step 04 refuses a different mode.
- **Korg / Schema Column Extraction**:
  - Extracted directly from the `korg` column in the `copybook_mapping` sheet of `vsam_master_mapping.xlsx`.
  - For the `AGILETIC` source company in `--agile-mode infer`: the key is the `korg_overrides` row, else the unique column combination found in the data (see `--agile-mode`).
  - Fallback universal regex detection if korg is not declared in mapping sheet (checks for column names ending in `org`, `korg`, `bank`, `nbr`, `no`).
- **Missing Mapping Indicators**: If copybook mapping or korg mapping is blank in the mapping sheet, the report outputs **`NO_COPYBOOK`** and **`NO_KORG`** respectively.
- **Schema Column to PK Relationship (`schema_col_is_pk`)**: Classifies relationship as `SOLE_PK`, `COMPOSITE_PK_PART`, `NOT_IN_PK`, or `NO_SCHEMA_COL`.
- **Automatic Fallback PK Auto-Discovery (Up to 8 Columns)**: Automatically discovers unique primary keys (single or composite, strictly in positional left-to-right order up to **8** columns) if copybook keys contain duplicates or nulls. PK column names come from the actual file header—never synthetic labels. If no unique combination is found → `NO_PK`.

```bash
# Run type gate across all discovered sources with 4 workers
python3 sweep.py vsam type-gate --workers 4

# Run in background daemon
python3 sweep.py vsam type-gate --workers 4 --bg

# Filter by source company
python3 sweep.py vsam type-gate --company FDIC

# Standalone module equivalent:
python3 -m track_vsam.vsam_03_type_gate --workers 4
```

* **Outputs Generated**:
  - `track_vsam/outputs/vsam_03_type_gate.json` and `vsam_03_type_gate_status.csv`: type profiling results, PK candidates, schema routing metadata and column definitions.
  - `track_vsam/reports/<db>_vsam_03_type_gate_report_<timestamp>.xlsx`: sheets `TypeGateSummary` (11 columns: `S3 file name`, `source key`, `schema`, `copybook`, `table`, `has PK?`, `PK Columns`, `is PK valid`, `has schema_col?`, `schema_col`, `Full S3 URI`), `GateSummary`, `PKVerification`, `SchemaColumnDetect`, `TypeIssues`.
  - A source that fails to profile is recorded as `BLOCKED` with the error text; the step itself still completes.
  - Types come from the Step 02 column map. A column whose values do not fit its copybook type (for example a header matched to the wrong numeric column) is loaded as `text` instead of turning the values into NULL; the report lists `TYPE_FALLBACK_TEXT`.
  - Keys found by positional discovery are reported as `KEY_CANDIDATE_NOT_APPLIED` and are never applied.

---

### Step 04: Generate PostgreSQL DDL (`gen-ddl` / `ddl`)
Generates consolidated and per-schema PostgreSQL DDL inside `track_vsam/outputs/gen_ddl/`:
- `all_tables.sql`: `CREATE SCHEMA` and `CREATE TABLE` statements (including all **6 canonical audit columns** ([audit_columns.md](audit_columns.md)): `createddate`, `createdby`, `modifieddate`, `modifiedby`, `createddate_m`, `createdby_m`).
- `all_pk.sql`: `ALTER TABLE ... ADD CONSTRAINT ... PRIMARY KEY` statements.
- `pk_plan.csv` (8.01): the planned keys as a table - `schema`, `table`, `key_columns` - for a quick look; Step 06 creates them.
- Per-schema files: `<schema>.sql` and `<schema>_pk.sql`.
- Provisions the fallback **`bcs` schema** alongside all company-specific schemas.
- **Duplicate Column Deduplication**: `build_table_ddl()` deduplicates columns (first occurrence wins). If a copybook defines the same field twice (e.g. `REDEFINES`), only the first occurrence is emitted and a WARNING is logged. Data columns matching any of the 6 native audit column names are automatically de-duplicated.
- **AGILETIC Source Company Handling (`--agile-mode`)**: `cpy` (default): handled like every other company (columns, key and types from the copybook). `infer`: the copybook is ignored; columns and types come from the Step 03 profile and the key is the one Step 03 found valid (the `korg_overrides` row, else the unique column combination found in the data), written as `-- key source: AUTO_DISCOVERED(n)` in the `*_pk.sql` fragment and applied by Step 05. Step 04 must use the mode Step 03 recorded (otherwise it stops: re-run Step 03). The type of every column follows the sheet > data > copybook precedence.

```bash
# Generate DDL scripts in track_vsam/outputs/gen_ddl/
python3 sweep.py vsam gen-ddl

# Generate and immediately execute table DDL in target PostgreSQL database
python3 sweep.py vsam gen-ddl --execute

# Generate DDL for a specific source company
python3 sweep.py vsam gen-ddl --company FDIC

# Standalone module equivalent (run from the repository root):
python3 -m track_vsam.vsam_04_generate_ddl --execute
```

* **Outputs Generated**:
  - `track_vsam/outputs/gen_ddl/all_tables.sql`: Consolidated table creation DDL.
  - `track_vsam/outputs/gen_ddl/all_pk.sql`: Consolidated primary key constraint DDL.
  - `track_vsam/outputs/gen_ddl/<schema>.sql`: Per-schema table DDL.
  - `track_vsam/outputs/gen_ddl/<schema>_pk.sql`: Per-schema primary key DDL.

---

### Step 05: Apply Table DDL (`apply-ddl`)
Deploys `sweep_meta.sql` (from the repository root: `sweep_ctl`, `sweep_delta`, `sweep_stage` and `sweep_meta`) and provisions all target schemas and **tables** in PostgreSQL from the Step 04 table fragments (`track_vsam/outputs/gen_ddl/all_tables.sql`). Since 7.60 Step 05 creates **no keys**: primary keys are created by Step 06 (`load-obj`), and Step 07 only loads data.

Idempotent. `--tables`, `--schemas`, `--dry-run` and `--layer` work as for every step; gold and gold_backup refuse the step without `--allow-ddl`.

```bash
# Apply table DDL across all schemas
python3 sweep.py vsam apply-ddl

# Apply table DDL in background daemon
python3 sweep.py vsam apply-ddl --bg

# Skip re-deploying sweep_meta.sql control schema
python3 sweep.py vsam apply-ddl --skip-meta

# Standalone module equivalent (run from the repository root):
python3 -m track_vsam.vsam_05_apply_ddl
```

* **Outputs Generated**:
  - Log records in `track_vsam/logs/` detailing schema creation and table provisioning.
  - `track_vsam/reports/<db>_vsam_05_apply_ddl_report_<timestamp>.xlsx` (sheet `ProvisionedTables`).
  - PostgreSQL target tables (keyless) ready for Step 06 / Step 07.
* **Exit code**: non-zero if the generated DDL is missing or any statement fails (the whole script runs with `ON_ERROR_STOP`).

---

### Step 06: Apply Primary Keys (`load-obj`)
**New in 7.60, optional.** Creates the primary keys of the tables Step 05 made. The keys come from:

1. the `korg_overrides` sheet of `vsam_master_overrides.xlsx` (**wins** over the copybook key), or
2. the **`pkey` column of the `copybook_mapping` sheet** of `vsam_master_mapping.xlsx` (one row per copybook; columns separated by comma, `;` or `+`; copybook field names or table column names). A **blank `pkey` means the table is keyless**.

Nothing else is a key: the copybook `KEY` / `KEM` groups are no longer read and unique columns are never guessed (the only exception is `--agile-mode infer`, which still discovers keys from the data for AGILETIC sources).

Rules:
* **Skip Step 06 and every table stays keyless** (`run-all --skip-load-obj` does that in one command).
* A key is **not applied** when the data cannot carry it: the S3 data holds duplicate or blank key values (Step 03 `PK_ERROR`), a key column is not in the file, or the table already holds such rows. The table stays keyless, the reason is logged as `PK_NOT_APPLIED` and in the report; it is a warning, not a failure, and the other tables continue.
* `--tables a,b` creates the keys of those tables only; `--exclude t1,t2` (alias `--exclude-tables`) leaves those tables keyless. `--schemas` (alias `--schema`, `--owners`), `--dry-run` and `--layer` work as for every step.
* Idempotent: a table that already has the planned key is `EXISTS`; a table with a different key is reported `DIFFERENT_KEY` and left alone (exit 1).
* Every key is recorded in `sweep_ctl.object_log` (`object_type = 'PK'`, track `vsam`, stage `pk`).

```bash
python3 sweep.py vsam load-obj --layer bronze
python3 sweep.py vsam load-obj --layer bronze --tables stg_achfile_v,stg_ddmast_v
python3 sweep.py vsam load-obj --layer bronze --exclude stg_notefile_v
python3 sweep.py vsam load-obj --layer bronze --dry-run
python3 -m track_vsam.vsam_06_load_obj --layer bronze
```

* **Outputs**: `track_vsam/reports/<db>_vsam_06_load_obj_report_<timestamp>.xlsx` (sheet `PrimaryKeys`: schema, table, columns, status `APPLIED` / `EXISTS` / `BLOCKED` / `DIFFERENT_KEY` / `FAILED` / `TABLE_MISSING`, message) and the end-of-log summary (`keys created`, `keys already in place`, `keys not applied`, `keys failed`).

---

### Step 07: Schema-Segregated Streaming Ingestion & Dynamic Upsert (`load-data` / `load`)
Since 5.4.0 the VSAM loader works exactly like the Oracle loader: temp staging tables, bulk `\copy`, set-based validation in SQL and **one transaction per file** (`track_vsam/vsam_07_pipeline.py`; shared helpers in `engine/pipeline/sweep_loadpipe.py`). A failed file leaves no partial data.

**Staging (7.1.0):** the big staging tables (`_raw<i>`, `_s<i>`, `_ex<i>`) are TEMP tables on the instance's local disk (`--staging temp`) or UNLOGGED tables in `sweep_stage` on the cluster volume (`--staging cluster`); `--staging auto` (default) uses the cluster volume when the **sum of the compressed sizes of the files of the load group** is at least `--staging-min-mb` (default 256). See [Staging of big files](layers_and_promote.md).

Per file, inside one `BEGIN ... COMMIT`:
1. `\copy` the file into an all-text temp table (columns named after the table columns, using the Step 02 column map);
2. each row is routed to its destination schema in SQL (see *Schema Routing Rules*);
3. bad rows are rejected and recorded (see *Rejected rows*);
4. typed temp table, then the upsert (keyed tables) or the snapshot replace (tables without a key);
5. row-count check `read = inserted + updated + unchanged + rejected + duplicates`, otherwise the file rolls back;
6. rejected rows go to `sweep_ctl.load_rejects`, the `sweep_ctl.vsam_load_log` rows (with the S3 metadata) are written and the applied delta is registered, `COMMIT`.

**Keys (7.60).** The loader follows the key that exists in the table: Step 06 (`load-obj`) creates it, Step 07 never creates a table or a key. A table that does not exist fails with "run Step 05 first".
* **Table has a primary key:** only the **valid** records are loaded and upserted; every record that violates the key is **rejected to `sweep_ctl.load_rejects`** (a blank / NULL / placeholder key column: `PK_BLANK` / `PK_SENTINEL`; an entirely empty record: `ALL_NULL`; a duplicate key inside the file: the **last** record wins and the earlier ones are `DUP_IN_FILE`). A file without a key column fails.
* **Table has no primary key** (Step 06 skipped, the table excluded, no `pkey`, or the data could not carry the key): **all** the data is loaded (snapshot replace) and only the records that are **entirely NULL / blank / sentinel / zero** are rejected (`ALL_NULL`). Duplicates are kept.
* `--force-pk` and the Step 03 `pk_error` refusal are gone.

**Keyed tables** are upserted: `INSERT ... ON CONFLICT (key) DO UPDATE ... WHERE (table columns) IS DISTINCT FROM (file columns)`, so only rows that actually differ are updated (`inserted`, `updated`, `unchanged` are counted separately). Rows missing from a newer snapshot are **never deleted**.

**Tables without a key (snapshot replace).** VSAM files are full snapshots, so a keyless table is **replaced**. All files that feed one keyless table are loaded in a **single transaction on one connection** (one `\copy` per file into temp tables, then `TRUNCATE` + `INSERT`, the vsam_load_log rows and `COMMIT`). If any file of the table fails, the whole transaction rolls back and the table keeps its old data (every file of the table is reported `FAILED`).

**Automatic file retry (7.4.4).** A unit (file, or all files of a keyless table) that fails on a stream error or a lost connection is reloaded from the start (`SWEEP_FILE_RETRIES`, default 2; `SWEEP_FILE_RETRY_PAUSE`, default 30 s, doubled each try); the transaction rolled back, so a retry is safe. Data errors are never retried. The result rows have `attempts`.

**Which files are loaded.** Only the newest version per (company, source file). A file counts as already loaded only when `sweep_ctl.vsam_load_log` has `SUCCESS` rows for it, the stored S3 `LastModified`, `ETag` and size all equal what S3 reports now (Step 06 checks the object right before loading and stores the values) **and every table it loaded rows into still holds rows** (a table somebody truncated by hand is loaded again). A changed file is reloaded even with the same name and path; `--reload` forces a reload. A keyless shared table reloads **all** of its files whenever **any** one of them changed; keyed tables load only the changed files. A file older than a snapshot of the same source that is already loaded is `SKIPPED`.

In a **partial run** (`--company`, `--tables`, `--limit-files`) other source files of a shared keyless table may be missing, so replacing a table that already holds rows needs `--force-truncate`. Full runs need no flag.

#### Rejected rows
| Reason | Meaning |
|---|---|
| `BAD_VALUE` | a value does not fit the column type (`pg_input_is_valid`); detail = column and value. Dates such as `9999-12-31` are valid and kept. |
| `NOT_NULL` | NOT NULL column without a value |
| `PK_BLANK` | keyed table: a primary key column is NULL / empty / `nan` / `none` / `null` |
| `PK_SENTINEL` | keyed table: a primary key column is all 9s (`9999`, `9999-99-99`, ...) |
| `ALL_NULL` | keyed table: every column is empty, blank or a 0s / 9s placeholder |

Tables without a key load every row (nothing is rejected for blank or placeholder values). Rejected rows are stored in `sweep_ctl.load_rejects` (reason, detail, record number, the row as JSON) and shown in the `Reject_Summary` and `Rejected_Rows` sheets. **By default a rejected row never fails the file** (`--max-rejects 0`); `--max-rejects N` fails and rolls back a file that reaches N rejected rows.

```bash
# Replace a populated keyless table from a filtered (partial) run - only when you know no other source feeds it
python3 sweep.py vsam load-data --company FDIC --force-truncate --workers 4

# Preview which files would be loaded, without touching the database
python3 sweep.py vsam load-data --dry-run

# Load again even though S3 shows no change / fail files that reach 25 rejected rows
python3 sweep.py vsam load-data --reload
python3 sweep.py vsam load-data --max-rejects 25
```

**Dry run (7.3.2).** `--dry-run` checks EVERY destination schema of every file (all active schemas + `bcs` for a korg-routed file) with the same two checks the real load makes: the table exists and the copybook key is applied where the file has one. A missing table or an unapplied key is a **problem**: logged at error level as `[DRY-RUN] PROBLEM ... table <schema>.<table> does not exist: run Step 05 ...` (one line per missing `schema.table`), counted in the final line `N file(s) checked, M problem(s)`, and the dry run exits non-zero. A dry run with 0 problems guarantees that the real load will not stop at "table does not exist". The bronze manifest drafted by `layers init-manifests` lists every (active schema x table) pair, so Step 05 provisions all of them (e.g. 140 tables, 130 keys on the sample data).

PostgreSQL **16 or later** is required (`pg_input_is_valid`); the loader stops with a clear message otherwise.

#### Schema Routing Rules:
- **No copybook and no korg column**: Loaded **directly into the `bcs` schema**.
- **No copybook, but korg column present**: Segregates records by korg value and routes them into the matching schemas (or `bcs` if unmatched/inactive).
- **With copybook and korg column**: Segregates records and inserts them into mapped schemas based on korg values. Unmapped/inactive schemas are routed to `bcs`.

```bash
# Validate records and dynamic upsert into the tables and keys made by Step 05 (4 workers, background)
python3 sweep.py vsam load-data --workers 4 --bg

# Smoke test: Ingest only the first 2 files
python3 sweep.py vsam load-data --limit-files 2

# Ingest data for a specific source company
python3 sweep.py vsam load-data --company FDIC --workers 4

# Ingest data for specific tables only
python3 sweep.py vsam load-data --tables vsamkorg,stg_ftxref_v --workers 4

# Standalone module equivalent (run from the repository root):
python3 -m track_vsam.vsam_07_load_data --workers 4
```

#### Generated Excel Workbook (`track_vsam/reports/<db>_vsam_07_load_data_report_<timestamp>.xlsx`, plus `track_vsam/outputs/<db>_vsam_07_load_log_<run_id>.csv`):
1. **`LoadSummary` Sheet**:
   - `s3 filename`, `tablename`, `copybook` (name or `NO_COPYBOOK`), `korg column` (name or `NO_KORG`)
   - `total recs`: records read from the file
   - `loaded recs`: valid records applied to the tables (`inserted` + `updated` + `unchanged`)
   - `inserted` / `updated` / `unchanged`: new rows / rows whose values changed / identical rows that were not touched
   - `skipped recs`: rejected records (all reasons, duplicates not included)
   - `rejected by reason`: per-reason counts, e.g. `ALL_NULL = 1, BAD_VALUE = 2, PK_BLANK = 3`
   - `duplicates dropped`: duplicate key rows inside the file (last row wins)
   - `records loaded in mapped schema` / `records loaded in unmapped schema`: per schema as text, `bss01104 = 20, bss01112 = 34` (blank when none)
   - `records loaded in bcs schema`, `load %` (`mapped_loaded / total_records * 100`)
   - `has PK?`, `PK columns`
   - `skipped/failed reason`: the reject summary or the error message, up to 1,000 characters per cell (longer text ends with `...[+N chars]`)
   - `duration`, `status` (`SUCCESS`, `SKIPPED` or `FAILED`), `full s3 uri`
2. **`SchemaBreakdown` Sheet**: pivot of file/table rows by destination schema (`bcs`, `bss01104`, ...) plus `Total`, with a `TOTAL` row.
3. **`Reject_Summary` Sheet**: one row per file, table and reason with the row count and a sample detail.
4. **`Rejected_Rows` Sheet**: the rejected rows (file line number, destination schema, reason, detail, row as JSON, up to 10,000 rows; all of them are in `sweep_ctl.load_rejects`).
5. **`RunOverview` Sheet**: run id, task / success / failed counts, skipped (unchanged / older snapshot), rows loaded, rejected and duplicate counts, reject limit, worker count.

* **Exit code**: non-zero if any file failed to load.

---

### Load the rejected rows again (`load-rejects`, 8.21)

Rows a load could not store are kept, complete, in `sweep_ctl.load_rejects`. After the cause is fixed (a longer column, a missing parent row ...) load only those rows; S3 is not read.

```bash
python3 sweep.py vsam load-rejects --layer bronze --tables bcs.stg_achfile_v --dry-run      # does the load and rolls it back: how many rows would load
python3 sweep.py vsam load-rejects --layer bronze --tables bcs.stg_achfile_v
python3 sweep.py vsam load-rejects --layer bronze --tables bcs.stg_achfile_v --reason BAD_VALUE,NOT_NULL
```

* `--tables` is required; `--schemas`, `--reason` (comma-separated) and `--dry-run` are optional. Bronze only; promote carries the rows on as a new delta.
* The rows go through the same checks as a normal load, one transaction per file and table. Loaded rows are removed from `load_rejects`; the others stay with their new reason (exit code 0).
* **Not loaded again:** `DUP_IN_FILE`, `PK_BLANK`, `PK_SENTINEL`, `ALL_NULL` and the sample rows of a file that failed completely (`file_status = FILE_FAILED`): load that file again.
* **Old rows never overwrite newer data.** When a later run loaded another file of the table, only keys the table does not have are inserted; the others stay as `KEY_EXISTS`. The files of one run count as one delivery, so there a rejected row does update the existing row.
* A table without a key gets the rows added (it is not emptied), unless a later snapshot has replaced it: then they are skipped.
* In the UI: **Loads & Deltas > Rejects > Reload rejected rows** (choose the track and the table in the filters first).

### Step 08: End-to-End Validation & Parity Audit (`validate` / `verify`)
Performs thorough reconciliation and audit:
- Reconciles S3 files against `sweep_ctl.vsam_load_log`.
- Executes exact PostgreSQL row counts (`COUNT(*)` with `--exact-counts`).
- Verifies column structures, data types, lengths, precision, scale, and PK constraint status against copybook specifications (or reports `TABLE_UNCONSTRAINED` if PK constraints were not deployed). Tables whose columns were inferred from the data (no copybook) are audited too.
- A file routed entirely to the fallback `bcs` schema counts as loaded.
- **Exit code**: `1` when a file is not loaded, a column is missing, a type mismatches, or the database catalog cannot be queried; `0` otherwise.

```bash
# Fast validation using PostgreSQL catalog approximations
python3 sweep.py vsam validate

# Full exact parity audit using live COUNT(*) queries in background
python3 sweep.py vsam validate --exact-counts --bg

# Validate specific tables
python3 sweep.py vsam validate --tables vsamkorg --exact-counts

# Validate specific schema
python3 sweep.py vsam validate --schema bss01001 --exact-counts

# Standalone module equivalent (run from the repository root):
python3 -m track_vsam.vsam_08_validate --exact-counts
```

* **Outputs Generated**:
  - `track_vsam/reports/<db>_vsam_08_validate_report_<timestamp>.xlsx`: sheets `FileReconciliation`, `RowCounts`, `ColumnAudit`, `TypeAudit`, `PKAudit`, `Ledger`, `FE_Changes`.

---

## 3. Practical Operational Recipes

### Recipe 1: Recovering from Network Interruption
If a network disconnect occurs during VSAM ingestion:
```bash
# 1. Inspect status
python3 sweep.py status

# 2. Check if the job is still alive or stopped
# If needed, terminate stale database sessions:
python3 sweep.py stop --kill-db

# 3. Resume ingestion:
# VSAM re-processes every file in the load matrix: tables with a PK are upserted, tables without a PK are
# replaced by the snapshot (the interrupted run never touched them, thanks to the staging swap).
python3 sweep.py vsam load-data --workers 4 --bg
```

### Recipe 2: Initial Load followed by Delta Loads
Primary keys are applied by Step 05 before the first load, so later snapshots upsert:
```bash
# Step 1: initial load (into the tables and keys made by Step 05)
python3 sweep.py vsam load-data --workers 4 --bg

# Step 2: validate ingested row counts
python3 sweep.py vsam validate --exact-counts

# Step 3: subsequent delta ingestion upserts on the PKs
python3 sweep.py vsam load-data --workers 4 --bg
```

### Recipe 3: Multi-Track Overnight Ingestion
To run Oracle and VSAM pipelines sequentially overnight with automated logging:
```bash
python3 sweep.py run-all --track all --workers 4 --bg
python3 sweep.py monitor -w

# A failing step stops the pipeline and the job finishes as ERRORED (check `python3 sweep.py status`)
```
