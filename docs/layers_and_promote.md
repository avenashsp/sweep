# Medallion layers, promote and migrate

SWEEP fills **four PostgreSQL databases in ONE Aurora cluster**, one per layer, in a fixed chain:

| Layer | Database name | Holds | Filled from |
|---|---|---|---|
| `bronze` | `PGDATABASE_1` | all Oracle tables + all VSAM tables (raw, a copy of the source) | **S3 (the only layer that reads S3)** |
| `silver` | `PGDATABASE_2` | all Oracle tables + the VSAM tables the data models read + the model **output** tables | bronze |
| `gold` | `PGDATABASE_3` | all Oracle tables + the model output tables (the gate / rehearsal) | silver |
| `diamond` | `PGDATABASE_4` | all Oracle tables + the model output tables - **the only database the application and the FE team use** | gold |

Load order is always **bronze -> silver -> gold -> diamond**. S3 files are read **once** (into bronze), for Day-1 and for every Day-2 delta / snapshot. The Database team owns every layer; the application and the FE team change data, tables, columns and triggers directly in **diamond**, so the pipeline must never damage diamond: promote never deletes single rows, and a copy never overwrites diamond. The one exception to "never replaced": an Oracle table **without a key** arrives as a full snapshot, so its content is replaced in every layer, diamond included.

## Rules of the layer commands

* **`public` is out of scope everywhere.** One list, `EXCLUDED_SCHEMAS` in `engine/core/sweep_common.py` (`pg_catalog`, `information_schema`, `pg_toast`, `public`, `sweep_ctl`, `sweep_delta`, `sweep_meta`, `sweep_stage`), is used by every count, comparison, validation, manifest draft, objects report and summary. `public.dual` (the one-row view the translated Oracle views select from) is still created, but never counted, compared or reported.
* **`layers accept-drafts [--layers silver,gold,diamond] [--dry-run]`** accepts the drafts of `layers scan-models`: a `.bak` of each manifest is kept; `silver_vsam_tables.draft.csv` (silver only) and `model_output_tables.draft.csv` (every layer) get `enabled=true`, missing rows are appended, and a model output whose table is also an Oracle row of the **silver** manifest (for example `bcs.bank`, written by DM02) turns THAT row into `track model_output`. It prints the rows added / changed per layer. `layers init-manifests` mentions it in its closing message.
* **Diamond's `objects: report`:** diamond only REPORTS missing source views (for example `bcs.v_active_rate_tiers`) because the Database team owns diamond; nothing is created there.
* **Stream transport:** the key stream of the diamond superset check and the stream fallback of `promote` use the COPY **text** format on both sides (`\.` can never become a row); the number of rows the source sent is compared with the number loaded, and a difference is an error ("transport defect"), never "one missing key per table".
* **`promote --dry-run`** counts the columns a model DDL replay WOULD add as present, so it predicts the real run; a real column difference that no replay or FE rule covers still fails.
* **A keyless `model_output` table** is a plain insert on a full copy into an EMPTY target (like every track); a keyless target that already has rows still fails.
* **Order when you build gold and diamond by hand:** DDL, source views, keys (`oracle load-obj --stage pk`), FE files, data, remaining objects (indexes, foreign keys), validate. `chain` runs the key stage of a layer automatically before it applies that layer's FE files.

## First promote into an empty target = a plain INSERT

A **full copy** (the baseline: first promote into a fresh database, `promote --full`, the collapsed part-file entries) into a table with a key does not need the keyed upsert when the target is empty. The apply script therefore decides **inside the transaction**: it locks the target (`LOCK TABLE ... IN SHARE ROW EXCLUSIVE MODE`, so a concurrent writer cannot add rows between the probe and the insert), probes `SELECT NOT EXISTS (SELECT 1 FROM <target>)` (never `count(*)`), stores the answer in the psql variable `tgt_empty` (`\gset`) and contains both variants behind `\if :tgt_empty ... \else ... \endif`:
* **empty target:** `INSERT INTO <target> (<cols>) SELECT <cols> FROM _stg` - no `ON CONFLICT`, no `_existing` anti-join, no `IS DISTINCT FROM`, and the per-key duplicate / alternate-key pass is skipped. Counts: inserted = rows, updated = 0, unchanged = 0. Partitioned parents work (the insert routes the rows). A duplicate key is **not hidden**: the INSERT fails, the transaction rolls back, the table stays untouched and the error is reported through the normal FAILED path.
* **non-empty target:** the unchanged keyed upsert.
Both transports (`program` and `stream`) run the block (it follows the data in the stream transport). Deltas, `replace` / `insert_only` / `keep_target`, keyless tables, the delta capture rule for full copies, the sequences, the registry and the ledger work as always. The Oracle / VSAM loaders do not use this shortcut. `--dry-run` reports all rows as inserted for an empty target.

## Staging of big files and big promotes

**Why the local disk can fill up.** A staged load or promote apply is ONE transaction that stages the rows in `CREATE TEMP TABLE ... ON COMMIT DROP` tables. A temp table lives on the DB **instance's small local disk** (on Aurora, `FreeLocalStorage`), and PostgreSQL deletes the file of a dropped or truncated table only at **COMMIT**. So `DROP TABLE _stg` / `TRUNCATE _raw` between chunks frees nothing until the file's transaction ends: the staging of **all** chunks is on disk at once. The error is `could not extend file "base/<db>/t36_<n>" with FileFallocate(): No space left on device` (a `t<backend>_<n>` file is a temp table); the S3 "Connection reset by peer" printed before it is a consequence (psql aborted, the pipe closed). Chunking (`--chunk-rows`) bounds memory and sort work, not this disk use. `promote` has the same problem for a big full copy or a big delta.

**What SWEEP does.** The BIG staging tables - raw rows (`_raw`), typed rows (`_stg`), the existing-keys table (`_existing`), promote's `_novel` table; VSAM `_raw<i>`, `_s<i>`, `_ex<i>` - can be **UNLOGGED tables in schema `sweep_stage`** of the layer's own database: Aurora keeps them on the auto-growing **cluster volume** and they write no WAL. Names are unique per load (`"sweep_stage"."_raw_<token>"`), created inside the transaction (a failed file or a killed connection rolls them back) and dropped explicitly before the COMMIT. The small bookkeeping tables (`_c`, `_rej`, `_route`, ...) stay TEMP. Everything else is the same with both: transactions, counters, rejects, the row-count check, ledger / history rows, delta capture, registry.

| | |
|---|---|
| `--staging auto\|cluster\|temp` (env `SWEEP_STAGING`, default `auto`) | `temp` = always TEMP tables on the local disk, `cluster` = always, `auto` = by size |
| `--staging-min-mb N` (env `SWEEP_STAGING_MIN_MB`, default 256) | the `auto` threshold |
| flag > env > default | on `oracle load-data`, `vsam load-data`, `promote` and `chain` (`chain` passes them to the bronze loads and every promote hop) |

`auto` for a **load**: the compressed S3 size of the file (VSAM: the **sum** of the files of that load group) >= the threshold -> cluster. `auto` for a **promote** apply: the estimated staged volume = `pg_relation_size` of the **source** delta table (a delta) or of the **source** table (a full copy, a model output compare; a partitioned table counts its partitions), read in the source layer's database - an **uncompressed** size, so the same number is a lower bar than for a compressed S3 file. The log line of every load and apply names the choice (`staging: cluster because 4,600 MB >= 256 MB` / `staging: temp`); the end-of-step summaries count the files / applies staged on the cluster volume. Cost note: cluster storage is slower than a local temp file and billed per I/O on standard Aurora, so only big work uses it. `--fast-bulk` has no staging.

**The schema** `sweep_stage` is created by **migration 5** (`python3 sweep.py migrate --layer X`; also in `sweep_meta.sql` for a fresh install). Cluster staging in a database without it stops with `run python3 sweep.py migrate --layer X or use --staging temp`; the schema is never created silently. Every catalog scan (validators, reconcile, `layers check`, sync-manifests, schema-obj, the audit-column scan, Step 07 / 08) ignores it, and the DDL event functions (`fn_capture_ddl`, `fn_record_ddl_history`, `fn_record_ddl_drop_history`) skip it, so thousands of create / drop events never fill the immutable `sweep_ctl.ddl_history` or a model's DDL capture.

**Leftovers.** A process killed during a load can leave a committed staging table only if the connection survived the commit - normally nothing is left. `python3 sweep.py layers cleanup-stage --layer X [--all-layers] [--dry-run] [--lock-timeout 2s]` lists every table in `sweep_stage` with its size and drops it (a table that cannot be locked in time is reported as LOCKED and skipped; exit 1); a table another session can SEE was committed, so it is a leftover (a running load's tables live in its open transaction and are not visible). `layers check` has an item **staging leftovers** (WARN with the count).

## Audit columns and model DDL replay

Promote copies the six canonical audit columns **as data** (a row keeps its `createdby_m` of `dcc_migration` / `fe_migration` and its dates), sets the session tag by track and never writes a literal into `createdby` / `createddate` / `modifiedby` / `modifieddate`. Before the rows of a table a data model changed in silver are copied, promote **replays the model's DDL** (table / columns / constraints / indexes / audit trigger, idempotent, never a drop) in the target. Details: [audit_columns.md](audit_columns.md) and [data_models.md](data_models.md).

## 1. Layer profiles - `settings/sweep_layers.json`

`settings/sweep_layers.json` (no secrets) lists the layers in chain order with `name`, `upstream`, `manifest`, `trigger_mode`, `lock_timeout`, `statement_timeout`, `conflict_policy`.

* **Settings file:** `settings/sweep_settings.env` is the one git-ignored file for all layers: host, port, user and password once, and the database name of each layer as `PGDATABASE_1` (bronze) to `PGDATABASE_4` (diamond). There are no default names; a job without one stops and names the variable.
* **Older layer names in FE files:** files written with `-- sweep:layers silver,gold_backup,gold` or `silver,gold,app` keep working: SWEEP reads both as silver, gold, diamond. New files use the current names.
* **`--layer`** names the layer a command works on. The Oracle and VSAM steps and `run-all` work on **bronze** without it, `fe-ddl apply` on silver. The other commands that touch one layer need it. `SWEEP_LAYER` may supply it - except for `diamond`, which must always be named explicitly with `--layer diamond`. Steps 01-03 (metadata only) are layer independent; Step 04 uses the layer for its output folder.
* **Database guard:** a step refuses to run (exit code 3) when `current_database()` is not the database configured for its layer, or when the database was set up as another layer. `migrate --layer X` records the layer once in `sweep_ctl.layer_identity`, so two swapped names in the settings file are found before anything changes.
* **Per-layer outputs:** generated DDL goes to `outputs/.../<layer>/` (`pre_load/<layer>`, `post_load/<layer>`, `gen_ddl/<layer>`, `ddl_fragments/<layer>`); reports carry the database name.
* **All layers have the same rules (8.52).** The steps, `fe-ddl`, `promote` and `chain` may create and change tables in every layer, without a time limit for a statement and with 30 s for a lock (`lock_timeout`, `statement_timeout`). A step still only touches the tables of the layer's manifest. An `allow_ddl` value in an older `sweep_layers.json` has no effect.
* **The load steps (Oracle 06, VSAM 07) fill bronze only:** `--layer silver|gold|diamond` is refused with the `promote` command to use instead.

## 1a. Extra layers after diamond

Besides the four main layers you can have any number of extra layers, with any name: complete copies of `gold` or `diamond`, for example `diamond_1`.

```bash
# 1. create an EMPTY database on the same server (pgAdmin); do not create schemas in it
python3 sweep.py layers add --name diamond_1 --database <name>        # 2. tests the connection, writes LAYER_5 / PGDATABASE_5 to settings/sweep_settings.env
python3 sweep.py layers copy --from diamond --to diamond_1 --dry-run      # 3. check first: size, target, differences, what blocks the copy
python3 sweep.py layers copy --from diamond --to diamond_1 [--workers 4] [--bg]
python3 sweep.py promote --from gold --to diamond_1                   # later: apply the new deltas of gold (typed confirmation, like diamond)
python3 sweep.py layers remove --name diamond_1                       # takes it out of the settings; the database is never deleted
```

In the UI: *Settings > Databases* and *Promote & Purge > Extra layers*.

* **What is copied:** schemas, extensions, types, tables with partitions, rows, sequence values, keys, indexes, foreign keys, views, functions, triggers, permissions and the SWEEP history (`sweep_ctl`). Not copied: stored deltas (`sweep_delta`), staging, publications, subscriptions and large objects.
* **One point in time:** the whole copy reads one snapshot of the source, which stays in use. The rows are streamed from database to database; they never touch the disk of this machine. A long copy of a busy source keeps old row versions there until it ends, so prefer a quiet time.
* **Conditions:** the source is filled, its last promote succeeded and no SWEEP job is writing to it. This machine needs `psql`, `pg_dump` and `pg_restore` at least as new as the server; `python3 sweep.py check` tests it.
* **Overwriting:** an extra layer that is not empty needs `--replace`. Everything in that database is deleted first. In the web UI you type the database name to confirm.
* **Afterwards** row counts and objects are compared with the source. Only then is the database marked as that layer. A copy that failed is never used by any other command: fix the reason and run the same command again, it goes on where it ended (section 5).
* **Rules:** an extra layer has the rules and the table list (`manifest/diamond_tables.csv`) of `diamond` and its upstream is `gold`. Different values go into an optional entry in `sweep_layers.json`, for example `{"name": "diamond_1", "statement_timeout": "2h"}`; the UI writes it in *Settings > Databases > Layer profiles*. The database name is only in the settings file.
* **`chain` fills only the four main layers.** Update an extra layer by promote or by a new copy. `promote --purge` does not wait for extra layers; when deltas it still needs are gone, promote says so and you make a new copy.
* Changes made directly in `diamond` reach the extra layer only with a new copy, because promote reads from `gold`.
* **Lines in the settings file:** `LAYER_n` and `PGDATABASE_n` belong together, `n` is 5 or higher. They are read from the file only, not from the shell.

## 2. Manifests - `manifest/<layer>_tables.csv`

Columns: `track` (`oracle` | `vsam` | `model_output`), `schema`, `table`, `promote_mode` (`upsert` | `replace` | `insert_only`), `conflict_policy` (`source_wins` | `keep_target`), `enabled`, `kind` (`table` | `partitioned` | `partition`), `parent` (only for a partition). Short description: [manifest/README.md](../manifest/README.md). The lists can be edited as a table in the web UI (File Explorer).

A layer only ever touches the tables of **its own manifest** - tables the application or FE team created in diamond are never touched.

| Command | What it does |
|---|---|
| `python3 sweep.py layers init-manifests [--force]` | Drafts the manifests from the inventory: bronze = all Oracle + **every VSAM (active schema x table) pair** (the tables of the load matrix in every active schema of the `schema_mapping` sheet + `bcs`: the SAME list Step 04 generates and Step 07 requires, because rows are routed by `korg` to any active schema; e.g. 150 Oracle + 14 tables x 10 schemas = 140 VSAM rows), silver / gold / diamond = all Oracle. Existing (reviewed) manifests are kept unless `--force` (a `.bak` is kept). Keyed tables get `upsert`, keyless Oracle tables `insert_only`, keyless VSAM tables `replace`. A VSAM table counts as keyed when the Step 02 load matrix has a key for it **or** (when it has none) the Step 03 profile found a valid key - including the `AUTO_DISCOVERED` key of `--agile-mode infer` that Step 04 plans, which therefore drafts `upsert`, not `replace`. |
| `python3 sweep.py layers scan-models [--models-dir <path>]` | Reads the data models of `data_models/` (default) - the `SWEEP_MODEL` header of each script is the truth, only a script without a header falls back to scanning the SQL inside its strings - and **drafts** `manifest/silver_vsam_tables.draft.csv` (VSAM tables the models read) and `manifest/model_output_tables.draft.csv` (tables they write), plus `manifest/models_scan.json`. Drafts have `enabled=false`; **nothing is applied automatically** - a person reviews them and accepts them with `layers accept-drafts` (or copies single rows into the manifests). The scripts are only read, never run. `layers init-manifests` also writes these drafts from the headers, and `models_scan.json` lists outputs that collide with a loaded table (a model output must have its own name). See [data_models.md](data_models.md). |

### Partition children and objects

* **`kind` / `parent`** (columns 7 and 8 of the tables manifest; empty means `kind=table`): `partitioned` = a parent, `partition` = a child with `parent=schema.table`. `layers init-manifests` drafts the children of every partitioned Oracle table from `oracle_01_metadata_partitions.csv` with the ONE naming function Step 04 uses (`sweep_common.partition_child_names`: one child per metadata row + the `pdefault` DEFAULT partition of a RANGE table without MAXVALUE). `layers sync-manifests` writes the children (any depth) and objects found in a layer's database but missing from its manifests to `manifest/<layer>_tables.additions.csv` / `_objects.additions.csv` (never edits a manifest, never touches data).
* **Promote** moves the data ONCE, through the parent (one COPY, one routed INSERT). `partition` rows are never promoted by themselves; `--tables <child>` runs the parent and says so in the log. Before any row of a partitioned parent moves, every child the manifest lists under it must exist under that parent in the target database, otherwise the table fails with a message naming the child and nothing is copied. Validation (same place as before): a partition row whose parent is not in the same manifest, a duplicate row or an unknown kind is an error. Every other consumer of the manifest (reconcile, check, validate, registry, loaders, monitor, scan-models) asks `manifest_rows(layer, kinds=...)` and by default gets tables and partitioned parents only.
* **Objects manifest** `manifest/<layer>_objects.csv` (`object_type, schema, name, reads, source, enabled, note`) and **`python3 sweep.py layers schema-obj --layer X [--objects s.n,...] [--dry-run]`**. Views are never promoted; each layer creates its own. An object is created only when EVERY name in `reads` is an enabled table / partitioned parent of that layer's manifest that exists in the layer's database, or another eligible view of the same layer (a partition child is not a valid target); otherwise it is skipped and reported with the exact dependency (`not eligible: table s.t is not in the silver manifest` / `... does not exist yet in silver`; a cycle between views is reported too). Schema-level objects only (types, sequences, functions, procedures, views, materialized views; PK / AK, checks, indexes, FK and triggers are TABLE-level objects applied by Oracle Step 07; VSAM keys by VSAM Step 06). Order: types, sequences, functions / procedures, views (topological), materialized views; `CREATE OR REPLACE` / existence checks make a re-run a no-op (`UP_TO_DATE`), one transaction per object, a failure is reported and does not stop the others, every object of a run - applied, failed AND skipped - is a row of `sweep_ctl.object_log` (migrations 4 and 6; see below). `--dry-run` = the eligibility analysis plus a trial creation in a rolled-back transaction; a view that reads another view of the run is tried together with the views it reads (created inside the same rolled-back trial), and an object that reads one that failed is reported `TRIAL_SKIPPED`. Objects with `source=fe` (created by FE files) are only checked (`FE_PRESENT` / `FE_MISSING`); `schema-obj` never executes FE files. The key `"objects": "apply" | "report"` of a layer in `sweep_layers.json` (default `apply`, but `report` for the LAST layer, diamond = owned by the application) decides whether a layer creates objects or only lists MISSING / EXTRA ones and never runs DDL.
* **Normally nobody runs `schema-obj`:** Oracle Step 07 creates the views and sequences in bronze, the day 1 copy takes them along. Use it to repair one object (`--objects schema.name`), to bring back a view an FE file dropped, or for a layer you build by hand. A view that an FE file dropped or changed is left alone unless you name it.
* Only **views and sequences** of the Oracle dump are translated. Functions, procedures, types and materialized views are in the objects manifest with `enabled=false`, packages and synonyms in `objects_untranslated.draft.csv`: somebody writes them for PostgreSQL.
* **`chain`** calls `schema-obj` after each layer's data step: bronze after the loads, silver after the models ran (views on model outputs are created in the same run), gold / diamond after their promote. `--skip-objects` switches it off. A failed or ineligible object never fails the chain; it is reported in the chain log.

### Validators: partitions, completeness, post-promote verification

* **`Partitions` sheet** in the reports of Oracle step 08, `sweep.py validate` and `layers reconcile`: `parent, partition, rows_source, rows_target, indexes_source, indexes_target, status, note`, one row per partition child (from the `kind=partition` manifest rows plus any child found in a database). Counts are **exact** counts of the child table (the approximate `pg_class` numbers stay only in the quick summary and are labelled approximate). Status: `OK`, `ROWCOUNT_MISMATCH`, `MISSING_IN_TARGET`, `EXTRA_IN_TARGET`, `INDEX_MISMATCH` (index names and normalised definitions of the same partition in the upstream layer; the note lists missing / extra / different ones), `DEFAULT_PARTITION_ROWS` (a warning: rows in a DEFAULT partition mean a child partition is missing). A parent's count must equal the sum of its children (a row `(sum of children)` with `ROWCOUNT_MISMATCH` when it does not). Failures count like the table result: enforced for the Oracle and model-output tracks, informational for VSAM outside silver and for diamond (where the application adds rows: a target with more rows is not a mismatch there). Every summary lists **separate totals**: tables, partitioned parents, partitions, views, other objects (views are never row-counted). **Oracle step 08** compares the child set with `oracle_01_metadata_partitions.csv` (names through the Step 04 naming function) and also reports children that exist in PostgreSQL only / in the dump only.
* **Manifest completeness** (`layers check`, item *manifest completeness*, FAIL when violated; `chain` runs the same function before every hop and lists the differences as a warning): (a) every enabled row (table, partitioned parent, partition, object) of the upstream layer is an enabled row of this layer's manifest - a deliberate exclusion is `enabled=false`, never an omission; (b) every enabled table / partitioned parent / partition of this layer's manifest exists in its database (in the chain only the ones the upstream layer also lists, so tables an FE file creates later are not listed); (c) every partitioned parent has all its manifest children in the database. The hop still runs for all tables that both layers have.
* **Post-promote verification** after every `promote` (and so every chain hop): for the tables it applied, exact row counts source vs target per table and per partition for the Oracle and model-output tracks, the partitions' index sets, and rows in a default partition.
  * **Missing rows** (or a missing partition) are an error: `GAP <table>: ...` in the log, `verification: ...` in the table's message, exit code 1. The data is not rolled back.
  * **More rows than in the source** (for example rows an FE file added), other indexes and rows in a default partition are a **warning**: `EXTRA <table>: ...`, exit code 0.
  * diamond stays informational (the application changes it) and so does VSAM.
* **Objects** (`layers check` item *objects*, a `Objects` sheet and a component in `validate`): eligible objects that `schema-obj` has not created and objects that exist but are not in the manifest, or were created although a dependency is not in the layer's manifest, are WARN (never a failure). In a layer with `"objects": "report"` nothing is created, they are only listed.

## 3. Capturing the delta while bronze loads

While Oracle Step 06 or VSAM Step 07 loads a file into bronze, the rows that were **really applied** (inserted or changed, after the "only if different" filter) are copied into an **unlogged table** of the `sweep_delta` schema of the same database - `sweep_delta."<schema>__<table>"` with the table's columns plus `_seq`, `_op` (`'I'`/`'U'`) and `_row_no` - and registered in `sweep_ctl.delta_registry` (run id, strictly increasing sequence number per table, source URI(s), rows inserted / updated, captured columns, status).

If the target table was **empty** before the load (a Day-1 style load) or `--full` is given, no copy is stored: the registry row says `full_copy` and the promote hop copies the whole source table (no doubled storage). Keyless VSAM tables (snapshot replace) are always registered as full copies; keyed VSAM tables capture a delta per destination schema.

**Delta batches.** A big keyed Oracle file is loaded in committed batches (`SWEEP_DELTA_BATCH_ROWS`). Each batch is its own transaction: it takes its own sequence number, captures the rows it applied and registers its own `delta_registry` row (`delta batch i/N`), so the batches that are committed are always in the registry - promote applies them in sequence order, one hop per batch, even when a later batch failed. The first batch into an empty table is a full copy. `load_history` / `load_log` and the sequence move are written once, in the finishing transaction.

## 4. `promote` - moving data one hop

```
python3 sweep.py promote --from <layer> --to <layer> [--tables a,b] [--schemas s1,s2] [--full] [--dry-run] [--workers N] [--transport auto|program|stream]
                         [--staging auto|cluster|temp]
python3 sweep.py promote --status [--tables ...] [--schemas ...] [--limit N]
python3 sweep.py promote --purge [--layer bronze|silver|gold] [--dry-run]
```

* **One hop only** (`--from silver --to diamond` is refused). Tables are processed **parent-first, level by level** (FK metadata of Step 01 + live FKs), workers in parallel inside a level.
* **Transport:** the target `psql` runs `\copy _raw FROM PROGRAM 'psql -d <source> -c "COPY (...) TO STDOUT"'` (client side, no extension). If `FROM PROGRAM` cannot run, `--transport stream` (or `SWEEP_PROMOTE_TRANSPORT=stream`; `auto` falls back by itself) makes Python pipe the source `psql` into the target `psql`'s stdin - same staged script, same transaction. `postgres_fdw` was considered and not used: it needs an extension, a server object and user mappings in every database (DDL the Database team would have to grant on diamond).
* **Same staged pipeline as the loads:** validation (`pg_input_is_valid`), rejects in `sweep_ctl.load_rejects`, only-if-different upsert, row-count check (`read = inserted + updated + unchanged + rejected + duplicates`), **one transaction per table**, `sweep_ctl.promote_log` row (run id, source / target layer, table, mode, inserted, updated, unchanged, rejected, status, timestamps). The target records **its own delta** for the next hop.
* **Order and gating:** deltas are applied per table in **strict sequence order** (N+1 never before N; a gap is an error that asks for `--full`). A layer takes a table only if the previous layer applied that delta successfully; a failure stops that table's chain while other tables continue. **gold is the gate:** diamond only reads what gold applied. Re-running is idempotent and resumable.
* **Modes:** `upsert` (changed rows only), `insert_only` (keyless: insert rows the target does not have; keyed: new keys only), `replace` (atomic `TRUNCATE` + `INSERT` in one transaction). A keyless **model output** table is replaced as a whole, in diamond too: rows the application changed there are lost, so give such a table a primary key (or `insert_only` in the manifest). A keyless table with `upsert` is accepted for a **full copy into an empty target** (a plain insert; the keys come later from Step 07); with rows already in the target it fails (`... already has rows: use insert_only or replace`).
* **Oracle tables without a key:** each delivery is the full table, so a full copy **replaces** it (`TRUNCATE` + `INSERT` in one transaction) in silver, **gold and diamond**. Only when neither layer has a unique index on the table; an empty source never empties the target.
* **Insert-only tables (`SWEEP_INSERT_ONLY_TABLES`, default `brokeraccountdetail`):** plain inserts, no upsert; a row whose key is taken goes to `load_rejects` (`DUPLICATE_KEY`). A Day 2 delta (one batch of the load) is one transaction. The Day 1 full copy is committed in pieces of about `SWEEP_DELTA_BATCH_ROWS` rows and needs an empty target; run promote again after an interruption and it goes on after the last committed piece.
* **Model outputs** (`track=model_output`): the data models of `data_models/` run in silver (`python3 sweep.py models run`, see [data_models.md](data_models.md)); then `promote --from silver --to gold`, then `--to diamond`. Upsert on the primary key of the **changed rows only** (`IS DISTINCT FROM`). When a model has no SUCCESS newer than its latest silver input delta, `promote --from silver` says so and promotes the rows of its last successful run. A table that a load **and** a model fill (`bcs.bank`: Oracle and DM02) gets the deltas of the load first and then what the model changed in its own columns (`output_columns` in the header of the model).
* **`--status`** prints the delta x layer matrix (`SUCCESS` / `FAILED` / `PENDING` / `BLOCKED`). **`--purge`** removes delta tables once **every** later layer applied them plus `SWEEP_DELTA_RETENTION_DAYS` (default 14); the registry rows stay. `--layer` limits it to one layer; a dry run lists the deltas of every table.
* **`--full`** copies the whole source table (baseline or resynchronization) instead of the deltas.
* **FE files and promote:** FE files run in silver (never in bronze) and then in gold and diamond (`fe-ddl apply --layer gold`). When the target of a hop silver -> gold / gold -> diamond lacks FE files that the source layer already applied, `promote` names them and goes on: a table that needs them fails, the others move on. `chain` applies them first. **bronze -> silver applies the FE rules of silver** (`ignore-column`, `rename-column`, `default-column`, `skip-table`) while it stages the bronze delta. Columns and tables that an FE file dropped or renamed need no rule. A bronze column that is missing in silver for any other reason is still schema drift. See [fe_ddl.md](fe_ddl.md).
* **`sweep_ctl.load_history`:** every load attempt - an S3 file (Oracle Step 06 / VSAM Step 07) or a promote hop - is one append-only row (run id, track, layer, source, uri, table, SUCCESS / FAILED, rows read / inserted / updated / unchanged / rejected / duplicates, `rows_before` on the first row of a table = its ledger baseline, S3 metadata, start and end), written **inside the load transaction**; a failed attempt gets a FAILED row of its own.

### Diamond safeguards (diamond is live)

* **Schema drift check before every table:** a column missing in the target fails **that table** with a clear message (no automatic `ALTER`); extra target columns are fine when nullable or defaulted - an extra `NOT NULL` column without a default fails the table and is listed.
* **Conflict policy per table:** `source_wins` (default) overwrites rows with the same key (only if different); `keep_target` inserts new keys only (`ON CONFLICT DO NOTHING`). `--dry-run` shows inserted / updated / unchanged per table without writing.
* **Sequences:** after every apply the identity / serial sequences of the touched table are advanced to `GREATEST(current value, max(column))` - never backwards.
* **Triggers:** `trigger_mode` per layer (default `auto` = `session_replication_role = replica`, else the user triggers of the table are disabled inside the transaction). **FE / application triggers do not fire during pipeline loads.**
* **Locks:** diamond and gold use a short `lock_timeout` (5 s) and a `statement_timeout` for every statement, with retry and exponential backoff; one small transaction per table; no lock is held across tables.

## 5. `chain`

```
python3 sweep.py chain [--until bronze|silver|models|gold|diamond] [--skip-models] [--models a,b] [--force-models] [--skip-objects]
                       [--tracks oracle,vsam] [--skip-load] [--skip-inventory] [--workers N] [--staging auto|cluster|temp] [--tables ...] [--schemas ...] [--dry-run]
```

**One schema.** `--schemas s1,s2` (aliases `--owners`, `--schema`; case-insensitive, combines with `--tables`) narrows `promote`, `promote --status` and `chain` to every table of those schemas; a schema that is not in the target manifest is an error before anything moves. In `chain` it also limits the bronze loads (`oracle load-data` / `vsam load-data --schemas`): when the schema belongs to one track only, name it with `--tracks` (the other track would refuse an unknown schema). `chain` still names tables that miss in a manifest and runs the data models unless `--skip-models` is given. With `--tables` or `--schemas` an empty layer is not copied: the listed tables are created and the chosen ones filled. Example for one schema all the way: `python3 sweep.py chain --until diamond --schemas BSS01001 --tracks oracle --skip-models`, or `--skip-load` when bronze is already loaded.

One command for the first day and for every later one.

**Table lists:** when `manifest/<layer>_tables.csv` does not exist, `chain` (and `layers copy` into a main layer) creates it first, as `layers init-manifests` and `accept-drafts` would do. Existing lists stay as they are. A table that is in bronze but in no list, because its track was loaded later, is added. In bronze a list only leaves out rows with `enabled=false`.

Then `chain` looks at each layer:

| The layer | What `chain` does |
|---|---|
| is empty (only the control tables of SWEEP) | **copies the whole layer before it** (`layers copy`) |
| has a copy that did not finish | goes on with that copy |
| has data | **promotes the deltas** |

The order of a run:

```
new DDL dumps / copybooks, file list, new tables and columns in bronze -> load bronze from S3 (raw, no FE files)
  -> silver: copy, or new tables and columns + deltas -> FE files -> RUN THE DATA MODELS
  -> gold: copy, or new tables and columns -> FE files that change the structure -> deltas and model outputs -> FE files that change rows
  -> diamond: the same as gold
```

### Day 1: the copy

* **What goes along:** everything the layer before has, with keys, indexes, foreign keys, views, functions and the SWEEP history (`sweep_ctl`), so the next delta is applied exactly once. In silver and gold that includes what the FE files and the data models did.
* **What stays behind:** tables that the list of the source has and the list of the target does not enable, for example the VSAM tables no data model reads, together with the views and foreign keys that need them. Without a table list everything is copied.
* **One point in time.** The rows are streamed from database to database, big tables in pieces; the keys and indexes are built afterwards.
* **It goes on after a stop.** The finished pieces are kept in the schema `sweep_copy` of the target, which disappears at the end. The next run copies only what is missing or has changed in the source since. If the structure of the source changed, the copy starts again.
* **Until it is complete** no other command uses the layer.
* **Diamond with data is never overwritten**, not even with `--replace`. Silver and gold can be replaced in a terminal: `python3 sweep.py layers copy --from silver --to gold --replace`.

### Day 2: new tables and columns

Put the new Oracle DDL dump (everything, or only the new tables) into `track_oracle/inputs/`, or a copybook into `track_vsam/inputs/copybooks/`. The chain sees that the file is new or changed and:

1. reads it (Step 01), lists the files (Step 02) and creates the new tables in bronze with their keys and indexes; new Oracle columns are added; new and changed views and new sequences are created in every layer after its data step;
2. adds the new tables to the table lists of the layers (a `.bak` is kept); a VSAM table goes to silver only when a data model reads it;
3. creates in each later layer what is listed and missing, with the definition it has in bronze, before the FE files and the rows.

Nothing is dropped or changed here. A table with `enabled=false`, and a table or column that an FE file dropped or renamed, is not created again. What somebody dropped **by hand** in a later layer is not created again either: the chain names it, and you decide (add it, set `enabled=false`, or drop it with an FE file).

**A table a layer never got** (new, or enabled in its list later) gets the whole table on the first promote, not only the deltas that are still stored. A file that belongs to no known table is a warning. `--skip-load` skips steps 1 and 2.

### FE files that change rows

In gold and diamond the due FE files run up to the first one that inserts, updates or deletes rows. Then the deltas move, then the other files run in their order: an `UPDATE` in an FE file sees the rows of today. A table that failed because one of these files had to create something first is promoted once more. In silver all FE files run after the deltas.

**A failure does not stop the chain (8.52).** A failed file, table, FE file or data model stays open and the next run tries it again; everything else moves on. The last lines of the log list every stage with `OK`, `WARNING` or `FAILED`; the exit code is 1 when a stage failed. Only a layer that cannot be used at all (wrong database, control tables missing, no manifest) ends the run.

The last run is also in the web UI (*Promote & Purge > Last run*).

`--until models` stops after the models so the result can be reviewed; `--until gold` before diamond. `--skip-models` promotes without running the models.

## 6. `migrate`

```
python3 sweep.py migrate [--layer X | --all-layers] [--dry-run]
```

Applies versioned, idempotent, transactional migrations and records them in `sweep_ctl.schema_version` (version, name, applied_at, applied_by); `--all-layers` runs in chain order. Loads and `promote` refuse to run on a database that is not migrated. `sweep_meta.sql` creates the same objects in a new database.

| Migration | What it does |
|---|---|
| 1 | `oracle_load_log` (key `uri`) and `vsam_load_log` (key `uri, target_schema`) with the `s3_*` columns; the old `load_log` is copied and kept as `load_log_legacy`; `track` in `load_rejects` / `load_audit`; `delta_registry`, `promote_log`, `schema_version` and the schema `sweep_delta` |
| 2 | the control tables of the FE files, `load_history` and `model_run_log` |
| 3 | `fn_audit_cols()` (the audit trigger function), `model_ddl_history` and the event trigger `sweep_capture_ddl`. The event trigger needs `rds_superuser` on Aurora; without it the migration goes on with a notice, and `models run` warns |
| 4 | `object_log` |
| 5 | the schema `sweep_stage` for the staging tables of big loads and promotes; the DDL event functions skip it |
| 6 | `object_log` records every object of both tracks; timestamps of the control schemas without time zone |
| 7 | the FE tables get their current names `fe_ddl_log`, `fe_ddl_changes`, `fe_ddl_rules` |
| 8 | `layer_identity`: which layer this database is |
| 9 | `layer_identity` also keeps the origin of a copied extra layer |
| 10 | the layer `app` is called `diamond` |
| 11 | `fe_ddl_statements`: every statement of the FE files and its last result (`fe_ddl_before`: helper table, empty between runs) |
| 12 | `layer_identity.copied_seconds`: how long the copy of the layer took |

## 7. Baseline and checks

```
python3 sweep.py layers reconcile --from <layer> --to <layer> [--tables ...] [--exact]
python3 sweep.py layers check [--layer X]
```

* **reconcile:** per table row counts plus a key-hash comparison (`--exact` hashes every row; the default compares a 1 percent sample of the keys), Excel report, exit code. Only columns of the **same type** are compared; type differences are reported separately (`type_differences`, status `TYPE_DIFFERENCE`). Bronze vs silver vs gold must match for the Oracle tables and model outputs, and **VSAM tables are enforced in silver** (informational in gold). **diamond uses a superset check:** every key of gold must still exist in diamond and `count(diamond) >= count(gold)` (the keys are streamed from gold into diamond through the same cross-database pipe `promote` uses; a 1 percent sample by default, all keys with `--exact`) - the application may add and change rows in diamond, never remove them. Differences an applied FE file explains are `FE_ADDED` / `FE_CHANGED` / `FE_DROPPED`, count as PASS and appear in the `FE_Changes` sheet. The six canonical audit columns are not compared (and `layers check` / `validate` flag a table that lacks one: `MISSING_AUDIT_COLUMN`). **Run and review it before the first chained delta**, above all when the layers were filled separately.
* **check:** database reachable, PostgreSQL >= 16, privilege to set `session_replication_role`, `sweep_ctl` migrated, schema drift summary against the upstream layer (columns / tables an applied FE file dropped are not drift), sequences behind `max(column)`.

### Validate one layer and monitor

```
python3 sweep.py validate --layer L [--tables a,b] [--exact] [--tracks oracle,vsam]
python3 sweep.py monitor [--layer L] [-w]
```

* **validate** writes one Excel report with a verdict per component and for the layer (exit code 0 = PASS). **bronze** = Oracle Step 08 + VSAM Step 08 (their own reports) + the ledger; **every other layer** = reconcile with its upstream (diamond: superset check) + a column-by-column schema comparison with FE-explained differences + the ledger. Sheets: `Summary`, `Reconcile`, `Schema`, `Partitions`, `Objects`, `Ledger`, `FE_Changes`.
* **ledger check** (Oracle Step 08, VSAM Step 08, `validate`): `count(table) == rows_before + sum(rows_inserted)` from `sweep_ctl.load_history` (exact counts), status `LEDGER_MATCH` / `LEDGER_MISMATCH` (columns in `Row_Count_Audit` / `RowCounts`, sheet `Ledger`): a row deleted or added outside the loaders shows up. A keyless VSAM table is replaced by every run, so its ledger is the rows of the latest snapshot.
* **monitor --layer** adds the layer and database name, a compact last-promote line and the number of pending FE files to the dashboard header.

## 8. Recommended first run

The full runbook with every command is in the [end-to-end guide](end_to_end_guide.md). In short:

1. Create the four databases, fill in `settings/sweep_settings.env`, run `python3 sweep.py check` and `python3 sweep.py migrate --all-layers`.
2. Run Steps 01-04 of both tracks (Step 04 with `--layer`, once per layer), then `layers init-manifests`; review the lists and the model drafts and accept them (`layers accept-drafts --dry-run`, then without `--dry-run`).
3. Bronze: tables (Steps 05), VSAM keys (Step 06), data (Oracle 06 with `--fast-bulk`, VSAM 07), Oracle keys and indexes (Step 07), `validate --layer bronze`.
4. `python3 sweep.py chain --until gold --skip-load` copies bronze to silver, runs the FE files and data models, and copies silver to gold. Review (`validate --layer gold`), then `python3 sweep.py chain --until diamond --skip-load`.
5. `python3 sweep.py layers check`, and `layers reconcile` where a layer was not filled by `promote`.
6. Day 2: `python3 sweep.py chain --until gold`, review (`python3 sweep.py validate --layer gold`), then `python3 sweep.py chain --until diamond --skip-load` or `python3 sweep.py promote --from gold --to diamond`.

## `sweep_ctl.object_log` - every object of both tracks

One row per object a run looked at, whatever the outcome (`APPLIED`, `FAILED`, `SKIPPED_ALREADY_EXISTS`, `SKIPPED_NO_DATA`, `SKIPPED_POLICY`, `FE_CHANGED`, `UP_TO_DATE`, `NOT_ELIGIBLE`, `NO_DDL`, `FE_PRESENT`, `FE_MISSING`, `DISABLED`, `PK_SKIPPED`). Dry runs write nothing.

| Level | Written by | `track` | `stage` | `object_type` |
|---|---|---|---|---|
| Table level | Oracle Step 07 (`oracle load-obj`) | `oracle` | `pk` / `alter` / `index` / `fk` / `validate` / `triggers` | `PK`, `UNIQUE`, `CHECK`, `ALTER`, `INDEX`, `FK`, `FK_VALIDATE`, `TRIGGER` ... |
| Table level | VSAM Step 06 (`vsam load-obj`, primary keys) | `vsam` | `pk` | `PK` |
| Schema level | `layers schema-obj` (and the chain) | `layer` | `schema` | `type`, `sequence`, `function`, `procedure`, `view`, `materialized_view` |

Columns: `layer, object_type, schema_name, name, status, message, ddl_sha, applied_at, track, table_schema, table_name, run_id, stage, duration_sec`. `applied_at` is `timestamp without time zone` (session-local time).

## Timestamps in the meta schemas

Every timestamp column of `sweep_ctl`, `sweep_delta` and `sweep_stage` is `timestamp without time zone` (defaults `localtimestamp`). Migration 6 converts a database that still has `timestamptz` columns there with a plain cast (the session's local wall-clock time, no UTC conversion).

## Reset a table (`layers reset-table`)

Empties a table and removes its entries from `sweep_ctl`, so the next load starts from scratch.

```bash
python3 sweep.py layers reset-table --tables bss.account --dry-run             # what would go
python3 sweep.py layers reset-table --tables bss.account                       # bronze only
python3 sweep.py oracle inventory && python3 sweep.py layers reset-table --tables bss.account --reload     # new snapshot
python3 sweep.py layers reset-table --tables bss.account --layers bronze,silver,gold,diamond
```

* **Removed per layer, in one transaction:** all rows, the table's delta table, and its rows in `oracle_load_log`, `vsam_load_log`, `load_rejects`, `load_history`, `delta_registry` and `promote_log`. `load_audit` and the DDL history stay.
* **`--reload`** loads the files of the file map into bronze. Run `inventory` first for a new snapshot. Before anything is emptied the files are looked up in S3: no file in the map, or one that is missing, empty or not readable, stops the command. The preview lists every file with size and date; **all** of them are loaded, so move an old snapshot away first.
* **Running work:** the preview warns when a SWEEP job or database session is active in the chosen layers. Wait for it if it loads or promotes the same table.
* **Refused:** a table that another table references (name the child tables too; never `CASCADE`), tables written by a data model. Resetting diamond prints a warning: rows the application added or changed there are lost.
* **Layers you do not reset** keep their rows. Promote brings the reload there, but never deletes: rows missing from the new snapshot stay, and the check at the end of promote lists them as extra rows (a warning).
* **An insert-only table** (`SWEEP_INSERT_ONLY_TABLES`) only gets inserts: reset every layer for a complete reload, or its rows are rejected as duplicates further on.
* A VSAM file that feeds several schemas is loaded again as a whole. The command line does not ask; the web UI asks you to type the table name.
* In the UI: **Table Explorer > Reset table** (shows what would be deleted, and offers tables linked by a foreign key to be reset together) or **Pipelines > LAYERS > reset-table** (one table). Never diamond.

## A delta that changes nothing

A delta that changes nothing in the next layer (typically: several loads into an empty table before the first promote) is recorded there with 0 rows, so the next delta can follow. Data models do not run because of a 0-row delta.
