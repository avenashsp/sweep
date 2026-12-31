# SWEEP end-to-end guide: how to run a migration from zero (v8.71)

This guide is written for a person who has never seen the pipeline. Read it top to bottom once, then use sections 5 (Day 1) and 6 (Day 2) as
the runbooks. Everything here is a command you type in a terminal, in the project folder, as `python3 sweep.py ...`.

Contents

1. What this pipeline does (the picture)
2. Words you need to know
3. One-time setup
4. The building blocks (steps, deltas, manifests, FE files, data models)
5. DAY 1 - the first, full load (runbook)
6. DAY 2 - every later delivery (runbook)
7. Manifests: what, why, how they are made
8. Forward-engineering (FE) DDL files
9. Data models
10. Promote in detail
11. gold and diamond: how they are protected
12. Checking the result (validate, reconcile, check)
13. When something goes wrong
14. Flag cheat sheet
15. One-page checklists
16. Where things are (folders, tables)
17. The web UI (optional)

---

## 1. What this pipeline does

The business data lives in two old systems and is delivered to us as files in an Amazon S3 bucket:

* **Oracle** - CSV files (one or more per table) plus a text file with the Oracle table definitions (the "DDL dump").
* **VSAM** - mainframe flat files described by COBOL "copybooks" (text files that say which column starts where).

The pipeline copies all of it into **PostgreSQL** (Amazon Aurora), in **four databases that live in one cluster**. Data moves through them in
a fixed order, like water through filters:

```
 S3 files
    |  (only bronze ever reads S3)
    v
 BRONZE      raw copy of everything, exactly as delivered
    |  promote
    v
 SILVER      + the forward-engineering (FE) changes + the data models run HERE
    |  promote
    v
 GOLD        the gate / rehearsal: everything is proven here before diamond
    |  promote
    v
 DIAMOND     the real database; the application and the FE team use it
```

Why four databases and not one?

* **bronze** keeps a pristine copy of what the source sent, so anything can be re-checked or re-derived.
* **silver** is where the team changes things on purpose (new/changed columns = FE files, calculated tables = data models) without touching the
  pristine copy.
* **gold** is a rehearsal of diamond: if something would break diamond, it breaks here first.
* **diamond** is live. The application changes data there. The pipeline therefore treats diamond very carefully (section 11).

Two phases of work:

* **DAY 1** = the first full load of all the data into bronze, and a copy of the whole layer into silver, gold and diamond.
* **DAY 2** = every later delivery of new/changed files (deltas for Oracle keyed tables, new snapshots for VSAM), moved through the same four
  layers with one command (`chain`).

---

## 2. Words you need to know

| Word | Meaning |
|---|---|
| **Track** | `oracle` or `vsam`: the two sources. Each has its own numbered steps. |
| **Layer** | one of `bronze`, `silver`, `gold`, `diamond` (= one database). Most commands need `--layer <name>`. |
| **Step** | one numbered stage of a track (Oracle 01-08, VSAM 01-08). |
| **Load / loader** | Step 06 (Oracle) or Step 07 (VSAM): streams S3 files into **bronze**. |
| **Delta** | the rows a load really inserted or changed. The loader keeps a copy so the next layer only has to move those rows. |
| **Promote** | copy one layer's new data (the deltas) to the next layer. One hop at a time. |
| **Chain** | one command that loads bronze and promotes through all layers (and applies FE files and runs models on the way). |
| **FE file** | "forward engineering": a `.sql` file in `fe_ddl/` that changes table structure (add/drop/rename column, new table...). Applied in silver, then moved on. |
| **Data model** | a Python script in `data_models/` that builds a table from other tables (for example `bcs.waterfall`). Runs in silver. |
| **Manifest** | a CSV in `manifest/` listing which tables each layer is allowed to touch. |
| **Reject** | a row that could not be loaded (bad value, missing mandatory value...). It is stored in `sweep_ctl.load_rejects`, the rest of the file still loads. |
| **Audit columns** | six columns every table carries (`createdby`, `createddate`, `modifiedby`, `modifieddate`, `createddate_m`, `createdby_m`). See `docs/audit_columns.md`. |
| **Schema** | a folder inside a database, e.g. `bss01104`, `bcs`. |
| **Extra layer** | optional: a complete copy of gold or diamond in one more database (section 11). |
| **Control schemas** | `sweep_ctl` (logs, registry, rules), `sweep_delta` (the delta copies), `sweep_stage` (big temporary tables). Created by the tool. |

---

## 3. One-time setup

### 3.1 What you need

* Python 3.9 or newer, with `pip install -r requirements.txt`.
* `psql` (PostgreSQL client) and the AWS command line (`aws`) on the PATH.
* An Aurora PostgreSQL **16 or newer** cluster with **four empty databases** with any names (the Database team creates
  them). You enter the names in `settings/sweep_settings.env`.
* The database user must be allowed to create schemas/tables in all four, to set `session_replication_role`, and (for models) to create an
  event trigger (on Aurora: `rds_superuser`).
* Access to the S3 buckets (credentials via the usual AWS configuration).

### 3.2 The settings file

Secrets are never in git. All layers share ONE file; create it from the sample:

```bash
cp settings/sweep_settings.env.sample settings/sweep_settings.env && chmod 600 settings/sweep_settings.env
# edit it: PGHOST, PGPORT, PGUSER, PGPASSWORD (the same for all layers), the four database names
#   PGDATABASE_1 = bronze, PGDATABASE_2 = silver, PGDATABASE_3 = gold, PGDATABASE_4 = diamond
# the S3 buckets (ORACLE_S3_BUCKET, VSAM_S3_BUCKET) and the AWS region (used by bronze only), workers
```

* There is no default database name: a job stops and names the missing variable. `python3 sweep.py check` lists all of them.
* `migrate` records in each database which layer it is. If two names are swapped later, a job stops before it changes anything.
* For host, port, user, password and database names the file beats the shell. For every other setting: flag on the command line, then shell, then
  the file, then the built-in default. What each one does: UI Settings > ENVIRONMENT, or [flag_arguments.md](flag_arguments.md), section 5.

### 3.3 Put the input files in place

| Track | Input | Where |
|---|---|---|
| Oracle | the Oracle DDL dump (`.sql`) | `track_oracle/inputs/` (e.g. `oracle_master_ddl.sql`) |
| VSAM | the COBOL copybooks | `track_vsam/inputs/copybooks/` |
| VSAM | `vsam_master_mapping.xlsx` (copybook -> schema/table mapping, `pkey` column = primary key, `schema_mapping` sheet = which company/KORG goes to which schema) | `track_vsam/inputs/` |
| VSAM | `vsam_master_overrides.xlsx` (optional human decisions: column mapping, keys, type overrides) | `track_vsam/inputs/` |
| FE | the `FE<number>_<name>.sql` files | `fe_ddl/` |

The first four are not in git: copy them to the machine, or upload them in the web UI (File Explorer).

### 3.4 First commands (once per environment)

```bash
python3 sweep.py check                 # pre-flight: Python packages, database, AWS, S3, input files, and what the settings file sets
python3 sweep.py migrate --all-layers  # creates/updates the control tables (sweep_ctl, sweep_delta, sweep_stage) in all four databases
python3 sweep.py layers check          # per layer: reachable? PostgreSQL >= 16? privileges? migrated? (read-only)
```

> **After every update of the code** run `python3 sweep.py migrate --all-layers` once (it does nothing when a database is up to date).

If `check` reports a problem, fix it before going on. `--dry-run` exists on almost every command and writes nothing: use it whenever you are
unsure.

Useful everyday commands (any time):

```bash
python3 sweep.py status        # background jobs (RUNNING / FINISHED / ERRORED / STOPPED)
python3 sweep.py monitor -w    # live dashboard (Ctrl+C to leave)
python3 sweep.py logs -f       # follow the newest log
python3 sweep.py stop          # stop background jobs and everything they started
```

Add `--bg` to a step to run it in the background (then watch it with `status`, `monitor`, `logs`).

---

## 4. The building blocks

### 4.1 The Oracle and VSAM steps

Both tracks are a numbered sequence. **Run the steps in order**; each step stops with an error code if it fails, so a failed step never lets
the next one run. `python3 sweep.py oracle run-all` / `vsam run-all` run the whole sequence for you.

**Oracle** (`python3 sweep.py oracle <command>`)

| Step | Command | What it does |
|---|---|---|
| 01 | `extract` | reads the DDL dump: tables, columns, keys, indexes, partitions (writes CSV metadata) |
| 02 | `inventory` | lists the S3 files, maps each file to a table, lists them by size (the "file map"; the load runs parent tables first) |
| 03 | `gate` | samples rows of every file and compares to the expected column types (a pre-flight quality gate) |
| 04 | `gen-ddl` | writes the PostgreSQL DDL: bare tables first (`pre_load`), keys/indexes/foreign keys later (`post_load`). One folder per layer: run it with the `--layer` you will build |
| 05 | `apply-ddl` | runs the table DDL in a layer's database (creates schemas, control tables, bare tables) |
| 06 | `load-data` | streams the S3 files into **bronze** (parent tables first), captures the deltas |
| 07 | `load-obj` | builds primary keys, checks, indexes, foreign keys, triggers (stages: `pk`, `alter`, `index`, `fk`, `validate`, `triggers`, or `all`) |
| 08 | `validate` | compares the Oracle dump with PostgreSQL: row counts, columns, types, keys (Excel report) |

**VSAM** (`python3 sweep.py vsam <command>`)

| Step | Command | What it does |
|---|---|---|
| 01 | `extract` | reads the copybooks (columns, COBOL types) |
| 02 | `inventory` | finds the S3 files, maps files to copybooks/tables, maps file headers to copybook columns, keeps only the newest file of each source |
| 03 | `type-gate` | reads the data (1000 rows per file, or `--rows all`): are the planned primary keys unique, do the types fit, which column decides the schema (korg) |
| 04 | `gen-ddl` | writes `all_tables.sql` and `all_pk.sql`, one folder per layer |
| 05 | `apply-ddl` | creates the schemas and (keyless) tables |
| 06 | `load-obj` | creates the primary keys (from the `pkey` column of the mapping sheet or the overrides sheet) |
| 07 | `load-data` | streams the files into bronze: keyed tables are upserted, keyless tables are replaced by the newest snapshot |
| 08 | `validate` | row counts / columns / types / keys audit |

Targeting flags that work on (almost) every step: `--tables a,b` (or `SCHEMA.TABLE`), `--schemas S1,S2` (aliases `--owners`, `--schema`),
`--exclude-tables x,y`, `--dry-run`, `--bg`. Steps that touch a database also need `--layer <name>` (steps 05-08 of both tracks; the loads only accept `bronze`),
and step 04 uses it to write its files to the right folder. The Oracle and VSAM steps work on bronze when you leave it out.

### 4.2 Deltas: how only the changes travel

While the loader writes a file into bronze it records the rows it **really** inserted or changed into a small table in `sweep_delta`, and a
line in `sweep_ctl.delta_registry` (table, sequence number, how many rows, which file). `promote` reads that registry and applies the deltas
**in sequence order**, one hop at a time. If a table was **empty** before the load (Day 1) no copy is stored: the registry says "full copy"
and the promote copies the whole table (so nothing is stored twice).

Big keyed Oracle files are loaded in **committed batches** (default 5,000,000 rows; env `SWEEP_DELTA_BATCH_ROWS`); each batch is its own delta, so
a failure in the middle never loses the batches that were committed.

### 4.3 Which files are loaded again?

A file is skipped when the load log already has a SUCCESS for it **and** S3 still reports the same last-modified time, ETag and size **and**
the target table is not empty. Otherwise it is loaded. `--reload` forces a reload.

### 4.4 Rejected rows

A row with a bad value, a missing mandatory value, a missing foreign-key parent or a key clash is **rejected and stored** in
`sweep_ctl.load_rejects` (reason + detail) and appears in the Excel report (`Reject_Summary`, `Rejected_Rows`). The file still loads. By default
rejected rows never fail a file; `--max-rejects N` makes a file fail (and roll back completely) at N rejects.

When the cause is fixed, load only the rejected rows again: `python3 sweep.py oracle load-rejects --layer bronze --tables bss.account --dry-run`, then without
`--dry-run` (the same for `vsam`; in the UI: Deltas & Rejects > Rejects).

---

## 5. DAY 1 - the first, full load

Plan: prepare the metadata, build and load **bronze**, then let `chain` create the table lists, copy bronze to silver, silver to gold and gold to diamond.
Run each command, wait for it to end with exit code 0 (check the printed summary), then go on.

> Tip: `python3 sweep.py oracle run-all --workers 4 --layer bronze` and `python3 sweep.py vsam run-all --workers 4 --layer bronze` run steps
> 01-08 of a track for you. The explicit steps below do the same one by one, with a place to stop and look (and the
> faster `--fast-bulk` load, which `run-all` does not use).

### Phase A - Prepare (reads files only; no database change except the report)

Oracle:

```bash
python3 sweep.py oracle extract                  # Step 01  (add --file path/to/dump.sql if not in track_oracle/inputs/)
python3 sweep.py oracle inventory                # Step 02  lists S3 files -> file map
python3 sweep.py oracle gate --rows 1000         # Step 03  optional but recommended: look at the Excel report for BLOCK findings
python3 sweep.py oracle gen-ddl --layer bronze   # Step 04  writes the DDL files for bronze
```

VSAM:

```bash
python3 sweep.py vsam extract                    # Step 01
python3 sweep.py vsam inventory                  # Step 02  check the ColumnMapping sheet: REVIEW / UNMAPPED rows need a human decision
python3 sweep.py vsam type-gate                  # Step 03  key uniqueness; PK_ERROR means the key cannot be applied (table stays keyless)
python3 sweep.py vsam gen-ddl --layer bronze     # Step 04
```

Open the Excel reports in `track_oracle/reports/` and `track_vsam/reports/`. Fix inputs (mapping sheets, overrides) and re-run a step as often as you
like; targeted runs (`--tables`, `--schemas`) merge their results into the existing outputs.

> Step 04 writes to a folder per layer (`.../pre_load/bronze/`) and Steps 05-07 read only the folder of their own `--layer`. A layer you build by hand (see the end of phase E) therefore needs `gen-ddl --layer L` first.

### Phase B - Build and load BRONZE

```bash
# 1. create the bare tables
python3 sweep.py oracle apply-ddl --layer bronze
python3 sweep.py vsam   apply-ddl --layer bronze
python3 sweep.py vsam   load-obj --layer bronze        # VSAM primary keys (optional; a table without a key is replaced by each snapshot)

# 2. load the data (--fast-bulk is for this first load only: the tables have no keys yet)
python3 sweep.py oracle load-data --layer bronze --fast-bulk --workers 4 --bg
python3 sweep.py vsam   load-data --layer bronze --workers 4 --bg
python3 sweep.py monitor -w                              # watch; Ctrl+C leaves the dashboard, the load keeps running
python3 sweep.py status                                  # until both jobs say FINISHED

# 3. build keys, indexes, foreign keys AFTER the data (much faster than before), then the views and sequences of the Oracle dump
python3 sweep.py oracle load-obj --layer bronze --stage all

# 4. prove it
python3 sweep.py oracle validate --layer bronze --exact-counts
python3 sweep.py vsam   validate --layer bronze --exact-counts
python3 sweep.py validate --layer bronze                 # one verdict for the layer (Excel report)
```

Notes:

* With `--fast-bulk` small tables come first and one bad row fails its file. Load such a file again without the flag: then only the bad rows are rejected.
* Without `--fast-bulk` Oracle loads **parent tables first** (from the foreign keys of the dump). All files of one level finish before the next level starts.
* A file is loaded completely or not at all; only big files of tables with a key are committed in batches. If a load is interrupted, simply run the same command
  again: finished files are skipped, the rest continue.
* Useful load flags: `--tables`, `--schemas`, `--limit-files 2` (smoke test), `--dry-run`, `--max-size-mb 100` / `--min-size-mb 1000` (small
  first, big later), `--exclude-tables`, `--reload`, `--max-rejects` (see section 14).
* VSAM: a keyless table is replaced by the snapshot; in a **partial** run (`--company`, `--tables`, `--limit-files`) replacing a table that
  already has rows needs `--force-truncate`.

### Phase C - The table lists (optional)

The lists in `manifest/` say which tables each layer gets. **When there are none, the first `chain` creates them by itself:** bronze gets everything, silver all Oracle tables and the
VSAM tables the data models read, gold and diamond all Oracle tables, and every later layer the tables the models write. `chain --dry-run` shows the numbers and which VSAM tables stay in
bronze. Create the lists yourself only when you want to leave tables out **before** the first copy:

```bash
python3 sweep.py layers init-manifests           # drafts manifest/<layer>_tables.csv for all four layers from the inventory
python3 sweep.py layers scan-models              # reads data_models/ headers and drafts which VSAM tables silver needs + model output tables
python3 sweep.py layers accept-drafts --dry-run  # shows what would be added to the manifests
python3 sweep.py layers accept-drafts            # accepts the drafts (a .bak of each manifest is kept)
python3 sweep.py layers check
```

Open the CSV files in `manifest/`, look at them (section 7 explains the columns) and change `enabled` to `false` for anything that must be left out.
Never delete a row to exclude a table; set `enabled=false`.

### Phase D - Silver and gold

```bash
python3 sweep.py chain --until gold --skip-load --dry-run    # says "silver is empty: the whole layer would be copied"
python3 sweep.py chain --until gold --skip-load --workers 4
```

An **empty** layer gets a copy of the whole layer before it: tables, rows, keys, indexes, foreign keys and views, in one go. The chain does this:

```
1. bronze -> silver: copy (the VSAM tables that no data model reads stay in bronze)
2. all FE files in silver (section 8)
3. the data models in silver (section 9)
4. silver -> gold: copy, with everything the FE files and the models did
```

* The table list of a layer decides what it gets: a table with `enabled=false`, or a table that only the list before has, is left out. A table that no list has (an FE file created it) goes along.
* **A copy that was stopped goes on:** run the same command again. Tables that were complete and have not changed since are not copied again. No other command uses a layer that is not copied completely.
* Watch it in the web UI (*Loads & Monitor > Live Monitor > Layer copy*) or in the log.
* The rows never touch the disk of this machine. It needs `pg_dump` and `pg_restore` at least as new as the server (`python3 sweep.py check` tests it).
* `python3 sweep.py layers copy --from bronze --to silver` does one such step alone.

Look at the last lines of the log: every stage has `OK`, `WARNING` or `FAILED`. Correct FE files with failed statements and run the chain again: only what is open runs.

```bash
python3 sweep.py fe-ddl status --layer silver
python3 sweep.py models status
python3 sweep.py validate --layer silver      # then --layer gold
```

### Phase E - Diamond

Only after gold was reviewed:

```bash
python3 sweep.py chain --until diamond --skip-load
python3 sweep.py validate --layer diamond
```

Diamond is empty, so it gets a copy of gold. From now on it has data, and **no copy ever overwrites it again**.

> **By hand:** you can still build a layer with `gen-ddl --layer L`, `apply-ddl`, `load-obj --stage pk`, `promote`, `load-obj --stage all` and `layers schema-obj`. A layer that has tables, even without rows, is never copied into; the chain promotes into it.

### Phase F - Day 1 finished: the final checks

```bash
python3 sweep.py layers check
python3 sweep.py layers reconcile --from bronze --to silver
python3 sweep.py layers reconcile --from silver --to gold
python3 sweep.py layers reconcile --from gold --to diamond       # superset check (diamond may hold more)
python3 sweep.py validate --layer bronze   # and silver, gold, diamond
python3 sweep.py promote --status          # every delta x layer should be SUCCESS
```

> **If a layer was already loaded another way** (for example Day 1 was loaded into each database separately by the Database team): skip the
> promote commands of that layer, run `layers reconcile` to prove the baseline matches, and continue with Day 2.

---

## 6. DAY 2 - every later delivery

Day 2 means: new files have arrived in S3 (Oracle: changed/new CSV files; VSAM: newer snapshots). The routine is always the same.

### 6.1 New files, tables and columns

```bash
python3 sweep.py oracle inventory               # Step 02 again: refreshes the file map with the new files
python3 sweep.py vsam   inventory               # Step 02 again (the newest file of each source wins)
python3 sweep.py vsam   type-gate               # only if the VSAM keys/columns may have changed
```

`chain` runs the inventory itself (switch it off with `--skip-inventory`), so this step is only needed when you load by hand.

**New tables and new columns** need no extra step either:

1. Put the new DDL dump into `track_oracle/inputs/` (a dump of everything, or a small file with only the new tables), or the new copybook into `track_vsam/inputs/copybooks/`, and the data files into S3 as always.
2. Run the chain. It reads the changed file, creates the new tables in bronze with keys and indexes, adds them to the table lists, loads them, and creates them in silver, gold and diamond before the rows move. A new **column** in the Oracle dump is added in every layer in the same way, and so are new or changed **views** and new sequences.

* A file in S3 that belongs to no known table is named as a warning: its DDL is missing.
* A VSAM table goes to silver only when a data model reads it.
* A table with `enabled=false` in a list, and a table that an FE file dropped, is not created.
* A new column in an **FE file** (`ALTER TABLE ... ADD COLUMN`) needs nothing special: section 8.

### 6.2 Put new FE files in place (if any)

Copy the new `fe_ddl/FE<number>_<description>.sql` files into `fe_ddl/`. A corrected file runs only its new, changed and failed statements.

### 6.3 Run the chain - the normal Day-2 command

```bash
python3 sweep.py chain --until gold          # new tables, load bronze, promote to silver, FE files, models, promote to gold
python3 sweep.py validate --layer gold       # review the verdict / Excel report
python3 sweep.py chain --until diamond --skip-load     # promote gold -> diamond (bronze is already loaded)
```

(`python3 sweep.py promote --from gold --to diamond` does the last hop alone.)

What `chain` does, in this order:

```
1. read new DDL dumps and copybooks, list the files, create new tables and columns in bronze
2. load bronze from S3 (oracle + vsam; raw, no FE rules)
3. bronze -> silver: create new tables and columns, then promote the deltas (the FE rules of silver are applied while staging them)
4. FE files in silver
5. the data models in silver (only the ones whose inputs changed)
6. silver -> gold: new tables and columns, FE files that change the structure, the deltas and model outputs, FE files that change rows
7. gold -> diamond: the same
```

* **A layer that is still empty** gets a copy of the layer before it instead of the deltas (section 5, phase D). You use the same command on Day 1 and Day 2.
* **FE files that insert or change rows run after the delta** in gold and diamond, so they see the new rows. SWEEP finds out by itself which files these are; you do not have to sort them.
* **A failure does not stop the chain.** What failed stays open and the next run tries it again, everything else moves on. The end of the log and *Promote & Purge > Last run* in the web UI list every stage.
* **A table that was empty on Day 1** and gets its first rows on Day 2 needs nothing special: it is promoted like any other delta.

Chain flags:

| Flag | Meaning |
|---|---|
| `--until bronze\|silver\|models\|gold\|diamond` | stop after that stage (review before going further) |
| `--skip-load` | do not read S3 (move on what bronze already holds); no inventory and no new tables either |
| `--skip-inventory` | load from the last file list instead of listing the files again |
| `--tracks oracle,vsam` | which track(s) to load into bronze (default both) |
| `--skip-models` | promote without running the data models |
| `--models a,b` / `--force-models` | run only those models / run them even if their inputs did not change |
| `--skip-objects` | do not create views and other schema-level objects |
| `--tables a,b` | promote only these tables (does not limit the load); an empty layer is then not copied |
| `--schemas S1,S2` | one schema all the way: limits the bronze loads and the promotes; when the schema belongs to one track only, add `--tracks` |
| `--workers N`, `--staging`, `--staging-min-mb`, `--transport` | performance options |
| `--dry-run` | says for every stage what would happen; nothing is written |

The bronze loaders in a chain use their defaults; load options such as `--plain-insert` are not passed through (set them as env defaults or run
`oracle load-data` yourself first, then `chain`; already loaded files are skipped).

### 6.3.1 Let it start at a set time

In the web UI: page **Schedules**, or **Schedule…** next to *Run chain*. A schedule can load files one after the other, wait for another job, try again after a failure and stop at gold until you approve diamond.
Set the server up once: `python3 sweep.py schedule setup` prints two lines for `crontab -e`. With them schedules start also when the UI is off, and an interrupted load goes on after a restart of the server.
All details: [web_ui.md](web_ui.md#schedules).

### 6.4 The same thing by hand (when you need control)

```bash
python3 sweep.py oracle load-data --layer bronze --workers 4        # 1 load Oracle
python3 sweep.py vsam   load-data --layer bronze --workers 4        #   and VSAM
python3 sweep.py promote --from bronze --to silver                   # 2
python3 sweep.py fe-ddl apply --layer silver                        # 3
python3 sweep.py models run                                          # 4
python3 sweep.py fe-ddl apply --layer gold
python3 sweep.py promote --from silver --to gold  # 5
python3 sweep.py fe-ddl apply --layer diamond
python3 sweep.py promote --from gold --to diamond    # 6
```

### 6.5 After the chain

```bash
python3 sweep.py promote --status                 # delta x layer matrix: SUCCESS / FAILED / PENDING / BLOCKED
python3 sweep.py validate --layer silver          # (and gold / diamond)
python3 sweep.py promote --purge                  # remove delta copies every layer already applied (+ 14 days retention)
```

---

## 7. Manifests

### 7.1 What they are

A manifest is a CSV file in `manifest/`, one per layer: `manifest/bronze_tables.csv`, `silver_tables.csv`, `gold_tables.csv`,
`diamond_tables.csv` (plus `<layer>_objects.csv`, see below). Each row names a table the layer **owns**.

| Column | Values | Meaning |
|---|---|---|
| `track` | `oracle`, `vsam`, `model_output` | where the table's data comes from |
| `schema`, `table` | names | the table |
| `promote_mode` | `upsert`, `replace`, `insert_only` | how promote writes it: `upsert` = insert new keys, update changed rows; `insert_only` = insert rows the target does not have (an Oracle table without a key is replaced by each full snapshot); `replace` = replace the whole table (VSAM keyless tables in silver; refused on gold/diamond) |
| `conflict_policy` | `source_wins`, `keep_target` | on the same key: overwrite the target row (only if different), or keep the target row and only insert new keys |
| `enabled` | `true`/`false` | `false` = deliberately excluded |
| `kind`, `parent` | `table`, `partitioned`, `partition` | partitioned tables: the parent carries the data, children are listed with `parent=schema.table` |

### 7.2 Why they exist

* **Safety.** A layer only ever touches the tables of its own manifest. In diamond the application team creates its own tables: they are not in the
  manifest, so the pipeline never sees them, changes them or counts them.
* **One agreed list.** Every command (load, promote, reconcile, validate, check) uses the same list, so a table cannot be forgotten by one step and
  included by another.
* **Different layers hold different things.** Bronze = all Oracle + every VSAM table; silver = Oracle + the VSAM tables the models read + model
  outputs; gold and diamond = Oracle + model outputs.
* **Completeness check.** Before every hop the chain verifies that every enabled table of the upstream layer is an enabled row of the next
  layer's manifest (an exclusion is `enabled=false`, never a missing row), and that every enabled table exists in its database. A violation stops
  the chain before anything moves.

### 7.3 How they are made

```bash
python3 sweep.py layers init-manifests [--force]   # drafts all four from the inventory (Oracle Steps 01-02, VSAM Steps 01-04)
python3 sweep.py layers scan-models                # reads the SWEEP_MODEL headers of data_models/*.py; writes DRAFT files
                                                   #   manifest/silver_vsam_tables.draft.csv, manifest/model_output_tables.draft.csv, manifest/models_scan.json
python3 sweep.py layers accept-drafts [--layers silver,gold,diamond] [--dry-run]   # copies accepted draft rows into the manifests
python3 sweep.py layers sync-manifests             # lists tables/partitions/objects that exist in a database but not in its manifest (writes *.additions.csv for review)
```

* `init-manifests` keeps reviewed manifests unless `--force` (then a `.bak` is kept). Keyed tables are drafted `upsert`, keyless Oracle tables
  `insert_only`, keyless VSAM tables `replace`.
* `scan-models` and `init-manifests` never apply a draft by themselves: a person reviews and runs `accept-drafts`.
* A model output table that is also an Oracle table of silver (for example `bcs.bank`, written by DM02) turns that silver row into
  `track=model_output` when accepted.
* The **objects manifest** (`manifest/<layer>_objects.csv`) lists views, sequences, functions and other schema-level objects. They are never
  promoted: Oracle Step 07 creates them in bronze, the first copy takes them along, and `chain` creates new ones in every layer (`layers schema-obj --layer X` does it for one layer), only when every table the object reads is in that layer's manifest
  and exists there. With `"objects": "report"` in `sweep_layers.json` a layer only reports missing objects.

---

## 8. Forward-engineering (FE) DDL files

### 8.1 What and why

Forward engineering means the business wants the target to differ from the source: new tables, extra columns, dropped or renamed columns,
retyped columns, new constraints/indexes/views/triggers. These changes are written as **SQL files** in `fe_ddl/`:

```
fe_ddl/FE1_create_program_bank_capacity.sql
fe_ddl/FE2_drop_legacy_column.sql
```

Rules:

* Name = `FE<number>_<description>.sql`. Files are applied in **numeric** order (FE10 after FE2). A `.sql` file with another name is ignored with a warning.
* **Every statement runs on its own** and is remembered. After an error SWEEP goes on; what exists already is skipped; what needs a later file is tried again at the end.
* **Correct a file by editing it.** Only its new, changed and failed statements run.
* A file may also change rows (INSERT/UPDATE/DELETE...). It then changes them in every layer it runs in, diamond included.
* FE files **never run in bronze**: bronze is the raw mirror. They run in **silver**, then move on to gold and diamond.

### 8.2 Pragmas (instructions to `promote`, written as SQL comments)

| Pragma | Meaning |
|---|---|
| `-- sweep:layers silver,gold,diamond` | apply only in those layers |
| `-- sweep:ignore-column schema.table.column` | the table no longer has this column; promote ignores it in the incoming data |
| `-- sweep:rename-column schema.table.old -> new` | the incoming column `old` is loaded into `new` |
| `-- sweep:default-column schema.table.column = <expression>` | a column the source does not have gets this value on **insert** (existing rows keep theirs) |
| `-- sweep:skip-table schema.table` | the table was dropped: its data is skipped, the table is not recreated |
| `-- sweep:no-transaction` | no longer needed, still accepted |

Why pragmas: after an FE file changed a table in silver, the next bronze -> silver promote still brings the **raw** shape of the table. The
rules tell promote how to bridge the difference. A source column that is missing in silver and has no rule is **schema drift** and fails that
table (an unexpected change is never hidden). A new `NOT NULL` column without a default and without a `default-column` rule fails the table too.

### 8.3 How they are applied

```bash
python3 sweep.py fe-ddl status [--layer silver]                 # applied, pending, failed and changed files per layer
python3 sweep.py fe-ddl check  [--layer silver]                 # tries every pending file and rolls it back
python3 sweep.py fe-ddl apply  --layer silver [--file F] [--again] [--dry-run]
python3 sweep.py fe-ddl apply  --layer gold                     # what silver has done
python3 sweep.py fe-ddl apply  --layer diamond                  # what gold has done
python3 sweep.py fe-ddl report                                  # Excel: failed statements and what to do
```

* `apply` runs the pending files of a layer in order and lists the failed statements with a solution, on the screen and in an Excel report. After each file the tool records what really changed (before/after catalog snapshot) in
  `sweep_ctl.fe_ddl_changes` and adds the six audit columns and the audit trigger to every table the file created or altered.
* The **compatibility check** warns when the next promote of a table would fail: (a) a source column is missing in the table although no FE file
  dropped or renamed it, (b) a `NOT NULL` column without default is not in the source. The file is applied anyway. Dropped and renamed columns
  and dropped tables need no pragma.
* In gold and diamond `apply` takes only what the layer before has done (each layer is its own database). A statement that failed in silver waits there until it is corrected. *Promote* is only about rows, never about FE files.
* A **data promote** from silver to gold (or gold to diamond) names FE files that the target layer still lacks and goes on. A table that
  needs them fails until they are applied; `chain` applies them first.
* A foreign key in an FE file needs the referenced table to have a primary/unique key in that layer; if not, a warning
  tells you to run `oracle load-obj --layer <L> --stage pk`. The chain does this automatically.

---

## 9. Data models

### 9.1 What they are

A data model is a Python script in `data_models/` that **builds a table from other tables** (for example "waterfall", "bank mnemonics",
"program bank rate"). The eleven real models run in numbered order:

| # | Script | Output |
|---|---|---|
| DM01 | `DM01_cusip.py` | `<schema>.cusip_amount_range` (8 schemas) |
| DM02 | `DM02_bank.py` | adds `bank_statement_mnemonic` to `bcs.bank` |
| DM03 | `DM03_waterfall.py` | `bcs.waterfall` |
| DM04 | `DM04_waterfall_program_bank.py` | `bcs.waterfall_program_bank` |
| DM05 | `DM05_waterfall_customer.py` | `<schema>.waterfall_customer` |
| DM06 | `DM06_waterfall_customer_opt_out_bank.py` | `<schema>.waterfall_customer_opt_out_bank` |
| DM07 | `DM07_program_bank_capacity.py` | `bcs.program_bank_capacity` |
| DM08 | `DM08_program_bank_rate.py` | `bcs.program_bank_rate` |
| DM09 | `DM09_program_bank_rate_tier.py` | `bcs.program_bank_rate_tier` |
| DM10 | `DM10_brokerglpair.py` | `bcs.brokerglpair` |
| DM11 | `DM11_ledger_config.py` | `<schema>.ledger_config` (9 schemas) |

Each model has a header (`SWEEP_MODEL = {...}`) that says: its name, its **inputs** (tables it reads), its **outputs** (tables it writes), which
model it depends on (`depends_on`: each model depends on the one before it, so the order is always DM01 to DM11) and how to update an existing
output (`update_in_place` or `insert_missing`). A note per model is in `data_models/analysis/`.

### 9.2 Where and when they run

Models run **in silver**, after the data was promoted to silver and the FE files were applied, and **before** the promote to gold. The
runner starts each script in its own process with **only the silver credentials**.

```bash
python3 sweep.py models list                        # models in run order with inputs, outputs, dependencies
python3 sweep.py models run --dry-run               # check the preconditions, run nothing
python3 sweep.py models run                         # run every model that is due
python3 sweep.py models run --models dm03_waterfall --with-deps     # one model (and the ones it depends on)
python3 sweep.py models run --force                 # run even if nothing changed;  --full = read every input in full
python3 sweep.py models status                      # last run of each model and whether it is due
```

* A model runs only when it has **never succeeded**, or one of its input tables got a new delta or an FE change, or `--force`.
* **Open points are warnings, the models run anyway:** pending FE files, a pending/failed bronze -> silver delta of an input, a missing output
  table, no DDL capture event trigger. Only a model whose **input table** does not exist is not run. The output tables of DM01 and DM03-DM06 are
  **created by FE files** and should have a primary key: without one, promote replaces the whole table.
* A failed model stops only the models that read its tables, for example DM04 stops DM06. The others run.
* A model output must have its own name: it can never be a table the loaders fill (that would be overwritten). The one exception is a table
  listed in the silver manifest as `model_output` (`bcs.bank`).
* In the chain, models run one at a time (`workers 1`).

### 9.3 How the results travel

Model output tables are listed in the manifests with `track=model_output`. `promote --from silver --to gold` copies them like any
table (upsert on the primary key, only changed rows). When a model has no SUCCESS newer than the latest change of its
inputs, promote says so and copies the rows of its last successful run. If a model changed the structure in silver (a new column or table), promote **replays that DDL**
in the next layer before copying rows.

Models write the six audit columns themselves (`createdby_m = 'fe_migration'`); see `docs/audit_columns.md`.

---

## 10. Promote in detail

```bash
python3 sweep.py promote --from <layer> --to <next layer> [--tables a,b] [--schemas S1,S2] [--full] [--dry-run] [--workers N]
python3 sweep.py promote --status            # the delta x layer matrix
python3 sweep.py promote --purge             # delete delta copies that every layer applied (+ retention days); one layer: --layer bronze
```

* **One hop at a time**: `--from silver --to diamond` is refused.
* Tables are processed **parent first** (foreign keys), several in parallel within a level (`--workers`).
* Per table: **one transaction**. The rows are staged, validated, compared and applied; a row count check must balance
  (`read = inserted + updated + unchanged + rejected + duplicates`); a promote log row records the result. The target layer records its own delta
  for the next hop.
* Deltas are applied in **strict sequence order** (N+1 never before N). A gap is an error that asks for `--full`.
* A layer takes a delta only if the previous layer applied it successfully; one table's failure stops only that table's chain.
  Re-running is safe and resumes where it stopped.
* `--full` copies the whole source table instead of the deltas (baseline or resynchronization). The first promote into an **empty** table is a
  fast plain INSERT.
* `--dry-run` reports inserted/updated/unchanged per table and writes nothing.
* **Schema drift check** before every table: a column missing in the target fails that table (no automatic ALTER); an extra target column is
  fine if it is nullable or has a default.
* Promote copies the audit columns as data (a row keeps its `createdby_m` of `dcc_migration` or `fe_migration`).

Statuses in `--status`: `SUCCESS`, `FAILED`, `PENDING`, `BLOCKED` (waiting for the previous layer).

---

## 11. gold and diamond

Diamond is live: the application and the FE team add and change data, tables, columns and triggers directly there. The pipeline must never
damage it. The rules the code enforces:

| Rule | What it means in practice |
|---|---|
| **gold is the gate** | diamond only receives what gold applied successfully. Everything is rehearsed in gold first. |
| **No deletes, no truncates** | promote only inserts and updates. One exception: an Oracle table **without a key** arrives as a full snapshot and is replaced (truncate + insert in one transaction) in every layer. `promote_mode=replace` in the manifest does the same for another table. |
| **Typed confirmation in the web UI** | promoting data into diamond, FE files that change rows in diamond, and resetting a table must be confirmed by typing. The command line does not ask. |
| **Only manifest tables** | tables the application created in diamond are not in the manifest, so they are never touched. |
| **Schema drift fails the table** | a missing column stops that table with a clear message; there is no automatic ALTER. |
| **Conflict policy per table** | `source_wins` overwrites a row with the same key only if different; `keep_target` only inserts new keys. |
| **Superset check** | `layers reconcile --from gold --to diamond` checks that every key of gold still exists in diamond and that diamond has at least as many rows: the application may add and change rows, never remove them. |
| **Triggers do not fire** | application/FE triggers are switched off (`session_replication_role = replica`) while the pipeline writes. |
| **Sequences are kept ahead** | after each apply, identity/serial sequences are advanced to `GREATEST(current, max(column))`, never backwards. |
| **Short locks** | `lock_timeout` 5 s and a statement timeout; retry with back-off; one small transaction per table; no lock is held across tables. |
| **Extra columns are fine** | columns the application added to a diamond table are left alone when nullable or defaulted. |

How the two layers are built (Day 1) and fed (Day 2) is in sections 5 (Phase E) and 6. Keep gold and diamond in lock-step: after every chain,
review gold (`validate --layer gold`), then move to diamond.

### Extra layers: a complete copy of gold or diamond

Once gold or diamond is filled you can copy it into as many extra databases as you like. Create an **empty** database in pgAdmin (no schemas), then:

```bash
python3 sweep.py layers add --name diamond_1 --database <name>      # tell SWEEP about it
python3 sweep.py layers copy --from diamond --to diamond_1 --dry-run    # check first, changes nothing
python3 sweep.py layers copy --from diamond --to diamond_1 --bg         # the copy
python3 sweep.py promote --from gold --to diamond_1                 # later deliveries (chain does not fill extra layers)
```

In the UI: Settings > Databases, then Promote & Purge > Extra layers. Rules and details: `docs/layers_and_promote.md`, section 1a.

---

## 12. Checking the result

| Command | Answers |
|---|---|
| `python3 sweep.py check` | are Python, the database, AWS and S3 usable? (and lists what the settings file sets) |
| `python3 sweep.py layers check [--layer X]` | is each layer reachable, PostgreSQL 16+, privileges OK, migrated, no schema drift, sequences behind `max()`, manifests complete, staging leftovers |
| `python3 sweep.py layers reconcile --from A --to B [--exact]` | per table row counts + key hash between two layers (Excel report; `--exact` hashes every row, default is a 1 percent sample of the keys) |
| `python3 sweep.py validate --layer L [--exact]` | one Excel report and a verdict for a layer (exit 0 = PASS) |
| `python3 sweep.py oracle validate` / `vsam validate` | the track audits (Step 08): row counts, columns, types, keys against the source description |
| `python3 sweep.py promote --status` | which deltas reached which layer |
| `python3 sweep.py fe-ddl status` | which FE files are applied where |
| `python3 sweep.py models status` | when each model last ran and whether it is due |

Differences an applied FE file explains show as `FE_ADDED` / `FE_CHANGED` / `FE_DROPPED` (counted as PASS) and are listed in the `FE_Changes`
sheet. A "ledger" check verifies `count(table) = rows before + all rows inserted by the loaders`; a row deleted outside the loaders shows up.

Excel reports are in `track_oracle/reports/` (also those of `promote`, `validate` and `reconcile`) and `track_vsam/reports/`; logs are in `track_*/logs/`.

---

## 13. When something goes wrong

| Symptom | What to do |
|---|---|
| A command stopped with an error | Read the last lines of its log (`python3 sweep.py logs -n 100`) and the Excel report. Fix the cause, run the **same command again**: loads skip finished files, promote resumes. |
| A file failed to load | The file was rolled back completely. Retry by re-running the load; transient stream/connection errors are retried automatically (2 times). Data problems are rejects (see `sweep_ctl.load_rejects`), not failures. |
| Rows were rejected | See the reasons in the report. Fix the cause (type, missing parent row), then `python3 sweep.py oracle load-rejects --layer bronze --tables T` (or `vsam`), with `--dry-run` first. |
| "No table DDL scripts found" / "DDL file not found" | Step 04 was not run for this layer: `gen-ddl --layer L`. |
| "No space left on device" during a big load or promote | Use cluster staging: `--staging cluster` (or leave `auto`). Remove leftovers with `python3 sweep.py layers cleanup-stage --layer X`. |
| A background job runs too long / must stop | `python3 sweep.py stop` (add `--kill-db` to also end the database sessions of the stopped jobs; `--all-sessions` ends every SWEEP session on the server and asks first). |
| `promote` says a table failed with schema drift | A column differs. If an FE change is meant, add the missing pragma in a **new** FE file (`ignore-column`, `rename-column`, `default-column`) and apply it; otherwise fix the source/DDL. |
| `promote` warns: "lacks FE file(s)" | `python3 sweep.py fe-ddl status`; apply them (`fe-ddl apply --layer <target>`) and promote again. |
| `promote` refuses a model output | The model has no SUCCESS newer than its inputs: `python3 sweep.py models run`, or look at `models status` for the failure. |
| A model was not run | The message names the input table that does not exist, or the model it waits for. Fix that, run again. |
| A model failed | Read `data_models/logs/<db>_<model>_<time>.log`. Fix the cause and run `models run` again (a failed model only blocks the models after it). |
| Chain stopped at silver | There are pending FE files in silver or a model failed; nothing after silver was touched. Fix it and run `chain` again. |
| Manifest completeness error | A table is enabled upstream but not in the next layer's manifest (or missing in its database). Add/enable the row, or set `enabled=false` on purpose. |
| "database guard" (exit code 3) | The connected database is not the one configured for that layer: check `--layer` and the settings file. |
| Exit codes | `0` success, `1` failure, `2` invalid selection or `--layer` missing, `3` wrong database for the layer. |
| An XML value from Oracle looks broken | Oracle does not double the quotes inside XML fields; the loader repairs fields named `xmlnode` or of type `xml` automatically. |

Never edit `sweep_ctl` tables or the delta tables by hand. If a table must be loaded again from scratch, use `reset-table`: it empties the table and removes its log
entries, in bronze or in all layers you name (details: [layers_and_promote.md](layers_and_promote.md), "Reset a table"):

```bash
python3 sweep.py layers reset-table --tables bss.account --reload --dry-run    # shows what would go and which files would be loaded
python3 sweep.py layers reset-table --tables bss.account --reload              # asks you to type the table name
```

---

## 14. Flag cheat sheet

**Selection (most steps):** `--tables a,b` | `--schemas S1,S2` (`--owners`, `--schema`) | `--exclude-tables x` | `--dry-run` | `--bg` | `--layer L`

Every flag of every command: [flag_arguments.md](flag_arguments.md).

**`oracle load-data` / `vsam load-data`:**

| Flag | Meaning |
|---|---|
| `--workers N` | parallel files |
| `--limit-files N` | smoke test: only the first N files |
| `--max-size-mb N` / `--min-size-mb N` (Oracle) | only small / only big files |
| `--reload` | load again although S3 shows no change |
| `--max-rejects N` | fail (roll back) a file at N rejected rows (default 0 = never) |
| `--dry-run` | read headers, check plans, load nothing |
| `--gate-pass` (Oracle) | only tables that passed Step 03 |
| `--file URI` / `--filename NAME` | one specific file |
| `--fast-bulk` (Oracle) | the **Day 1** load, never for Day 2: direct COPY into a **bare** table (no key/index/trigger); the fastest path; one bad row fails the file |
| `--chunk-rows N`, `--chunk-min-mb N` (Oracle) | chunked loading of big files |
| `--plain-insert` (Oracle) | batches insert first and only probe clashing rows (big keyed files) |
| `--skip-batches N`, `--stop-after-batches N` (Oracle) | resume / test big batched loads |
| `--staging auto\|cluster\|temp`, `--staging-min-mb N` | where big staging tables live |
| `--trigger-mode auto\|replica\|disable` (Oracle) | how triggers are switched off during a load |
| `--full` | do not capture a delta (the next promote copies the whole table) |
| `--company C` (VSAM) | only these source companies |
| `--force-truncate` (VSAM) | allow replacing a populated keyless table in a partial run |

**`promote`:** `--from`, `--to`, `--tables`, `--schemas`, `--full`, `--dry-run`, `--workers`, `--transport auto|program|stream`, `--staging`,
`--status`, `--purge` (`--layer`)

**`chain`:** see section 6.3.

**`fe-ddl`:** `status | check | apply | promote | report`, with `--layer`, `--from`, `--to`, `--file`, `--again`, `--dry-run`

**`models`:** `list | status | run`, with `--models`, `--with-deps`, `--full`, `--force`, `--workers`, `--dry-run`

**`layers`:** `init-manifests | scan-models | accept-drafts | sync-manifests | schema-obj | cleanup-stage | reset-table | reconcile | check | add | remove | copy`

**`migrate`:** `--layer`, `--all-layers`, `--dry-run`

**`validate`:** `--layer`, `--tables`, `--exact`, `--tracks oracle,vsam` (bronze)

**Environment defaults** (set in the settings file, overridden by a flag): `SWEEP_PLAIN_INSERT`, `SWEEP_FAST_BULK`, `SWEEP_MAX_REJECTS`, `SWEEP_TRIGGER_MODE`,
`SWEEP_CHUNK_ROWS`, `SWEEP_CHUNK_MIN_MB`, `SWEEP_STAGING`, `SWEEP_STAGING_MIN_MB`, `SWEEP_DELTA_BATCH_ROWS`, `SWEEP_FILE_RETRIES`, `SWEEP_LOAD_TIMEOUT`,
`SWEEP_DELTA_RETENTION_DAYS`, `ORACLE_WORKERS`, `VSAM_WORKERS`. `python3 sweep.py check` prints the ones your settings file sets; the full list is in [flag_arguments.md](flag_arguments.md), section 5.

---

## 15. One-page checklists

### DAY 1

1. `check`, `migrate --all-layers`, `layers check`
2. Inputs in place: DDL dump, copybooks, mapping/overrides sheets, FE files
3. Oracle `extract`, `inventory`, `gate`, `gen-ddl`; VSAM `extract`, `inventory`, `type-gate`, `gen-ddl` (Step 04 with `--layer bronze`); review the reports
4. Bronze: `apply-ddl --layer bronze` (both tracks), VSAM `load-obj`, `load-data --layer bronze` (both tracks; Oracle with `--fast-bulk`), Oracle `load-obj --stage all` (keys, indexes, views), `validate`
5. Only to leave tables out: `layers init-manifests`, `accept-drafts`, `enabled=false` in `manifest/*.csv`
6. `chain --until gold --skip-load`: creates the table lists, copies bronze to silver, runs the FE files and the data models, copies silver to gold
7. Correct failed FE statements and models, run the chain again; `validate --layer silver`, `validate --layer gold`
8. `chain --until diamond --skip-load`
9. `promote --status` all SUCCESS; `validate` for the four layers

### DAY 2

1. New FE files copied into `fe_ddl/`; for new tables or columns the new DDL dump into `track_oracle/inputs/`, a new copybook into `track_vsam/inputs/copybooks/`
2. `chain --until gold --dry-run`: what would happen
3. `chain --until gold`
4. `validate --layer gold`, `promote --status`, `models status`, `fe-ddl status`
5. `chain --until diamond --skip-load`
6. `validate --layer diamond`; `layers reconcile --from gold --to diamond`
7. `promote --purge` (occasionally)

---

## 16. Where things are

| Path | Content |
|---|---|
| `sweep.py` | the one command line entry point |
| `settings/sweep_layers.json` | the rules of the layers: names, upstream, manifest file, lock/timeout settings (no secrets) |
| `settings/sweep_settings.env` | the one settings file: connection, database names, S3, global settings (git-ignored; copy the `.sample`) |
| `manifest/*.csv` | manifests (tables and objects) |
| `fe_ddl/` | FE SQL files |
| `data_models/` | the models, `analysis/` notes, `config/` (files people edit), `work/` and `logs/` (generated) |
| `track_oracle/` | Oracle steps, `inputs/`, `outputs/`, `reports/`, `logs/` |
| `track_vsam/` | VSAM steps, `inputs/`, `outputs/`, `reports/`, `logs/` |
| `docs/` | the detailed references: `project_overview.md`, `commands_oracle.md`, `commands_vsam.md`, `flag_arguments.md`, `layers_and_promote.md`, `targeting_and_outputs.md`, `sweep_outputs.md`, `fe_ddl.md`, `data_models.md`, `audit_columns.md`, `web_ui.md` |

Control tables (in every layer's database):

| Table | Purpose |
|---|---|
| `sweep_ctl.oracle_load_log`, `vsam_load_log` | which S3 file was loaded, when, with which S3 metadata |
| `sweep_ctl.load_history` | one row per load attempt or promote hop (the ledger) |
| `sweep_ctl.load_rejects` | rejected rows with reason and detail |
| `sweep_ctl.delta_registry` | every delta: table, sequence, rows, source |
| `sweep_ctl.promote_log` | every promote hop per table |
| `sweep_ctl.fe_ddl_log`, `fe_ddl_statements`, `fe_ddl_changes`, `fe_ddl_rules` | FE files and their statements with the last result, what each file changed, the loader rules |
| `sweep_ctl.model_run_log`, `model_ddl_history` | model runs and the DDL they ran |
| `sweep_ctl.layer_identity`, `schema_version` | which layer this database is, and which migrations were applied |
| `sweep_ctl.object_log` | every object (key, index, view...) a run looked at, with the outcome |
| `sweep_delta."<schema>__<table>"` | the stored delta rows (removed by `promote --purge`) |
| `sweep_stage` | big temporary staging tables (normally empty; `layers cleanup-stage` removes leftovers) |

---

## 17. The web UI (optional)

Everything in this guide can also be started from a browser. The UI is one file, standard library only, nothing to install:

```bash
python3 sweep_ui.py --add-admin NAME # first time: create an admin (asks for a password)
python3 sweep_ui.py                  # https://<host-ip>:8000 (listens on 0.0.0.0; needs settings/sweep_certificate.pem and settings/sweep_key.pem)
python3 sweep_ui.py --http           # without https
python3 sweep_ui.py --host 127.0.0.1 # this host only (then use an SSH / SSM tunnel)
python3 sweep_ui.py --demo           # sample data, no database, nothing is run
```

| Screen | Use it to |
|---|---|
| Dashboard | see the state of all layers at a glance |
| Objects Explorer | see which keys, indexes, views, triggers and other objects each layer has, what is missing, and everything that belongs to one table |
| Pipelines | run Oracle / VSAM steps (forms show only the flags each step accepts, the command is shown and can be edited); tabs LAYERS (migrate, manifests, views, reset-table), REPORTS. The button *Jobs & Logs* at the bottom right of every page shows the jobs with their live logs |
| Loads & Monitor | progress, speed, estimated time left and workers of running loads; load log, load times, runs |
| Deltas & Rejects | deltas, rejected rows and a button to load them again |
| Promote & Purge | the chain as a graph: click a layer or an arrow, then Dry-run or Run; the delta x layer matrix; EXTRA LAYERS; PURGE DELTAS deletes stored deltas nobody needs any more |
| Table Explorer | find a table, see where it stands in every layer, its columns, keys and objects, partitions and loads; Reset table |
| Data Overview | tables in all four layers side by side, row estimates, exact counts |
| FE Files | see which FE file is in which layer, its failed statements with solutions, and what it changed; apply the files that wait |
| Data Models | see the run order and the last result of the models, run them, add a script; lineage and column lineage |
| Validate & Reconcile | what is complete per layer and between two layers, what to do, Excel reports |
| File Explorer | view, upload, download and delete files in the inputs, outputs, `manifest`, `fe_ddl` and `data_models` folders; edit CSV files as a table; read `docs` as formatted pages |
| Settings | databases (extra layers) and layer profiles, settings file, users and the HTTPS certificate |

Rules: every button builds a whitelisted `python3 sweep.py ...` command and starts it as a background job (so `status` and `monitor` see it); dry run is on by
default; promoting data into diamond (Promote to diamond, Chain until diamond) and FE files that change rows in diamond need the typed confirmation `CONFIRM PROMOTE`; everybody logs in: Admins can use everything, Viewers
only read status, numbers and the validate / reconcile reports. Keep the port restricted in the security group as well. Details: [web_ui.md](web_ui.md).

