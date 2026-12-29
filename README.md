# SWEEP: Unified Data Migration Framework

SWEEP migrates large financial datasets into **AWS RDS Aurora PostgreSQL** from two sources:

- **Oracle**: DDL dumps plus data files in S3
- **VSAM**: flat files described by COBOL copybooks, in S3

Data is streamed from S3 straight into PostgreSQL (`aws s3 cp - | gzip -dc | psql \copy`); nothing is saved on the machine that runs SWEEP.

The target is a **chain of four databases in one Aurora cluster**: `bronze` (raw) -> `silver` -> `gold` (the gate) -> `diamond` (what the application uses). S3 is read **once**, into bronze; the other layers are filled by `sweep.py promote` (or `sweep.py chain`) from the previous layer, never from S3. Extra layers (complete copies of gold or diamond) can be added. See [layers and promote](docs/layers_and_promote.md).

New here? Read the [end-to-end guide](docs/end_to_end_guide.md) first: it explains every word and has the runbooks for the first load (Day 1) and later deliveries (Day 2).

## Requirements

- Python 3.9+ with `pandas`, `numpy`, `openpyxl`, `boto3`, `python-dateutil` (`pip install -r requirements.txt`)
- `psql` (PostgreSQL client) and the AWS CLI on `PATH`
- PostgreSQL **16 or later** on the target (the loaders validate values with `pg_input_is_valid`)
- Network access to the Aurora cluster and the S3 buckets

## Setup

```bash
pip install -r requirements.txt   # or: pip install -e .   (adds the `sweep` command)
cp settings/sweep_settings.env.sample settings/sweep_settings.env && chmod 600 settings/sweep_settings.env
# edit it: PGHOST, PGUSER, PGPASSWORD, the four database names (PGDATABASE_1 = bronze ... PGDATABASE_4 = diamond), S3 buckets
python3 sweep.py check                  # pre-flight: deps, DB, AWS, S3, input files, settings file (exit 1 if unusable)
python3 sweep.py migrate --all-layers   # control tables in all databases; also after every update of the code
```

The input files are not in git. Put the Oracle DDL dump into `track_oracle/inputs/` and the copybooks and the two workbooks into `track_vsam/inputs/`.

`settings/sweep_settings.env` is the **one settings file for all layers**. It holds the password and is git-ignored; never commit it. Host, port, user, password and database names in it win over values exported in your shell; every other
setting can be overridden for one run (`ORACLE_WORKERS=8 python3 sweep.py ...`). Instead of `PGPASSWORD` you can use `~/.pgpass`, `PGSERVICE`, or `SWEEP_ALLOW_NO_PASSWORD=1`.

## Usage

```bash
python3 sweep.py oracle run-all --workers 8 --layer bronze     # full Oracle pipeline (stops at the first failing step)
python3 sweep.py vsam run-all --workers 8 --layer bronze       # full VSAM pipeline
python3 sweep.py run-all --track all --layer bronze --bg       # both tracks, as one background job

python3 sweep.py status                         # background jobs (RUNNING / FINISHED / ERRORED / STOPPED)
python3 sweep.py monitor -w                     # live ingestion dashboard
python3 sweep.py logs -f                        # tail logs
python3 sweep.py stop                           # stop jobs (and their child processes)
```

Individual steps are modules, run from the repository root:

```bash
python3 sweep.py vsam load-data --layer bronze --workers 4
python3 -m track_vsam.vsam_07_load_data --layer bronze --workers 4      # same thing, without the CLI wrapper
```

Every step exits `0` on success and non-zero on failure (`2` for an invalid selection or a missing `--layer`, `3` when the connected database is not the layer's database).

The same work can be started from a browser with the [web UI](docs/web_ui.md): `python3 sweep_ui.py`.

### How files are loaded

- A file is loaded in one transaction. Big files of Oracle tables with a key are committed in batches instead (`SWEEP_DELTA_BATCH_ROWS`, 5,000,000 rows).
- Bad rows are rejected and reported (`sweep_ctl.load_rejects`, sheets `Reject_Summary` / `Rejected_Rows`). They never fail a file unless `--max-rejects N` is given.
  After the cause is fixed, `python3 sweep.py oracle load-rejects` (or `vsam`) loads the rejected rows again.
- A file is loaded again when its S3 LastModified / ETag / size changed, **when its target table is empty**, or with `--reload`.
- **Oracle, first load (Day 1):** `--fast-bulk` copies directly into tables that have no keys yet. **Later loads (Day 2):** tables with a key are upserted, parent tables
  first; a table without a key in Oracle is replaced by the full snapshot.
- **VSAM:** a table with a primary key is upserted, a table without one is replaced by the newest snapshot. In a *partial* run (`--company` / `--tables` /
  `--limit-files`) replacing a populated table needs `--force-truncate`.
- Each track has its own log table (`sweep_ctl.oracle_load_log` / `vsam_load_log`). `--dry-run` lists what would be loaded.

### Layers, promote and migrate

```bash
python3 sweep.py migrate --all-layers                          # versioned sweep_ctl migrations (first thing on every database)
python3 sweep.py layers init-manifests                         # optional: draft manifest/<layer>_tables.csv for review (chain creates missing lists itself)
python3 sweep.py layers scan-models                             # draft the silver VSAM list and the model outputs from the data_models/ headers
python3 sweep.py layers accept-drafts                          # take the reviewed drafts over into the manifests
python3 sweep.py layers check                                  # reachable, PostgreSQL >= 16, migrated, drift, sequences
python3 sweep.py layers reconcile --from bronze --to silver    # counts + key hash; run it BEFORE the first chained delta

python3 sweep.py oracle load-data --layer bronze               # S3 is read into bronze only (also: vsam load-data)
python3 sweep.py promote --from bronze --to silver             # one hop, applying the captured deltas in sequence order
python3 sweep.py promote --from silver --to gold --dry-run
python3 sweep.py fe-ddl status                                 # FE SQL files (fe_ddl/) applied / pending per layer
python3 sweep.py fe-ddl apply --layer silver                   # FE files run in silver only; then: fe-ddl promote --from silver --to gold ...
python3 sweep.py models run                                     # the data models (data_models/) in silver, when an input changed
python3 sweep.py layers schema-obj --layer silver              # repair: the views and sequences of one layer (normally done by Oracle step 7 and by chain)
python3 sweep.py validate --layer silver                        # one report and a verdict per layer
python3 sweep.py chain --until gold                     # everything above in one command: an empty layer is copied, a layer with data gets the deltas; review ...
python3 sweep.py promote --from gold --to diamond          # ... then diamond (explicit; diamond is the live database)
python3 sweep.py promote --status                              # delta x layer status matrix

python3 sweep.py layers add --name diamond_1 --database <name>     # an extra layer after diamond (create the empty database first)
python3 sweep.py layers copy --from diamond --to diamond_1 --dry-run   # check first, then without --dry-run: a complete copy of gold or diamond
python3 sweep.py promote --from gold --to diamond_1                # later: update the copy
```

`--layer <name>` (or `SWEEP_LAYER`) names the layer: bronze, silver, gold, diamond or an extra layer. The Oracle and VSAM steps work on **bronze** without it, `fe-ddl apply` on
silver. A step refuses to run when the connected database is not the one configured for that layer in `settings/sweep_settings.env`.

### Staging of big files and big promotes

Rows are staged before they are written. TEMP tables live on the small **local disk** of the database instance, so a big file can fail with `No space left on device`. Big staging
tables can therefore be UNLOGGED tables in schema `sweep_stage` on the **cluster volume**, which grows by itself: `--staging auto|cluster|temp` on `oracle load-data`,
`vsam load-data`, `promote` and `chain`. The default `auto` uses the cluster volume from `--staging-min-mb 256` on (env `SWEEP_STAGING`, `SWEEP_STAGING_MIN_MB`).
Leftovers of a killed run: `python3 sweep.py layers cleanup-stage --layer X`. Details: [layers and promote](docs/layers_and_promote.md).

### Targeted runs

Every step takes the same selectors - `--tables`, `--schemas`, `--exclude-tables`, `--file` / `--filename`, `--company`, `--dry-run` - which are
validated up front (unknown table or file = clear message, exit code 2). A run **with** filters merges its outputs (file maps, gate results,
metadata, per-table DDL fragments) and leaves every other entry untouched; a run **without** filters is a full run and replaces them. See
[targeting and outputs](docs/targeting_and_outputs.md).

### Pipeline stages

| # | Oracle | VSAM |
|---|--------|------|
| 1 | `extract` metadata from the DDL dump | `extract` columns from the copybooks |
| 2 | `inventory` S3 files | `inventory` S3 files, match headers to copybook columns |
| 3 | `gate` type check | `type-gate`: types and uniqueness of the keys |
| 4 | `gen-ddl` | `gen-ddl` |
| 5 | `apply-ddl` (tables) | `apply-ddl` (tables, no keys) |
| 6 | `load-data` | `load-obj` (primary keys, optional) |
| 7 | `load-obj` (keys, indexes, foreign keys, triggers) | `load-data` |
| 8 | `validate` | `validate` |

Views and sequences are created by Oracle Step 07 in bronze and by `chain` in the other layers; `layers schema-obj` repairs single ones.

**VSAM keys.** Step 06 creates the primary keys named in the `korg_overrides` sheet or in the `pkey` column of the `copybook_mapping` sheet, for the tables you choose (`--tables`,
`--exclude-tables`). Without it (`run-all --skip-load-obj`) every table stays keyless. A key the data cannot carry (duplicates / NULLs) is not applied. With a key only
valid records are loaded and upserted; without a key everything is loaded except records that are completely empty.

**VSAM datatypes.** Bronze is raw. The type of a column always comes from the matched copybook field (`PIC X(n)`, plain `PIC 9(n)` / `S9(n)` and packed `S9(n) COMP-3` integers -> `varchar(n)`, leading zeros kept; packed `COMP-3` and zoned digits with a decimal part -> `numeric(p+s, s)`; binary `COMP` -> `smallint` / `integer` / `bigint` / `numeric(p,0)`; `COMP-1` / `COMP-2` -> `real` / `double precision`; edited pictures -> `text`); the data only widens a `varchar(n)` to the longest value + 2, promotes a big `COMP` to `bigint` and sets a `POSSIBLE_BYTEA` review flag; there is no date / timestamp conversion (do it in silver); the `type_overrides` sheet wins over both. `--agile-mode cpy|infer` (env `SWEEP_AGILE_MODE`, Steps 02-04) controls the AGILETIC source company: `cpy` (default) = like every other company, `infer` = copybook ignored (columns, types and key from the file, the key applied as `AUTO_DISCOVERED`). Details: [VSAM commands](docs/commands_vsam.md).

## Layout

```
sweep.py                master CLI (run from the repository root)
sweep_ui.py             the web UI (one file)
sweep_meta.sql          the control tables (sweep_ctl, sweep_delta, sweep_stage) for a new database
sweep_stream.sh         S3 -> stdout streaming pipe
make_package.py         builds the Word package of the git-tracked files (without tests/, inputs/ and fe_ddl/*.sql)
settings/               the rules of the layers (sweep_layers.json), the settings file, and the certificate, key, users and logs of the UI
                        (only the README, the sample and sweep_layers.json are in git)
pyproject.toml, requirements*.txt, CHANGELOG_*.md, README.md

engine/                 the shared engine used by both tracks
  core/                 settings + psql helpers (sweep_common), OS-specific code (sweep_platform), audit columns (sweep_audit), selectors (sweep_targeting),
                        merge-safe outputs (sweep_merge), DDL fragments (sweep_ddlfrag), S3 streaming (sweep_streaming), CSV repair (sweep_csvfix)
  pipeline/             layers, manifests and objects (sweep_layers, sweep_layer_cmds, sweep_objects, sweep_objlog), shared load pipeline (sweep_loadpipe),
                        delta capture (sweep_delta), promote / chain (sweep_promote), copies of whole layers (sweep_copy), new tables and columns (sweep_newtables), rejected rows (sweep_rejects),
                        table reset (sweep_reset), S3 metadata (sweep_s3meta)
  evolution/            FE SQL files and their rules (sweep_fe_ddl, sweep_fe_rules), data-model runner (sweep_models), migrations (sweep_migrate)
  checks/               reconcile / check / validate (sweep_reconcile), ledger + FE overlay (sweep_validate)
  monitor/              background jobs and the live dashboard (sweep_bg, sweep_jobs, sweep_metrics, sweep_dashboard, sweep_format)
track_oracle/           Oracle track (steps 01-08)
track_vsam/             VSAM track (steps 01-08)
data_models/            the data models (Python scripts), analysis/, lineage/ and config/
fe_ddl/                 FE SQL files (FE<number>_<description>.sql)
manifest/               table and object manifests per layer
tests/                  pytest suite (integration tests need a reachable PostgreSQL)
docs/                   overview, end-to-end guide, command and flag references, output descriptions
```

The repository root is importable because every entry point is run from it (`python3 sweep.py`, `python3 -m track_vsam.vsam_07_load_data`); `sweep.py` puts the root first on `PYTHONPATH` for the steps it starts, and the scripts run by path (`engine/monitor/sweep_bg.py`, `data_models/*.py`) insert the root themselves.

The `inputs/` folders and the generated `logs/`, `reports/`, `outputs/` and `data_models/work/` folders are git-ignored.

## Development

```bash
pip install -r requirements-dev.txt
python3 -m pyflakes .
python3 -m pytest                     # PG* env vars (or SWEEP_ALLOW_NO_PASSWORD=1) enable the integration tests
python3 make_package.py               # fdicsweep_package_v<version>.docx in package/ (zip + base64, with the commands to extract it)
```

## Documentation

- [End-to-end guide](docs/end_to_end_guide.md) (start here)
- [Project overview](docs/project_overview.md)
- [Oracle commands](docs/commands_oracle.md)
- [VSAM commands](docs/commands_vsam.md)
- [Layers, promote, migrate](docs/layers_and_promote.md)
- [FE SQL files (fe-ddl)](docs/fe_ddl.md)
- [Data models](docs/data_models.md)
- [Audit columns](docs/audit_columns.md)
- [Targeted runs, merge-safe outputs, log tables](docs/targeting_and_outputs.md)
- [Flag and environment reference](docs/flag_arguments.md)
- [Sample outputs](docs/sweep_outputs.md)
- [Web UI](docs/web_ui.md) (`python3 sweep_ui.py`, one file, no install)
- Folder notes: [settings/](settings/README.md), [manifest/](manifest/README.md), [fe_ddl/](fe_ddl/README.md)
- [Changelog](CHANGELOG_v8.56.md)
