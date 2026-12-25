# SWEEP: Unified Data Migration Framework (v7.4.4)

SWEEP migrates large financial datasets into **AWS RDS Aurora PostgreSQL** from two sources:

- **Oracle**: DDL dumps plus data files in S3
- **VSAM**: flat files described by COBOL copybooks, in S3

Data is streamed from S3 straight into PostgreSQL (`aws s3 cp - | gzip -dc | psql \copy`) with no local staging.

Since 6.0.0 the target is a **medallion chain of four databases in one Aurora cluster**: `bronze` (raw) -> `silver` -> `gold` (the gate) -> `diamond` (what the application uses). S3 is read **once**, into bronze; the other layers are filled by `sweep.py promote` (or `sweep.py chain`) from the previous layer, never from S3. See [layers and promote](docs/layers_and_promote.md).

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
python3 sweep.py check            # pre-flight: deps, DB, AWS, S3, input files (exit 1 if unusable)
```

`settings/sweep_settings.env` is the **one settings file for all layers** (8.35). It holds the password and is git-ignored; never commit it. Host, port, user, password and database names in it win over values exported in your shell; every other
setting can be overridden for one run (`ORACLE_WORKERS=8 python3 sweep.py ...`). Instead of `PGPASSWORD` you can use `~/.pgpass`, `PGSERVICE`, or `SWEEP_ALLOW_NO_PASSWORD=1`.

## Usage

```bash
python3 sweep.py oracle run-all --workers 8     # full Oracle pipeline (stops at the first failing step)
python3 sweep.py vsam run-all --workers 8       # full VSAM pipeline
python3 sweep.py run-all --track all --bg       # both tracks, as one background job

python3 sweep.py status                         # background jobs (RUNNING / FINISHED / ERRORED / STOPPED)
python3 sweep.py monitor -w                     # live ingestion dashboard
python3 sweep.py logs -f                        # tail logs
python3 sweep.py stop                           # stop jobs (and their child processes)
```

Individual steps are modules, run from the repository root:

```bash
python3 sweep.py vsam load-data --workers 4
python3 -m track_vsam.vsam_07_load_data --workers 4      # same thing, without the CLI wrapper
```

Every step exits `0` on success and non-zero on failure (`2` for an invalid selection or a missing / refused `--layer`, `3` when the connected database is not the layer's database).

> **Loads (both tracks):** every file is loaded in one transaction through temp staging tables; bad rows are rejected and
> reported (`sweep_ctl.load_rejects`, `Reject_Summary` / `Rejected_Rows` sheets) and never fail a file unless
> `--max-rejects N` is given. A file is loaded again when its S3 LastModified / ETag / size changed **or its target table is empty**
> (or with `--reload`). Both tracks write their own log table (`sweep_ctl.oracle_load_log` / `vsam_load_log`).
> Oracle loads parent tables first. A VSAM table without a primary key is replaced by the newest snapshot; in a *partial*
> run (`--company` / `--tables` / `--limit-files`) replacing a populated table needs `--force-truncate`. `--dry-run` lists
> what would be loaded.

### Layers, promote and migrate

```bash
python3 sweep.py migrate --all-layers                          # versioned sweep_ctl migrations (first thing on every database)
python3 sweep.py layers init-manifests                         # draft layers/<layer>_tables.csv for review
python3 sweep.py layers scan-models                             # draft the silver VSAM list and the model outputs from the data_models/ headers
python3 sweep.py layers check                                  # reachable, PostgreSQL >= 16, migrated, drift, sequences
python3 sweep.py layers reconcile --from bronze --to silver    # counts + key hash; run it BEFORE the first chained delta

python3 sweep.py oracle load-data --layer bronze               # S3 is read into bronze only (also: vsam load-data)
python3 sweep.py promote --from bronze --to silver             # one hop, applying the captured deltas in sequence order
python3 sweep.py promote --from silver --to gold --dry-run
python3 sweep.py fe-ddl status                                 # FE SQL files (fe_ddl/) applied / pending per layer
python3 sweep.py fe-ddl apply --layer silver                   # FE files run in silver only; then: fe-ddl promote --from silver --to gold ...
python3 sweep.py models run                                     # the data models (data_models/) in silver, when an input changed
python3 sweep.py validate --layer silver                        # one report and a verdict per layer
python3 sweep.py chain --until gold                     # load bronze, promote to silver, FE files, models, gold, review ...
python3 sweep.py promote --from gold --to diamond          # ... then diamond (explicit; diamond is the live database)
python3 sweep.py promote --status                              # delta x layer status matrix

python3 sweep.py layers add --name diamond_1 --database <name>     # an extra layer after diamond (create the empty database first)
python3 sweep.py layers copy --from diamond --to diamond_1 --dry-run   # check first, then without --dry-run: a complete copy of gold or diamond
python3 sweep.py promote --from gold --to diamond_1                # later: update the copy
```

`--layer {bronze,silver,gold,diamond}` is **required** on every step that touches a database; a step refuses to run when the connected
database is not the one configured for the layer in `sweep_layers.json`. diamond and gold refuse DDL steps (04, 05, 07) without `--allow-ddl`.

### Staging of big files and big promotes

A staged load or promote stages its rows in ONE transaction. TEMP tables live on the DB instance's small **local disk** and are deleted only at COMMIT (chunking does not free them), so a big file can fail with `No space left on device`. Since 7.1.0 the big staging tables can be UNLOGGED tables in schema `sweep_stage` on the auto-growing **cluster volume**: `--staging auto|cluster|temp` (default `auto`: cluster from `--staging-min-mb 256`; env `SWEEP_STAGING`, `SWEEP_STAGING_MIN_MB`) on `oracle load-data`, `vsam load-data`, `promote` and `chain`. It needs `python3 sweep.py migrate` (migration 5); leftovers: `python3 sweep.py layers cleanup-stage --layer X`. Details: [layers and promote](docs/layers_and_promote.md).

### Targeted runs

Every step takes the same selectors - `--tables`, `--schemas`, `--exclude-tables`, `--file` / `--filename`, `--company`, `--dry-run` - which are
validated up front (unknown table or file = clear message, exit code 2). A run **with** filters merges its outputs (file maps, gate results,
metadata, per-table DDL fragments) and leaves every other entry untouched; a run **without** filters is a full run and replaces them. See
[targeting and outputs](docs/targeting_and_outputs.md).

### Pipeline stages

| # | Oracle | VSAM |
|---|--------|------|
| 1 | `extract` metadata | `extract` copybooks |
| 2 | `inventory` S3 files | `inventory` S3 files |
| 3 | `gate` type check | `type-gate` |
| 4 | `gen-ddl` | `gen-ddl` |
| 5 | `apply-ddl` | `apply-ddl` |
| 6 | `load-data` (one transaction per file) | `load-data` |
| 7 | `load-obj` (PK, indexes, FK, views, triggers) | `validate` |
| 8 | `validate` | n/a |

VSAM (7.60): Step 05 `apply-ddl` creates the tables (no keys); Step 06 `load-obj` (optional) creates the primary keys named in the `pkey` column of the `copybook_mapping` sheet (or `korg_overrides`), for the tables you choose (`--tables`, `--exclude`); Step 07 `load-data` only loads data; Step 08 `validate`. Skip Step 06 (`run-all --skip-load-obj`) and every table stays keyless. A key the data cannot carry (duplicates / NULLs) is not applied. With a key: only valid records are loaded and upserted, the rest is rejected; without a key: all data is loaded and only the records that are entirely NULL / sentinel / zero are rejected.

VSAM datatypes (7.4.0, raw bronze): the type of a column always comes from the matched copybook field (`PIC X(n)`, plain `PIC 9(n)` / `S9(n)` and packed `S9(n) COMP-3` integers -> `varchar(n)`, leading zeros kept; packed `COMP-3` and zoned digits with a decimal part -> `numeric(p+s, s)`; binary `COMP` -> `smallint` / `integer` / `bigint` / `numeric(p,0)`; `COMP-1` / `COMP-2` -> `real` / `double precision`; edited pictures -> `text`); the data only widens a `varchar(n)` to the longest value + 2, promotes a big `COMP` to `bigint` and sets a `POSSIBLE_BYTEA` review flag; there is no date / timestamp conversion (do it in silver); the `type_overrides` sheet wins over both. `--agile-mode cpy|infer` (env `SWEEP_AGILE_MODE`, Steps 02-04) controls the AGILETIC source company: `cpy` (default) = like every other company, `infer` = copybook ignored (columns, types and key from the file, the key applied as `AUTO_DISCOVERED`). Details: docs/commands_vsam.md.

## Layout

```
sweep.py                master CLI (run from the repository root)
sweep_ui.py             the web UI (one file)
settings/                    settings file, certificate, key, users and logs of the UI (only the README and the sample are in git)
make_package.py         builds the Word package of the git-tracked files (except tests/)
sweep_stream.sh         S3 -> stdout streaming pipe
sweep_layers.json       layer profiles (database names, guards)
pyproject.toml, requirements*.txt, CHANGELOG_*.md, README.md

engine/                 the shared engine used by both tracks
  core/                 shared code: config/env + psql helpers (sweep_common), OS-specific code (sweep_platform), audit columns (sweep_audit),
                        selectors (sweep_targeting), merge-safe outputs (sweep_merge), DDL fragments (sweep_ddlfrag), S3 streaming (sweep_streaming)
  pipeline/             layers + manifests + objects (sweep_layers, sweep_layer_cmds, sweep_objects), shared load pipeline (sweep_loadpipe),
                        delta capture (sweep_delta), promote / chain (sweep_promote), extra layers and copies (sweep_copy), S3 metadata (sweep_s3meta)
  evolution/            FE SQL files and loader rules (sweep_fe_ddl, sweep_fe_rules), data-model runner (sweep_models), migrations (sweep_migrate)
  checks/               reconcile / check / validate (sweep_reconcile), ledger + FE overlay (sweep_validate)
  monitor/              background jobs and the live dashboard (sweep_bg, sweep_jobs, sweep_metrics, sweep_dashboard, sweep_format)
track_oracle/           Oracle track (steps 01-08) + inputs/
track_vsam/             VSAM track (steps 01-07) + inputs/ (mapping and override workbooks)
data_models/            the data models (Python scripts, config/, work/, logs/)
fe_ddl/                FE SQL files (FE<number>_<description>.sql)
layers/                 per-layer table and object manifests
tests/                  pytest suite (integration tests need a reachable PostgreSQL)
docs/                   overview, command and flag references, output descriptions
```

The repository root is importable because every entry point is run from it (`python3 sweep.py`, `python3 -m track_vsam.vsam_07_load_data`); `sweep.py` puts the root first on `PYTHONPATH` for the steps it starts, and the scripts run by path (`engine/monitor/sweep_bg.py`, `data_models/*.py`) insert the root themselves.

Generated `logs/` (in `track_*/`, `data_models/` and `settings/`), `reports/` and `outputs/` folders are git-ignored.

## Development

```bash
pip install -r requirements-dev.txt
python3 -m pyflakes .
python3 -m pytest                     # PG* env vars (or SWEEP_ALLOW_NO_PASSWORD=1) enable the integration tests
python3 make_package.py         # fdicsweep_package_v<version>.docx in package/ (git-tracked files except `tests/`, zip + base64, self-extracting commands)
```

## Documentation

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
- [Changelog](CHANGELOG_v8.41.md)
