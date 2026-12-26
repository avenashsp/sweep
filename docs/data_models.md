# Data models - `data_models/` and `sweep.py models`

The data models are **Python scripts in this repository** (`data_models/DM<nn>_<name>.py`). They run in **silver**, after the bronze -> silver promote and **before** the promote to gold. The runner starts each script in
its own subprocess and gives it only the silver credentials.

```
python3 sweep.py models list                     # models in run order with inputs, outputs, dependencies
python3 sweep.py models run [--models a,b] [--with-deps] [--full] [--force] [--workers N] [--dry-run] [--skip-promote-check]
python3 sweep.py models status                   # last run of every model and whether it is due
python3 sweep.py chain [--until bronze|silver|models|gold|diamond] [--skip-models] [--models a,b] [--force-models]
```

## 1. Layout

```
data_models/DM02_bank.py                the script (committed); named `DMnn_name.py` (also `NN_name.py`), ordered by the number
data_models/analysis/DM02_bank.analysis.md   the analysis note (rule R8)
data_models/_dm_support.py              shared helpers of DM01-DM11 (a file starting with `_` is never a model)
data_models/lineage/<script>.lineage.json     column lineage shown in the web UI (written by hand)
data_models/models.json                optional per-model overrides (see 3)
data_models/config/<model>/            files people edit (committed), SWEEP_MODEL_CONFIG
data_models/work/<model>/<run_id>/     files the script generates (git-ignored), SWEEP_MODEL_WORKDIR
data_models/logs/<db>_<model>_<ts>.log output of every run (git-ignored)
```

## 2. The run contract

Every model runs as `python3 data_models/<file> [--execute] [--mode full|delta]`, working directory = repository root. `--execute` is omitted only by a person doing a dry run by hand: the runner always passes it.

| Environment variable | Content |
|---|---|
| `PGHOST` `PGPORT` `PGUSER` `PGPASSWORD` `PGDATABASE` | libpq connection to the **silver** database (connection from `settings/sweep_settings.env`, database `PGDATABASE_2` - every other `PG*` / `SWEEP_*` variable of the parent is dropped) |
| `PGOPTIONS` | `-c sweep.loader=fe_migration -c sweep.capture=<run_id>:<model>`: the session is a model session (`createdby_m` = `fe_migration`) and its DDL is captured |
| `SWEEP_LAYER` | `silver` |
| `SWEEP_RUN_ID` | the run id (also written to `model_run_log` and the `load_history` rows) |
| `SWEEP_MODEL` / `SWEEP_MODE` | model name / `full` or `delta` |
| `SWEEP_MODEL_WORKDIR` | `data_models/work/<model>/<run_id>` (created) |
| `SWEEP_MODEL_CONFIG` | `data_models/config/<model>/` (created) |
| `SWEEP_INPUT_DELTAS` | JSON per input table: `{"full": true}` or `{"full": false, "delta_table": "sweep_delta.<schema>__<table>", "seq_from": N, "seq_to": M}` (delta rows: `_seq > N AND _seq <= M`, columns of the table + `_seq`, `_op`, `_row_no`) |

A model prints exactly one line `SWEEP_MODEL_RESULT {json}` on stdout and exits `0`; any error exits non-zero. Without the result line a run counts as failed. The optional `SWEEP_MODEL_PGUSER` / `SWEEP_MODEL_PGPASSWORD` (in `settings/sweep_settings.env` or the environment) give a model another account of the same silver database, for example one that may write the output tables. `SWEEP_MODEL_TIMEOUT` (seconds, default 21600 = 6 h) or the `timeout` of the header ends a run: the process group is killed and the run is `FAILED`.

## 3. The header (`SWEEP_MODEL`)

A literal dict at the top of the script, read with `ast.literal_eval` (the script is never imported or executed to read it):

```python
SWEEP_MODEL = {
    "name": "dm10_brokerglpair",
    "inputs": ["bss00098.stg_genledgeinterface_v", "bcs.broker"],
    "outputs": ["bcs.brokerglpair"],
    "depends_on": [],
    "delta_strategy": "update_in_place",       # or insert_missing
    "update_key": ["hogan_product_code", "total_number"],
    "timeout": 3600,
}
```

`data_models/models.json` (optional) overrides header values by model name (`{"models": {"<name>": {"depends_on": [...]}}, "disabled": ["<name>"]}`). A script **without** a header falls back to the static scan of its SQL strings, with a warning.

**A new script:** put the file into `data_models/`, or use *Add script…* on the Data Models page of the web UI. It checks the header against the other models before the file is saved. No other step is needed: the next `models run` finds it.

## 4. Order, dependencies, failures

Models run in numeric file prefix order, but a model always after the models in its `depends_on` (a cycle is an error naming the cycle). `--workers N` runs independent models in parallel. **A failed model blocks only its dependents** (they are recorded `SKIPPED`); the others continue; the exit code is 1.

## 5. When does a model run?

When it **never succeeded**, or an input table received a **delta or an FE change** since its last SUCCESS, or an upstream model it depends on ran in this run. `--force` runs always, `--full` runs in full mode. A failed run **does not advance** its input sequences (they are stored only with a SUCCESS in `sweep_ctl.model_run_log`), so the next run sees the same deltas again. An input that is the output of another model, whose delta was purged, or that an FE file changed, is read **in full**.

## 6. Preconditions (checked before any model starts)

| | |
|---|---|
| (a) | no pending FE files in silver |
| (b) | no PENDING or FAILED bronze -> silver delta for the input tables (`--skip-promote-check` skips this one only) |
| (c) | the inputs exist in silver and the layer guard passes (the connected database is the silver database) |
| (d) | the output tables exist |
| (e) | the DDL capture event trigger `sweep_capture_ddl` exists (migration 3, needs `rds_superuser` on Aurora) |

A violation refuses the whole run and lists every problem. **Output guard:** an output table that is also a table the loaders fill (Oracle / VSAM manifests of bronze or silver, or a load log) makes **that model fail with a clear message and nothing is written**.

## 7. After a model exits 0

The runner verifies every output table: it exists and has a **primary key** or is `promote_mode=insert_only` in the silver manifest; otherwise the run is `FAILED`. The runner then applies the **audit post-step** (the six canonical audit columns and `trg_sweep_audit` on every output table and every table the model created or altered) and stores the DDL it captured in `model_run_log.ddl_capture` (see the DDL capture section of 10). The outcome (status, mode, exit code, log file, input sequences, the result line, the captured DDL) is in `sweep_ctl.model_run_log`.

## 8. Promote gate

`promote --from silver --to gold` refuses a `model_output` table whose producing model has no SUCCESS newer than the latest delta of its silver inputs (message names the model and the reason); `--ignore-model-status` overrides. `chain --skip-models` promotes without running the models (and without this check).

## 9. Rules for adapting a script (R1 - R13)

1. **R1** Do not change the core logic. Prove it: a test compares the adapted script's output rows with the original script's (for DM01-DM11 the tests in `tests/test_dm_models.py` check dry-run default, the six audit columns and the cleanups).
2. **R2** Add the `SWEEP_MODEL` header.
3. **R3** The connection comes from the libpq environment; command-line options still override.
4. **R4** `--execute` (dry run without it) and `--mode full|delta`.
5. **R5** Generated files go to `SWEEP_MODEL_WORKDIR`; files people edit go to `SWEEP_MODEL_CONFIG`.
6. **R6** Delta mode reads the delta tables of `SWEEP_INPUT_DELTAS`.
7. **R7** Print the `SWEEP_MODEL_RESULT` line and exit non-zero on error.
8. **R8** Write an analysis note (`data_models/analysis/<script>.analysis.md`) before changing a script.
9. **R9 (source schema)** The source schema is always `bss00098`. Never `bss00099`.
10. **R10 (testing tables)** A table name ending in `_backup` is a testing table: the real name drops the suffix (the target of DM10 is `bcs.brokerglpair`). An **input** name ending in `_backup` is not changed but reported.
11. **R11 (outputs)** An output table never has the name of a loaded table (the runner guard of section 6).
12. **R12 (idempotent)** The default strategy is **`update_in_place`** with a key derived from the source key - insert when no output row has the key; update the non-key business columns only where a value differs (NULL-safe) in a row the model created (audit `modifiedby` / `modifieddate`); leave a row somebody else created alone and count it as `skipped_foreign`; `id`, `createddate` and `createdby` never change. Re-running the same delta changes nothing. A model **may** delete, truncate or drop where its own logic needs it (DM01 drops its temporary columns; DM03-DM06 and DM11 keep `--replace` = delete the model's own rows, `createdby_m = 'fe_migration'`, and `--truncate`), but the runner never passes those flags: they are by-hand options, and a run under the runner is always the idempotent upsert. If the key is not unique or the mapping is unclear, **STOP and ask**.
13. **R13** Use `insert_missing` only when no key can be derived, and only after asking.

A test fails when `bss00099` or an output name ending in `_backup` appears in `data_models/` or in a `SWEEP_MODEL` header.

## 10. The models DM01-DM11

The eleven real models are standalone scripts that also run under the runner. Run by hand: `python3 data_models/DMnn_<name>.py` (dry run) and
`python3 data_models/DMnn_<name>.py --execute`; the runner calls them with `--execute --mode full|delta` (both are idempotent: a model compares its
source with its target and writes only the difference). The connection comes from the libpq environment (`PGHOST`, `PGPORT`, `PGUSER`, `PGPASSWORD`,
`PGDATABASE`), overridable with `--host/--port/--user/--password/--db`. No host or password is hard-coded.

**Numbered order.** The models run in the order of their number, DM01 first and DM11 last: the runner orders by the number and every header declares
`depends_on` = the model before it, so the order also holds with `models run --workers N`, and a failed model blocks every model after it.

| Model (name in `model_run_log`) | Output | Natural key | Strategy |
|---|---|---|---|
| `DM01_cusip.py` (dm01_cusip) | `<schema>.cusip_amount_range` in 8 schemas (bss01001, bss01104, 05, 08, 10, 12, 15, 16) | `(seqid, begin_balance)` | Phase A adds 3 JSONB columns to the loaded `<schema>.cusip` and fills them, Phase B upserts the child, Phase C drops the columns again; `cusip` is an input, not an output |
| `DM02_bank.py` (dm02_bank) | `bcs.bank` | `bankid` | adds `bank_statement_mnemonic` (`ALTER TABLE`), fills it from `bcs.stg_program_bank_primary_rec_v`, five manual overrides; `createdby_m` flips to `fe_migration` |
| `DM03_waterfall.py` (dm03_waterfall) | `bcs.waterfall` | `(waterfall_code, broker_id)` | insert if missing from 7 schemas, then `secondary_broker_id = 111` for two CUSIPs; table created by an FE file |
| `DM04_waterfall_program_bank.py` (dm04_waterfall_program_bank) | `bcs.waterfall_program_bank` | `(waterfall_id, bank_id)` | insert if missing (unrolls 10 bank / 30 product columns); unique index created by the script; FE file creates the table |
| `DM05_waterfall_customer.py` (dm05_waterfall_customer) | `<schema>.waterfall_customer` in 7 schemas | `(waterfall_id, investor_account_id)` | insert if missing; opted_out from `stg_mxsopt_wrk_v` (optional, not a listed input) |
| `DM06_waterfall_customer_opt_out_bank.py` (dm06_waterfall_customer_opt_out_bank) | `<schema>.waterfall_customer_opt_out_bank` in bss01105, bss01110 | `(wcust_id, wpb_id)` | insert if missing (opted-out customers x banks that only the original waterfall has) |
| `DM07_program_bank_capacity.py` (dm07_program_bank_capacity) | `bcs.program_bank_capacity` | `(broker_id, bank_id)` | NEW insert / CHANGED update; override `(108, 1707) -> 25000000.0000` |
| `DM08_program_bank_rate.py` (dm08_program_bank_rate) | `bcs.program_bank_rate` | `(bank_id, cusip_id)` | NEW insert / CHANGED update (join of 6 tables) |
| `DM09_program_bank_rate_tier.py` (dm09_program_bank_rate_tier) | `bcs.program_bank_rate_tier` | `(program_bank_rate_id, tier_type)` | like DM08 (delta detection + upsert) |
| `DM10_brokerglpair.py` (dm10_brokerglpair) | `bcs.brokerglpair` | `(hogan_product_code, total_number)` | insert if missing; map file `data_models/config/dm10_brokerglpair/hogan_broker_map.csv` |
| `DM11_ledger_config.py` (dm11_ledger_config) | `<schema>.ledger_config` in 9 schemas | `(broker_id, tran_code)` = `pk_ledger_config1` | insert if missing; `--replace` / `--truncate` by hand only |

**Output tables of DM01 and DM03-DM06 are created by FE files** (the runner requires every output to exist and to have a **primary key** or be `insert_only`):
declare `PRIMARY KEY (seqid, begin_balance)` on `cusip_amount_range`, and a primary key (surrogate id) plus the unique natural key above on the others.
Each note in `data_models/analysis/` lists the columns the script writes.

Discovery accepts the names `DM<nn>_name` and `NN_name`; models are ordered by the number, and the name in `model_run_log` is the
lower-cased stem **with** the DM number (`dm02_bank`). A model whose output is also an Oracle table (`bcs.bank`) must be listed in the **silver
manifest with track `model_output`** (the output-name guard of section 6 then lets it write that table; the Oracle row stays in the bronze manifest).
Each script has an analysis note `data_models/analysis/DMnn_<name>.analysis.md`. The adaptations of the originals (the project owner's 11-model set; the core logic is unchanged): no `_bkp3` / `_backup` suffix on any table, `bss00098`,
libpq environment, the `SWEEP_MODEL` header, `--mode`, `SWEEP_MODEL_WORKDIR` for generated files, the `SWEEP_MODEL_RESULT` line, and the audit handling below.

### Audit columns in the models

No `CREATED_BY` constant, no `migration_hub`, no literal in `createdby` / `createddate` / `modifiedby` / `modifieddate`. A model session sets
`sweep.loader = 'fe_migration'`. Every run first executes `ALTER TABLE ... ADD COLUMN IF NOT EXISTS` for the six audit columns and creates `trg_sweep_audit` (idempotent).
INSERT: `createdby = modifiedby = SESSION_USER`, `createddate = modifieddate = now()` (one call), `createddate_m = now()`, `createdby_m = 'fe_migration'`.
UPDATE: the data columns + `modifiedby = SESSION_USER` + `modifieddate = now()` (DM02 also `createdby_m = 'fe_migration'`). The model's own rows are recognised by
`createdby_m = 'fe_migration'`. Legacy variants a target carries (`created_at`, `created_by`, ...) are filled with `CURRENT_TIMESTAMP` / `SESSION_USER` and never renamed.
Details and the rules for every layer: [audit_columns.md](audit_columns.md).

### DDL capture and replay (silver -> gold -> diamond)

A model may run DDL in silver (DM02: `ALTER TABLE bcs.bank ADD COLUMN bank_statement_mnemonic`). The runner starts every model with
`PGOPTIONS='-c sweep.loader=fe_migration -c sweep.capture=<run_id>:<model>'`; the event trigger `sweep_capture_ddl` (migration 3, needs `rds_superuser`
on Aurora) writes every DDL command of that session into `sweep_ctl.model_ddl_history`. After the run the runner applies the audit post-step to every
output / created / altered table (also captured) and stores the list in `model_run_log.ddl_capture`. A run is refused (precondition (e)) when the event trigger does not exist.

`promote` then replays the table's DDL **before** it copies the rows: from the *source* catalog it generates idempotent statements (the table when missing,
missing columns - NOT NULL only with a default -, primary / unique / check constraints and plain indexes by name, the audit trigger), runs them in the target
and records them in the target's `model_run_log`, so the next hop replays them too. It never drops anything and is not counted as drift. On a layer with
`allow_ddl=false` (gold, diamond) the replay needs **`promote --allow-ddl`** (also `chain --allow-ddl`); without it the promote reports the drift and names the flag.

