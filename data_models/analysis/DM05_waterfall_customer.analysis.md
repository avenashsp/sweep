# DM05_waterfall_customer.py - analysis note

Real data model: Waterfall customer, 7 schemas into <schema>.waterfall_customer. The project owner's standalone script (`05_waterfall_customer.py`, 11-model set) is the reference: the core model logic is unchanged, only the points below were adapted.

## What the script does

For each of the seven schemas: investor accounts (`<schema>.investoraccount`) are combined with `bcs.waterfall` (SF8888629). With `<schema>.stg_mxsopt_wrk_v` the matching broker accounts get `opted_out = TRUE` (waterfall = `original_brk_cusip`), all other accounts `opted_out = FALSE`; a schema without that staging table (or empty) falls back to `opted_out = FALSE` for all accounts. bss01104 is special: accounts 1581761 and 1587633 are opted out, all others not, and `secondary_primary_bank_id = 111` is set for waterfall SF0000111. Only `(waterfall_id, investor_account_id)` pairs that are not in the target yet are inserted. DRY RUN unless `--execute`.

Natural key: `(waterfall_id, investor_account_id)` (natural key of the script's `NOT EXISTS` check); it is the `update_key` of the header and the key promote needs on the output table.

## What was adapted (and nothing else)

| Topic | Change |
|---|---|
| Names | no test-copy suffix on any table name (`_backup` / `_bkp3` in the original defaults and fallbacks are gone); source and target are the same silver database |
| Connection | no hard-coded host / user / password / database: libpq environment (`PGHOST`, `PGPORT`, `PGUSER`, `PGPASSWORD`, `PGDATABASE`), the CLI overrides (`--host`, `--src-db`, `--tgt-db`, ...) stay |
| Runner | `SWEEP_MODEL` header (name, inputs, outputs, depends_on, delta_strategy, update_key, timeout), `--mode full|delta` (both idempotent), `SWEEP_MODEL_WORKDIR` for generated files (instead of `$VSAM_OUT`), last line `SWEEP_MODEL_RESULT {json}`, non-zero exit on error; still runs standalone: `python3 data_models/DM05_waterfall_customer.py --execute` |
| Audit columns | the `CREATED_BY` constant (`FE_MIGRATION_TEAM`) and every literal in createdby / createddate / modifiedby / modifieddate are gone. Each run first executes `ALTER TABLE ... ADD COLUMN IF NOT EXISTS` for the six canonical audit columns and creates the audit trigger, then: INSERT = createdby = modifiedby = `SESSION_USER`, createddate = modifieddate = one `now()`, createddate_m = `now()`, createdby_m = `'fe_migration'`; UPDATE = modifiedby = `SESSION_USER`, modifieddate = `now()` (docs/audit_columns.md) |
| Session | `sweep.loader = 'fe_migration'` is set for every psql session of the script (PGOPTIONS) |
| Own rows | the model's own rows are recognised by `createdby_m = 'fe_migration'`, so `--replace` deletes exactly those |
| Destructive flags | `--replace` (delete own rows) and `--truncate` stay (decision of the project owner: a model may delete, truncate or drop); the runner never passes them, they are by-hand options |

## Points to check on the real database

* `<schema>.waterfall_customer` is created by an FE file in the seven schemas; declare `PRIMARY KEY (wcust_id)` (DM06 reads `wcust_id`) and the unique `(waterfall_id, investor_account_id)`.
* `stg_mxsopt_wrk_v` is optional, so it is **not** listed in `inputs` (the runner requires every listed input to exist). The consequence: a delta on that staging table alone does not re-run the model; run it with `models run --force` or let a delta on `investoraccount` / `bcs.waterfall` trigger it.
* The bss01104 UPDATE also sets `modifiedby` / `modifieddate`.
