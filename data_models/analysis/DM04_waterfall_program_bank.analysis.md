# DM04_waterfall_program_bank.py - analysis note

Real data model: Waterfall program bank, 7 schemas into bcs.waterfall_program_bank. The project owner's standalone script (`04_waterfall_program_bank.py`, 11-model set) is the reference: the core model logic is unchanged, only the points below were adapted.

## What the script does

Unrolls the ten bank CUSIP columns of `<schema>.stg_program_table_bank_rec_v` and the thirty product columns of `<schema>.stg_product_info_rec_type4_v`, joins them through `<schema>.cusip.agileticsfundnumber`, resolves `waterfall_id` from `bcs.waterfall` (output of DM03) and inserts the `(waterfall_id, bank_id)` pairs missing in `bcs.waterfall_program_bank` (`NOT EXISTS` + `ON CONFLICT DO NOTHING`). `allocation_percent` and `primary_indicator` are derived from the weighted rate and priority. Afterwards `priority = 0` where `allocation_percent > 0`, and `primary_indicator = 0` for bank 427 of waterfall SF8888629.

The script runs `ALTER COLUMN effective_date DROP NOT NULL` and creates the unique index `uq_waterfall_program_bank_wf_bank (waterfall_id, bank_id)` (idempotent DDL, kept: it is part of the specification). DRY RUN unless `--execute`.

Natural key: `(waterfall_id, bank_id)` (unique index `uq_waterfall_program_bank_wf_bank` created by the script); it is the `update_key` of the header and the key promote needs on the output table.

## What was adapted (and nothing else)

| Topic | Change |
|---|---|
| Names | no test-copy suffix on any table name (`_backup` / `_bkp3` in the original defaults and fallbacks are gone); source and target are the same silver database |
| Connection | no hard-coded host / user / password / database: libpq environment (`PGHOST`, `PGPORT`, `PGUSER`, `PGPASSWORD`, `PGDATABASE`), the CLI overrides (`--host`, `--src-db`, `--tgt-db`, ...) stay |
| Runner | `SWEEP_MODEL` header (name, inputs, outputs, depends_on, delta_strategy, update_key, timeout), `--mode full|delta` (both idempotent), `SWEEP_MODEL_WORKDIR` for generated files (instead of `$VSAM_OUT`), last line `SWEEP_MODEL_RESULT {json}`, non-zero exit on error; still runs standalone: `python3 data_models/DM04_waterfall_program_bank.py --execute` |
| Audit columns | the `CREATED_BY` constant (`FE_MIGRATION_TEAM`) and every literal in createdby / createddate / modifiedby / modifieddate are gone. Each run first executes `ALTER TABLE ... ADD COLUMN IF NOT EXISTS` for the six canonical audit columns and creates the audit trigger, then: INSERT = createdby = modifiedby = `SESSION_USER`, createddate = modifieddate = one `now()`, createddate_m = `now()`, createdby_m = `'fe_migration'`; UPDATE = modifiedby = `SESSION_USER`, modifieddate = `now()` (docs/audit_columns.md) |
| Session | `sweep.loader = 'fe_migration'` is set for every psql session of the script (PGOPTIONS) |
| Own rows | the model's own rows are recognised by `createdby_m = 'fe_migration'`, so `--replace` deletes exactly those |
| Destructive flags | `--replace` (delete own rows) and `--truncate` stay (decision of the project owner: a model may delete, truncate or drop); the runner never passes them, they are by-hand options |

## Points to check on the real database

* `bcs.waterfall_program_bank` is created by an FE file; declare `PRIMARY KEY (wpb_id)` (DM06 reads the id as `wpb_id`) and the unique `(waterfall_id, bank_id)`.
* Both post-insert UPDATEs also set `modifiedby` / `modifieddate`.
* `<schema>.cusip` is read after DM01 (numbered order), when its temporary JSONB columns are already dropped again.
