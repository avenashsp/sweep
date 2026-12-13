# DM01_cusip.py - analysis note

Real data model: Unified CUSIP parent + CUSIP_AMOUNT_RANGE child, in 8 schemas. The project owner's standalone script (`01_cusip.py`, 11-model set) is the reference: the core model logic is unchanged, only the points below were adapted.

## What the script does

For each of the schemas bss01001, bss01104, bss01105, bss01108, bss01110, bss01112, bss01115, bss01116, in one transaction:

* **Phase A** adds `begin_balance`, `end_balance`, `mmda_percentage` (JSONB) to `<schema>.cusip` if missing and fills them in keyset chunks of `--batch-size` cusipids: matched rows from the staging arrays (`bcs.stg_mxstbl_rec_v` for bss01001, `<schema>.stg_program_table_bank_rec_v` for the others), unmatched rows get the 5-element default arrays.
* **Phase B** unpivots the arrays into `<schema>.cusip_amount_range`, deduplicated on `(seqid, begin_balance)`: UPDATE a row only when `end_balance` / `mmda_percentage` differ, INSERT the missing ones; creates / repairs the constraints (`uq_car_seqid_begin`, `ck_car_*`, FK to `cusip(seqid)`).
* **Phase C** drops the three temporary columns from `<schema>.cusip` again.

`<schema>.cusip` is a table the bronze->silver load fills, so it is an **input** of the model (not an output); the only output per schema is `cusip_amount_range`. DRY RUN unless `--execute`.

Natural key: `(seqid, begin_balance)` (`seqid` comes from `<schema>.cusip`; `cusip_amount_range` has `uq_car_seqid_begin (seqid, begin_balance)`); it is the `update_key` of the header and the key promote needs on the output table.

## What was adapted (and nothing else)

| Topic | Change |
|---|---|
| Names | no test-copy suffix on any table name (`_backup` / `_bkp3` in the original defaults and fallbacks are gone); source and target are the same silver database |
| Connection | no hard-coded host / user / password / database: libpq environment (`PGHOST`, `PGPORT`, `PGUSER`, `PGPASSWORD`, `PGDATABASE`), the CLI overrides (`--host`, `--src-db`, `--tgt-db`, ...) stay |
| Runner | `SWEEP_MODEL` header (name, inputs, outputs, depends_on, delta_strategy, update_key, timeout), `--mode full|delta` (both idempotent), `SWEEP_MODEL_WORKDIR` for generated files (instead of `$VSAM_OUT`), last line `SWEEP_MODEL_RESULT {json}`, non-zero exit on error; still runs standalone: `python3 data_models/DM01_cusip.py --execute` |
| Audit columns | the `CREATED_BY` constant (`FE_MIGRATION_TEAM`) and every literal in createdby / createddate / modifiedby / modifieddate are gone. Each run first executes `ALTER TABLE ... ADD COLUMN IF NOT EXISTS` for the six canonical audit columns and creates the audit trigger, then: INSERT = createdby = modifiedby = `SESSION_USER`, createddate = modifieddate = one `now()`, createddate_m = `now()`, createdby_m = `'fe_migration'`; UPDATE = modifiedby = `SESSION_USER`, modifieddate = `now()` (docs/audit_columns.md) |
| Session | `sweep.loader = 'fe_migration'` is set for every psql session of the script (PGOPTIONS) |
| Own rows | the model's own rows are recognised by `createdby_m = 'fe_migration'`, so `--replace` deletes exactly those |
| Destructive flags | `--replace` (delete own rows) and `--truncate` stay (decision of the project owner: a model may delete, truncate or drop); the runner never passes them, they are by-hand options |

## Points to check on the real database

* `<schema>.cusip_amount_range` must exist before the first run (the runner requires every output table to exist): create it with an FE file that declares `PRIMARY KEY (seqid, begin_balance)` (the runner also requires a primary key on every output; the script's `CREATE TABLE IF NOT EXISTS` is only a safety net for a manual run).
* Phase A updates rows of the loaded table `<schema>.cusip` (three temporary columns) and Phase C drops the columns again. The DDL is captured and replayed by promote, the row UPDATEs change `modifiedby` / `modifieddate` of `cusip` through the audit trigger: check the first promote after the model.
* The first model of the chain: `depends_on` is empty; every later model depends on the one before it (numbered order).
