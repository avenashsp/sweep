# DM06_waterfall_customer_opt_out_bank.py - analysis note

Real data model: Waterfall customer opt-out bank, bss01105 and bss01110. The project owner's standalone script (`06_waterfall_customer_opt_out_bank.py`, 11-model set) is the reference: the core model logic is unchanged, only the points below were adapted.

## What the script does

For bss01105 and bss01110 (only these two, as specified): takes the opted-out customers of `<schema>.waterfall_customer` (DM05) that match `<schema>.stg_mxsopt_wrk_v`, collects the banks of the original waterfall (`original_brk_cusip`) and of the destination product (`to_product_cusip`, via the 30 agile product numbers of `stg_product_info_rec_type4_v` / `cusip`), keeps the banks that only exist in the original (`EXCEPT`), maps them to `wpb_id` in `bcs.waterfall_program_bank` (DM04) and inserts `(wcust_id, wpb_id, opt_out_date)` where the pair is not yet in `<schema>.waterfall_customer_opt_out_bank` (`NOT EXISTS`). A post-load comparison report is written to the work directory. DRY RUN unless `--execute`.

Natural key: `(wcust_id, wpb_id)` (natural key of the script's `NOT EXISTS` check); it is the `update_key` of the header and the key promote needs on the output table.

## What was adapted (and nothing else)

| Topic | Change |
|---|---|
| Names | no test-copy suffix on any table name (`_backup` / `_bkp3` in the original defaults and fallbacks are gone); source and target are the same silver database |
| Connection | no hard-coded host / user / password / database: libpq environment (`PGHOST`, `PGPORT`, `PGUSER`, `PGPASSWORD`, `PGDATABASE`), the CLI overrides (`--host`, `--src-db`, `--tgt-db`, ...) stay |
| Runner | `SWEEP_MODEL` header (name, inputs, outputs, depends_on, delta_strategy, update_key, timeout), `--mode full|delta` (both idempotent), `SWEEP_MODEL_WORKDIR` for generated files (instead of `$VSAM_OUT`), last line `SWEEP_MODEL_RESULT {json}`, non-zero exit on error; still runs standalone: `python3 data_models/DM06_waterfall_customer_opt_out_bank.py --execute` |
| Audit columns | the `CREATED_BY` constant (`FE_MIGRATION_TEAM`) and every literal in createdby / createddate / modifiedby / modifieddate are gone. Each run first executes `ALTER TABLE ... ADD COLUMN IF NOT EXISTS` for the six canonical audit columns and creates the audit trigger, then: INSERT = createdby = modifiedby = `SESSION_USER`, createddate = modifieddate = one `now()`, createddate_m = `now()`, createdby_m = `'fe_migration'`; UPDATE = modifiedby = `SESSION_USER`, modifieddate = `now()` (docs/audit_columns.md) |
| Session | `sweep.loader = 'fe_migration'` is set for every psql session of the script (PGOPTIONS) |
| Own rows | the model's own rows are recognised by `createdby_m = 'fe_migration'`, so `--replace` deletes exactly those |
| Destructive flags | `--replace` (delete own rows) and `--truncate` stay (decision of the project owner: a model may delete, truncate or drop); the runner never passes them, they are by-hand options |

## Points to check on the real database

* `<schema>.waterfall_customer_opt_out_bank` is created by an FE file in bss01105 and bss01110; declare the unique `(wcust_id, wpb_id)`.
* A schema without any opted-out customer extracts 0 rows; when no schema extracts anything the script exits with an error (as in the original), so a chain run stops there: check `stg_mxsopt_wrk_v` first.
