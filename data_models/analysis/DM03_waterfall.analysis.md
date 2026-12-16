# DM03_waterfall.py - analysis note

Real data model: Waterfall, 7 schemas into bcs.waterfall. The project owner's standalone script (`03_waterfall.py`, 11-model set) is the reference: the core model logic is unchanged, only the points below were adapted.

## What the script does

For the seven schemas bss01104, bss01105, bss01108, bss01110, bss01112, bss01115, bss01116 reads `<schema>.stg_product_info_rec_type4_v` for the seven fixed CUSIPs (SF8888629, SF0000111, FT8888629, FT8888108, FT8888110, FT8888115, FT8888116), maps `broker_id` from `bcs.broker` by broker name, derives `static_waterfall` from `prdct_overall_priority_ind`, and inserts the `(waterfall_code, broker_id)` pairs that are not in `bcs.waterfall` yet (`WHERE NOT EXISTS`). After the inserts `secondary_broker_id = 111` is set for SF0000111 and SF8888629 (only rows where it differs). A post-load comparison report (`comparereport_waterfall_*.csv`) is written to the work directory.

Target: `bcs.waterfall`, created by an FE file. DRY RUN unless `--execute`.

Natural key: `(waterfall_code, broker_id)` (natural key of the script's `NOT EXISTS` check); it is the `update_key` of the header and the key promote needs on the output table.

## What was adapted (and nothing else)

| Topic | Change |
|---|---|
| Names | no test-copy suffix on any table name (`_backup` / `_bkp3` in the original defaults and fallbacks are gone); source and target are the same silver database |
| Connection | no hard-coded host / user / password / database: libpq environment (`PGHOST`, `PGPORT`, `PGUSER`, `PGPASSWORD`, `PGDATABASE`), the CLI overrides (`--host`, `--src-db`, `--tgt-db`, ...) stay |
| Runner | `SWEEP_MODEL` header (name, inputs, outputs, depends_on, delta_strategy, update_key, timeout), `--mode full|delta` (both idempotent), `SWEEP_MODEL_WORKDIR` for generated files (instead of `$VSAM_OUT`), last line `SWEEP_MODEL_RESULT {json}`, non-zero exit on error; still runs standalone: `python3 data_models/DM03_waterfall.py --execute` |
| Audit columns | the `CREATED_BY` constant (`FE_MIGRATION_TEAM`) and every literal in createdby / createddate / modifiedby / modifieddate are gone. Each run first executes `ALTER TABLE ... ADD COLUMN IF NOT EXISTS` for the six canonical audit columns and creates the audit trigger, then: INSERT = createdby = modifiedby = `SESSION_USER`, createddate = modifieddate = one `now()`, createddate_m = `now()`, createdby_m = `'fe_migration'`; UPDATE = modifiedby = `SESSION_USER`, modifieddate = `now()` (docs/audit_columns.md) |
| Session | `sweep.loader = 'fe_migration'` is set for every psql session of the script (PGOPTIONS) |
| Own rows | the model's own rows are recognised by `createdby_m = 'fe_migration'`, so `--replace` deletes exactly those |
| Destructive flags | `--replace` (delete own rows) and `--truncate` stay (decision of the project owner: a model may delete, truncate or drop); the runner never passes them, they are by-hand options |

## Points to check on the real database

* `bcs.waterfall` has to exist (FE file) with the business columns `waterfall_code`, `broker_id`, `product_id`, `description`, `static_waterfall`, `withdrawal_logic`, `is_active`, `secondary_broker_id`; declare `PRIMARY KEY (waterfall_id)` plus a unique constraint on `(waterfall_code, broker_id)`.
* The post-insert UPDATE also sets `modifiedby` / `modifieddate` (audit rule for UPDATE).
