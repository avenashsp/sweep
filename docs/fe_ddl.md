# FE SQL files - `sweep.py fe-ddl`

Forward engineering (FE) asks for tables to be created and Oracle / VSAM tables to be changed: add, drop or rename columns, retype, new constraints, indexes, views, triggers. Those
changes are **SQL files in `fe_ddl/`** that the Database team applies in **silver** and then moves on to **gold** and **diamond** (`silver -> gold -> diamond`), schema first, then data. **They never run in bronze:** bronze is the raw mirror of the source (the S3 files are loaded into it as they are); `promote` bridges the difference between the raw bronze tables and the FE-changed silver tables (section 2).

## 1. The files

```
fe_ddl/FE1_add_customer_segment.sql
fe_ddl/FE2_drop_legacy_column.sql
```

* Name: `FE<number>_<description>.sql` - capital `FE`, the number, **one** underscore, the description (e.g. `FE1_drop_legacy_column.sql`). Files are applied **in numeric order** (`FE10` after `FE2`); two files with the same number as written are an error, `FE1_x.sql` and `FE0001_y.sql` are different numbers and do not clash (they sort side by side). A `.sql` file in the folder that does not match the pattern (an old `V1__x.sql`, a lower-case `fe1_x.sql`, `FE_x.sql` without a number) is **ignored with a warning** that names it - rename it to the new pattern.
* **An applied file is immutable.** Its SHA-256 is stored in `sweep_ctl.fe_ddl_log`; a file that changed after it was applied is refused (`CHANGED`). A correction is a **new file**, never an edit.
* **One transaction per file.** Any error rolls the whole file back and the file stays pending (`FAILED`). `-- sweep:no-transaction` runs a file statement by statement (for `CREATE INDEX CONCURRENTLY` and similar).
* **A file may change rows** (`INSERT`, `UPDATE`, `DELETE`, `COPY`, `TRUNCATE`, `MERGE`, `CREATE TABLE AS` with data). It changes them in every layer it runs in. In the web UI such files have the tag *data*, and applying one in diamond asks for the typed confirmation.
* Every applied file records what it really changed: the catalog is snapshotted before and after inside the same transaction and the difference (tables, columns, constraints, indexes, views, triggers, sequences) is stored in `sweep_ctl.fe_ddl_changes`. `promote`, Steps 05 and 07, the validation steps and `models run` read it.
* The control tables `fe_ddl_log`, `fe_ddl_changes` and `fe_ddl_rules` are created by `python3 sweep.py migrate --all-layers` (and by `sweep_meta.sql` in a new database). The old command name `fwd-ddl` still works.
* **Audit post-step.** After every applied FE file, still inside the same transaction, every table the file **created or altered** gets the six canonical audit columns (`ADD COLUMN IF NOT EXISTS`; an existing column is skipped, not redefined) and the `trg_sweep_audit` trigger. The FE file itself stays untouched and immutable, the post-step is idempotent, and the added audit columns are not listed in `fe_ddl_changes`. FE files run in silver only; gold and diamond get the same tables through promote (and, for model tables, the DDL replay). See [audit_columns.md](audit_columns.md).

## 2. Pragmas

Comments of the form `-- sweep:<pragma> <arguments>` at the top level of a file:

| Pragma | Meaning |
|---|---|
| `-- sweep:layers silver,gold,diamond` | Apply this file only in these layers (others report `NOT_APPLICABLE`) |
| `-- sweep:ignore-column schema.table.column` | `promote` **ignores** this column of the bronze table (the silver table no longer has it). `*` as the schema matches every schema |
| `-- sweep:rename-column schema.table.old -> new` | The source column `old` is copied into the table column `new` |
| `-- sweep:default-column schema.table.column = <expression>` | A column the source does not have gets this value on **insert**; an existing row keeps its value |
| `-- sweep:skip-table schema.table` | The table was dropped: `promote` skips it (reported `SKIPPED`) and Step 05 does **not** recreate it |
| `-- sweep:no-transaction` | Run the file without a surrounding transaction |

**Most files need no pragma (8.52).** SWEEP sees what a file did: a column or table that an FE file **dropped** is ignored or skipped by `promote`, and `ALTER TABLE schema.table RENAME [COLUMN] a TO b` is followed, also over several files (a -> b -> c). Pragmas are for special cases, above all `default-column`.

The rules are stored in `sweep_ctl.fe_ddl_rules` of **each layer's database**. **`promote` reads the rules of the TARGET layer** and applies them while it stages a delta: an ignored column is not copied into the table, a renamed column loads into its new name, a default column gets its expression on insert (existing rows keep their value), a skip-table table is reported `SKIPPED`. A source column that is not in the table, was not dropped by an FE file and has no rule is still **schema drift** and fails that table - an unexpected change is never hidden - and the message names these pragmas. The loaders (Oracle Step 06, VSAM Step 07) fill bronze and have **no** rules; an unknown column in an S3 file fails the file.

## 3. Commands

```
python3 sweep.py fe-ddl status [--layer L]
python3 sweep.py fe-ddl apply  --layer silver [--file F] [--dry-run]
python3 sweep.py fe-ddl promote --from silver --to gold [--dry-run]     # then --from gold --to diamond
python3 sweep.py fe-ddl check  [--layer L]
```

* **bronze is refused:** `apply --layer bronze`, `promote --from bronze ...` and `check --layer bronze` end with exit code 2 and the message `FE files are never applied in bronze`; `status` says so for bronze and, without `--layer`, lists only silver, gold and diamond.
* **status** (read-only; silver, gold and diamond without `--layer`): per file APPLIED / PENDING / FAILED / CHANGED in each layer, and which layers are behind.
* **apply** applies the pending files of one layer in order. `--dry-run` rehearses all pending files in **one transaction that is rolled back** and prints the catalog difference of each file.
* **promote** applies to the next layer the files the previous layer applied successfully, in the same order (the layers are separate databases, so each one needs the files).
* **check** dry-runs every pending file with the compatibility check; nothing is written (read-only).
* `status` and `check` are read-only and work without `--layer` (every layer is read). `apply` without `--layer` works on silver.

## 4. Compatibility check (before a file is applied)

For every table a file touches, the **source columns** (Oracle: the Step 01 metadata; VSAM: the Step 02 column map) are compared with the table **as it would be after the file**, inside the same transaction. The file is applied in any case; the output has a **WARN** line when the next promote of the table would fail:

| Case | Reason |
|---|---|
| (a) | a source column is not in the table, no FE file dropped or renamed it, and no `ignore-column` / `rename-column` rule covers it |
| (b) | a `NOT NULL` column without default is absent from the source and has no `default-column` rule |

Add the missing pragma or a default in a new file before the next load.

### Keys before FE files

Before it applies a pending file, `fe-ddl apply` and `fe-ddl promote` check that every table a FOREIGN KEY of the file REFERENCES has a primary / unique key in that layer. If not, a warning names the file, the table and the command: `python3 sweep.py oracle load-obj --layer <L> --stage pk`. In silver the keys exist when the FE files run; in gold and diamond they are created by the key stage after the DDL. A parent table that does not exist yet (an earlier file creates it) is not checked. `chain` runs the key stage automatically for a layer before it applies that layer's FE files. Order for gold and diamond: DDL, source views, keys (`--stage pk`), FE files, data, remaining objects (indexes, foreign keys), validate.

## 5. Order of a Day-2 run

```
load bronze from S3                    (raw, no FE files)
  -> data promote bronze -> silver      (the FE rules of silver are applied here)
  -> fe-ddl apply (silver)             (schema AFTER the raw data arrived)
  -> the data models run in silver     (python3 sweep.py models run)
  -> fe-ddl promote + data promote (gold, deltas and model outputs together)
  -> fe-ddl promote + data promote (diamond)
```

`python3 sweep.py chain --until gold` does all of this up to gold; stop earlier with `--until silver` or `--until models`.

* **Data `promote`** (silver -> gold, gold -> diamond) names FE files that the target layer lacks and goes on: a table that needs them fails until they are applied, the others move on.
* **`chain`** follows exactly this order. A file that fails is listed at the end; it does not stop the rest of the run.
* **Oracle Steps 05 and 07 and VSAM Steps 05 and 06** do not recreate or fail on objects an FE file dropped or changed: they report `FE_CHANGED`. Step 04 only writes DDL files.
* **Validation:** differences that an applied FE file explains are `FE_ADDED` / `FE_CHANGED` / `FE_DROPPED`, count as PASS and are listed in the `FE_Changes` sheet of the Oracle Step 08, VSAM Step 08, `layers reconcile`, `layers check` and `validate` reports.
* `python3 sweep.py monitor --layer L` shows the pending FE files of a layer.
