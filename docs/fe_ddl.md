# FE SQL files - `sweep.py fe-ddl`

Forward engineering (FE) asks for tables to be created and Oracle / VSAM tables to be changed: add, drop or rename columns, retype, new constraints, indexes, views, triggers. Those
changes are **SQL files in `fe_ddl/`** that the Database team applies in **silver** and then moves on to **gold** and **diamond** (`silver -> gold -> diamond`), schema first, then data. **They never run in bronze:** bronze is the raw mirror of the source (the S3 files are loaded into it as they are); `promote` bridges the difference between the raw bronze tables and the FE-changed silver tables (section 2).

## 1. The files

```
fe_ddl/FE1_add_customer_segment.sql
fe_ddl/FE2_drop_legacy_column.sql
```

* Name: `FE<number>_<description>.sql` - capital `FE`, the number, **one** underscore, the description (e.g. `FE1_drop_legacy_column.sql`). Files are applied **in numeric order** (`FE10` after `FE2`); two files with the same number run in the order of their names (a warning names them), `FE1_x.sql` and `FE0001_y.sql` are different numbers and do not clash (they sort side by side). A `.sql` file in the folder that does not match the pattern (an old `V1__x.sql`, a lower-case `fe1_x.sql`, `FE_x.sql` without a number) is **ignored with a warning** that names it - rename it to the new pattern.
* **Every statement runs on its own (8.53).** Each statement is a transaction of its own, so `CREATE INDEX CONCURRENTLY` works without anything special. An error does not stop the file or the run: SWEEP goes on and lists the failed statements at the end. See section 3.
* **SWEEP remembers every statement**, by its text and not by its place in the file. A statement that passed never runs again. Correct a file by editing it: only its new, changed and failed statements run. Comments, blank lines and the order of the statements do not matter.
* `SET ...` (for example `SET search_path TO bcs;`) counts for its own file only and runs again whenever statements of the file run. `BEGIN` / `COMMIT` and psql commands (`\set`, `\c`) are left out with a warning. `COPY ... FROM stdin` with its rows works.
* **A file may change rows** (`INSERT`, `UPDATE`, `DELETE`, `COPY`, `TRUNCATE`, `MERGE`, `CREATE TABLE AS` with data). It changes them in every layer it runs in. In the web UI such files have the tag *data*, and applying one in diamond asks for the typed confirmation.
* Every file records what it really changed: the structure of the database is compared before and after the file and the difference (tables, columns, constraints, indexes, views, triggers, sequences) is stored in `sweep_ctl.fe_ddl_changes`. `promote`, Steps 05 and 07, the validation steps and `models run` read it. A run that was killed is completed by the next one.
* The control tables `fe_ddl_log` (files), `fe_ddl_statements` (statements), `fe_ddl_changes` and `fe_ddl_rules` are created by `python3 sweep.py migrate --all-layers` (and by `sweep_meta.sql` in a new database); `apply` and `promote` also create what is missing. The old command name `fwd-ddl` still works.
* **Audit post-step.** After every FE file every table the file **created or altered** gets the six canonical audit columns (`ADD COLUMN IF NOT EXISTS`; an existing column is skipped, not redefined) and the `trg_sweep_audit` trigger. The FE file itself stays untouched, the post-step is idempotent, and the added audit columns are not listed in `fe_ddl_changes`. FE files run in silver only; gold and diamond get the same tables through promote (and, for model tables, the DDL replay). See [audit_columns.md](audit_columns.md).
* **Scheduled runs apply only released files (8.71).** At night nobody looks at the result. Release a file on the page FE Files (silver) or with `python3 sweep.py fe-ddl release --file FE1_x.sql`; the
  release belongs to the content, so a changed file must be released again. A schedule leaves the others out and says so. Applying by hand, and a chain you start yourself, are as before. Gold and diamond need no
  release: they take what silver has done.

## 2. Pragmas

Comments of the form `-- sweep:<pragma> <arguments>` at the top level of a file:

| Pragma | Meaning |
|---|---|
| `-- sweep:layers silver,gold,diamond` | Run this file only in these layers |
| `-- sweep:ignore-column schema.table.column` | `promote` **ignores** this column of the bronze table (the silver table no longer has it). `*` as the schema matches every schema |
| `-- sweep:rename-column schema.table.old -> new` | The source column `old` is copied into the table column `new` |
| `-- sweep:default-column schema.table.column = <expression>` | A column the source does not have gets this value on **insert**; an existing row keeps its value |
| `-- sweep:skip-table schema.table` | The table was dropped: `promote` skips it (reported `SKIPPED`) and Step 05 does **not** recreate it |
| `-- sweep:no-transaction` | No longer needed (8.53), still accepted |

**Most files need no pragma (8.52).** SWEEP sees what a file did: a column or table that an FE file **dropped** is ignored or skipped by `promote`, and `ALTER TABLE schema.table RENAME [COLUMN] a TO b` is followed, also over several files (a -> b -> c). Pragmas are for special cases, above all `default-column`.

The rules are stored in `sweep_ctl.fe_ddl_rules` of **each layer's database**. **`promote` reads the rules of the TARGET layer** and applies them while it stages a delta: an ignored column is not copied into the table, a renamed column loads into its new name, a default column gets its expression on insert (existing rows keep their value), a skip-table table is reported `SKIPPED`. A source column that is not in the table, was not dropped by an FE file and has no rule is still **schema drift** and fails that table - an unexpected change is never hidden - and the message names these pragmas. The loaders (Oracle Step 06, VSAM Step 07) fill bronze and have **no** rules; an unknown column in an S3 file fails the file.

## 3. Commands

```
python3 sweep.py fe-ddl status  [--layer L]
python3 sweep.py fe-ddl check   [--layer L]                                  # try everything that waits, change nothing
python3 sweep.py fe-ddl apply   [--layer silver] [--file F] [--again] [--dry-run]
python3 sweep.py fe-ddl apply   --layer gold                                 # what silver has done; then --layer diamond
python3 sweep.py fe-ddl report  [--layer L]                                  # Excel report
```

* **bronze is refused:** `apply --layer bronze` and `check --layer bronze` end with exit code 2 and the message `FE files are never applied in bronze`.
* **apply** runs what is due in one layer (default silver): new, changed and failed statements, file by file in numeric order. `--file` limits it to these files (comma-separated).
* **apply in gold, diamond and extra layers** takes only what the layer before has done. A statement that failed there is left out and is applied by itself once it is corrected. Files that the layer before has not applied yet are named and wait.
* `fe-ddl promote --from silver --to gold` is the name before 8.56 of `apply --layer gold`. It still works. In SWEEP *promote* now means only: move rows to the next layer.
* **`--again`** (with `--file`) runs every statement of a file again. What exists already is skipped. Useful for a file that changes rows when its table received its first rows later.
* **check** and `--dry-run` rehearse the statements in **one transaction that is rolled back** and print what they would change. Statements that cannot run in a transaction (`CREATE INDEX CONCURRENTLY`) are listed as *not tried*.
* **status** shows for each layer the files that are not completely applied. `status` and `check` read every layer without `--layer`.
* The exit code is 1 when a statement failed.

### What happens to a statement

| Result | When | Then |
|---|---|---|
| PASSED | it worked | it never runs again (only with `--again`) |
| SKIPPED | what it creates exists already (table, column, index, constraint, schema, function ...) | nothing to do |
| tried again | something it needs does not exist yet (table, column, schema, type, function, unique key) | after the last file, as long as a round solves at least one statement; so the order of the files matters less |
| FAILED | any other error, or still missing after the last round | it stays in the list; the next run tries it again, everything else moves on |

A statement that waits longer than `lock_timeout` for a lock is tried up to 5 times.

> **Note:** because a file goes on after an error, a later statement can run although an earlier one failed, for example `DROP COLUMN old` after an `UPDATE` that should have saved its values. Try a file with `check` first when it drops something.

### States of a file

| State | Meaning |
|---|---|
| PENDING | nothing of it ran in this layer yet |
| APPLIED | every statement passed or was skipped |
| PARTLY | some statements failed |
| FAILED | all statements failed |
| CHANGED | the file has new statements since the last run |

### The Excel report

`apply` and `promote` write `<database>_fe_ddl_<time>.xlsx` to the reports folder; `fe-ddl report` and the button *Excel report* in the web UI make one for all layers. Sheets: **Summary**, **Files**, **Failed** (lines, error and *what to do*, for example the `UPDATE` that fills empty values, or the line with the missing quote), **Skipped**, **Statements** and **Changes**.

## 4. Compatibility check

For every table a file touches, the **source columns** (Oracle: the Step 01 metadata; VSAM: the Step 02 column map) are compared with the table after the file. The file is applied in any case; the output has a **WARNING** line when the next promote of the table would fail:

| Case | Reason |
|---|---|
| (a) | a source column is not in the table, no FE file dropped or renamed it, and no `ignore-column` / `rename-column` rule covers it |
| (b) | a `NOT NULL` column without default is absent from the source and has no `default-column` rule |

Add the missing pragma or a default before the next load.

### Keys before FE files

Before it applies a pending file, `fe-ddl apply` checks that every table a FOREIGN KEY of the file REFERENCES has a primary / unique key in that layer. If not, a warning names the file, the table and the command: `python3 sweep.py oracle load-obj --layer <L> --stage pk`. In a layer that was copied the keys are there; in a layer you build by hand they are created by the key stage after the DDL. A parent table that does not exist yet (an earlier file creates it) is not checked. `chain` runs the key stage automatically for a layer before it applies that layer's FE files. Order for gold and diamond: DDL, source views, keys (`--stage pk`), FE files, data, remaining objects (indexes, foreign keys), validate.

## 5. Order of a Day-2 run

```
load bronze from S3                         (raw, no FE files)
  -> silver: data promote                   (the FE rules of silver are applied here)
             FE files                       (all of them, AFTER the raw data arrived)
             the data models                (python3 sweep.py models run)
  -> gold:   FE files that change only the structure
             data promote                   (deltas and model outputs together)
             from the first file that changes rows on: the other FE files
  -> diamond: the same as gold
```

**You do not have to separate structure files and data files.** SWEEP reads every statement: `INSERT`, `UPDATE`, `DELETE`, `MERGE` and `COPY` change rows, the others the structure. In gold and diamond a new column must exist before the delta that fills it, but an `UPDATE` must run after the delta, so that it sees the new rows. The order of the files is never changed. On Day 1 a layer is copied and has the result of all files already; only the ones that are still open run.

`python3 sweep.py chain --until gold` does all of this up to gold; stop earlier with `--until silver` or `--until models`.

* **Data `promote`** (silver -> gold, gold -> diamond) names FE files with statements that never ran in the target layer and goes on: a table that needs them fails until they are applied, the others move on.
* **`chain`** follows exactly this order. Failed statements are a warning of the chain: they are listed at the end and do not stop the rest of the run.
* **Oracle Steps 05 and 07 and VSAM Steps 05 and 06** do not recreate or fail on objects an FE file dropped or changed: they report `FE_CHANGED`. Step 04 only writes DDL files.
* **Validation:** differences that an applied FE file explains are `FE_ADDED` / `FE_CHANGED` / `FE_DROPPED`, count as PASS and are listed in the `FE_Changes` sheet of the Oracle Step 08, VSAM Step 08, `layers reconcile`, `layers check` and `validate` reports.
* `python3 sweep.py monitor --layer L` shows the pending FE files of a layer.
