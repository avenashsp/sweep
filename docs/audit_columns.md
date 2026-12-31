# The six canonical audit columns

Every table in every layer (bronze, silver, gold, diamond) carries the same six audit columns. They record **who** created and
changed a row, **when**, and - for rows the migration tools wrote - **which tool** wrote them. The single source of truth is the module
`engine/core/sweep_audit.py` (re-exported by `engine/core/sweep_common.py`); every generator, loader, promote, model and check reads the definitions from there.

| Column | Type | NULL? | Default |
|---|---|---|---|
| `createdby` | varchar(40) | NOT NULL | `SESSION_USER` |
| `createddate` | timestamp | NOT NULL | `now()` |
| `modifiedby` | varchar(40) | NULL allowed | `SESSION_USER` |
| `modifieddate` | timestamp | NULL allowed | `now()` |
| `createddate_m` | timestamp | NULL allowed | `now()` when `sweep.loader` is set, otherwise NULL |
| `createdby_m` | varchar(40) | NULL allowed | the value of `sweep.loader`, otherwise NULL |

## The rules

1. **`createdby` and `modifiedby` are always `SESSION_USER`** - never `CURRENT_USER`, never a literal.
2. **Only `createdby_m` may hold a literal**, and only one of two values:
   * `'dcc_migration'` - rows written by the Oracle / VSAM loaders and by promote of the oracle / vsam tracks;
   * `'fe_migration'` - rows written by the data models (DM01-DM11), FE-created data, promote of model outputs.
3. **`createdby` and `createddate` are `NOT NULL` in every table and always filled; the other four are nullable in every table** (8.67). It is the same rule in all layers, whatever the
   source says:
   * **No value in the source, or the source column is nullable** (Oracle, an FE file, a data model): `createdby` and `createddate` are `NOT NULL` all the same. An empty value becomes the
     database user of SWEEP and the time of the load. A row is never rejected because of them, neither by a load nor by promote. Only empty values are filled.
   * **`NOT NULL` on one of the other four is not taken over.** SWEEP takes it off when Oracle has it (Step 04), and after an FE file or a data model that sets it. Only a column of the
     **primary key** keeps it: PostgreSQL needs it.
   * **SWEEP fills all six in every row it loads.** `modifiedby` and `modifieddate` are empty only when somebody writes a row with the trigger switched off. A row inserted by a third party
     (an application, a DBA) has `createddate_m` and `createdby_m` NULL and `createdby` / `modifiedby` = that user.
   * **Tables that exist already:** `python3 sweep.py migrate --all-layers` brings them to the rule. It waits at most 3 seconds for a table that is in use, tries again, and names the tables
     that are still busy; the next `migrate` takes them. Tables from before 8.64 are not read. A table that was made with 8.64 - 8.66 is read once, and locked while PostgreSQL checks its rows.
4. On the **first insert** `createddate = modifieddate` (one `now()`).
5. An **update changes only `modifiedby` and `modifieddate`**. `createdby`, `createddate`, `createddate_m` and `createdby_m` of an existing row are
   never overwritten by a loader (the trigger keeps them; the loaders' `ON CONFLICT DO UPDATE` lists none of them and the `IS DISTINCT FROM`
   guard excludes all six). Exception: DM02 flips `createdby_m` of a bank it enriched from `dcc_migration` to `fe_migration`; `createddate_m` stays.
6. The VSAM datatype standard (the conversions of VSAM Step 07, the type decisions of Step 03 and the `type_overrides` sheet) **never touches the six audit column names**: they keep their
   canonical types.
7. A **source column that is named like one of the six** (an Oracle table with a `CREATEDBY` column) is kept as data but takes the standard type and
   default, and follows rule 3 for `NOT NULL`; NULLs in the file are filled with the defaults.
   Rules of the clash case (both tracks):
   * the table has ONE column with that name, with the canonical definition, and it carries the source data; a NULL gets the default
     (`createdby` / `modifiedby` = `SESSION_USER`, `createddate` / `modifieddate` = `now()`; when only `createddate` is in the file `modifieddate` follows it, so a first insert has them equal);
   * `createdby` / `modifiedby` longer than 40 characters: the **row is rejected** (`sweep_ctl.load_rejects`, reason `AUDIT_VALUE_TOO_LONG`, detail "createdby has 41 characters, the limit is 40 (never truncated)"), the rest of the file loads;
   * `createddate` / `modifieddate`: converted by PostgreSQL's timestamp parser, the same one every other date column uses (`2020-01-15 10:30:00`, `15-JAN-2021`, ...); a value that cannot be parsed is rejected (`BAD_VALUE`);
   * `createddate_m` / `createdby_m` in a source file: the values are **discarded** (one warning per table; only the code writes them);
   * on an existing row only `modifiedby` / `modifieddate` change; `created*` and the `_m` columns are never overwritten, and the six never count in the change guard;
   * **FE files and data models:** when a table ALREADY has one of the four names with a non-canonical definition, the audit post-step (silver only) **normalises** it: type to `varchar(40)` / `timestamp` (safe cast), `SET DEFAULT`, and NULLs filled with the default as long as the table has no audit trigger (once). A `createdby` / `modifiedby` value longer than 40 characters stops the step with an error naming table, column and number of rows (never truncated). An existing `_m` column only gets the canonical default; a different type is reported with a warning. Idempotent. Gold and diamond only get the same change through the usual promote / FE flow;
   * validators: a type / nullability difference on these six names is the informational status `AUDIT_NAME_CLASH` (counts as PASS, listed in the Oracle step 08 / VSAM step 08 / `layers reconcile` / schema comparison reports).
8. **Legacy variants** (`created_at`, `created_by`, `modified_date`, `updated_at`, ...) are never touched by any DDL code - no rename, relabel or drop.
   A model whose target carries them fills them with `CURRENT_TIMESTAMP` / `SESSION_USER`.
9. There is **no** command that adds the six columns to old tables: tables are created with them and the data is loaded into them.

## The trigger

`sweep_ctl.fn_audit_cols()` (created by migration 3 / `sweep_meta.sql`) is attached to every table as `trg_sweep_audit BEFORE INSERT OR UPDATE`:

* INSERT: `createdby` / `modifiedby` default to `SESSION_USER`, `createddate` to `now()`, `modifieddate` to `coalesce(NEW.modifieddate, NEW.createddate)`.
* UPDATE: `createdby` / `createddate` keep their old values; the two `_m` columns keep their old values unless the session is a loader / model session
  (`sweep.loader` set); `modifiedby := SESSION_USER`, `modifieddate := now()`.

The trigger is created idempotently on every table the code creates or alters: the Oracle step 04 / VSAM step 04 DDL, the post-step of `fe-ddl`
(after every FE file, on each table the file created or altered; the FE file itself stays untouched and FE runs in silver only) and the post-step of
the models runner (every output table and every table a model created or altered). Control tables of `sweep_ctl` / `sweep_delta` are excluded.

## The loader session setting `sweep.loader`

`createdby_m` / `createddate_m` get their values from the **session setting** `sweep.loader`:

* The loaders (Oracle Step 06, VSAM Step 07) run their psql sessions with `PGOPTIONS='-c sweep.loader=dcc_migration'` (also the fast-bulk `\copy`
  sessions, which rely on the column defaults). Promote sets `dcc_migration` for the oracle / vsam tracks and `fe_migration` for `model_output`.
* The models runner and a model run by hand (`init_session()` in `data_models/_dm_support.py`) use `fe_migration`.
* A plain session (no setting) leaves both `_m` columns NULL - that is how a third-party insert is told apart.
* Fast bulk **asserts** the setting before the `COPY` and fails loudly when it is missing (otherwise `createdby_m` would be NULL).

## Who sets what

| Writer | createdby / modifiedby | createddate / modifieddate | createddate_m | createdby_m |
|---|---|---|---|---|
| Oracle / VSAM loader (staged, explicit INSERT list) | `SESSION_USER` | one `now()` | `now()` | `'dcc_migration'` |
| Oracle fast bulk (defaults; only for files WITHOUT audit columns, the others are staged) | `SESSION_USER` | `now()` | `now()` | `'dcc_migration'` (from the session setting) |
| Loader UPDATE of an existing row | `modifiedby = SESSION_USER` | `modifieddate = now()` | unchanged | unchanged |
| Promote | copies the six as data (never writes a literal into the four mandatory ones) | | copied | copied (`dcc_migration` / `fe_migration` as loaded) |
| Data model INSERT | `SESSION_USER` | one `now()` | `now()` | `'fe_migration'` |
| Data model UPDATE | `modifiedby = SESSION_USER` | `modifieddate = now()` | unchanged | unchanged (DM02: `'fe_migration'`) |
| Third-party insert | the user | `now()` | NULL | NULL |

## Checks

`sweep.py layers check` has the check **audit columns** (WARN for every manifest table that lacks one of the six) and `validate` lists
`MISSING_AUDIT_COLUMN` rows in the schema comparison. Delta detection, the row fingerprints of `layers reconcile` and the models' self-compare
ignore the six columns (`sweep_delta.TOOL_AUDIT_COLS`), so a different `modifiedby` never counts as a data difference.

## FAQ

**Why is `createddate_m` filled by a CASE default instead of a plain `DEFAULT NULL`?** So that a fast-bulk `COPY` (which relies on defaults) gets `now()`
in a loader session and NULL for a third party, with one definition for both.

**Why do the loaders list the six columns explicitly?** The staged load / upsert and promote run with triggers off, so they set the values themselves.

**Can I see which rows were written by the tools?** `SELECT createdby_m, count(*) FROM <table> GROUP BY 1` - NULL = application rows.

**Why `SESSION_USER` and not `CURRENT_USER`?** `CURRENT_USER` changes inside `SECURITY DEFINER` functions; the audit must name the account that logged in.
