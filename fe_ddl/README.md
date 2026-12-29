# FE SQL files

Put the forward-engineering (FE) SQL files here: changes of the table structure that the source systems do not have.

* **Name:** `FE<number>_<description>.sql`, with capital `FE`, for example `FE18_add_customer_segment.sql`. Files run in the order of the number. Other `.sql` names are ignored with a warning.
* **Content:** changes of the structure, and of rows where that is needed. A file that changes rows changes them in every layer it runs in.
* **Statements:** each runs on its own and is remembered. After an error SWEEP goes on with the next one; what exists already is skipped.
* **Corrections:** edit the file. Only its new, changed and failed statements run.
* **Where they run:** first in silver, then in gold and diamond. Never in bronze, which stays a copy of the source.

```bash
python3 sweep.py fe-ddl status                                             # applied / pending per layer
python3 sweep.py fe-ddl check --layer silver                               # try the pending files, change nothing
python3 sweep.py fe-ddl apply --layer silver
python3 sweep.py fe-ddl apply --layer gold                                 # what silver has done; then --layer diamond
python3 sweep.py fe-ddl report                                             # Excel: failed statements and what to do
```

`promote` learns from the files themselves which source columns and tables were dropped or renamed. A comment is only needed in special cases, for example
`-- sweep:default-column schema.table.column = 'x'` for a `NOT NULL` column that the source does not have.
All rules: [docs/fe_ddl.md](../docs/fe_ddl.md).
