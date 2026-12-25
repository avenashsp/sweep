# FE SQL files

Put the forward-engineering (FE) SQL files here: changes of the table structure that the source systems do not have.

* **Name:** `FE<number>_<description>.sql`, with capital `FE`, for example `FE18_add_customer_segment.sql`. Files run in the order of the number. Other `.sql` names are ignored with a warning.
* **Content:** structure only. Statements that change data are refused (unless `--allow-data` is given).
* **Never edit a file that was applied.** Its checksum is stored and a changed file is refused. Write a new file instead.
* **Where they run:** first in silver, then in gold and diamond. Never in bronze, which stays a copy of the source.

```bash
python3 sweep.py fe-ddl status                                             # applied / pending per layer
python3 sweep.py fe-ddl check --layer silver                               # try the pending files, change nothing
python3 sweep.py fe-ddl apply --layer silver
python3 sweep.py fe-ddl promote --from silver --to gold --allow-ddl        # then --from gold --to diamond
```

A file that drops or renames a source column needs a comment that tells `promote` about it, for example `-- sweep:ignore-column schema.table.column`.
All rules: [docs/fe_ddl.md](../docs/fe_ddl.md).
