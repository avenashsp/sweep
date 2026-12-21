# FE SQL files

Put the forward-engineering SQL here as `FE<number>_<description>.sql` (capital `FE`, e.g. `FE1_drop_legacy_column.sql`) (structure only). They are applied in numeric order, once per layer database,
by `python3 sweep.py fe-ddl apply --layer <layer>` and `fe-ddl promote --from <layer> --to <layer>`. **An applied file is never edited** (its SHA-256 is
recorded): a correction is a new file. See [docs/fe_ddl.md](../docs/fe_ddl.md).
