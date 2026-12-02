# Layer manifests

`layers/<layer>_tables.csv` lists the tables each layer (bronze, silver, gold_backup, gold) owns:
`track` (oracle | vsam | model_output), `schema`, `table`, `promote_mode` (upsert | replace | insert_only),
`conflict_policy` (source_wins | keep_target), `enabled`, and (since 7.0.0) `kind` and `parent`.

* `kind` = `table` (default; an old manifest without the column means table) | `partitioned` (a partitioned parent) | `partition` (a child).
  `parent` = `schema.table` of the direct parent, only for `kind=partition` (a multi-level partition points at its direct parent).
  Every child has its own row with the same track as its parent and promote_mode / conflict_policy copied from it. Example rows:
  `oracle,bss01001,events,upsert,source_wins,true,partitioned,` and `oracle,bss01001,events_p2024,upsert,source_wins,true,partition,bss01001.events`.
  Data moves once, through the parent: promote never copies a `partition` row by itself and refuses to start a partitioned parent whose manifest
  children are missing in the target database. Every other consumer sees tables and partitioned parents only (`manifest_rows(layer, kinds=...)` in `engine/pipeline/sweep_layers.py`).

`layers/<layer>_objects.csv` (7.0.0) lists the schema-level objects of a layer - **views are never promoted, they are created per layer by
`python3 sweep.py layers apply-objects --layer X`** when every table / view they read is in that layer's manifest and exists in its database:
`object_type` (view | materialized_view | sequence | function | procedure | trigger | type), `schema`, `name`, `reads` (semicolon separated
`schema.name` the object depends on; for a trigger its table), `source` (oracle_dump | fe | model | manual), `enabled`, `note`.
Example: `view,bss01001,v_active,bss01001.customer;bss01001.v_base,oracle_dump,true,`. The translated DDL of an object lives in
`track outputs/objects/<schema>/<name>.<type>.sql`. Objects that cannot be translated (Oracle PL/SQL) are drafted with `enabled=false` and a note;
packages and synonyms are listed in `layers/objects_untranslated.draft.csv`. The optional key `"objects": "apply" | "report"` of a layer in
`sweep_layers.json` decides whether `apply-objects` creates (default) or only reports (default of the LAST layer, gold).

The bronze manifest lists every VSAM **(active schema x table) pair** (all tables of the load matrix in every active schema + `bcs`), because Step 06 routes rows by `korg` to any active schema and Step 05 only provisions what the manifest lists.

`python3 sweep.py layers accept-drafts [--layers ...] [--dry-run]` accepts the drafts of `scan-models` (a `.bak` is kept; a model output that is also an Oracle row of silver turns that row into `model_output`). Gold only reports missing source views (`objects: report`): the Database team owns gold.

A layer only ever touches the tables of its own manifest. Create drafts with `python3 sweep.py layers init-manifests`
(tables, partition children and objects) and `python3 sweep.py layers scan-models` (reads the `data_models/` headers), **review them**, and commit the
reviewed manifests here (they contain no secrets). `python3 sweep.py layers sync-manifests --layer X` reads the layer's database and writes what exists
there but is missing from the manifests to `layers/<layer>_tables.additions.csv` / `layers/<layer>_objects.additions.csv` for review (it never edits a
manifest). See [docs/layers_and_promote.md](../docs/layers_and_promote.md).
