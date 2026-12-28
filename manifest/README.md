# Layer manifests

The lists in this folder say which tables and objects each layer owns. A layer only ever touches the tables of its own list. The lists contain no secrets; review and
commit them. Extra layers have no lists of their own: they use those of diamond.

| File | What it is |
|---|---|
| `<layer>_tables.csv` | tables of the layer (bronze, silver, gold, diamond) |
| `<layer>_objects.csv` | views, sequences, functions and other schema-level objects of the layer |
| `*.draft.csv`, `models_scan.json` | drafts of `layers scan-models`, for review |
| `*.additions.csv` | what `layers sync-manifests` found in the database but not in the lists, for review |

```bash
python3 sweep.py layers init-manifests            # drafts the lists (tables, partitions, objects) from the inventory; existing lists are kept
python3 sweep.py layers scan-models               # reads the headers in data_models/ and writes drafts
python3 sweep.py layers accept-drafts --dry-run   # shows what would be added; without --dry-run it is added (a .bak is kept)
python3 sweep.py layers sync-manifests --layer X  # writes *.additions.csv; never edits a list
python3 sweep.py layers check                     # checks the lists against the databases
```

You can also edit the lists as a table in the web UI: **File Explorer > manifest**. A list with a mistake is not saved; the message names the row. To leave a table out, set
`enabled` to `false`; do not delete the row.

**You do not have to create the lists:** when they are missing, the first `chain` drafts them and accepts the drafts. Create them yourself when you want to leave tables out before the first copy.

The first `chain` copies a whole layer into the next empty one and leaves out what the list of that layer does not have. Later it adds **new tables** (from a new DDL dump or copybook)
to the lists by itself and creates them in every layer; a row with `enabled=false` stays as it is.

## Tables

| Column | Values |
|---|---|
| `track` | `oracle`, `vsam` or `model_output` |
| `schema`, `table` | the table |
| `promote_mode` | `upsert`, `replace` or `insert_only` |
| `conflict_policy` | `source_wins` or `keep_target` |
| `enabled` | `true` or `false` |
| `kind` | `table` (default), `partitioned` (a partitioned parent) or `partition` (a child) |
| `parent` | only for `partition`: `schema.table` of the direct parent |

* Every partition has its own row, with the track, `promote_mode` and `conflict_policy` of its parent:
  `oracle,bss01001,events,upsert,source_wins,true,partitioned,` and `oracle,bss01001,events_p2024,upsert,source_wins,true,partition,bss01001.events`.
* Data moves once, through the parent. Promote refuses to start a partitioned table when one of its listed partitions is missing in the target database.
* The bronze list has every VSAM table in **every active schema and `bcs`**, because Step 07 sends each row to a schema by its `korg` value, and Step 05 only creates what is listed.
* A model output that is also an Oracle table (for example `bcs.bank`) has `track` = `model_output` in silver; `accept-drafts` changes that row.

## Objects

Columns: `object_type` (view, materialized_view, sequence, function, procedure, trigger, type), `schema`, `name`, `reads`, `source` (oracle_dump, fe, model, manual), `enabled`, `note`.
Example: `view,bss01001,v_active,bss01001.customer;bss01001.v_base,oracle_dump,true,`

* **Views are never promoted.** Oracle Step 07 creates them in bronze, `chain` in every other layer (`python3 sweep.py layers schema-obj --layer X` does it for one layer), when everything in `reads` (separated by `;`) is in the lists of that
  layer and exists in its database.
* The translated SQL of an object is in `track_oracle/outputs/objects/<schema>/<name>.<type>.sql`.
* Objects that cannot be translated (Oracle PL/SQL) are drafted with `enabled=false` and a note. Packages and synonyms are listed in `objects_untranslated.draft.csv`.
* `"objects": "apply"` or `"report"` of a layer in `settings/sweep_layers.json` decides whether `schema-obj` creates the objects or only reports missing ones. Default: `apply`.

More: [docs/layers_and_promote.md](../docs/layers_and_promote.md).
