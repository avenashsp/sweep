# Web UI (`sweep_ui.py`)

One file, Python 3.9+ standard library only (nothing to install). HTML, CSS and JS are inside it. Run it from the repository root:

```bash
python3 sweep_ui.py --add-admin NAME # first time: create an admin (asks for a password)
python3 sweep_ui.py                  # https://<this-host-ip>:8000  (listens on 0.0.0.0; needs the certificate, see "https" below)
python3 sweep_ui.py --http           # without https: passwords are not encrypted on the network
python3 sweep_ui.py --port 9090      # another port
python3 sweep_ui.py --host 127.0.0.1 # this host only (then use an SSM / SSH tunnel)
python3 sweep_ui.py --demo           # sample data, no database, no login, no https, nothing is run
```

Open `https://<ec2-private-ip>:8000` from a machine that can reach the host (`127.0.0.1` in your browser means *your* machine, not the EC2).

Screens: Dashboard, Pipelines (Oracle / VSAM steps and a LAYERS tab: the command at the top, text boxes left, switches right, important options first, then the rest alphabetically; jobs and live logs underneath), Live Monitor, Promote & Purge (delta x layer matrix, purge of stored deltas), Objects Explorer, Table Explorer, FE Files,
Data Models (dependency graph), Validate & Reconcile, File Explorer, Settings. The user menu at the top right holds the role, dark mode (remembered), change password and log out.

* **Reads:** the `sweep_ctl` tables of each layer database (read-only, connection from `settings/sweep_settings.env` like the CLI) and the job registry.
  A layer that cannot be read shows its error on the page; the rest keeps working.
  The queries of a page run at the same time, at most 8 for the whole UI.
* **Files** are shown by name; click one to see and copy the full S3 path. Search, the File filter and CSV use the full path.
* **Actions:** each button builds a whitelisted `python3 sweep.py ...` command and starts it as a background job, so `sweep.py status` / `monitor` see it.
  Dry run is on by default in the forms.
* **Login** with two roles, see *Login: Admin and Viewer* below. Keep the port restricted in the security group as well.
  Also: the typed confirmation `CONFIRM PROMOTE` (enforced by the server, HTTP 412 otherwise), asked only when promoting data into diamond (Promote `gold -> diamond`, Chain `--until diamond`; never for a dry run); validated arguments (no shell,
  no free text); a CSRF header; log / report paths confined to the logs / reports folders; an audit log of every action with the user and client IP in
  `settings/logs/ui_audit.jsonl`. Secrets are never returned (Settings masks PASSWORD / SECRET / TOKEN / KEY variables).

The flags per step live in `FLAG_SPEC` inside `sweep_ui.py`; `tests/test_ui.py` checks every flag (and choice list) against the real `sweep.py` parsers, so a renamed flag fails the test.

Tests: `python3 -m pytest tests/test_ui.py`.

## Login: Admin and Viewer

**First admin.** `python3 sweep_ui.py --add-admin NAME` asks for a password; there is no default password. The same command is the way back in when an admin password is lost, also while the UI runs. All other users are managed on the **Users** page (Admins): add, change role, reset password, disable, enable, delete. A new user gets a temporary password and has to choose a new one at the first login. The last active admin cannot be removed.

| Page | Viewer | Admin |
|---|---|---|
| Dashboard | numbers, progress, object counts, job names and status | everything |
| Live Monitor | progress, speed, time left, completed tables | also workers, daemon, PID |
| Data Overview | estimated rows and size per table and layer | also columns, exact counts, control tables |
| Objects Explorer | lists and counts, without check conditions, index and type definitions | also the SQL and CSV |
| Load Times (Loads & Deltas) | load time by table or schema | all tabs, by file, CSV |
| Data Models | graphs, lineage, last status | also columns and Run |
| Reports | validate and reconcile reports, with download | all reports (Pipelines, REPORTS) |
| everything else | hidden and refused | yes |

- **The server decides**, not the menu: Viewers get the routes in `VIEWER_GET` (`sweep_ui.py`) and only the fields listed there. Every other request is answered with 403, so a new page stays closed for Viewers until it is added to that list. Error texts are replaced by *not available right now*.
- **Why not all reports:** the type gate reports contain sample values of the data files and the load reports list rejected rows. Viewers do see schema, table, column (lineage) and model names; the VSAM validate report also lists file names.
- **Passwords** are stored as salted PBKDF2 hashes in `settings/ui_users.json` (mode 600, ignored by git, not in the package). Back up `settings/`. At least 12 characters.
- **Lock:** 5 wrong passwords lock the account for 15 minutes (30 from one address lock that address). A new password (Settings → USERS or `--add-admin`) unlocks the account.
- **Sessions** end after 30 minutes without mouse or keyboard activity (a page that refreshes itself does not count), after 12 hours, when the user is changed, and when the UI is restarted.
- **https:** the UI needs `settings/sweep_certificate.pem` and `settings/sweep_key.pem` and does not start without them. Put the files of your IT team there under these names (no passphrase on the key), or create them yourself; a self-made certificate shows a browser warning. With `--http` the UI runs without https and passwords cross the network unencrypted.

```bash
mkdir -p settings && openssl req -x509 -newkey rsa:2048 -nodes -days 365 -subj "/CN=sweep" -addext "subjectAltName=IP:$(hostname -I | cut -d' ' -f1)" -keyout settings/sweep_key.pem -out settings/sweep_certificate.pem && chmod 600 settings/sweep_key.pem
python3 sweep_ui.py --bg
```

- **Upgrade from 8.35 to 8.39 (folder `app/`):** let running jobs finish, stop the UI, get the new code, run `python3 sweep.py check`, then `python3 sweep.py migrate --all-layers`, start the UI. The first command moves the settings file, certificate, key, users and logs from `app/` to `settings/` and overwrites nothing; `check` names a file that could not be moved.
- **Upgrade from 8.34 or older:** stop the UI, get the new code, create the settings file, start. The first start moves the certificate, the users and the UI logs from `ui/` (8.33, 8.34) or `env/` and `logs/` (older) to `settings/`; the old users file is kept as `ui_users.json.old`. From 8.32 or older copy your certificate and key to `settings/sweep_certificate.pem` and `settings/sweep_key.pem`. In a new folder, copy the old folders into it first. The old env files are not read any more: enter their values in the new file.

```bash
python3 sweep_ui.py --stop
git pull
cp settings/sweep_settings.env.sample settings/sweep_settings.env && chmod 600 settings/sweep_settings.env      # then fill it in (or in the UI: Settings > ENVIRONMENT)
python3 sweep_ui.py --bg
```

- **Settings → SECURITY** (Admins, read-only) shows the days left, expiry date, covered names, issuer, file paths, whether the key matches and has safe permissions, and whether a replaced certificate needs a restart. Admins get a notice at the top of every page from 30 days before expiry (red from 7 days). Certificates are created and replaced in the terminal; the key is never shown.
- The login protects the UI only: whoever has SSH access to the host can run `sweep.py` directly.
- `--demo` has no login; *Preview as Viewer* in the user menu shows the Viewer pages.

## Loads & Deltas, Data Overview, switches and filters

**Loads & Deltas** (sidebar) reads the `sweep_ctl` logs of the chosen layer (default bronze):

| Tab | Shows |
|---|---|
| Load log | one row per loaded file (`oracle_load_log` + `vsam_load_log`) or, with the toggle, every attempt (`load_history`) |
| Load time | load time grouped **by file, by table or by schema**, with totals (files, rows, time, rows/s) and a chart of the 10 slowest |
| Delta registry | `delta_registry`; a card warns about gaps in a table's delta sequence; click a row to compare that table across the four layers |
| Runs | `load_audit` |
| Rejects | rejected rows (reason, source row number, table; **never the row values**) and a summary by reason |

**Data Overview** has two tabs. *Tables in all layers* lists every `schema.table` with estimated rows and size in bronze, silver, gold and diamond side by side, filter *missing in a layer*, and a click shows the columns/keys plus an **Exact count** button per layer (estimates come from PostgreSQL statistics and may be stale until ANALYZE). *Control tables* browses `promote_log`, `ddl_history`, `fe_ddl_log`, `model_run_log`, `object_log`, `schema_version` and the load tables. It is metadata only: there is no preview of table data.

Every table has search, dropdown filters, a date range, click-to-sort headers, a page-size selector and **CSV export** (up to 50,000 rows, the current filter). The Promote matrix, FE Files, Data Models and Jobs tables have a quick text filter. Timestamps are shown as stored (no time-zone conversion).

All reads are fixed `SELECT`s (no free SQL) in a READ ONLY session with a 30 s statement timeout (Exact count: 120 s); filter and sort values are validated against a whitelist and quoted. Database reads are serialised by a lock because the engine switches layers through process-wide settings.

**Switches.** Every on/off option is a sliding switch (Tab to focus, Space to toggle). Green = on. Risky flags change colour when on: `--force-truncate` and `--allow-ddl` red, `--full`, `--reload`, `--fast-bulk` amber. `--dry-run` is on by default and shows green.

## Settings

Five tabs, for Admins only.

**DATABASES** (8.36) lists the four main layers and the extra layers with their state. **+ Add database** asks for a layer name and the name of an existing, empty database, tests the connection and offers to copy data into it. *Copy into…* opens Promote & Purge with that layer selected. *Remove* only takes the layer out of the settings; the database is never deleted. New layers appear on all pages without a restart.

**LAYER PROFILES** shows `sweep_layers.json`. **✎ Edit** unlocks DDL, lock timeout, statement timeout and objects (`apply` = `schema-obj` creates the views and other objects of the layer, `report` = it only reports them). Layer names, their order and the manifest are not editable here; the database name is shown, it is set in ENVIRONMENT.

- A save validates the values and keeps a backup `sweep_layers.json.bak.<time>` (newest 30). A file changed since you opened it is refused (409).
- Allowing DDL on diamond or gold asks once more.
- The file is tracked in git: a `git pull` that also changes it stops with an error. Put your copy aside, pull, then enter your values again (or commit them).

**ENVIRONMENT** edits `settings/sweep_settings.env`, the one settings file of all layers: database connection, database of each layer (`PGDATABASE_1` = bronze, `_2` = silver, `_3` = gold, `_4` = diamond), AWS / S3 (bronze only), global and advanced settings. **✎ Edit** unlocks it; the search covers all sections. *↺ default* puts the default back.

- A save writes the variables in a fixed order without commented-out ones. Missing variables are added with their default; the connection, database names, region and buckets are never guessed. Other settings in the file stay at its end and are named on the page.
- Two layers cannot have the same database.
- Passwords are never sent to the browser; leave the field empty to keep the stored one.
- Values are validated (numbers, choices, `s3://` buckets, port range); a value mixing quote characters is refused.
- A backup `<file>.bak.<time>` is made before every save (newest 30). The file is replaced atomically and keeps its permissions (new files: 600). A file changed since you opened it is refused (409).
- Steps that already run keep their old values; the pages use the new ones at once. For the connection and the database names the file wins over the shell; any other variable exported in the shell that started the UI wins over the file, and the UI names it in a warning when it starts.
- The audit log records the file and the variable **names**, never the values.

**USERS** manages the accounts and **SECURITY** shows the HTTPS certificate, see *Login: Admin and Viewer*.

**Pre-Flight Check** and **Layers Check** are on the Pipelines page, right of *Reset counters*. They show ticks and lights in a pop-up (Esc or Close to leave, Re-run to repeat). Layers Check runs `python3 sweep.py layers check` for all layers; it only reads and stops after 5 minutes.

## Layout, Pipelines, Promote, pre-flight pop-up and lineage

- **☰** (top left) collapses the sidebar to icons and back; the choice is remembered. On a narrow window the menu slides in over the page.
- **Pipelines** opens on step 1 of the chosen track. Run all steps / Run step are at the top right of the options card. Options are split in two columns: *Switches* and *Values*; the flag is printed under the topic. `--owners` is an alias of `--schemas` and is not shown.
- **Promote & Purge > PROMOTE & CHAIN**: the left panel holds the dry-run buttons, the right panel the buttons that write. Diamond needs the typed confirmation as before.
- **Promote & Purge > Extra layers** (8.36): for each extra layer the last copy, the last promote and the buttons to promote from gold (typed confirmation). *Copy layer* copies gold or diamond into an extra layer: **Check first** changes nothing, **Start copy** runs in the background (Pipelines > Jobs & logs). When the target is not empty you type its database name, because everything in it is deleted. See [layers_and_promote.md](layers_and_promote.md), section 1a.
- **Promote & Purge > PURGE DELTAS** (8.38, Admins): one delta = the rows that one load changed in one table; promote sends it to the next layer. The tab counts the deltas each layer keeps: *Ready to purge* (every later main layer has it, for at least `SWEEP_DELTA_RETENTION_DAYS` days), *Still needed* (a later layer does not have it yet) and *Too new*. **Dry-run** lists the deltas in the job log, **Purge…** deletes the ready ones of one layer or of all layers after a confirmation. Tables are never touched, nothing is purged automatically, and a purge cannot be undone. The **Purge overview** card on the Dashboard shows the same numbers as bars (at most one minute old; its refresh icon reads them again).
- **Data Models**: hover a table or model to highlight everything upstream and downstream of it, click to focus on it (the rest is hidden, columns are listed below; *Show all* goes back). The **Lineage** tab adds source, S3, bronze, silver, model output, gold and diamond for every table the models use, with estimated row counts; a red border means the table is missing in that layer.

## Column lineage and name suggestions

- **Column lineage** (Data Models → *Column lineage*): choose a table, a direction and, if you want, part of a column name. The graph shows where each column comes from and what it feeds (hover = highlight, click = focus); the table below lists type, source columns, rule and model. *Check against database* compares the mapped columns with `information_schema` in silver (tables written as `<schema>.name` need a schema typed in the Schema box) and marks missing ones. A model without a file shows *no column mapping yet*.
- The mapping is **documented, not computed**: `data_models/lineage/<model file name>.lineage.json`, one per model, written from reading the scripts. Format: `{"model", "note", "audit_for": [tables], "columns": [{"target": "<schema>.table.col", "type": "key|copy|derived|constant|audit", "sources": ["schema.table.col", ...], "expr": "rule"}]}`. `<schema>` stands for every schema the model handles; `col{1-10}` stands for a numbered series. `audit_for` adds the six audit columns (createdby, createddate, modifiedby, modifieddate, createddate_m, createdby_m). Edit the file when a model changes; `tests/test_ui.py` checks every file against the model's declared inputs and outputs.
- **Name suggestions**: table and schema text fields show matches as you type (contains, case-insensitive, 12 at most; ↑ ↓ Enter / Tab to accept, Esc to close; in comma lists only the part after the last comma is completed). Sources: the Oracle SQL dump (`track_oracle/inputs/oracle_master_ddl.sql`, or the first `*.sql / *.ddl / *.txt` there; `CREATE TABLE owner.table` and `-- CONNECT "OWNER"` lines) and the VSAM mapping sheet (`VSAM_MASTER_MAPPING`, default `track_vsam/inputs/vsam_master_mapping.xlsx`; sheets `schema_mapping` and `copybook_mapping`, read without any library). Inactive VSAM schemas are greyed. If a file is missing the list says so; *↻ refresh* re-reads the files.

## Pipelines logs, manifests, Reports & DDL (8.08)

- **Logs are on the Pipelines page** (the separate Logs & Jobs page is gone; `#logs` redirects). Below the options: the job list (stop button, filter) and the log of the selected job. Starting a step opens its log. The viewer has **no line limit**: it loads the last 1 MB, *Earlier* adds 1 MB at a time, *Whole file* loads everything, *follow the end* keeps it live, the search box shows only matching lines, *download* gets the file. The server hands out 1 MB chunks (8 MB at most per request), so a multi-GB log does not freeze the page.
- **Manifests tab** on Pipelines: `layers init-manifests` (`--force`), `scan-models`, `accept-drafts` (`--layers`, `--dry-run`), `sync-manifests` (`--layer`, `--all-layers`). They only write `layers/*.csv`, so no typed diamond confirmation.
- **Option order**: layer, object stage, schemas, tables, workers, exclude tables, S3 file, S3 file name first, then the rest alphabetically. Text / number / drop-down fields are on the left, switches on the right.
- **Reports & DDL** page (read-only): reports (`reports/`, `track_oracle/reports`, `track_vsam/reports`; `.xlsx` shown as sheets, 500 rows per page), pre-load DDL (`track_oracle/outputs/pre_load/<layer>`, `track_vsam/outputs/gen_ddl/<layer>`), post-load DDL (`track_oracle/outputs/post_load/<layer>`) and forward DDL (`fe_ddl/`). Filter by type, track, layer and file name; open a file in the chunked viewer; download. Only files under those folders can be opened.

## Tables, steps, jobs tab, editable command (8.09)

- **Tables never wrap.** Every cell is one line; a cut-off cell shows "…". Click it to read the full content in a small box (with *Copy*); Esc or a click elsewhere closes it. Wide tables scroll inside their card, so nothing sticks out of the page (this fixes the Loads & Deltas load log).
- **Pipelines**: the steps stay in a row at the top; the selected step has a thick green border, a running step is filled green and fades in and out. **JOBS & LOGS** is a tab of the page (with the number of running jobs). Jobs are shown 20 at a time (rows per page 10 / 20 / 50 / 100, Prev / Next, filter). Click a job to open its log in a pop-up with the search box, follow the end, Earlier, Whole file and a Download button at the bottom centre. After you start a step the page switches to this tab and highlights the new job.
- **Edit the command**: *Edit* in the command box turns it into a text field; *Run step* then runs exactly that text. No shell is used: the text must start with `python3 sweep.py <track> <step>` of the selected step, every flag has to be a flag of that step and every value is validated like the form's values. Anything else is refused with a message. `--layer diamond` still asks for the typed confirmation.

## Live Monitor, jobs tab layout, Reports & DDL pop-up (8.10)

- **Live Monitor** order: Oracle and VSAM track cards (status, progress, files loaded / planned, rows committed, volume loaded / planned, average speed, runtime, estimated time left, daemon and PID), then the 10 newest completed loads, then the rows-per-second graph, then the active workers (track, PID, table / file, volume, rows, seconds, rows per second, progress). The header shows the server time and the last page refresh.
- The **rows-per-second** series is sampled by the UI server from the change of committed rows between two refreshes (a point every ~3 s while the page is open, the last 200 kept in memory; it restarts empty after a UI restart). The **estimated time left** is the remaining volume divided by the volume loaded in the sampled window; it needs a few minutes of samples and is only an estimate.
- **JOBS & LOGS** tab: the search box is large at the top left; rows per page, page number and Prev / Next are at the top right.
- **Reports & DDL**: a file opens in a pop-up card (SQL, text, CSV, JSON and Excel sheets alike) with a Download button at the bottom centre. The download in Validate & Reconcile is a button too.

## LAYERS tab: schema-obj and cleanup-stage (8.11)

The Pipelines tab formerly called MANIFESTS is now **LAYERS** and has six steps: `init-manifests`, `scan-models`, `accept-drafts`, `sync-manifests`, **`schema-obj`** (creates the schema-level objects of `layers/<layer>_objects.csv` in a layer: types, sequences, functions, procedures, views, materialized views; flags `--layer`, `--objects`, `--dry-run`) and **`cleanup-stage`** (drops leftover `sweep_stage` staging tables after a failed or killed load / promote; flags `--layer`, `--all-layers`, `--dry-run`, `--lock-timeout`). Dry run is on by default. None of the LAYERS steps asks for a typed confirmation (since 8.15).

## Migrate step, step memory and job names (8.13)

- **`migrate`** is the first step of the LAYERS tab (`python3 sweep.py migrate`, flags `--layer`, `--all-layers`, `--dry-run`; dry run on by default). It asks for no typed confirmation (since 8.15). The other LAYERS steps are numbered 02-07.
- The Pipelines page **remembers the last clicked step of each tab** (stored in the browser, `localStorage`); step 1 is selected only the first time.
- Jobs are named `<TRACK>_<step no.>_<Step>[_<Layer>]_<epoch seconds>`, for example `ORACLE_04_Genddl_Bronze_1797860301`. Other actions: `ORACLE_RunAll_Silver_<ts>`, `PROMOTE_Bronze_Silver_<ts>`, `CHAIN_Silver_<ts>`, `FWD_Apply_Silver_<ts>`, `MODELS_Run_<ts>`. The word ORACLE / VSAM stays in the name so the Live Monitor still finds the job.

## Background run, step status and times (8.16)

- `python3 sweep_ui.py --bg` starts the UI detached from the terminal (add `--port` / `--host` / `--demo` as usual); `--status` and `--stop` manage it. PID: `settings/logs/sweep_ui.pid`, output: `settings/logs/sweep_ui.out`. Stopping the UI does not stop jobs.
- The ORACLE and VSAM step cards show **running / completed / failed** for the layer chosen in "status for layer". The source is the job registry (jobs started from the UI or with `--bg`); commands run in a terminal without `--bg` are not shown. Steps without a `--layer` flag (extract, inventory, gate) count for every layer. A dry run never marks a step completed.
- **×N on a step** is how many times it ran, from the same job registry: completed, failed, stopped and running runs of the chosen layer (LAYERS tab: all layers together). Dry runs are listed in the tooltip but not counted; run-all adds one to each step it started. A red dot means that at least one run failed. Click it to see only those runs in JOBS & LOGS. A `--bg` run that reuses a job name replaces the earlier entry, and the count starts again when `.sweep_bg_jobs.json` is deleted or not copied to a new folder.
- **Reset counters** (Admins, right end of the tab row) starts every ×N again, in all tabs and layers. Jobs, logs and step status are kept. Only runs started after the reset are counted. The reset time is in `.sweep_run_counters.json`; copy it together with `.sweep_bg_jobs.json` when you move to a new folder.
- **Refresh icons (↻)**: the one in the top bar fetches the whole page again, the one on a card only that card. Filters, tabs, typed text and open details stay; the tooltip shows the time of the last update. An environment file that is being edited is not reloaded, and refreshing never starts a job or a check.
- All times are shown in **IST**; log files are written in IST too.
- `--exclude-tables` takes `schema.table` or a bare `table` name.

## Step descriptions (8.17)

A line below the step cards on the ORACLE, VSAM and LAYERS tabs describes the selected step; it changes when another step is clicked.

## Dashboard and Objects Explorer (8.31)

Extra layers are listed in a table below the chain; one without data shows *not filled yet*. Click a card or a layer on the Dashboard to open its page; click a row of *Database objects* to open that tab of the Objects Explorer (Schemas, Tables and Partitions open Data Overview).

How the numbers are made (from the PostgreSQL catalogs of each layer, read-only):

- `public`, the `sweep_*` schemas and objects of extensions are left out.
- A partitioned table counts once; its partitions have their own row. Keys, indexes and triggers that partitions inherit are not counted again.
- UK / AK are the unique constraints. Indexes are those that do not belong to a primary or unique key.
- **missing** (red) = an earlier layer has the object and this one does not. **–** = not in this layer or an earlier one. **?** = the layer could not be read.
- **Track** follows the table (layer manifests, then the load history); views follow the tables they read and can be in both. Functions, procedures, types and sequences without a table count as Oracle. Objects on tables made by data models or FE scripts have no track (filter *none*).
- The list is kept for 5 minutes (1 minute when a layer could not be read). The refresh icon reads it again.

## File Explorer (8.30)

- **Admin only.** The tree shows `track_oracle` and `track_vsam` inputs and outputs, `layers`, `fe_ddl`, `data_models` and `docs` in the repository folder. `docs` is read-only (view and download). Other folders cannot be reached. Hidden files and links are not listed and never followed. Reports are in the REPORTS tab of Pipelines.
- **Select** files and folders with the tick boxes (Shift + click selects a range). **Download**: one file as it is, several files or a folder as one zip. **Delete** (red) moves everything to the Trash.
- **Upload** opens a small menu: *Files…* or *Folder…*. Both can also be dropped on the list, together if you like: up to 500 files at a time, 2 GB each, 200 MB of the disk stay free. Only the types listed under the table are accepted. A file appears in the folder only when it has arrived completely.
- **Main folders** cannot be deleted. Folders that the steps expect (`copybooks`, `pre_load`, `post_load`, `oracle_metadata`, `objects`, `gen_ddl`, `approvals`, and `analysis`, `config`, `lineage` of the data models) are emptied, not removed.
- **Markdown files (8.41)** open as a formatted page: contents on the left, copy button on code blocks, links between documents open here. *Text* shows the file as it is. HTML inside a file is shown as text and never run.
- **CSV files (8.41)** open as a table: search in all columns, a click on a column name sorts (only on the page, the file keeps its order), 100 rows per page. *Text* shows the file as it is.
  - **Edit:** click a cell; Enter = next row, Tab = next cell, Shift + Enter = new line in the cell, Esc = cancel. Changed cells are marked. *Undo* takes back one change after the other. Closing with unsaved changes asks first.
  - **Save** writes only the changed rows new, all others stay byte for byte. Values stay as typed. The version before goes to the Trash (*replaced*).
  - A save is refused while a job is running, when the file was changed after you opened it, or when a table or object list in `layers` has a mistake (unknown mode, duplicate table, missing name); the message names the row.
  - Over 10 MB a file is shown in parts and cannot be edited. Column names cannot be changed. `.csv.gz` is download only.
  - The next run of a step can overwrite a file in an `outputs` folder.
- **`layers`:** the steps read these lists from the next run on. They are your own files: commit the ones you want to keep.
- **Trash:** `.sweep_trash/` in the repository folder (not in git). It uses disk space until it is emptied. Restoring a *replaced* file swaps it with the current one; restoring a deleted file never overwrites a newer file.
- **Running jobs:** uploads, deletes and restores are refused while a job of the job list is running. Steps started by hand in a terminal are not seen.
- **Data model scripts are programs.** A Python file uploaded to `data_models` runs on the server when the model is run, so an Admin login is as powerful as a login on the host. Use HTTPS and keep the number of Admins small.
- `fe_ddl` and `data_models` are in git: commit the files you want to keep, or the next `git pull` can stop with a conflict. Deleting an FE file does not undo it in a database.
- With `--demo` the page works on sample files in a temporary folder (5 MB per file).

## REPORTS tab, options layout (8.18)

- **REPORTS** is a tab of the Pipelines page (both tracks). It is read-only. DDL, inputs and data model scripts are in the File Explorer. CSV reports open as a table (8.41).
- Options: value fields on both sides, switches always on the right.
- LAYERS steps and their jobs have no step number (`LAYERS_AcceptDrafts_<epoch>`).
- Live Monitor: RUNNING needs a job or a real Python load process; one that is not in the job list is labelled "not started from the UI".
- On every page the search bar is on the left; dropdowns, filters and page controls are on the right.

## Reload rejected rows and reset a table (8.21)

* **Loads & Deltas > Rejects > Reload rejected rows.** Works with the filters of the page (track, schema, table, reason); the button is active for the bronze layer once a track and a table are chosen. The dialog shows the reasons, the exact command, and the buttons Dry run and Reload. It is not a step of the Pipelines page.
* **Table Explorer > Reset table** and **Pipelines > LAYERS > `reset-table`.** One table at a time; bronze is preselected and Pipelines starts with the dry run on. A real run asks you to type the table name (the server checks it too). Diamond can only be reset from the command line, and nothing is reset while a load or promote started from the UI is running.
