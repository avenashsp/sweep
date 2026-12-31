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

| Page | What it is for |
|---|---|
| Dashboard | state of all layers, delta overview, object counts, purge overview |
| Pipelines | tabs ORACLE, VSAM (the steps), LAYERS (migrate, manifests, views, reset-table), REPORTS |
| Loads & Monitor | live monitor (progress, speed, time left and workers of running loads), load log, load time, runs, object log |
| Promote & Purge | delta x layer matrix, promote, chain, extra layers, purge of stored deltas |
| Schedules | loads, chains and other commands that start at a set time: day and week plan, history, server maintenance, pause (Admins only) |
| Deltas & Rejects | delta registry, rejects |
| Data Overview | schemas and tables of all layers side by side: size, rows, what is missing |
| Objects Explorer | keys, indexes, views, triggers and other objects by type, and what is missing |
| Table Explorer | all tables with their state; one table in all layers: columns, keys and objects, partitions, loads; reset table |
| FE Files | one layer at a time: all files on the left, the chosen file on the right with its failed statements and solutions, its SQL and what it changed |
| Data Models | run order, one model with its tables, run, add a script; lineage and column lineage |
| Validate & Reconcile | the layers in a row with the last validation of each and the last reconcile between two, what to do, tab *Reports* |
| File Explorer | view, upload, download, edit and delete files; the files of the S3 bucket (read only) |
| Settings | databases and layer profiles, environment, users, security, query tracker, about |

**First start:** while the control tables (`sweep_ctl`) are missing in a database, the pages say *not set up yet*. The Dashboard shows a note with the button **Create control tables…**, which runs `python3 sweep.py migrate --all-layers` as a job. Other database problems are shown as errors.

The user menu at the top right holds the role, *Switch to Dark Mode* (or *Light*), change password and log out. The UI starts in light mode; the choice is remembered in the browser. *Turn off Animation* in the same menu stops the small animations (running step, dotted line, loading symbols), for example on a slow remote desktop; *Turn on Animation* starts them again. They run also when Windows asks for less motion. A click on **DCC | FDICSWEEP** opens the Dashboard.

* **Reads:** the `sweep_ctl` tables of each layer database (read-only, connection from `settings/sweep_settings.env` like the CLI) and the job registry.
  A layer that cannot be read shows its error on the page; the rest keeps working.
  The queries of a page run at the same time, at most 8 for the whole UI.
* **S3 files** are shown by name; a click copies the full S3 path. Search, the File filter and CSV use the full path.
* **Actions:** each button builds a whitelisted `python3 sweep.py ...` command and starts it as a background job, so `sweep.py status` / `monitor` see it.
  Dry run is on by default in the forms.
* **Login** with two roles, see *Login: Admin and Viewer* below. Keep the port restricted in the security group as well.
  Also: the typed confirmation `CONFIRM PROMOTE` (enforced by the server, HTTP 412 otherwise), asked only when promoting data into diamond (Promote `gold -> diamond`, Chain `--until diamond`) or when FE files that change rows are applied there; never for a dry run; validated arguments (no shell,
  no free text); a CSRF header; log / report paths confined to the logs / reports folders; an audit log of every action with the user and client IP in
  `settings/logs/ui_audit.jsonl`. Secrets are never returned (Settings masks PASSWORD / SECRET / TOKEN / KEY variables).

The flags per step live in `FLAG_SPEC` inside `sweep_ui.py`; `tests/test_ui.py` checks every flag (and choice list) against the real `sweep.py` parsers, so a renamed flag fails the test.

Tests: `python3 -m pytest tests/ -k ui`.

## Login: Admin and Viewer

**First admin.** `python3 sweep_ui.py --add-admin NAME` asks for a password; there is no default password. The same command is the way back in when an admin password is lost, also while the UI runs. All other users are managed on the **Users** page (Admins): add, change role, reset password, disable, enable, delete. A new user gets a temporary password and has to choose a new one at the first login. The last active admin cannot be removed.

| Page | Viewer | Admin |
|---|---|---|
| Dashboard | numbers, progress, object counts, job names and status | everything |
| Loads & Monitor > Live Monitor | progress, speed, time left, completed tables | also workers, daemon, PID |
| Data Overview | estimated rows and size per table and layer | also exact counts |
| Objects Explorer | lists and counts, without check conditions, index and type definitions | also the SQL and CSV |
| Loads & Monitor > Load Time | load time (bronze) or promote time (the later layers) by table or schema | also by file, CSV, and the tabs Load Log and Runs |
| Deltas & Rejects | – | everything |
| Data Models | run order, lineage, last status | also error messages, columns, Run and Add script |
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

- **Settings → SECURITY** (Admins, read-only) shows the days left, expiry date, covered names, issuer, file paths, whether the key matches and has safe permissions, and whether a replaced certificate needs a restart. Admins get a notice at the top of every page from 30 days before expiry (red from 7 days). Certificates are created and replaced in the terminal; the key is never shown.
- The login protects the UI only: whoever has SSH access to the host can run `sweep.py` directly.
- `--demo` shows the real schema and table names with made-up columns, numbers and values. A started job appears in Jobs & Logs for 20 seconds as running and then as finished; nothing is executed.
- `--demo` opens without a login. *Log out* in the user menu shows the login page with three pretended users: `admin`, `viewer` (the Viewer pages) and `new.user` (first login with a temporary password). *Change password* can be tried too. All of it happens in the browser; nothing is saved.

## Loads & Monitor, Deltas & Rejects, Data Overview, switches and filters

**Loads & Monitor** has the tabs *Live Monitor* (opens first, see below), *Load Log*, *Load Time*, *Runs* and *Object Log*; **Deltas & Rejects** has *Delta Registry* and *Rejects*. They read the `sweep_ctl` logs of the chosen layer (default bronze):

| Tab | Shows |
|---|---|
| Load log | one row per loaded file (`oracle_load_log` + `vsam_load_log`) or, with the toggle, every attempt, failed ones too (`load_history`). *Files* always shows bronze: only bronze loads files. In the later layers *All attempts* shows one line for the day 1 copy and below it the promotes of the layer, with the layer before as source, the delta that was applied and the time. The search looks into schema, table, `schema.table`, file and message |
| Load time | load time grouped **by file, by table or by schema**, with totals (files, rows, time, rows/s) and a chart of the 10 slowest. The later layers show their promote times, by table or schema |
| Delta registry | `delta_registry` **by table** (a bar for each of the last 12 deltas, missing numbers, how many deltas each layer is behind), **by day** (IST), or all deltas as a list with filters and CSV; click a bar or a line for the details of a delta. *Behind* is counted against the layer a table is filled from: bronze, or gold for an extra layer |
| Runs | `load_audit` |
| Object log | `object_log`: every view, function, trigger and other object that SWEEP created in the layer, with the error of those that failed |
| Rejects | **Overview**: rejected rows by reason and by table, with *Reload…* per table. Click a reason to see the rows as `load_rejects` saved them, the refused value in red. **All rows**: the list with filters and CSV (without values) |

**The rows in Rejects are real values of the source files.** Only Admins can open them (the server refuses Viewers). The audit log records who opened which table and reason, never the values; the CSV and the log of the web server do not contain them either. Of the rows that are twice in a file (`DUP_IN_FILE`), SWEEP saves only a sample with values.

**Data Overview** is one list with the numbers of all layers side by side. The cards on top show size, tables, rows and missing tables of each layer. Below are the schemas with tables, rows and size in every layer; click one to open its tables, one line each. ✕ (red) = missing in this layer, – = not planned, because the table list of the layer leaves it out. Sorted by name, or by size (the largest size a table has in any layer). *Missing* shows only what is missing somewhere. Click a table for its rows and size in every layer, the exact **Count** and a link to the Table Explorer (Admins). Row counts are estimates from the PostgreSQL statistics and can be old until the next ANALYZE. There is no preview of table data.

Every table has search, dropdown filters, a date range, click-to-sort headers, a page-size selector and **CSV export** (up to 50,000 rows, the current filter). The Promote matrix, FE Files, Data Models and Jobs have a quick text filter. Timestamps are shown as stored (no time-zone conversion).

All reads are fixed `SELECT`s (no free SQL) in a READ ONLY session with a 30 s statement timeout (Exact count: 120 s); filter and sort values are validated against a whitelist and quoted. Database reads are serialised by a lock because the engine switches layers through process-wide settings.

**Switches.** Every on/off option is a sliding switch (Tab to focus, Space to toggle). Green = on. Risky flags change colour when on: `--force-truncate` red, `--full`, `--reload`, `--fast-bulk` amber. `--dry-run` is on by default and shows green.

## Schedules

One or several commands start at a set time, without anybody at the computer. Admins only.

**Make one:** *+ New schedule* on the page Schedules, or **Schedule…** next to a Run button on another page (Pipelines, Promote & Purge, Data Models, FE Files, Purge, Validate & Reconcile): the command you have just set up, at a time you choose. The dry run switch of the page is left out.

| Part | What you choose |
|---|---|
| **What to run** | 1 to 20 steps, one after the other. For each step: *if it fails* stop, or go on. *Load files* takes one or several file names; two steps load file 2 only when file 1 is finished. A load first renews the list of the files in S3 |
| **When** | once, weekly (chosen days), monthly (a day, or the last day), or after another schedule has finished well. The time zone belongs to the schedule: 01:30 US Eastern stays 01:30 there when daylight saving begins. The pages show all times in IST |
| **If something goes wrong** | how often and when a failed step is tried again (default 2 times, after 15 minutes), and how late it may start when the server was off (default 4 hours, then the start is skipped). A validation that finds differences is not repeated |
| **New FE files** | *only files that were released* (default) or all files that wait, see below |

- **Day** shows the hours from top to bottom: what ran, what runs, what is planned (dashed). **Week** shows seven days; click a day to open it. **History** shows for every run each step, each try, each reason and the logs. A red number in the menu counts runs that failed or were skipped and that nobody has looked at, and runs that wait for an approval.
- **One at a time:** a schedule waits while another job writes tables, started by a schedule or by hand, and for its turn when two are due. This waiting does not count as late. Only jobs of Jobs & Logs are seen: a command that somebody runs in a terminal without `--bg` is not.
- **A second job by hand** is still possible: when a job writes tables, the UI asks before it starts another one. Loading Oracle and VSAM at the same time is fine.
- **Diamond** needs an approval. A chain into diamond becomes two steps: up to gold, and *Gold to diamond*, which waits until an Admin types `CONFIRM PROMOTE`. It takes only what is in gold then (`chain --from gold --until diamond`). Other schedules go on meanwhile. When the next run of the same schedule begins, the old one ends without diamond.
- **New FE files:** at night nobody looks at the result of an FE file. A schedule therefore applies only files that were **released** (page FE Files, silver: *Release*). A file that is changed afterwards has to be released again. Files you have applied by hand in silver go on to gold and diamond as always.
- **Server maintenance:** enter the time when it is announced. Nothing starts in it. The window shows which schedules are hit: *start after it* (default), *skip this start* or *start as planned*. A running step goes on.
- **Pause all schedules:** nothing new starts, also no next step, until you end the pause.
- **Not possible in a schedule:** reset table, `--force-truncate`, replacing a database, adding or removing a layer.
- **After a restart of the server** an interrupted step starts again. Files that are loaded are not loaded twice, except a file you have named: it is loaded again (its rows are updated by key).

**Set up on the server, once.** Schedules start while the UI runs. Two lines for cron make them start also when it is off, and start the UI after a restart. The page shows them until cron has called (*Show me how…*); in a terminal: `python3 sweep.py schedule setup`. Add them with `crontab -e` as the user who runs SWEEP. The UI and cron look at the clock independently; a lock makes sure that nothing starts twice.

**On the command line:** `python3 sweep.py schedule` lists the schedules; `history`, `run`, `on`, `off`, `pause`, `resume`, `approve` and `decline` do what the page does, see [flag_arguments.md](flag_arguments.md).

**Files:** `settings/schedules.json` (schedules, maintenance, pause), `settings/logs/schedule_runs.json` (the newest 500 runs), `settings/fe_released.json`, `settings/logs/schedule.log` (what cron did).

## Settings

Six tabs, for Admins only. Settings is in the user menu at the top right (click your name), together with the theme, the animations, *Change password* and *Log out*.

**DATABASES** has two cards. **Databases** lists the four main layers and the extra layers with their state. **+ Add database** asks for a layer name and the name of an existing, empty database, tests the connection and offers to copy data into it. *Copy into…* opens Promote & Purge with that layer selected. *Remove* only takes the layer out of the settings; the database is never deleted. New layers appear on all pages without a restart.

**Layer profiles** (same tab) shows `settings/sweep_layers.json`. **✎ Edit** unlocks lock timeout, statement timeout and objects (`apply` = `schema-obj` creates the views and other objects of the layer, `report` = it only reports them). Layer names, their order and the manifest are not editable here; the database name is set in ENVIRONMENT.

- A save validates the values and keeps a backup `sweep_layers.json.bak.<time>` (newest 30). A file changed since you opened it is refused (409).
- The file is tracked in git: a `git pull` that also changes it stops with an error. Put your copy aside, pull, then enter your values again (or commit them).

**QUERY TRACKER** shows `sweep_ctl.ddl_history`: every change of the structure of a database, for example CREATE, ALTER and DROP. Reading and loading data is not recorded. On the left are the changes by day, on the right the chosen one with its full SQL, who did it, when and from which address, and all other changes of the same object. Filters: created, changed, dropped, layer, user, date and search (also in the SQL); CSV takes the filters along. A copied layer shows only what was changed in it after the copy.

**ABOUT** names the version, the steps and the layers. The version is also on the login page and in the menu.

**ENVIRONMENT** edits `settings/sweep_settings.env`, the one settings file of all layers. The picture at the top shows the S3 folders (bronze only), the Aurora server and the database of each layer (`PGDATABASE_1` = bronze, `_2` = silver, `_3` = gold, `_4` = diamond); the cards below hold loading, VSAM files, timeouts and retries, promote and deltas. Values are shown as you say them (21600 seconds = 6 hours, 0 = no limit); point at a line for the variable and its real value. **Click a box** to change its settings in a window; *use it* puts the default back. The first click of a visit asks for a confirmation, because these settings change how SWEEP works and what it connects to for all users. After that the tab says *EDITING UNLOCKED* until you click **Lock** or leave the tab. The search finds readable names and variables, *Changed from default* shows only values that differ from the default.

- A save writes the variables in a fixed order without commented-out ones. Missing variables are added with their default; the connection, database names, region and buckets are never guessed. Other settings in the file stay at its end and are named on the page. When the file is not in this form yet, the page says so and offers *Tidy up…*.
- **Save** lists every change (old → new) and asks again. For the server, the login, the databases and the S3 buckets this is a red warning. A new password is only named, never shown.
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
- **Pipelines** opens on step 1 of the chosen track. Run all steps / Run step are at the top right of the options card. Options are split in two columns: *Switches* and *Values*; the flag is printed beside the topic, e.g. **Schemas** `(--schemas)`. `--owners` is an alias of `--schemas` and is not shown.
- **Promote & Purge > PROMOTE & CHAIN**: the chain as a graph. Click a layer: the chain stops there. Click an arrow: only that one step is run (a promote, or the copy into an empty layer); click it again to go back. The switches on **S3** and **Data models** leave out loading new files (`--skip-load`) and running the models (`--skip-models`); with silver as the last layer, the models switch means `--until models`. Each arrow says what the next step does: *copy* (the layer is empty and gets the whole layer before it), *promote N* (N deltas wait), *up to date* or *running*. The box **FE files** shows how many files wait in silver. One sentence below the graph says which layers are copied and which get deltas. **New tables** that the next chain creates are listed below it. The path, the exact command and the buttons Dry-run and Run chain / Promote are below the graph. Diamond needs the typed confirmation as before.
- **Promote & Purge > Last run**: the last chain, stage by stage: what worked, what failed and what the next run tries again. It is updated while a chain runs, also when it was started in a terminal.
- **Promote & Purge > Extra layers**: for each extra layer the last copy, the last promote and the buttons to promote from gold (typed confirmation). A database is added in Settings > DATABASES; the card links there. *Copy layer* copies gold or diamond into an extra layer: **Check first** changes nothing, **Start copy** runs in the background (Pipelines > Jobs & logs). When the target is not empty you type its database name, because everything in it is deleted. See [layers_and_promote.md](layers_and_promote.md), section 1a.
- **Promote & Purge > PURGE DELTAS** (Admins): one delta = the rows that one load changed in one table; promote sends it to the next layer. The tab counts the deltas each layer keeps: *Ready to purge* (every later main layer has it, for at least `SWEEP_DELTA_RETENTION_DAYS` days), *Still needed* (a later layer does not have it yet) and *Too new*. **Dry-run** lists the deltas in the job log, **Purge…** deletes the ready ones of one layer or of all layers after a confirmation. Tables are never touched, nothing is purged automatically, and a purge cannot be undone. The **Purge overview** card on the Dashboard shows the same numbers as bars (at most one minute old; its refresh icon reads them again).
- **Table Explorer** (8.45): all tables of the databases and manifests, grouped by schema (at most one minute old). Search and quick filters: failed, with rejects, not promoted (a later layer has not applied every delta), never loaded, new (the next chain creates it in a later layer; that layer says *will be created*). The right side shows the chosen table in every layer: rows (estimates, *Get Exact Count* counts one layer), and how many deltas a layer is behind. Click a layer to see the table there; *showing …* at the right of the tabs names the layer. More quick filter: *No key*. The number of rejected rows opens them in Deltas & Rejects. Tabs:
  - **Columns** with the type in the database, the type in the source (Oracle type from step 1 *extract*, or the picture of the copybook), default, key and nullability.
  - **Keys & objects** with one column per layer. *Create missing objects…* runs `load-obj --layer … --tables …` for this table only; it changes no row. Objects that an FE file or a data model created come with FE Files or the next promote.
  - **Partitions** with bounds, rows and size, and a note when one partition holds 80 % of the rows or more.
  - **Loads** (in later layers: promotes).
- **Data Models > Models**: the run order as a line of circles. The order and the branches come from `depends_on` in the script headers; models above each other do not wait for each other. The colour is the last result: green ok, red failed, blue running, hollow = skipped or never run. Point at a circle to see what it waits for and what waits for it.
  - **Click a circle** for the tables the model reads (left) and writes (right), the last run and the reason of a failure. A read table that another model writes leads to that model.
  - **Run…** runs one model, **Run due models…** all that have something to do. *Run even if nothing changed* is `--force`; without it a model with nothing new is left out.
  - **Add script…** checks a new script and saves it in `data_models`. ✕ stops it (for example an unknown model in `depends_on`), ! is a warning. The script is not run by this.
  - ⚠ on a circle: the script has no `SWEEP_MODEL` header, or it reads a table of another model without waiting for it.
- **FE Files**: choose the layer in the bar (silver, gold, diamond or an extra layer); the whole page follows. Left: all files with their status there (*Failed, Changed, Waiting, Applied, Not for this layer*). Right: the chosen file with its counts, failed statements and solutions, its SQL and what it changed in this layer. *Apply N files* applies **all files that are due** in the layer: in silver the new ones, in gold and diamond the ones the layer before already has. *Dry Run* tries the same files and rolls everything back. Both open a window with the files and the command first. The chain applies the FE files by itself; the buttons are for applying only the FE files. Files that insert or change rows have the tag *data*; applying such a file in diamond asks for the typed confirmation.
  - The list on the left has three groups: *Needs attention* (files with failed statements; they are in the later layers too, only the failed statements wait), *Waiting* and *Finished*. The three dots are silver, gold and diamond.
  - The right side shows the chosen file: its state per layer, its statements (passed, skipped because they exist already, failed) and three tabs. **FAILED STATEMENTS** lists the lines, the error and a **solution**; *Show in the file* jumps to the lines. **SQL FILE** is the file with line numbers, failed lines in red. **CHANGES** is what the file changed in the structure of each layer (from `sweep_ctl.fe_ddl_changes`; changed rows are not listed).
  - *Apply the N failed statements again* applies only these; *Apply this file again…* applies all statements in the layers you choose. A file with new statements has the tag *changed* and waits again; only the new statements are applied.
  - *Excel report* downloads files, failed statements with solutions, skipped statements and changes of all layers.
- **Data Models > Table lineage**: hover a table or model to highlight everything upstream and downstream of it, click to focus on it (the rest is hidden, columns are listed below; *Show all* goes back). It shows source, S3, bronze, silver, model output, gold and diamond for every table the models use, with estimated row counts; a red border means the table is missing in that layer.

## Column lineage and name suggestions

- **Column lineage** (Data Models → *Column lineage*): choose a table, a direction and, if you want, part of a column name. The graph shows where each column comes from and what it feeds (hover = highlight, click = focus); the table below lists type, source columns, rule and model. *Check against database* compares the mapped columns with `information_schema` in silver (tables written as `<schema>.name` need a schema typed in the Schema box) and marks missing ones. A model without a file shows *no column mapping yet*.
- The mapping is **documented, not computed**: `data_models/lineage/<model file name>.lineage.json`, one per model, written from reading the scripts. Format: `{"model", "note", "audit_for": [tables], "columns": [{"target": "<schema>.table.col", "type": "key|copy|derived|constant|audit", "sources": ["schema.table.col", ...], "expr": "rule"}]}`. `<schema>` stands for every schema the model handles; `col{1-10}` stands for a numbered series. `audit_for` adds the six audit columns (createdby, createddate, modifiedby, modifieddate, createddate_m, createdby_m). Edit the file when a model changes; `tests/test_ui.py` checks every file against the model's declared inputs and outputs.
- **Name suggestions**: table and schema text fields show matches as you type (contains, case-insensitive, 10 rows visible, 500 at most; the list opens above the field when there is no room below; ↑ ↓ Enter / Tab to accept, Esc to close; in comma lists only the part after the last comma is completed). Sources: the Oracle SQL dump (`track_oracle/inputs/oracle_master_ddl.sql`, or the first `*.sql / *.ddl / *.txt` there; `CREATE TABLE owner.table` and `-- CONNECT "OWNER"` lines) and the VSAM mapping sheet (`VSAM_MASTER_MAPPING`, default `track_vsam/inputs/vsam_master_mapping.xlsx`; sheets `schema_mapping` and `copybook_mapping`, read without any library). Inactive VSAM schemas are greyed. If a file is missing the list says so; *↻ refresh* re-reads the files.

## Pipelines: tabs, steps and jobs

**Steps (ORACLE, VSAM, LAYERS)**

- The steps are in a row at the top; the selected step has a thick green border, a running step is filled green and fades in and out. Each step shows when it last ran (*today 10:02*, *failed 12:26*, *since 20:00*). The line below the cards describes the selected step. The page remembers the last step of each tab in the browser.
- **State and last run**: when the chosen step runs, was stopped or failed, one line below the steps says so, with the first error. Below the options: what the step reads and creates, and the numbers of its last run (from the summary at the end of its log) with the Excel report and the log. Dry runs do not count.
- **Option order**: layer (LAYERS tab only), object stage, schemas, tables, workers, exclude tables, S3 file, S3 file name first, then the rest alphabetically. Text, number and drop-down fields are on the left, switches on the right.
- **Edit the command**: *Edit* in the command box turns it into a text field; *Run step* then runs exactly that text. No shell is used: the text must start with `python3 sweep.py <track> <step>` of the selected step, every flag has to be a flag of that step and every value is validated like the form's values. Anything else is refused with a message.
- **LAYERS** has eight steps; dry run is on by default where the command has one. Only `reset-table` asks you to type something (the table name).

| Step | What it does |
|---|---|
| `migrate` | creates or updates the control tables of one or all layers |
| `init-manifests` | drafts the table and object lists in `manifest/`; optional, the first chain creates missing lists itself |
| `scan-models` | drafts the tables the data models read and write |
| `accept-drafts` | adds the reviewed drafts to the lists |
| `sync-manifests` | lists what is in a database but not in its list |
| `schema-obj` | repair tool, normally not needed: Oracle step 7 and the chain create the views and sequences. Use it for one missing view (`schema.name` in Objects), to bring back a view an FE file dropped, or for a layer you build by hand |
| `cleanup-stage` | drops leftover staging tables after a failed or killed load or promote |
| `reset-table` | empties a table and its log entries, see the end of this page |

**Jobs & Logs** (Admins)

- The button at the bottom right is on **every page except the Dashboard** and shows how many jobs run. It opens one large window over the page: the jobs on the left, the log of the chosen job on the right. The page behind it does not change.
- **A new job never opens the window.** The message *1 new job was added* appears above the button for 3 seconds; a click on it opens the window with the log of that job. This also works for jobs started on the command line in the same folder.
- **When a job ends,** *Job finished*, *Job stopped* or *Job failed* appears with its name and run time, also on the Dashboard. *Job failed* stays until you click it; the others go after 3 seconds.
- The job list has a search (name, status, command), the filters All, Running, Failed and Finished, and a stop button for running jobs. On the Dashboard, a click on *Active jobs* opens the same window.
- **Stop** opens a window that says what stays and what is undone. *Also end its work in the database* (`--kill-db`) is on: without it a long statement can keep running there.
- Click a job to see its log; hold the mouse over a job to see the command that was started. The log shows the **latest 1,500 lines**. *Follow the end* adds the new lines as they come. **Show full log** switches it off and loads everything; above 20 MB it offers the download instead. Switch *Follow the end* on again to go back to the latest lines. The search shows only matching lines of what is on the page. **Download** (top right) always gets the complete log.
- Job names are `<TRACK>_<step no.>_<Step>[_<Layer>]_<epoch seconds>`, for example `ORACLE_04_Genddl_Bronze_1797860301`. Others: `LAYERS_AcceptDrafts_<ts>`, `ORACLE_RunAll_Silver_<ts>`, `PROMOTE_Bronze_Silver_<ts>`, `CHAIN_Silver_<ts>`, `PURGE_Bronze_<ts>`, `FE_Apply_Silver_<ts>` (FE files), `MODELS_Run_<ts>`.

**REPORTS** (both tracks, read-only): Excel and CSV reports are shown as a table, 2,000 rows at a time, with search and download; filter the list by track, layer and file name. DDL files, inputs and data model scripts are in the File Explorer.

**Tables never wrap.** Every cell is one line; a cut-off cell shows "…". Click it to read the full content in a small box (with *Copy*); Esc or a click elsewhere closes it. Wide tables scroll inside their card. **Every list has the same bar:** one search over the full width; below it the view, the layer, filters and the date on the left, pages, *Clear*, *CSV* and other buttons on the right. Pages with a list at the side (Table Explorer, Objects by schema & table) have their search above that list.

## Validate & Reconcile

- **The layers in a row.** Each layer shows how many checks are open in its last validation; the circle between two layers is their last reconcile: `=` equal, `!` warnings only, `≠` rows or keys missing or different, `?` never compared. Extra layers stand below, compared with gold.
- **Click a layer:** one sentence with the result, a tile per check (found and expected, problems first), and *What to do* with a button for each point. *Load…* and *Create…* open the step on the Pipelines page, they start nothing. Bronze is compared with the Oracle dump, the VSAM load matrix and the load history, the other layers with the layer before.
- **Click a circle:** the reconcile of the two layers with the tables that differ.
- *Validate* and *Reconcile* only read. *exact* counts every row instead of estimates and samples; that can take long.
- The page shows the last run over **all** tables. A run for single tables writes its Excel report, but does not change the page. For bronze, step 8 of the Oracle or VSAM track counts too.
- The tab **Reports** lists the Excel reports of validate and reconcile. A click opens one as a table; download from there.

## Loads & Monitor > Live Monitor

- **Layer copy** (only while a layer is copied): step, tables, rows, volume, speed and the estimated time left.
- **Oracle and VSAM track** cards: status, progress, files loaded / planned, rows committed, volume loaded / planned, average speed, runtime, estimated time left, daemon and PID. The estimated time left is the remaining volume divided by the volume loaded while the page is open; it needs a few minutes and is only an estimate.
- **Workers** (Admins): one row per busy worker with its file, the table and the time. A worker that has nothing to do is not shown. A big file has one block per batch: green = loaded, blue = loading now, grey = still to do. While the file is read, the number of batches is an estimate from the share that is read (*about 60*). A small file is loaded in one piece and gets a bar with the share that is read (Linux only). Beside the table stands the staging of the file: `cluster` (tables in `sweep_stage`), `temp` (temporary tables on the local disk of the server) or none (`--fast-bulk` into a table without keys); hold the mouse over it for the reason. *No progress for … min* appears after `SWEEP_STALL_WARN_MIN` minutes; the log then names the running query.
- Then the 10 newest completed loads. The header shows the server time and the last page refresh.
- RUNNING needs a job or a real Python load process; one that is not in the job list is labelled "not started from the UI".

## Background run, step status and times

- `python3 sweep_ui.py --bg` starts the UI detached from the terminal (add `--port` / `--host` / `--demo` as usual); `--status` and `--stop` manage it. PID: `settings/logs/sweep_ui.pid`, output: `settings/logs/sweep_ui.out`. Stopping the UI does not stop jobs.
- **On Windows** (for example to look at the demo): type `python` instead of `python3`, open `http://localhost:8000`. `--bg`, `--status` and `--stop` work the same.
- The ORACLE and VSAM step cards show **running / completed / failed** for bronze: the steps of both tracks always work on bronze (8.52), so there is no choice of a layer. The source is the job registry (jobs started from the UI or with `--bg`); commands run in a terminal without `--bg` are not shown. A dry run never marks a step completed.
- **×N on a step** is how many times it ran, from the same job registry: completed, failed, stopped and running runs (LAYERS tab: all layers together). Dry runs are listed in the tooltip but not counted; run-all adds one to each step it started. A red dot means that at least one run failed. Click it to see only those runs in *Jobs & Logs*. A `--bg` run that reuses a job name replaces the earlier entry, and the count starts again when `.sweep_bg_jobs.json` is deleted or not copied to a new folder.
- **Reset counters** (Admins, right end of the tab row) starts every ×N again, in all tabs and layers. Jobs, logs and step status are kept. Only runs started after the reset are counted. The reset time is in `.sweep_run_counters.json`; copy it together with `.sweep_bg_jobs.json` when you move to a new folder.
- **Refresh icons (↻)**: the one in the top bar fetches the whole page again, the one on a card only that card. Filters, tabs, typed text and open details stay; the tooltip shows the time of the last update. An environment file that is being edited is not reloaded, and refreshing never starts a job or a check.
- All times are shown in **IST**; log files are written in IST too.
- `--exclude-tables` takes `schema.table` or a bare `table` name.

## Dashboard and Objects Explorer

A main layer without tables says *empty, will be copied by the next chain*. Extra layers are listed in a table below the chain; one without data shows *not filled yet*. Click a card or a layer on the Dashboard to open its page; click a row of *Database objects* to open that tab of the Objects Explorer (Schemas, Tables and Partitions open Data Overview).

**Delta overview** (Admins): the deltas of bronze, how many came in on each of the last 14 days (IST), and for every layer how many tables are up to date or behind (counted as in Deltas & Rejects > DELTA REGISTRY). Click a day for its deltas, a layer that is behind for its tables, the red line for the tables with a missing number.

**Objects Explorer** lists the objects by type. What belongs to one table is in the Table Explorer, tab *Keys & objects*.

- Choose a type at the top; the list below has a search, the schema, the track, *All / Missing*, pages of 50 and CSV (Admins).
- **Layers** are columns: ✓ = there, red **missing**, – = not in this layer. A table that the table list of a layer leaves out (`manifest/<layer>_tables.csv`), for example a VSAM table that no data model reads, is not missing there: it has a –, with its keys and what needs it.
- **Click an object** for a window: what it does in one sentence, its layers and its SQL. For a missing object it says how it is created: a view or sequence by the next chain, a key or index by `load-obj` with its stage. In layers whose `objects` setting is `report` (diamond) SWEEP only reports views, functions and other schema objects; the owner of the layer creates them. Viewers see neither the SQL nor the step.
- **Table map** (in the window of an object): keys, unique constraints, checks and sequences are above the table, indexes, triggers and views below, parent tables on the left, child tables on the right. Click a linked table to go there. A dashed box is missing in a later layer, a pale box is not in the chosen layer.

How the numbers are made (from the PostgreSQL catalogs of each layer, read-only):

- `public`, the `sweep_*` schemas and objects of extensions are left out.
- A partitioned table counts once; its partitions have their own row. Keys, indexes and triggers that partitions inherit are not counted again.
- UK / AK are the unique constraints. Indexes are those that do not belong to a primary or unique key.
- **missing** (red) = an earlier layer has the object and this one should have it too. **–** = not in this layer or an earlier one, or the table list leaves its table out. **?** = the layer could not be read.
- **Track** follows the table (layer manifests, then the load history); views follow the tables they read and can be in both. Functions, procedures, types and sequences without a table count as Oracle. Objects on tables made by data models or FE scripts have no track (filter *none*).
- The list is kept for 5 minutes (1 minute when a layer could not be read). The refresh icon reads it again.

## File Explorer

Two tabs, for Admins only. **PROJECT FILES:**

- **Admin only.** The start page shows the main folders sorted by name, the Trash last: `track_oracle` and `track_vsam` inputs and outputs, `manifest`, `fe_ddl`, `data_models` and `docs` of the repository folder. The search there looks in all folders. In a folder, choose *Cards* or *List* (remembered); ⋯ on a file holds Open, Download and Delete. `docs` is read-only (view and download). Other folders cannot be reached. Hidden files and links are not listed and never followed. Reports are in the REPORTS tab of Pipelines.
- **Select** files and folders with the tick boxes (Shift + click selects a range). **Download**: one file as it is, several files or a folder as one zip. **Delete** (red) moves everything to the Trash.
- **Upload** opens a small menu: *Files…* or *Folder…*. Both can also be dropped on the page, together if you like: up to 500 files at a time, 2 GB each, 200 MB of the disk stay free. Only the types listed at the bottom are accepted. A file appears in the folder only when it has arrived completely.
- **Main folders** cannot be deleted. Folders that the steps expect (`copybooks`, `pre_load`, `post_load`, `oracle_metadata`, `objects`, `gen_ddl`, `approvals`, and `analysis`, `config`, `lineage` of the data models) are emptied, not removed.
- **Markdown files** open as a formatted page: contents on the left, copy button on code blocks, links between documents open here. *Text* shows the file as it is. HTML inside a file is shown as text and never run.
- **All files** open with the first 2,000 rows; **Load next 2,000 rows** is below them, **Show full file** loads everything. The search looks in the rows on the page (large CSV files: in the whole file, press Enter). Above 20 MB a file is shown in parts; for the full file and for changes it offers the download. *Download* is at the top right.
- **CSV and Excel files** open as a table, Excel sheets as tabs. A click on a column name sorts (only on the page, the file keeps its order). *Text* shows a CSV file as it is.
- **Edit** (all files of the folders except `docs`; reports and logs are read-only):
  - **Text, SQL and Python files:** type in the text like in an editor; Ctrl + Z / Y = undo / redo, Ctrl + S = save, Tab = indent. The search jumps from match to match (Enter / Shift + Enter). Changed rows are marked. The encoding and the line ends of the file stay as they are.
  - **Tables:** click a cell; Enter = next row, Tab = next cell, Shift + Enter = new line in the cell, Esc = cancel. Rows can be added and deleted. *Undo* takes back one change after the other. Column names cannot be changed.
  - **Excel:** only the changed cells are written new, all formats, formulas, charts and other sheets stay as they are. A number stays a number and a date a date (type `2026-12-31`). Cells with a formula and the covered cells of a merged cell cannot be changed; Excel calculates the formulas again when it opens the file. Rows cannot be deleted when formulas, charts, merged cells, links or a table would point to the wrong rows. Signed files and protected sheets are only shown.
  - **Save** writes only the changed rows new, all others stay byte for byte. The version before goes to the Trash (*replaced*). The audit log records who changed which file, not the content.
  - A save is refused while a job is running, when the file was changed after you opened it, or when a table or object list in `manifest` has a mistake (unknown mode, duplicate table, missing name); the message names the row.
  - A **Python file with a syntax error** is only saved after a second question that names the line.
  - `.csv.gz` and `.xls` are download only.
  - The next run of a step can overwrite a file in an `outputs` folder.
- **`manifest`:** the steps read these lists from the next run on. They are your own files: commit the ones you want to keep.
- **Trash:** `.sweep_trash/` in the repository folder (not in git). It uses disk space until it is emptied. Restoring a *replaced* file swaps it with the current one; restoring a deleted file never overwrites a newer file.
- **Running jobs:** uploads, deletes and restores are refused while a job of the job list is running. Steps started by hand in a terminal are not seen.
- **Data model scripts are programs.** A Python file uploaded to or changed in `data_models` runs on the server when the model is run, so an Admin login is as powerful as a login on the host. Use HTTPS and keep the number of Admins small.
- `fe_ddl` and `data_models` are in git: commit the files you want to keep, or the next `git pull` can stop with a conflict. Deleting an FE file does not undo it in a database.
- With `--demo` the page works on sample files in a temporary folder (5 MB per file).

**S3 BUCKET** shows the files below `ORACLE_S3_BUCKET` and `VSAM_S3_BUCKET` of the settings file, and nothing else. It is read only: no upload, no delete.

- **Status** of a file: *loaded*, *changed since the load* (date, ETag or size differ, the next load takes it again), *last load failed* (with the reason in the window of the file), *not loaded yet*, or *not a load file*. The table comes from the load log, or for a new Oracle file from the last inventory.
- The list is read once and kept for 5 minutes; ↻ reads it again. The first 50,000 files are listed. The search looks in the folder and everything below it.
- **Click a file** for its first 5 and last 5 rows. SWEEP has to read a `.gz` file completely to find its last rows: up to 200 MB it does so by itself, for a larger file there is a button. At most two files are read to their end at the same time.
- These are real values of the source. Only Admins see them, and the audit log records who opened which file, never the values.
- The page uses the same access to AWS as the loads (`s3:ListBucket` and `s3:GetObject`).

## Reload rejected rows and reset a table

* **Reload rejected rows** (Deltas & Rejects > Rejects). SWEEP keeps every rejected row in a list in bronze (`sweep_ctl.load_rejects`). The reload takes rows from that list, not from S3, and checks them like a normal load: rows that pass go into bronze and leave the list (the next promote carries them on), the others stay. Fix the cause first.
  The window lists the reasons with a switch each and the number of rows; reasons that can never be loaded again have no switch. A row that broke several rules counts under each reason and is loaded again as a whole. On the Rejects page every table of bronze has a *Reload…* button; the one in the window of a reason reloads only that reason. It is not a step of the Pipelines page.
* **Table Explorer > Reset table.** The window shows for each layer the rows and log entries that would be deleted, tables that point to this one with a foreign key (they can only be emptied together, so you switch them on too), the files that would be loaded again, and what happens in plain words. Type the table name to confirm; the server checks it too. **Dry run** writes the same check into the job log.
* **Pipelines > LAYERS > `reset-table`** is the same command as a form, for one table without linked tables; it starts with the dry run on.
* Diamond can only be reset from the command line, and nothing is reset while a load or promote started from the UI is running.
