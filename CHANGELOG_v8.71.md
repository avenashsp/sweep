# Changelog

All notable changes to the **SWEEP Unified Data Migration Framework** (Oracle & VSAM to AWS RDS Aurora PostgreSQL) will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

**Maintenance rule:** every change set gets its own version heading. The **newest release is always at the top**; older releases keep their text unchanged below it. Version numbers only increase (`MAJOR.MINOR.PATCH`). The **file name carries the current version** (`CHANGELOG_v<MAJOR.MINOR.PATCH>.md`); when a new release is added, rename the file to the new version (`git mv CHANGELOG_v5.4.0.md CHANGELOG_v6.0.0.md`) and update the links in `README.md` and `docs/project_overview.md`.

---

## [8.71] - 2026-12-31

Schedules: loads, chains and other commands start at a set time.

**Update:** run `python3 sweep.py schedule setup` once on the server and add the two lines it prints to `crontab -e`. Without them schedules start only while the web UI runs. No `migrate` is needed.

### Added
- **Page Schedules** (Admins) with Day, Week and History, and **Schedule…** next to the Run buttons of the other pages. Start once, weekly, monthly or after another schedule, each with its own time zone.
- **Several steps in order,** for example file 1 and then file 2. A failed step is tried again. A schedule waits while another job writes tables.
- **Restart of the server:** an interrupted step starts again. A missed start is made up for (default up to 4 hours late), later it is skipped and shown.
- **Server maintenance** is entered when it is announced, and all schedules can be paused.
- **Diamond waits for an approval** (typed `CONFIRM PROMOTE`). Until then the run stops at gold.
- **FE files are released for scheduled runs:** a schedule applies only released files. Applying by hand is as before.
- `python3 sweep.py schedule` (list, history, run, on, off, pause, resume, approve, decline, tick, setup), `chain --from LAYER`, `chain --released-fe`, `fe-ddl release`, `fe-ddl apply --released`.

### Changed
- When a job already writes tables, the web UI asks before it starts another one.
- Reset table also waits for a running `fe-ddl apply`, `apply-ddl` and `migrate`.

### Fixed
- **A job that was killed, for example by a restart of the server, is shown as INTERRUPTED.** Before, it was shown as FINISHED when its log had no error.

## [8.70] - 2026-12-31

Web UI: a calmer light theme, Settings in the user menu, new icons, all layers side by side in Data Overview.

**Update:** nothing to do.

### Changed
- **Light theme:** grey instead of white. Text and status colours are a little darker, so they stay easy to read. The dark theme is as before.
- **User menu** opens with a click, no longer when the mouse is over it. It has an arrow and an icon for each entry. **Settings** (Admins) moved from the sidebar into this menu.
- **Sidebar:** new icons for all pages, and the open page is blue.
- **Data Overview** shows tables, rows and size of every layer side by side, one line for each schema and each table. The layer cards only show the totals. Sorted by name, or by size.
- **Settings > ABOUT:** a bigger card that also explains the steps and the layers.

## [8.69] - 2026-12-31

Web UI: the files of the S3 bucket, a Query Tracker, a new Data Overview, the version on every page.

**Update:** nothing to do.

### Added
- **File Explorer > S3 BUCKET** (Admins, read only): the files of the Oracle and VSAM folders of the settings file with size, date, table and status (loaded, changed since the load, last load failed, not loaded yet). A click shows the first 5 and the last 5 rows of a file; the audit log records who opened which file.
- **Settings > QUERY TRACKER:** the changes of the structure of a database (`ddl_history`) by day, with the full SQL and the history of each object.
- **Loads & Monitor > OBJECT LOG:** the objects that SWEEP created in a layer, with the errors.
- **Settings > ABOUT.** The version is also on the login page and in the menu.

### Changed
- **Data Overview** is one list: a card for each layer, the schemas, and below an open schema its tables.
- **Objects Explorer** has one view, by object type. Links to a table open the Table Explorer, tab *Keys & objects*; for Viewers they show the objects of that table in the list.

### Removed
- **Data Overview > Control tables.** Its tables have their own pages. The list of SWEEP's own migrations (`schema_version`) is only in the database.

## [8.68] - 2026-12-31

### Fixed
- **Oracle Step 08 no longer reports a false row count difference after day 2.** It compared the table with the sum of the rows of all files, so a row that day 2 updates was counted twice and looked like a missing row. The expected number now comes from the load history (rows before + inserted rows). Rows that are really missing or extra are reported as before, with the right number.

### Added
- Column `expected_rows` in the sheet `Row_Count_Audit`.

## [8.67] - 2026-12-31

One rule for the audit columns in every table and every layer: `createdby` and `createddate` are `NOT NULL` and always filled, the other four are nullable. It replaces the rule of 8.64 (all six nullable).

**Update:** run `python3 sweep.py migrate --all-layers` once when the databases already have tables. Then run `gen-ddl` again if step 4 wrote its DDL files with an earlier version (`run-all` does it).

### Changed
- **`createdby` and `createddate` are `NOT NULL`,** also when the column is nullable in Oracle, in an FE file or in a data model. After an FE file or a model SWEEP fills empty values and sets the rule, in silver, gold, diamond and the extra layers.
- **Promote fills an empty `createdby` or `createddate`** (database user, time of the promote). The row is not rejected.
- `modifiedby`, `modifieddate`, `createdby_m` and `createddate_m` stay nullable, also when the source has them as `NOT NULL`. SWEEP fills them on every load as before.
- `migrate` brings existing tables to this rule. Only tables made with 8.64 to 8.66 are read once and are locked for that time.

## [8.66] - 2026-12-31

Every load and every promote is stored with its real start and end, and the pages show for each layer its own times.

**Update:** on databases that exist already run `python3 sweep.py migrate --all-layers` once (migration 12). Entries of earlier versions stay without a time.

### Added
- **`load_history` and `promote_log` hold the real start and end** of every load attempt and every promote, failed ones too. Before, `load_history` had no start, and both times of `promote_log` were the same.
- **`layer_identity.copied_seconds`:** how long the day 1 copy of a layer took. Empty when the copy was interrupted and went on later.

### Changed (web UI)
- **Load Log > Files** always shows bronze, without a layer filter: only bronze loads files from S3.
- **Load Log > All attempts** of silver, gold, diamond and the extra layers: one line for the day 1 copy (from which layer, when, how long, tables and rows) and below it only the promotes of that layer. The entries of the source layer that came with the copy are not shown there.
- **Load Time** of these layers shows their own promote times, by table or schema. Before, it showed the load times of bronze that came with the copy.
- **Slowest files:** the file name only.

### Fixed
- The time of an attempt was always empty in *All attempts* and in the Table Explorer.
- **Files refused before the load starts are in `load_history` as `FAILED` with the reason,** for example a file with a column the table does not have, a missing table or key, or a VSAM file that cannot be prepared. Before, they were only in the log and the Excel report. A dry run still writes nothing.

## [8.65] - 2026-12-31

`vsam_load_log` holds loaded files only, and the validation finds VSAM files that failed. Smaller changes in the web UI.

**Update:** nothing to do. VSAM step 8 and `validate --layer bronze` can now fail where they passed before: that is a file that did not load.

### Fixed
- **VSAM step 8 (`validate`) counted a file whose load had failed as loaded** and could say PASS with a missing file. Only `SUCCESS` counts now. The report shows the file as `NOT_LOADED` with the error of its last attempt (new column `last_error` in `FileReconciliation`).
- A failed `--reload` no longer replaces the `SUCCESS` entry of a VSAM file whose rows are still in the table.

### Changed
- **`vsam_load_log` gets an entry only when a file is loaded,** like `oracle_load_log`. Failed attempts are in `load_history`, as before. A VSAM load removes `FAILED` entries of earlier versions when it starts.
- After a failed `--reload` of an unchanged VSAM file, a normal run skips the file, because its old rows are still there (Oracle always did). Use `--reload` again to repeat it.

### Changed (web UI)
- **Live Monitor > Workers:** the staging of each file, cluster, temp or none. The reason is in the text at the mouse.
- **Load Log > Files and Load Time** show loaded files only; their status filter is gone, and the column *Failed* of Load Time.
- **Load Log > All attempts:** the source filter is gone. *Source* names S3 or the layer before, *File / Delta* what a promote applied (*delta 8*, *whole table*).
- **Data Models > Models:** no search bar.
- **Tables:** no lens at the mouse any more. Beside a file name nothing opens; other cut-off texts open with a click as before.

## [8.64] - 2026-12-30

The six audit columns are nullable in every layer. Web UI: a new Validate & Reconcile page, what every worker loads right now, and more about one table. The pages say what is wrong in one sentence.

**Update:** run `python3 sweep.py migrate --all-layers` once when the databases already have tables. DDL files that step 4 wrote before this version still have the old rule: run `gen-ddl` again (`run-all` does it). The numbers of Validate & Reconcile and the batches of the workers appear for runs that start with this version.

### Changed
- **`createdby`, `createddate`, `modifiedby` and `modifieddate` are no longer `NOT NULL`** (the two `_m` columns were nullable already). SWEEP still fills them on every load, so the audit data stays complete.
- **`NOT NULL` in the source is not taken over,** neither from the Oracle dump nor from an FE file or a data model. Values are never changed. Only a column of the primary key stays `NOT NULL`.
- A row with an empty `modifiedby` is no longer rejected (`NOT_NULL`) by promote.
- The audit columns of a table are filled once, when it gets its audit trigger; a later FE file or model does not read the table again.

### Added
- `migrate` takes `NOT NULL` off the audit columns of existing tables. It changes no row, and names tables that are in use.

### Added (web UI)
- **Validate & Reconcile has a new look.** The layers stand in a row, each with the result of its last validation; the circle between two layers is their last reconcile. A click shows one sentence with the result, the checks with expected and found numbers, and a list *What to do* with buttons. Tabs **Validation** and **Reports**, the second one with all Excel reports of validate and reconcile (the old list on this page looked into a wrong folder and stayed empty).
- **Loads & Monitor > Live Monitor: card Workers.** One row per busy worker: file, table, time, and one block per batch (loaded, loading now, still to do), or a bar with the share that is read for a file that is loaded in one piece. The number of batches is an estimate (*about 60*) while the file is read. A worker without progress for `SWEEP_STALL_WARN_MIN` minutes is marked.
- **Pipelines:** every step shows when it last ran. Below the steps one line says that the chosen step is running, was stopped or failed, with the first error. Below the options: what the step reads and creates, and the numbers of its last run with Excel report and log.
- **Table Explorer:** tabs *Keys & objects* (with *Create missing objects…* for one table) and *Partitions*, source type and default of every column, filter *No key*.
- **Stop window:** says what stays and what is undone before a job is stopped, with the switch *Also end its work in the database* (`--kill-db`, on by default).

### Changed (web UI)
- **Table Explorer** is one card with a simple switch for the layers. Tab order: Columns, Keys & objects, Partitions, Loads. *Count exactly* is now **Get Exact Count**. The tab *Rejected rows* is gone; the number opens Deltas & Rejects.
- **S3 file names on all pages:** black (white in dark mode), blue with the hand on hover. A click copies the full S3 path and says so.
- No underlined links.
- *Rows per second* and *Active workers* are gone from the Live Monitor.

### Added (engine)
- `engine/pipeline/sweep_heartbeat.py`: both loaders keep batches and read progress in `active_workers.json`. Two loads of the same track at the same time no longer overwrite each other's entries. It only reads `/proc` (Linux) and can never stop a load.
- `engine/checks/sweep_results.py`: `validate` and `layers reconcile` save their numbers as `validate_last_*.json` / `reconcile_last_*.json` beside the Excel reports. Runs for single tables are not saved. `layers_reconcile_last.json` of older versions is still read, no longer written.

## [8.63] - 2026-12-30

Web UI: one bar for every list, a message when a job ends, and a login to try in the demo.

**Update:** nothing to do.

### Added (web UI)
- **A message when a job ends:** *Job finished*, *Job failed* or *Job stopped* with the name and the run time, on every page. A click opens the log. *Job failed* stays until it is clicked.
- **Demo: login, logout and change of password can be tried.** *Log out* shows the login page with three pretended users: `admin`, `viewer` and `new.user` (first login with a temporary password). It happens only in the browser and nothing is saved. *Preview as Viewer* is gone from the menu; log in as `viewer` instead.

### Changed (web UI)
- **Every list has the same bar:** one search over the full width; below it the view, the layer, filters and the date on the left, pages and buttons on the right.
- **Fewer filters:** the text boxes for schema, table, reason, step and other columns are gone, the search covers them. So are the dropdowns for the schema (Data Overview, Objects Explorer) and for origin, full copy and purged (Delta Registry; they stay columns). Status matrix and column mapping have no search box of their own any more.
- **Date** is one dropdown: today, last 7 days, last 30 days, or choose dates.
- **Dashboard:** larger text in the four cards of the medallion chain.
- **FE Files is simpler.** The card at the top is gone. One switch chooses the layer for the whole page: on the left all files with their status in this layer, on the right the chosen file. Extra layers are in the same switch.
  - Failed statements and counts are shown for every layer, before only for the first one with an error.
  - **Dry Run** replaces *Check pending* and works on the chosen layer. The window of *Apply* has no second dry run button.
  - *Apply this file again* starts with only the chosen layer ticked.
- Messages disappear after 3 seconds (before 6 or 9). Errors stay 6 seconds.

### Fixed (web UI)
- **Demo:** the numbers of tables and objects could be too low until a restart, when several pages asked at the same moment after the start.

## [8.62] - 2026-12-30

Which tables only get inserts is a setting now, no longer a name in the code.

**Update:** nothing to do. Without the setting, `brokeraccountdetail` is loaded exactly as before.

### Added
- **`SWEEP_INSERT_ONLY_TABLES`** (default `brokeraccountdetail`), in the settings file and in Settings > ENVIRONMENT: the Oracle tables that only get new rows. `table` counts in every schema, `schema.table` in one. They are loaded and promoted like `brokeraccountdetail`: inserts in committed batches, never an update; a row whose key exists is rejected as `DUPLICATE_KEY`.
- **Checks:** the Pre-Flight Check and the load log warn about a name that is not in the Oracle dump, a table without a key in Oracle, a table that a data model fills too, and an empty list. Warnings stop nothing.
- After a load, a warning when 1 percent or more of the rows have a key that exists: the file was loaded before, or the table gets changed rows and does not belong in the list.
- The Table Explorer shows the tag *inserts only*.

### Changed
- A listed table that has no key in Oracle is replaced by each delivery, like every other table without a key.

## [8.61] - 2026-12-30

`bcs.bank` is filled by Oracle and by the data model DM02. What DM02 changes on day 2 now reaches gold and diamond.

**Update:** nothing to do. DM02 may run once more after the update.

### Fixed
- **What a data model changes in a table that a load fills too stayed in silver.** After the deltas, a promote now compares the columns the model fills and brings over what differs. The other columns, and rows the application added or deleted, are not touched. `promote --dry-run` counts these rows too.
- **A new bank from Oracle did not start DM02**, so its mnemonic stayed empty. A model now also runs when a load brought new rows into its output table.

### Added
- `output_columns` in the `SWEEP_MODEL` header: the columns a model fills in a table that a load fills too. DM02 has it. Without it, promote warns that the changes of the model stay in silver.

### Changed (web UI)
- **Live Monitor is now Loads & Monitor,** with the tabs *Live Monitor* (opens first), *Load Log*, *Load Time* and *Runs*. The page remembers the last tab until the browser is reloaded.
- **Loads & Deltas is now Deltas & Rejects,** with the tabs *Delta Registry* and *Rejects*.
- The cards of the Dashboard open the matching tab. For Viewers the page *Load Times* is gone; they have *Live Monitor* and *Load Time* in Loads & Monitor.

## [8.60] - 2026-12-29

Web UI: the demo uses the real schema and table names, and the lists of Loads & Deltas have more room.

**Update:** nothing to do.

### Added (web UI)
- **Demo: a started job appears in Jobs & Logs,** with a real job name such as `ORACLE_06_Loaddata_Bronze_1798531200`. It runs for 20 seconds, then it is finished, so the message *1 new job was added* and the run counters can be tried. *Stop* works too. Nothing is executed, and these jobs are gone after a restart.
- The message of a new job has an arrow that points to the Jobs & Logs button.
- The search of a list also finds `schema.table`, for example `bss01104.investoraccount`.

### Changed (web UI)
- **Demo: real names everywhere.** Schemas and tables are the ones of the Oracle, VSAM and data model lists of the project (1,649 tables in 22 schemas; the outputs of the data models are not Oracle tables). S3 files, run ids, jobs, logs, reports and DDL files have the formats SWEEP writes. Columns, row counts, dates and values are made up.
- **Load Log and Load Time:** the boxes *Schema*, *Table* and *File* are gone; the search finds all three. The search has its own row over the full width, and the lists, dates and paging fill the row below it. The other lists with this bar (all attempts, all deltas, runs, control tables) look the same.
- **Table lineage** shows long table names in full, in smaller letters. Before, they were cut and ran over the edge of the box.
- A click on a failed table on the Dashboard opens the load attempts with the table in the search box.
- A Viewer's search in Load Time finds schemas as well as tables.
- **Jobs & Logs:** the red *+1 new* on the button and the tag *new* in the job list are gone. The message *1 new job was added* is enough.
- **Short messages** such as *Stop requested* appear at the bottom right, above the Jobs & Logs button, in the colours of the new-job message: dark in the light theme, light in the dark theme. Several messages stack instead of covering each other, and errors have a red ⚠. Before, they were at the top and could cover the user menu.

### Fixed (web UI)
- **Objects Explorer and Data Overview: "missing" means a real gap.** Tables that the table list of a layer leaves out (`manifest/<layer>_tables.csv`), for example VSAM tables that no data model reads, were shown as missing in silver, gold and diamond, with their keys. They have a "–" there now, and so have the views and foreign keys that need them. The page of a table in the Objects Explorer says *not planned for* these layers, and the filters for missing tables leave them out. A layer without a table list is shown as before.
- A time could be shown as `13m 60s`; it is `14m 00s` now.

## [8.58] - 2026-12-29

Web UI: more room for logs, and all files of the File Explorer can be edited in the browser.

**Update:** nothing to do.

### Added (web UI)
- **File Explorer: Edit for text, SQL, Python and Excel files,** before only for CSV files. Up to 20 MB, always the whole file.
  - Text files have an editor with row numbers, undo, and a search that jumps from match to match. Encoding and line ends stay as they are.
  - In Excel files only the changed cells are written; formats, formulas, charts and other sheets stay. Cells with a formula cannot be changed.
  - As before for CSV files: the version before goes to the Trash, and a save is refused while a job is running or when somebody else changed the file.
  - A Python file with a syntax error is only saved after a second question that names the line.
- **Excel files look like CSV files:** a table with search and sorting, the sheets as tabs. Dates are shown as dates, before as numbers.

### Changed (web UI)
- **Jobs & Logs:** the log has nearly the whole window. The job list is smaller, but wide enough for the full names of the jobs; above the log are only the search, *Follow the end* and **Show full log**, and **Download** is at the top right. The command of a job is shown when you hold the mouse over it.
- The log shows the **latest 1,500 lines**. *Show full log* switches *Follow the end* off and loads everything, above 20 MB it offers the download. *Earlier* is gone.
- **File windows** (File Explorer, Reports) open with the first 2,000 rows, with *Load next 2,000 rows* and *Show full file*. Files open at their first row, before at the end. The window is larger, *Download* is at the top right, and file names are shown as they are written.
- CSV files can be edited up to 20 MB (before 10 MB).
- **Thin scrollbars** on every page, in every window, card and drop-down list: a grey line of 2 px that becomes 5 px wide under the mouse. While a window is open, the page behind it shows no scrollbar.

### Fixed (web UI)
- **Wide tables in a window** (CSV and Excel files, rejected rows) can be scrolled sideways at any place, and their header row stays on top. Before, the sideways scrollbar was below the last row.

## [8.57] - 2026-12-29

Web UI: a fast Jobs & Logs window, and animations that also run on remote desktops.

**Update:** nothing to do.

### Fixed (web UI)
- **The Jobs & Logs window no longer gets stuck.** It opened the last 1 MB of a log and built all of it again every 3 seconds, also without new lines. Now it opens the last 200 KB, adds only the new lines and draws only what is visible. On a computer 6 times slower than normal the page was blocked for 3.8 of 12 seconds, now for none. The windows for text files use the same viewer.
- **The green fade of a running step, the dotted line in Promote & Chain and the loading symbols run on every computer.** They stood still when Windows (or a remote desktop) tells the browser to show no animations.

### Added (web UI)
- **Turn off Animation / Turn on Animation** in the user menu, for slow remote desktops. The choice is remembered in the browser.

### Changed (web UI)
- The animations show only a few pictures per second. Without a graphics card a page with a running job needs 8 to 9% of a processor core instead of 23 to 29%.
- The sidebar opens and closes at once, without the motion.
- **Log viewer:** *Earlier* keeps the place where you read and switches *follow the end* off. *Whole file* asks first above 20 MB. While it follows a long run, only the last 1 to 2 MB stay on the page; *Earlier* and *Whole file* read the rest again, so there is still no line limit.

## [8.56] - 2026-12-29

Web UI: jobs and logs from every page, a new FE Files page, a new order of the sidebar.

**Update:** nothing to do.

### Added
- **Jobs & Logs button** at the bottom right of every page except the Dashboard (Admins). It shows how many jobs run and opens one large window with all jobs on the left and the log of the chosen job on the right, with the command that was started.
- **"1 new job was added"** next to the button when a job starts, also from the command line. The window never opens by itself.
- **FE Files > CHANGES**: what a file changed in the structure of each layer. **SQL FILE** has line numbers and marks the failed lines; *Show in the file* jumps to them.

### Changed
- **The tab JOBS & LOGS of the Pipelines page is gone.** After a step is started the page stays where it is. The ×N counters and *Active jobs* on the Dashboard open the window.
- **FE Files** has all files on the left (*Needs attention*, *Waiting*, *Finished*) and the chosen file on the right. The buttons are called *Apply N files* in every layer.
- **Sidebar order:** Dashboard, Pipelines, Promote & Purge, FE Files, Data Models, Live Monitor, Loads & Deltas, Table Explorer, Objects Explorer, Data Overview, Validate & Reconcile, File Explorer, Settings.
- Short messages appear at the top right, so they do not cover the button.
- **One word for FE files: apply.** `fe-ddl apply --layer gold` replaces `fe-ddl promote --from silver --to gold`; *promote* now only means moving rows. The old command still works.
- `fe-ddl apply` in gold, diamond and extra layers takes only what the layer before has done and names the files that wait for it. Before, it also ran files and failed statements that silver did not have.
- FE jobs are named `FE_Apply_<Layer>_<ts>` (before: `FWD_Apply_…` and `FWD_Promote_…`).

## [8.55] - 2026-12-28

Fewer steps on day 1: views, sequences and table lists are created by themselves.

**Update:** nothing to do.

### Changed
- **Oracle step 7 (`load-obj`) also creates the views and sequences** of the Oracle dump at its end. Before, step 8 reported every view as missing, because `schema-obj` had to run after it. With `--tables` the views are left out; `--stage views` creates only them. A view that cannot be created is a warning, and step 8 names it.
- **`chain` creates the table lists when there are none** (`init-manifests` and `accept-drafts` in one). `chain --dry-run` shows the numbers and the VSAM tables that stay in bronze. Existing lists stay as they are. `layers copy` into a main layer does the same.
- **A track that is loaded after the lists were made** is no longer left out: the bronze list only leaves out rows with `enabled=false`, and `chain` adds the missing tables to the lists.
- **New and changed views and new sequences** of a later dump are created in every layer by `chain`, also from a small file with only views.
- A view that an FE file dropped or changed is left alone. Before, the next chain created a dropped view again.
- Step 8 no longer counts materialized views (not translated) and views with `enabled=false` as missing.
- `layers schema-obj` is now a repair tool; its description in the LAYERS tab says when to use it.

### Changed (web UI)
- **Objects Explorer:** for a missing view it says that the next chain creates it, or why it is not created.
- **Promote & Purge:** a note when the table lists do not exist yet.
- **Settings > ENVIRONMENT:** a warning before the first change of a visit, because the settings affect all users, databases and S3 buckets. The tab shows *EDITING UNLOCKED* and locks again with **Lock** or when you leave it. The list of changes before a save is a window of its own, with a red warning for connection settings.

### Fixed
- `run-all --track all` stopped at Oracle step 5 without `--layer`.
- `oracle load-obj --stage views` was refused by the step.

## [8.54] - 2026-12-28

Day 1 and day 2 with one command: `chain` copies an empty layer and promotes the deltas into a layer that has data.

**Update:** nothing to do. Layers that have data already are promoted as before.

### Added
- **`chain` copies an empty layer.** Silver, gold and diamond no longer have to be built with `gen-ddl`, `apply-ddl`, `load-obj` and `promote`: the first `chain` copies the whole layer before them, with keys, indexes, foreign keys, views and the SWEEP history. Tables that the list of the layer does not enable are left out, for example the VSAM tables no data model reads. Building a layer by hand still works.
- **`layers copy` for the main layers:** bronze to silver, silver to gold, gold to diamond. Diamond with data is never overwritten, not even with `--replace`.
- **A copy that was stopped goes on** where it ended: run the same command again. This also holds for extra layers.
- **New tables after day 1:** put the new DDL dump (everything, or only the new tables) or the copybook into the inputs folder and run `chain`. It creates the new tables with keys and indexes in every layer, adds them to the table lists and loads them. New columns of the Oracle dump are added in every layer too.
- `chain` lists the files (inventory) itself; `--skip-inventory` uses the last list. A file that belongs to no known table is a warning.
- `chain --dry-run` also says which layers would be copied and which tables would be created.

### Changed
- **FE files that insert, update or delete rows run after the deltas** in gold and diamond, so they see the new rows. Before, the new rows of the day missed these changes in gold and diamond. Structure files and data files do not have to be separated: SWEEP reads every statement.
- A table that failed because an FE file had to create something first is promoted once more in the same run.
- **A table that a layer never got** (new, or enabled in its list later) is copied completely by the first promote. Before, `promote --full` was needed.
- A table or column that somebody dropped by hand in a later layer is named and not created again.
- The end of the `chain` log names the stages in plain words, with the failed tables and models.
- VSAM tables that are in the list of bronze but not of silver are no longer reported as a difference by `chain` and `layers check`.

### Changed (web UI)
- **Promote & Purge:** the arrows say *copy*, *promote N* or *up to date*; the graph shows the FE files; a list of new tables that the next chain creates; new card **Last run** with every stage of the last chain.
- **Dashboard:** an empty layer says that the next chain copies it.
- **Live Monitor:** card **Layer copy** with progress, speed and estimated time left.
- **Table Explorer:** new tables have the tag *new* and the filter *New*.

### Fixed
- An FE file was reported to change columns and constraints it did not touch when `table.column` has more than 63 characters; a dropped column with such a long name was not recognized by `promote`.
- `promote` copied no rows of an insert-only table without partitions when the whole table had to be copied (`promote --full`, first promote).

## [8.53] - 2026-12-28

FE files run statement by statement. The idea comes from the FE team's own loader (`fe_load.py`): with the 31 original files both give the same result.

**Update:** run `python3 sweep.py migrate --all-layers` once (migration 11). `fe-ddl apply` and `promote` also do it by themselves. Files applied by 8.52 or older do not run again.

### Changed
- **Every statement of an FE file is a transaction of its own.** `CREATE INDEX CONCURRENTLY` works without a pragma. After an error SWEEP goes on with the next statement and lists the failed ones at the end.
- **What exists already is skipped** (table, column, index, constraint, schema, function ...). **What needs a later file is tried again** after the last file, as long as a round solves at least one statement.
- **SWEEP remembers every statement** (`sweep_ctl.fe_ddl_statements`), by its text. A corrected file runs only its new, changed and failed statements; a changed file is no longer refused.
- **Files with failed statements move on to gold and diamond.** Statements that failed in silver wait there until they are corrected. For `chain` failed FE statements are a warning.
- A pragma that cannot be read, a psql command (`\set`), `BEGIN` / `COMMIT` or two files with the same number are a warning and no longer stop all files.
- `sweep:no-transaction` is no longer needed (still accepted).

### Added
- **`fe-ddl apply --file F --again`** runs every statement of a file again, for example a file that fills columns when its table received its first rows later.
- **Solutions:** every failed statement comes with what to do, for example the `UPDATE` that fills empty values, the line with the missing quote or semicolon, or the statement that has to be corrected first.
- **Excel report** after every `apply` and `promote`, and `fe-ddl report` for all layers: files, failed statements with solutions, skipped and all statements, changes.
- A run that was killed goes on where it ended, and what its last file changed is still recorded.

### Changed (web UI)
- **FE Files:** the cards show passed, skipped and failed statements; files with failed statements come first. A click lists the failed statements with lines, error and solution.
- Buttons **Run the N failed statements again**, **Run this file again…** (with a choice of layers) and **Excel report**.
- A file with new statements has the tag *changed* and waits again.
- **Data Overview > control tables:** new list *FE statements*.

### Fixed
- FE files with dots, blanks or hyphens in their name (`FE4_bcs.report_viewer_config.sql`) can be opened on the page FE Files.
- Texts such as `E'it\'s'`, nested comments, `COPY ... FROM stdin` with its rows, `BEGIN ATOMIC` functions and files saved with a BOM or as Windows text are read correctly.

## [8.52] - 2026-12-28

Fewer restrictions: SWEEP warns and goes on instead of stopping. Two things still stop it: a connected database that is not the database of the layer, and `layers copy` into a database that is not empty without `--replace`.

### Removed
- **Flags that only switched off a restriction:** `--allow-ddl`, `--allow-data`, `--ignore-pending-fe`, `--ignore-model-status`, `--skip-promote-check`, `--allow-diamond`, `--confirm` and `--force` of `fe-ddl`. Old scripts keep running: the flags are accepted and have no effect. `--force-truncate` (VSAM) stays, because it protects the rows of other companies.
- **`allow_ddl` in `sweep_layers.json`.** Every layer has the same rules now: no time limit for a statement (gold and diamond had 30 minutes), 30 s for a lock (before 5 s), and `schema-obj` creates the objects in diamond too. An old `allow_ddl` value is ignored.
- **Typed names on the command line** for `layers copy --replace` and `layers reset-table`. The web UI still asks.

### Changed
- **`--layer` is no longer needed for the Oracle and VSAM steps and `run-all`:** they work on bronze. `fe-ddl apply` works on silver without it.
- **`chain` does not stop at a failure.** A failed file, table, FE file or model stays open for the next run, everything else moves on. The last lines list every stage with `OK`, `WARNING` or `FAILED`; the exit code is 1 when a stage failed.
- **`promote`** names FE files that the target layer lacks, and models without a success on the current data, and goes on.
- **More rows in the target than in the source are a warning,** for example a row an FE file added. Only missing or different rows are an error. The same holds for `layers reconcile` (new status `EXTRA_ROWS`), for other indexes and for rows in a default partition.
- **`promote_mode=replace` works in every layer.** A model output table without a primary key is replaced as a whole instead of skipped.
- **FE files:** files that change rows are applied like all others. The compatibility check warns (`WARN`) and no longer blocks a file. The limit of one hour per file is gone.
- **FE files that drop or rename columns, or drop tables, need no pragma any more:** `promote` reads what the file did, also when a column was renamed twice.
- **Data models:** pending FE files, pending deltas, missing output tables, output tables without a primary key, a missing result line and a missing DDL capture trigger are warnings. Only a model whose input table does not exist is not run.
- **Data models wait only for the models whose tables they read:** DM04 and DM05 for DM03, DM06 for DM03 to DM05, DM07 and DM08 for DM02, DM09 for DM08. Before, each model waited for the one before it, so one failure stopped all later ones.

### Changed (web UI)
- **Pipelines, ORACLE and VSAM tabs** always work on bronze: the choice of a layer and the switch *Allow DDL* are gone. The LAYERS tab keeps its choice.
- **FE Files:** no switch for data statements. Applying files that change rows in diamond asks for the typed confirmation.
- **Data Models:** the run order shows the real dependencies, models that belong together stand in one line, models that wait for no other are below. A note lists the open points (*The models run anyway*).
- **Validate & Reconcile:** the card *Last reconcile* shows the result of the last comparison and the tables that differ.
- **Settings > Layer profiles** without the column *DDL*. **Confirmation windows** show the command that will run.

### Fixed
- The compatibility check of FE files now also reads names in quotes (`ALTER TABLE "bcs"."bank" ...`).

## [8.51] - 2026-12-27

### Added (web UI)
- **Dashboard: the card *Delta overview*,** below the medallion chain (Admins only). It shows the number of deltas and tables, the deltas of each of the last 14 days, and for every layer how many tables are up to date or behind. A click on a day opens its deltas, a click on a layer that is behind opens exactly those tables, a click on the red line the tables with a missing number.
- **FE Files: the switch *Allow data statements* (`--allow-data`)** for Check, Apply and Promote, also into extra layers. It is off by default. The buttons open a window with the files that are due in their order, the switch, the command and a **Dry run**.
- Files with data statements (INSERT, UPDATE, DELETE, COPY, TRUNCATE, MERGE) have the tag *data*, and the window says how many of them would be refused or would change rows.
- With the switch on, Promote into diamond or an extra layer asks for the typed `CONFIRM PROMOTE`, because the files can change rows there. The server checks it too. A dry run never asks.

### Changed (web UI)
- **Loads & Deltas > DELTA REGISTRY has a new look.** Cards on top count the deltas, the tables with a missing number and the tables where a layer is behind.
  - *By table*: one line per table with a bar for each of its last 12 deltas (the height shows the rows; full copies, purged deltas and missing numbers look different) and how far every layer is. Tables with a problem come first.
  - *By day*: the deltas of each day (IST), the biggest first.
  - Click a bar or a line for the details of the delta: rows, layers, files, run. *All deltas* is the list with all filters and CSV.
- **Loads & Deltas > REJECTS has a new look.** It opens with the number of rows that were not loaded, how many of them can be loaded again, and the reasons in plain words. Click a table to see its reasons with their counts; every table has its own **Reload…** button.
  - Click a reason to see **the rejected rows as they were saved**, with row number, one column per table column and the refused value in red; 50 rows per page, with a search. Click a row to see it column by column. *All rows* is the list with all filters and CSV.
  - These are real values of the source files: only Admins can open them, the audit log records who opened which table and reason (never the values), and the CSV has no values.

### Fixed (web UI)
- **Date filters are days in IST,** like the times on the pages. Before, the lists of Loads & Deltas cut the days by the clock of the database, so with a database in UTC the first 5½ hours of a day were counted to the day before.

## [8.50] - 2026-12-27

### Changed (web UI)
- **Settings > ENVIRONMENT has a new look.** A picture shows where the data comes from and where it goes: the S3 folders, the Aurora server and the database of each layer. Four cards below hold the other settings: Loading, VSAM files, Timeouts and retries, Promote and deltas.
  - Settings have readable names and values, for example *Rows per chunk: 1,000,000 rows*, or *no limit* instead of 0. The search finds both the readable name and the variable.
  - Click a box to change its settings in a window, with units, choices and the default value. A blue dot marks values that differ from the default; *Changed from default* shows only those.
  - The file, its order, the checks and the backups are the same as before. The question before a save now names the old and the new value (never of a password).
- **Data Models: the tabs are now MODELS, TABLE LINEAGE and COLUMN LINEAGE.**

## [8.49] - 2026-12-27

### Fixed (web UI)
- **Settings: the table of the layer profiles has its full width again.** Since 8.47 it had the layout of the layer line in the object window, because both used the same style name.

### Changed (web UI)
- **Settings: LAYER PROFILES and DATABASES are one tab, DATABASES,** with the card Databases first and Layer profiles second. The database name is only shown in the first card.
- **+ Add database** is only in Settings. *Promote & Purge > Extra layers* links there instead.
- Adding, removing or copying into a database asks to save or cancel unsaved changes of the layer profiles first.

## [8.48] - 2026-12-27

### Fixed (web UI)
- **The list of table and schema names is no longer cut off.** It shows 10 rows and opens above the field when there is no room below. It holds all matching names (up to 500, before 12) with their number at the bottom, and stays open when the page is scrolled.

### Changed (web UI)
- The user menu has a line **Switch to Light Mode** / **Switch to Dark Mode** instead of the dark mode switch.

## [8.47] - 2026-12-26

### Changed (web UI)
- **Objects Explorer: two simple views.**
  - **By schema & table** (opens first): schemas and tables on the left, with a search and a filter *Something missing*. A schema shows its counts and its tables; a table shows everything that belongs to it: keys, checks, indexes, triggers, sequences, views, and the tables that point to it. *Map* opens the table map.
  - **By object type**: the boxes per type, and one plain list with search, schema, track, All / Missing and CSV. The coloured map, the letters B S G D, the sort and the page size are gone.
  - Every layer is a column with its full name: ✓, **missing**, or – (not in this layer).
- The boxes always fill the width, in two rows. They move into more rows only when a number would not fit.

### Added (web UI)
- **One object in a window:** what it does in one plain sentence, the layers it is in, its SQL, and for a missing object which step creates it. Viewers see it without the SQL and the step.
- The Table Explorer shows at the right of its tabs which layer you are looking at (*showing bronze*).
- Tables without keys, indexes or other objects are listed in the Objects Explorer too.

## [8.46] - 2026-12-26

### Changed (web UI)
- **New Objects Explorer.** One tile per object type with its count and how many are missing, a map *Where is something missing?* (schema by layer, red = so many are missing, click to filter), and the list with the layers as dots. Click a row to read its SQL. Click a table name to open its **table map**: the table in the middle, its keys, checks, indexes, triggers and views around it, linked tables left and right.
- **Data Models: the run order as a line of circles**, coloured by the last result. Models above each other do not wait for each other. Click a circle to see in a window which tables the model reads and writes, why it failed or was skipped, and to run it. The tabs LINEAGE and COLUMN LINEAGE are unchanged.
- **FE Files is a board:** Waiting, In silver, In gold, In diamond, with the button for the next layer on each column. The state per layer, the error message and the SQL are below. A file that was changed after it was applied is marked.
- **New File Explorer without the folder tree:** a start page with the folders sorted by name and the Trash last, then the files as cards or as a list. The search on the start page looks in all folders. Selecting, uploading, downloading, editing and the Trash work as before.
- **Light mode is the default.** Everyone starts in light mode once; the choice in the user menu is remembered from then on.
- The loads of a table are labelled **inserts, updates, unchanged**. A click on **DCC | FDICSWEEP** opens the Dashboard.

### Added (web UI)
- **Add script…** (Data Models) checks a new data model script before it is saved: header, name, unknown models, circles, tables that the loads fill, and tables of other models it does not wait for.
- **Run a model** with its options (`--with-deps`, `--force`, `--full`; `--workers` for all due models). A new script in `data_models` appears in the run order by itself.
- The Data Models page says when `models run` would refuse to start, and why.

## [8.45] - 2026-12-26

### Changed (web UI)
- **New Table Explorer.** All tables grouped by schema (the old list ended at 200 without saying so), with search and quick filters: failed, with rejects, not promoted, never loaded. The chosen table is shown in every layer with its rows and how many deltas it is behind. Loads are a timeline with new, changed, unchanged and rejected rows; columns show type, key and nullability.
- **Rejected rows by reason** in the Table Explorer, with a hint how to fix each reason and the button to load them again. The reload window counts rows, not log entries.
- **New Reset window:** the rows and log entries that would be deleted in each layer, the files that would be loaded again, and what happens in plain words. You still type the table name.
- JOBS & LOGS shows the number of running jobs as **3⏳**. "pg_dump check" is in the Database group of the Pre-Flight Check.

### Added (web UI)
- **Tables linked by a foreign key can be reset together** from the Reset window. The server only accepts tables that really point to the chosen one.

## [8.44] - 2026-12-26

### Added (web UI)
- **The chain is a graph you can click** (Promote & Purge). Click a layer to stop there, click an arrow to run only that step, switch loading from S3 and the data models on or off. The arrows show how many deltas wait for the next layer, or that the step is running. The path, the command, Dry-run and Run are below the graph. Diamond still asks for `CONFIRM PROMOTE`.
- **First start without red errors.** While the control tables are missing, the pages say *not set up yet*, and the Dashboard offers **Create control tables…** (`migrate --all-layers`). Other database problems are still shown as errors.
- **Reload rejected rows: choose the reasons.** Each reason has a switch, none is on at the start unless the page is filtered by a reason. Reasons that can never be loaded again have no switch.
- The Capgemini spade is the icon of the browser tab.

### Changed
- **`sweep.py check` lists only the variables that the settings file sets** (also in the Pre-Flight Check window). Empty variables and defaults are not listed any more; all defaults are in `docs/flag_arguments.md`.
- Web UI: diamond is lavender, all extra layers have one colour (blue).
- Web UI, Pipelines: the flag is beside the name of an option, e.g. **Schemas** `(--schemas)`.

### Fixed (web UI)
- The calendar icon, drop-down lists and scroll bars follow the dark mode.

## [8.43] - 2026-12-25

### Fixed (web UI)
- **`--bg`, `--status` and `--stop` work on Windows.** They stopped with `OSError: [WinError 87]`, because the check whether the UI runs works on Linux only. The background UI now goes on when the PowerShell window is closed, and `--stop` ends only the UI, not the jobs it started. A left-over PID file whose number belongs to another program is ignored. Nothing changes on Linux.
- On Windows the messages name `python` instead of `python3` and show `http://localhost:8000`.

## [8.42] - 2026-12-25

Clearer folders and no time limit by default. No database change.

### Changed
- **`SWEEP_PSQL_TIMEOUT` is 0 by default** (no limit; it was 7200 seconds) in the code, the sample and the web UI. A value in your settings file still counts. The statement limit of gold and diamond (30 min) in `sweep_layers.json` is unchanged.
- **The folder `layers/` is called `manifest/`**: the table and object lists of the layers and their drafts. The file names, the command `sweep.py layers ...` and the LAYERS tab keep their names. The File Explorer shows the folder as `manifest`.
- **`sweep_layers.json` is in `settings/`**, with its backups. It stays in git. With `SWEEP_LAYERS_FILE` the lists are still searched next to that file.
- The live dashboard is titled SWEEP. Help texts and descriptions of the steps say what the steps do today (VSAM has 8 steps, report names, sheets).

### Removed
- The code that took over files of older versions (`app/`, `ui/`, `env/`, old env files) at the first command and at the start of the web UI. This release does not look in the old places. FE files with old layer names (`gold_backup`, `app`) still work, and so do the database migrations.

---

## [8.41] - 2026-12-25

File Explorer: `layers/` and `docs/`, Markdown preview, CSV files as an editable table. No database change.

### Added
- **`layers/` and `docs/` are main folders of the File Explorer** (Admin only). `layers/` can be viewed, edited, uploaded, downloaded and deleted. `docs/` is read-only: view and download.
- **`.md` files open as a formatted page** with a table of contents, a copy button on code blocks and links between documents. *Text* shows the file as it is. HTML inside a file is shown as text and never run. Nothing is loaded from the internet.
- **`.csv` files open as a table** with search, sort and pages; *Text* shows the file as it is. **Edit** in the File Explorer changes cells, adds and deletes rows.
  - Values are saved exactly as typed (leading zeros, dates). Rows you did not change stay byte for byte; delimiter, quotes, encoding and line ends are kept.
  - The version before goes to the Trash. The save is written to the audit log.
  - Refused: a job is running, the file changed after you opened it, or a table or object list in `layers/` has a mistake (the message names the row).
  - Files over 10 MB are shown in parts and are read-only. Column names cannot be changed. `.csv.gz` is download only. CSV reports on the Pipelines page are read-only.
  - A CSV file in an `outputs` folder shows a note: the next run of the step can overwrite your changes.

### After the update
Restart the web UI. Coming from 8.39 or older: the steps of 8.40 below come first.

---

## [8.40] - 2026-12-25

The layers are now **bronze - silver - gold - diamond**, and the folder `app/` is `settings/`.

### Changed
- **Layer `app` is called `diamond`** in the commands, `sweep_layers.json`, the web UI, messages and docs. `PGDATABASE_4`, the database names, the rules and the data stay as they are. Extra layers work as before, with your own names.
- **Migration 10** (`python3 sweep.py migrate --all-layers`) changes the layer name stored in the databases, also in filled extra layers. It changes no data. Until it has run, the other commands stop and say so.
- **Folder `app/` is `settings/`.** The first command after the update moves the settings file, its backups, the certificate, key, users and logs. The table lists `layers/app_*.csv` and the generated `app` output folders become `diamond`. Nothing is overwritten: if the new name exists too, both stay and `check` names them. A path set with `SWEEP_SETTINGS_FILE` is kept.
- Old names: FE files that name `app` or `gold_backup` keep working, `--layer app` stops with a hint, `--allow-app` still works as `--allow-diamond`. `app` cannot be the name of an extra layer.

### After the update
1. Let running loads finish and stop the web UI (`python3 sweep_ui.py --stop`), then get the new code. If you changed layer rules in the UI, `git pull` stops at `sweep_layers.json`: write your values down, run `git checkout sweep_layers.json`, pull, and set them again.
2. `python3 sweep.py check` moves the files and shows what it found.
3. `python3 sweep.py migrate --all-layers`, then start the web UI.
4. Change your own scripts that use `app/sweep_settings.env` or `--layer app`.

---

## [8.39] - 2026-12-25

Fixes and checks taken over from fdicsweep 5.94 - 5.96, fitted to the layers.

### Fixed
- **CHECK rules no longer get lost (Oracle Steps 01 and 04).** When the first constraint of the dump was a key inside `CREATE TABLE`, Step 01 wrote `oracle_01_metadata_constraints.csv` without the column `check_condition`, and Step 04 left out every CHECK constraint (and every default or change made with `ALTER TABLE`) without a message. The file now always has all columns. Step 04 warns and names the rules when a text is missing. **To repair:** run `oracle extract` and `oracle gen-ddl` for all tables, then `oracle load-obj --stage alter`.
- **`load-obj` has no time limit any more (Oracle and VSAM).** A key or index build was stopped after `SWEEP_PSQL_TIMEOUT` (2 hours). Every `SWEEP_STALL_WARN_MIN` minutes (default 20) the log now says what the database sessions are doing and what blocks them.
- **Oracle Step 08 uses the same dump as Steps 01 and 04** when it has to read the metadata again; it took any `.sql` file of the inputs folder.
- The cap on temporary files is set back to the value it had, not to "no limit", after a key check.

### Changed
- **Key and foreign key checks of a load read the index, not the whole table** (Oracle, VSAM and promote). Up to now only the alternate-key check did. A foreign key is checked this way only when the parent has a matching unique index and the column types fit. The rows that load or are rejected stay the same.
- **VSAM loads report when they make no progress**, like Oracle loads.
- **`layers reset-table --reload` looks up the files in S3 before it empties a table.** It stops without a change when a file is missing, empty or cannot be read. The preview lists the files with size and date and warns when a table has more than one file (an old snapshot would be loaded too).
- **`layers reset-table` warns when SWEEP is working** in the chosen layers or in a background job.

## [8.38] - 2026-12-25

### Added
- **Web UI: PURGE DELTAS tab.** It shows for bronze, silver and gold how many deltas are kept, ready to purge, still needed or too new. Each layer has a Dry-run and a Purge button, and there is one for all layers. Admins only. The confirmation names extra layers that have not applied the deltas yet.
- **Web UI: Purge overview card** at the bottom of the Dashboard (Admins only): the same numbers as a bar per layer. Click it to open the tab.
- **`promote --purge --layer bronze`** (or silver, gold) purges one layer; without `--layer` all three, as before. A dry run now lists the deltas of every table.

### Changed
- **Web UI: the page Promote & Chain is now called Promote & Purge**, with the tabs PROMOTE & CHAIN and PURGE DELTAS.
- The rules of the purge are the same as before: every later main layer applied the delta at least `SWEEP_DELTA_RETENTION_DAYS` days ago. Tables are never touched.

## [8.37] - 2026-12-25

### Changed (web UI)
- **File Explorer: one Upload button** with a small menu, *Files…* or *Folder…* (a browser cannot pick both in one window). Files and folders can still be dropped on the page together.
- **File Explorer: delete is a red button** with a new bin icon, in every row and in the selection bar.
- **Dashboard: extra layers are a table** over the full width instead of cards. A layer without data shows *not filled yet* there and is left out of the Database objects card.

### Fixed
- **`promote --purge` on Python 3.9** could stop with `time data ... does not match format` when a timestamp from PostgreSQL had fewer than 6 decimals. Nothing was deleted wrongly; the purge just ended early. Newer Python versions were not affected.

## [8.36] - 2026-12-25

### Added
- **Extra layers after app, any number and any name.** `python3 sweep.py layers add --name app_1 --database <name>` tests the connection and writes `LAYER_5` / `PGDATABASE_5` to the settings file; `layers remove` takes them out again and never deletes a database. They follow the rules and the table list of `app`; an optional entry in `sweep_layers.json` changes single rules.
- **`layers copy --from gold|app --to <extra layer>`**: a complete copy at one point in time: schemas, tables, rows, keys, indexes, views, functions, triggers, sequences, permissions and the SWEEP history. Parallel (`--workers`), without disk space for the rows, compared with the source at the end. `--dry-run` checks first. A target that is not empty needs `--replace` and the typed database name; the four main layers can never be overwritten.
- **`promote --from gold --to <extra layer>`** updates a copy, with the same typed confirmation as app. `chain` fills only the four main layers.
- **UI:** new tab *Settings > Databases* and new section *Promote & Chain > Extra layers*. New layers appear on all pages without a restart. In *Environment* each `PGDATABASE_n` shows its layer.
- `sweep.py check` tests for a `pg_dump` that is new enough and names wrong `LAYER_n` lines.
- Migration 9 (`sweep_ctl.layer_identity_copy`): what a copy was made from, when, and how many tables and rows.

### After the update
- Run `python3 sweep.py migrate --all-layers` once.

## [8.35] - 2026-12-25

### Changed - please read before you update
- **New layer names: bronze -> silver -> gold -> app.** `gold_backup` is now `gold` and the former `gold` is now `app`, in every command, page, report and manifest. The protections moved with the role: `app` is the live database with the typed confirmation and no DDL by default. The flag `--allow-gold` is now `--allow-app`. FE files with `-- sweep:layers silver,gold_backup,gold` keep working: the old names are translated.
- **One settings file: `app/sweep_settings.env`** replaces the five env files and the `env/` folder. Create it with `cp app/sweep_settings.env.sample app/sweep_settings.env`. Host, port, user, password and SSL mode are there once; AWS and S3 settings are used by bronze only; everything else is global.
- **Database names are only in that file**, as `PGDATABASE_1` (bronze), `_2` (silver), `_3` (gold) and `_4` (app). They are no longer in `sweep_layers.json` or the code and have no default. A missing name stops the job and is named. Commands without `--layer` use bronze.
- **For the connection and the database names the file wins over the shell**, so a forgotten `export PGHOST=...` cannot send a job to another server. An empty `PGPASSWORD` line still leaves the password to the shell or `~/.pgpass`. For every other setting the shell wins as before, with the warning of 8.34.
- **The folder `ui/` is now `app/`.** The first start of the UI moves the certificate, key, users and logs. The script keeps its name.
- **Settings > Environment** shows the one file, grouped by section, without a file picker. The layer profiles show the database name but no longer edit it.

### Added
- **Protection against swapped database names:** `migrate --layer X` records the layer in the database (migration 8, `sweep_ctl.layer_identity`). A job on a database that was set up as another layer stops before it changes anything.
- `sweep.py check` lists the database of every layer.
- `stop --kill-db` also ends the sessions of data models started by the stopped job; they had no job label.

### Not converted
- Env files of 8.34 and older are not read any more. If only those exist, jobs stop with a message that names them.
- Databases filled by 8.34 or older hold the old layer names in their history and are refused. Use new, empty databases.

## [8.34] - 2026-12-25

### Fixed
- **`stop --kill-db` ends only the database sessions of the stopped jobs.** Until now it ended every SWEEP session on the database server, also those of other jobs, terminals and servers, even with `--name`. Each background job now labels its sessions (`application_name` = `sweep/<id>`, kept in the job list). Jobs started before 8.34 have no label; a message says so.
- **Text about the order of files:** the UI, the `inventory` help and log and the docs said the files are ordered small to large, which read like the load order. They now say that the list is sorted by size and that the load runs parent tables first, then the files of a table in filename order. The order itself did not change.

### Added
- **`stop --all-sessions`**: ends every SWEEP session on the server (what `--kill-db` did before). It lists them and asks you to type `END ALL SESSIONS`. Not available in the UI.
- **Warning when shell values override an env file**, for example after `source env/sweep.env`: shown by every job, by the UI at its start and by `sweep.py check`. It names the variables, never their values, and only when the two values differ. The precedence did not change.

## [8.33] - 2026-12-24

### Changed (web UI)
- **https is the default.** `python3 sweep_ui.py` uses `ui/sweep_certificate.pem` and `ui/sweep_key.pem`. If one is missing, damaged or does not match, the UI does not start and shows the command that creates both. `--http` starts it without https; `--demo` always runs without.
- **New folder `ui/`** for everything the UI writes: certificate, key, `ui_users.json` and `logs/` (audit log, background output, PID). It is readable only by the user who runs the UI; only its README is in git.
- **The files of older versions are moved on the first start:** `env/ui_users.json` (kept as `env/ui_users.json.old`) and the UI logs in `logs/`. Users keep their password and role. The certificate and key have to be copied once, see `docs/web_ui.md`.
- A certificate that has expired or expires within 30 days gives a warning at the start.

### Removed (web UI)
- `--cert` and `--key`: remove them from your start scripts, the UI does not start with them.

## [8.32] - 2026-12-24

### Added (web UI)
- **Layer profiles can be edited** (Admins): database, DDL, lock timeout, statement timeout and objects of `sweep_layers.json`. Edit unlocks the fields; a save checks the values, makes a backup and writes the audit log. Allowing DDL on gold or gold_backup asks once more, and a database name that differs from `PGDATABASE` in the layer's env file gives a warning.
- **User menu** at the top right: role, dark mode, change password and log out. It opens on hover, click or with the keyboard.
- "All Rights Reserved" below the logo in the sidebar.

### Changed (web UI)
- **Settings & Check is now Settings**, with the tabs LAYER PROFILES, ENVIRONMENT, USERS and SECURITY (was HTTPS CERT & KEYS). The Users page and the user card are gone from the sidebar.
- **Pre-Flight Check** (was Run Check) and **Layers Check** are on the Pipelines page, next to Reset counters.
- **ENVIRONMENT tab:** two columns, Basic and Advanced settings, with the value under the name. *↺ default* replaces *unset*.
- The logo is above the card on the login and new password screens.

### Changed
- **Env files hold 41 variables** (19 basic, 22 advanced) in a fixed order, without commented-out ones; all five `env/*.env.sample` files are rewritten. The first save of a real env file in the UI brings it into this form, after a backup. Missing variables are added with the value of `sweep.env`, else the default (never the connection, region or buckets). Other settings that are already set stay at the end of the file and keep working.
- Removed from the env files: `VSAM_CHUNK_ROWS` and `VSAM_ENABLE_FINTEC`, which the code never read.

### Fixed
- **The env file of a layer now wins over `sweep.env` in jobs started from the UI and in the steps of `chain`.** Before, these used the `sweep.env` value when both files set a variable. A variable exported in the shell still wins over both.

## [8.31] - 2026-12-24

### Added (web UI)
- **Objects Explorer** (new page, Admin and Viewer): primary, foreign and unique / alternate keys, checks, indexes, views, materialized views, sequences, triggers, trigger functions, functions, procedures and types of all layers, one tab per type. Each tab has a search bar, filters for schema, table, track and "missing in" a layer, sorting, paging and CSV; the count per layer follows the filters. Admins click a row to read its SQL, grouped by layer when it differs. The list is read from the database catalogs (read-only) and kept for 5 minutes; the refresh icon reads it again.
- **Dashboard:** schemas and tables in each layer box, a table with the number of every object type per layer, and cards for the FE and data model scripts.

### Changed (web UI)
- **Command Center is now Dashboard**, and its cards open the page they belong to (mouse or keyboard).
- **Table counts on the Dashboard:** a partitioned table counts once and its partitions have their own row; `public` and the SWEEP schemas are left out. The number of tables can therefore be lower than before.
- **Paging is at the top right** on Loads & Deltas, Data Overview and File Explorer too.
- **Files show their name instead of the full S3 path** (Load log, All attempts, Load time by file, Rejects, delta details, control tables, Table Explorer history). A click shows the full path with Copy. Search, filters and CSV still use the full path.
- **Faster pages:** the database queries of a page run at the same time (up to 8) instead of one after the other, and a slow query no longer holds up the other pages. A page that takes longer shows *Loading…*.

### Fixed (web UI)
- A slow page could appear over the page opened after it, for example the Dashboard under the title Data Overview.

## [8.30] - 2026-12-24

### Added (web UI)
- **File Explorer** (was DDLs & Scripts, Admin only): a folder tree of the inputs and outputs of both tracks, `fe_ddl` and `data_models`, with the files of the selected folder. View, download, upload and delete; several files and folders at once. Downloads of more than one file come as one zip.
- **Upload** of many files or a whole folder, also by dropping them on the page: progress per file, up to 500 files of 2 GB, only the file types of the folder. Existing files: replace all, skip or cancel.
- **Trash:** deleted and replaced files move to `.sweep_trash/` and can be restored until an Admin deletes them for good.
- Files cannot be changed while a job is running. Every upload, download, delete and restore is in the audit log.

### Changed (web UI)
- **Users page: "Group" is now "Role"**, and the roles are called **Admin** and **Viewer** (were Admins and Viewers), also in the sidebar and in messages. Existing users keep their role; the user file does not change.
- **Sidebar:** the role badge is beside the username; a long username is cut off and shown in full on hover.

## [8.29] - 2026-12-24

### Added (web UI)
- **Capgemini logo** on the login and new-password pages and above the user card in the sidebar; the collapsed sidebar shows only the spade. The images are part of `sweep_ui.py`, so there are no extra files to copy.

## [8.28] - 2026-12-24

### Added (web UI)
- **Refresh icon (↻)** in the top bar of every page and on every card that shows data from the server. A card icon updates only that card; tabs, filters, typed text, open details and forms are kept, and the tooltip shows the time of the last update. An environment file that is being edited is never reloaded. It replaces the Refresh button of Data Overview.
- **Pipelines: Reset counters.** One button (Admins) starts every ×N counter again, in all tabs and all layers. Jobs, logs and step status are kept; the reset time is stored in `.sweep_run_counters.json` next to the job registry and the reset is written to the audit log.

## [8.27] - 2026-12-24

### Added (web UI)
- **Pipelines: run counter (×N) on every step.** Counts the real runs (completed, failed, stopped, running) of the layer chosen in "status for layer"; on the LAYERS tab it counts all layers together. A red dot means that at least one run failed; hovering shows the details, including dry runs, which are not counted. Run-all adds one to each step it started. Clicking the counter opens JOBS & LOGS with only those runs.

## [8.26] - 2026-12-24

### Added (web UI)
- **Users page: tab *HTTPS CERT & KEYS*** (Admins). Shows whether https is on, the days left, expiry date, covered names, issuer and file paths, whether the key belongs to the certificate and is readable only by its owner, and whether a replaced certificate still needs a restart. Without https it shows the commands to turn it on. The content of the key is never shown.
- Admins see a notice at the top of every page from 30 days before the certificate expires (red from 7 days).

## [8.25] - 2026-12-23

### Added (web UI)
- **Login with two groups.** *Admins* use everything. *Viewers* (clients, other teams) only read Command Center, Live Monitor, Data Overview, Load Times, Data Models and the validate / reconcile reports, without technical messages, paths or process details. The server refuses everything else.
- **Users page** for Admins: add, change group, reset password, disable, enable, delete. New users choose their own password at the first login.
- `sweep_ui.py --add-admin NAME` creates the first admin; `--cert` / `--key` serve the UI over https.
- Logout after 30 minutes without activity; an account is locked for 15 minutes after 5 wrong passwords; the audit log records the user.
- `--demo` has no login and a *Preview as Viewer* button.

### Changed (web UI)
- **The UI cannot be used until an admin exists:** run `python3 sweep_ui.py --add-admin NAME` once after updating.

## [8.24] - 2026-12-23

### Added (web UI)
- **Settings & Check: Layers Check** runs `layers check` for all four layers and shows a tick, warning or cross per check, grouped by layer.

### Changed (web UI)
- **Pipelines:** the running step is filled green and fades softly in and out; the selected step has only a thick green border. *Run step* is now to the right of *Run all steps*.
- **Live Monitor:** Rows per second is above Recently completed.
- **Settings & Check:** the Pre-flight check card is gone; *Run Check* and *Layers Check* are at the bottom right of Layer profiles. The environment file has two tabs: **BASIC** (set in the file) and **EXTRAS** (commented out or not set) instead of the folded *More options*. The search covers both tabs.
- **Sidebar:** the name is *DCC | FDICSWEEP*; the IP address card stays at the bottom.

### Fixed (web UI)
- Searching while editing an environment file dropped unsaved changes of the variables the search hid.

## [8.23] - 2026-12-23

### Fixed (web UI)
- **Pipelines: the REPORTS tab could not be left** by clicking another tab.
- The command edit box was white in dark mode.
- The name suggestion box stayed on screen after moving to another page or tab.

## [8.22] - 2026-12-23

### Fixed
- **Promote: "sequence gap" after a delta that changed nothing.** When a delta changed no row in the next layer (typically: several loads into an empty table before the first promote, also after a reset and reload), its number was not recorded there and the table's next delta failed. Promote now always records the number, with 0 rows. The copied data is the same. Tables that are stuck go on by themselves with the next promote.
- Data models do not run because of such a 0-row delta.

## [8.21] - 2026-12-23

### Added
- **`oracle load-rejects` / `vsam load-rejects`**: loads the rows stored in `sweep_ctl.load_rejects` again without reading S3, through the checks of a normal load. Loaded rows are removed from `load_rejects`, the others stay with their new reason; promote carries the loaded rows on. `--tables` (required), `--schemas`, `--reason`, `--dry-run`. An old row never overwrites data of a later run (`KEY_EXISTS`). In the UI: Loads & Deltas > Rejects > Reload rejected rows.
- **`layers reset-table`**: empties tables and removes their load, reject, history, delta and promote entries; `--reload` loads the files of the file map afterwards. Bronze by default, other layers only when named, gold only with `--allow-gold`. Asks for the table name; a table that others reference is refused (never `CASCADE`). In the UI: Table Explorer > Reset table and Pipelines > LAYERS (never gold).
- **Oracle inventory report: sheet `Load_Order_By_Level`** with the level, parent and child tables, number of files, size and a note on circular references.

### Fixed
- **Slow Excel reports** (e.g. `oracle validate` with many rows): the size of a sheet was calculated again for every row; it is read once now. The reports look the same.
- **Table Explorer, Rejects panel** asked for columns that do not exist in `load_rejects`.
- **A column whose type was changed in a table** (e.g. a longer `varchar`) kept its old type in the delta table, and the next load failed with "value too long". The delta table follows now.
- The inventory summary said files load "small to large"; since 8.20 they load in filename order.

### Known issue (also in 8.20; fixed in 8.22)
- When a delta changes nothing in the next layer, its number is not recorded there and the table's next delta fails with "sequence gap". `promote --full --tables <table>` repairs it (docs/layers_and_promote.md).

## [8.20] - 2026-12-23

### Changed - Day 1 and Day 2 load rules (Oracle Step 06)
- **One worker per table.** Two workers never load files of the same table at the same time; a free worker takes a file of another table. The files of a table load in **filename order** (numbers count as numbers: `part2` before `part10`), no longer smallest first. Parent tables still load before child tables. Only exception: `brokeraccountdetail` on Day 1, whose files copy side by side.
- **Day 1 = `--fast-bulk` on a table that has no key yet.** Files copy straight into the table. A file that needs staging (audit columns in the file, a CHECK, an index ...) is staged in temp or cluster tables by its size and inserted in **one transaction without chunks**. One bad row fails the whole file on both paths. Every Day 1 file is registered as a full copy, so promote copies each table once.
- **Day 2, table with a key:** unchanged (staged upsert, bad rows go to `load_rejects`, big files in committed batches).
- **Day 2, table without a key in Oracle:** the table is **truncated and loaded again** from all its files in the file map, in one transaction. If any file fails, or the files hold no loadable row, the old rows stay. Before, the rows were appended.
- **A key that Oracle has but PostgreSQL lacks** never leads to a truncate or an append: when the table already holds rows, its files fail with a message that says to apply the keys.
- **`brokeraccountdetail` on Day 2 (insert-only):** the file is streamed in batches of `SWEEP_DELTA_BATCH_ROWS` rows (default 5,000,000); each batch is staged, inserted and committed. No upsert, no sort, no search for duplicates. A row whose key is taken goes to `load_rejects` as `DUPLICATE_KEY`. When a file stops half way, the message gives the `--file ... --skip-batches N` command that resumes it; a lost connection is retried after the last committed batch.

### Changed - promote
- **`brokeraccountdetail`** moves with plain inserts in committed pieces, on Day 1 (full copy, resumable) and on Day 2 (one delta per batch). A full copy into a layer that already holds rows of the table is refused.
- **Oracle tables without a key are replaced (`TRUNCATE` + insert, one transaction) in every layer, gold_backup and gold included.** Every other table keeps the rule that nothing is truncated there. An empty source never empties the target.

## [8.18] - 2026-12-23

### Fixed
- **Live Monitor / CLI dashboard showed RUNNING with no job running**: any process whose command line named `oracle_06_load_data` or `vsam_07_load_data` (`tail`, `vi`, `less`, `grep`) counted as a load. Only a Python process that runs the step counts now; a load that is not in the job list is labelled "not started from the UI" with its PID.

### Changed (web UI)
- **Reports** are now a tab of the Pipelines page. The former Reports & DDL page is **DDLs & Scripts**: tabs instead of buttons, a bigger search bar, page controls at the top right.
- **Search bars are on the left and dropdowns, filters and page controls on the right**, on every page. The search bar fills the row; filters that do not fit get their own full-width row.
- Pipelines options: value fields are spread over both sides; switches stay on the right.
- LAYERS steps have no numbers, also in job names (`LAYERS_AcceptDrafts_<epoch>`).

### Added (web UI)
- **DDLs & Scripts** also shows the files in `track_oracle/inputs` and `track_vsam/inputs` (SQL dump, copybooks, mapping sheets) and the Python scripts of `data_models/`, read-only. The UI has no login: whoever reaches the port can open and download them.

---

## [8.17] - 2026-12-22

### Fixed
- **Oracle views of a `_code` schema were translated into broken SQL** (`syntax error at or near "."`): the step that puts the data schema in front of base tables treated every comma as a table list, so a column with a table's name (`CUSIP`) was qualified too, and it dropped the opening quote of a quoted name. Now only the names in table position of `FROM` / `JOIN` clauses (comma lists, parenthesised joins and subqueries included) are qualified; column lists, `SELECT` lists, strings, comments and CTE names are left alone. After upgrading, run `oracle gen-ddl` and `layers init-manifests` to regenerate the view files, then `layers schema-obj --layer <layer>`.

### Added (web UI)
- **Step descriptions** on the Pipelines page: a line below the step cards (ORACLE, VSAM, LAYERS) says what the selected step does.

---

## [8.16] - 2026-12-22

### Changed
- **VSAM Step 03 (type gate) reads 1000 rows per file by default** (CLI and web UI; was all rows). `--rows all` reads every row. PK uniqueness and types are then checked within the rows read only.
- **Times are IST**: log lines are written as `YYYY-MM-DD HH:MM:SS IST`, and the web UI shows job, database and file times in IST.
- **Web UI**: tab names are upper case; the VSAM load-obj form no longer offers the `--exclude` alias (use `--exclude-tables`; the CLI still accepts the alias); name suggestions offer bare table names first and only the names of the selected track.

### Added
- **Web UI in the background**: `python3 sweep_ui.py --bg` (also `--stop`, `--status`); PID in `logs/sweep_ui.pid`, output in `logs/sweep_ui.out`.
- **Web UI: step status** on the Pipelines page (ORACLE and VSAM), per layer: running, completed or failed, taken from the newest job of each step (run-all included; a dry run is only shown while it runs).

---

## [8.15] - 2026-12-22

### Changed
- **Package**: the docx package no longer contains the FE SQL files (`fe_ddl/*.sql`); the `fe_ddl/` folder with its README is still packaged and the SQL files stay in git. `SWEEP_FWD_DDL_DIR` (deprecated alias) is now in the env registry.
- **Web UI: the typed confirmation is now `CONFIRM PROMOTE`** (was `PROMOTE GOLD`) and is asked **only when promoting data into gold**: Promote `gold_backup -> gold` and Chain `--until gold` (real runs; dry runs never ask). No other action asks for it any more: pipeline steps and run-all on gold, `migrate`, `schema-obj`, `cleanup-stage`, `fe-ddl apply` and `fe-ddl promote`. The audit log still records every run with its command line.

---

## [8.14] - 2026-12-21

### Fixed
- **`--fast-bulk` failed a whole file when a NOT NULL audit column held a NULL** (`null value in column "modifieddate" ... violates not-null constraint`): the direct COPY has the audit trigger off and no staging step, so nothing could fill the default. A table whose file carries any of `createdby`, `createddate`, `modifiedby`, `modifieddate` now takes the **staged load automatically** (the log says `--fast-bulk skipped for <table> - using the staged load: file carries audit column(s) (...)`); the staged load fills a NULL with the default (`modifieddate` falls back to `createddate`, then `now()`). Tables whose files have no audit column keep the fast path.

## [8.13] - 2026-12-21

### Added
- **Web UI: `migrate` step** (first step of the Pipelines LAYERS tab): `python3 sweep.py migrate` with Layer, Every layer and Dry run (on by default). A real run on `gold` or on every layer asks for the typed `PROMOTE GOLD`.

### Changed
- **Web UI: the Pipelines page remembers the last clicked step of each tab** (ORACLE, VSAM, LAYERS), also after the browser is closed. Step 1 is selected only the first time a tab is opened.
- **Web UI: clean job names**, e.g. `ORACLE_04_Genddl_Bronze_1797860301`, `VSAM_02_Inventory_1797861367`, `LAYERS_03_AcceptDrafts_<epoch>`, `PROMOTE_Bronze_Silver_<epoch>`, `CHAIN_Silver_<epoch>`. Jobs started earlier keep their old names. LAYERS steps are renumbered because migrate is step 01.

---

## [8.12] - 2026-12-18

### Added
- **End-to-end guide** (`docs/end_to_end_guide.md`): Day 1 and Day 2 runbooks, manifests, FE DDL, data models, promote, gold_backup / gold handling, troubleshooting, flag cheat sheet and the web UI.

### Changed (renames; run `python3 sweep.py migrate --all-layers` once after upgrading)
- **`fwd_ddl/` is now `fe_ddl/`** (the 17 FE files keep their names and checksums); the doc is `docs/fe_ddl.md`; the env variable is `SWEEP_FE_DDL_DIR` (the old `SWEEP_FWD_DDL_DIR` is still read when the new one is not set).
- **`fwd-ddl` is now `fe-ddl`** (same subcommands `status`, `check`, `apply`, `promote`; `fwd-ddl` still works as an alias). `promote --ignore-pending-fwd` is now `--ignore-pending-fe` (old flag kept as alias).
- **Control tables renamed** by migration 7 (`fe_ddl_tables_renamed`): `sweep_ctl.fwd_ddl_log / fwd_ddl_changes / fwd_ddl_rules` -> `fe_ddl_log / fe_ddl_changes / fe_ddl_rules` (rows and applied-file history kept; indexes renamed; safe to run twice). Until a layer is migrated, the commands refuse to run on it with the usual "not at schema version 7" message. `sweep_meta.sql` creates the new names.
- **Modules** `engine/evolution/sweep_fwd_ddl.py` / `sweep_fwd_rules.py` are now `sweep_fe_ddl.py` / `sweep_fe_rules.py` (and the identifiers inside: `FeError`, `FeFile`, `FE_DIR` ...); the web UI route `/api/fwd` is `/api/fe`.
- **VSAM Step 06 `apply-obj` is now `load-obj`** (`apply-obj` and `apply-pk` still work as aliases); module `track_vsam/vsam_06_load_obj.py`, log / report prefix `vsam_06_load_obj`; `run-all --skip-apply-obj` is now `--skip-load-obj` (old flag kept). The legacy VSAM `load-obj` alias of Step 07 is gone (`load-objects` / `post-load` remain).

### Changed
- Release that merges the data-model branch (DM01-DM11, 8.03; Oracle XMLTYPE quote repair, 8.04) with the web UI line (8.05-8.11) into main. No behaviour change beyond those entries.

## [8.11] - 2026-12-18

### Added (web UI)
- **LAYERS tab** (formerly MANIFESTS) on Pipelines: new steps `schema-obj` (apply the schema-level objects of a layer) and `cleanup-stage` (drop leftover staging tables), with dry run on by default and the typed gold confirmation for real runs on gold.

## [8.10] - 2026-12-17

### Changed (web UI)
- **Live Monitor**: new order (track cards, 10 recently completed, rows-per-second graph, active workers) and all monitor metrics are shown (status, progress, files, rows committed, volume, average speed, runtime, estimated time left, daemon / PID, server time); the rows-per-second graph is now filled from samples taken by the UI.
- **Pipelines → JOBS & LOGS**: large search box at the top left; rows, page number and page buttons at the top right.
- **Reports & DDL**: files open in a pop-up card; download buttons (here and in Validate & Reconcile) are real buttons.

## [8.09] - 2026-12-17

### Changed (web UI)
- **Tables**: no word wrap anywhere; click a cut-off cell to read its full content in a small box; wide tables scroll inside their card (Loads & Deltas load log no longer overflows).
- **Pipelines**: the selected step is green; JOBS & LOGS is a tab (running count, 20 jobs per page with a rows dropdown and paging); a job's log opens in a pop-up with a centred Download button; the command can be edited and run (validated, no shell).

## [8.08] - 2026-12-17

### Added (web UI)
- **Manifests**: a MANIFESTS tab on Pipelines for `layers init-manifests`, `scan-models`, `accept-drafts` and `sync-manifests`.
- **Reports & DDL** page: reports (xlsx as sheets, text files) and the generated pre-load, post-load and forward DDL, with filters, a chunked viewer and download (read-only, confined to the output folders).
- **Logs on the Pipelines page** with no line limit (chunked, earlier / whole file, follow, search, download); the Logs & Jobs page is removed.

### Changed (web UI)
- **Pipelines**: the command is shown at the top; text boxes on the left, switches on the right; layer, object stage, schemas, tables, workers, exclude tables, S3 file and S3 file name come first, the rest alphabetically.
- **Settings & Check**: commented-out / unset variables are folded into *More options* per section.

## [8.07] - 2026-12-17

### Added (web UI)
- **Pipelines**: the "Advanced options" fold-out is gone; every flag of a step is shown, alphabetically, with switches and values kept in separate columns.
- **Column lineage** (Data Models → *Column lineage*): pick a table, a direction (upstream / downstream / both) and optionally a column name; an interactive graph (hover highlights, click focuses) and a mapping table show, for each column, its type (key / copy / derived / constant / audit), the source columns and the rule. *Check against database* flags mapped columns that do not exist in silver. From the table lineage, *Show column lineage* jumps to the selected table. The mapping is documented from the model scripts in `data_models/lineage/<model>.lineage.json` (one file per model; a test checks them against each model's declared inputs and outputs). Nothing changes in the models themselves.
- **Name suggestions**: typing in any table / schema field (Pipelines `--tables`, `--exclude-tables`, `--schemas`, Loads & Deltas and Data Overview filters, Table Explorer and Data Overview search, column-lineage schema) shows matching names with an Oracle / VSAM badge (inactive VSAM schemas greyed); names come from the Oracle SQL dump and the VSAM mapping sheet (`/api/names`, read with the standard library, cached by file time, *refresh* button).

## [8.06] - 2026-12-17

### Changed (web UI)
- **Sidebar**: a hamburger button collapses it to an icon strip (remembered per browser); on narrow screens it slides in and out.
- **Pipelines**: the first step is selected by default in both tracks; Run step / Run all steps are at the top right of the options; options are in two columns (switches on one side, text / number / drop-down fields on the other) with the flag name under the topic; the `--owners` alias is no longer listed next to `--schemas`.
- **Promote & Chain**: dry-run buttons and real-run buttons are in two separate panels, each button is a plain *Dry-run* / *Promote* / *Run* next to a topic name; the gold hop has the same style as the others (the typed `PROMOTE GOLD` confirmation is unchanged).
- **Settings & Check**: the pre-flight check opens in a pop-up (with Re-run and Close).
- **Data Models**: the dependency graph is interactive (hover highlights everything related, click focuses on one table or model like an ERD, with its columns below) and a new **Lineage** tab shows source → S3 → bronze → silver → model → output → gold backup → gold with row counts.

## [8.05] - 2026-12-16

### Added
- **Settings & Check in the web UI**: the pre-flight check is drawn as ticks / lights (no terminal text), and every variable of the env files can be edited after choosing the file and clicking Edit (validated, secrets masked, timestamped backup, atomic write, audit of names only).
- **Web UI (`sweep_ui.py`)**: one file, Python standard library only, no login. Run `python3 sweep_ui.py` (or `--demo` for sample data without a database); see `docs/web_ui.md`.
  - Command Center, Pipelines (only the flags each step accepts; the rest under Advanced), Live Monitor, Promote & Chain, Table Explorer, FE Files, Data Models, Validate & Reconcile, Logs & Jobs, Settings & Check.
  - **Loads & Deltas**: load log, load time by file / table / schema, delta registry with gap check and per-layer compare, runs, rejects (never the row values).
  - **Data Overview**: schema.table with estimated rows and size in all four layers side by side, exact count on demand, and a browser for the control tables. Metadata only.
  - Search, filters, date range, sort, paging and CSV export (up to 50,000 rows) on the data tabs; quick filters on the Promote matrix, FE Files, Data Models and Jobs.
  - Green sliding switches instead of checkboxes; risky flags are amber / red when on.
  - Safeguards kept: typed `PROMOTE GOLD` confirmation for non-dry-run actions on gold, whitelisted commands (never a shell), CSRF header, audit log `logs/ui_audit.jsonl`, read-only SELECTs with a statement timeout.

## [8.04] - 2026-12-15

### Fixed
- **Oracle XML files (`auditTemp.csv` type) are parsed correctly.** Oracle exports an `XMLTYPE` value as a quoted CSV field without doubling the quotes inside it, so PostgreSQL dropped them (`<?xml version=1.0?>`) and an `xml` column rejected the row. For every file whose table has a column named `xmlnode` or of type `xml`, the stream now runs through the new `engine/core/sweep_csvfix.py`, which doubles the unescaped inner quotes of that field only: the value is read up to the comma that really ends it (also across several lines), `""` pairs stay as they are, and every other file is streamed unchanged. It covers the fast bulk, staged, chunked and delta loads; no setting is needed. `stream_argv` / `stream_program_literal` take the XML positions.
- Tests: `tests/test_xml_quotes.py` (the repair, a correct file left untouched, the exact file of the report loaded into an `xml` column through all four load paths, a `text` column named `xmlnode`).

---

## [8.03] - 2026-12-13

The final eleven data models (the project owner's `new_DM.zip`), run in numbered order.

### Added
- **`DM01_cusip`, `DM03_waterfall`, `DM04_waterfall_program_bank`, `DM05_waterfall_customer`, `DM06_waterfall_customer_opt_out_bank`** in `data_models/`, adapted to the runner contract (rules R1-R13): `SWEEP_MODEL` header, libpq connection (silver is source and target), `--mode full|delta`, generated files in `SWEEP_MODEL_WORKDIR`, `SWEEP_MODEL_RESULT` line, the six canonical audit columns (`_dm_support`), no `_backup` / `_bkp3` names. Core model logic unchanged. Analysis note per model in `data_models/analysis/`.
- `tests/test_dm_models_waterfall.py` (DM03-DM06 chain, dry run, audit columns, idempotent re-run, `--replace` / `--truncate`) and `tests/test_dm_models_cusip.py` (Phases A, B, C, changed band).

### Changed
- **Numbered order DM01 ... DM11.** The six existing models are renumbered to the new set: capacity DM01 -> DM07, brokerglpair DM02 -> DM10, bank DM03 -> DM02, rate DM04 -> DM08, rate tier DM05 -> DM09, ledger config DM06 -> DM11 (script, analysis note, `SWEEP_MODEL` name, config folder `data_models/config/dm10_brokerglpair`). Every header declares `depends_on` = the model before it, so the order also holds with `models run --workers N`. The names in `sweep_ctl.model_run_log` change with the numbers (a run history of the old names no longer matches).
- **Rule R12** now allows a model to delete, truncate or drop where its own logic needs it (DM01 drops its temporary columns; DM03-DM06 keep `--replace` = delete the model's own rows, and `--truncate`). The runner never passes these flags.
- `DM09_program_bank_rate_tier` keeps the repository version (delta detection + upsert), not the older insert-only script of the zip.
- `tests/test_dm_models.py` covers all eleven models; `docs/data_models.md` section 10 lists them.

### Notes
- The output tables of DM01 and DM03-DM06 are created by FE files; the runner requires each to exist with a primary key (natural keys in the analysis notes).
- `stg_mxsopt_wrk_v` is optional for DM05 and therefore not a listed input.

---

## [8.02] - 2026-12-09

### Added
- **`--schemas` on `promote` and `chain`** (aliases `--owners`, `--schema`; case-insensitive; combines with `--tables`): moves every table of the named schema(s) one hop (`promote`) or through every layer (`chain`). A schema that is not in the target manifest stops the run before anything moves. `promote --status` takes it too. In `chain` the schema is also handed to the bronze loads (`oracle load-data` / `vsam load-data --schemas`); a schema that exists in one track only needs `--tracks oracle` or `--tracks vsam`. `chain` still checks manifest completeness of the whole layer and runs the data models unless `--skip-models` is given.
- Tests in `tests/test_promote.py`: only the named schema moves (the other stays pending), list / case handling, `--tables` combination, unknown schema, `--status`, the CLI flags, and `chain` handing the schema to every hop.

---

## [8.01] - 2026-12-09

The env file becomes the central control file; one Oracle dump finder; the VSAM key plan.

### Added
- **`ENV_REGISTRY`** (`engine/core/sweep_common.py`): one list of every setting of the env file (section, name, default, what it does). `python3 sweep.py check` lists each one in the format of its other lines - `[+] NAME ---- value  (default | env file | shell)` - followed by the other variables of the env file in use (PG*, AWS_* and the buckets stay hidden, PASSWORD / SECRET / TOKEN / CREDENTIAL values are `****`). `tests/test_env_registry.py` keeps the registry, the code (every `SWEEP_*` / `VSAM_*` / `ORACLE_*` name it reads) and `env/sweep.env.sample` in step, and checks the registry defaults against the code.
- **Env defaults for the Oracle Step 06 flags:** `SWEEP_MAX_REJECTS`, `SWEEP_TRIGGER_MODE`, `SWEEP_FAST_BULK`, `SWEEP_PLAIN_INSERT`, `SWEEP_CHUNK_ROWS`, `SWEEP_CHUNK_MIN_MB`. Precedence: **flag > shell > env file > built-in default**; the `--help` text shows the value in force. A wrong value stops the run with a clear message (`SWEEP_TRIGGER_MODE must be one of auto, replica, disable (got 'bogus')`); `SWEEP_PSQL_TIMEOUT`, `SWEEP_CONNECT_RETRIES`, `SWEEP_LOAD_TIMEOUT` and `SWEEP_STALL_WARN_MIN` get the same message instead of a traceback.
- **`find_oracle_dump()`**: the one finder of the Oracle SQL dump for Steps 01 and 04 and `check` - `--file`, else `oracle_master_ddl.sql` in `track_oracle/inputs/`, else the first `*.sql` / `*.ddl` / `*.txt` file there (sorted by name).
- **VSAM Step 04 `gen_ddl/pk_plan.csv`** (`schema`, `table`, `key_columns` of every planned key); `all_pk.sql` stays.
- **`vsam apply-obj --schema`** (alias of `--schemas` / `--owners`).
- The env samples list every setting (commented, with its default); `env/sweep.bronze.env.sample` has the Step 06 flag defaults.

### Verified, unchanged
- Oracle `load-obj` keeps its `SWEEP_PSQL_TIMEOUT` (7200 s) - no change needed; `load-obj --tables / --exclude-tables` already exist.
- VSAM `apply-obj` keeps sweep's behaviour: a key that cannot be applied is a warning (`PK_NOT_APPLIED`), the step exits 0 and `run-all` continues.
- VSAM Step 02: a `pkey` column that is not in the file is reported in the inventory issues (`KEY_COLUMN_NOT_IN_FILE`); the key is not planned for that table (tested).
- The retry pause keeps its sweep name `SWEEP_FILE_RETRY_PAUSE`; sweep's VSAM Step 07 does not count table rows, so there is no `SWEEP_VSAM_COUNT_ROWS`.

---

## [8.00] - 2026-12-09

Oracle Step 06 for very big keyed files (ported from fdicsweep 5.8.6 - 5.95 and fitted to sweep's `promote` flow).

### Added
- **Delta mode for big keyed files** (`track_oracle/oracle_06_delta.py`). A file that is chunked (>= `--chunk-min-mb`) and whose table has a primary / unique key is staged once in committed cluster tables, then loaded in **committed batches** of `SWEEP_DELTA_BATCH_ROWS` rows (default 5,000,000; `0` = the old single transaction; `SWEEP_DELTA_WORK_MEM`, default 1GB, per batch). The last version of a key wins across the whole file; no alternate-key pre-pass. Every batch logs a progress / time-left line. A failure in batch N keeps batches 1..N-1 (upserts are idempotent) and the file is not marked as loaded; load it again.
- **Promote keeps working per batch:** every batch is its own transaction, takes its own delta sequence number, captures the rows it applied into `sweep_delta` and writes its own `delta_registry` row (message `delta batch i/N`), so nothing that is committed is missing from `promote` after a failure. The first batch into an empty table is a full copy. `load_history` / `load_log` rows and the identity / serial sequence move are written once, in the finishing transaction (the ledger check still balances).
- **`--plain-insert`:** each batch is `INSERT ... ON CONFLICT DO NOTHING` (sorted by partition key + primary key); only the rows that clash are probed and upserted. Its inserts are captured for promote as well.
- **`--skip-batches N` / `--stop-after-batches N`:** load a window of batches (a PARTIAL load is logged; skipped rows are counted as `skipped`; report columns `rows_in_skipped_batches` and `batch_modes`; summary line "in batches not loaded").
- **Diagnostics of chunked / batched loads:** the duration of every step and the plan of every alternate-key probe are logged as they happen (`@@SWEEP@@` notices); the probe guard also turns `enable_seqscan` off; a stall watch logs the running query when a step shows no progress for `SWEEP_STALL_WARN_MIN` minutes (default 20, `0` = off). `load-obj` keeps its `SWEEP_PSQL_TIMEOUT` (7200 s).

### Changed
- The reject-limit check (`max_rejects_sql`) and the counters echo are shared helpers; staged loads of Step 06 behave as before when delta mode does not apply (small files, keyless tables, `--fast-bulk`, `SWEEP_DELTA_BATCH_ROWS=0`).

---

## [7.60] - 2026-12-07

Ports the eight changes made in the fdicsweep repository (Oracle DDL parser, key sources, `sweep_meta.sql`, `check`, inputs, VSAM Step 06).

### Added
- **VSAM Step 06 `apply-obj`** (`python3 sweep.py vsam apply-obj`, alias `apply-pk`; `track_vsam/vsam_06_apply_obj.py`): creates the primary keys, optional. Targets: `--tables`, `--exclude` / `--exclude-tables`, `--schemas`, `--dry-run`, `--layer`. A key the data cannot carry (duplicates or NULLs in the key columns, a key column missing from the file, or `pk_error` from Step 03) is **not applied** (`PK_NOT_APPLIED`, a warning); the table stays keyless. Idempotent; every key is a row of `sweep_ctl.object_log` (track `vsam`, stage `pk`). `run-all` / `vsam run-all` take `--skip-apply-obj`; skipping Step 06 keeps every table keyless.
- **`pkey` column of the `copybook_mapping` sheet** (`vsam_master_mapping.xlsx`) is the VSAM primary key: comma / `;` / `+` separated columns, copybook field names or table column names; blank = keyless. The `korg_overrides` sheet wins over `pkey`.
- **Oracle DDL parser:** a quoted, schema-qualified column type (`"SYS"."XMLTYPE"`) is read as its last part (`XMLTYPE` -> `xml`); a column definition the parser cannot read is **logged as a warning** (never dropped silently); inline `PRIMARY KEY` / `UNIQUE` / `REFERENCES` become constraint rows (inline `NOT NULL` is a `NOT_NULL` entry applied by `load-obj --stage alter`).
- **`sweep.py check`** lists the variables exported in the env file in use (`--layer X`: that layer's `env/sweep.X.env` only), without `PG*`, `AWS_*` and the S3 bucket variables; names containing PASSWORD, SECRET, TOKEN or CREDENTIAL are shown as `****`.

### Changed
- **VSAM steps renumbered (hard switch, no aliases):** 05 `apply-ddl` (tables only, no keys, no `--force-pk`), **06 `apply-obj`**, **07 `load-data`**, **08 `validate`**. Modules `vsam_07_load_data`, `vsam_07_pipeline`, `vsam_08_validate`; the load log CSV is `<db>_vsam_07_load_log_<run_id>.csv`.
- **Load rules:** a table WITH a primary key loads only the valid records (upsert) and rejects `PK_BLANK` / `PK_SENTINEL` / `DUP_IN_FILE` / `ALL_NULL`; a table WITHOUT one loads all the data and rejects only the records that are entirely NULL / blank / sentinel / zero (`ALL_NULL`, now also for keyless tables). The keyed / keyless decision follows the key that exists in the table.
- **Keys are never detected:** the copybook `KEY` / `KEM` group detection and the unique-column candidate discovery are removed (data discovery stays only in `--agile-mode infer`). Step 08 reports a planned but not applied key as `KEYLESS_NOT_APPLIED` (not an issue).
- **One `sweep_meta.sql` in the repository root** (Oracle and VSAM); the name checks of Oracle Step 01 / 04 are gone; `check`, tests and docs follow.
- **Inputs:** the Oracle dump is read from `track_oracle/inputs/oracle_master_ddl.sql` (no `oracle_dump` subfolder); the `inputs/` folders are no longer in the repository or in the package (`make_package.py`): add your inputs locally after cloning. Test inputs live in `tests/data/`.

### Removed
- `--force-pk` (Step 05 / 07, `run-all`) and the Step 03 `pk_error` refusal of a source in the loader; `is_key_group_or_field`, `resolve_file_key`, `find_unique_key_columns`; the `candidate key (not applied)` report column and the `KEY_CANDIDATE_NOT_APPLIED` issue.

---

## [7.5.0] - 2026-12-03

### Added
- **`sweep_ctl.object_log` records every object, Oracle and VSAM (migration 6):** new columns `track` (`oracle` / `vsam` / `layer`), `table_schema`, `table_name`, `run_id`, `stage`, `duration_sec`. Oracle Step 07 (PK / AK, checks, indexes, FK, FK validate, triggers), VSAM Step 05 (primary keys) and `layers schema-obj` write one row per object - applied, failed and skipped ones alike (`SKIPPED_*`, `UP_TO_DATE`, `NOT_ELIGIBLE`, ...). Dry runs log nothing; a log failure never fails a run.

### Changed
- **`timestamp without time zone` in the meta schemas:** all timestamp columns of `sweep_ctl`, `sweep_delta` and `sweep_stage` (and `sweep_meta.sql`, `sweep_stage._rej`, the migrations) are `timestamp` with `localtimestamp` defaults; migration 6 converts existing `timestamptz` columns with a plain cast (session-local time, no UTC). The `public` helper functions and the Oracle data-column mapping are unchanged.
- **`layers apply-objects` is now `layers schema-obj`** (no alias). Table-level objects: PK / AK, alter / check, index, FK, FK validate, triggers (Oracle Step 07, VSAM Step 05). Schema-level objects: types, sequences, functions, procedures, views, materialized views (`layers schema-obj`). Step 07 no longer has a `views` stage and triggers are no longer objects-manifest types.

---

## [7.4.4] - 2026-12-03

### Changed
- **VSAM types:** a packed `COMP-3` integer (`S9(n) COMP-3`, `9(n) COMP-3`, no decimal part) is now `varchar(n)` like zoned `S9(n)` DISPLAY (fields such as `STMTDT PIC S9(07) COMP-3` hold dates like `2024-01-15`); Step 03 still widens each column to the longest value + 2. Fields with decimals stay `numeric(p+s, s)`; `COMP` / `COMP-4` / `COMP-5` / `BINARY` stay `smallint` / `integer` / `bigint`; `COMP-1` / `COMP-2` stay `real` / `double precision`. Existing bronze tables keep their old types: drop and re-create them (Steps 04 + 05) and reload.
- **Automatic file retry (Oracle and VSAM Step 06):** a file that fails on a stream error or a lost connection is reloaded from the start up to `SWEEP_FILE_RETRIES` times (default 2), `SWEEP_FILE_RETRY_PAUSE` seconds apart (default 30, doubled each try). Data errors are never retried; each retry is logged and the result rows carry `attempts`. Both variables are in every `env/*.sample`.

---

## [7.4.3] - 2026-12-03

### Changed - no time limit on a single file load
- `SWEEP_LOAD_TIMEOUT` now defaults to `0` (no limit; it was 6 h): a single file takes as long as it needs. The variable is listed in every `env/*.sample` file (`export SWEEP_LOAD_TIMEOUT=0`); put a number of seconds there to bound a file load again. `SWEEP_PSQL_TIMEOUT` (single psql calls, 2 h) is unchanged.

---

## [7.4.2] - 2026-12-02

### Fixed / changed - findings of a full bronze -> gold run
- **`public` is out of scope everywhere:** one `EXCLUDED_SCHEMAS` list in `engine/core/sweep_common.py` replaces the private copies; `public.dual` is still created but never counted, compared or reported (Oracle Step 05 `tables deployed` counts base tables of the layer manifest only).
- **Gold superset reconcile:** the key stream (and promote's stream fallback) uses the COPY text format, so the end-of-data marker `\.` can never become a row; rows sent are compared with rows loaded and a mismatch is a clear error.
- **`promote --dry-run`** predicts the real run: columns a model DDL replay would add count as present for the drift check.
- **Keyless `model_output` table:** a full copy into an empty keyless target is a plain insert (all tracks).
- **VSAM validate:** a table with no expected key and none present is `KEYLESS_OK`, not a PK issue.
- **FE files:** `fwd-ddl apply` / `promote` stop BEFORE running anything when a FOREIGN KEY references a table without a key in that layer (names the file, the table and `oracle load-obj --layer L --stage pk`); `chain` runs the key stage before a layer's FE files.
- **`load-obj`:** every failed object is listed under the summary (a foreign key to an empty parent says so), created vs re-applied vs FE-changed are counted separately.
- **New `layers accept-drafts`** (see docs/layers_and_promote.md).
- **Labels:** VSAM Step 07 header, Step 01 field counts, Step 02 file counts, Step 07 `tables audited`, Oracle Step 08 `columns audited` (Oracle-owned tables only); `_`-prefixed helper scripts are skipped silently by `scan-models`.

---

## [7.4.0] - 2026-12-02

### Changed - VSAM bronze is RAW: all date / timestamp logic removed
- **Removed** (introduced in 7.2.0 / 7.3.0): the date / timestamp detection of Step 03 (name rule DATE / DT, the formats, the 80% rule, ambiguity, the `DATE_NAME_NOT_PARSED` flag, sentinel counts, `date_formats` / `date_sentinels` in the profile), the strict per-format timestamp conversion and sentinel-to-NULL of Step 06 (`ts_norm_sql`), the data-driven `char(n)` decision, and the date handling of the AGILETIC `infer` mode. Dates are loaded as the text the file holds; conversions are done in silver by the data models.
- **Types** (follow the standard table): `PIC X(n)` / `A(n)` and plain `PIC 9(n)` / `S9(n)` DISPLAY without a decimal part -> `varchar(n)` (leading zeros kept; before this release they were `numeric(n,0)`); zoned `9(p)V9(s)` and packed `COMP-3` -> `numeric(p+s, s)`; binary `COMP` -> `smallint` / `integer` / `bigint`; `COMP-1` / `COMP-2` -> `real` / `double precision`.
- **Widening:** a `varchar(n)` whose data has a longer value (trailing spaces ignored) becomes `varchar(longest + 2)` (was `max + 4`), for `PIC X(n)` and `PIC 9(n)` alike. A later snapshot with longer values is rejected as `BAD_VALUE` (length) until Step 03 is re-run and the table widened.
- `--agile-mode infer`: every inferred column is raw `varchar(longest + 2)` (`text` when empty or very long).
- **Upgrade:** existing bronze VSAM tables keep their old types (Step 05 never alters columns): drop and re-create them (Step 04 + 05) and reload. Primary keys that were numeric are now text keys.
- Tests: the date tests were removed; `tests/test_colmap.py`, `tests/test_copybook_parser.py`, `tests/test_vsam_pipeline.py` and the VSAM end-to-end tests follow the new rules.

---

## [7.3.3] - 2026-12-02

### Fixed - Oracle load: the alternate-key check no longer fills the instance's local disk
- Found on a 5.5-billion-row partitioned target (`bss01001.brokeraccountdetail`, 759 partitions): the `ALT_KEY_CONFLICT` join of a staged chunk against the target was planned as a hash join that read the WHOLE table, and its batches filled Aurora's local `pgsql_tmp` (`FreeLocalStorage` fell for ~23 minutes, then "No space left on device").
- Now, for that one statement: `ANALYZE` of the staged chunk, `enable_hashjoin` / `enable_mergejoin` off (`SET LOCAL`, restored right after), so the unique-key INDEX of the target is probed once per staged row (partitioned targets are pruned to the matching partition at run time: 1,000 rows took 1.6 s on the real table, no temp files), and a cap on temporary files while it runs (`SWEEP_ALT_KEY_TEMP_LIMIT_GB`, default 100, 0 = none; silently skipped when the account may not change it - then set `temp_file_limit` in the parameter group).
- Applies to every table that has an alternate unique key (large or small); tables without one never run the statement.
- **Default `--chunk-rows` is now 1,000,000** (was 2,000,000).
- Test: alternate-key conflicts on a partitioned target (`tests/test_oracle_load_pipeline.py`).

---

## [7.3.2] - 2026-12-01

### Fixed - VSAM Step 05 provisions every destination table; the Step 06 dry run reports the problem
- `layers init-manifests`: the bronze manifest lists every VSAM **(active schema x table)** pair (the load-matrix tables in every active schema + `bcs`, from `get_all_active_schemas()`, the list Step 04 uses), so Step 05 provisions all of them (sample data: 150 Oracle + 140 VSAM rows). Silver / gold_backup / gold drafts are unchanged.
- Step 06 `--dry-run` checks EVERY destination schema of each file (table exists, copybook key applied), logs one error per missing `schema.table` with the fix (run Step 05), counts them and exits non-zero. A dry run with 0 problems guarantees `resolve_table()` will not raise. `resolve_table()` stays strict.

---

## [7.3.1] - 2026-12-01

### Changed - env files live in `env/`
- The env templates moved to the `env/` folder at the project root (`env/sweep.env.sample`, `env/sweep.<layer>.env.sample`); the real files go there too (`env/sweep.env`, `env/sweep.<layer>.env`) and stay git-ignored (`.gitignore`: `env/*`, except `env/*.sample`).
- Lookup order: `env/<file>` first, then the project root, so existing set-ups with the files in the root keep working (`engine/core/sweep_common.py::env_candidates / resolve_env_file`; the layer `env_path` resolves the same way). The package contains the samples only.
- Error messages say `env/sweep.env`; version 7.3.1.

---

## [7.3.0] - 2026-12-01

### Changed - VSAM dates: everything is `timestamp without time zone`
- **No `date` type anywhere**: every VSAM date column is `timestamp without time zone` (a date is loaded at `00:00:00`). A `date` row in the `type_overrides` sheet is accepted with a warning and loaded as `timestamp`.
- **Name rule (whole words only)**: a column whose name contains the word `DATE` or `DT` between underscores / at the start or end (`AUDIT_DT`, `ACCT_DATE_OPEN`, `TRANS_DATE`, `DT_OPEN`) is a date candidate. `UPDATE_FLAG`, `VALIDATE_IND`, `ACCT_DTL` are not.
- **Formats** for those columns: `CYYMMDD` (C=0 -> 19YY, C=1 -> 20YY), `YYYYDDD` (Julian), `YYYYMMDD`, `YYMMDD` (00-49 -> 20YY, 50-99 -> 19YY), `YYYY_MM_DD`, `YYYY-MM-DD`, `MM/DD/YYYY`, `YYYY/MM/DD`. Other columns are tested only with the separated formats (and the copybook-picture candidates, as before).
- **80% rule**: >= 80% of the non-sentinel, non-empty values must be calendar-valid in ONE format; the column becomes `timestamp`, the format is stored in the Step 03 profile (`date_formats`) and Step 06 parses the column with exactly that format (any other shape is rejected per row as `BAD_VALUE`). Below 80%, ambiguous (two formats reach 80%) or no valid format: the column keeps its standard copybook conversion and the Step 03 report lists it with the review flag `DATE_NAME_NOT_PARSED`.
- **Sentinels** (`0`, `000000`, `0000000`, `999999`, `00000000`, `99999999`, `0000-00-00`, `9999-99-99`, `0000_00_00`, `9999_99_99`, with or without a time part) load as `NULL`.
- Step 06 never lets PostgreSQL guess: a 7-digit value in a non-Julian column is `BAD_VALUE`, not an implicit `YYYYDDD`.
- **Step 03 reads ALL rows by default** (`--rows N` reads fewer). The env variable `VSAM_ANALYZE_MAX_ROWS` is no longer used (a warning is logged if it is set) and was removed from the `sweep*.env.sample` files.
- Version 7.3.0. Tests: strict per-format conversion (`tests/test_vsam_pipeline.py`), type expectations (`tests/test_vsam_e2e.py`), `--rows` default (`tests/test_targeted_vsam_steps.py`).

---

## [7.2.0] - 2026-11-30

The VSAM datatype standard, the `type_overrides` sheet, and `--agile-mode`.

### Changed (behaviour change: read this before reloading)
- **VSAM standard type rules (copybook -> PostgreSQL).** `PIC X(n)` / `A(n)` -> `varchar(n)`; packed `COMP-3` and zoned `DISPLAY` `9(p)V9(s)` -> **always `numeric(p+s, s)`**, also when `s = 0` (a `DISPLAY 9(n)` code column now becomes `numeric(n,0)` and loses its leading zeros: pin it to `varchar(n)` with a `type_overrides` row); binary `COMP` / `COMP-4` / `COMP-5` / `BINARY` without `V` -> `smallint` (1-4 digits) / `integer` (5-9) / `bigint` (10-18) / `numeric(p,0)` (>18), with `V` `numeric(p+s, s)`; `COMP-1` `real`, `COMP-2` `double precision`; edited pictures -> `text`. `p` and `s` count digits only; `field_lengths()` is consistent. Before: digits-only pictures were `integer` / `bigint` whatever the USAGE. Existing tables are not migrated: reload fresh in bronze and promote through the layers.
- **Step 03 data-driven decisions** (no column-name hard-coding; `TypeDecisions` / `TypeReview` sheets): `char(n)` when every non-empty value has length exactly `n` before trimming, else `varchar(n)` (a longer value widens to `varchar(max + 4)` as before); `date` / `timestamp` when >= 80% of the non-sentinel, non-empty values are calendar-valid (year 1900-2200) in ONE of `YYYYMMDD`, `YYYY-MM-DD`, `YYYY_MM_DD`, `MM/DD/YYYY` / `YYYYMMDDHHMMSS`, `YYYY-MM-DD HH:MM:SS[.ffffff]`, `YYYY-MM-DDTHH:MM:SS` (compact digit formats only for columns whose copybook picture can hold a date, so an 8-digit amount stays `numeric(8,0)`; `YYYY_MM_DD` is now `date`, not `varchar(10)`); a `COMP` field of 5-9 digits becomes `bigint` when a value is > 2147483647; `POSSIBLE_BYTEA` (every value exactly `2n` hex digits, one with A-F) is a REVIEW flag, never applied automatically. Sentinel dates (`00000000`, `99999999`, `0000-00-00`, `9999-99-99`, ... also with a time part) are legal values, counted per date column and loaded as NULL. A column the data retyped to a date is no longer forced back to `text` for a few invalid values (those rows are rejected). `validate_types` understands `smallint`, `char(n)`, `bytea` and date / timestamp from digit strings.
- **Step 06 loader conversion is type-aware** (VSAM only; Oracle and promote are unchanged): `varchar(n)` rtrim (an empty value is NULL), `char(n)` plain cast (an all-blank value is NULL), `date` / `timestamp` sentinel -> NULL with every format parsed explicitly (an invalid date is a per-row `BAD_VALUE`), `bytea` decoded with `decode(..., 'hex')` (also `0x...`), numbers plain casts. The six audit columns keep the plain rules. Bounded `character varying(n)` / `character(n)` are validated; only unbounded text skips the validation.
- **`--agile-mode cpy|infer` (AGILETIC only; default `cpy`, env `SWEEP_AGILE_MODE`; Steps 02, 03, 04, `vsam run-all`, `run-all`).** `cpy` handles an AGILETIC file exactly like every other company - this CHANGES today's behaviour (an AGILETIC file with a copybook used to be inferred). `infer` ignores the copybook even when one exists (Step 02 skips the copybook mapping): columns = file headers, types inferred from the data (dates / timestamps in separated formats with sentinel handling), key = a `korg_overrides` row, else the unique column combination found in the data (positional search over the first 8 columns over all rows read; marked SAMPLE with `--rows N`), **applied by Step 04** as `AUTO_DISCOVERED(n)` and listed by Step 03 (`AutoDiscoveredKeys` sheet, WARNING) for review before Step 04. Step 03 records the mode (`vsam_03_type_gate.json`, status CSV); Step 04 stops when given a different mode. `layers init-manifests` reads the Step 03 profile when the load matrix has no key, so an applied AUTO_DISCOVERED key drafts `upsert`, not `replace`.

### Added
- **The `type_overrides` sheet is wired in** (it was read by `load_type_overrides()` but never used): columns `sourcecompany`, `filename`, `column`, `datatype`; matched like `korg_overrides`; precedence **sheet > Step 03 data-driven decision > copybook standard**; applied in Step 04 (DDL), used by Step 03 (`validate_types`, `OVERRIDE_APPLIED`, `OverridesApplied` sheet) and by Step 07 (compares the effective type). `datatype` must be on the whitelist (varchar / char / text / smallint / integer / bigint / numeric / real / double precision / date / timestamp / bytea / boolean, optional `(n[,m])`); an invalid row or a column the table does not have is ignored with a WARNING that names the row.
- New module `track_vsam/common_types.py` (sentinels, calendar-valid dates, `char(n)` / `bytea` decisions, the datatype whitelist, `--agile-mode` helpers).

### Tests
- `tests/test_copybook_parser.py` (every row of the standard), `tests/test_vsam_pipeline.py` (conversion expressions run by PostgreSQL, a typed file loaded through the unit script), `tests/test_colmap.py` (sheet matching / whitelist / warnings, precedence, data-driven decisions, `validate_types`), `tests/test_vsam_e2e.py` (types decided and loaded end to end, `cpy` vs `infer`, the AUTO_DISCOVERED key applied, a `korg_overrides` row wins, Step 04 refuses a different mode, the init-manifests draft), `tests/test_cli.py` (`--agile-mode` flag / env / default and the `run-all` pass-through).

### Notes
- Version 7.2.0; the changelog file is `CHANGELOG_v7.2.0.md`.

---

## [7.1.0] - 2026-11-30

Big staging tables on the cluster volume instead of the instance's local disk.

### Added
- **Cluster staging (`--staging auto|cluster|temp`, `--staging-min-mb N`; env `SWEEP_STAGING`, `SWEEP_STAGING_MIN_MB`).** A Day-2 load of two 4.6 GB part files failed with `could not extend file "base/<db>/t36_<n>" with FileFallocate(): No space left on device`: the staged load / promote creates `_raw`, `_stg`, `_existing` (VSAM `_raw<i>`, `_s<i>`, `_ex<i>`; promote's `_novel`) as TEMP tables, which live on the instance's small local disk, and PostgreSQL deletes the file of a dropped or truncated temp table only at COMMIT - so the staging of ALL chunks is on disk at once (chunking bounds memory and sort work, not disk; the `--chunk-rows` help and the docs said otherwise and are corrected). The big staging tables can now be UNLOGGED tables in schema `sweep_stage` of the layer's database (Aurora: the auto-growing cluster volume, no WAL), unique per apply, created inside the transaction and dropped before the COMMIT. `auto` (default) = cluster from 256 MB (load: compressed size of the file, VSAM: sum of the group's files; promote: uncompressed size of the source delta / table), `temp` = the old behaviour, `cluster` = always; flag > env > default on `oracle load-data`, `vsam load-data`, `promote`, `chain`. The log line of each load / apply names the choice; the end-of-step summaries count the cluster-staged files / applies. `--fast-bulk` is untouched.
- **Migration 5** creates `sweep_stage` (also in both `sweep_meta.sql`); cluster staging in a database without it stops with `run python3 sweep.py migrate --layer X or use --staging temp`. Every catalog scan ignores `sweep_stage` (validators, reconcile, `layers check`, sync-manifests, apply-objects, the audit-column scan, Step 02 / 05 / 07 / 08) and the DDL event functions (`fn_capture_ddl`, `fn_record_ddl_history`, `fn_record_ddl_drop_history`) skip it, so staging never fills `ddl_history` or a model's DDL capture.
- **`layers cleanup-stage --layer X [--all-layers] [--dry-run] [--lock-timeout 2s]`** lists and drops leftover staging tables (a table that cannot be locked is reported and skipped; exit 1); `layers check` has a WARN item **staging leftovers**.

- **VSAM: Step 05 applies the primary keys, Step 06 only loads data.** Step 05 creates the tables and then applies the copybook keys (the Step 04 key fragments; idempotent). Step 06 no longer creates a table on the fly and no longer adds a key: a missing table, or a table whose copybook key is not applied, fails with "run Step 05 first" (it is never silently loaded as a keyless snapshot).
- **VSAM `--force-pk`** (Step 05, Step 06, `run-all`; default mode keeps today's rule: no key is applied when Step 03 found the data cannot carry it, and Step 06 refuses that source). With `--force-pk` every copybook key is applied; Step 06 loads the eligible records of each file and rejects the key violations to `sweep_ctl.load_rejects` (blank / sentinel key, duplicate key: the last record wins); a file without the key column is skipped; a table without a primary key is not loaded at all (no truncate / snapshot replace).
- **VSAM end-of-log summaries (steps 1-6)** show exactly: step 1 copybooks in inputs / fields extracted / with keys (single, composite) / without keys; step 2 files in S3 / total file size / files mapped / not mapped / tables to be loaded with data per destination group (from the load matrix, e.g. `bcs`, `098`, `104,112`); step 3 files profiled / with PK (candidate, copybook) / PK passed / PK failed (only files that have a copybook key) / with korg column / columns with type issues; step 4 schemas, tables and PKs generated (distinct schema + table pairs); step 5 schemas, tables and PKs applied; step 6 S3 files (loaded, failed, skipped) and rows (inserted, updated, skipped = unchanged, rejected = every record in `load_rejects`, duplicate keys included). The block is the last thing of each log.

### Changed
- Version 7.1.0; the changelog file is `CHANGELOG_v7.1.0.md`.
- The tests no longer read the FE files of the repository's own `fwd_ddl/` folder (an autouse fixture points `FWD_DIR` at an empty folder; a test that needs FE files sets its own), so the Database team's files cannot break them.

### Tests
- New `tests/test_staging.py` (StageNames temp = today's SQL, cluster = UNLOGGED / schema-qualified / unique / dropped, the switch, the Oracle chunked and single-pass scripts, promote's dry-run SQL and plain-if-empty, the VSAM script, fast bulk unchanged) and cluster-staging integration tests for loads (chunked and not, day 2, failing file, missing schema, auto by size, DDL history), promote (chain, plain insert, `_novel`, auto by source size, missing schema, options of `chain`) and `layers cleanup-stage`.

---

## [7.0.0] - 2026-11-29

Promote into an empty target, audit-name clashes, partition / object manifests, validators that count them, and the new repository layout.

### Changed
- **Promote of a FULL copy into an EMPTY target is a plain `INSERT ... SELECT`** (lock + `NOT EXISTS` probe + `\\gset`, both variants behind `\\if :tgt_empty`; no `ON CONFLICT`, `_existing` or `IS DISTINCT FROM`; a duplicate key fails and rolls back). Loaders and every other promote case are unchanged.
- **A source column named like an audit column keeps its data on every track:** VSAM no longer skips it; overlong `createdby` / `modifiedby` (> 40) are rejected (`AUDIT_VALUE_TOO_LONG`), unparseable dates rejected, `createddate_m` / `createdby_m` source values discarded; the FE / model audit post-step normalises an existing audit-named column in silver; type differences are the informational status `AUDIT_NAME_CLASH` in the validators.
- **Manifests: partition children and schema-level objects.** The tables manifest has two new columns, `kind` (`table` | `partitioned` | `partition`) and `parent`; `layers init-manifests` drafts the children with Step 04's naming function (`partition_child_names`), `layers sync-manifests` writes missing children / objects to `*.additions.csv`, promote moves the data once through the parent and refuses a partitioned parent whose manifest children are missing in the target. New objects manifest `layers/<layer>_objects.csv` and `layers apply-objects` (views are never promoted; eligibility by `reads`, topological order, cycles reported, dry-run trial, `objects: apply | report` per layer in `sweep_layers.json`, `chain` runs it per layer, `--skip-objects`); new migration 4 creates `sweep_ctl.object_log`. See `layers/README.md` and `docs/layers_and_promote.md`.
- **Validators count partitions and objects; everything in a manifest must reach the next layer.** New `Partitions` sheet (parent, partition, rows source / target, index counts, status `OK | ROWCOUNT_MISMATCH | MISSING_IN_TARGET | EXTRA_IN_TARGET | INDEX_MISMATCH | DEFAULT_PARTITION_ROWS`) in Oracle step 08, `validate` and `layers reconcile`, exact per-partition counts, parent = sum of children, per-partition index comparison, separate totals (tables, partitioned parents, partitions, views, other objects); `layers check` item **manifest completeness** (a / b / c, FAIL; `chain` stops before a hop on it) and item **objects** (WARN); **post-promote verification** after every promote / chain hop (counts per table and partition, partition indexes, default partitions) with a non-zero exit code and no rollback; gold and VSAM stay informational.
- **`load-obj` (Step 07) applies the indexes of partition children and attaches them to the parent index.** The allowed-table list was built from the data kinds only (tables + partitioned parents), so with a manifest the children's `CREATE INDEX` and the `ALTER INDEX ... ATTACH PARTITION` statements were dropped and the parent `ON ONLY` index stayed invalid. Step 07 now reads all manifest kinds (data load and promote still copy a partitioned table once, through the parent), an ATTACH belongs to the table of the child index it names, and an ATTACH is skipped only when the child index is really attached (`pg_inherits`), so a second run repairs tables that are half done.
- **Dependency scan ignores SQL comments.** The `-- View: ... (Translated from Oracle)` header of every generated view was read as `FROM oracle`, so every view of the objects manifest listed a table `<schema>.oracle` in `reads` and `layers apply-objects` called it NOT_ELIGIBLE. `scan_text` (objects manifest and `layers scan-models`) now strips `--` and `/* */` comments first (quoted strings and identifiers are kept). An already written `layers/<layer>_objects.csv` keeps its `;<schema>.oracle` entries until they are removed or the file is regenerated.
- **`layers apply-objects --dry-run` tries a view on a view correctly.** Each trial ran alone in a rolled-back transaction, so a view that reads another view of the run failed with "relation does not exist" (the base view had been rolled back). A trial now creates the not-yet-existing objects it reads inside its own transaction (dependencies first) and still rolls everything back; an object that reads one that failed is reported `TRIAL_SKIPPED` instead of repeating the error. A real run was never affected.
- **`promote`: a full copy into an EMPTY keyless table is a plain insert.** A table without a primary key (silver before Step 07 adds the keys) with `promote_mode=upsert` failed with "has no key in silver but promote_mode is upsert", although the target was empty. It is now promoted as a plain insert; a keyless table that already has rows still fails (nothing to match on), with a message that says so.
- **VSAM Step 02 finds files directly under the S3 prefix and stops clearly when it finds none.** With no sub-folders under the S3 path it used the repo's own directories as folders (`data_models`, `docs`, `engine`, ...) and searched `<prefix>/layers/` and the like, so it found nothing; the local-directory fallback now applies only to a run without an S3 path (the folder "" is the prefix itself, and `<prefix>//` is no longer built). Files with an unparseable name were added to the inventory without a `schema_name`, so a run that found only such files ended with `KeyError: 'schema_name'`; the row has the column now, and a run with no VSAM file at all stops with `No VSAM CSV files found under <path> (folders searched: ...)`, exit 1, and writes nothing.
- **Repository layout (moves and renames only, no logic changes):** shared code moved to `engine/` (`core/`, `pipeline/`, `evolution/`, `checks/`, `monitor/`), the tracks renamed `track_oracle/` and `track_vsam/`, `make_package.py` moved from `tools/` to the root (`tools/` removed). Steps still run as modules from the root (`python3 -m track_oracle.oracle_06_load_data`); job names, log names and the monitor output are unchanged. Breaking for anything that imports `sweep_*` modules or uses `oracle/` / `vsam/` paths.
- Version 7.0.0; the changelog file is `CHANGELOG_v7.0.0.md`.

### Tests
- Full suite on Python 3.13 and 3.9; new layout test (`tests/test_modules.py`).

---

## [6.3.1] - 2026-11-28

New file name pattern for the FE SQL files (`fwd-ddl`).

### Changed
- **FE file names are `FE<number>_<description>.sql`** (capital `FE`, the number, one underscore, the description), e.g. `FE1_drop_legacy_column.sql`; it replaces `V<number>__<description>.sql` (clean switch: the old pattern is no longer recognised). Files are still applied in numeric order (`FE10` after `FE2`). `FE1_x.sql` and `FE0001_y.sql` are different numbers and do not clash (they sort side by side); two files with the same number as written are an error (`same number FE1`). A `.sql` file in `fwd_ddl/` that does not match the pattern (an old `V1__x.sql`, a lower-case `fe1_x.sql`) is **ignored with a warning that names it**, never silently.
- Docs (`docs/fwd_ddl.md`, `docs/project_overview.md`, `fwd_ddl/README.md`) and the test file names use the new pattern. Already applied files keep their recorded names in `sweep_ctl.fwd_ddl_log`; a database that applied `V...` files must have them renamed to the new pattern (same content, so the checksum matches) before the next run, otherwise they are treated as new pending files.
- **`layers check` no longer crashes in the "sequences" check** (`IndexError`): an integer column with a plain default and no sequence (`pg_get_serial_sequence` is NULL) and the `max(column)` of an empty table (NULL) both produced a blank line that the CSV reader drops, so the first result row did not exist. Both are now treated as "nothing to compare"; the real check (sequence behind `max(column)` = WARN) is unchanged.
- **The loaders advance identity / serial sequences** (Oracle staged, chunked and fast-bulk loads, VSAM loads): after a file with explicit ids (the day-2 file with plan 420) the sequence is moved to `GREATEST(current value, max(column))` in the same transaction as the rows, never backwards - until now only `promote` did this, so `layers check` warned in bronze ("behind max(column)") while silver and gold were clean. `sequence_sql` moved from `sweep_promote.py` to `sweep_loadpipe.py` (promote imports it from there). An existing bronze database is repaired by the next load of the table.
- **`.gitattributes`: LF line endings for every text file** (`* text=auto eol=lf`, plus the explicit extensions the project uses; `.xlsx` / archives / images stay binary). A Windows checkout, editor or copy can no longer put CR characters into `sweep_stream.sh` (bash: `$'\r': command not found`, `set: pipefail`), `.py` or `sweep*.env` files (a password would get a trailing CR). If an existing copy already has CRLF files, convert them once: `grep -rlI $'\r' --include=*.sh --include=*.py --include=*.env . | xargs sed -i 's/\r$//'` (and `chmod +x sweep_stream.sh`). No file in the repository had to change.
- Version 6.3.1; the changelog file is `CHANGELOG_v6.3.1.md`.

### Tests
- New: the pattern (accepted, ordered numerically, rejected old / lower-case / number-less names), the warning that names an ignored file, `FE1` vs `FE0001` and the duplicate-number error.

---

## [6.3.0] - 2026-11-27

6.3.0: six canonical audit columns (createdby_m / createddate_m nullable, loader session setting), DM01-DM06 real data models, model DDL capture and replay to GB/gold

### Added
- **Six canonical audit columns on every table of every layer** (single source: the new dependency-free module `sweep_audit.py`, re-exported by `sweep_common.py`): `createdby` / `modifiedby` varchar(40) NOT NULL DEFAULT `SESSION_USER`; `createddate` / `modifieddate` timestamp NOT NULL DEFAULT `now()`; `createddate_m` timestamp NULL and `createdby_m` varchar(40) NULL, defaulted from the session setting `sweep.loader`. `createdby` / `modifiedby` are always `SESSION_USER` (never `CURRENT_USER`, never a literal); only `createdby_m` holds a literal, `'dcc_migration'` (Oracle / VSAM loaders and promote of the oracle / vsam tracks) or `'fe_migration'` (data models, FE-created data, promote of model outputs); only the two `_m` columns may be NULL (a third-party insert leaves them NULL). See `docs/audit_columns.md`.
- **Audit trigger:** shared `sweep_ctl.fn_audit_cols()` (migration 3 / `sweep_meta.sql`) and per-table `trg_sweep_audit BEFORE INSERT OR UPDATE` (insert: defaults, `modifieddate = coalesce(modifieddate, createddate)`; update: `created*` kept, the `_m` columns kept unless the session is a loader / model session, `modifiedby := SESSION_USER`, `modifieddate := now()`). Created idempotently on every table the code creates or alters: Oracle step 04, VSAM step 04, the post-step of `fwd-ddl` (after every FE file, on each table it created or altered; FE files stay immutable and run in silver only) and the post-step of the models runner. `sweep_ctl` / `sweep_delta` tables are excluded.
- **Loader session setting:** loader psql sessions run with `PGOPTIONS='-c sweep.loader=dcc_migration'` (`sweep_common.set_loader_tag`, also the fast-bulk `\copy` sessions); promote sets the tag per track (`model_output` = `fe_migration`); a plain session leaves the `_m` columns NULL. **Fast bulk asserts the setting** before the COPY and fails loudly without it.
- **Migration 3** (`python3 sweep.py migrate`): `sweep_ctl.fn_audit_cols()`, `sweep_ctl.model_ddl_history`, the DDL capture event trigger `sweep_capture_ddl` (needs `rds_superuser`; without the privilege it is skipped with a notice and `models run` refuses to start), `model_run_log.ddl_capture`.
- **DM01-DM06 real data models** (`data_models/DM01_program_bank_capacity.py`, `DM02_brokerglpair.py`, `DM03_bank.py`, `DM04_program_bank_rate.py`, `DM05_program_bank_rate_tier.py` - depends on DM04, `DM06_ledger_config.py`), each with a sibling `.analysis.md` and the shared helper `data_models/_dm_support.py`. Standalone (`python3 data_models/DMnn_x.py [--execute]`, dry run by default) and runner-compatible (`--mode full|delta`, `SWEEP_MODEL` header, `SWEEP_MODEL_WORKDIR`, `SWEEP_MODEL_RESULT`). Cleanups: no `CREATED_BY` constant, no `migration_hub`, no `_bkp3` / `_backup` suffixes (DM05 no longer auto-detects a backup table), `bss00099` is `bss00098`, no hard-coded host / user / password (libpq environment). DM01 override `(108, 1707) = 25000000.0000`, DM03's five overrides and its `ALTER TABLE ... ADD COLUMN`, DM02's `hogan_broker_map.csv` (now `data_models/config/dm02_brokerglpair/`; a missing map stops the run, nothing is inserted without it), DM06's nine schemas with `--replace` / `--truncate` are kept. The own-row detection is `createdby_m = 'fe_migration'`. DM03 flips `createdby_m` of a bank it enriches from `dcc_migration` to `fe_migration` (`createddate_m` unchanged).
- **Runner:** discovery accepts the prefix `DM(\d+)[_-]name` next to the numeric prefix (ordered by the number; the model name keeps the dm number, e.g. `dm03_bank`); the models session carries `sweep.loader=fe_migration` and a capture tag; the output-name guard lets a table that the silver manifest lists with track `model_output` be written although it is also an Oracle table (`bcs.bank`).
- **Model DDL capture and replay:** the DDL a model runs in silver (and the audit post-step) is captured per run (`sweep_ctl.model_ddl_history`, stored in `model_run_log.ddl_capture`) and **replayed by promote to gold backup and gold before the rows are copied**: idempotent statements generated from the source catalog (table, missing columns, primary / unique / check constraints, plain indexes, audit trigger), recorded in the target so the next hop replays them too; never drops anything; not counted as drift. On a layer with `allow_ddl=false` it needs `promote --allow-ddl` (`chain --allow-ddl`).
- `layers check` has the check **audit columns**; `layers validate` lists `MISSING_AUDIT_COLUMN` rows (informational). `docs/audit_columns.md` and a new section "Real models DM01-DM06" in `docs/data_models.md`.

### Changed
- The loaders list the six columns explicitly in the INSERT (a value the file carries wins unless it is NULL); an `ON CONFLICT DO UPDATE` sets only the data columns, `modifiedby` and `modifieddate` and never overwrites `created*` / the `_m` columns; the six columns never count in the `IS DISTINCT FROM` guard (a changed `modifieddate` alone is no change any more). Promote copies the six as data (`TOOL_AUDIT_COLS` is the six columns; delta detection, row fingerprints and the models' self-compare ignore them).
- Oracle step 04 and VSAM step 04 / `common_schema` emit all six columns (the old four-column Oracle set and every `CURRENT_USER` default are gone; a source column with an audit name keeps its data with the standard type / default; legacy variants such as `created_at` are never touched). `fn_update_audit_timestamp` / `trg_audit_modified` are replaced by `fn_audit_cols` / `trg_sweep_audit`.
- The tool's own audit trigger `trg_sweep_audit` no longer forces the staged path of `--fast-bulk` (the loaders run with triggers off and set the six columns themselves).
- Version 6.3.0; the changelog file is `CHANGELOG_v6.3.0.md`.

### Removed
- `data_models/37_brokerglpair.py`, its analysis note, `tests/test_brokerglpair.py` and the golden original: replaced by DM02.

### Unchanged
- No `audit-columns apply`, no `--drop-legacy`, no migration of existing tables: the data is reloaded fresh. The Word operations guide is not updated by this release.

### Tests
- New `tests/test_audit_columns.py` (exact column types / defaults, VSAM / Oracle DDL, trigger rules, loader session setting for the staged load and fast bulk, fast bulk without the setting fails loudly, upsert never overwrites `created*` / `_m`, the six excluded from the change guard, audit-named source columns, missing-column check, grep rule: no `CURRENT_USER` for an audit column and no literal other than `dcc_migration` / `fe_migration`), `tests/test_dm_models.py` (header, discovery order, DM05 after DM04, cleanups, dry run is the default, `--execute` writes the six columns, DM02 map file, DM06 `--replace` keeps foreign rows, DM03 `ALTER` and the `createdby_m` flip with `createddate_m` unchanged), runner DDL capture / replay / event-trigger precondition in `tests/test_models.py`, and the `fwd-ddl` post-step in `tests/test_fwd_ddl.py`.

---

## [6.2.3] - 2026-11-27

`--fast-bulk` for tables that arrive as several part files, with a correct delta registry, ledger and promote.

### Changed
- **`--fast-bulk` rule (Oracle Step 06):** the direct COPY path is for **bare** tables, **empty or not**. The "table is not empty" blocker is gone, so every part file of one table (`BSS01001.BROKERACCOUNTDETAIL_202345.csv.gz`, `_202350`, ...) takes the fast path instead of only the first one (the others used to fall back to the slower staged load, with one warning per file). The staged load is used when the table has ANY of: a primary key or unique constraint, a foreign key, a CHECK constraint, **any index** (unique or not, partial, expression, valid or invalid, also on child partitions), **any user trigger** (enabled or disabled), FE loader rules, or a GENERATED ALWAYS identity column in the file. NOT NULL columns, identity BY DEFAULT and serial / sequence defaults do not block. The warning names the object that forced the staged path. `load_table_meta` also returns `indexes` and `all_triggers` (the existing fields are unchanged); `fast_bulk_blockers(meta, header_cols, has_rules)` lost its `table_is_empty` argument. The staged path is unchanged.
- **Rows of a fast-bulk file** are the rows the `\copy` reports (psql `ROW_COUNT`, inside the same transaction); the target table is **never counted** (no `count(*)`: on a table with billions of rows that would take hours). `oracle_load_log.loaded_rows`, the report and the console summary show the rows of the file.
- **Delta registry:** a fast-bulk file is always registered as a **full copy** (`rows_inserted` = rows of the file, `rows_updated` 0, `rows_total` = rows of the file, no delta table), also into a non-empty table; the sequence number is taken under the same advisory lock the staged path uses, right before the insert, so two workers loading two parts of one table copy in parallel and each gets its own sequence number and its own rows.
- **Ledger (`load_history`):** `rows_read` = `rows_inserted` = rows of the file. `rows_before` is 0 only when the table was empty before the COPY and no other load of the table committed its history row in the meantime; otherwise NULL. A table with history but no baseline is reported by the ledger check as informational **`LEDGER_BASELINE_UNKNOWN`** instead of `LEDGER_MISMATCH` (Oracle Step 08, VSAM Step 07, `validate`).
- **`promote`:** a run of consecutive full-copy registry entries of one table (the part files) is now **one** apply - the whole source table is copied once per hop, not once per part. The target registers every covered sequence (rows 0, message "covered by the full copy of delta N"), so the next hop sees them in strict order. Captured deltas, a lone full copy and `promote --full` are unchanged.
- Version 6.2.3; the changelog file is `CHANGELOG_v6.2.3.md`.

### Unchanged
- The staged and chunked loads, FE (fwd-ddl), models, layers and the delta design.
- One consequence to know: Step 04 attaches the audit trigger and Step 07 applies keys, indexes and triggers after the first load, so a reload of such a table (it is no longer bare) uses the staged load.

### Tests
- New: the blocker rule (pure, every blocker alone, non-blockers), every blocker on a real table (primary key, unique constraint, foreign key, CHECK, plain / partial / expression / invalid index, index on a child partition, enabled / disabled trigger, GENERATED ALWAYS in the file, FE rule) with the log naming the object, `load_table_meta` indexes and triggers, a bare non-empty table (rows appended, per-file counts, full-copy registry entry, ledger row, baseline unknown, no `count(*)` on the target), baseline logic and ledger match (also after a manual truncate), two part files loaded by two workers at the same time (3 rounds), a bad row failing only its file, a partitioned parent (rows counted over the leaf partitions, verified against `pg_stat_xact_user_tables`), and `promote` copying several full-copy entries once with the next hop still working.

---

## [6.2.2] - 2026-11-27

Fix: inline NOT NULL columns of the Oracle dump were lost in bronze, and the Oracle Step 08 validator reported 126 false `NULLABILITY_MISMATCH`.

### Fixed
- **Oracle Step 01:** NOT_NULL constraint rows were created only from `ALTER TABLE ... MODIFY ... NOT NULL`; a column declared `NOT NULL` inline in `CREATE TABLE` (for example `"ACCOUNT_NO" VARCHAR2(16) NOT NULL ENABLE`, `"BALANCE" NUMBER(15,2) DEFAULT 0 NOT NULL ENABLE`) produced none, so Step 04 never generated its `SET NOT NULL` and the bronze table was nullable. Every NOT NULL column now gets ONE `NOT_NULL` row (`NN_<table>_<column>`, same shape as the MODIFY rows); a column that both declare is written once. Primary-key and identity columns get none (the key / identity already enforces it). Partitioned tables work as before.
- **Oracle Step 08:** the expected nullability was the `CREATE TABLE` flag only, so a column that `ALTER ... MODIFY` made NOT NULL (and that PostgreSQL correctly has as NOT NULL) was flagged. A column is now NOT NULL when the CREATE TABLE says so OR a NOT_NULL constraint row exists; PostgreSQL is compared with that combined value. The FE overlay (`FE_CHANGED` / `FE_ADDED` / `FE_DROPPED`) is unchanged.
- **Oracle Step 08, constraint comparison:** `NOT_NULL`, `DEFAULT` and `RAW_ALTER` rows are column rules, not constraints of `pg_constraint`; they were counted as `MISSING_CONSTRAINT_IN_PG` (the 12 missing constraints of the test run are most likely these - they no longer appear, so what is still listed is a real difference). They are checked by the column comparison.

### Changed
- **Step 08, CHECK constraints** that are `NOT VALID` on purpose (Step 04: "validation is skipped per policy") are reported `NOT_VALIDATED_BY_POLICY`: informational, not a discrepancy, counted as matched, and shown in a new Executive Summary line. An unvalidated foreign key is still `CONSTRAINT_NOT_VALIDATED`.
- Version 6.2.2; the changelog file is `CHANGELOG_v6.2.2.md`.

### Not changed (by decision)
- `--fast-bulk` stays a direct `COPY`: one NULL in a NOT NULL column fails the whole file (nothing is loaded). The staged and chunked loads reject such rows into `sweep_ctl.load_rejects` (one rejected row per source row), unchanged.

### Tests
- New: the Step 01 parser (inline NOT NULL, `DEFAULT ... NOT NULL ENABLE`, MODIFY, de-duplication, primary-key / identity / partitioned tables), Step 01 output on a dump with the `BSS01001.ACCOUNT` example, Step 04 `SET NOT NULL` for every NOT NULL column, the Step 08 nullability comparison (inline + MODIFY), the constraint comparison (column rules skipped, CHECK informational, FK still a discrepancy), NULLs in NOT NULL columns in the staged, chunked and fast-bulk loads.

---

## [6.2.1] - 2026-11-25

Fix for "could not extend file ... No space left on device" when loading a very big Oracle file (the staged path kept the whole file in local temp tables), a faster `--fast-bulk`, and a row-count fix. Re-implemented on the 6.2 design (delta capture, ledger, FE rules, promote) from the 5.4.1 / 5.4.2 changes of branch01.

### Changed
- **Chunked staged load (Oracle Step 06):** files of at least `--chunk-min-mb` (default 256 MB compressed) are staged in chunks of `--chunk-rows` records (default 2,000,000; `0` = never chunk) inside the **same single transaction**. The rows are fed through the psql script (`\copy ... FROM STDIN`); each chunk is validated and applied, then `_raw` / `_stg` are emptied. The counters carry a chunk suffix and are **summed**: the row-count check, the reject limit, the ledger rows of `sweep_ctl.load_history` and the delta registration see the totals of the whole file, identical to an unchunked load. The delta is captured under **one sequence number with one `delta_registry` entry per file** (the union of all chunks, `_row_no` increasing from chunk to chunk so `promote` applies a key that occurs in two chunks in order); the full-copy rule (empty table or `--full`) is unchanged. FE column rules work in chunks. One difference from a single pass, as designed in 5.4.1: a duplicate key in two different chunks is applied as an update (last row wins) instead of being dropped as `DUP_IN_FILE`; the loaded data is the same. `promote` never chunks. New flags `--chunk-rows` and `--chunk-min-mb` on `sweep.py oracle load-data` and the Oracle load module; the report column `load_path` shows `fast bulk` / `staged` / `staged, chunked`.
- **`--fast-bulk` accepts tables with NOT NULL and identity columns** (it was silently skipped for them, so the staged path filled the temp storage). `COPY` enforces NOT NULL itself (one NULL fails the file); identity columns are `GENERATED BY DEFAULT`. Primary / unique keys, CHECK, foreign keys, a non-empty table, FE column rules and a `GENERATED ALWAYS` identity column in the file still use the staged path, and **the log says why** (`--fast-bulk skipped for schema.table - using the staged load: ...`, `fast_bulk_blockers`). A fast-bulk load still registers one full copy and writes its ledger row (baseline reset).
- Staging code split into `staged_prologue` / `staged_chunk` / `staged_epilogue` (`build_staged_script` keeps its signature and unsuffixed counters, so `promote` is unchanged); `run_psql_script_stream`, `csv_chunks` and `chunked_script` added; `parse_output` handles repeated echoes.
- Version 6.2.1; the changelog file is `CHANGELOG_v6.2.1.md`.

### Fixed
- **"Row count check failed: N rows read but N+k accounted for"** (Oracle Step 06, VSAM Step 06, `promote`): `rejected` (and `dup`) were counted as rows of the temp reject table, which holds one entry per *reason*. A source row that broke several rules at once (two empty NOT NULL columns, NOT NULL + CHECK, ...) was counted several times. Rejected rows are now counted **once per source row** (`count(DISTINCT row_no)`); every reason is still listed in `sweep_ctl.load_rejects`.

### Not changed
- VSAM Step 06 still stages whole files; `promote` never chunks; no change to FE (fwd-ddl), models, layers or the promote design.

### Tests
- New: chunked == single pass (table, delta, registry, ledger, rejects), one registry entry and one sequence per file, full copy for an empty table / `--full`, duplicate keys and alternate-key conflicts across chunk boundaries, quoted newlines at chunk edges, reject limit and truncated stream across chunks, FE column rules in chunks, fast-bulk eligibility with registry and ledger, a row with several violations counted once (Oracle, chunked, VSAM, promote), the single-pass script unchanged for promote, the new flags forwarded by `sweep.py`.

---

## [6.2.0] - 2026-11-25

**FE (forward-engineering) SQL files never run in bronze any more.** Bronze stays the raw mirror of the source; the FE files are applied in **silver** and moved on silver -> gold_backup -> gold. See `docs/fwd_ddl.md`.

### Changed
- **`fwd-ddl`** refuses bronze: `apply --layer bronze`, `promote --from bronze ...` and `check --layer bronze` exit with code 2 (`FE files are never applied in bronze`); `status` says so for bronze and, like `check`, lists only silver, gold_backup and gold without `--layer`. `--allow-ddl` is still required on gold_backup and gold. The `layers` pragma defaults to silver, gold_backup and gold.
- **`promote` applies the FE rules of the TARGET layer** (`sweep_ctl.fwd_ddl_rules`: `ignore-column`, `rename-column`, `default-column`, `skip-table`) while it stages a delta, so a bronze delta keeps loading into an FE-changed silver table. A source column that is missing in the table and has no rule is still schema drift (the message now names the pragmas); a `skip-table` table is reported `SKIPPED`. The Oracle and VSAM Step 06 loaders load bronze and have no FE rules any more (an unknown column fails the file).
- **FE gate of `promote`:** only between FE layers (silver -> gold_backup, gold_backup -> gold) while the target has pending FE files the source already applied; bronze -> silver is never gated.
- **`chain` order:** load bronze -> promote bronze -> silver -> `fwd-ddl apply` (silver) -> data models -> `fwd-ddl promote` + promote gold_backup (deltas and model outputs) -> `fwd-ddl promote` + promote gold. It never runs the models while silver has pending FE files; `--until silver` stops after the silver FE files.
- **`monitor --layer bronze`** shows `pending FE files: n/a`. `validate` / the validation steps classify `FE_*` differences from silver downwards; bronze has none.
- Version 6.2.0; the changelog file is `CHANGELOG_v6.2.0.md`.

### Tests
- FE tests now apply in silver; new tests: bronze refusal (apply / promote / check / status), promote applying ignore / rename / default / skip rules and still failing on a source column without a rule, the FE gate only between FE layers, the new chain order, and a bronze loader that ignores a stray rules row.

---

## [6.1.0] - 2026-11-25

Adds the **FE SQL files**, the **validation / ledger / monitor** features and the **data models inside the repository** on top of the 6.0.0 medallion chain. Schema first (FE files), then data (promote), then the models, then the next layer. See `docs/fwd_ddl.md` and `docs/data_models.md`.

### Added - FE SQL files (`sweep.py fwd-ddl`, `fwd_ddl/`, `docs/fwd_ddl.md`)
- **`fwd_ddl/V<n>__<description>.sql`**, structure only, applied in numeric order in **every layer**; an applied file is **immutable** (SHA-256 in `sweep_ctl.fwd_ddl_log`), one transaction per file, the real catalog difference is recorded in `sweep_ctl.fwd_ddl_changes`. Data statements are refused without `--allow-data`.
- **`fwd-ddl status | apply | promote | check`**; `apply --dry-run` rehearses all pending files in one rolled-back transaction; `--allow-ddl` is required on gold_backup and gold (status and check are read-only and need no `--layer`).
- **Pragmas** `layers`, `ignore-column`, `rename-column old -> new`, `default-column = expr`, `skip-table`, `no-transaction`. The rules go to `sweep_ctl.fwd_ddl_rules`; **Oracle and VSAM Step 06 read them** (an unknown column still fails and the message names the pragmas; `--dry-run` now reads each file header and runs the plan check).
- **Compatibility check** (BLOCK): a source column neither in the table nor covered by a rule; a NOT NULL column without default that the source lacks; a dropped table without a `skip-table` rule. `--force` overrides.
- **Order:** bronze load -> fwd-ddl bronze -> fwd-ddl + promote silver -> models -> gold_backup -> gold. Data `promote` refuses a hop while the target has pending FE files the source has applied (`--ignore-pending-fwd`). Steps 05 / 07 report `FE_CHANGED` instead of recreating or failing on objects an FE file dropped or changed.
- **Migration 2** (`sweep_migrate.py`, both `sweep_meta.sql`): `fwd_ddl_log`, `fwd_ddl_changes`, `fwd_ddl_rules`, `load_history`, `model_run_log`.

### Added - validation and monitor
- **`sweep_ctl.load_history`:** one append-only row per load attempt (Oracle Step 06, VSAM Step 06, promote), written inside the load transaction, with `rows_before` as the ledger baseline; a failed attempt gets a FAILED row.
- **Ledger check** (Oracle Step 08, VSAM Step 07): `count(table) == rows_before + sum(rows_inserted)`; `LEDGER_MATCH` / `LEDGER_MISMATCH` in `Row_Count_Audit` / `RowCounts` and a `Ledger` sheet; a keyless VSAM table is compared with its latest snapshot.
- **FE overlay:** differences that an applied FE file explains are `FE_ADDED` / `FE_CHANGED` / `FE_DROPPED`, count as PASS and are listed in the new `FE_Changes` sheet (Oracle Step 08, VSAM Step 07, `layers reconcile`, `layers check`, `validate`).
- **`sweep.py validate --layer L [--tables] [--exact]`:** one Excel report with a verdict per layer (bronze = Oracle 08 + VSAM 07 + ledger; the others = reconcile + schema comparison + ledger).
- **`sweep.py monitor --layer L`:** layer and database in the header, a compact last-promote line and the pending FE files.

### Added - data models inside the repository (`data_models/`, `sweep.py models`, `docs/data_models.md`)
- **Runner `sweep_models.py`:** each model is a script `data_models/<NN>_<name>.py` run in its own subprocess (cwd = repository root) with **only the silver credentials** and the contract variables (`SWEEP_LAYER`, `SWEEP_RUN_ID`, `SWEEP_MODEL`, `SWEEP_MODE`, `SWEEP_MODEL_WORKDIR`, `SWEEP_MODEL_CONFIG`, `SWEEP_INPUT_DELTAS`); it ends with `SWEEP_MODEL_RESULT {json}`; timeout `SWEEP_MODEL_TIMEOUT` (default 6 h); logs in `data_models/logs/`.
- **Header** `SWEEP_MODEL = {name, inputs, outputs, depends_on, delta_strategy, timeout, update_key}` read with `ast.literal_eval`; optional `data_models/models.json`; static-scan fallback with a warning.
- **`models list | run | status`**; numeric prefix + `depends_on` order, `--workers`, cycle detection; a failed model blocks only its dependents (SKIPPED). A model runs when it never succeeded or an input received a delta or FE change since its last SUCCESS; a failed run does not advance its input sequences (`sweep_ctl.model_run_log`).
- **Preconditions:** no pending FE files in silver, no PENDING / FAILED bronze -> silver delta of the inputs (`--skip-promote-check`), inputs exist and the layer guard passes, outputs exist. After a run every output must exist and have a primary key or be `insert_only`. **Output guard:** an output with the name of a loaded table fails that model before it writes anything.
- **`promote --from silver` refuses a model output** whose model has no SUCCESS newer than its silver input deltas (`--ignore-model-status`); `chain --skip-models` promotes without running them.
- **`data_models/37_brokerglpair.py`** (`bss00098.stg_genledgeinterface_v` + `bcs.broker` -> `bcs.brokerglpair`): adapted without changing its core logic (golden comparison with the original in the tests), libpq connection, generated files in the work folder, `hogan_broker_map.csv` in `data_models/config/brokerglpair/`, **update in place** on `(hogan_product_code, total_number)` instead of the destructive `--replace`: insert missing keys, update rows DATA_MIGRATION created only where a value differs, leave foreign rows (`skipped_foreign`), never delete; result line with `inserted`, `updated`, `unchanged`, `skipped_foreign`, `affected_source_rows`. The key could not be verified against real data: the script fails loudly on a non-unique key.

### Changed
- **`chain [--until bronze|silver|models|gold_backup|gold] [--skip-models] [--models a,b] [--force-models] [--allow-ddl]`** now follows the order: load bronze -> fwd-ddl bronze -> fwd-ddl + promote silver -> **models** -> fwd-ddl + promote gold_backup (deltas and model outputs together) -> fwd-ddl + promote gold; it never goes past silver while silver has pending FE files; a failed model stops it.
- **`layers reconcile`:** only columns of the same type are compared (type differences reported separately as `TYPE_DIFFERENCE`), VSAM tables are **enforced in silver**, and **gold uses a superset check** (every gold_backup key still exists in gold, `count(gold) >= count(gold_backup)`, keys streamed through the cross-database pipe, 1 percent sample or `--exact`). `layers check` does not call FE-dropped columns drift.
- **`layers scan-models`** defaults to `data_models/` and prefers the `SWEEP_MODEL` header; `layers init-manifests` writes the same drafts and `models_scan.json` lists outputs that collide with a loaded table.
- **`promote`** gains `--ignore-pending-fwd` and `--ignore-model-status`.
- **VSAM Step 06** now fails a file with an unknown column (it was silently dropped); the message names the FE pragmas. The fallback korg map of `vsam/common_mapping.py` maps `099` to `bss00098` (it was `bss00099`; the source schema of the data models is always `bss00098`).
- Version 6.1.0; the changelog file is `CHANGELOG_v6.1.0.md`.

### Not done on purpose
- The data models never truncate, drop or delete and re-insert (they update in place); FE files are structure only (data statements need `--allow-data`); no automatic DDL on gold or gold_backup (FE files there need `--allow-ddl`).

### Tests
- New: FE files (parsing, immutability, pragmas, compatibility check, dry-run, promote / chain gating), loader rules, `load_history` and the ledger, the FE overlay, reconcile types / superset / FE, `validate`, `monitor --layer`, the model runner (header, order, cycles, preconditions, contract, delta mode, failures, output checks, promote gate, chain) and `37_brokerglpair.py` (golden comparison with the original, update in place, key checks, delta mode).

---

## [6.0.0] - 2026-11-22

The target becomes a **medallion chain of four databases in one Aurora cluster** (bronze SWEEPB -> silver SWEEPS -> gold_backup SWEEPGB -> gold SWEEPG). S3 is read once, into bronze; the other layers are filled by `promote` from the previous layer. Every step gets the same targeting flags and merge-safe outputs, and the load log is split per track. See `docs/layers_and_promote.md` and `docs/targeting_and_outputs.md`.

### Added - layers, promote, migrate
- **Layer profiles** (`sweep_layers.json`, `sweep_layers.py`, `sweep.<layer>.env.sample`): `--layer {bronze,silver,gold_backup,gold}` is **required** on every step that touches a database (`SWEEP_LAYER` may supply it, except for gold); a step **refuses to run when the connected database is not the layer's database** (exit code 3). `allow_ddl=false` on gold_backup / gold: Steps 04, 05, 07 (Oracle) and 04, 05 (VSAM) refuse to run without `--allow-ddl`. Step 06 loads **bronze only**. Generated DDL goes to per-layer folders.
- **Manifests** `layers/<layer>_tables.csv` (`track`, `schema`, `table`, `promote_mode`, `conflict_policy`, `enabled`): a layer only touches tables of its own manifest. `sweep.py layers init-manifests` drafts them; `sweep.py layers scan-models --models-dir <path>` scans data-model scripts and drafts the silver VSAM list and the model output tables for **human review** - nothing is applied automatically (6.1.0: the models live in `data_models/` and the scan reads their headers).
- **Delta capture** (`sweep_delta.py`): while bronze loads, the rows actually applied (after the only-if-different filter) are copied into unlogged `sweep_delta."<schema>__<table>"` tables and registered in `sweep_ctl.delta_registry` (strictly increasing sequence per table). An empty target table or `--full` registers a full copy instead (no second copy of the data). New `--full` flag on Step 06.
- **`sweep.py promote --from L --to L`** (`sweep_promote.py`): one hop, parent-first level by level, transport `\copy ... FROM PROGRAM 'psql ... COPY ... TO STDOUT'` with a Python-pipe fallback (`--transport stream`), the same staged script as Step 06, one transaction per table, `sweep_ctl.promote_log`, own delta for the next hop; deltas strictly in sequence order, gated layer by layer (gold only after gold_backup), failures stop only that table's chain, idempotent and resumable. `--dry-run` (inserted / updated / unchanged per table), `--full`, `--status` (delta x layer matrix), `--purge` (after every layer applied a delta plus `SWEEP_DELTA_RETENTION_DAYS`, default 14). Model outputs are upserted on the key, changed rows only; keyless outputs are skipped unless `insert_only`; `replace` (VSAM keyless, silver) is refused on gold and gold_backup. `postgres_fdw` was evaluated and not used (needs an extension and server objects in every database).
- **Gold safeguards:** schema-drift check before every table (missing column fails that table, extra NOT NULL column without default fails and is listed, no automatic ALTER), conflict policy per table (`source_wins` / `keep_target`), identity / serial sequences advanced to `GREATEST(current, max(column))` and never backwards, `trigger_mode` per layer (FE / application triggers do not fire during pipeline loads), short `lock_timeout` (5 s) + `statement_timeout` with retry and backoff, one small transaction per table.
- **`sweep.py chain [--until L]`**: load bronze from S3, then promote silver -> gold_backup -> gold, stopping at the first failure (`--until gold_backup` stops for review). 6.1.0 adds the FE and data-model stages.
- **`sweep.py migrate [--layer X | --all-layers] [--dry-run]`** (`sweep_migrate.py`): versioned, idempotent, transactional migrations recorded in `sweep_ctl.schema_version`. Migration 1 creates the two log tables, copies the old `load_log` (renamed `load_log_legacy`, never dropped), adds `track` to `load_rejects` / `load_audit`, creates `delta_registry`, `promote_log`, `schema_version` and the `sweep_delta` schema. Both `sweep_meta.sql` files create the same objects for a fresh install. Step 06 and `promote` refuse to run on an unmigrated database.
- **`sweep.py layers reconcile --from L --to L [--tables] [--exact]`**: per-table row counts + key hash (exact or 1 percent sample), Excel report, exit code. **`layers check [--layer X]`**: reachable, PostgreSQL >= 16, `session_replication_role` privilege, migrated, drift summary, sequence status.

### Added - targeting and merge-safe outputs
- **Uniform targeting flags in every step** (`sweep_targeting.py`): `--tables`, `--schemas` (aliases `--owners`, `--schema`), `--exclude-tables`, `--file` / `--filename`, `--company`, `--copybook`, `--dry-run`. Gaps filled: Oracle 05 / 07 `--tables`, VSAM 01 `--copybook`, VSAM 04 / 05 `--tables` / `--schemas`, VSAM 06 `--file` / `--filename` / `--exclude-tables`. Selectors are validated up front: unknown table, no matching file or unparseable name = clear message and exit code 2 before anything runs. `run-all` passes the selectors on.
- **Merge-safe outputs** (`sweep_merge.py`, `sweep_ddlfrag.py`): a targeted run replaces only its own rows / keys / fragments in the file maps, `vsam_03_type_gate.json`, gate outputs, Step 01 metadata CSVs, the VSAM load matrix and column map; generated DDL is written **per table** (fragment + manifest) and the per-schema scripts are assembled from the fragments. A run without filters is a full run and replaces everything. Writes are atomic and locked, one `.bak` is kept, merged CSV rows carry `_run_id` / `_updated_at`, JSON entries a `_meta` block, and the log says `targeted run: merged N entries, kept M`.

### Added - tooling
- **`tools/make_package.py`**: builds `fdicsweep_package_v<version>.docx` (all git-tracked files as zip + base64 with PowerShell / python3 extract commands) and verifies the extraction against `git ls-files`.

### Changed
- **VSAM type gate `--rows N|all`** (Step 03, also on `sweep.py vsam type-gate`, `vsam run-all`, `run-all`): rows read per file. Default is `VSAM_ANALYZE_MAX_ROWS` (all rows when unset or 0); `--rows all` checks every row even when the variable is set. `sweep.env.sample` and the layer samples set `VSAM_ANALYZE_MAX_ROWS=1000`.
- **Separate load log tables:** `sweep_ctl.oracle_load_log` (PK `uri`) and `sweep_ctl.vsam_load_log` (PK `uri, target_schema`, the **real URI** - no more `<uri>#<schema>`, no `#` stripping); `LOAD_LOG_TABLE` is replaced by `ORACLE_LOAD_LOG_TABLE` / `VSAM_LOAD_LOG_TABLE`. `load_rejects` and `load_audit` stay shared and get a `track` column.
- **"Already loaded" also requires a non-empty target table** (Oracle and VSAM Step 06, Oracle Step 08): an unchanged file whose table was truncated by hand is loaded again. A keyless VSAM table still reloads all its files when any changed.
- **VSAM Step 04 never applies a key taken from the Step 03 profile** (the old `pk_cols` fallback is gone): only the copybook KEY group (all key columns ACCEPTED) or `korg_overrides`; a source without a trusted key is created and loaded without a primary key.
- The VSAM load log CSV is now `<db>_vsam_06_load_log_<run_id>.csv`; the leftover `get_pipeline_mode` / `VSAM_MODE` helper is removed.
- Version 6.0.0; the changelog file is `CHANGELOG_v6.0.0.md` (renamed `CHANGELOG_v6.1.0.md` with 6.1.0).

### Not done on purpose
- No row is ever deleted by the pipeline in any layer (no delete logic for keys missing from a newer snapshot); no option to bulk-load Day-1 with keys applied first; foreign keys are never disabled (parent-first ordering instead); no automatic ALTER / DDL on gold or gold_backup; QA databases are never copied to PROD.

### Tests
- New: targeting selectors, merge safety (byte-identical other entries, concurrent runs, atomic writes, full run replaces), targeted Oracle 01-04 and VSAM 01-07 runs, log-table migration (legacy rows, idempotency, rollback, fresh vs migrated schema), layer guard, manifests and model scan, delta capture, the promote chain over four temporary databases (apply order, gating, idempotent re-run, drift, keep_target, sequences, replace refusal, model outputs, stream transport, lock timeout, purge), reconcile / check / migrate commands, hand-truncated tables. Integration tests create temporary databases and skip when no PostgreSQL is reachable.

---

## [5.4.0] - 2026-11-19

Oracle Step 06 refinements, a VSAM Step 06 rewrite on the same workflow, and housekeeping.

### Removed
- **VSAM `--mode {default,data}`**: only the former `default` behaviour remains (primary keys are always applied before loading). The `DIRECT_INSERT` branch of the load strategy is gone.
- **`--latest-only` / `--latest-version-only`** (VSAM Steps 02, 03, 06, `sweep.py`, report field `latest_only_mode`): "newest version per (company, source file)" is now **always on** - VSAM files are full snapshots.
- **`VSAM_VERSION_MODE`, the load-policy code and the `loadpolicy_overrides` sheet** of `vsam_master_overrides.xlsx` (`version_mode_for`, `load_policy`, `load_policy.csv`).

### Changed - Oracle Step 06
- **`--max-rejects` now defaults to `0`**: valid rows always load; rejected rows never fail a file. Only technical errors (a row-count mismatch, a broken stream) roll a file back. `--max-rejects N` still fails a file that reaches N rejects.
- **Only rows that differ are updated:** `ON CONFLICT (key) DO UPDATE ... WHERE (target columns) IS DISTINCT FROM (file columns)`. A `modifieddate` / `modifiedby` that comes from the file counts as a change; values the tool sets itself are not compared. `unchanged` = identical rows (not touched); the row-count check still balances. Inserts and updates are now told apart by the keys that existed before the statement, so the counts are also correct on **partitioned tables** (`RETURNING xmax` failed there with "cannot retrieve a system column in this context").
- **Parent tables first** (`oracle/oracle_06_order.py`): the load order comes from the foreign keys extracted in Step 01 (plus live FKs in PostgreSQL) and runs **level by level** - all files of a level finish before the next level starts, parallel workers inside a level; self-references and cycles share a level. Foreign keys stay on and the `FK_MISSING` check stays. `--fast-bulk` loads smallest to largest instead. New `load_level` column in `File_Execution_Details`.
- **New / re-delivered S3 files are detected by S3 metadata, not just by URI:** Step 02 writes `s3_last_modified`, `s3_etag`, `s3_size` to the file map; `sweep_ctl.load_log` gets the same three columns (`ALTER TABLE ... ADD COLUMN IF NOT EXISTS` in both `sweep_meta.sql` files and the VSAM control DDL); a file is already loaded only if its status is `SUCCESS` and all three values equal what S3 reports now. Step 06 checks the object (HEAD) right before loading and stores what it saw; Step 08 uses the same comparison (`s3_files_current / changed / pending`, parity status `S3_CHANGED_NOT_RELOADED`). `--reload`, `--file`, `--filename` still force a load. `load_log` stays one row per URI. Rows loaded by earlier versions (no metadata) are treated as loaded; use `--reload` to re-verify them.

### Changed - VSAM Step 06 (rewrite, same workflow as Oracle)
- **Staged, set-based, one transaction per file** (`vsam/vsam_06_pipeline.py`): bulk `\copy` into a raw temp table (columns via the Step 02 column map), validation and routing in SQL, upsert, row-count check (`read = inserted + updated + unchanged + rejected + duplicates`), `load_log` rows, `COMMIT`. No more 10,000-row `INSERT ... VALUES` batches; a failed file leaves no partial data.
- **Schema routing in SQL:** `korg` last 3 digits -> active schema; unmatched, sentinel or inactive values -> `bcs`; files without copybook and korg go entirely to `bcs`.
- **Keys:** only the copybook KEY-group key (every key column ACCEPTED) or a `korg_overrides` key is applied - never a guessed one. A key that cannot be applied (duplicates, key columns missing from the file) is an **error**: Step 03 reports `PK_ERROR` (the key stays visible instead of silently becoming "no PK"), Step 06 does not load the source. A file without a copybook is loaded keyless. Step 03's uniqueness check ignores blank / placeholder keys (they are rejected at load).
- **Keyless tables (snapshot replace):** all files of one keyless table are loaded in a **single transaction on one connection** (several `\copy` into temp tables, `TRUNCATE` + `INSERT`, `load_log` rows, `COMMIT`); if any file fails, the table keeps its old data. The persistent `<table>__sweep_stg` table is gone. An older snapshot never overwrites a newer one; partial runs still need `--force-truncate`.
- **Bad values are rejected, not NULLed:** `BAD_VALUE` (detail = column and value) goes to `sweep_ctl.load_rejects`. Dates such as `9999-12-31` are valid and kept.
- **Blank / placeholder key rows are reported:** every skipped row is written to `load_rejects` with `PK_BLANK`, `PK_SENTINEL` or `ALL_NULL` and the row as JSON. New sheets `Reject_Summary` and `Rejected_Rows`; `LoadSummary` gains `inserted`, `updated`, `unchanged`, `rejected by reason`, `duplicates dropped`.
- **`--max-rejects` (default 0)** and **`--reload`** are available for VSAM. Unchanged files (S3 LastModified + ETag + size) are skipped; a keyless shared table reloads **all** of its files when **any** of them changed, keyed tables load only the changed ones. Keyed tables never delete rows that are missing from a newer snapshot (intentional).
- Shared building blocks moved to `sweep_loadpipe.py` (reject table, upsert SQL, table metadata, output markers) and `sweep_s3meta.py` (S3 metadata).

### Added
- **PostgreSQL 16+ start-up check** (`check_postgres_version`) in both Step 06 loaders and `sweep.py check`, with a clear message (`pg_input_is_valid` is required).
- **Cleaner end-of-step summary:** every step now ends with one compact, aligned summary block (a single log record with dotted leaders, grouped sections for Steps 06) instead of a box of separate log lines.
- Tests: parent-first ordering, `IS DISTINCT FROM` counts (incl. partitioned tables), S3-metadata change detection, VSAM staged load (one transaction, no partial data), `BAD_VALUE` / `PK_*` / `ALL_NULL` rejects, keyless shared-table replace, SQL ports of the Python PK / routing rules, version check, summary format.

### Fixed
- User-facing messages and help texts say `python3` (Amazon Linux), e.g. `python3 sweep.py oracle gate`.
- `python3 sweep.py oracle gate` hint in Step 06 pointed to a non-existent `gate` top-level command.

---

## [5.3.0] - 2026-11-19

Oracle Step 06 robust load release. The VSAM track is unchanged apart from the shared control-schema DDL.

### Added
- **Triggers are off while code loads data.** Each file load runs `SET LOCAL session_replication_role = replica` (transaction-scoped, no table lock), so user triggers do not fire and are back on automatically at commit/rollback. When the role may not set it (non-superuser), the load falls back to `ALTER TABLE ... DISABLE TRIGGER <name>` / `ENABLE TRIGGER` inside the same transaction (locks the table until commit; needs ownership). `--trigger-mode auto|replica|disable` (default `auto`, probed once per run). `modifiedby` / `modifieddate` are set explicitly on updates because the audit trigger no longer runs.
- **Alternate / composite unique keys** are part of dedup and conflict handling: duplicates inside a file are collapsed on the conflict key (last row wins); a row whose alternate key already belongs to a *different* existing row is rejected (`ALT_KEY_CONFLICT`) rather than updating the wrong row.
- **Relaxed staging + validation of staged rows.** The stage table has no NOT NULL / CHECK / defaults; rows are validated before touching the target for `NOT_NULL`, `CHECK`, `BAD_VALUE` (`pg_input_is_valid`, PostgreSQL 16+), `FK_MISSING`.
- **Bad rows are reported, not fatal.** Rejected rows are stored in `sweep_ctl.load_rejects` (reason, detail, row number, row as JSON) and shown in new Excel sheets `Reject_Summary` and `Rejected_Rows`; the file still loads in **ONE transaction** (data + `load_log` commit together). A file **fails and rolls back completely when 10 rows are rejected** (`--max-rejects N`, default 10, `0` = never fail); in-file duplicates are not failures. Files with rejects below the limit stay `SUCCESS` and the exit code is unchanged.
- **Row-count reconciliation** per file: `read = inserted + updated + unchanged + rejected + duplicates`; a mismatch aborts and rolls back the file. New columns in `File_Execution_Details`: `rows_read`, `rows_inserted`, `rows_updated`, `rows_unchanged`, `rows_rejected`, `duplicates_dropped`; new Summary metrics.
- **One pipeline for every load** (always staged, new module `oracle/oracle_06_pipeline.py`). `--fast-bulk` opts in to the old direct `COPY` for empty tables without constraints (fastest initial load; one bad row fails the file).
- `sweep_ctl.load_rejects` added to both `sweep_meta.sql` files; new tests `tests/test_oracle_load_pipeline.py`.

### Changed
- `oracle_06_load_data.load_single_file` returns a `LoadOutcome` (status, rows, seconds, error + counts).
- Staging temp tables live on instance-local storage, so size ~ file size; use `--fast-bulk` for very large initial loads.
- Version 5.3.0; changelog renamed `CHANGELOG_v5.4.0.md`.

---

## [5.2.1] - 2026-11-19

### Changed
- **VSAM `LoadSummary` sheet:** `records loaded in mapped schema` and `records loaded in unmapped schema` now list the count per schema instead of one total, e.g. `bss01104 = 20, bss01112 = 34` (sorted by schema, blank when nothing was loaded). The `bcs` column, `load %` and the `SchemaBreakdown` sheet are unchanged.
- **Error messages in the Excel reports are no longer cut at 100-300 characters.** They are kept whole up to **1,000 characters** per cell (`sweep_common.clip_error`; longer text ends with `...[+N chars]`). Fixed in: Oracle Step 06 (was 300 and only the *last line* of psql's output - now the full ERROR/DETAIL/CONTEXT text), Oracle Step 07 (200 / 250), Oracle Step 05, VSAM Step 06 (300 / 200), VSAM Step 03 (200), VSAM Step 01 (100). The VSAM `skipped/failed reason` summary is clipped the same way; the "first 5 skipped rows" sample is unchanged.
- Version 5.2.1; changelog renamed `CHANGELOG_v5.2.1.md`.

---

## [5.2.0] - 2026-11-18

VSAM column handling and loading release. The Oracle track is unchanged.

### Added
- **Header-to-copybook column mapping in VSAM Step 02** (`vsam/common_colmap.py`). VSAM files always have a header row whose names and order differ from the copybook, so every S3 header is matched to a copybook column:
  - precedence: `column_overrides` sheet (new, in `vsam_master_overrides.xlsx`) -> previous run ("sticky", so new file versions cannot re-shuffle columns) -> exact name -> similarity score + **Kuhn-Munkres / Hungarian optimal one-to-one assignment** over what is left (numpy solver, 500x500 in ~0.2 s; verified optimal against brute force);
  - adapted from the supplied column-mapper prototype: mainframe abbreviation lexicon, name segmentation, acronym and `PREV`/`TODAY`/`FEE`/`DIV`/`STM` guards, occurrence-index checks; **stricter acronym rule** (the whole name must be the acronym, so `FIRST_NAME` no longer matches `FN-ADDR` at 0.98), optional single-letter prefixes on both sides (`b_korg` = `KORG`), cached canonical forms and an exact-match pass before the global assignment;
  - result per header: score, confidence (`EXACT`/`HIGH`/`MEDIUM`), status `ACCEPTED` (>= 0.70) / `REVIEW` (0.35-0.70) / `UNMAPPED`, plus `COPYBOOK_ONLY` rows for copybook columns that are not in the file (thresholds `VSAM_MAP_ACCEPT` / `VSAM_MAP_MIN`);
  - **new `ColumnMapping` sheet** in the Step 02 Excel report and `vsam/outputs/vsam_02_column_map.csv`; `FileInventory` gains `key source`, `candidate key (not applied)`, `mapped / review / unmapped columns`.
- **`--tbl-col {headers,copybook}`** (`sweep.py vsam inventory`, `vsam run-all`, `run-all`, `VSAM_TBL_COL`): table columns are named after the **S3 headers** (default) or after the mapped **copybook columns**; the datatype always comes from the mapped copybook column (unmapped headers become `text`, refined by data profiling). The choice is stored in the column map, which Steps 03, 04, 06 and 07 read, so they cannot disagree.
- **Snapshot replace for VSAM tables without a primary key.** VSAM files are full snapshots, so a keyless table is replaced by the newest snapshot automatically: all files of the table load into a staging table (`<table>__sweep_stg`) and one transaction truncates, copies and writes the `load_log` rows when every file succeeded; if any file fails the table keeps its old data. A file older than a snapshot already loaded is `SKIPPED`. Tables with a primary key still upsert (rows missing from a newer snapshot are not deleted).
- Shared tables: when several sources feed one table, columns matched to the same copybook column are named alike and Step 04 creates the union of their columns.
- `vsam/common_cobol.py`, tests for the four reported copybook layouts (`tests/data/copybooks/`), the mapping (Hungarian optimality, precedence, keys, overrides), snapshot replace (unit + PostgreSQL) and an end-to-end Steps 01-07 run on a throw-away copy of the repository (headers differing from the copybook, `--tbl-col copybook`, snapshot replacement). 214 tests (223 as of 5.2.1).

### Fixed
- **Copybooks that Step 01 could not parse** (0 fields or a crash): fixed-format sequence areas in columns 1-6 and 73-80 (`00040001`, change tags such as `106618`), sequence numbers glued to the closing period (`VALUE SPACE.00050001`), `*` comment lines with change tags (`154130****`), `====` banners, `COPY ... REPLACING` names such as `:USA090:-KORG` / `:NEXT-MODEL:-KEY`, multi-line `VALUE LOW-VALUES.`, fields that start with digits, quoted literals containing periods. The two duplicate parsers now share one reader.
- **Headers that did not match the copybook were loaded as NULL** (rows were keyed by header name, columns came from the copybook, and `row.get()` found nothing). Rows are now keyed through the column map.
- **Values that do not fit a numeric/date copybook type were silently turned into NULL at load time.** Step 03 now loads such columns as `text` and reports `TYPE_FALLBACK_TEXT`.
- **File names with other timestamp formats were rejected as `UNPARSEABLE_FILENAME`.** `FDICSWP_<CO>_<SOURCE>_FLAT_<timestamp>` now accepts `MMDDYYYY`, `YYYYMMDD`, `YYMMDD`, `YYYYMMDDHHMMSS`, `YYYYMMDD_HHMMSS` and ISO dates; `parse_filename` previously read every 8-digit stamp as `MMDDYYYY` and returned no date for `YYYYMMDD`.
- **Auto-discovered keys were applied as primary keys.** A guessed key can be wrong or unstable (a too-narrow key makes upserts merge different records). Positional discovery now only reports a *candidate* (`KEY_CANDIDATE_NOT_APPLIED`); keys come from the copybook (every key column must be an ACCEPTED match) or from `korg_overrides`. Without a copybook the mapping-sheet `korg` column is no longer used as a key either (it is a schema discriminator).
- `VSAM_COPYBOOK_DIR` is now honoured by Step 01 (it was documented but ignored).

### Changed
- **`--force-truncate` semantics:** keyless tables are replaced automatically in a full run. The flag is now only needed to replace a populated table in a **partial** run (`--company`, `--tables`, `--limit-files`), where other source files of a shared table might be missing. (In 5.1 it was required for every keyless table that already held rows.)
- Docs (`docs/`, README) updated for all of the above; version 5.2.0; changelog renamed to `CHANGELOG_v5.2.md`.

### Known limitations
- Changing `--tbl-col` later means re-running Steps 02-05 on fresh tables; existing tables are not renamed.
- VSAM loads into keyed tables are still batched `INSERT`s (not one transaction per file).
- The mapping lexicon is domain-specific; unknown abbreviations score as `REVIEW`/`UNMAPPED` and are corrected through the `column_overrides` sheet.
- AGILETIC sources keep their v5.0 behaviour (columns and types inferred from the data, no copybook mapping).

---

## [5.1.0] - 2026-11-18

Reliability, safety and maintainability release. No change to the migration rules (schema routing, `bcs` / KORG
behaviour, report layouts); the pipelines now fail loudly instead of continuing after errors, cannot silently lose data,
and no longer build shell commands from file names.

### Fixed - data loss / silent wrong results
- **Failed steps no longer exit 0.** Every step script now returns a real exit status (`sys.exit(0 if ok else 1)`); previously 10 of 15 steps never set an exit status (only an uncaught crash returned non-zero), so `run-all` carried on after a failed DDL or load step.
  - Oracle 05 (apply DDL) now fails when *any* DDL script failed; Oracle 08 and VSAM 07 exit `1` when the parity audit does not pass; VSAM 01 exits `1` when a copybook fails to parse; `sweep.py check` exits `1` when the connection or `psql` is unusable.
- **VSAM load could wipe earlier files' data.** Truncation state was per file, so when several source files mapped to the same table (e.g. different companies routed to `bcs`) every later file truncated what the earlier files had loaded - and all reported `SUCCESS`. Truncation is now tracked per run: a table is claimed by the first file that touches it, later files append.
- **VSAM `TRUNCATE` is now opt-in** (`--force-truncate`) and a failed `TRUNCATE` fails the file instead of being logged at debug level and ignored (which duplicated data).
- **VSAM `load_log` writes are no longer swallowed.** The old code always tried `ON CONFLICT (uri, target_schema)` (no such constraint), fell back to a second statement and ignored any error. It now writes the `<uri>#<schema>` row directly and a failed write fails the file.
- **Oracle loader no longer guesses on lookup errors.** A failed "is the table empty?" query was treated as "empty" (bulk-appending into a populated table) and a failed primary-key lookup was treated and cached as "no PK" (turning an upsert into a blind append). Both now fail the file.
- **VSAM Step 07 crashed** with `KeyError: 'len_display'` for tables whose columns were inferred from data (no copybook). It now audits them.
- **VSAM Step 07 reported files routed to the fallback `bcs` schema as `NOT_LOADED`**; a `bcs` load-log row now counts as loaded.

### Security
- **Shell command injection removed.** S3 keys / file names were interpolated into shell strings (`subprocess.run(..., shell=True)`, unquoted `\copy ... FROM PROGRAM '<cmd>'`). A key such as `x; $(touch PWNED).csv.gz` executed commands and broke the load. Callers now pass argument lists; the single unavoidable command string is built with `shlex.quote`; URIs with control characters are rejected. Keys with spaces, quotes, `;`, backticks or `$()` now load correctly.
- **`stop` can no longer kill unrelated processes.** It trusted PIDs from a registry file (PID re-use), signalled only the supervisor (children such as psql/aws kept running) and `--kill-db` terminated *every* session whose query began with `copy` (other users' too). It now verifies the PID's command line, terminates the whole process group, and `--kill-db` only ends sessions with `application_name = 'sweep'`.
- Every SWEEP `psql` session now sets `standard_conforming_strings=on`; `lit()` strips NUL characters.

### Added
- **Timeouts and retries.** Every `psql` / `aws` / `ps` call has a timeout (`SWEEP_PSQL_TIMEOUT` default 7200 s, `SWEEP_LOAD_TIMEOUT` default 21600 s for file loads). Connection-establishment failures - where the statement provably never ran - are retried with backoff (`SWEEP_CONNECT_RETRIES`, default 3). A timed-out load kills `psql` and its S3/gzip pipeline together (own process group).
- **Credentials without a password:** `~/.pgpass`, `PGPASSFILE`, `PGSERVICE` and `SWEEP_ALLOW_NO_PASSWORD=1` are accepted; `PGPASSWORD` is no longer mandatory (`has_db_auth()`).
- **VSAM load flags:** `--force-truncate` and `--dry-run` (also `sweep.py vsam load-data`, `vsam run-all --force-truncate`, `run-all --force-truncate`).
- **Pipeline stops on failure** in the foreground (`run-all` exits with the failing step's code) and as a background job (job ends `ERRORED`).
- **Locked, atomic job registry** (`registry_transaction`, `atomic_write_json`) shared by the CLI, the monitor and the supervisors.
- **Test suite** (`tests/`, 128 tests): unit tests for helpers, process/lock/atomic-write behaviour, shell-quoting round-trips, truncate-once logic, job control, exit codes, module/facade imports, and PostgreSQL integration tests (hostile file names, atomic load of a truncated gzip, `--kill-db` isolation, timeouts, load-log keys). Integration tests skip automatically when no PostgreSQL is reachable.
- **CI** (`.github/workflows/ci.yml`): compile + pyflakes + pytest on Python 3.9 and 3.12 against PostgreSQL 16.
- **Packaging:** `pyproject.toml` (`pip install -e .`, `sweep` console script), `requirements.txt`, `requirements-dev.txt`.
- `README.md` and `.gitignore` (secrets, logs, reports, outputs, caches, `.sweep_bg_jobs.json`).

### Changed
- **Steps run as modules from the repository root** (`python3 -m oracle.oracle_06_load_data`); `sweep.py` does this for you (cwd + `PYTHONPATH` set). The per-file `sys.path` patching and import-time path hacks were removed; `from vsam_common import ...` became `from vsam.vsam_common import ...`. Running `python3 oracle/oracle_06_load_data.py` directly is no longer supported.
- **`sweep.py run-all` no longer writes `run_all_tracks.py` / `run_oracle_all.py` / `run_vsam_all.py`** into the repository and executes them; pipelines run in-process (foreground) or as `sweep.py ... run-all` (background).
- **Environment file precedence:** variables already exported in the real environment now win over `sweep.env` (previously the file always overwrote them). The duplicated env-loading / `PG*` setup in `sweep_common.py` was merged.
- **`COPY ... TO STDOUT` for `query_db_dicts`** instead of `\copy` on one joined line: multi-line queries, trailing `--` comments and embedded newlines in values are preserved (CSV parsed with `io.StringIO`).
- **Exception handling:** ~94 blanket `except Exception` handlers narrowed to specific groups (`DB_ERRORS`, `FILE_READ_ERRORS`, `AWS_ERRORS`, `PARSE_ERRORS` in `sweep_common`); formerly silent handlers now log. Remaining broad handlers are worker/diagnostic boundaries and are annotated.
- **Oracle step 03 / `extract_file_header` / VSAM `S3Text`** read S3 through `sweep_streaming` (argument lists, exit-status and stderr checks). The `PYTHONPATH=/usr/local/lib/python3.9/...` workaround in `oracle_03_type_gate.py` went away with the shell pipeline; the one in `sweep_stream.sh` is unchanged.
- **Windows-only code** (`msvcrt`, `ctypes`, `taskkill`, `tasklist`, ANSI enabling, process detachment, shared-read file access) moved into `sweep_platform.py`.
- **Large files split** (public names unchanged):
  - `vsam_common.py` (1,877 lines) -> `vsam/common_config.py`, `common_mapping.py`, `common_records.py`, `common_copybook.py`, `common_schema.py`, `common_files.py` behind a re-exporting facade.
  - `sweep_bg.py` (1,409 lines) -> `sweep_jobs.py`, `sweep_metrics.py`, `sweep_dashboard.py`, `sweep_format.py` (+ facade and `_runner` entry point).
  - `oracle_08_validate.py` (1,439 lines; one 870-line function) -> `oracle_08_catalog.py` (one function per catalog), `oracle_08_audit.py` (one function per comparison level) and a 190-line orchestrator. Output verified identical to v5.0 on a sample dump.
  - `oracle_07_load_objects.py` -> `oracle_07_parser.py` (SQL block parser).
  - VSAM Step 06: duplicated row-routing loops merged, report building moved into `build_load_summary` / `build_schema_breakdown`, dead code (`_load_via_pipe`, `_load_filtered`, `_is_schema_match`) removed.
- **Formatting:** `oracle_02_inventory.py` and `oracle_06_load_data.py` had a blank line after every line (1,267 -> 636 and 1,083 -> 531 lines, AST unchanged); module docstrings now come first in every script.
- Version bumped to 5.1; changelog file renamed `CHANGELOG_v5.0.md` -> `CHANGELOG_v5.1.md` (the file name carries the current version).
- **Documentation (`docs/`, README) rewritten against the real code:** correct commands (`stop --name`, `monitor --track/--interval`, `logs --track/--file`), real output file names and report sheets, real `sweep_ctl.load_log` definition, VSAM truncation semantics, new flags and environment variables, module layout, exit codes and the run-as-module convention.

### Removed
- `sweep.py oracle patch-identity | patch-audit | patch-fk` (and their parsers): the scripts they launched (`oracle_patch_*.py`) do not exist in the repository.
- `sweep_latest.log` (a runtime symlink that had been committed) - now git-ignored.

### Known limitations (unchanged by this release)
- VSAM Step 06 still loads with batched `INSERT ... VALUES` (not one transaction per file and not `\copy`); a file that fails part-way can be partially loaded. Re-run with the PK upsert or `--force-truncate`.
- Oracle-to-PostgreSQL type mapping rules (`oracle_to_pg`) are unchanged and have not been re-reviewed.
- `sweep_stream.sh` still prepends hard-coded Python 3.9 site-packages paths to `PYTHONPATH`.
- A few very long functions that are one big loop remain (for example the per-folder loop in `vsam_02_inventory.main`, the stage loop in `oracle_07.apply_post_load`).

---

## [5.0.0] - 2026-11-17

### Added
- **Direct `bcs` Loading Rule (No Copybook & No KORG)**:
  - For any file where there is no copybook mapping and no `korg` mapping in `vsam_master_mapping.xlsx` (and no `korg` column detected in the file header), records stream 100% directly into the fallback `bcs` schema (`bcs.<table_name>`).
  - Target table DDL is generated in the `bcs` schema.
- **KORG Segregation Rule (No Copybook BUT KORG Present)**:
  - When a file has no copybook but a `korg` column is present (either specified in `copybook_mapping` or present in the file header e.g. `b_korg` or ending in `_korg`):
    - Columns and datatypes are inferred directly from the file data.
    - Key columns are auto-discovered sequentially in positional order.
    - Records are segregated by `korg` values: matching trailing 3 digits to active schemas (e.g. `104` -> `bss01104`, `112` -> `bss01112`), with unmatched or sentinel values routed directly into `bcs`.
- **Standardized `NO_COPYBOOK` and `NO_KORG` Reporting**:
  - Whenever copybook mapping or `korg` mapping is blank, null, or empty in the mapping sheet, Excel reports explicitly display `NO_COPYBOOK` and `NO_KORG`:
    - **Step 02 Inventory Report**: `copybook map` shows `NO_COPYBOOK`, and `korg mapping` shows `NO_KORG`.
    - **Step 03 Type Gate Report**: Primary `TypeGateSummary` 11-column sheet displays `copybook = NO_COPYBOOK` and `schema_col = NO_KORG` (with `has schema_col? = NO`).
    - **Step 04 DDL Report**: `copybook = NO_COPYBOOK`, `schema_col = NO_KORG`, with details annotated.
    - **Step 06 Load Data Report**: Explicit `copybook` and `korg` columns display `NO_COPYBOOK` and `NO_KORG`.
- **VSAM Data Load Excel Report Enhancements (`vsam_06_load_data`)**:
  - **`LoadSummary` Sheet (Standardized 17-Column Layout)**:
    - `s3 filename`, `tablename`, `copybook`, `korg column`, `total recs`, `loaded recs`, `skipped recs`
    - `records loaded in mapped schema`: Sum of records loaded into target mapped schemas.
    - `records loaded in unmapped schema`: Sum of records routed into other active schemas via cross-routing.
    - `records loaded in bcs schema`: Sum of records routed into fallback `bcs` schema.
    - `load %`: Percentage of records loaded in mapped schema relative to total file records (e.g. `75%`).
    - `has PK?`, `PK columns`, `skipped/failed reason`, `duration`, `status`, `full s3 uri`
  - **`SchemaBreakdown` Sheet (Intersection Pivot Matrix)**:
    - Rows list `s3 filename` and `tablename`.
    - Columns list each destination schema name (`bss01104`, `bss01105`, ..., `bcs`) and `Total`.
    - Cells display loaded record count at the intersection of file/table and destination schema.
    - Includes summary grand `TOTAL` row across all tables.
- **Merged Single Step 06 Load Data (`python3 sweep.py vsam load-data`) with `--mode` Support**:
  - Merged former Step 06 (`load-obj`) and Step 07 (`load-data`) into unified Step 06.
  - `--mode default` (default):
    - Fresh table: applies PK constraints before loading, validates every record against PK requirements, and inserts valid records.
    - Existing table with PK constraint: dynamically upserts incoming records via `ON CONFLICT (pk_cols) DO UPDATE SET ...`.
    - Existing table without PK constraint: truncates destination schema and loads data.
  - `--mode data`:
    - Fresh table: does not apply PK constraints; loads bare data directly.
    - Existing table with PK constraint: dynamic upsert using active PKs.
    - Existing table without PK constraint: truncates destination schema and loads data.
- **Consolidated DDL Generation**:
  - Removed legacy `pre_load` and `post_load` folders.
  - All SQL files, table DDLs, and PK constraint scripts are generated consolidated inside `vsam/outputs/gen_ddl/`.
- **AGILETIC Source Company Handling**:
  - For `AGILETIC` source company, directly infers column names and SQL datatypes from S3 CSV headers and data.
  - Extracts key columns from mapped copybook, or auto-detects composite PK in sequential positional order up to 8 columns if no copybook exists.

### Changed
- Refactored `vsam_common.py` with `load_master_copybook_info()` and dynamic korg discriminator mappings.
- Cleaned up all unused imports across all 25 repository scripts in root, `vsam/`, and `oracle/` (0 pyflakes warnings repo-wide).
- Renamed legacy forwarders and updated documentation in `docs/` and package files.
