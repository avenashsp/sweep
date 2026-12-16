# Web UI (`sweep_ui.py`)

One file, Python 3.9+ standard library only (nothing to install). HTML, CSS and JS are inside it. Run it from the repository root:

```bash
python3 sweep_ui.py                  # http://<this-host-ip>:8000  (listens on 0.0.0.0)
python3 sweep_ui.py --port 9090      # another port
python3 sweep_ui.py --host 127.0.0.1 # this host only (then use an SSM / SSH tunnel)
python3 sweep_ui.py --demo           # sample data, no database, nothing is run
```

Open `http://<ec2-private-ip>:8000` from a machine that can reach the host (`127.0.0.1` in your browser means *your* machine, not the EC2).

Screens: Command Center, Pipelines (Oracle / VSAM steps; each step shows only the flags it accepts: common ones up front, the rest under "Advanced", with a live command preview), Live Monitor, Promote & Chain (delta x layer matrix), Table Explorer, FE Files,
Data Models (dependency graph), Validate & Reconcile, Logs & Jobs, Settings & Check. Dark and light theme (toggle, remembered).

* **Reads:** the `sweep_ctl` tables of each layer database (read-only, credentials from `env/sweep.<layer>.env` like the CLI) and the job registry.
  A layer that cannot be read shows its error on the page; the rest keeps working.
* **Actions:** each button builds a whitelisted `python3 sweep.py ...` command and starts it as a background job, so `sweep.py status` / `monitor` see it.
  Dry run is on by default in the forms.
* **No login.** Whoever can reach the port can start and stop jobs; the network (security group / VPC) is the access control.
  Kept: the typed confirmation `PROMOTE GOLD` (enforced by the server, HTTP 412 otherwise) for anything that writes to gold; validated arguments (no shell,
  no free text); a CSRF header; log / report paths confined to the logs / reports folders; an audit log of every action with the client IP in
  `logs/ui_audit.jsonl`. Secrets are never returned (Settings masks PASSWORD / SECRET / TOKEN / KEY variables).

The flags per step live in `FLAG_SPEC` inside `sweep_ui.py`; `tests/test_ui.py` checks every flag (and choice list) against the real `sweep.py` parsers, so a renamed flag fails the test.

Tests: `python3 -m pytest tests/test_ui.py`.
