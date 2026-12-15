# SWEEP UI

A web UI over `sweep.py`: FastAPI backend (`ui/server.py`) + plain-HTML frontend (`ui/static/`, no build step, dark and light theme).
It adds nothing to the engine: reads come from `sweep_ctl.*` of each layer database (read-only) and the job registry; every action is a
**whitelisted** `python3 sweep.py ...` command started as a background job (`ui/actions.py`), so the Live Monitor and `sweep.py status` see it too.

Screens: Command Center, Pipelines (Oracle / VSAM steps), Live Monitor, Promote & Chain (delta x layer matrix), Table Explorer, FE Files,
Data Models (dependency graph), Validate & Reconcile, Logs & Jobs, Settings & Check.

## Run

```bash
pip install -r ui/requirements-ui.txt
SWEEP_UI_DEMO=1 SWEEP_UI_AUTH_MODE=dev python3 -m ui.server      # sample data, nothing is run, http://127.0.0.1:8765
python3 -m ui.server --port 8765                                  # real: reads env/sweep.<layer>.env like the CLI
```

## Security model (EC2 host with SSO)

* The server binds **127.0.0.1**. Put a reverse proxy in front (nginx + oauth2-proxy, or an ALB with OIDC) that does the SSO login and forwards
  `X-Auth-Request-Email` (or `X-Forwarded-Email` / `X-Amzn-Oidc-Identity`) and `X-Auth-Request-Groups`. No header = HTTP 401.
* Roles: **viewer** (read) < **operator** (run steps, promote to silver / gold_backup, FE files, models, stop jobs) < **admin** (anything that touches gold).
  Set `SWEEP_UI_ADMIN_GROUPS`, `SWEEP_UI_OPERATOR_GROUPS` (or `_USERS`), comma separated; everyone else is a viewer.
* Gold: an action that writes to `gold` needs the admin role **and** the typed phrase `PROMOTE GOLD` (server-enforced, HTTP 412 otherwise). Dry runs need neither.
* POSTs need the `X-Requested-With: sweep-ui` header and a same-origin `Origin`. Arguments are validated (no shell, no free text); log and report
  paths are confined to the logs / reports folders. Every run, denial and stop is appended to `logs/ui_audit.jsonl`.
* Secrets are never returned: the Settings screen masks PASSWORD / SECRET / TOKEN / KEY variables.
* `SWEEP_UI_AUTH_MODE=dev` (fixed local user) is refused on a non-loopback address.

Tests: `python3 -m pytest tests/test_ui.py`.
