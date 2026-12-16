# SWEEP UI

A web UI over `sweep.py`: a backend that needs **no pip install** (`ui/server.py`, Python 3.9+ standard library only) + plain-HTML frontend (`ui/static/`, no build step, dark and light theme).
It adds nothing to the engine: reads come from `sweep_ctl.*` of each layer database (read-only) and the job registry; every action is a
**whitelisted** `python3 sweep.py ...` command started as a background job (`ui/actions.py`), so the Live Monitor and `sweep.py status` see it too.

Screens: Command Center, Pipelines (Oracle / VSAM steps), Live Monitor, Promote & Chain (delta x layer matrix), Table Explorer, FE Files,
Data Models (dependency graph), Validate & Reconcile, Logs & Jobs, Settings & Check.

## Run

```bash
SWEEP_UI_DEMO=1 SWEEP_UI_AUTH_MODE=dev python3 -m ui.server --port 8000   # sample data, nothing is run, http://127.0.0.1:8000
python3 -m ui.server --port 8000                                           # real: reads env/sweep.<layer>.env like the CLI
```

No SSO proxy and no inbound access except one port? Keep the default 127.0.0.1 bind and reach it through a tunnel
(`aws ssm start-session --document-name AWS-StartPortForwardingSession --parameters portNumber=8000,localPortNumber=8000`, or `ssh -L 8000:127.0.0.1:8000 host`),
with `SWEEP_UI_AUTH_MODE=dev SWEEP_UI_DEV_ROLE=operator` (access is then controlled by SSM / SSH).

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
