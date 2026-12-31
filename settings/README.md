# settings/ - settings of SWEEP and files of the web UI

Only this README, `sweep_settings.env.sample` and `sweep_layers.json` are in git. The rest stays on this machine: never commit, copy or mail it. The UI makes the folder readable only by the user who runs it.

| File | What it is |
|---|---|
| `sweep_settings.env` | **the one settings file**: connection, database of each layer (also of extra layers), S3 locations, global settings. Copy it from the sample: `cp settings/sweep_settings.env.sample settings/sweep_settings.env && chmod 600 settings/sweep_settings.env` |
| `sweep_layers.json` | the rules of the layers: order, table list, DDL allowed or not, time limits. No secrets, no database names. Change them in the UI: **Settings > LAYER PROFILES**; the versions before each save are `sweep_layers.json.bak.<time>` |
| `sweep_certificate.pem`, `sweep_key.pem` | HTTPS certificate and private key; `python3 sweep_ui.py` needs both, unless you start it with `--http` |
| `sweep_settings.env.bak.<time>` | the versions before each save in the UI (newest 30) |
| `ui_users.json` | users, roles and password hashes (`ui_users.lock` protects changes) |
| `schedules.json` | the schedules, the maintenance times and the pause (page Schedules) |
| `fe_released.json` | FE files that are released for scheduled runs |
| `logs/` | `schedule_runs.json` (history of the schedules), `schedule.log` (what cron did), `ui_audit.jsonl` (who did what), `sweep_ui.out` and `sweep_ui.pid` (background run) |

The settings file can also be edited in the UI: **Settings > ENVIRONMENT**. What each variable does: [docs/flag_arguments.md](../docs/flag_arguments.md), section 5.

Create a certificate yourself (or put the two files of your IT team here under these names):

```bash
mkdir -p settings && openssl req -x509 -newkey rsa:2048 -nodes -days 365 -subj "/CN=sweep" -addext "subjectAltName=IP:$(hostname -I | cut -d' ' -f1)" -keyout settings/sweep_key.pem -out settings/sweep_certificate.pem && chmod 600 settings/sweep_key.pem
```

Back this folder up. More: [docs/web_ui.md](../docs/web_ui.md).
