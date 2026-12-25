# app/ - settings of SWEEP and files of the web UI

Only this README and `sweep_settings.env.sample` are in git. The rest stays on this machine: never commit, copy or mail it. The UI makes the folder readable only by the user who runs it.

| File | What it is |
|---|---|
| `sweep_settings.env` | **the one settings file**: connection, database of each layer (also of extra layers), S3 locations, global settings. Copy it from the sample: `cp app/sweep_settings.env.sample app/sweep_settings.env && chmod 600 app/sweep_settings.env` |
| `sweep_certificate.pem`, `sweep_key.pem` | HTTPS certificate and private key; `python3 sweep_ui.py` needs both, unless you start it with `--http` |
| `ui_users.json` | users, roles and password hashes (`ui_users.lock` protects changes) |
| `logs/` | `ui_audit.jsonl` (who did what), `sweep_ui.out` and `sweep_ui.pid` (background run) |

Create a certificate yourself (or put the two files of your IT team here under these names):

```bash
mkdir -p app && openssl req -x509 -newkey rsa:2048 -nodes -days 365 -subj "/CN=sweep" -addext "subjectAltName=IP:$(hostname -I | cut -d' ' -f1)" -keyout app/sweep_key.pem -out app/sweep_certificate.pem && chmod 600 app/sweep_key.pem
```

Back this folder up. More: `docs/web_ui.md`.
