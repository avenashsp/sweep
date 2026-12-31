#!/usr/bin/env python3
"""
sweep_ui.py - the SWEEP web UI in ONE file (HTML, CSS, JS and server inside). Python 3.9+ standard library only: nothing to install.

    python3 sweep_ui.py --add-admin NAME     # first: create an admin (asks for a password)
    python3 sweep_ui.py                      # https://<this-host-ip>:8000   (run from the repository root; uses sweep.py and the engine)
    python3 sweep_ui.py --http               # without https: passwords are not encrypted on the network
    python3 sweep_ui.py --port 9090          # another port
    python3 sweep_ui.py --demo               # sample data, no database, nothing is run
    python3 sweep_ui.py --host 127.0.0.1     # reachable from this host only

https needs settings/sweep_certificate.pem and settings/sweep_key.pem; without them the UI does not start, and the message shows how to create them.
Login: two roles. An Admin can use everything; a Viewer only reads the pages in VIEWER_GET (status, numbers, validate / reconcile reports), and the server
refuses everything else. Users are in settings/ui_users.json (salted password hashes, not in git); sessions are in memory. --demo has no login.
Also: a typed confirmation (CONFIRM PROMOTE when promoting data into diamond or changing data there with FE files, the table name when resetting a table), a command whitelist with validated arguments (no shell,
no free text), a CSRF header, and an audit log of every action with the user and client IP (settings/logs/ui_audit.jsonl).
Reads: the sweep_ctl tables of each layer (read-only) and the job registry. Actions: `python3 sweep.py ...` started as background jobs.
"""
import argparse
import ast
import atexit
import base64
import bisect
import contextlib
import csv
import getpass
import hashlib
import hmac
import html
import io
import json
import math
import os
import random
import re
import secrets
import shlex
import shutil
import ssl
import subprocess
import signal
import sys
import tempfile
import threading
import time
import warnings
import zipfile
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta
from http.cookies import CookieError, SimpleCookie
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, quote, urlsplit

ROOT = Path(__file__).resolve().parent
WINDOWS = os.name == "nt"
PY = "python" if WINDOWS else "python3"         # the command people type
DB_LOCK = threading.Lock()        # use_layer() switches process-wide connection settings: held only while the settings of a query are collected
DB_SLOTS = threading.BoundedSemaphore(8)        # queries of the UI that run at the same time
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))
try:
    from engine.core.sweep_common import (BASE_DIR, CTL_SCHEMA, psql_base_args, psql_env, run_subprocess_checked,
                                          has_db_auth, AUTH_HELP, ENV_REGISTRY, ENV_SECTIONS, SETTINGS_NAME, load_env_file, parse_env_line, settings_file, settings_label,
                                          DB_NAME_RE as DB_NAME, ENV_LAYER_VAR, layer_line_problems, layer_numbers)
    from engine.pipeline.sweep_layers import LAYERS_FILE, OBJECTS_MODES, LayerError, list_problems, load_layers, manifest_dir, manifest_rows, use_layer
except ImportError:                      # --demo works even when only this file is present
    BASE_DIR, CTL_SCHEMA = ROOT, "sweep_ctl"
    load_layers = use_layer = manifest_dir = manifest_rows = list_problems = psql_base_args = psql_env = run_subprocess_checked = has_db_auth = load_env_file = settings_file = settings_label = parse_env_line = layer_line_problems = layer_numbers = None
    DB_NAME, ENV_LAYER_VAR = re.compile(r"^[A-Za-z_][A-Za-z0-9_$-]{0,62}$"), re.compile(r"^(?:PGDATABASE|LAYER)_\d+$")
    ENV_REGISTRY, ENV_SECTIONS, SETTINGS_NAME = [], (), "sweep_settings.env"
    LAYERS_FILE, OBJECTS_MODES, LayerError = ROOT / "settings" / "sweep_layers.json", ("apply", "report"), ValueError
    AUTH_HELP = "engine not found"



# =====================================================================================================================
# Front end (served as /, /static/style.css, /static/app.js)
# =====================================================================================================================
STYLE_CSS = r'''
:root{--bg:#0d1117;--side:#010409;--card:#161b22;--card2:#12171e;--line:#262d36;--fg:#e6edf3;--mut:#8b949e;--ok:#3fb950;--warn:#d29922;--err:#f85149;--run:#58a6ff;--inp:#0d1117;--code:#010409;--btn:#238636;--hov:#1f2937;
--b:#cd7f32;--s:#9aa4b2;--g:#e6b800;--a:#b9a5ff;--x:#5aa9ff;--okbg:#12301c;--errbg:#3b1517;--warnbg:#3a2d0c;--runbg:#0f2744;--p1:#2ea043;--p2:#388bfd;--p3:#bb8009}
[data-theme=light]{--bg:#f6f8fa;--side:#fff;--card:#fff;--card2:#f6f8fa;--line:#d0d7de;--fg:#1f2328;--mut:#656d76;--ok:#1a7f37;--warn:#9a6700;--err:#cf222e;--run:#0969da;--inp:#fff;--code:#f6f8fa;--btn:#1f883d;--hov:#eaeef2;
--b:#a15c1a;--s:#6e7781;--g:#9a7400;--a:#7a5fc7;--x:#1f6fd0;--okbg:#dafbe1;--errbg:#ffebe9;--warnbg:#fff8c5;--runbg:#ddf4ff;--p1:#1a7f37;--p2:#0969da;--p3:#9a6700}
:root{color-scheme:dark}[data-theme=light]{color-scheme:light}
*{box-sizing:border-box;margin:0;padding:0}
div.setup,div.card.setup{border-left:4px solid var(--run);display:flex;align-items:center;gap:18px;flex-wrap:wrap}.setup:not(.card){padding:10px 14px;background:var(--card2);border-radius:8px}.setup>div{flex:1;min-width:260px}.setup b.t{display:block;font-size:15px;margin-bottom:4px}
.fl{overflow-x:auto;margin:0 -4px}.fl svg{display:block;width:100%;min-width:900px;height:auto}.fl text{font-family:inherit;fill:var(--fg)}.fl .m{fill:var(--mut)}
.fl .ln{fill:none;stroke:var(--line);stroke-width:4;stroke-linecap:round}.fl .ln.on{stroke:var(--run);stroke-dasharray:3 11;animation:flow 1.1s steps(4) infinite}.fl .ln.bg{stroke:var(--run);opacity:.18;stroke-width:10}
@keyframes flow{to{stroke-dashoffset:-14}}
.fl g[data-n],.fl g[data-h],.fl g[data-t]{cursor:pointer;outline:none}.fl .off{opacity:.38}.fl .off:hover{opacity:.75}.fl .ring{fill:var(--card2);stroke-width:3.5;transition:stroke-width .15s}.fl g[data-n]:hover .ring,.fl g:focus-visible .ring{stroke-width:6}
.fl .hop{fill:var(--card);stroke:var(--run);stroke-width:2;transition:fill .15s}.fl g[data-h]:hover .hop,.fl g[data-h].sel .hop,.fl g:focus-visible .hop{fill:var(--run)}.fl g[data-h] path{stroke:var(--run)}.fl g[data-h]:hover path,.fl g[data-h].sel path,.fl g:focus-visible path{stroke:var(--card)}
.fgo{display:flex;align-items:center;gap:14px;flex-wrap:wrap;border:1px solid var(--line);border-radius:10px;background:var(--card2);padding:12px 16px;margin-top:6px}.fgo>div:first-child{flex:1;min-width:280px}.fst{display:flex;align-items:center;gap:6px;flex-wrap:wrap;font-weight:600}.fst i{font-style:normal;color:var(--mut)}
body{font:14px/1.45 Inter,system-ui,Segoe UI,Arial,sans-serif;background:var(--bg);color:var(--fg);display:flex;min-height:100vh}
aside{width:220px;background:var(--side);border-right:1px solid var(--line);padding:16px 10px;flex:none;position:sticky;top:0;height:100vh;display:flex;flex-direction:column}
#nav{flex:1;min-height:0;overflow:auto}#brand{flex:none;text-align:center;padding:12px 0 0;line-height:0}#brand .mk,body.mini #brand .lf{display:none}body.mini #brand .mk{display:inline}#login .brand{display:block;margin:0 auto 22px}#login .dlh{margin-top:16px;padding:16px 18px;font-size:13px;border-style:dashed}.dlh p{margin:6px 0 10px;color:var(--mut)}.dlh button{display:flex;gap:10px;align-items:center;width:100%;padding:9px 12px;margin-top:6px;border:1px solid var(--line);border-radius:8px;background:var(--card);color:var(--fg);font:inherit;text-align:left;cursor:pointer}.dlh button:hover{border-color:var(--run)}.dlh button span{flex:1;font-size:12px}.dlh code{background:var(--hov);border-radius:5px;padding:2px 6px}#arr{line-height:1.4;font-size:10.5px;color:var(--mut);margin-top:7px;letter-spacing:.3px;white-space:nowrap}
.logo{flex:none;font-weight:800;font-size:16px;white-space:nowrap;padding:5px 10px 17px}.logo .d{color:var(--g)}
.nav{display:flex;gap:10px;padding:9px 12px;border-radius:8px;color:var(--mut);margin-bottom:2px;cursor:pointer;text-decoration:none}
.nav:hover{background:var(--hov)}.nav.on{background:var(--hov);color:var(--fg);font-weight:600}.nav i{font-style:normal;width:16px;text-align:center}
main{flex:1;min-width:0}header{height:56px;border-bottom:1px solid var(--line);display:flex;align-items:center;padding:0 24px;gap:12px;position:sticky;top:0;background:var(--bg);z-index:5}
header h1{font-size:18px}.sp{flex:1}.content{padding:20px 24px;display:flex;flex-direction:column;gap:16px}
.pill{padding:2px 10px;border-radius:99px;font-size:12px;font-weight:600;border:1px solid var(--line);background:var(--card);white-space:nowrap}
.ok{color:var(--ok)}.warn{color:var(--warn)}.err{color:var(--err)}.run{color:var(--run)}.mut{color:var(--mut)}
.pill.ok{background:var(--okbg)}.pill.err{background:var(--errbg)}.pill.warn{background:var(--warnbg)}.pill.run{background:var(--runbg)}
.btn{padding:7px 14px;border-radius:7px;background:var(--btn);color:#fff;font-weight:600;border:0;cursor:pointer;font-size:13px}.btn.g{background:var(--card);color:var(--fg);border:1px solid var(--line)}.btn.d{background:#b62324}.btn:disabled{opacity:.45;cursor:not-allowed}
.fgrid{display:grid;gap:10px}#xl-add{color:var(--run);font-weight:600}
a.logo{color:inherit;text-decoration:none}a.logo:hover{opacity:.75}
.oc{border:1px solid var(--line);border-radius:12px;padding:12px 13px;background:var(--card);cursor:pointer;text-align:left;color:var(--fg);font:inherit;white-space:nowrap;overflow:hidden;min-width:0}.oc:hover{border-color:var(--run)}.oc.on{border-color:var(--run);box-shadow:inset 0 0 0 1px var(--run);background:var(--runbg)}.otp{display:flex;align-items:center;gap:9px;margin-bottom:9px}
.oc .ic{flex:none;width:30px;height:30px;border-radius:9px;background:var(--card2);display:flex;align-items:center;justify-content:center;color:var(--run)}.oc.on .ic{background:var(--card)}.oc .nn{font-size:21px;font-weight:700;line-height:1.1}.oc .l{font-size:13.5px;font-weight:600}.oc .st{margin-top:3px;font-size:12px;font-weight:700}
.flr{display:flex;flex-direction:column;gap:12px}.fl1{display:grid;grid-auto-flow:column;grid-auto-columns:minmax(0,1fr);gap:12px}.okr{margin-bottom:20px}.okr .flr,.okr .fl1{gap:8px}.okr .fb{border:1px solid var(--line);border-radius:10px;padding:8px 9px;background:none;font:inherit;font-size:12.5px;color:var(--mut);text-align:left;cursor:pointer;white-space:nowrap;overflow:hidden;min-width:0}.okr .fb:hover{background:var(--hov)}.okr .fb.bad{border-color:var(--err)}.okr b{display:block;font-size:16px;color:var(--fg)}.okr u{display:block;text-decoration:none}.okr i{display:block;font-style:normal;font-size:11.5px;font-weight:700;margin-top:3px}
.obx .txl .ts{padding-right:38px}.txr small.err{color:var(--err);font-weight:700}.txg.on{color:var(--run)}.ohd{display:flex;align-items:flex-start;gap:10px 16px;flex-wrap:wrap;padding-right:34px;margin-bottom:16px}.ohd>div:first-child{flex:1;min-width:220px}.ohd h2{font-size:21px;line-height:1.25;overflow-wrap:anywhere;margin:2px 0 0}.ohd h2 span,.ogt .rw b span,.ops h2 span{color:var(--mut);font-weight:500}.ohd p{color:var(--mut);font-size:13.5px;margin-top:5px}
.ogw{overflow-x:auto}.ogt{--w:78px;border:1px solid var(--line);border-radius:12px;overflow:hidden;min-width:calc(var(--n)*var(--w) + 170px)}.ogt>div,.ogt>button{display:grid;grid-template-columns:minmax(0,1fr) repeat(var(--n),var(--w));align-items:center;padding:0 10px 0 16px;border:0;border-top:1px solid var(--line);width:100%;background:none;font:inherit;color:inherit;text-align:left}.ogt>:first-child{border-top:0}
.ogt .hd{background:var(--card2);font-size:12px;font-weight:700;min-height:38px}.ogt .hd span{text-align:center;text-transform:capitalize;overflow:hidden;text-overflow:ellipsis;white-space:nowrap}.ogt .hd span:first-child{text-align:left;color:var(--mut);text-transform:none}.ogt .sec{background:var(--card2);min-height:36px;font-weight:700;font-size:13px;display:flex;gap:9px}.ogt .sec svg{color:var(--run);flex:none}.ogt .sec i{font-style:normal;color:var(--mut);font-weight:500}
.ogt .rw{min-height:50px;cursor:pointer}.ogt .rw:hover{background:var(--hov)}.ogt .rw:focus-visible{outline-offset:-2px}.ogt .rw>div{padding:8px 12px 8px 0;min-width:0}.ogt .rw>div>b{font:600 13.5px ui-monospace,Menlo,monospace;overflow-wrap:anywhere}.ogt .rw small{display:block;font-size:12.5px;color:var(--mut);margin-top:2px;overflow-wrap:anywhere}.ogt .rw.bd{box-shadow:inset 3px 0 0 var(--err)}
.lx{text-align:center;font-size:15px;font-weight:700;color:var(--ok)}.lx i{font-style:normal}.lx.x{color:var(--err);font-size:11.5px;background:var(--errbg);border-radius:20px;padding:3px 0;margin:0 3px;white-space:nowrap}.lx.o{color:var(--mut);font-weight:400}
.modal>.card.ops{width:min(720px,95vw);max-width:none;max-height:92vh;overflow:auto;border-radius:16px;padding:22px 26px}.ops .kd{font-size:12px;font-weight:700;letter-spacing:.7px;text-transform:uppercase;color:var(--mut);display:flex;justify-content:space-between;align-items:center}.ops h2{font:700 20px ui-monospace,Menlo,monospace;margin:4px 0 10px;overflow-wrap:anywhere}.ops h3{margin-bottom:6px}.ops .say{font-size:15px;line-height:1.55;overflow-wrap:anywhere}.ops .log{margin:0 0 16px;max-height:34vh}.ops .acts2{display:flex;gap:8px;flex-wrap:wrap}
.olp{display:flex;margin:22px 0 20px;overflow-x:auto}.olp>div{flex:1;text-align:center;position:relative;min-width:76px}.olp>div+div:before{content:"";position:absolute;top:17px;right:calc(50% + 20px);left:calc(-50% + 20px);height:3px;background:var(--line)}.olp i{font-style:normal;width:36px;height:36px;border-radius:50%;display:flex;align-items:center;justify-content:center;margin:0 auto 7px;background:var(--lc);color:var(--card);font-weight:700;font-size:16px}.olp .x i{background:var(--errbg);color:var(--err);border:2px dashed var(--err)}.olp .o i{background:var(--card2);color:var(--mut);border:2px solid var(--line)}.olp b{display:block;font-size:13.5px;text-transform:capitalize}.olp small{color:var(--mut);font-size:12.5px}.olp .x small{color:var(--err);font-weight:700}
.fxb{background:var(--errbg);border-radius:10px;padding:12px 15px;font-size:13.5px;line-height:1.5;margin-bottom:16px;overflow-wrap:anywhere}.fxb .err{font-weight:700}.tabs .shw{margin-left:auto;align-self:center;font-size:13px;color:var(--mut);white-space:nowrap}
@media(max-width:1250px){.ogt{--w:64px}.lx.x{margin:0 1px;font-size:11px}}@media(max-width:620px){.ogt{--w:48px;min-width:0}.ogt .hd{font-size:9.5px}.ogt>div,.ogt>button{padding:0 4px 0 11px}.lx.x{margin:0 6px}.lx.x i{display:none}.lx.x:before{content:"✕"}}
.modal>.card.few{width:min(680px,95vw);max-width:none;max-height:92vh;overflow:auto;border-radius:16px;padding:22px 26px}.few h2{font-size:19px;margin:0 0 4px}.fwl{border:1px solid var(--line);border-radius:10px;margin:14px 0;max-height:270px;overflow-y:auto}.fwl>div{display:flex;gap:12px;align-items:center;padding:9px 13px;border-top:1px solid var(--line);font-size:13.5px}.fwl>div:first-child{border-top:0}.fwl .nb{min-width:30px;height:28px;border-radius:8px;background:var(--runbg);color:var(--run);font-weight:700;font-size:12px;display:flex;align-items:center;justify-content:center}.fwl .nb+span{flex:1;overflow-wrap:anywhere}.fwl .kdx{margin:0}
.fws{display:flex;gap:13px;align-items:flex-start;border:1px solid var(--line);border-radius:10px;padding:12px 14px;margin-bottom:14px;cursor:pointer}.fws.on{border-color:var(--warn);background:var(--warnbg)}.fws code{font:12px ui-monospace,Menlo,monospace;color:var(--mut)}.fws small{display:block;color:var(--mut);font-size:12.5px;margin-top:3px;line-height:1.45}
.ldb{display:flex;gap:10px 12px;align-items:center;flex-wrap:wrap}.ldb .ts{flex:1 1 220px}.ldb .sw2{flex:none}.l5k{display:grid;grid-template-columns:repeat(4,minmax(0,1fr));gap:14px}.l5k .card{margin:0;padding:14px 18px}.l5k b{display:block;font-size:25px;line-height:1.15}.l5k span{color:var(--mut);font-size:13px}.l5k .bad b{color:var(--err)}.l5k .wrn b{color:var(--warn)}
.dgr{min-width:calc(560px + var(--n)*88px)}.dsr{display:grid;grid-template-columns:minmax(150px,230px) minmax(0,1fr) repeat(var(--n),76px);gap:0 12px;align-items:center;padding:13px 16px;border-top:1px solid var(--line)}.dsr:first-child{border-top:0}.dsr.hd{font-size:12px;font-weight:700;color:var(--mut);padding:10px 16px;background:var(--card2)}.dsr.hd span:nth-child(n+3){text-align:center;text-transform:capitalize;overflow:hidden;text-overflow:ellipsis}.dnm b,.rtr b.mono,.r6l b,.dyr b{font-size:13.5px;overflow-wrap:anywhere}.dnm b span,.rtr b.mono span,.r6l b span,.dyr b span{font-weight:500}.dnm small{display:block;color:var(--mut);font-size:12.5px;margin-top:3px}
.dst{display:flex;gap:5px;align-items:flex-end;height:70px}.dbr,.dbo{border:0;background:none;padding:0;font:inherit;color:inherit}.dbr{flex:0 1 44px;min-width:20px;display:flex;flex-direction:column;justify-content:flex-end;height:100%}button.dbr,.dbo{cursor:pointer}.dbr i{display:flex;align-items:flex-start;justify-content:center;background:var(--p2);border-radius:4px 4px 0 0;color:#fff;font-style:normal;font-size:12px;font-weight:700}button.dbr:hover i{filter:brightness(1.15)}.dbr small{text-align:center;font-size:11px;color:var(--mut);border-top:1px solid var(--line);padding-top:3px;white-space:nowrap}.dbo{color:var(--run);font-size:12px;font-weight:600;padding:0 6px 3px 0;white-space:nowrap}.dbo small{display:block;font-weight:400;font-size:11px}
.dbr.f i{background:var(--err)}.dbr.g i{background:var(--errbg);border:1.5px dashed var(--err);border-bottom:0;color:var(--err);height:34px;align-items:center}.dbr.g small{color:var(--err);font-weight:700}.dbr.p i,.l5g i.p,.dyt i.p{background:none;border:1.5px solid var(--p2)}.dbr.p i{border-bottom:0}.dbr.c i,.l5g i.c,.dyt i.c{background:repeating-linear-gradient(135deg,var(--p2) 0 5px,color-mix(in srgb,var(--p2) 65%,var(--card)) 5px 10px)}.dbr.z i{background:var(--card2);color:var(--mut);height:26px;align-items:center}
.dly{text-align:center;font-size:13px;font-weight:600;color:var(--mut)}.dly small{display:block;font-size:11.5px;font-weight:500;color:var(--mut)}.dly.ok5{color:var(--ok)}.dly.lag{color:var(--warn)}.l5g{display:flex;gap:6px 18px;flex-wrap:wrap;align-items:center;font-size:12.5px;color:var(--mut);padding:12px 16px;border-top:1px solid var(--line)}.l5g i{display:inline-block;width:13px;height:13px;border-radius:3px;margin-right:6px;vertical-align:-2px;background:var(--p2)}.l5g i.g{background:var(--errbg);border:1.5px dashed var(--err)}
.dyc{display:grid;grid-template-columns:96px minmax(0,1fr);gap:0 20px;position:relative;padding-bottom:22px}.dyc:before{content:"";position:absolute;left:105px;top:0;bottom:0;width:2px;background:var(--line)}.dyd{text-align:right}.dyd b{display:block;font-size:19px}.dyd small{color:var(--mut);font-size:12.5px}.dyx{position:relative;padding-left:18px;min-width:0}.dyx:before{content:"";position:absolute;left:-16px;top:7px;width:12px;height:12px;border-radius:50%;background:var(--card);border:3px solid var(--p1)}.dyc.bad .dyx:before{border-color:var(--err)}.dyb{border:1px solid var(--line);border-radius:12px;background:var(--card);padding:14px 16px}.dyh{display:flex;justify-content:space-between;gap:12px;flex-wrap:wrap;font-size:13.5px;margin-bottom:10px}
.dyr{display:grid;grid-template-columns:minmax(120px,250px) 44px minmax(0,1fr) 180px;gap:12px;align-items:center;width:calc(100% + 16px);padding:6px 8px;margin:0 -8px;border:0;border-radius:8px;background:none;font:inherit;font-size:13px;color:inherit;text-align:left;cursor:pointer}.dyr:hover{background:var(--hov)}.dyt i{display:block;height:12px;background:var(--p2);border-radius:0 4px 4px 0}.dyt i.f{background:var(--err)}.dyn{text-align:right}.dym{border:0;background:none;color:var(--run);font:inherit;font-size:13px;padding:8px 0 0;cursor:pointer}
#rj-k:not(:empty){display:flex;flex-direction:column;gap:16px}.rcs .flr,.rcs .fl1{gap:12px}.rcd{border:1px solid var(--line);border-radius:12px;background:var(--card);padding:13px 15px;font:inherit;color:inherit;text-align:left;cursor:pointer;min-width:0;white-space:nowrap;overflow:hidden}.rcd:hover{border-color:var(--run)}.rcd b{display:block;font-size:14px}.rcd code{font:11px ui-monospace,Menlo,monospace;color:var(--mut)}.rcv{font-size:22px;font-weight:700;margin:8px 0 2px}.rcd small{display:block;font-size:12px;margin-top:4px;color:var(--mut)}.rbt{height:12px;border-radius:4px;background:var(--line);overflow:hidden}.rbt i{display:block;height:100%;background:var(--p3);border-radius:4px}
.rtr{display:grid;grid-template-columns:12px minmax(150px,250px) minmax(0,1fr) 80px 130px;gap:14px;align-items:center;padding:12px 16px;border-top:1px solid var(--line);cursor:pointer}.rtr:first-child{border-top:0}.rtr:hover{background:var(--hov)}.rtr small{color:var(--mut);font-size:12.5px;display:block;margin-top:2px}.rtn{text-align:right;font-weight:700;font-size:14.5px}.rdt{background:var(--card2);border-top:1px solid var(--line);padding:6px 16px 10px 42px}.rgl{display:flex;gap:6px 12px;align-items:baseline;width:100%;border:0;border-top:1px solid var(--line);background:none;font:inherit;font-size:13.5px;color:inherit;text-align:left;padding:11px 8px;cursor:pointer}.rgl:first-child{border-top:0}.rgl:hover{background:var(--hov)}.rgl b{min-width:160px}.rgl code{font:11.5px ui-monospace,Menlo,monospace;color:var(--mut);min-width:140px}.rgn{margin-left:auto;font-weight:700;white-space:nowrap}.rgc{color:var(--mut);font-size:16px;line-height:1}
.modal>.card.r6m{width:min(1320px,96vw);max-width:none;min-height:320px;max-height:min(860px,92vh);display:flex;flex-direction:column;overflow:hidden;border-radius:16px;padding:22px 26px 14px}.r6m h2{font-size:20px;margin:0}.r6m h2 code{font:12px ui-monospace,Menlo,monospace;color:var(--mut)}.r6b{flex:1 1 auto;min-height:0;display:grid;grid-template:minmax(0,1fr)/minmax(0,1fr);gap:18px}.r6b.two{grid-template-columns:250px minmax(0,1fr)}.r6r{display:flex;flex-direction:column;min-height:0;min-width:0}.r6l{overflow:auto;border:1px solid var(--line);border-radius:10px;padding:6px}.r6l button{display:flex;justify-content:space-between;gap:10px;width:100%;border:0;background:none;font:inherit;font-size:13px;color:inherit;text-align:left;padding:9px 10px;border-radius:7px;cursor:pointer}.r6l button:hover{background:var(--hov)}.r6l button.on{background:var(--runbg)}
.r5t{overflow:auto;border:1px solid var(--line);border-radius:10px}.r5t th{position:sticky;top:0;background:var(--card2);z-index:1;padding:9px 12px;text-transform:none;letter-spacing:0;font-size:12px}.r5t td{padding:7px 12px;overflow-wrap:anywhere;white-space:pre-wrap}.r6t td,.r6t th{white-space:nowrap}.r6t td{font:13px ui-monospace,Menlo,monospace;max-width:340px;overflow:hidden;text-overflow:ellipsis}.r6t tr[data-o]{cursor:pointer}.r6t tr[data-o]:hover td{background:var(--hov)}.r6t .sk{position:sticky;left:0;background:var(--card);z-index:1;border-right:1px solid var(--line);font-weight:700}.r6t th.sk{z-index:2;background:var(--card2)}.r5t td.bdc,.r6t tr[data-o]:hover td.bdc{background:var(--errbg);color:var(--err);font-weight:700}.bdh{color:var(--err)}.nul{color:var(--mut);font-style:italic}
@media(max-width:900px){.l5k{grid-template-columns:1fr 1fr}.r6b.two{grid-template-columns:minmax(0,1fr);grid-template-rows:auto minmax(0,1fr)}.r6l{max-height:130px}.dyr{grid-template-columns:minmax(0,1fr) auto}.dyr>.mut,.dyt{display:none}}@media(max-width:620px){.dyc{grid-template-columns:minmax(0,1fr);gap:6px}.dyc:before,.dyx:before{display:none}.dyx{padding:0}.dyd{text-align:left}.rtr{grid-template-columns:12px minmax(0,1fr) auto}.rtr .rbt{display:none}.rtr .btn{grid-column:2/-1}.rgl{flex-wrap:wrap}.rdt{padding-left:16px}.modal>.card.r6m{padding:16px}}
.sw2{display:inline-flex;border:1px solid var(--line);border-radius:8px;overflow:hidden}.sw2 button{border:0;background:var(--card);color:var(--mut);padding:7px 12px;cursor:pointer;font:inherit;font-size:13px}.sw2 .on{background:var(--hov);color:var(--fg);font-weight:700}.sw2 button[style]{color:var(--lc)}
.omap{position:relative;display:flex;flex-direction:column;gap:52px;padding:6px 0;min-width:880px}.omap>svg{position:absolute;inset:0;width:100%;height:100%;pointer-events:none;overflow:visible}.omr{display:flex;flex-wrap:wrap;gap:10px 12px;justify-content:center;min-height:4px}.omm{display:grid;grid-template-columns:minmax(0,230px) 300px minmax(0,230px);justify-content:space-between;align-items:center}.omm>div{display:flex;flex-direction:column;gap:12px;min-width:0}
.bx{position:relative;z-index:1;border:2px solid var(--c);border-radius:10px;background:var(--card);padding:7px 12px;font:inherit;color:var(--fg);text-align:left;max-width:215px;min-width:120px;overflow-wrap:anywhere}.omm .bx{max-width:none;width:100%}button.bx{cursor:pointer}button.bx:hover{background:var(--hov)}.bx b{display:block;font-size:12.5px}.bx small{display:block;color:var(--mut);font-size:11.5px;margin-top:2px}.bx.mis{border-style:dashed}.bx.no{opacity:.5}.bx .err{font-weight:600}
.tcd{position:relative;z-index:1;border:2px solid var(--fg);border-radius:12px;background:var(--card);overflow:hidden}.tcd h4{margin:0;background:var(--fg);color:var(--card);text-align:center;padding:9px 12px;font-size:14px;overflow-wrap:anywhere}.tcd div{display:flex;justify-content:space-between;gap:10px;padding:4px 14px;font-size:12.5px}.tcd div:first-of-type{padding-top:10px}.tcd div:last-child{padding-bottom:11px}.tcd small{color:var(--mut);font-size:11.5px;text-align:right}.tcd i{display:inline-block;width:8px;height:8px;border-radius:50%;background:var(--c);margin-right:5px}
.mtr{display:grid;grid-template-columns:repeat(auto-fill,minmax(150px,1fr));gap:36px 0;position:relative;padding:4px 26px 8px}.mtr>svg{position:absolute;inset:0;width:100%;height:100%;pointer-events:none;overflow:visible}.mtr path{transition:opacity .15s}.mst{display:flex;flex-direction:column;gap:14px;min-width:0}
.nd{text-align:center;cursor:pointer;padding:4px 6px;border-radius:12px;position:relative;z-index:1;transition:opacity .15s;background:none;border:0;font:inherit;color:inherit}.nd .cir{width:44px;height:44px;border-radius:50%;margin:0 auto 7px;background:var(--sc);color:#fff;font-weight:700;font-size:16px;display:flex;align-items:center;justify-content:center;border:4px solid var(--card);box-shadow:0 0 0 2px var(--sc);transition:transform .12s;position:relative}.nd.hol .cir{background:var(--card);color:var(--sc)}.nd:hover .cir{transform:scale(1.1)}
.nd .ttl{font-weight:600;font-size:13px;line-height:1.3;overflow-wrap:anywhere}.nd .inf{font-size:11.5px;color:var(--mut);margin-top:2px}.nd .inf b{color:var(--sc)}.nd .wrn{position:absolute;top:-7px;right:-9px;font-size:15px;background:var(--card);border-radius:50%;line-height:1;padding:1px;color:var(--warn)}.mtr .dim{opacity:.16}
.lgd{display:flex;gap:8px 16px;flex-wrap:wrap;font-size:12px;color:var(--mut);margin-top:18px;padding-top:12px;border-top:1px solid var(--line)}.lgd i{display:inline-block;width:11px;height:11px;border-radius:50%;margin-right:6px;vertical-align:-1px;border:2px solid var(--c)}.lgd i.full{background:var(--c)}
.modal>.card.pop{width:min(1060px,95vw);max-width:none;max-height:92vh;padding:0;overflow:hidden;border-radius:16px;border-top:6px solid var(--sc);display:flex;flex-direction:column}.pop .ph{display:flex;align-items:center;gap:10px;padding:16px 22px 0}.pop .pb{padding:4px 22px 22px;overflow:auto}.pop .pf{display:flex;justify-content:space-between;align-items:center;gap:8px 12px;flex-wrap:wrap;padding:12px 22px;background:var(--card2);border-top:1px solid var(--line)}.pop .pf>span{display:flex;gap:8px;flex-wrap:wrap;font-size:13px;color:var(--mut)}
.spt{display:grid;grid-template-columns:minmax(0,1fr) 300px minmax(0,1fr);gap:66px;align-items:center;position:relative;margin-top:8px}.spt>svg{position:absolute;inset:0;width:100%;height:100%;pointer-events:none}.spt h3{margin-bottom:9px}.bigm{border:2px solid var(--sc);border-radius:16px;padding:20px 16px;text-align:center;background:var(--card);position:relative;z-index:1}.bigm .msg{font-size:12.5px;margin-bottom:12px;overflow-wrap:anywhere;max-height:130px;overflow:auto}
.tb{display:flex;gap:10px;align-items:center;border-radius:10px;padding:9px 12px;margin-bottom:8px;position:relative;z-index:1;min-width:0;width:100%;border:0;font:inherit;color:inherit;text-align:left}.tb.rd{background:var(--runbg)}.tb.wr{background:var(--okbg)}button.tb{cursor:pointer}button.tb:hover{outline:2px solid var(--run)}.tb svg{flex:none;width:18px;height:18px}.tb.rd svg{color:var(--run)}.tb.wr svg{color:var(--ok)}.tb>div{min-width:0;flex:1}.tb .mono{font-size:13px;overflow-wrap:anywhere}
.ckl{display:flex;gap:10px;padding:9px 0;border-top:1px solid var(--line);font-size:13.5px;align-items:flex-start;overflow-wrap:anywhere}.ckl>span:first-child{width:18px;font-weight:700;flex:none;text-align:center}.ckl>div{min-width:0}
.mst .nd{height:114px;display:flex;flex-direction:column;align-items:center;justify-content:flex-start}.nd.ndx{visibility:hidden}.lrr{display:grid;grid-template-columns:26px 210px minmax(0,1fr);gap:4px 12px;padding:9px 0;border-top:1px solid var(--line);align-items:start}.lrr>*{min-width:0;overflow-wrap:anywhere}@media (max-width:640px){.lrr{grid-template-columns:26px minmax(0,1fr)}.lrr>:nth-child(3){grid-column:2}}
.kdx{font-size:11px;font-weight:700;border-radius:5px;padding:1px 7px;display:inline-block;margin-top:5px}
.hg{display:grid;grid-template-columns:repeat(auto-fill,minmax(235px,1fr));gap:14px}.ht{border:1px solid var(--line);border-radius:14px;padding:16px;cursor:pointer;background:var(--card);display:flex;gap:14px;align-items:center;font:inherit;color:var(--fg);text-align:left}.ht:hover{border-color:var(--run)}.ht .icn{width:52px;height:52px;border-radius:13px;display:flex;align-items:center;justify-content:center;flex:none;background:var(--card2);color:var(--mut)}.ht .hn{font-weight:700;font-size:15px}.ht .hd{font-size:12.5px;color:var(--mut);margin-top:3px}.ht .hd b{color:var(--fg)}
.gg{display:grid;grid-template-columns:repeat(auto-fill,minmax(178px,1fr));gap:12px}.fc{border:1px solid var(--line);border-radius:12px;padding:14px 12px 11px;cursor:pointer;background:var(--card);position:relative;text-align:center;min-width:0}.fc:hover,.fc:focus-visible{border-color:var(--run)}.fc.sel{border-color:var(--run);background:var(--runbg)}.fc>.tick{position:absolute;top:10px;left:10px}.fc .mor{position:absolute;top:4px;right:6px}.fc .pic{height:50px;display:flex;align-items:center;justify-content:center}.fc .fnm{font:600 12.5px ui-monospace,Menlo,monospace;margin-top:9px;overflow:hidden;text-overflow:ellipsis;white-space:nowrap}.fc .fin2{font-size:11.5px;color:var(--mut);margin-top:3px;overflow:hidden;text-overflow:ellipsis;white-space:nowrap}
.mor{border:0;background:none;color:var(--mut);font-weight:700;font-size:16px;cursor:pointer;padding:2px 7px;border-radius:6px;line-height:1.2}.mor:hover{background:var(--hov);color:var(--fg)}.xmn{position:fixed;z-index:26;min-width:170px;background:var(--card);border:1px solid var(--line);border-radius:9px;box-shadow:0 8px 24px rgba(0,0,0,.2);padding:6px}.xmn button{display:block;width:100%;border:0;background:none;color:var(--fg);font:inherit;font-size:13px;text-align:left;padding:8px 10px;border-radius:6px;cursor:pointer}.xmn button:hover:not(:disabled),.xmn button:focus-visible{background:var(--hov)}.xmn button:disabled{opacity:.5;cursor:default}
.bc{display:flex;align-items:center;gap:8px;font-size:15px;flex-wrap:wrap;min-width:0;overflow-wrap:anywhere}.bc a{color:var(--run);text-decoration:none}.bc a:hover{color:var(--fg)}.xnm{display:inline-flex;align-items:center;gap:10px;min-width:0}.xdz{border:2px dashed var(--line);border-radius:12px;text-align:center;padding:14px;margin-top:16px;font-size:13px;color:var(--mut)}#xp-bar{background:var(--runbg)!important;border-color:var(--run)!important}
@media(max-width:1000px){.spt{grid-template-columns:minmax(0,1fr);gap:16px}.spt>svg{display:none}}@media(max-width:560px){.gg{grid-template-columns:repeat(auto-fill,minmax(140px,1fr))}}
.tx{display:grid;grid-template-columns:330px minmax(0,1fr);gap:16px;align-items:start}.tx>div:last-child{display:flex;flex-direction:column;gap:16px;min-width:0}
.card.txl{padding:0;overflow:hidden}.txl .top{padding:14px 14px 10px;border-bottom:1px solid var(--line)}[data-rc].txl>.rb{top:19px;right:20px}.txl .ts{width:100%;margin-bottom:10px;padding-right:38px}
.chips{display:flex;gap:6px;flex-wrap:wrap}.chip{border:1px solid var(--line);background:var(--card);color:var(--mut);border-radius:99px;padding:3px 11px;font-size:12px;font-weight:600;cursor:pointer}.chip.on{background:var(--fg);color:var(--bg);border-color:var(--fg)}.chip b{margin-left:5px;opacity:.75}
.txs{max-height:calc(100vh - 235px);min-height:180px;overflow:auto;padding:6px 0 10px}.txg{display:flex;align-items:center;gap:8px;padding:8px 14px 5px;font-size:12px;font-weight:700;color:var(--mut);cursor:pointer;position:sticky;top:-6px;background:var(--card);z-index:1}.txg .n{margin-left:auto;font-weight:500}.txg .dot,.txr .dot{margin:0}
.txr{display:grid;grid-template-columns:10px 1fr auto;gap:10px;align-items:center;padding:7px 14px 7px 18px;cursor:pointer;border-left:3px solid transparent}.txr:hover,.txr.on{background:var(--hov)}.txr.on{border-left-color:var(--run)}.txr .mono{overflow:hidden;text-overflow:ellipsis;white-space:nowrap}.txr small{color:var(--mut)}
.txh{display:flex;align-items:flex-start;gap:14px;flex-wrap:wrap;padding-right:34px}.txh h2{font-size:22px;line-height:1.2;overflow-wrap:anywhere}.txh h2 span,.rsn span{color:var(--mut);font-weight:500}.txm{display:flex;align-items:center;gap:7px 16px;flex-wrap:wrap;margin-top:7px;font-size:13px;color:var(--mut)}.txm b{color:var(--fg);font-weight:600}
.lsw{display:grid;grid-auto-flow:column;grid-auto-columns:minmax(0,1fr);border:1px solid var(--line);border-radius:10px;overflow:hidden;margin-top:16px}.lsw button{border:0;border-left:1px solid var(--line);background:var(--card);padding:10px 14px;text-align:left;font:inherit;color:var(--fg);cursor:pointer;min-width:0}.lsw button:first-child{border-left:0}.lsw button:hover{background:var(--card2)}.lsw b{font-size:13.5px;text-transform:capitalize;color:var(--lc)}.lsw small{display:block;color:var(--mut);font-size:12.5px;margin-top:2px}.lsw .on{background:var(--hov);box-shadow:inset 0 -3px 0 var(--lc)}.lsw .no b{opacity:.6}
.fact{display:flex;flex-wrap:wrap;gap:12px 26px}.fact span{display:block;color:var(--mut);font-size:12px}.fact b{font-size:16px;overflow-wrap:anywhere}.fact b.mono{font-size:13px}.fact .btn{padding:3px 10px;font-size:12px;margin-top:6px;color:var(--run)}.fact a b{color:var(--run)}
.bn{border:1px solid;border-radius:10px;padding:12px 16px;font-size:14px;line-height:1.5;color:var(--fg);overflow-wrap:anywhere}.bn.run{background:var(--runbg);border-color:color-mix(in srgb,var(--run) 35%,transparent)}.bn.err{background:var(--errbg);border-color:color-mix(in srgb,var(--err) 35%,transparent)}.bn.warn{background:var(--warnbg);border-color:color-mix(in srgb,var(--warn) 45%,transparent)}.bn.ok{background:var(--okbg);border-color:color-mix(in srgb,var(--ok) 35%,transparent)}.bn .mono{font-size:12.5px}.bn.act{display:flex;gap:16px;align-items:center}.bn.act>div{flex:1;min-width:0}.bn small{display:block;color:var(--mut);font-size:12.5px}.bn .btn{white-space:nowrap}
#pl-ban:empty,#pl-last:empty{display:none}#pl-ban .bn{margin-bottom:0}#pl-ban{margin-bottom:0}#tx-t td,#tx-t th{padding-left:6px;padding-right:6px}.lrun td{white-space:normal}#vl-d>.card{margin-bottom:16px}.lrun{display:grid;grid-template-columns:2fr 3fr;gap:16px}.lrun.one{grid-template-columns:1fr}.lrun>.card{margin:0 0 16px}.lrun h3{align-items:center}@media(max-width:1000px){.lrun{grid-template-columns:1fr}}
.wk{display:grid;grid-template-columns:92px minmax(0,1fr) 90px;gap:4px 16px;padding:13px 0;border-top:1px solid var(--line);align-items:center}.wk .no{font-weight:700;font-size:13px}.wk .no small{display:block;color:var(--mut);font-weight:500}.wk .f{font-size:13px;font-weight:600;overflow-wrap:anywhere;display:flex;flex-wrap:wrap;gap:4px 10px;align-items:center}.wk .m{font-size:12.5px;color:var(--mut)}.stg{font-size:11px;padding:1px 9px;margin-left:8px;color:var(--mut)}.stg.cluster{color:var(--run);background:var(--runbg)}.wk .rt{text-align:right;font-size:13px;color:var(--mut);background:none;border:0;padding:0}.wk .rt b{color:var(--fg);font-size:15px;display:block}.wk .bar{margin:9px 0 7px}.blk{display:flex;gap:3px;margin:7px 0 5px}.blk i{flex:1;height:16px;border-radius:3px;background:var(--line);max-width:52px}.blk .d{background:var(--ok)}.blk .r{background:var(--run)}.wkl{display:flex;flex-wrap:wrap;gap:6px 18px;border-top:1px solid var(--line);padding-top:12px;font-size:12.5px;color:var(--mut)}.wkl i{display:inline-block;width:11px;height:11px;border-radius:3px;margin-right:6px}
.vcw{overflow-x:auto;margin:0 -4px;padding:4px}.vc{display:grid;grid-template-columns:minmax(150px,1fr) minmax(104px,132px) minmax(150px,1fr) minmax(104px,132px) minmax(150px,1fr) minmax(104px,132px) minmax(150px,1fr);align-items:center}.vn,.va{font:inherit;color:var(--fg);text-align:left;cursor:pointer}.vn{border:1.5px solid var(--line);border-top:4px solid var(--lc);border-radius:12px;background:var(--card);padding:14px 16px;height:142px;box-sizing:border-box;display:flex;flex-direction:column;align-items:flex-start}.vn:hover{background:var(--card2)}.vn h4{margin:0;font-size:15px;color:var(--lc);letter-spacing:.3px;text-transform:uppercase}.vn .big{font-size:24px;font-weight:700;margin:5px 0 3px}.vn small,.va small{color:var(--mut);font-size:12px;display:block}.vn small{margin-top:auto}.vn.on,.va.on .vb,.vn:focus-visible,.va:focus-visible .vb{box-shadow:0 0 0 2.5px var(--run);outline:none}.va{display:flex;flex-direction:column;align-items:center;position:relative;background:none;border:0;padding:0}.va:before{content:"";position:absolute;left:0;right:0;top:21px;height:3px;background:var(--c)}.vb{position:relative;width:44px;height:44px;box-sizing:border-box;border-radius:50%;background:var(--card);border:3px solid var(--c);color:var(--c);display:flex;align-items:center;justify-content:center;font-weight:800;font-size:17px;margin-bottom:6px}.va:hover .vb{background:var(--hov)}.va small{text-align:center;line-height:1.35}.vx{display:flex;gap:12px 26px;flex-wrap:wrap;margin-top:16px;padding-top:14px;border-top:1px solid var(--line);align-items:center}.vx .vn{height:auto;padding:9px 14px;border-top-width:1.5px;border-left:4px solid var(--lc);flex-direction:row;gap:10px;align-items:center}.vx .vn h4{font-size:13px}.vx .va{width:96px}.vx>div{display:flex;align-items:center}
.vh{display:flex;align-items:center;gap:10px 14px;flex-wrap:wrap;margin-bottom:14px}.vh h2{font-size:18px;margin:0;text-transform:capitalize}.vh .sp{flex:1}.vh label.f{display:flex;align-items:center;gap:8px;font-size:13px}.cmp{display:grid;grid-template-columns:repeat(3,minmax(0,1fr));gap:12px;margin-top:14px}@media(max-width:900px){.cmp{grid-template-columns:1fr 1fr}}.cm{border:1px solid var(--line);border-radius:10px;padding:11px 14px}.cm.warn{border-color:var(--warn);background:var(--warnbg)}.cm.err{border-color:var(--err);background:var(--errbg)}.cm.warn,.cm.err{color:var(--fg)}.cm span{color:var(--mut);font-size:12.5px}.cm b{display:block;font-size:18px;margin:2px 0}.cm b span{font-weight:500;font-size:13px}.cm i{font-style:normal;font-size:12.5px;font-weight:600}
.td{display:flex;gap:14px;align-items:center;padding:12px 0;border-top:1px solid var(--line)}h3+.td{border-top:0;padding-top:2px}.td>i{font-style:normal;font-weight:700;color:var(--warn);width:16px}.td>div{flex:1;min-width:0;overflow-wrap:anywhere}.td small{display:block;color:var(--mut);font-size:12.5px;margin-top:2px}.td .btn{white-space:nowrap}
.jx{display:flex;gap:8px;flex-wrap:wrap;align-items:center;font-size:13px;margin-top:8px}.jx button{border:1px solid var(--line);background:var(--card2);color:var(--fg);border-radius:99px;padding:4px 12px;cursor:pointer;font-size:12px}.jx button.on{border-color:var(--x)}.jx b{color:var(--x)}
.tl{margin-left:9px;border-left:2px solid var(--line);padding-left:22px}.lv{position:relative;padding:0 0 18px}.lv::before{content:"";position:absolute;left:-30px;top:3px;width:12px;height:12px;border-radius:50%;border:2px solid var(--card);background:var(--ok)}.lv.bad::before{background:var(--err)}.lv.old::before{background:var(--mut)}.lv .t{display:flex;gap:4px 10px;flex-wrap:wrap;align-items:baseline}.lv .t .w{font-size:12px;margin-left:auto}
.mixb{display:flex;gap:2px;height:9px;margin:7px 0 5px;max-width:560px}.mixb i{border-radius:2px;min-width:3px}.mixl{display:flex;gap:4px 14px;flex-wrap:wrap;font-size:12px;color:var(--mut)}.mixl i{display:inline-block;width:9px;height:9px;border-radius:2px;margin-right:5px}
.rjt td{white-space:normal;max-width:none}.rjb{background:var(--line);height:10px;border-radius:3px;min-width:70px}.rjb div{height:10px;border-radius:3px;background:var(--p3);min-width:3px}
.rl{display:grid;grid-template-columns:repeat(4,minmax(0,1fr));gap:10px;margin:10px 0 14px}.rt{border:2px solid var(--line);border-radius:10px;padding:12px;cursor:pointer;background:var(--card2);position:relative}.rt.on{border-color:var(--err);background:var(--errbg)}.rt.lock{cursor:not-allowed;opacity:.6}.rt .nm{font-weight:700;color:var(--lc)}.rt .rw{font-size:18px;font-weight:700;margin:4px 0 2px}.rt small{color:var(--mut);display:block;line-height:1.5;font-size:12px}
.rt .ck{position:absolute;top:10px;right:10px;width:20px;height:20px;border-radius:50%;border:2px solid var(--line);display:flex;align-items:center;justify-content:center;font-size:12px;color:#fff}.rt.on .ck{background:#b62324;border-color:#b62324}
h2.rsn{font-size:19px;margin:-4px 0 14px;overflow-wrap:anywhere}.rs{display:flex;gap:10px;align-items:flex-start;padding:12px 0;border-top:1px solid var(--line)}.rs>div{flex:1;min-width:0}.rs>.no{flex:none;width:22px;height:22px;border-radius:50%;background:var(--line);display:flex;align-items:center;justify-content:center;font-size:12px;font-weight:700}.rs label{display:flex;gap:10px;align-items:center}
@media(max-width:1000px){.tx{grid-template-columns:minmax(0,1fr)}.txs{max-height:320px}}@media(max-width:620px){.rl{grid-template-columns:repeat(2,minmax(0,1fr))}.jn .rw{font-size:14px}}
.dvo{display:grid;grid-template-columns:210px minmax(0,1.15fr) minmax(0,1fr);gap:20px 34px}.dvo b.v{font-size:34px;line-height:1.15;display:block;font-weight:700}.dve{font-size:12.5px;font-weight:600;margin-top:10px;cursor:pointer}.dve:hover{color:var(--run)}.dvt{font-size:12.5px;font-weight:600;color:var(--mut);margin-bottom:10px}.dvg{display:flex;gap:16px;font-size:12px;font-weight:500}.dvg i{display:inline-block;width:11px;height:11px;border-radius:3px;margin-right:6px;vertical-align:-1px}
.dvo>:nth-child(2){display:flex;flex-direction:column}.dvd{display:flex;gap:6px;flex:1;min-height:118px}.dvd>div{flex:1 1 0;min-width:0;display:flex;flex-direction:column;justify-content:flex-end;text-align:center}.dvd i{display:block;flex:none;background:var(--p2);border-radius:4px 4px 0 0}.dvd>[data-go]:hover i{filter:brightness(1.15)}.dvd small{font-size:11px;color:var(--mut);border-top:1px solid var(--line);padding-top:4px;white-space:nowrap}.dvd em{font-style:normal;font-size:11.5px;font-weight:600;margin-bottom:3px}
.dvl{display:grid;grid-template-columns:var(--w) minmax(0,1fr) 88px;gap:0 12px;align-items:center;margin-bottom:11px;font-size:13px}.dvl:last-child{margin-bottom:0}.dvl>div>span{display:flex;gap:2px;height:20px}.dvl i{display:block;min-width:3px;font-style:normal;color:#fff;font-size:12px;font-weight:600;text-align:center;line-height:20px;overflow:hidden}.dvl i:first-child{border-radius:4px 0 0 4px}.dvl i:last-child{border-radius:0 4px 4px 0}.dvl i:only-child{border-radius:4px}.dvl[data-go]:hover i{filter:brightness(1.12)}.dvn{text-align:right;white-space:nowrap}.dvx{grid-column:2/-1;font-size:12px;overflow-wrap:anywhere}
@media(max-width:1240px){.dvo{grid-template-columns:200px minmax(0,1fr)}.dvo>:last-child{grid-column:1/-1}}@media(max-width:760px){.dvo{grid-template-columns:minmax(0,1fr)}.dvo>*{min-width:0}.dvd{gap:3px}}
.pgo{display:grid;grid-template-columns:220px 1fr;gap:32px;align-items:center}.pgo b.v{display:block;font-size:34px;line-height:1.15;font-weight:700}
.pgl{display:flex;gap:18px;flex-wrap:wrap;font-size:12px;margin-bottom:10px}.pgl i,.pgt i{display:inline-block;width:10px;height:10px;border-radius:3px;margin-right:6px;vertical-align:-1px}
.pgr{display:grid;grid-template-columns:64px 1fr 76px;gap:12px;align-items:center;padding:5px 0}.pgr>:last-child{text-align:right}.pgb{display:flex;gap:2px;height:22px}
.pgb span{min-width:3px;display:flex;align-items:center;justify-content:center;font-size:12px;font-weight:600;color:var(--card);overflow:hidden}.pgb span:last-child{border-radius:0 4px 4px 0}.pgb span:hover{filter:brightness(1.12)}
.pgt{position:fixed;z-index:60;pointer-events:none;background:var(--card);border:1px solid var(--line);border-radius:8px;padding:8px 12px;font-size:12px;box-shadow:0 6px 20px #0004}
.pgx{display:inline-flex;flex-direction:column;gap:8px;width:120px;margin:4px 0}.pgh{text-transform:none;letter-spacing:0;font-weight:400;font-size:12px;margin-top:2px;white-space:normal}#pg-b{overflow-x:auto}
@media(max-width:800px){.pgo{grid-template-columns:1fr;gap:16px}}
.row{display:flex;gap:16px;flex-wrap:wrap}.row>*{flex:1;min-width:260px}.card{background:var(--card);border:1px solid var(--line);border-radius:10px;padding:16px}
.card h3{font-size:12px;text-transform:uppercase;letter-spacing:.8px;color:var(--mut);margin-bottom:12px;font-weight:600;display:flex;justify-content:space-between;gap:8px}
.kpi .v{font-size:28px;font-weight:700}.kpi .s{color:var(--mut);font-size:12px}
table{width:100%;border-collapse:collapse;font-size:13px}th{text-align:left;color:var(--mut);font-size:11px;text-transform:uppercase;letter-spacing:.6px;padding:6px 8px;border-bottom:1px solid var(--line)}
td{padding:7px 8px;border-bottom:1px solid var(--line);white-space:nowrap;max-width:300px;overflow:hidden;text-overflow:ellipsis}.tw{overflow-x:auto;max-width:100%}th{white-space:nowrap}td.cut{cursor:pointer}
.cellpop{position:fixed;z-index:70;max-width:min(640px,80vw);max-height:40vh;overflow:auto;background:var(--card);border:1px solid var(--run);border-radius:8px;box-shadow:0 8px 24px rgba(0,0,0,.3);padding:10px 12px;font-size:13px}.cellpop pre{margin:0;white-space:pre-wrap;word-break:break-word;font:12px/1.5 ui-monospace,Menlo,monospace}.cellpop .btn{margin-top:8px;padding:3px 12px}
.mgrid{display:grid;grid-template-columns:repeat(auto-fit,minmax(190px,1fr));gap:10px 16px;margin-top:14px}.mk{font-size:13px}.mk .mut{font-size:11px;text-transform:uppercase;letter-spacing:.5px}
a{text-decoration:none}.s3f{color:var(--fg);cursor:pointer}.s3f:hover,.s3f:focus-visible{color:var(--run);outline:none}.newjob td{background:color-mix(in srgb,var(--ok) 18%,transparent)}.n{text-align:right;font-variant-numeric:tabular-nums}tr.click{cursor:pointer}tr.click:hover{background:var(--hov)}
.mono{font-family:ui-monospace,Menlo,Consolas,monospace;font-size:12px}
.bar{height:8px;background:var(--line);border-radius:4px;overflow:hidden}.bar>b{display:block;height:100%;background:var(--run)}.bar.ok>b{background:var(--ok)}
.chain{display:flex;align-items:stretch;flex-wrap:wrap;gap:0}.layer{flex:1;min-width:170px;border-radius:10px;padding:14px;border:1px solid var(--line);background:var(--card2);border-top-width:3px}
.layer .nm{font-weight:800;font-size:19px;letter-spacing:.3px}.layer .db{font-size:14px;margin-top:1px}.layer .lr{font-size:16px;color:var(--mut);margin:12px 0 0}.layer .lr b{font-size:36px;line-height:1.15;color:var(--fg);margin-right:3px}.layer .lp{margin-top:14px;padding-top:11px;border-top:1px solid var(--line);font-size:14px}.arrow{width:56px;display:flex;align-items:center;justify-content:center;color:var(--run);font-size:22px}
.dot{display:inline-block;width:9px;height:9px;border-radius:50%;margin-right:6px;background:var(--mut)}.dot.ok{background:var(--ok)}.dot.err{background:var(--err)}.dot.run{background:var(--run)}.dot.warn{background:var(--warn)}
.cell{text-align:center;padding:4px;border-radius:5px;font-size:12px;font-weight:600;background:var(--line);color:var(--mut)}.cell.ok{background:var(--okbg);color:var(--ok)}.cell.run{background:var(--runbg);color:var(--run)}.cell.err{background:var(--errbg);color:var(--err)}.cell.warn{background:var(--warnbg);color:var(--warn)}
.log{background:var(--code);border:1px solid var(--line);border-radius:8px;padding:12px;font:12px/1.6 ui-monospace,Menlo,monospace;white-space:pre-wrap;overflow:auto;max-height:520px}
input,select,textarea{background:var(--inp);color:var(--fg);border:1px solid var(--line);border-radius:6px;padding:6px 10px;font-size:13px}
/* File Explorer: tree + list; ticks are small boxes, not switches */
#xp-card h3 a{color:var(--run);text-decoration:none}.xa{color:var(--fg);text-decoration:none}.xa:hover{color:var(--run)}
#xp-card.drop{outline:2px dashed var(--run);outline-offset:-6px}#xp-bar[hidden]{display:none}#xp-bar{background:var(--card2);border:1px solid var(--line);border-radius:8px;padding:8px 12px}.xw{font-size:12px;margin-bottom:10px}td.xc,th.xc{width:34px}.xi{padding:3px 8px;margin-left:6px}.xi[data-del]{background:#b62324;color:#fff;border-color:#b62324}.xi[data-del]:hover{background:#8f1a1b}.xlt td:last-child,.xlt th:last-child{padding-left:56px}.bin{width:14px;height:14px;vertical-align:-2px;fill:none;stroke:currentColor;stroke-width:2;stroke-linecap:round;stroke-linejoin:round}
.xum{position:relative;display:inline-block}.xum>div{position:absolute;right:0;top:calc(100% + 6px);z-index:12;min-width:210px;background:var(--card);border:1px solid var(--line);border-radius:8px;box-shadow:0 8px 24px rgba(0,0,0,.2);padding:6px}.xum>div[hidden]{display:none}.xum>div button{display:block;width:100%;text-align:left;border:0;background:none;color:var(--fg);padding:8px 10px;border-radius:6px;cursor:pointer;font:inherit;font-size:13px}.xum>div button:hover,.xum>div button:focus{background:var(--card2);outline:none}.xum small{display:block;color:var(--mut);padding:6px 10px 4px;border-top:1px solid var(--line);margin-top:4px}
.xl{max-height:32vh;overflow:auto;border:1px solid var(--line);border-radius:8px;padding:8px 12px;background:var(--card2)}.xl>div{padding:2px 0;overflow-wrap:anywhere}.xl>.xu{display:grid;grid-template-columns:minmax(0,1fr) 80px 170px;gap:12px;align-items:center;padding:6px 0;border-bottom:1px solid var(--line)}.xu .mono{overflow:hidden;text-overflow:ellipsis;white-space:nowrap}
input[type=checkbox].tick{width:16px;height:16px;border-radius:4px;background:var(--inp)}input[type=checkbox].tick::after{content:none}input[type=checkbox].tick:checked,input[type=checkbox].tick:indeterminate{background:var(--ok);border-color:var(--ok)}
input[type=checkbox].tick:checked::after{content:"✓";inset:0;width:auto;height:auto;background:none;color:#fff;font:700 12px/14px Arial;text-align:center;transform:none}input[type=checkbox].tick:indeterminate::after{content:"–";inset:0;width:auto;height:auto;background:none;color:#fff;font:700 12px/13px Arial;text-align:center;transform:none}
label.f{display:inline-flex;gap:6px;align-items:center;margin:2px 10px 2px 0}.form{display:grid;grid-template-columns:140px 1fr;gap:10px;align-items:center}
/* switches: every checkbox is a sliding switch; green when on, amber/red for risky flags */
input[type=checkbox]{appearance:none;-webkit-appearance:none;width:38px;height:22px;border-radius:99px;background:var(--line);border:1px solid var(--mut);position:relative;cursor:pointer;flex:none;padding:0;transition:background .15s,border-color .15s;vertical-align:middle}
input[type=checkbox]::after{content:"";position:absolute;top:2px;left:2px;width:16px;height:16px;border-radius:50%;background:var(--fg);transition:transform .15s}
input[type=checkbox]:checked{background:var(--ok);border-color:var(--ok)}
input[type=checkbox]:checked::after{transform:translateX(16px);background:#fff}
input[type=checkbox]:focus-visible{outline:2px solid var(--run);outline-offset:2px}
input[type=checkbox][data-flag="--force-truncate"]:checked{background:var(--err);border-color:var(--err)}
input[type=checkbox][data-flag="--full"]:checked,input[type=checkbox][data-flag="--reload"]:checked,input[type=checkbox][data-flag="--fast-bulk"]:checked{background:var(--warn);border-color:var(--warn)}
label.f:has(input[data-flag="--force-truncate"]:checked){color:var(--err)}
label.f:has(input[data-flag="--full"]:checked),label.f:has(input[data-flag="--reload"]:checked),label.f:has(input[data-flag="--fast-bulk"]:checked){color:var(--warn)}
tr.sel td{background:var(--line)}.vpre .vl{min-height:1em}.vbl{content-visibility:auto}.vbl:nth-last-child(-n+2){content-visibility:visible}
.sgbox{position:fixed;z-index:60;display:none;overflow:hidden;background:var(--card);border:1px solid var(--line);border-radius:8px;box-shadow:0 8px 24px rgba(0,0,0,.25);font-size:13px}.sgl{overflow-y:auto;overscroll-behavior:contain}.sgi{display:flex;justify-content:space-between;align-items:center;gap:12px;height:34px;padding:0 10px;cursor:pointer}.sgi.on,.sgi:hover{background:var(--line)}.sgi.off{opacity:.5}.sgn,.sgf{padding:6px 10px;color:var(--mut);font-size:12px}.sgf{border-top:1px solid var(--line);display:flex;justify-content:space-between;gap:10px}.sgf .one{overflow:hidden;text-overflow:ellipsis;white-space:nowrap;min-width:0}.sgf a{cursor:pointer;color:var(--run);white-space:nowrap}
.toolbar{display:flex;gap:8px;align-items:center;flex-wrap:wrap;margin-bottom:12px}
/* every page: the search bar (.ts) fills the row up to the filters / paging (.tr) on its right; filters that do not fit get their own row and share its full width */
.ts{flex:1000 1 280px;min-width:min(260px,100%);font-size:14px;padding:9px 12px}.tr{margin-left:auto;display:flex;gap:8px;align-items:center;flex-wrap:wrap;justify-content:flex-end}
.ts~.tr{flex:1 1 auto}.ts~.tr>select,.ts~.tr>.dr{flex:1 1 auto}.ts~.tr>input{flex:2 1 72px;min-width:72px}.ts~.tr>span:empty{display:none}.dr{display:inline-flex;gap:8px;align-items:center}.dr input,.dr select{flex:1 1 auto}
th.sortable{cursor:pointer;user-select:none}th.sortable:hover{color:var(--fg)}
.hbar{display:flex;gap:10px;align-items:center;margin:4px 0}.hbar .lbl{width:34%;overflow:hidden;text-overflow:ellipsis;white-space:nowrap;font-size:12px}.hbar .track{flex:1;background:var(--card2);border-radius:4px;height:12px;overflow:hidden}.hbar .track b{display:block;height:100%;background:var(--run)}
.btn[disabled]{opacity:.45;cursor:default}

.ck{display:inline-flex;align-items:center;justify-content:center;width:22px;height:22px;border-radius:50%;font-size:13px;font-weight:700;color:#fff;flex:none}
.ck.ok{background:var(--ok);box-shadow:0 0 8px var(--ok)}.ck.err{background:var(--err);box-shadow:0 0 8px var(--err)}.ck.warn{background:var(--warn)}.ck.skip,.ck.info{background:var(--line);color:var(--mut)}
.ck-sum{display:flex;gap:8px;margin-bottom:12px}.ck-g{border:1px solid var(--line);border-radius:8px;margin-bottom:10px;padding:8px 12px;background:var(--card2)}.ck-h,.ck-g summary{display:flex;gap:8px;align-items:center;margin-bottom:4px;cursor:default}.ck-g summary{cursor:pointer}
.ck-row{display:grid;grid-template-columns:30px 220px 1fr;gap:6px;align-items:center;padding:3px 0;border-top:1px solid var(--line);font-size:13px}.ck-row.sub{padding-left:28px}.ck-d{color:var(--mut);overflow-wrap:anywhere}
.ck-run{display:flex;gap:10px;align-items:center;color:var(--mut)}.spin{width:16px;height:16px;border:2px solid var(--line);border-top-color:var(--run);border-radius:50%;animation:sp .8s steps(8) infinite}@keyframes sp{to{transform:rotate(360deg)}}

body.mini aside{width:62px;padding:16px 6px}body.mini .nl,body.mini .lf{display:none}body.mini .nav{justify-content:center;padding:9px 0}body.mini .logo{text-align:center;padding:4px 0 16px}
#burger{padding:5px 11px;font-size:16px}
@media(max-width:800px){aside{position:fixed;z-index:15;transform:translateX(-100%)}body.navopen aside{transform:none;box-shadow:0 0 40px #0008}body.mini aside{width:220px}body.mini .nl,body.mini .lf,body.mini #brand .lf{display:revert}body.mini #brand .mk{display:none}}
#me{position:relative;flex:none}#me-b{display:flex;align-items:center;gap:9px;padding:4px 12px 4px 5px;border:1px solid var(--line);border-radius:99px;background:var(--card);cursor:pointer;color:var(--fg);font:600 13px Inter,system-ui,Segoe UI,Arial,sans-serif}#me-n{max-width:160px;overflow:hidden;text-overflow:ellipsis;white-space:nowrap}#me .av{width:26px;height:26px;border-radius:50%;background:var(--btn);color:#fff;display:flex;align-items:center;justify-content:center;flex:none}
#me .mm{display:none;position:absolute;right:0;top:100%;padding-top:8px;width:230px}#me:hover .mm,#me.open .mm,#me:has(.mm :focus-visible) .mm{display:block}#me .mb{background:var(--card);border:1px solid var(--line);border-radius:10px;box-shadow:0 8px 24px rgba(0,0,0,.35);padding:6px}#me .mi{display:flex;width:100%;justify-content:space-between;align-items:center;padding:9px 10px;border-radius:7px;font:13px Inter,system-ui,Segoe UI,Arial,sans-serif;background:none;border:0;color:var(--fg);text-align:left;cursor:pointer}#me .mi:not(.ro):hover{background:var(--hov)}#me .ro{border-bottom:1px solid var(--line);border-radius:0;margin-bottom:4px;cursor:default}
@media(max-width:560px){.tabs{flex-wrap:wrap}#me-n,#hdr>.mut{display:none}#me-b{padding:4px}header{padding:0 12px;gap:8px}}
#env-i{font-size:12.5px;color:var(--mut)}#env-b{display:flex;flex-direction:column;gap:16px}.eic{width:36px;height:36px;border-radius:10px;background:var(--runbg);color:var(--run);display:flex;align-items:center;justify-content:center;flex:none}.pen{position:absolute;top:12px;right:13px;color:var(--mut);font-size:13px;opacity:.6}
.epic{display:grid;grid-template-columns:minmax(200px,270px) 70px minmax(0,1fr)}.arw{position:relative}.arw svg{position:absolute;inset:0;width:100%;height:100%}.arw b{position:absolute;right:0;top:50%;transform:translateY(-50%);color:var(--mut);font-size:17px;line-height:1}.es3{display:flex;flex-direction:column;gap:14px;justify-content:center}
.ebx,.ecd,.edb,.ehd{font:inherit;color:inherit;text-align:left;cursor:pointer;min-width:0;position:relative}.ebx{border:1px solid var(--line);border-radius:14px;background:var(--card);padding:14px 16px;width:100%}.ebx:hover,.ecd:hover{border-color:var(--run)}.ebx:hover .pen,.ecd:hover .pen,.ehd:hover .pen{opacity:1;color:var(--run)}.epic .t1{font-size:12px;font-weight:700;color:var(--mut);display:flex;gap:8px;align-items:center}.ebx .t2{font:700 13.5px ui-monospace,Menlo,monospace;margin-top:7px;overflow-wrap:anywhere}.ebx .t3{font-size:12.5px;color:var(--mut);margin-top:4px}
.eau{border:2px solid var(--run);border-radius:18px;padding:16px;min-width:0;background:color-mix(in srgb,var(--runbg) 45%,var(--card))}.ehd{display:flex;gap:14px;align-items:center;width:100%;margin-bottom:16px;background:none;border:0;padding:0 28px 0 0;border-radius:10px}.ehd .pen{top:2px;right:2px}.ehd>div{min-width:0}.ehd b.mono{font-size:14.5px;overflow-wrap:anywhere}.ehd:hover b.mono{color:var(--run)}.efx{display:flex;flex-wrap:wrap;gap:4px 18px;font-size:12.5px;color:var(--mut);margin-top:5px}.efx b{color:var(--fg);font-weight:600}
.edbs{display:flex;align-items:center}.edbs>i{font-style:normal;color:var(--mut);padding:0 7px}.edbs.xt{flex-wrap:wrap;gap:10px}.edbs.xt .edb{flex:0 1 200px}.edb{flex:1;border:1px solid var(--line);border-top:4px solid var(--lc);border-radius:12px;background:var(--card);padding:11px 12px;text-align:center}.edb:hover{border-color:var(--lc)}.edb svg{color:var(--lc)}.edb .ln{font-weight:700;color:var(--lc);font-size:13px;text-transform:capitalize;margin-top:3px}.edb .dn{font:600 12.5px ui-monospace,Menlo,monospace;margin-top:4px;overflow-wrap:anywhere}
.ecs{display:grid;grid-template-columns:repeat(2,minmax(0,1fr));gap:16px}.ecl{display:grid;gap:16px;grid-template-rows:auto 1fr}.ecd{border:1px solid var(--line);border-radius:14px;background:var(--card);padding:16px 18px 8px;display:block;align-self:stretch;width:100%}.ecs>.ecd{align-self:start}.ecd .hh{display:flex;gap:12px;align-items:center;margin-bottom:8px;padding-right:20px}.ecd .hh b{font-size:15px;display:block}.ecd .hh small{color:var(--mut);font-size:12.5px}.ecl .ecd{display:flex;flex-direction:column}
.ekv{display:flex;justify-content:space-between;gap:14px;padding:8px 6px;margin:0 -6px;border-top:1px solid var(--line);font-size:13.5px}.ekv:hover{background:var(--hov)}.ekv>span:first-child{color:var(--mut)}.ekv>span:last-child{text-align:right;overflow-wrap:anywhere;min-width:0}.ekv b{font-weight:600}.ekv small{display:block;font-size:12px}.ekv .own,.efx .own{color:var(--run)}.ekv .own:before{content:"●";font-size:8px;vertical-align:2px;margin-right:6px}
.modal>.card.eed{width:min(760px,95vw);max-width:none;max-height:90vh;overflow:hidden;display:flex;flex-direction:column;border-radius:16px;padding:22px 26px 18px;margin:0}.eh2{display:flex;gap:14px;align-items:center;margin-bottom:16px}.eh2>div{flex:1;min-width:0;font-size:13px}.eh2 h2{font-size:19px;margin:0}.efs{overflow:auto;margin:0 -14px;padding:0 14px}
.efd{display:grid;grid-template-columns:minmax(0,1fr) 270px;gap:6px 22px;padding:13px 0;border-top:1px solid var(--line);align-items:center}.efd.dirty{background:var(--warnbg);margin:0 -12px;padding:13px 12px;border-radius:8px}.efd .a b{font-size:14px}.efd .a code{font:11.5px ui-monospace,Menlo,monospace;color:var(--mut);display:block;margin-top:1px}.efd .a small{display:block;color:var(--mut);font-size:12.5px;margin-top:4px;line-height:1.45;overflow-wrap:anywhere}.efd .a small.warn{color:var(--warn)}
.efd .c{display:flex;align-items:center;gap:8px}.efd .c input:not([type=checkbox]),.efd .c select{flex:1;min-width:0;width:100%}.efd .c .u{color:var(--mut);font-size:12.5px;white-space:nowrap}.efd .df{font-size:12px;color:var(--mut);margin-top:5px;min-height:16px;overflow-wrap:anywhere}.efd .df button{border:0;background:none;color:var(--run);font:inherit;padding:0;cursor:pointer}.eft{display:flex;justify-content:flex-end;gap:10px;border-top:1px solid var(--line);padding-top:16px;align-items:center}.eft .mut{flex:1;font-size:12.5px}
@media(max-width:1180px){.epic{grid-template-columns:minmax(0,1fr);gap:14px}.arw{display:none}.es3{flex-direction:row}}@media(max-width:760px){.ecs,.efd{grid-template-columns:minmax(0,1fr)}.es3{flex-direction:column}.edbs{flex-wrap:wrap;gap:10px}.edbs>i{display:none}.edb{flex:1 1 40%}.eft{flex-wrap:wrap}.eft .mut{flex:1 1 100%}}
.lpt input:not([type=checkbox]),.lpt select{width:100%;min-width:90px}.lpt td.dirty{background:var(--warnbg)}
#login{flex:1;min-height:100vh;display:flex;flex-direction:column;align-items:center;justify-content:center;padding:20px}#login .card{width:380px;max-width:100%;padding:28px}#login .logo{padding:0 0 4px;font-size:22px;text-align:center}#login label{display:block;font-size:12px;color:var(--mut);margin:14px 0 5px}#login input{width:100%;padding:10px 12px;font-size:14px}#login .btn{width:100%;margin-top:20px;padding:10px}#login .msg{min-height:20px;margin-top:12px;font-size:13px}
.cols2{display:grid;grid-template-columns:1fr 1fr;gap:0 32px}@media(max-width:900px){.cols2{grid-template-columns:1fr}}
.fh{font-size:12px;text-transform:uppercase;letter-spacing:.8px;color:var(--mut);margin:0 0 4px;padding-bottom:6px;border-bottom:1px solid var(--line)}.ev+.fh{margin-top:26px}
.frow{display:flex;padding:9px 0;border-bottom:1px solid var(--line)}.frow.sw{gap:12px;align-items:flex-start}.frow.sw input{margin-top:2px}.frow.vl{flex-direction:column;gap:5px}.frow.vl input,.frow.vl select{width:100%}
.card h3 .btn{text-transform:none;letter-spacing:0}.acts{display:flex;gap:8px}
.prow{display:flex;justify-content:space-between;align-items:center;gap:10px;padding:8px 0;border-bottom:1px solid var(--line)}.prow:last-child{border-bottom:0}
.pcol{flex:1;min-width:280px;border:1px solid var(--line);border-radius:10px;padding:4px 16px 8px;background:var(--card2)}.pcol h4{font-size:12px;text-transform:uppercase;letter-spacing:.8px;color:var(--mut);padding:10px 0 4px;margin:0}.pcol .btn{min-width:90px}
.modal .card.wide{width:780px;max-height:86vh;overflow:auto}
.gn{cursor:pointer;transition:opacity .15s}.gn.dim{opacity:.18}.gn:hover rect{stroke-width:3}.ge{transition:opacity .15s}.ge.dim{opacity:.07}.ge.hl{stroke:var(--run);stroke-width:2.6}
.gscroll{overflow:auto;border:1px solid var(--line);border-radius:8px;background:var(--card2)}.gbar{display:flex;gap:10px;align-items:center;margin-bottom:8px;flex-wrap:wrap;min-height:30px}
.tabs{display:flex;gap:4px;border-bottom:1px solid var(--line)}.tabs div{text-transform:uppercase;padding:8px 14px;color:var(--mut);border-bottom:2px solid transparent;cursor:pointer}.tabs .on{color:var(--fg);border-color:var(--run)}
.steps{display:flex;gap:8px;flex-wrap:wrap}.step{flex:1;min-width:90px;text-align:center;padding:10px 4px;border-radius:8px;background:var(--card2);border:1px solid var(--line);font-size:12px;cursor:pointer}
.step.done .c{background:var(--ok);color:#fff}.step.done .c::after{content:" ✓"}.step.failed{border-color:var(--err)}.step.failed .c{background:var(--err);color:#fff}.step .st{display:block;font-size:11px;color:var(--mut);min-height:13px}
/* selected step = thick green border only; running step = green fill that fades softly in and out (both: the border sits outside the fill) */
.step.on{border-color:var(--ok);box-shadow:inset 0 0 0 2px var(--ok)}
.step.running{border-color:var(--btn);background:var(--btn);color:#fff;animation:stepfade 1.2s steps(5) infinite alternate}.step.running .c{background:#fff;color:var(--btn)}.step.running .st{color:#fff}
.step.running.on{box-shadow:none;outline:3px solid var(--ok);outline-offset:2px}
@keyframes stepfade{to{background:color-mix(in srgb,var(--btn) 45%,var(--card2))}}[data-theme=light] .step.running{animation-name:stepfadel}@keyframes stepfadel{to{background:color-mix(in srgb,var(--btn) 72%,#fff)}}
[data-motion=off] *,[data-motion=off] ::before,[data-motion=off] ::after{animation:none!important;transition:none!important}
.stephelp{margin-top:12px;font-size:13px;color:var(--mut)}.stephelp b{color:var(--fg);margin-right:6px}
.rb{width:26px;height:26px;padding:0;border-radius:7px;border:1px solid transparent;background:none;color:var(--mut);font-size:16px;line-height:1;cursor:pointer;display:inline-flex;align-items:center;justify-content:center}
.rb:hover,.rb:focus-visible{color:var(--fg);border-color:var(--line);background:var(--card2);outline:none}.rb span{display:block}.rb.busy{color:var(--run);cursor:default}.rb.busy span{animation:sp .8s steps(8) infinite}
header .rb{width:34px;height:33px;border-color:var(--line);background:var(--card);color:var(--fg);font-size:17px}
[data-rc]{position:relative}[data-rc]>.rb{position:absolute;top:9px;right:9px}[data-rc]>h3,[data-rc]>.toolbar:first-child,[data-rc]>div:first-child>.toolbar:first-child{padding-right:28px}
.go{cursor:pointer}.card.go:hover,.layer.go:hover,.go:focus-visible{border-color:var(--run)}[data-go]:focus-visible{outline:2px solid var(--run);outline-offset:1px}tr[data-go]:focus-visible{outline-offset:-2px}
.dg{display:grid;grid-template-columns:1.15fr 1fr;gap:16px;align-items:start}.dg>*,.fm>*{min-width:0}@media(max-width:1100px){.dg{grid-template-columns:minmax(0,1fr)}}.dc{display:flex;flex-direction:column;gap:16px}.fm{display:grid;grid-template-columns:1fr 1fr;gap:16px}
#dash-obj td{padding:5px 8px}.lc{display:grid;grid-template-columns:1fr 1fr;gap:12px;margin-top:12px;font-size:14px;color:var(--mut)}.lc b{display:block;color:var(--fg);font-size:22px;line-height:1.25}
.gb{padding:14px 16px}.gb>.gr:first-child{margin-top:0}.gb .ts{display:block;width:calc(100% - 28px);min-width:0}.gr{display:flex;flex-wrap:wrap;gap:8px 14px;align-items:center;margin-top:10px}.gl,.gp{display:flex;flex-wrap:wrap;gap:8px;align-items:center}.gp{margin-left:auto}.gb select,.gb .btn,.gb .sw2,.gb input[type=date]{height:34px;box-sizing:border-box}.gb .btn{white-space:nowrap;padding:0 12px;display:inline-flex;align-items:center}.gb .pgb{width:34px;justify-content:center;padding:0;font-size:17px}.gb select{padding:0 6px 0 9px}.gb .gp .mut{font-size:13px;white-space:nowrap}.gdx{display:inline-flex;gap:8px;align-items:center}.gdx[hidden]{display:none}.gb input[type=date]{width:132px}.gb .gr:not(:has(.gl>*,.gp>*)){display:none}.dt-extra:not(:empty){margin-top:16px}.dt-extra+.dt-body{margin-top:16px}.gb+#ob-t{margin-top:16px}.gb [data-days]{width:118px}
.toolbar .btn{white-space:nowrap}.tr .dr [data-size]{flex:0 0 74px}.tr .dr:has([data-size]){justify-content:flex-end}
@media(max-width:800px){.dr{flex-wrap:wrap}}
.tabs .btn+.btn{margin-left:0!important}.tabs:has(.btn){flex-wrap:wrap}.tabs .btn{margin-left:auto;align-self:center;padding:4px 12px;font-size:12px}
.steps{padding-top:8px}.step{position:relative}.cnt{position:absolute;top:-9px;right:-5px;z-index:1;min-width:26px;padding:1px 7px;border-radius:10px;border:1px solid var(--line);background:var(--card);color:var(--fg);font:700 11px/16px inherit;font-family:inherit;cursor:pointer}
.cnt:hover,.cnt:focus-visible{border-color:var(--ok);outline:none}.cnt.bad::after{content:"";display:inline-block;width:6px;height:6px;border-radius:50%;background:var(--err);margin-left:5px;vertical-align:1px}
.step .c{width:26px;height:26px;border-radius:50%;margin:0 auto 6px;display:flex;align-items:center;justify-content:center;font-weight:700;background:var(--line)}
.ewn{width:560px!important}.ewn.rk{border-top:5px solid var(--warn)}.ewn h2{font-size:18px;margin:0 0 12px}.ewn.rk h2 span{color:var(--warn)}.ewn p{margin:0 0 10px;line-height:1.5}.ewn ul{margin:0 0 6px;padding-left:20px;line-height:1.7}.ewl{border:1px solid var(--line);border-radius:8px;margin:0 0 12px;max-height:42vh;overflow:auto}.ewl>div{padding:9px 12px;border-top:1px solid var(--line);overflow-wrap:anywhere}.ewl>div:first-child{border-top:0}.ewl code{font-size:12px;color:var(--mut)}.ewl s{color:var(--mut)}.ewb{display:flex;gap:8px;justify-content:flex-end;flex-wrap:wrap;margin-top:16px}#jfab{position:fixed;right:22px;bottom:20px;z-index:15;display:flex;align-items:center;gap:10px;padding:11px 18px 11px 15px;border-radius:99px;border:1px solid var(--line);background:var(--card);color:var(--fg);font:inherit;font-weight:600;font-size:13.5px;line-height:1.2;cursor:pointer;box-shadow:0 6px 22px #0003}#jfab:hover,#jfab.on{border-color:var(--run)}
#jfab .sp{width:15px;height:15px;border-radius:50%;border:2.5px solid var(--runbg);border-top-color:var(--run);animation:jsp 1s steps(8) infinite;flex:none}@keyframes jsp{to{transform:rotate(360deg)}}
#jflag{position:fixed;right:22px;bottom:72px;z-index:15;background:var(--fg);color:var(--bg);border-radius:10px;padding:10px 15px;font-size:13.5px;font-weight:600;box-shadow:0 6px 22px #0003;cursor:pointer;max-width:min(420px,88vw);overflow-wrap:anywhere}#jflag::after{content:"";position:absolute;right:26px;bottom:-7px;border:solid transparent;border-width:8px 8px 0;border-top-color:var(--fg)}#jflag small{display:block;font-weight:500;opacity:.75;margin-top:2px;font-size:12.5px}body[data-page=overview] #jfab,body[data-page=overview] #jflag:not(.end){display:none}body[data-page=overview] #jflag{bottom:22px}body[data-page=overview] #jflag::after{display:none}.jk{margin-right:7px}.jk.finished{color:#4ac26b}.jk.failed{color:#ff8182}[data-theme=dark] .jk.finished{color:#1a7f37}[data-theme=dark] .jk.failed{color:#b62324}body[data-page]:not([data-page=overview]) .content{padding-bottom:84px}
.modal .card.jp{width:98vw;max-width:none;height:96vh;padding:0;display:flex;flex-direction:column;overflow:hidden}.jph{display:flex;align-items:center;gap:10px 12px;flex-wrap:wrap;padding:9px 16px;border-bottom:1px solid var(--line)}.jph h2{font-size:17px}.jpb{flex:1;min-height:0;display:grid;grid-template-columns:400px minmax(0,1fr)}
.jpl{border-right:1px solid var(--line);display:flex;flex-direction:column;min-height:0;min-width:0}.jtb .chips{gap:4px}.jtb .chip{padding:3px 7px;font-size:11px}.jtb .chip b{margin-left:3px}.vtb{display:flex;align-items:center;gap:8px 14px;flex-wrap:wrap;margin-bottom:9px;flex:none}.vtb .vq{flex:1 1 220px;min-width:0}.vtb .vs,.vtb .ff{font-size:13px;white-space:nowrap}.vtb .vs b:not(.warn){color:var(--fg)}.jtb{padding:10px 12px 9px;display:flex;flex-direction:column;gap:9px}.jpl .li{overflow:auto;flex:1;min-height:0}
.jr{display:grid;grid-template-columns:10px minmax(0,1fr) auto;gap:4px 9px;padding:8px 12px;border-top:1px solid var(--line);cursor:pointer;align-items:center}.jr>b{grid-column:2/-1}.jr:hover{background:var(--card2)}.jr.on{background:var(--hov);box-shadow:inset 3px 0 0 var(--run)}.jr .dot{margin:0}.jr b{font:600 13px ui-monospace,Menlo,monospace;overflow:hidden;text-overflow:ellipsis;white-space:nowrap}.jr small{grid-column:2;color:var(--mut);font-size:12.5px}.jrt{display:flex;align-items:center;gap:5px;justify-self:end}.jrt .pill{font-size:11px;padding:1px 8px}.jr .btn{padding:1px 10px;font-size:12px}
.jpr{display:flex;flex-direction:column;min-height:0;min-width:0;padding:10px 14px 12px}#jp-w{flex:1;min-height:0;display:flex;flex-direction:column}#jp-w .vpre{flex:1;min-height:120px;max-height:none;line-height:1.45;padding:8px 12px;margin:0}
@media(max-width:900px){.jpb{grid-template-columns:minmax(0,1fr);grid-template-rows:max-content max-content;overflow:auto}.jpl{border-right:0;border-bottom:1px solid var(--line);height:30vh}.jpr{height:62vh}}@media(max-width:620px){#jp-dl,#fv-dl{font-size:0;padding:6px 12px}#jp-dl:first-letter,#fv-dl:first-letter{font-size:14px}.fvc>h3{flex-wrap:wrap;gap:8px}.fvc>h3>span:first-child{flex:1 1 180px}}
.fxy button{text-transform:capitalize;font-weight:600}.fxy .on{box-shadow:inset 0 -3px 0 var(--lc)}.fxi{grid-area:1/3/3/4;width:22px;height:22px;border-radius:50%;display:inline-flex;align-items:center;justify-content:center;font-size:12px;font-weight:700;color:var(--mut);border:1.5px solid var(--line)}.fxi.ok{background:var(--ok);border-color:var(--ok);color:#fff}.fxi.err{background:var(--err);border-color:var(--err);color:#fff}.fxi.warn{border-color:var(--warn);color:var(--warn);background:var(--warnbg)}.fxd{display:flex;gap:14px;align-items:flex-start;margin-bottom:16px}.fxw{font-size:14.5px;margin:3px 0 4px}
.fxl{max-height:calc(100vh - 210px);min-height:200px;overflow:auto}.fxg{display:flex;justify-content:space-between;font-size:11.5px;font-weight:700;letter-spacing:.5px;text-transform:uppercase;color:var(--mut);padding:9px 16px 7px;background:var(--card2);border-top:1px solid var(--line);position:sticky;top:0;z-index:1}.fxl .fxg:first-child{border-top:0}
.fxr{display:grid;grid-template-columns:28px minmax(0,1fr) auto;gap:2px 10px;align-items:center;width:100%;text-align:left;padding:9px 16px;border:0;border-top:1px solid var(--line);cursor:pointer;background:none;color:var(--fg);font:inherit}.fxr:hover{background:var(--card2)}.fxr.on{background:var(--hov);box-shadow:inset 3px 0 0 var(--run)}.fxr .no{font-weight:700;color:var(--mut);font-size:13px}.fxr b{font-size:13.5px;font-weight:600;overflow:hidden;text-overflow:ellipsis;white-space:nowrap}.fxr small{grid-column:2;font-size:12px;color:var(--mut)}
.fxh{font-size:21px;line-height:1.3;overflow-wrap:anywhere}.fxh .kdx{vertical-align:middle}
.fxo{flex:none;display:inline-flex;align-items:center;justify-content:center;width:32px;height:32px;border-radius:50%;font-size:15px;font-weight:700;border:2px solid var(--line);color:var(--mut)}.fxo.ok{background:var(--ok);border-color:var(--ok);color:#fff}.fxo.err{background:var(--err);border-color:var(--err);color:#fff}.fxo.warn{border-color:var(--warn);background:var(--warnbg);color:var(--warn)}
.fxn{display:grid;grid-template-columns:repeat(4,minmax(0,1fr));gap:12px;margin-bottom:16px}.fxn div{border:1px solid var(--line);border-radius:10px;padding:10px 14px}.fxn b{display:block;font-size:21px;line-height:1.2}.fxn span{font-size:12px;color:var(--mut)}.tabs.fxt{margin-bottom:14px}
.fxf{border:1px solid var(--line);border-left:4px solid var(--err);border-radius:9px;padding:11px 14px;margin:0 0 10px}.fxf .hd{display:flex;gap:10px;align-items:baseline;font-size:12px;color:var(--mut)}.fxf .hd .mono{font-weight:600}.fxf .lk{margin-left:auto;background:none;border:0;color:var(--run);font:inherit;font-weight:600;cursor:pointer;padding:0}.fxf .lk:hover{}.fxf .er{color:var(--err);font-weight:600;margin:4px 0 7px;overflow-wrap:anywhere}.fxf .so{font-size:13px;line-height:1.55;overflow-wrap:anywhere}.fxf code{background:var(--card2);border:1px solid var(--line);border-radius:5px;padding:1px 5px;font-size:12px}
.log.fxc{max-height:56vh;padding:8px 0;margin:0}.fxc>div{display:grid;grid-template-columns:52px minmax(0,1fr);gap:12px;padding:0 12px 0 0}.fxc i{font-style:normal;text-align:right;color:var(--mut);opacity:.7;user-select:none}.fxc span{white-space:pre-wrap;overflow-wrap:anywhere}.fxc .bad{background:var(--errbg)}
@media(max-width:1000px){.fxl{max-height:360px}}@media(max-width:760px){.fxn{grid-template-columns:1fr 1fr}}
/* one thin scrollbar everywhere: a 2 px line, 5 px under the mouse, 10 px to grab. No page and no window sets its own */
::-webkit-scrollbar{width:10px;height:10px}::-webkit-scrollbar-track,::-webkit-scrollbar-corner{background:transparent}::-webkit-scrollbar-button{display:none}::-webkit-scrollbar-thumb{border:4px solid transparent;border-radius:99px;background:color-mix(in srgb,var(--mut) 85%,transparent) padding-box;min-height:40px;min-width:40px}::-webkit-scrollbar-thumb:hover,::-webkit-scrollbar-thumb:active{border-width:2px 3px 3px 2px;background-color:var(--mut)}
@supports not selector(::-webkit-scrollbar){*{scrollbar-width:thin;scrollbar-color:color-mix(in srgb,var(--mut) 85%,transparent) transparent}}html:has(.modal){overflow:hidden}
.modal{position:fixed;inset:0;background:#0009;display:flex;align-items:center;justify-content:center;z-index:20}.modal .card{width:520px;max-width:92vw}
.modal .btn{white-space:nowrap}#toasts{pointer-events:none;position:fixed;right:22px;bottom:22px;z-index:75;display:flex;flex-direction:column;align-items:flex-end;gap:8px;max-width:min(480px,88vw)}body:not([data-page=overview]):has(#jfab) #toasts{bottom:72px}body:not([data-page=overview]):has(#jflag) #toasts{bottom:calc(82px + var(--jfh,62px))}
.toast{background:var(--fg);color:var(--bg);border-radius:10px;padding:10px 15px;font-size:13.5px;font-weight:600;box-shadow:0 6px 22px #0003;overflow-wrap:anywhere}.toast.err::before{content:"⚠";margin-right:8px;color:#ff8182}[data-theme=dark] .toast.err::before{color:#b62324}svg text{fill:var(--fg);font-family:inherit}
@media(max-width:900px){aside{display:none}}
.ctw{overflow:auto;border:1px solid var(--line);border-radius:8px}.ctw:focus-visible{outline:none;border-color:var(--run)}.ct{border-collapse:separate;border-spacing:0;font-size:12.5px;table-layout:fixed}.ct th{text-transform:none;letter-spacing:0;position:sticky;top:0;z-index:2;background:var(--card2);cursor:pointer;white-space:nowrap;overflow:hidden;text-overflow:ellipsis;border-bottom:1px solid var(--line)}
.ct td{box-sizing:border-box;height:28px;padding:0 8px;white-space:pre;overflow:hidden;text-overflow:ellipsis;font-family:ui-monospace,Menlo,Consolas,monospace;border-right:1px solid var(--line)}.ct .no{position:sticky;left:0;z-index:1;background:var(--card2);color:var(--mut);text-align:right;cursor:default}.ct th.no{z-index:3}.ct td.gap{padding:0;border:0}
.ct .no:last-child:not(:first-child){position:static;padding:0 4px;text-align:center}.ct th.no:last-child{position:sticky!important;left:auto}.ct .xi{padding:1px 8px}.ct.cte td:not(.no){cursor:text}.ct.cte td:not(.no):hover{outline:1px solid var(--run);outline-offset:-1px}.ct td.chg,.ct tr.add td:not(.no){background:color-mix(in srgb,var(--warn) 18%,transparent)}.ct tr.del td:not(.no){text-decoration:line-through;opacity:.55}.ct.cte td.lk{background:var(--card2);color:var(--mut);cursor:not-allowed}
.ct td.in{padding:0;overflow:visible;position:relative;z-index:1}.ct textarea{position:absolute;left:-1px;top:-1px;min-height:30px;font:inherit;padding:5px 7px;border:2px solid var(--run);border-radius:0;background:var(--inp);color:var(--fg);resize:both;box-sizing:border-box;z-index:4}
.modal .card.wide.fvc{width:min(1500px,96vw);max-width:none;overflow:hidden;height:95vh;max-height:95vh;display:flex;flex-direction:column;padding:12px 16px 14px}.fvc>h3{margin-bottom:10px;flex:none;text-transform:none;letter-spacing:0;font-size:15px;color:var(--fg);overflow-wrap:anywhere}.fvc>h3 .mut{font-weight:500;font-size:12.5px}.fvc>h3>span>.mut{margin-left:9px}.fvc .acts{align-items:center;flex:none}#fs-body{flex:1;min-height:0;display:flex;flex-direction:column;overflow:hidden}#fs-body>.ctw{flex:1;min-height:0}#fs-body>.mdw{flex:1;min-height:0;height:auto}
.lmo:not(:empty){text-align:center;padding:12px;position:sticky;left:0}.fsh{display:flex;gap:4px;margin-bottom:9px;flex-wrap:wrap;flex:none}.fsh button{border:1px solid var(--line);background:var(--card);color:var(--fg);border-radius:8px;padding:5px 13px;font:inherit;font-size:13px;font-weight:600;cursor:pointer}.fsh button.on{background:var(--hov);border-color:var(--run)}.fnt{font-size:12.5px;margin-bottom:8px;flex:none}
.vtx{flex:1;min-height:0;overflow:auto;margin:0;max-height:none;padding:8px 0;line-height:18px;white-space:pre-wrap;overflow-wrap:anywhere;tab-size:4}.ftl{position:relative;padding:0 14px 0 72px;min-height:18px}.ftl:before{content:attr(data-n);position:absolute;left:0;width:56px;text-align:right;color:var(--mut);opacity:.75;user-select:none}.ftl.ch{background:var(--warnbg)}.ftl.ch:before{color:var(--warn);opacity:1;font-weight:700}.ftl.hit{background:color-mix(in srgb,var(--run) 20%,transparent)}.vtx.edt{border-color:var(--run);outline:none;box-shadow:0 0 0 1px var(--run)}.fv-s{margin-right:8px}
.mdw{display:flex;gap:20px;height:70vh}.mdn{flex:0 0 230px;overflow:auto;font-size:12.5px;border-right:1px solid var(--line);padding-right:10px}.mdn a{display:block;padding:3px 6px;color:var(--mut);text-decoration:none;border-radius:5px;overflow-wrap:anywhere}.mdn a:hover{background:var(--hov);color:var(--fg)}.mdn .l3{padding-left:20px}
.md{flex:1;min-width:0;overflow:auto;line-height:1.6;font-size:14px;padding-right:12px;outline:none}.md h1,.md h2,.md h3,.md h4,.md h5,.md h6{display:block;text-transform:none;letter-spacing:0;color:var(--fg);font-weight:600;line-height:1.3;margin:22px 0 10px}.md h1{font-size:24px;margin-top:0}.md h2{font-size:19px;border-bottom:1px solid var(--line);padding-bottom:6px}.md h3{font-size:16px}.md h4,.md h5,.md h6{font-size:14px}
.md p,.md ul,.md ol,.md blockquote{margin:0 0 12px}.md ul,.md ol{padding-left:24px}.md li{margin:3px 0}.md li>ul,.md li>ol{margin:3px 0}.md li.tk{list-style:none;margin-left:-18px}.md a{color:var(--run)}.md hr{border:0;border-top:1px solid var(--line);margin:20px 0}.md blockquote{border-left:3px solid var(--line);padding-left:12px;color:var(--mut)}
.md code{font-family:ui-monospace,Menlo,Consolas,monospace;font-size:.9em;background:var(--card2);border:1px solid var(--line);border-radius:4px;padding:1px 5px;overflow-wrap:anywhere}.mdc{position:relative;margin:0 0 14px}.mdc pre{margin:0;overflow:auto;background:var(--code);border:1px solid var(--line);border-radius:8px;padding:12px 14px}.mdc pre code{background:none;border:0;padding:0;font-size:12.5px;white-space:pre;overflow-wrap:normal}
.mdc [data-cp]{position:absolute;top:6px;right:6px;padding:2px 9px;font-size:11px;opacity:0}.mdc:hover [data-cp],.mdc [data-cp]:focus-visible{opacity:1}.mdt{overflow:auto;margin:0 0 14px}.mdt table{width:auto;font-size:13px}.mdt th,.mdt td{border:1px solid var(--line);padding:6px 10px;white-space:normal;vertical-align:top;text-align:left}
@media(max-width:900px){.mdn{display:none}}
'''

APP_JS = r'''
"use strict";
const $ = (s, r = document) => r.querySelector(s);
const esc = v => String(v ?? "").replace(/[&<>"']/g, c => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]));
const fmt = n => (n === null || n === undefined || n === "" ? "—" : Number(n).toLocaleString());
const big = n => { n = Number(n) || 0; return n >= 1e9 ? (n / 1e9).toFixed(2) + " B" : n >= 1e6 ? (n / 1e6).toFixed(1) + " M" : n >= 1e3 ? (n / 1e3).toFixed(1) + " k" : String(n); };
const bytes = n => { n = Number(n) || 0; return n >= 1e12 ? (n / 1e12).toFixed(1) + " TB" : n >= 1e9 ? (n / 1e9).toFixed(1) + " GB" : n >= 1e6 ? (n / 1e6).toFixed(0) + " MB" : n >= 1e3 ? (n / 1e3).toFixed(0) + " kB" : n + " B"; };
const LCOL = { bronze: "--b", silver: "--s", gold: "--g", diamond: "--a" };
let LAYERS = ["bronze", "silver", "gold", "diamond"];          // the main layers, then the extra ones (/api/me)
const extraL = () => LAYERS.slice(4);
/* a layer was added or removed: the lists that were read before are out of date */
function setLayers(l) {
  if (!l || l.join() === LAYERS.join()) return;
  LAYERS = l; extraL().forEach(n => { LCOL[n] = "--x"; });          // one colour for all extra layers
  DSM = null; OVD = null; [TB, LD, LM, OVS].forEach(s => { if (!l.includes(s.layer)) s.layer = "bronze"; });
  if (PL.spec) api("/api/spec").then(s => { PL.spec = s; }).catch(() => { PL.spec = null; });
}
let ME = { role: "viewer" }, timer = null;

let NAV = [["overview", "◈", "Dashboard"], ["pipeline", "▶", "Pipelines"], ["promote", "⇶", "Promote & Purge"], ["fe", "✎", "FE Files"], ["models", "⬡", "Data Models"], ["monitor", "≋", "Loads & Monitor"], ["loads", "Δ", "Deltas & Rejects"],
  ["tables", "▤", "Table Explorer"], ["objects", "◫", "Objects Explorer"], ["data", "▦", "Data Overview"], ["validate", "✔", "Validate & Reconcile"], ["files", "❐", "File Explorer"], ["settings", "⚙", "Settings"]];
/* Viewers: read-only pages. The server decides what they may read (VIEWER_GET); this list only builds their menu. */
const VIEWER_NAV = [["overview", "◈", "Dashboard"], ["models", "⬡", "Data Models"], ["monitor", "≋", "Loads & Monitor"], ["objects", "◫", "Objects Explorer"], ["data", "▦", "Data Overview"], ["reports", "❐", "Reports"]];
const isAdmin = () => ME.role === "admin";
/* idle logout: requests carry X-Sweep-Active only when the person really did something (a page that refreshes itself does not count) */
let acted = Date.now(), told = 0;
["mousedown", "keydown", "wheel", "touchstart"].forEach(e => window.addEventListener(e, () => { acted = Date.now(); }, { capture: true, passive: true }));

async function api(path, opts) {
  const o = Object.assign({ headers: { "X-Requested-With": "sweep-ui", "Content-Type": "application/json" } }, opts || {});
  if (acted > told) { o.headers["X-Sweep-Active"] = "1"; told = Date.now(); }
  const r = await fetch(path, o);
  let body = null; try { body = await r.json(); } catch (e) { /* not json */ }
  if (r.status === 401 && ME.user && ME.auth) { sessionStorage.setItem("sweep-msg", "You were logged out. Please log in again."); location.reload(); }
  if (!r.ok) { const e = new Error((body && body.detail) || r.statusText); e.status = r.status; throw e; }
  return body;
}
const post = (path, data) => ME.demo && !ME.auth && DLG[path] ? DLG[path](data || {}) : api(path, { method: "POST", body: JSON.stringify(data || {}) });
/* short messages: bottom right, above the Jobs & Logs button and the message of a new job, the newest one at the bottom */
function toast(msg, err) {
  let b = $("#toasts"); if (!b) { b = document.createElement("div"); b.id = "toasts"; b.setAttribute("role", "status"); document.body.appendChild(b); }
  const t = document.createElement("div"); t.className = "toast" + (err ? " err" : ""); t.textContent = msg; b.appendChild(t); setTimeout(() => t.remove(), err ? 6000 : 3000);
}
const pill = (t, c) => `<span class="pill ${c || ""}">${esc(t)}</span>`;
const sc = s => ({ SUCCESS: "ok", APPLIED: "ok", OK: "ok", FINISHED: "ok", RUNNING: "run", FAILED: "err", ERRORED: "err", ERROR: "err", PENDING: "", STOPPED: "warn" }[String(s).toUpperCase()] || "");
const bar = (p, c) => `<div class="bar ${c || ""}"><b style="width:${Math.max(0, Math.min(100, p || 0))}%"></b></div>`;
/* a database without the control tables is not an error: it only needs the first step (migrate) */
const noSetup = t => /not set up yet/.test(String(t || ""));
const setupBtn = () => isAdmin() ? '<button class="btn" data-setup>Create control tables…</button>' : "";
const setupCard = (where, cls) => { const ad = isAdmin();
  return `<div class="${cls === undefined ? "card" : cls} setup"><div><b class="t">${where ? "Welcome to SWEEP" : "Nothing to show yet"}</b><span class="mut">${!ad ? "The migration has not started yet. The numbers appear after the first load."
    : (where ? `The databases are connected, but the control tables that hold the logs and the history are not there yet (${esc(where)}).` : "The control tables that hold the logs and the history are not in this database yet.") + " Create them once, then load the first data."}</span></div>${setupBtn()}</div>`; };
const errLine = (t, pre) => noSetup(t) ? `<span class="mut">${pre ? esc(pre) + ": " : ""}not set up yet</span>` : `<span class="err">⚠ ${pre ? esc(pre) + ": " : ""}${esc(t)}</span>`;
document.addEventListener("click", e => { if (e.target.matches && e.target.matches("[data-setup]")) runAction("step", { track: "layers", step: "migrate", values: { "--all-layers": true } }, "Create the control tables in all layers", { cmd: "python3 sweep.py migrate --all-layers" }); });
document.addEventListener("jobstarted", () => { if (document.querySelector(".setup")) [4000, 10000, 25000].forEach(t => setTimeout(() => { if (document.querySelector("#view .setup")) render(true); }, t)); });
const err = e => e && e.error ? (noSetup(e.error) ? setupCard() : `<div class="card err">⚠ ${esc(e.error)}</div>`) : "";
const can = need => ({ viewer: 0, operator: 1, admin: 2 }[ME.role] >= { viewer: 0, operator: 1, admin: 2 }[need]);

/* ---- run an action, with a confirmation dialog (typed phrase for diamond) ---- */
function runAction(kind, params, label, opts = {}) {
  const pv = params.values || {}, txt = params.text || "";
  const dry = params.dry_run || pv["--dry-run"] || opts.readonly || /(^|\s)--dry-run(\s|$)/.test(txt);
  const into = opts.live || (kind === "promote" || kind === "copy" ? params.to : "diamond"), live = !!opts.live || (((kind === "promote" || kind === "copy") && LAYERS.indexOf(into) >= 3) || (kind === "chain" && params.until === "diamond")) && !dry;     // typed confirmation: promoting data into diamond only
  const rst = !dry && params.step === "reset-table" ? String(pv["--tables"] || (/--tables[=\s]+(\S+)/.exec(txt) || [])[1] || "").trim() : "";      // typed confirmation: the table that is emptied
  const phrase = live ? ME.confirm_phrase : rst;
  const m = document.createElement("div"); m.className = "modal";
  m.innerHTML = `<div class="card"${rst ? ' style="border:2px solid var(--err)"' : ""}><h3>${esc(label)}</h3>
    <p class="mut" style="margin-bottom:10px">${dry ? "Read-only / dry run: nothing is written." : "This starts a background job."}</p>
    <div class="log" id="cmd" style="white-space:pre-wrap;overflow-wrap:anywhere">${esc(opts.cmd || params.text || `${kind} ${JSON.stringify(params)}`)}</div>
    ${live ? `<p class="err" style="margin:12px 0 6px"><b>${kind === "fe" ? "These statements change rows in" : kind === "copy" ? "This copies the whole layer into" : "This promotes data into"} ${esc(into.toUpperCase())}, ${into === "diamond" ? "the live database" : "an extra layer"}.</b> Admin role required. Type <b>${esc(ME.confirm_phrase)}</b> to confirm:</p><input id="conf" style="width:100%" autocomplete="off">` : ""}
    ${rst ? `<p class="err" style="margin:12px 0 6px"><b>This deletes every row of the table</b> in ${esc(pv["--layers"] || (txt ? "the layers of the command" : "bronze"))} and its control entries. It cannot be undone. Type <b>${esc(rst)}</b> to confirm:</p><input id="conf" style="width:100%" autocomplete="off">` : ""}
    <div style="margin-top:14px;display:flex;gap:8px;justify-content:flex-end"><button class="btn g" id="cx">Cancel</button><button class="btn ${phrase ? "d" : ""}" id="go">Run</button></div></div>`;
  document.body.appendChild(m);
  const go = $("#go", m);
  if (phrase) { go.disabled = true; $("#conf", m).oninput = e => go.disabled = e.target.value.trim() !== phrase || !can("admin"); }
  else if (!dry && !can("operator")) go.disabled = true;
  $("#cx", m).onclick = () => m.remove();
  go.onclick = async () => {
    try {
      const r = await post("/api/action", { kind, params, confirm: phrase ? $("#conf", m).value : undefined });
      toast((r.demo ? "[demo] " : "") + "Started: " + r.command); m.remove(); document.dispatchEvent(new Event("jobstarted"));
    } catch (e) { toast(e.message, true); }
  };
}
const actBtn = (kind, params, label, cls, text, ro) => { const id = "b" + Math.random().toString(36).slice(2); setTimeout(() => { const el = document.getElementById(id); if (el) el.onclick = () => runAction(kind, params(), label, { readonly: ro }); }, 0); return `<button id="${id}" class="btn ${cls || ""}">${text}</button>`; };

/* ---- the Stop window: what stays, what is undone, and the switch --kill-db ---- */
async function stopDialog(name, then) {
  let x; try { x = await api("/api/stop_info?" + new URLSearchParams({ name })); if (x.error) throw new Error(x.error); } catch (e) { toast(e.message, true); return; }
  const n = x.files, f = `${fmt(n)} file${n === 1 ? "" : "s"}`;
  const say = { load: [["ok", "What is loaded stays", `Every finished file${x.batched ? `, and the finished batches of ${fmt(x.batched)} big file${x.batched === 1 ? "" : "s"}` : ""}.`], n ? ["warn", `${f} stop${n === 1 ? "s" : ""} in the middle`, "What is open is undone. The next load takes these files again."] : ["warn", "The step that runs now stops in the middle", "What is open is undone. The next run takes it again."]],
    promote: [["ok", "Tables that are finished stay", "Their deltas are applied."], ["warn", "The tables that are applied now are undone", "The next run takes them again."]], copy: [["ok", "The source layer is not touched", ""], ["warn", "The copy is not finished", "The layer cannot be used until it is. Start the copy again: it goes on where it ended."]],
    read: [["ok", "Nothing is undone", "This job only reads the databases."]], other: [["ok", "What is finished stays", ""], ["warn", "The statement that runs now is undone", ""]] }[x.kind];
  const m = document.createElement("div"); m.className = "modal"; m.innerHTML = `<div class="card" role="dialog" aria-label="Stop job"><h3 style="text-transform:none;letter-spacing:0;font-size:17px;color:var(--fg);overflow-wrap:anywhere">Stop ${esc(name)}?</h3>${say.map(([c, a, b]) => `<div class="td"><i class="${c}">${c === "ok" ? "✓" : "!"}</i><div>${a}${b ? `<small>${b}</small>` : ""}</div></div>`).join("")}
    <div class="td"><input type="checkbox" id="sp-k" checked aria-label="Also end its work in the database"><div><b>Also end its work in the database</b> <span class="mono mut" style="font-size:11px">(--kill-db)</span><small>Without it, a long statement can keep running there. Only the sessions of this job are ended.</small></div></div>
    <div class="log" id="sp-c" style="white-space:pre-wrap;overflow-wrap:anywhere"></div><div style="margin-top:14px;display:flex;gap:8px;justify-content:flex-end"><button class="btn g" data-x>Cancel</button><button class="btn d" data-go>■ Stop the job</button></div></div>`;
  document.body.appendChild(m); const k = $("#sp-k", m), go = m.querySelector("[data-go]"), show = () => { $("#sp-c", m).textContent = `python3 sweep.py stop --name ${name}${k.checked ? " --kill-db" : ""}`; }; show(); k.onchange = show;
  const esc_ = e => { if (!m.isConnected) document.removeEventListener("keydown", esc_, true); else if (e.key === "Escape") { e.stopPropagation(); m.remove(); } }; document.addEventListener("keydown", esc_, true);
  m.querySelector("[data-x]").onclick = () => m.remove(); m.querySelector("[data-x]").focus();
  go.onclick = async () => { go.disabled = true; go.textContent = "Stopping…"; try { await post("/api/stop", { name, kill_db: k.checked }); toast("Stop requested"); m.remove(); if (then) then(); } catch (e) { toast(e.message, true); go.disabled = false; go.textContent = "■ Stop the job"; } };
}

/* ---- a small dialog with Cancel / Dry run / <write> buttons; run(dry) starts it ---- */
function askDialog(title, body, word, run) {
  const m = document.createElement("div"); m.className = "modal";
  m.innerHTML = `<div class="card"><h3>${esc(title)}</h3>${body}<div style="margin-top:14px;display:flex;gap:8px;justify-content:flex-end"><button class="btn g" data-x>Cancel</button><button class="btn g" data-dry>Dry run</button><button class="btn" data-go>${esc(word)}</button></div></div>`;
  document.body.appendChild(m);
  m.querySelector("[data-x]").onclick = () => m.remove();
  m.querySelector("[data-dry]").onclick = () => run(true, m); m.querySelector("[data-go]").onclick = () => run(false, m);
  return m;
}
async function resetDialog(table) {
  const at = table.indexOf("."), m = boxDialog("Reset table", '<div class="ck-run"><span class="spin"></span> Looking what would be deleted …</div>', '<button class="btn g" data-x>Cancel</button><button class="btn g" data-dry disabled>Dry run</button><button class="btn d" data-go disabled>Reset table</button>');
  m.firstElementChild.style.width = "min(820px,95vw)"; const box = m.querySelector("[data-body]"), go = m.querySelector("[data-go]"), dryB = m.querySelector("[data-dry]"), head = `<h2 class="mono rsn"><span>${esc(table.slice(0, at))}.</span>${esc(table.slice(at + 1))}</h2>`;
  let d; try { d = await api("/api/reset_check?" + new URLSearchParams({ table })); if (d.error) throw new Error(d.error); } catch (e) { box.innerHTML = head + `<div>${errLine(e.message)}</div>`; return m; }
  const bad = d.layers.filter(l => l.error), usable = d.layers.filter(l => l.there && !l.lock && !l.error);
  if (d.problem || !usable.length) { box.innerHTML = head + `<p class="warn"><b>This table cannot be reset here.</b></p><p style="margin-top:6px;overflow-wrap:anywhere">${esc(d.problem || (bad.length ? bad.map(l => l.name + ": " + (noSetup(l.error) ? "not set up yet" : l.error)).join("; ") : "It is not in bronze, silver or gold."))}</p>`; go.hidden = dryB.hidden = true; return m; }
  const on = new Set(usable.some(l => l.name === "bronze") ? ["bronze"] : []); let kids = false, again = false;
  const N = { load_history: ["load entry", "load entries"], oracle_load_log: ["loaded file", "loaded files"], vsam_load_log: ["loaded file", "loaded files"], load_rejects: ["rejected row", "rejected rows"], delta_registry: ["delta", "deltas"], promote_log: ["promote entry", "promote entries"] };
  const size = l => l.rows ? big(l.rows) : l.filled ? "not counted" : "0";
  box.innerHTML = head + `<div class="rs" style="border:0;padding-top:0"><span class="no">1</span><div><b>Empty the table in these layers</b><div class="rl">${d.layers.map(l => `<div class="rt" data-l="${esc(l.name)}" style="--lc:var(${LCOL[l.name]})" role="checkbox" tabindex="0"><span class="ck"></span><div class="nm">${esc(l.name)}</div><div class="rw">${l.there ? size(l) : "—"}</div><small>${l.error ? "not readable" : !l.there ? "not in this layer" : l.filled && !l.rows ? "&nbsp;" : "rows"}</small><small style="margin-top:6px">${l.lock ? "live database: only from the command line" : Object.entries(l.removed || {}).map(([k, v]) => `${fmt(v)} ${(N[k] || [k, k])[v === 1 ? 0 : 1]}`).join("<br>")}</small></div>`).join("")}</div></div></div>
    ${d.linked.length ? `<div class="rs"><span class="no" style="background:var(--warnbg);color:var(--warn)">!</span><div style="overflow-wrap:anywhere"><b class="warn">${esc(pgAnd(d.linked))}</b> point${d.linked.length > 1 ? "" : "s"} to this table with a foreign key. PostgreSQL only empties them together.<label style="margin-top:8px"><input type="checkbox" data-kids> Reset ${d.linked.length > 1 ? "these tables" : "this table"} too</label></div></div>` : ""}
    <div class="rs"><span class="no">2</span><div><label><input type="checkbox" data-again> <b>Load the files again right after</b></label><div class="mut" style="font-size:12px;margin-top:4px">${d.files ? `${fmt(d.files)} file${d.files === 1 ? "" : "s"}${d.bytes ? ", " + bytes(d.bytes) : ""}, from the last inventory. Run the inventory first if there is a new snapshot.` : "No file of this table is in the last inventory. Run the inventory first."}</div></div></div>
    <div class="rs"><span class="no">3</span><div><b>What happens</b><div data-what style="margin-top:6px;line-height:1.7"></div></div></div>
    <div class="rs"><span class="no">4</span><div>Type <b class="mono">${esc(d.table)}</b> to confirm. This cannot be undone.<input data-conf style="width:100%;margin-top:8px" autocomplete="off" spellcheck="false" aria-label="Table name"></div></div>`;
  const conf = box.querySelector("[data-conf]"), ag = box.querySelector("[data-again]"), kd = box.querySelector("[data-kids]");
  const paint = () => {
    const c = d.layers.filter(l => on.has(l.name)), keep = d.layers.filter(l => l.there && !on.has(l.name)).map(l => l.name), rows = c.reduce((a, l) => a + l.rows, 0), block = d.linked.length && !kids;
    ag.disabled = !on.has("bronze") || !d.files; if (ag.disabled) again = ag.checked = false;
    box.querySelectorAll("[data-l]").forEach(e => { const l = d.layers.find(x => x.name === e.dataset.l), y = on.has(l.name), no = !usable.includes(l); e.classList.toggle("on", y); e.classList.toggle("lock", no); e.setAttribute("aria-checked", y); e.setAttribute("aria-disabled", no); e.querySelector(".ck").textContent = l.lock ? "🔒" : y ? "✓" : ""; });
    box.querySelector("[data-what]").innerHTML = (c.length ? `<span class="err">✕</span> <b>${rows ? "About " + big(rows) + " rows" : "All rows"}</b> are deleted in ${esc(pgAnd(c.map(l => l.name)))}, with the log entries above.${kids ? ` All rows of <b>${esc(pgAnd(d.linked))}</b> are deleted too.` : ""}` : '<span class="mut">Choose at least one layer.</span>')
      + (c.length && again ? `<br><span class="ok">↻</span> The ${d.files === 1 ? "file is" : fmt(d.files) + " files are"} loaded into bronze again${kids ? ", and the files of the linked tables" : ""}.` : "") + (c.length && !on.has("bronze") ? `<br><span class="ok">↻</span> The next promote fills ${esc(pgAnd(c.map(l => l.name)))} again.` : "")
      + (c.length && keep.length ? `<br><span class="mut">○ ${esc(pgAnd(keep))} keep${keep.length === 1 ? "s" : ""} the rows.${on.has("bronze") ? " Rows that are missing in the new files stay there, and promote reports them as a gap." : ""}</span>` : "") + (d.insert_only && on.has("bronze") && keep.length ? `<br><span class="warn">⚠ This table only receives inserts: reset the other layers too, or their rows are rejected as duplicates.</span>` : "")
      + (block ? '<br><span class="warn">⚠ Switch on the linked tables above first.</span>' : "") + (d.busy.length ? `<br><span class="warn">⚠ A job that writes data is running (${esc(d.busy.slice(0, 2).join(", "))}). Wait until it has finished.</span>` : "");
    dryB.disabled = block || !c.length; conf.disabled = dryB.disabled || !!d.busy.length; go.disabled = conf.disabled || conf.value.trim().toLowerCase() !== d.table; go.textContent = again ? "Reset and load again" : "Reset table";
  };
  box.querySelectorAll("[data-l]").forEach(e => { e.onclick = () => { const l = d.layers.find(x => x.name === e.dataset.l); if (!usable.includes(l)) return; if (!on.delete(l.name)) on.add(l.name); paint(); }; e.onkeydown = k => { if (k.key === "Enter" || k.key === " ") { k.preventDefault(); e.onclick(); } }; });
  ag.onchange = () => { again = ag.checked; paint(); }; if (kd) kd.onchange = () => { kids = kd.checked; paint(); }; conf.oninput = paint; paint();
  const note = document.createElement("span"); note.style.cssText = "margin-right:auto;align-self:center;font-size:13px"; go.parentElement.prepend(note);
  const run = async dry => { go.disabled = dryB.disabled = true; note.textContent = "";
    try { const r = await post("/api/action", { kind: "reset", params: { table: d.table, linked: kids ? d.linked : [], layers: [...on], reload: again, dry_run: dry }, confirm: dry ? undefined : conf.value.trim() }); if (!dry) { toast((r.demo ? "[demo] " : "") + "Started: " + r.command + " (see Jobs & Logs)"); m.remove(); document.dispatchEvent(new Event("jobstarted")); return; }
      note.innerHTML = '<span class="ok">✔</span> Dry run started, see Pipelines &gt; Jobs &amp; logs'; }
    catch (e) { toast(e.message, true); } paint(); };
  dryB.onclick = () => run(true); go.onclick = () => run(false);
  return m;
}
async function rejectsDialog(f) {          // one table; f.reason = only this reason
  const names = [f.schema + "." + f.table], only = f.reason ? new Set([f.reason]) : null;
  const at = names[0].indexOf("."); let x; try { x = await api("/api/rejects?" + new URLSearchParams({ schema: names[0].slice(0, at), table: names[0].slice(at + 1) })); if (x.error) throw new Error(x.error); } catch (e) { return toast(e.message, true); }
  const by = {}, never = new Set(); x.reasons.filter(r => !only || only.has(r.reason)).forEach(r => { by[r.reason] = r.rows; if (!r.again) never.add(r.reason); });
  const flat = x.reasons.reduce((s, r) => s + r.rows, 0) === x.total;          // no row has two reasons: the numbers can be added up
  const no = r => never.has(r) ? { DUP_IN_FILE: "duplicate in the file", PK_BLANK: "no key value", PK_SENTINEL: "no key value", ALL_NULL: "empty row" }[r] || "not possible" : "";
  const R = Object.entries(by).sort((a, b) => !!no(a[0]) - !!no(b[0]) || b[1] - a[1]), can = R.filter(r => !no(r[0])).map(r => r[0]), every = p => !only && p.length === can.length;      // every reason of the table: no --reason needed
  if (!R.length) return toast("There are no rows to load again. Rows of a file that failed completely come back when the file is loaded again.", true);
  if (!can.length) return toast("None of these rows can be loaded again: " + R.map(r => r[0]).join(", "), true);
  const m = askDialog("Reload rejected rows of " + names[0], `<p class="mut" style="margin-bottom:10px">Choose the reasons whose cause you have fixed. Their rows are loaded again with the same checks as a normal load; rows that load leave the list, the others stay.</p>
    <table class="rrt"><tr><th style="width:34px"><input type="checkbox" data-all aria-label="All reasons"></th><th>All reasons</th><th class="n">Rows</th></tr>${R.map(([r, n]) => `<tr class="${no(r) ? "mut" : "click"}"><td>${no(r) ? "" : `<input type="checkbox" data-r="${esc(r)}" aria-label="${esc(r)}" ${f.reason ? "checked" : ""}>`}</td><td>${esc(r)}${no(r) ? ` <span style="font-size:12px">· ${no(r)}, cannot be loaded again</span>` : ""}</td><td class="n">${fmt(n)}</td></tr>`).join("")}</table>
    <div class="log" style="margin-top:10px" data-cmd></div>`, "Reload", async (dry, box) => {
    const why = every(picked()) ? "" : picked().join(",");
    try { const r = await post("/api/action", { kind: "load_rejects", params: { track: f.track, table: names[0], reason: why, dry_run: dry } }); toast((r.demo ? "[demo] " : "") + "Started: " + r.command + " (see Jobs & Logs)"); box.remove(); document.dispatchEvent(new Event("jobstarted")); }
    catch (e) { toast(e.message, true); }
  });
  const boxes = [...m.querySelectorAll("[data-r]")], all = m.querySelector("[data-all]"), picked = () => boxes.filter(b => b.checked).map(b => b.dataset.r);
  const paint = () => { const p = picked(), n = p.reduce((a, r) => a + by[r], 0); all.checked = p.length === boxes.length; all.indeterminate = p.length > 0 && p.length < boxes.length;
    m.querySelector("[data-go]").disabled = m.querySelector("[data-dry]").disabled = !p.length; m.querySelector("[data-go]").textContent = p.length === 1 || (p.length && flat) ? `Reload ${fmt(n)}` : "Reload";
    m.querySelector("[data-cmd]").textContent = p.length ? `python3 sweep.py ${f.track} load-rejects --layer bronze --tables ${names[0]}${every(p) ? "" : " --reason " + p.join(",")}` : "Choose at least one reason."; };
  all.onchange = () => { boxes.forEach(b => { b.checked = all.checked; }); paint(); }; boxes.forEach(b => { b.onchange = paint; });
  m.querySelectorAll("tr.click").forEach(tr => tr.onclick = e => { if (e.target.tagName === "INPUT") return; const b = tr.querySelector("input"); b.checked = !b.checked; paint(); }); paint();
}

/* ---- refresh icons: one in the top bar (whole page) and one on every card that shows server data (<div class="card" data-rc="key">) ----
   A card is refreshed by its own function in RFN, or else by building the page again off screen and swapping in only that card, so
   forms, open details and typed text elsewhere stay. Pages in RF_FULL have nothing to lose and are simply drawn again. */
const RFN = {}, RF_FULL = ["overview", "files", "reports", "tables"]; let RF = null, RSEQ = 0;
const pageKey = () => (location.hash || "#overview").slice(1).split("?")[0];
const rfTitle = (b, what) => { b.title = `Refresh this ${what} · last updated ${new Date().toLocaleTimeString("en-GB", { timeZone: "Asia/Kolkata" })} IST`; b.setAttribute("aria-label", "Refresh this " + what); };
const rfStamp = k => { document.querySelectorAll("#view [data-rc]>.rb").forEach(b => { if (!k || b.parentElement.dataset.rc === k) rfTitle(b, "card"); }); const p = $("#rb-page"); if (p && !k) rfTitle(p, "page"); };
const rfBusy = () => document.querySelectorAll(".rb").forEach(b => b.classList.toggle("busy", !!RF && (RF === "*" || b.parentElement.dataset.rc === RF)));
function rfAdd() {
  document.querySelectorAll("#view [data-rc]").forEach(c => { if (c.querySelector(":scope>.rb")) return;
    const b = document.createElement("button"); b.type = "button"; b.className = "rb"; b.innerHTML = "<span>↻</span>"; rfTitle(b, "card");
    b.onclick = e => { e.stopPropagation(); refresh(c.dataset.rc); }; c.appendChild(b); });
  rfBusy();
}
function rfSwap(html, keys) {
  const t = document.createElement("template"); t.innerHTML = html;
  const all = [...t.content.querySelectorAll("[data-rc]")], find = (l, k) => l.find(x => x.dataset.rc === k), live = [...document.querySelectorAll("#view [data-rc]")];
  if (keys.some(k => !find(all, k) || !find(live, k))) { $("#view").innerHTML = html; return; }        // the page looks different now (for example an error)
  keys.forEach(k => {
    const old = find(live, k), now = find(all, k), focus = old.contains(document.activeElement) && document.activeElement.classList.contains("rb");
    old.querySelectorAll("input[id],select[id]").forEach(i => { const n = now.querySelector("#" + CSS.escape(i.id)); if (!n) return; if (i.type === "checkbox") n.checked = i.checked; else if (n.tagName !== "SELECT" || [...n.options].some(o => o.value === i.value)) n.value = i.value; });
    old.replaceWith(now); if (focus) setTimeout(() => { const b = now.querySelector(":scope>.rb"); if (b) b.focus(); }, 0);
  });
}
const applyFilters = () => document.querySelectorAll("[data-filter]").forEach(i => { if (FILT[i.dataset.filter]) { i.value = FILT[i.dataset.filter]; applyFilter(i); } });
async function refresh(key) {                                 // key = one card; without it the whole page
  if (RF) return;
  const page = pageKey(), t0 = Date.now(), seq = RSEQ; RF = key || "*"; rfBusy();
  try {
    const cards = [...document.querySelectorAll("#view [data-rc]")].map(c => c.dataset.rc), want = key ? [key] : cards;
    if ((!key && (RF_FULL.includes(page) || (page === "monitor" && LM.tab === "live"))) || !cards.length || (page === "settings" && (ST.tab === "users" || ST.tab === "https"))) await render();
    else {
      const own = want.filter(k => RFN[k]), rest = want.filter(k => !RFN[k]);
      const res = await Promise.allSettled([...new Set(own.map(k => RFN[k]))].map(f => f()));
      if (rest.length) {
        const latest = async u => { const d = await api(u); if (d.error) throw new Error(d.error); return d; };
        if (page === "data" || (page === "models" && DMS.tab === "lineage")) OVD = await latest("/api/overview_tables");
        if (page === "models" && DMS.tab === "columns") { CLS.data = await latest("/api/lineage"); CLS.stale = null; }
        if (timer) { clearInterval(timer); timer = null; }
        const html = await V[page]();
        if (seq !== RSEQ) { AFT = []; return; }               // another page or tab was opened meanwhile
        rfSwap(html, rest); wire(); applyFilters(); rest.forEach(k => rfStamp(k)); rfAdd();
      }
      const bad = res.find(r => r.status === "rejected"); if (bad) throw bad.reason;
      own.forEach(k => rfStamp(k)); if (!key) rfStamp();
    }
  } catch (e) { toast("Not refreshed: " + e.message, true); }
  finally { setTimeout(() => { RF = null; rfBusy(); }, Math.max(0, 500 - (Date.now() - t0))); }
}

/* ---- views ---- */
const V = {};
/* after(f): a page gives the code that wires up its buttons; it runs once the page is drawn, and never when another page was opened meanwhile.
   Call it last, with no await between it and the return: what is queued belongs to the page that finishes next. */
let AFT = [], SHOWN = null;
const after = f => { AFT.push(f); }, wire = () => AFT.splice(0).forEach(f => { try { f(); } catch (e) { console.error(e); } });
/* Dashboard: clicking a card opens its page (data-go). Counts that need the catalogs of all layers are filled in after the page is drawn. */
const DASH = { obj: null, scr: null };
const fresh = f => ({ q: "", f: f || {}, from: "", to: "", sort: "", dir: "desc", page: 0, size: 50 });
const GO = {
  data: () => { Object.assign(OVS, { tab: "tables", q: "", presence: "", page: 0 }); return "data"; },
  log: () => { Object.assign(LM, { tab: "log", src: "load_log", layer: "bronze" }); TS["ld-load_log"] = fresh(); return "monitor"; },
  time: () => { Object.assign(LM, { tab: "time", by: "table", layer: "bronze" }); TS["ld-time-table"] = fresh(); return "monitor"; },
  rejects: t => { Object.assign(LD, { tab: "rejects", layer: "bronze", sel: null }); Object.assign(RJB, { v: "over", q: t || "", track: "", from: "", to: "", open: "", more: 0 }); return "loads"; },
  failed: t => { if (!isAdmin()) return GO.time(); Object.assign(LM, { tab: "log", src: "attempts", layer: "bronze" }); TS["ld-attempts"] = { ...fresh({ status: "FAILED" }), q: t || "" }; return "monitor"; },
  jobs: () => { if (!isAdmin()) { LM.tab = "live"; return "monitor"; } jobsOpen(); return ""; },
  purge: () => { PT.tab = "purge"; return "promote"; },
  delta: v => { const [k, x] = (v || "").split(":"); Object.assign(LD, { tab: "deltas", layer: LAYERS[0], sel: null }); Object.assign(DLB, { v: k === "day" ? "all" : "table", q: "", f: k === "day" ? "" : v, page: 1, day: 1 }); if (k === "day") TS["ld-deltas"] = { ...fresh({ status: "SUCCESS" }), from: x, to: x }; return "loads"; },
  layer: l => { if (!isAdmin() || l === "bronze") return GO.data(); PT.tab = "promote"; return "promote"; }, fe: () => "fe", models: () => "models",
  objects: k => { Object.assign(OB, OB0, { trail: [] }, k ? { type: k, view: "type" } : { view: "table" }); return "objects"; } };
const goA = (k, v, what) => `data-go="${k}" data-v="${esc(v || "")}" role="link" tabindex="0" title="Open ${esc(what)}"`;
const goRun = e => { const n = e.target.closest ? e.target.closest("[data-go]") : null; if (!n || e.target.closest("button,a,input,select")) return; e.preventDefault(); const to = GO[n.dataset.go](n.dataset.v); if (to) location.hash = to; };
document.addEventListener("click", e => { if (String(getSelection())) return; goRun(e); });
document.addEventListener("keydown", e => { if (e.key === "Enter" && e.target.matches && e.target.matches("[data-go]")) goRun(e); });
function dashObjects() {
  const d = DASH.obj; if (!d) return '<span class="mut">Counting…</span>'; if (d.error) return `<span class="err">⚠ ${esc(d.error)}</span>`;
  const nf = l => String((d.errors || {})[l] || "").startsWith("not filled yet"), L = d.layers.filter(l => !nf(l));
  return Object.entries(d.errors || {}).filter(([l]) => !nf(l)).map(([l, e]) => `<div class="err" style="margin-bottom:8px;font-size:12px">⚠ ${esc(l)}: ${esc(e)}</div>`).join("")
    + `<table><tr><th>Object</th>${L.map(l => `<th class="n" style="color:var(${LCOL[l] || "--fg"})">${esc(l)}</th>`).join("")}</tr>${d.rows.map(r => `<tr class="click" ${r.k ? goA("objects", r.k, "Objects Explorer") : goA("data", "", "Data Overview")}><td>${esc(r.label)}</td>${L.map(l => `<td class="n ${r.n[l] ? "" : "mut"}">${r.n[l] === null ? "—" : fmt(r.n[l])}</td>`).join("")}</tr>`).join("")}</table>`;
}
const dashFe = () => { const f = (DASH.scr || {}).fe; if (!f) return '<div class="v">…</div>'; if (f.error) return `<div class="err" style="font-size:12px">⚠ ${esc(f.error)}</div>`;
  const a = Object.entries(f.applied), l = a.find(x => x[0] === LAYERS[3]) || a[a.length - 1]; return `<div class="v">${fmt(f.total)}</div><div class="s" title="applied: ${esc(a.map(([k, n]) => k + " " + (n === null ? "?" : n)).join(" · "))}">${l ? `${l[1] === null ? "?" : fmt(l[1])} applied in ${esc(l[0])}` : ""}</div>`; };
const dashModels = () => { const m = (DASH.scr || {}).models; if (!m) return '<div class="v">…</div>'; if (m.error) return `<div class="err" style="font-size:12px">⚠ ${esc(m.error)}</div>`;
  return `<div class="v">${fmt(m.total)}</div><div class="s" title="last run: ${m.ok} success · ${m.failed} failed · ${m.never} never run">${m.unknown ? "last runs unknown" : (m.failed ? `<span class="err">${m.failed} failed</span> · ` : "") + `${m.ok} success`}</div>`; };
const dashPaint = () => [["obj", dashObjects], ["fe", dashFe], ["dm", dashModels], ["delta", dashDelta], ["purge", dashPurge]].forEach(([k, f]) => { const e = $("#dash-" + k); if (e) { e.innerHTML = f(); } });
/* the Delta overview card: a day opens its deltas, a layer that is behind its tables */
function dashDelta() {
  const d = DASH.delta; if (!d) return '<span class="mut">Counting…</span>'; if (d.error) return errLine(d.error); if (!d.deltas) return '<span class="mut">No deltas yet.</span>';
  const T = new Date(), day = x => { const y = new Date(x.slice(0, 10) + "T00:00:00"); return `${y.getDate()} ${y.toLocaleString("en", { month: "short" })}${y.getFullYear() === T.getFullYear() ? "" : " " + y.getFullYear()}`; }, max = Math.max(1, ...d.days.map(x => x.n)), top = d.days.findIndex(x => x.n === max), end = d.days.length - 1, go = (v, t) => `data-go="delta" data-v="${esc(v)}" role="link" tabindex="0" title="${esc(t)}"`;
  const L = d.layers.filter(l => !String(l.error || "").startsWith("not filled yet")), all = Math.max(1, ...L.map(l => l.ok + l.behind)), num = n => n / all > .04 + .035 * fmt(n).length ? fmt(n) : "";
  return `<div class="dvo"><div style="align-self:center"><b class="v">${fmt(d.deltas)}</b><div>delta${d.deltas === 1 ? "" : "s"} of ${some(d.tables, "table")}</div><div class="mut" style="font-size:12px;margin-top:4px">${d.applied_at ? `the last one ${day(d.applied_at)}, ${esc(d.applied_at.slice(11, 16))}` : ""}</div>
    ${d.missing ? `<div class="err dve" ${go("missing", "Show them")}>✕ ${some(d.missing, "table")} with a missing number</div>` : ""}${d.failed ? `<div class="err dve" ${go("failed", "Show them")}>✕ ${some(d.failed, "failed delta")}</div>` : ""}</div>
    <div><div class="dvt">Deltas per day, last ${d.days.length} days (${day(d.days[0].day)} to ${day(d.days[end].day)})</div><div class="dvd">${d.days.map((x, i) => `<div ${x.n ? go("day:" + x.day, `${day(x.day)}: ${some(x.n, "delta")}, ${some(x.rows, "row")}`) : `title="${esc(day(x.day))}: no deltas"`}>${x.n && (i === top || i === end) ? `<em>${fmt(x.n)}</em>` : ""}<i style="height:${x.n ? Math.max(3, Math.round(68 * x.n / max)) : 0}%"></i><small>${+x.day.slice(8)}</small></div>`).join("")}</div></div>
    <div style="--w:${Math.min(17, Math.max(...L.map(l => l.name.length)) + 1)}ch"><div class="dvt" style="display:flex;justify-content:space-between;gap:4px 12px;flex-wrap:wrap"><span>Tables per layer</span><span class="dvg"><span><i style="background:var(--p1)"></i>up to date</span><span><i style="background:var(--p3)"></i>behind</span></span></div>
    ${L.map(l => { const n = l.ok + l.behind; return `<div class="dvl" ${l.behind ? go("behind:" + l.name, `${l.name}: ${fmt(l.ok)} up to date, ${fmt(l.behind)} behind. Show the tables that are behind`) : `title="${esc(l.name)}: ${l.error ? "could not be read" : fmt(l.ok) + " up to date"}"`}><b style="color:var(${LCOL[l.name] || "--fg"});overflow:hidden;text-overflow:ellipsis;white-space:nowrap">${esc(l.name)}</b>${l.error ? `<span class="dvx">${errLine(l.error)}</span>` : `<div>${n ? `<span style="width:${100 * n / all}%">${l.ok ? `<i style="flex:${l.ok} 0 0;background:var(--p1)">${num(l.ok)}</i>` : ""}${l.behind ? `<i style="flex:${l.behind} 0 0;background:var(--p3)">${num(l.behind)}</i>` : ""}</span>` : ""}</div><span class="dvn">${l.behind ? `<b class="warn">${fmt(l.behind)} behind</b>` : n ? '<span class="ok">✓ all</span>' : '<span class="mut">no tables</span>'}</span>`}</div>`; }).join("")}</div></div>`;
}
async function dashLoad(what, url, strict) {
  let d; try { d = await api(url); } catch (e) { d = { error: e.message }; }
  if (d.error && strict) throw new Error(d.error);
  DASH[what] = what === "scr" && d.error ? { fe: d, models: d } : d; dashPaint();
}
V.overview = async () => {
  const d = await api("/api/overview"), k = d.kpi || {}, ad = isAdmin();
  const layerBox = (l, i) => `${i ? '<div class="arrow">➜</div>' : ""}<div class="layer go" ${goA("layer", l.name, ad && l.name !== "bronze" ? "Promote & Purge" : "Data Overview")} style="border-top-color:var(${LCOL[l.name]})"><div class="nm" style="color:var(${LCOL[l.name]})">${esc(l.name.toUpperCase())}</div>
    ${ad ? `<div class="mut db">${esc(l.database)}</div>` : ""}
    ${noSetup(l.error) ? '<div class="mut" style="margin-top:14px;font-size:13px"><span class="dot"></span>not set up yet</div>' : l.error ? `<div class="err" style="margin-top:10px;font-size:12px">${esc(l.error)}</div>` : l.empty || l.unfinished ? `<div style="font-size:24px;font-weight:700;margin:10px 0 2px" class="mut">${l.empty ? "empty" : "not finished"}</div>${(d.layers[0] || {}).tables ? `<div style="font-size:13px;color:var(--run)" data-willcopy>${l.empty ? "will be copied by the next chain" : "the next chain goes on with the copy"}</div>` : ""}` : `<div class="lr"><b>${big(l.rows)}</b> rows</div>
    <div class="lc"><div><b>${fmt(l.tables)}</b>tables</div><div><b>${fmt(l.schemas)}</b>schemas</div></div>
    <div class="lp"><span class="dot ${l.last_promote ? sc(l.last_promote.status) : ""}"></span>${l.last_promote ? "last promote " + esc(l.last_promote.at) : l.copied_at ? "copied " + esc(l.copied_at.slice(0, 16)) : "no promote yet"}</div>`}</div>`;
  const extraTable = L => `<table class="xlt"><tr><th>Layer</th>${ad ? "<th>Database</th>" : ""}<th>Status</th><th class="n">Rows</th><th class="n">Tables</th><th class="n">Schemas</th><th>Last promote</th></tr>${L.map(l => { const nf = l.error && l.error.startsWith("not filled yet"), v = x => l.error ? "—" : x;
    return `<tr class="go" ${goA("layer", l.name, ad ? "Promote & Purge" : "Data Overview")} style="--lc:var(${LCOL[l.name]})"><td><b style="color:var(--lc)">${esc(l.name)}</b></td>${ad ? `<td class="mono">${esc(l.database)}</td>` : ""}<td>${l.error ? nf ? pill("not filled yet", "") : `<span class="err" style="font-size:12px">${esc(l.error)}</span>` : pill("ready", "ok")}</td><td class="n"><b>${v(big(l.rows))}</b></td><td class="n">${v(fmt(l.tables))}</td><td class="n">${v(fmt(l.schemas))}</td><td>${l.last_promote ? `<span class="dot ${sc(l.last_promote.status)}"></span>${esc(l.last_promote.at)}` : "—"}</td></tr>`; }).join("")}</table>`;
  const obj = s => dashLoad("obj", "/api/objects/summary" + (s ? "?refresh=1" : ""), s), scr = s => dashLoad("scr", "/api/scripts", s), pur = s => dashLoad("purge", "/api/purge" + (s ? "?refresh=1" : ""), s), del = s => dashLoad("delta", "/api/deltas/overview", s);
  after(() => { if (!$("#dash-obj")) return; RFN.obj = () => obj(true); RFN.fe = RFN.dm = scrS; const s = RF === "*"; obj(s).catch(() => { /* shown in the card */ }); scr(false); if (ad) { RFN.delta = () => del(true); del(s).catch(() => { /* shown in the card */ }); RFN.purge = () => pur(true); pur(s).catch(() => { /* shown in the card */ }); } });
  const scrS = () => scr(true), fresh1 = d.layers.filter(l => noSetup(l.error)).map(l => l.name);
  return `${fresh1.length ? setupCard(pgAnd(fresh1)) : ""}<div class="row">
   <div class="card kpi go" data-rc="k1" ${goA("data", "", "Data Overview")}><h3>Tables migrated</h3><div class="v">${fmt(k.ok_tables || 0)} <span class="mut" style="font-size:14px">/ ${fmt(k.manifest_tables || 0)}</span></div>${bar(k.manifest_tables ? 100 * k.ok_tables / k.manifest_tables : 0, "ok")}<div class="s">${fmt(k.failed_tables || 0)} failed</div></div>
   <div class="card kpi go" data-rc="k2" ${goA(ad ? "log" : "time", "", ad ? "the load log" : "the load times")}><h3>Rows loaded</h3><div class="v">${big(k.rows)}</div><div class="s">bronze, from S3</div></div>
   <div class="card kpi ${ad ? "go" : ""}" data-rc="k3" ${ad ? goA("rejects", "", "the rejected rows") : ""}><h3>Rejected rows</h3><div class="v ${k.rejected ? "warn" : ""}">${fmt(k.rejected || 0)}</div><div class="s">${ad ? "see Rejects" : "rows that did not pass the checks"}</div></div>
   <div class="card kpi go" data-rc="k4" ${goA("time", "", "the load times")}><h3>Data volume</h3><div class="v">${bytes(k.bytes)}</div><div class="s">S3 → bronze, zero local disk</div></div></div>
   ${noSetup(k.error) ? "" : err(k)}<div class="card" data-rc="chain"><h3>Medallion chain <span class="mut" style="text-transform:none">S3 is read once, into bronze only</span></h3><div class="chain">${d.layers.filter(l => !l.extra).map(layerBox).join("")}</div>
    ${d.layers.some(l => l.extra) ? `<h3 style="margin:16px 0 8px">Extra layers <span class="mut" style="text-transform:none">copies of gold or diamond, updated from gold</span></h3>${extraTable(d.layers.filter(l => l.extra))}` : ""}</div>
   ${ad ? `<div class="card go" data-rc="delta" ${goA("delta", "", "the delta registry")}><h3>Delta overview <span class="mut" style="text-transform:none">daily loads and how far each layer is</span></h3><div id="dash-delta">${dashDelta()}</div></div>` : ""}
   <div class="dg"><div class="card go obc" data-rc="obj" ${goA("objects", "", "Objects Explorer")}><h3>Database objects</h3><div id="dash-obj">${dashObjects()}</div></div>
   <div class="dc"><div class="fm"><div class="card kpi ${ad ? "go" : ""}" data-rc="fe" ${ad ? goA("fe", "", "FE Files") : ""}><h3>FE scripts</h3><div id="dash-fe">${dashFe()}</div></div><div class="card kpi go" data-rc="dm" ${goA("models", "", "Data Models")}><h3>Data model scripts</h3><div id="dash-dm">${dashModels()}</div></div></div>
   <div class="card go" data-rc="jobs" ${goA("jobs", "", ad ? "the jobs" : "the live monitor")}><h3>Active jobs</h3>${jobsTable(d.jobs)}</div>
   <div class="card go" data-rc="att" style="flex:1" ${goA("failed", "", ad ? "the failed loads" : "the load times")}><h3>Needs attention</h3>${(d.failed || []).length ? d.failed.map(f => `<div style="margin-bottom:8px" ${ad ? goA("failed", f.t, "the failed loads of this table") : ""}><span class="dot err"></span><b>${esc(f.t)}</b> failed<div class="mut mono" style="overflow-wrap:anywhere">${esc(f.m)}</div></div>`).join("") : '<span class="dot ok"></span>No failed loads'}</div></div></div>
   ${ad ? `<div class="card go" data-rc="purge" ${goA("purge", "", "Purge deltas")}><h3>Purge overview <span class="mut" style="text-transform:none">deltas kept per layer</span></h3><div id="dash-purge">${dashPurge()}</div></div>` : ""}`;
};
function jobsTable(js, stop) {
  if (!js || !js.length) return '<span class="mut">No jobs.</span>';
  return `<table><tr><th>Job</th><th>Started</th><th>Runtime</th><th>Status</th>${stop ? "<th></th>" : ""}</tr>${js.map(j => `<tr><td>${esc(j.name)}</td><td class="mono">${esc((j.started_at || "").replace("T", " ").slice(5, 16))}</td><td class="mono">${esc(j.runtime)}</td><td>${pill(j.status, sc(j.status))}</td>${stop ? `<td>${j.alive && can("operator") ? `<button class="btn d" style="padding:2px 10px" data-stop="${esc(j.name)}">stop</button>` : ""}</td>` : ""}</tr>`).join("")}</table>`;
}

/* ---- the log of a job. It shows the latest 1,500 lines and adds only the new ones, or the full log. The lines are in blocks of 200; the browser only draws the visible blocks ---- */
let VT = [];
const vClear = () => { VT.forEach(clearInterval); VT = []; };
const FBIG = 20000000;                                         // larger files are not shown completely and not edited, only downloaded
function mountViewer(el, o) {
  const S = { start: 0, end: 0, size: 0, text: "", n: 0, follow: !!o.follow, full: false, busy: false }, CHUNK = 1000000, FIRST = 500000, LAST = 1500, BLOCK = 200;
  const qs = p => "?" + new URLSearchParams(Object.assign({}, o.q, p)).toString(), down = () => { location.href = o.dl + qs({}); };
  el.innerHTML = `<div class="vtb"><input class="vq" placeholder="🔍 show only lines containing…" aria-label="Search in the log"><span class="mut vs"></span>${o.follow ? '<label class="f"><input type="checkbox" class="vf" checked> Follow the end</label>' : ""}<button class="btn g vw">Show full log</button></div><pre class="log vpre" style="white-space:pre-wrap;word-break:break-all"></pre>`;
  if (o.down) { o.down.disabled = false; o.down.onclick = down; }
  const pre = $(".vpre", el), st = $(".vs", el), q = $(".vq", el), wb = $(".vw", el), fo = $(".vf", el);
  const lines = x => { const a = x.split("\n"); if (a[a.length - 1] === "") a.pop(); const f = q.value.toLowerCase(); return f ? a.filter(l => l.toLowerCase().includes(f)) : a; };
  const html = ls => ls.map(l => `<div class="vl${/ERROR|Traceback|FAILED/.test(l) ? " err" : /WARN/.test(l) ? " warn" : ""}">${esc(l) || "&nbsp;"}</div>`).join("");
  const blocks = ls => { const f = document.createDocumentFragment(); for (let k = 0; k < ls.length; k += BLOCK) { const p = ls.slice(k, k + BLOCK), b = document.createElement("div"); b.className = "vbl"; b.style.containIntrinsicSize = `auto ${Math.round(p.length * 17.4)}px`; b.innerHTML = html(p); f.append(b); } return f; };
  const all = () => { let n = 0; for (let k = -1; (k = S.text.indexOf("\n", k + 1)) >= 0;) n++; return n + (S.text && !S.text.endsWith("\n") ? 1 : 0); };
  const state = () => { const p = S.start > 0; st.innerHTML = q.value ? `<b>${fmt(S.n)}</b> of ${p ? "the latest" : "all"} ${fmt(all())} log lines match` : p ? `Showing the latest <b>${fmt(S.n)}</b> log lines` : `Showing the full log: <b>${fmt(S.n)}</b> lines`; wb.disabled = !p; };
  const toEnd = () => { if (S.follow) pre.scrollTop = pre.scrollHeight; };
  const cut = () => {                                          // keeps the latest lines only
    let k = S.text.length - (S.text.endsWith("\n") ? 1 : 0); for (let n = 0; n < LAST && k > 0; n++) k = S.text.lastIndexOf("\n", k - 1);
    if (k <= 0) return false; S.start += new TextEncoder().encode(S.text.slice(0, k + 1)).length; S.text = S.text.slice(k + 1); return true;
  };
  const draw = () => { const ls = lines(S.text); S.n = ls.length; pre.replaceChildren(blocks(ls)); state(); toEnd(); };
  const add = x => {                                          // new lines at the end; the last line can be half written
    if (!$(".vbl", pre)) pre.replaceChildren();
    const open = S.text.slice(S.text.lastIndexOf("\n") + 1), l = pre.lastElementChild; S.text += x;
    if (S.follow && all() > LAST + 200 && cut()) return draw();
    if (open && l && lines(open).length) { l.lastElementChild.remove(); S.n--; if (!l.childElementCount) l.remove(); }
    const ls = lines(open + x), b = pre.lastElementChild; S.n += ls.length;
    if (b && b.childElementCount + ls.length <= BLOCK) { b.insertAdjacentHTML("beforeend", html(ls)); b.style.containIntrinsicSize = `auto ${Math.round(b.childElementCount * 17.4)}px`; } else pre.append(blocks(ls));
    state(); toEnd();
  };
  const get = async p => { const r = await api(o.api + qs(p)); if (r.error && !r.text) { pre.innerHTML = `<div class="mut">${esc(r.error)}</div>`; st.textContent = ""; return null; } return r; };
  const set = r => { Object.assign(S, { start: r.start, end: r.end, size: r.size, text: r.text }); if (!S.full) cut(); draw(); };
  const whole = async () => {                                 // reads everything before; the lines on the page stay where they are
    if (S.busy) return; S.busy = S.full = true; S.follow = false; if (fo) fo.checked = false; wb.disabled = true;
    try { while (S.start > 0) { const r = await get({ start: Math.max(0, S.start - CHUNK), end: S.start }); if (!r || r.start >= S.start || !el.isConnected) break;
      const ls = lines(r.text), first = pre.firstElementChild, y = first ? first.getBoundingClientRect().top : 0; S.text = r.text + S.text; S.start = r.start; S.n += ls.length; pre.prepend(blocks(ls)); if (first) pre.scrollTop += first.getBoundingClientRect().top - y; state(); } } catch (e) { toast(e.message, true); } finally { S.busy = false; state(); }
  };
  wb.onclick = () => S.size > FBIG ? fvBig(S.size, "log", down) : whole();
  let tm; q.oninput = () => { clearTimeout(tm); tm = setTimeout(draw, 200); };
  if (fo) fo.onchange = () => { S.follow = fo.checked; if (S.follow) { S.full = false; cut(); draw(); } };
  (async () => { const r = await get({ tail: 1, n: FIRST }); if (!r) return; set(r); pre.scrollTop = pre.scrollHeight; })().catch(e => { pre.textContent = e.message; });
  if (o.follow) { const iv = setInterval(async () => {
    if (!document.body.contains(el)) { clearInterval(iv); return; } if (S.busy) return; S.busy = true;
    try { const r = await api(o.api + qs({ start: S.end, exact: 1 })); if (r.size < S.end) { const t = await get({ tail: 1, n: FIRST }); if (t) { S.full = false; set(t); } } else { const more = r.end > S.end; S.size = r.size; if (more) { S.end = r.end; add(r.text); } } } catch (e) { /* next poll */ }
    S.busy = false;
  }, 3000); (o.vt || VT).push(iv); }
}
const plTabs = () => `<div class="tabs">${["oracle", "vsam", "layers", "reports"].map(t => `<div class="${t === PL.track ? "on" : ""}" data-track="${t}">${t === "layers" || t === "reports" ? t.toUpperCase() : t.toUpperCase() + " track"}</div>`).join("")}${can("admin") ? '<button class="btn g" id="pl-reset-n" title="Start every ×N counter again, in all tabs and all layers">↺ Reset counters</button><button class="btn" id="pl-pf" title="Python modules, psql, the database connection, S3 access and the input files">▶ Pre-Flight Check</button><button class="btn" id="pl-lc" title="Every layer: connection, PostgreSQL version, privileges, sweep_ctl, manifests, drift, sequences">▶ Layers Check</button>' : ""}</div>`;
const plBindTabs = () => {
  document.querySelectorAll("[data-track]").forEach(e => e.onclick = () => { PL.track = e.dataset.track; render(); });
  if ($("#pl-pf")) $("#pl-pf").onclick = () => openCheck("Pre-Flight Check", "Checking the host, database and S3 …", "/api/preflight");
  if ($("#pl-lc")) $("#pl-lc").onclick = () => openCheck("Layers Check", "Checking the databases of all layers … this can take a few minutes", "/api/layers_check");
  const b = $("#pl-reset-n"); if (b) b.onclick = async () => {
    if (!confirm("Reset all run counters, in all tabs and layers?\n\nJobs, logs and step status are kept.")) return;
    b.disabled = true; try { await post("/api/counters/reset", {}); toast("All run counters were reset"); if (RFN.steps) await RFN.steps(); } catch (e) { toast(e.message, true); } b.disabled = false; };
};
/* ---- Jobs & Logs: a button on every page except the Dashboard, and one window with the jobs and the log of the chosen job. It never opens by itself: a new job is only announced ---- */
let JOBS = [];
const JB = { q: "", f: "", only: null, sel: "", known: null, neu: new Set(), more: 100, vt: [], n: 0 };      // only: {label, names} = the runs of one step (click on its counter); neu: the jobs of the message that is shown now
const jbKey = j => `${j.name}|${j.started_at || ""}`, jbBad = j => ["err"].includes(sc(j.status)), jbAt = j => esc((j.started_at || "").replace("T", " ").slice(0, 16));
const jbStop = () => { JB.vt.forEach(clearInterval); JB.vt = []; };
function jobsButton() {
  let b = $("#jfab"); if (!b) { b = document.createElement("button"); b.id = "jfab"; b.type = "button"; b.onclick = () => jobsOpen(); document.body.appendChild(b); }
  const n = JOBS.filter(j => j.alive).length, h = `${n ? '<span class="sp" aria-hidden="true"></span>' : '<span aria-hidden="true">☰</span>'} Jobs &amp; Logs${n ? ` <span class="run">${fmt(n)} running</span>` : ""}`;
  b.classList.toggle("on", n > 0); if (b.dataset.h !== h) { b.dataset.h = h; b.innerHTML = h; }
}
const jbEnd = j => jbBad(j) ? "failed" : j.status === "STOPPED" ? "stopped" : "finished";
function jobsFlag(j, done) {                                    // done: the jobs that ended since the last look
  let f = $("#jflag"); const isBad = done && jbEnd(j) === "failed";
  if (f && f.dataset.bad && !isBad) { toast(done ? `Job ${jbEnd(j)}: ${j.name}` : `New job: ${j.name}`); JB.neu.clear(); return; }      // a failed job stays on the page until it is clicked
  if (!f) { f = document.createElement("div"); f.id = "jflag"; f.setAttribute("role", "status"); document.body.appendChild(f); }
  const n = JB.neu.size; const k = done ? jbEnd(j) : ""; f.innerHTML = done ? `<span class="jk ${k}">${k === "finished" ? "✓" : k === "failed" ? "✕" : "■"}</span>${done.length > 1 ? `${fmt(done.length)} jobs ended${isBad ? `, ${fmt(done.filter(jbBad).length)} failed` : ""}` : `Job ${k}`}<small>${esc(j.name)}${j.runtime ? " · " + esc(j.runtime) : ""}</small>` : `${fmt(n)} new job${n > 1 ? "s were" : " was"} added<small>${esc(j.name)}</small>`; f.classList.toggle("end", !!done); f.onclick = () => { if (done) JB.neu = new Set([jbKey(j)]); jobsOpen(); }; document.body.style.setProperty("--jfh", f.offsetHeight + "px"); clearTimeout(JB.ft); if (isBad) f.dataset.bad = "1"; else JB.ft = setTimeout(() => { f.remove(); JB.neu.clear(); }, 3000);
}
function jobsSet(js) {                                        // a new answer of /api/jobs
  if (!Array.isArray(js)) return; const was = new Set(JOBS.filter(j => j.alive).map(jbKey)); JOBS = js;
  const keys = js.map(jbKey), fresh = JB.known ? js.filter(j => !JB.known.has(jbKey(j))) : []; JB.known = new Set([...(JB.known || []), ...keys]);
  const add = fresh.filter(j => j.alive), done = js.filter(j => !j.alive && (was.has(jbKey(j)) || fresh.includes(j)));      // a short job can be over before it was ever seen running
  if (add.length && !$("#jp")) { add.forEach(j => JB.neu.add(jbKey(j))); jobsFlag(add[0]); }
  if (done.length && !$("#jp")) jobsFlag(done.find(jbBad) || done[0], done);
  jobsButton(); if ($("#jp")) jobsList(); if (done.length) document.dispatchEvent(new Event("jobended"));
}
async function jobsTick() { if (!isAdmin()) return; try { jobsSet(await api("/api/jobs")); } catch (e) { /* the next one */ } }
function jobsStart() {                                         // once, after the login
  if (JB.iv || !isAdmin()) return; jobsButton(); jobsTick();
  JB.iv = setInterval(() => { JB.n++; if (!document.hidden && ($("#jp") || JOBS.some(j => j.alive) || JB.n % 3 === 0)) jobsTick(); }, 5000);
}
const JBF = [["", "All", () => true], ["run", "Running", j => j.alive], ["bad", "Failed", jbBad], ["fin", "Finished", j => !j.alive && !jbBad(j)]];
function jobsList() {
  const q = JB.q.trim().toLowerCase(), base = JOBS.filter(j => !JB.only || JB.only.names.includes(j.name)), all = base.filter(JBF.find(x => x[0] === JB.f)[2]).filter(j => !q || `${j.name} ${j.status} ${j.command || ""}`.toLowerCase().includes(q)), run = JOBS.filter(j => j.alive).length;
  $("#jp-n").innerHTML = run ? pill(`${fmt(run)} running`, "run") : pill("nothing is running", "");
  $("#jp-c").innerHTML = JBF.map(([k, t, f]) => `<button type="button" class="chip ${JB.f === k ? "on" : ""}" data-jf="${k}">${t}<b>${fmt(base.filter(f).length)}</b></button>`).join("");
  const h = all.slice(0, JB.more).map(j => { const k = jbKey(j); return `<div class="jr ${k === JB.sel ? "on" : ""}" role="button" tabindex="0" data-jk="${esc(k)}" title="${esc(`${j.name}\nstarted ${(j.started_at || "").replace("T", " ").slice(0, 16)}${j.command ? "\n" + j.command : ""}`)}"><span class="dot ${sc(j.status)}"></span><b>${esc(j.name)}</b><small>${jbAt(j).slice(5)} · ${esc(j.runtime)}</small><span class="jrt">${pill(j.status, sc(j.status))}${j.alive && can("operator") ? `<button type="button" class="btn d" data-jstop="${esc(j.name)}">stop</button>` : ""}</span></div>`; }).join("")
    + (all.length > JB.more ? `<div style="padding:12px 16px"><button type="button" class="btn g" id="jp-more" style="width:100%">Show ${fmt(Math.min(100, all.length - JB.more))} more of ${fmt(all.length)}</button></div>` : "") || `<div class="mut" style="padding:16px">${JOBS.length ? "No job matches." : "No jobs yet. Start a step; it appears here."}</div>`;
  const l = $("#jp-l"); if (JB.h !== h) { JB.h = h; l.innerHTML = h; }
}
function jobsLog(j) {                                          // the log of the chosen job
  jbStop(); const v = $("#jp-v"); if (!j) { v.innerHTML = '<div class="mut">Choose a job on the left.</div>'; $("#jp-dl").disabled = true; return; }
  JB.sel = jbKey(j); v.innerHTML = '<div id="jp-w"></div>'; $("#jp-dl").disabled = true;
  if (!j.log_file && !ME.demo) { $("#jp-w").innerHTML = '<div class="mut">This job has no log file.</div>'; return; }
  mountViewer($("#jp-w"), { api: "/api/logs", dl: "/api/logs/download", q: j.log_file ? { file: j.log_file } : {}, follow: j.alive !== false, down: $("#jp-dl"), vt: JB.vt });
}
function jobsClose() { const m = $("#jp"); if (!m) return; jbStop(); m.remove(); document.removeEventListener("keydown", jobsKey); const b = $("#jfab"); if (b) b.focus({ preventScroll: true }); }
const jobsKey = e => { if (e.key === "Escape" && !CP) jobsClose(); };
function jobsOpen(only) {
  jobsClose(); if ($("#jflag")) $("#jflag").remove(); const neu = JB.neu; JB.neu = new Set(); Object.assign(JB, { q: "", f: "", only: only || null, more: 100, h: null });
  const m = document.createElement("div"); m.className = "modal"; m.id = "jp";
  m.innerHTML = `<div class="card jp" role="dialog" aria-label="Jobs and logs"><div class="jph"><h2>Jobs &amp; Logs</h2><span id="jp-n"></span>${JB.only ? `<span class="pill run">Runs of ${esc(JB.only.label)}</span><button type="button" class="btn g" id="jp-all" style="padding:3px 12px">Show all jobs</button>` : ""}<span class="sp"></span><button type="button" class="btn" id="jp-dl" title="Download the log of the chosen job" disabled>⬇ Download</button><button type="button" class="btn g" data-x>✕ Close</button></div>
    <div class="jpb"><div class="jpl"><div class="jtb"><input id="jp-q" placeholder="🔍 search jobs by name, status or command…" spellcheck="false"><span class="chips" id="jp-c"></span></div><div class="li" id="jp-l"></div></div><div class="jpr" id="jp-v"></div></div></div>`;
  document.body.appendChild(m); document.addEventListener("keydown", jobsKey); m.querySelector("[data-x]").onclick = jobsClose; m.addEventListener("mousedown", e => { if (e.target === m) jobsClose(); });
  if ($("#jp-all")) $("#jp-all").onclick = () => jobsOpen(); $("#jp-q").oninput = e => { JB.q = e.target.value; JB.more = 100; jobsList(); };
  const pick = e => { const f = e.target.closest("[data-jf]"), s = e.target.closest("[data-jstop]"), r = e.target.closest("[data-jk]"); if (e.target.id === "jp-more") { JB.more += 100; jobsList(); } else if (f) { JB.f = f.dataset.jf; JB.more = 100; jobsList(); }
    else if (s) stopDialog(s.dataset.jstop, jobsTick);
    else if (r) { jobsLog(JOBS.find(j => jbKey(j) === r.dataset.jk)); jobsList(); } };
  m.addEventListener("click", pick); m.addEventListener("keydown", e => { if ((e.key === "Enter" || e.key === " ") && e.target.dataset && e.target.dataset.jk) { e.preventDefault(); pick(e); } });
  const L = JOBS.filter(j => !JB.only || JB.only.names.includes(j.name)); jobsLog(L.find(j => neu.has(jbKey(j))) || L.find(j => j.alive) || L[0]); jobsList(); jobsButton(); jobsTick(); m.querySelector("[data-x]").focus({ preventScroll: true });
}
window.addEventListener("hashchange", jobsClose);
document.addEventListener("jobstarted", () => [700, 2000, 4500].forEach(t => setTimeout(jobsTick, t)));

/* ---- the REPORTS tab of Pipelines and the file pop-up (read-only) ---- */
const RS = { track: "", layer: "", q: "", page: 1, sel: null, sheet: "", off: 0 };
async function filesPane(S, title, note, empty) {
  const d = await api("/api/files?" + new URLSearchParams({ scope: "report", group: "report", only: S.only || "", track: S.track, layer: S.layer, q: S.q, page: S.page, size: 50 }));
  if (d.error) return err(d);
  const pages = Math.max(1, Math.ceil(d.total / d.size));
  after(() => {
    const go = (k, v) => { S[k] = v; S.page = 1; render(); };
    if ($("#fs-t")) $("#fs-t").onchange = e => go("track", e.target.value);
    let tm; const box = $("#fs-q"); if (!box) return;
    box.oninput = e => { clearTimeout(tm); tm = setTimeout(async () => { if (!box.isConnected) return; S.q = e.target.value; S.page = 1; await render(); const i = $("#fs-q"); if (i) { i.focus(); i.setSelectionRange(i.value.length, i.value.length); } }, 400); };
    $("#fs-prev").onclick = () => { if (S.page > 1) { S.page--; render(); } }; $("#fs-next").onclick = () => { if (S.page < pages) { S.page++; render(); } };
    document.querySelectorAll("[data-fid]").forEach(r => r.onclick = () => { S.sel = d.rows.find(x => x.id === r.dataset.fid); S.sheet = ""; S.off = 0; openFile(S); });
  });
  return `<div data-rc="files">${gbar(`<input id="fs-q" placeholder="🔍 search…" value="${esc(S.q)}" class="ts">`, `<select id="fs-t"><option value="">Track: any</option>${["oracle", "vsam", "all"].map(t => `<option ${t === S.track ? "selected" : ""}>${t}</option>`).join("")}</select>`, gPage('id="fs-prev"', "", 'id="fs-next"', `page ${d.page} of ${pages} · ${fmt(d.total)}`))}</div><div class="card"><h3>${title} <span class="mut" style="text-transform:none">${note}</span></h3>
  ${d.rows.length ? `<table><tr><th>File</th><th>Track</th><th class="n">Size</th><th>Modified</th></tr>${d.rows.map(r => `<tr class="click ${S.sel && S.sel.id === r.id ? "sel" : ""}" data-fid="${esc(r.id)}"><td class="mono">${esc(r.name)}</td><td>${esc(r.track || "—")}</td><td class="n">${bytes(r.size)}</td><td class="mono">${esc(new Date((r.mtime + 19800) * 1000).toISOString().replace("T", " ").slice(0, 16))}</td></tr>`).join("")}</table>` : `<span class="mut">${empty}</span>`}</div>`;
}
V.reports = () => filesPane(RS, "Reports", "validation and reconciliation results · click a report to open it", "No validate or reconcile reports yet.");
async function openFile(FS) {
  const f = FS.sel; if (!f) return;
  const m = document.createElement("div"); m.className = "modal";
  const nice = f.kind === "sheet" ? "" : /\.(csv|tsv)$/i.test(f.name) ? "Table" : /\.md$/i.test(f.name) ? "Preview" : "";
  m.innerHTML = `<div class="card wide fvc" role="dialog" aria-label="${esc(f.name)}"><h3><span>${esc(f.name)}<span class="mut">${esc(f.track)}<span id="fv-s">${f.size === undefined ? "" : ` · ${bytes(f.size)}`}</span></span></span><span class="acts">${nice ? '<span class="fv-s"></span>' : ""}<button class="btn" id="fv-dl">⬇ Download</button><button class="btn g" id="fv-x">✕ Close</button></span></h3><div id="fs-body"></div></div>`;
  document.body.appendChild(m);
  const G = { dirty: null }, unsaved = () => !!G.dirty && G.dirty(), top = () => !(m.nextElementSibling && m.nextElementSibling.classList.contains("modal"));
  const leave = async () => !unsaved() || await xpBox("Your changes are not saved", "<p>Close this view and lose them?</p>", [["", "Keep editing", "g"], ["go", "Discard changes", "d"]]) === "go";
  const close = async () => { if (!await leave()) return; m.remove(); document.removeEventListener("keydown", k); window.removeEventListener("beforeunload", bu); }, k = e => { if (e.key === "Escape" && !CP && top()) close(); }, bu = e => { if (unsaved()) { e.preventDefault(); e.returnValue = ""; } };
  document.addEventListener("keydown", k); window.addEventListener("beforeunload", bu); $("#fv-x", m).onclick = close; $("#fv-dl", m).onclick = () => fvDown(f); m.addEventListener("mousedown", e => { if (e.target === m) close(); });
  const body = $("#fs-body", m), text = () => fvText(body, f, G);
  if (nice) {
    const show = v => { G.dirty = null; body.innerHTML = ""; $(".fv-s", m).innerHTML = segBtn([["nice", nice], ["text", "Text"]], v, "data-v"); m.querySelectorAll("[data-v]").forEach(b => b.onclick = async () => { if (b.dataset.v !== v && await leave()) show(b.dataset.v); });
      if (v === "text") text(); else (nice === "Table" ? fvGrid(body, f, G) : mountMd(body, f, FS.anchor)).catch(e => { body.innerHTML = err({ error: e.message }); }); };
    show("nice"); return;
  }
  if (f.kind === "sheet") fvGrid(body, f, G); else text();
}

/* ---- file windows: text with an editor, CSV and Excel as a table. The first 2,000 rows, more on request. Only the visible rows are drawn, so files of 20 MB stay fast ---- */
const LOAD = 2000, fvDown = f => { location.href = "/api/files/download?id=" + encodeURIComponent(f.id); };
function fvBig(size, what, down, edit) {
  const b = boxDialog(edit ? "Too big to edit here" : `Download the full ${what}?`, `<p>This ${what} has <b>${bytes(size)}</b>. ${edit ? "Files up to 20 MB can be edited in the browser. Download it, change it on your computer and upload it again." : "That is too big to show in the browser."}</p>`, '<button class="btn g" data-x>Cancel</button><button class="btn" data-ok>⬇ Download</button>');
  b.querySelector("[data-ok]").onclick = () => { b.remove(); down(); };
}
const fvSaved = (f, r) => { toast(`${f.name} was saved. The version before is in the Trash.`); f.size = r.size; if ($("#fv-s")) $("#fv-s").textContent = ` · ${bytes(r.size)}`; if ((location.hash || "").startsWith("#files")) render(); };
const fvFail = e => xpBox("Not saved", `<div style="white-space:pre-wrap;max-height:50vh;overflow:auto;overflow-wrap:anywhere">${esc(e.message)}</div><p class="mut" style="margin-top:10px">Your changes are still here.</p>`, [["", "OK"]]);
const fvAsk = (f, sum, note) => xpBox(`Save ${f.name}?`, `<p>${sum}. All other rows stay exactly as they are.</p>${note ? `<p class="warn" style="margin-top:10px">${esc(note)}</p>` : ""}<p class="mut" style="margin-top:10px">The version before goes to the Trash of the File Explorer, where you can restore it.</p>`, [["go", "Save"], ["", "Cancel", "g"]]);
const fvDrop = sum => xpBox("Discard your changes?", `<p>${sum}.</p>`, [["", "Keep editing", "g"], ["go", "Discard changes", "d"]]);
const fvSum = (ch, ad, de) => [ch && `${xpN(ch, "row")} changed`, ad && `${xpN(ad, "row")} added`, de && `${xpN(de, "row")} deleted`].filter(Boolean).join(" · ");
const fvLine = s => esc(s).replace(/\r/g, "&#13;") || "<br>";
const fvTop = pre => { const y = pre.getBoundingClientRect().top + 8; for (const b of pre.querySelectorAll(".vbl")) if (b.getBoundingClientRect().bottom > y) { const k = [...b.children].findIndex(x => x.getBoundingClientRect().bottom > y); return b._row ? b._row(Math.max(0, k)) : 0; } return 0; };      // the first visible row

function fvText(el, f, G, top) {
  const S = { L: [], at: 0, size: 1, rest: "", show: Math.max(LOAD, (top || 0) + 200), total: null, ed: false, why: "" }, CH = 1000000, B = 200; G.dirty = null;
  el.innerHTML = `<div class="vtb"><input class="vq" placeholder="🔍 show only rows containing…" aria-label="Search in the file"><span class="mut vs"></span><button class="btn g vw" hidden>Show full file</button><button class="btn ve" hidden>✎ Edit</button><span class="mut vr" hidden>Read-only</span></div><pre class="log vtx" tabindex="0"></pre>`;
  const pre = $(".vtx", el), st = $(".vs", el), wb = $(".vw", el), eb = $(".ve", el), q = $(".vq", el);
  const readNow = async n => {
    while (S.L.length < n && S.at < S.size) {
      const r = await api("/api/file?" + new URLSearchParams({ id: f.id, start: S.at, end: S.at + CH, exact: 1, ...(S.at ? {} : { count: 1 }) })); if (r.error) throw new Error(r.error);
      if (r.editable !== undefined) { S.total = r.lines; S.ed = r.editable; S.why = r.why; } S.size = r.size; if (r.end <= S.at) break; S.at = r.end;
      const a = (S.rest + r.text).split("\n"); S.rest = a.pop(); for (const l of a) S.L.push(l); if (S.at >= S.size && S.rest) { S.L.push(S.rest); S.rest = ""; }
    }
  };
  const read = n => S.p = (S.p || Promise.resolve()).then(() => readNow(n)), more = () => S.at < S.size || S.show < S.L.length;
  const draw = () => {
    const w = q.value.toLowerCase(), n = Math.min(S.show, S.L.length), hit = []; if (w) for (let i = 0; i < n; i++) if (S.L[i].toLowerCase().includes(w)) hit.push(i);
    const fr = document.createDocumentFragment(), len = w ? hit.length : n;
    for (let k = 0; k < len; k += B) { const b = document.createElement("div"), at = i => w ? hit[k + i] : k + i, c = Math.min(B, len - k); let h = ""; b.className = "vbl"; b._row = at; b.style.containIntrinsicSize = `auto ${c * 18}px`; for (let i = 0; i < c; i++) h += `<div class="ftl" data-n="${at(i) + 1}">${fvLine(S.L[at(i)].replace(/\r$/, ""))}</div>`; b.innerHTML = h; fr.append(b); }
    const m = more(), all = m ? Math.max(S.total || 0, S.L.length) : S.L.length;
    if (m) { const d = document.createElement("div"); d.className = "lmo"; d.innerHTML = `<button type="button" class="btn g">↓ Load next ${fmt(S.total === null ? LOAD : Math.min(LOAD, all - n))} rows</button>`; d.firstChild.onclick = async e => { e.target.disabled = true; try { await read(S.show + LOAD); S.show += LOAD; } catch (x) { toast(x.message, true); } const y = pre.scrollTop; draw(); pre.scrollTop = y; }; fr.append(d); }
    pre.replaceChildren(fr); wb.hidden = !m; eb.hidden = !S.ed; $(".vr", el).hidden = S.ed; $(".vr", el).title = S.why;
    st.innerHTML = w ? `<b>${fmt(len)}</b> of ${m ? "the first" : "all"} ${fmt(n)} rows match` : !m ? `Showing the full file: <b>${fmt(n)}</b> ${n === 1 ? "row" : "rows"}` : `Showing the first <b>${fmt(n)}</b>${S.total === null ? ` rows · ${Math.max(1, Math.round(100 * n * (S.at / S.L.length) / S.size))}% of the file` : ` of ${fmt(all)} rows`}`;
  };
  let tm; q.oninput = () => { clearTimeout(tm); tm = setTimeout(draw, 200); };
  wb.onclick = async () => { if (S.size > FBIG) return fvBig(S.size, "file", () => fvDown(f)); wb.disabled = true; try { await read(Infinity); S.show = S.L.length; } catch (e) { toast(e.message, true); } const y = pre.scrollTop; draw(); pre.scrollTop = y; wb.disabled = false; };
  eb.onclick = async () => {
    if (S.size > FBIG) return fvBig(S.size, "file", () => fvDown(f), true);
    eb.disabled = true; try { const d = await api("/api/text?" + new URLSearchParams({ id: f.id })); if (d.error) throw new Error(d.error); if (el.isConnected) fvEdit(el, f, G, d, fvTop(pre)); } catch (e) { toast(e.message, true); eb.disabled = false; }
  };
  read(S.show).then(() => { if (!el.isConnected) return; draw(); if (top) { const b = pre.children[Math.floor(top / B)]; if (b && b.children[top % B]) pre.scrollTop += b.children[top % B].getBoundingClientRect().top - pre.getBoundingClientRect().top - 8; } }).catch(e => { pre.innerHTML = `<div class="mut" style="padding:0 14px">${esc(e.message)}</div>`; });
}

/* The text editor. The rows are kept as objects {t: text, cr: ends with CR, o: text in the file or null}; every key, paste and undo changes them, and only then the page is drawn from them.
   So a save writes exactly these rows: rows that nobody touched stay byte for byte. */
function fvEdit(el, f, G, d, top) {
  const nl = d.text.endsWith("\n"), L0 = (nl ? d.text.slice(0, -1) : d.text).split("\n").map(x => { const cr = x.endsWith("\r"), t = cr ? x.slice(0, -1) : x; return { t, cr, o: t }; });
  const crlf = L0[0].cr, tab = L0.slice(0, 5000).some(l => l.t.startsWith("\t")) ? "\t" : "    ", B = 200, BL = [], C = { ch: 0, ad: 0, or: L0.length }, U = [], R = [], F = { w: "", at: [], i: -1, v: -1 };
  let ver = 0, comp = null, busy = false;
  el.innerHTML = `<div class="vtb"><input class="vq" placeholder="🔍 find in the file…" aria-label="Find in the file"><span class="mut ff"></span><button class="btn g fp" aria-label="Previous match" disabled>‹</button><button class="btn g fn" aria-label="Next match" disabled>›</button><span class="vs mut"></span><button class="btn g eu">↶ Undo</button><button class="btn g es"></button><button class="btn ew">Save</button></div>${d.note ? `<div class="warn fnt">ⓘ ${esc(d.note)}</div>` : ""}<pre class="log vtx edt" contenteditable="true" spellcheck="false" autocapitalize="off" autocorrect="off" role="textbox" aria-multiline="true" aria-label="Text of the file"></pre>`;
  const pre = $(".vtx", el), q = $(".vq", el), lh = (l, n) => `<div class="ftl${l.o === null || l.t !== l.o ? " ch" : ""}" data-n="${n + 1}">${fvLine(l.t)}</div>`;
  const paint = b => { b.el.innerHTML = b.L.map((l, k) => lh(l, b.from + k)).join(""); b.shown = b.from; b.el.style.containIntrinsicSize = `auto ${b.L.length * 18}px`; };
  const mk = (L, from) => { const b = { L, from, el: document.createElement("div") }; b.el.className = "vbl"; b.el._b = b; b.el._row = i => b.from + i; paint(b); return b; };
  const number = i => { let n = i ? BL[i - 1].from + BL[i - 1].L.length : 0; for (; i < BL.length; i++) { BL[i].from = n; n += BL[i].L.length; } };
  const nums = () => {                                       // rows moved: new numbers for the blocks near the visible part, the others get theirs when they come into view
    const y = pre.getBoundingClientRect(), n = BL.length; let a = 0, z = n - 1; while (a < z) { const m = (a + z) >> 1; if (BL[m].el.getBoundingClientRect().bottom < y.top - 400) a = m + 1; else z = m; }
    for (; a < n; a++) { const b = BL[a]; if (b.el.getBoundingClientRect().top > y.bottom + 400) break; if (b.shown !== b.from) { b.shown = b.from; [].forEach.call(b.el.children, (e, k) => { e.dataset.n = b.from + k + 1; }); } }
  };
  const at = g => { let a = 0, z = BL.length - 1; while (a < z) { const m = (a + z + 1) >> 1; if (BL[m].from <= g) a = m; else z = m - 1; } return [a, g - BL[a].from]; };
  const line = g => { const [i, k] = at(g); return BL[i].L[k]; }, total = () => { const b = BL[BL.length - 1]; return b.from + b.L.length; };
  const count = (l, s) => { if (l.o === null) C.ad += s; else { C.or += s; if (l.t !== l.o) C.ch += s; } };
  const dirty = () => C.ch + C.ad + L0.length - C.or > 0, sum = () => fvSum(C.ch, C.ad, L0.length - C.or);
  const swap = (g, n, fresh) => {                             // puts the rows `fresh` in the place of n rows from row g on; gives the old ones
    const [i, k] = at(g); let j = i, end = k + n; while (end > BL[j].L.length) end -= BL[j++].L.length;
    const old = []; for (let x = i; x <= j; x++) for (const l of BL[x].L.slice(x === i ? k : 0, x === j ? end : undefined)) old.push(l);
    old.forEach(l => count(l, -1)); fresh.forEach(l => count(l, 1)); ver++;
    if (n === 1 && fresh.length === 1) { BL[i].L[k] = fresh[0]; BL[i].el.children[k].outerHTML = lh(fresh[0], g); return old; }
    const L = BL[i].L.slice(0, k).concat(fresh, BL[j].L.slice(end)); BL.splice(i + 1, j - i).forEach(b => b.el.remove());
    BL[i].L = L.slice(0, L.length > 2 * B ? B : undefined); paint(BL[i]);
    if (L.length > 2 * B) { const more = []; for (let x = B; x < L.length; x += B) more.push(mk(L.slice(x, x + B), BL[i].from + x)); let e = BL[i].el; for (const b of more) { e.after(b.el); e = b.el; } BL.splice(i + 1, 0, ...more); }
    else if (!L.length && BL.length > 1) BL.splice(i, 1)[0].el.remove();
    number(Math.min(i, BL.length - 1)); return old;
  };
  /* places: {g: row, c: column} */
  const pos = (n, o) => {
    const end = b => ({ g: b.from + b.L.length - 1, c: b.L[b.L.length - 1].t.length });
    if (n === pre) return o < BL.length ? { g: BL[o].from, c: 0 } : end(BL[BL.length - 1]);
    if (n._b) return o < n._b.L.length ? { g: n._b.from + o, c: 0 } : end(n._b);
    const e = (n.nodeType === 3 ? n.parentElement : n).closest(".ftl"), b = e.parentElement._b, k = [].indexOf.call(b.el.children, e), len = b.L[k].t.length; let c = o ? len : 0;
    if (n.nodeType === 3) { c = o; for (let x = n.previousSibling; x; x = x.previousSibling) c += x.length || 0; }
    return { g: b.from + k, c: Math.min(c, len) };
  };
  const range = () => { const s = getSelection(); if (!s.rangeCount || !pre.contains(s.anchorNode) || !pre.contains(s.focusNode)) return null; const r = s.getRangeAt(0), a = pos(r.startContainer, r.startOffset); return [a, r.collapsed ? a : pos(r.endContainer, r.endOffset)]; };
  const put = p => {
    const [i, k] = at(p.g), e = BL[i].el.children[k]; let x = e.firstChild, c = p.c; while (x && x.nodeType === 3 && c > x.length && x.nextSibling) { c -= x.length; x = x.nextSibling; }
    if (x && x.nodeType === 3) getSelection().collapse(x, Math.min(c, x.length)); else getSelection().collapse(e, 0);
    const v = pre.getBoundingClientRect(), y = e.getBoundingClientRect(); if (y.top < v.top + 4) pre.scrollTop -= v.top + 4 - y.top; else if (y.bottom > v.bottom - 4 && y.height < v.height) pre.scrollTop += y.bottom - v.bottom + 4;
  };
  const textOf = (a, z) => { if (a.g === z.g) return line(a.g).t.slice(a.c, z.c); const out = [line(a.g).t.slice(a.c)]; for (let g = a.g + 1; g < z.g; g++) out.push(line(g).t); out.push(line(z.g).t.slice(0, z.c)); return out.join("\n"); };
  const apply = (a, z, text, type) => {                       // replaces the text between two places
    const la = line(a.g), lz = line(z.g), parts = (la.t.slice(0, a.c) + text + lz.t.slice(z.c)).split("\n"), n = z.g - a.g + 1, m = parts.length; if (n === 1 && m === 1 && parts[0] === la.t) return;
    const fresh = parts.map((t, k) => ({ t, cr: k === m - 1 ? lz.cr : crlf, o: null })), end = { g: a.g + m - 1, c: parts[m - 1].length - (lz.t.length - z.c) };
    if (m === 1) fresh[0].o = la.o; else if (n === 1 && parts[m - 1] === la.t) fresh[m - 1].o = la.o; else { fresh[0].o = la.o; if (n > 1) fresh[m - 1].o = lz.o; }      // Enter at the start of a row adds a row before it
    const old = swap(a.g, n, fresh), l = U[U.length - 1], t = Date.now(); R.length = 0;
    if (type && l && l.type && n === 1 && m === 1 && l.g === a.g && l.fresh.length === 1 && l.end.c === a.c && a.c === z.c && t - l.t < 1500) Object.assign(l, { fresh, end, t }); else { U.push({ g: a.g, old, fresh, a, end, type, t }); if (U.length > 5000) U.shift(); }
    put(end); bar(); nums();
  };
  const undo = () => { const u = U.pop(); if (!u) return; swap(u.g, u.fresh.length, u.old); R.push(u); pre.focus({ preventScroll: true }); put(u.a); bar(); nums(); };
  const redo = () => { const u = R.pop(); if (!u) return; swap(u.g, u.old.length, u.fresh); U.push(u); put(u.end); bar(); nums(); };
  const bar = () => {
    const x = dirty(); $(".vs", el).innerHTML = x ? `<b class="warn">${sum()}</b> · not saved yet` : "Click into the text and type."; $(".ew", el).disabled = !x || busy; $(".eu", el).disabled = !U.length || busy; $(".es", el).textContent = x ? "Discard changes" : "Stop editing";
  };
  const back = p => { if (p.c) { const t = line(p.g).t, two = p.c > 1 && /[\udc00-\udfff]/.test(t[p.c - 1]) && /[\ud800-\udbff]/.test(t[p.c - 2]); return { g: p.g, c: p.c - (two ? 2 : 1) }; } return p.g ? { g: p.g - 1, c: line(p.g - 1).t.length } : p; };
  const forth = p => { const t = line(p.g).t; if (p.c < t.length) return { g: p.g, c: p.c + (/[\ud800-\udbff]/.test(t[p.c]) && p.c + 1 < t.length ? 2 : 1) }; return p.g < total() - 1 ? { g: p.g + 1, c: 0 } : p; };
  const clean = x => String(x || "").replace(/\r\n?/g, "\n").replace(/\0/g, "");
  pre.addEventListener("beforeinput", e => {                  // the browser never changes the page itself
    if (comp || e.inputType === "insertCompositionText") return; e.preventDefault(); const r = range(), ty = e.inputType; if (!r || busy) return; let [a, z] = r; const none = a.g === z.g && a.c === z.c;
    const aim = () => { const t = e.getTargetRanges ? e.getTargetRanges()[0] : null; if (t) { a = pos(t.startContainer, t.startOffset); z = pos(t.endContainer, t.endOffset); } return t; };
    if (ty === "historyUndo") undo(); else if (ty === "historyRedo") redo();
    else if (ty === "insertLineBreak" || ty === "insertParagraph") apply(a, z, "\n");
    else if (ty === "insertText" || ty === "insertReplacementText") { if (ty === "insertReplacementText") aim(); const x = clean(e.data ?? (e.dataTransfer ? e.dataTransfer.getData("text/plain") : "")); if (x) apply(a, z, x, x.length === 1); }
    else if (ty.startsWith("delete")) { if (none) { if (ty === "deleteContentBackward") a = back(a); else if (ty === "deleteContentForward") z = forth(z); else if (!aim()) return; } apply(a, z, ""); }
  });
  pre.addEventListener("compositionstart", () => { comp = range(); });
  pre.addEventListener("compositionend", e => { const c = comp; comp = null; BL.forEach(paint); pre.replaceChildren(...BL.map(b => b.el)); if (c) { put(c[1]); if (e.data) apply(c[0], c[1], clean(e.data)); } });      // an input method wrote into the page: draw it again from the rows
  pre.addEventListener("copy", e => { const r = range(); if (!r) return; e.preventDefault(); e.clipboardData.setData("text/plain", textOf(r[0], r[1])); });
  pre.addEventListener("cut", e => { const r = range(); e.preventDefault(); if (!r || busy) return; e.clipboardData.setData("text/plain", textOf(r[0], r[1])); apply(r[0], r[1], ""); });
  pre.addEventListener("paste", e => { const r = range(); e.preventDefault(); if (r && !busy) apply(r[0], r[1], clean(e.clipboardData.getData("text/plain"))); });
  ["drop", "dragstart"].forEach(x => pre.addEventListener(x, e => e.preventDefault()));
  pre.addEventListener("keydown", e => {
    const k = e.key.toLowerCase(), m = e.ctrlKey || e.metaKey; if (comp) return;
    if (m && !e.altKey && (k === "z" || k === "y")) { e.preventDefault(); if (!busy) (k === "y" || e.shiftKey ? redo : undo)(); }
    else if (e.key === "Tab" && !m && !e.altKey && !e.shiftKey) { e.preventDefault(); const r = range(); if (r && !busy) apply(r[0], r[1], tab); }
  });
  el.firstElementChild.addEventListener("keydown", e => { if (e.key === "Enter" && e.target === q) { e.preventDefault(); find(e.shiftKey ? -1 : 1); } });
  let raf = 0; pre.onscroll = () => { if (!raf) raf = requestAnimationFrame(() => { raf = 0; nums(); }); };
  const hot = e => { if (!pre.isConnected) return document.removeEventListener("keydown", hot); if ((e.ctrlKey || e.metaKey) && e.key.toLowerCase() === "s" && !document.querySelector(".modal~.modal")) { e.preventDefault(); save(); } }; document.addEventListener("keydown", hot);
  const find = step => {
    const w = q.value.toLowerCase(); if (w !== F.w || F.v !== ver) { const was = F.w === w && F.i >= 0 ? F.at[F.i] : fvTop(pre) - 1; F.w = w; F.v = ver; F.at = []; if (w) for (const b of BL) b.L.forEach((l, k) => { if (l.t.toLowerCase().includes(w)) F.at.push(b.from + k); }); F.i = step > 0 ? F.at.findIndex(g => g > was) - 1 : F.at.findIndex(g => g >= was); if (step > 0 && F.i === -2) F.i = -1; }
    pre.querySelectorAll(".hit").forEach(x => x.classList.remove("hit")); $(".fp", el).disabled = $(".fn", el).disabled = !F.at.length; if (!F.at.length) { $(".ff", el).textContent = w ? "not found" : ""; return; }
    F.i = (F.i + step + F.at.length) % F.at.length; const [i, k] = at(F.at[F.i]), e = BL[i].el.children[k]; e.classList.add("hit"); e.scrollIntoView({ block: "center" }); nums(); $(".ff", el).textContent = `${fmt(F.i + 1)} of ${fmt(F.at.length)}`;
  };
  let tm; q.oninput = () => { clearTimeout(tm); tm = setTimeout(() => find(1), 250); }; $(".fn", el).onclick = () => find(1); $(".fp", el).onclick = () => find(-1);
  const save = async force => {
    if (busy || !dirty()) return; if (!force && await fvAsk(f, sum(), d.note) !== "go") return;
    const out = []; for (const b of BL) for (const l of b.L) out.push(l.cr ? l.t + "\r" : l.t); busy = true; bar(); pre.contentEditable = "false";
    try { const r = await api("/api/explorer/text?" + new URLSearchParams({ id: f.id, sha: d.sha, ...(force ? { force: 1 } : {}) }), { method: "POST", body: out.join("\n") + (nl ? "\n" : "") }); G.dirty = null; const t = fvTop(pre); fvSaved(f, r); fvText(el, f, G, t); }
    catch (e) {
      busy = false; pre.contentEditable = "true"; bar(); if (e.status !== 422) return fvFail(e);
      if (await xpBox("This Python file has an error", `<p style="overflow-wrap:anywhere"><b>${esc(e.message)}</b></p><p class="mut" style="margin-top:10px">The file runs as a program on this server. With this error it cannot run.</p>`, [["", "Keep editing"], ["go", "Save anyway", "d"]]) === "go") return save(true);
      const g = +(/^line (\d+)/.exec(e.message) || [0, 0])[1]; if (g) { pre.focus({ preventScroll: true }); put({ g: Math.min(g, total()) - 1, c: 0 }); }
    }
  };
  $(".eu", el).onclick = () => undo(); $(".ew", el).onclick = () => save(); $(".es", el).onclick = async () => { if (busy || dirty() && await fvDrop(sum()) !== "go") return; fvText(el, f, G, fvTop(pre)); };
  for (let k = 0; k < L0.length; k += B) BL.push(mk(L0.slice(k, k + B), k)); pre.append(...BL.map(b => b.el)); number(0); G.dirty = dirty; bar();
  const g = Math.min(top || 0, L0.length - 1), [bi, li] = at(g); pre.scrollTop += BL[bi].el.children[li].getBoundingClientRect().top - pre.getBoundingClientRect().top - 8; pre.focus({ preventScroll: true }); put({ g, c: 0 });
}

/* CSV and Excel files as a table */
const ctCell = (v, c) => { const x = v.includes("\n") ? v.replace(/\r?\n/g, " ⏎ ") : v; return `<td${c ? ` class="${c}"` : ""}${v.length > 40 || x !== v ? ` title="${esc(v.slice(0, 2000))}"` : ""}>${esc(x)}</td>`; };
async function fvGrid(el, f, G, keep) {
  if (!keep) el.innerHTML = '<span class="mut">Loading…</span>'; G.dirty = null;
  const xl = f.kind === "sheet", ask = async p => { const r = await api((xl ? "/api/sheet?" : "/api/csv?") + new URLSearchParams({ id: f.id, ...(xl ? { sheet: f.sheet || "" } : {}), ...p })); if (r.error) throw new Error(r.error); return r; };
  let d; try { d = await ask({ limit: Math.max(LOAD, keep ? keep.n : 0) }); } catch (e) { el.innerHTML = `${err({ error: e.message })}${xl ? "" : '<div class="mut" style="margin-top:8px">Use Text to see the file as it is.</div>'}`; return; }
  if (!el.isConnected) return; if (xl) f.sheet = d.sheet;
  const T = { R: [], view: [], lock: {}, q: "", bq: "", col: -1, dir: 1, ...(keep || {}), edit: false, undo: [], next: d.next || null, nodel: "" }, names = d.sheets || [], can = d.big ? d.can : d.editable, big = d.big || d.size > FBIG;
  const take = x => { for (const r of x.rows) T.R.push({ n: r[0], c: r.slice(1) }); Object.assign(T.lock, x.locked || {}); }; take(d);
  const left = () => d.big ? !!T.next : T.R.filter(r => !r.add).length < d.total;
  const load = async n => {                                   // at least n rows; Infinity = all
    if (d.big) { while (T.next && T.R.length < n) { const x = await ask({ at: T.next[0], n: T.next[1], q: T.bq }); T.next = x.next; T.pos = x.at; take(x); } return; }
    if (T.R.length < Math.min(n, d.total)) { const x = await ask({ offset: T.R.length, limit: n === Infinity ? 0 : n - T.R.length }); if (x.sha !== d.sha) throw new Error("The file was changed on the server. Close it and open it again."); take(x); }
  };
  if (d.big) { T.pos = d.at; await load(LOAD); }
  const W = Math.max(d.header.length, ...T.R.slice(0, 5000).map(r => r.c.length), 1), cols = Array.from({ length: W }, (_, i) => d.header[i] ?? "");
  const wide = cols.map((h, i) => { let m = h.length + 2; for (const r of T.R.slice(0, 3000)) { const v = r.c[i]; if (v && v.length > m) m = v.length; } return Math.round(Math.min(44, Math.max(6, m)) * 7.55 + 20); });
  const cell = (r, i) => r.c[i] ?? "", changed = r => r.o && !r.add && !r.del && r.c.some((v, i) => v !== (r.o[i] ?? "")), locked = (r, i) => !r.add && (T.lock[r.n] || []).includes(i), size = r => Math.max(d.header.length, r.c.length);
  const count = () => { let ch = 0, ad = 0, de = 0; for (const r of T.R) if (r.add) ad += r.del ? 0 : 1; else if (r.del) de++; else if (r.o && changed(r)) ch++; return [ch, ad, de]; }, sum = () => fvSum(...count());
  G.dirty = () => T.edit && count().some(x => x);
  el.innerHTML = `${names.length ? `<div class="fsh" role="group" aria-label="Sheets">${names.map(n => `<button type="button" class="${n === d.sheet ? "on" : ""}" data-sh="${esc(n)}">${esc(n)}</button>`).join("")}</div>` : ""}<div class="vtb"><input class="vq" placeholder="${d.big ? "🔍 search the whole file, then Enter…" : "🔍 search in all columns…"}" aria-label="Search in the table"><span class="mut vs"></span><button class="btn g vw">Show full ${xl ? "sheet" : "file"}</button>${can ? '<button class="btn ve">✎ Edit</button>' : `<span class="mut" title="${esc(d.why)}">Read-only</span>`}</div>
    <div class="vtb ct-e" hidden></div><div class="ctw" tabindex="0"><table class="ct"><colgroup></colgroup><thead></thead><tbody></tbody></table><div class="lmo"></div></div>`;
  const box = $(".ctw", el), tb = $("tbody", el), bar = $(".ct-e", el), info = $(".vs", el), qb = $(".vq", el), eb = $(".ve", el), wb = $(".vw", el); let rh = 28, from = 0, to = 0, ed = null; qb.value = T.q || T.bq;
  const pick = () => {
    const w = d.big ? "" : T.q.toLowerCase(); T.view = T.R.filter(r => !(r.add && r.del) && (!w || r.add || r.c.some(v => v.toLowerCase().includes(w))));
    if (T.col >= 0) { const num = v => v.trim() !== "" && isFinite(v); T.view = T.view.map((r, i) => [r, i]).sort(([a, i], [b, j]) => { if (a.add !== b.add) return a.add ? 1 : -1; const x = cell(a, T.col), y = cell(b, T.col); return ((num(x) && num(y) ? x - y : x.localeCompare(y)) || 0) * T.dir || i - j; }).map(x => x[0]); }
  };
  const row = (r, k) => `<tr data-k="${k}" class="${r.del ? "del" : r.add ? "add" : ""}"><td class="no">${r.n ?? `new ${T.R.filter(x => x.add && !x.del).indexOf(r) + 1}`}</td>${cols.map((_, i) => { const v = cell(r, i); return ctCell(v, r.o && !r.add && v !== (r.o[i] ?? "") ? "chg" : T.edit && locked(r, i) ? "lk" : ""); }).join("")}${T.edit ? `<td class="no">${T.nodel && !r.add ? "" : `<button class="btn g xi" data-x title="${r.del ? "Keep this row" : "Delete this row"}" aria-label="${r.del ? "Keep this row" : "Delete this row"}">${r.del ? "↩" : BIN}</button>`}</td>` : ""}</tr>`;
  const gap = n => n ? `<tr aria-hidden="true"><td class="gap" colspan="${W + 2}" style="height:${n * rh}px"></td></tr>` : "";
  const body = force => {                                     // draws the rows around the visible part
    const n = T.view.length, top = Math.max(0, Math.floor(box.scrollTop / rh) - 1), end = Math.min(n, top + Math.ceil(box.clientHeight / rh) + 2); if (!force && top >= from && end <= to) return;
    if (ed) ed(true); from = Math.max(0, Math.min(top, n) - 40); to = Math.min(n, end + 40); tb.innerHTML = gap(from) + T.view.slice(from, to).map((r, i) => row(r, from + i)).join("") + gap(n - to);
    const x = tb.querySelector("tr[data-k]"), h = x ? x.getBoundingClientRect().height : 0; if (h && Math.abs(h - rh) > .05) { rh = h; body(true); }
  };
  const tools = () => {
    const c = count(), x = c.some(v => v); bar.hidden = !T.edit; if (eb) eb.hidden = T.edit; if (!T.edit) return;
    bar.innerHTML = `<span class="${x ? "warn" : "mut"}" style="flex:1">${x ? `<b>${fvSum(...c)}</b> · not saved yet` : `Click a cell to change it. Enter = next row, Tab = next cell, Esc = cancel.${Object.keys(T.lock).length ? " Grey = formula, stays as it is." : ""}`}${T.nodel ? ` <span class="mut" title="${esc(T.nodel)}">No deleting of rows here ⓘ</span>` : ""}</span><button class="btn g" data-a="add">+ Add row</button><button class="btn g" data-a="undo" ${T.undo.length ? "" : "disabled"}>↶ Undo</button><button class="btn g" data-a="stop">${x ? "Discard changes" : "Stop editing"}</button><button class="btn" data-a="save" ${x ? "" : "disabled"}>Save</button>`;
  };
  const draw = again => {
    if (!again) pick(); const l = left(), n = T.view.length, all = T.R.filter(r => !(r.add && r.del)).length, px = [Math.max(52, String(T.R.length ? T.R[T.R.length - 1].n || 0 : 0).length * 8 + 26), ...wide, ...(T.edit ? [46] : [])], sum0 = wide.reduce((a, b) => a + b, 0), room = box.clientWidth - px[0] - (T.edit ? 46 : 0) - 2; if (sum0 < room) { const x = Math.min(2, room / sum0); wide.forEach((w, i) => { px[i + 1] = Math.floor(w * x); }); }
    $("colgroup", el).innerHTML = px.map(w => `<col style="width:${w}px">`).join(""); $(".ct", el).style.width = px.reduce((a, b) => a + b, 0) + "px"; $(".ct", el).classList.toggle("cte", T.edit);
    $("thead", el).innerHTML = `<tr><th class="no">Row</th>${cols.map((h, i) => `<th data-s="${i}" title="${esc(h)} · click to sort (only here, the file keeps its order)">${esc(h)}${T.col === i ? (T.dir > 0 ? " ▲" : " ▼") : ""}</th>`).join("")}${T.edit ? '<th class="no"></th>' : ""}</tr>`;
    info.innerHTML = T.q && !d.big ? `<b>${fmt(n)}</b> of ${l ? "the first" : "all"} ${fmt(all)} rows match` : d.big ? `${T.bq ? `Found <b>${fmt(n)}</b> ${n === 1 ? "row" : "rows"}` : `Showing the first <b>${fmt(n)}</b> rows`} · ${l ? Math.min(99, Math.max(1, Math.round(100 * T.pos / d.size))) : 100}% of the file` : l ? `Showing the first <b>${fmt(all)}</b> of ${fmt(d.total)} rows` : `Showing the full ${xl ? "sheet" : "file"}: <b>${fmt(all)}</b> ${all === 1 ? "row" : "rows"}`;
    wb.hidden = !l; $(".lmo", el).innerHTML = l ? `<button type="button" class="btn g" data-more>↓ Load next ${fmt(d.big ? LOAD : Math.min(LOAD, d.total - T.R.length))} rows</button>` : ""; tools(); body(true);
  };
  const redraw = r => { const k = T.view.indexOf(r), tr = tb.querySelector(`tr[data-k="${k}"]`); if (tr) tr.outerHTML = row(r, k); tools(); };
  const put = (r, i, v) => {
    if (cell(r, i).replace(/\r\n?/g, "\n") === v) return; if (cell(r, i).includes("\r\n")) v = v.replace(/\n/g, "\r\n");
    T.undo.push({ r, c: r.c.slice(), del: r.del }); r.o = r.o || r.c.slice(); while (r.c.length < Math.max(d.header.length, i + 1)) r.c.push(""); r.c[i] = v;
  };
  const open = (k, i) => {
    const r = T.view[k]; if (!r || r.del || i < 0 || i >= size(r)) return; if (locked(r, i)) { toast("This cell has a formula or belongs to a merged cell. It cannot be changed here."); return; }
    const y = k * rh; if (y < box.scrollTop) box.scrollTop = y; else if (y + 2.2 * rh > box.scrollTop + box.clientHeight) box.scrollTop = y + 2.4 * rh - box.clientHeight; body();
    const td = tb.querySelector(`tr[data-k="${k}"]`).children[i + 1], no = tb.querySelector(`tr[data-k="${k}"]`).firstElementChild.offsetWidth; if (td.offsetLeft < box.scrollLeft + no) box.scrollLeft = td.offsetLeft - no; else if (td.offsetLeft + td.offsetWidth > box.scrollLeft + box.clientWidth) box.scrollLeft = td.offsetLeft + td.offsetWidth - box.clientWidth;
    const a = document.createElement("textarea"); a.value = cell(r, i); a.rows = Math.min(8, a.value.split("\n").length); a.style.width = Math.max(150, td.offsetWidth) + "px"; a.setAttribute("aria-label", cols[i] || `Column ${i + 1}`); td.className = "in"; td.textContent = ""; td.appendChild(a); a.focus({ preventScroll: true }); a.select();
    const end = (ok, dr, dc) => {
      if (ed !== end) return; ed = null; if (ok) put(r, i, a.value); redraw(r); if (dr) open(k + dr, i);
      if (dc) { let x = i + dc, z = k; for (;;) { if (x < 0 || x >= cols.length) { z += dc; x = dc > 0 ? 0 : cols.length - 1; } const t = T.view[z]; if (!t) break; if (!t.del && x < size(t) && !locked(t, x)) { open(z, x); break; } x += dc; } }
    }; ed = end;
    a.onblur = () => end(true); a.onkeydown = e => { if (e.key === "Escape") { e.stopPropagation(); end(false); box.focus({ preventScroll: true }); } else if (e.key === "Enter" && !e.shiftKey && !e.isComposing) { e.preventDefault(); end(true, 1, 0); } else if (e.key === "Tab") { e.preventDefault(); end(true, 0, e.shiftKey ? -1 : 1); } };
  };
  const again = () => fvGrid(el, f, G, { q: T.q, col: T.col, dir: T.dir, n: T.R.length, y: box.scrollTop });
  const busy = async (b, fn) => { b.disabled = true; try { await fn(); } catch (e) { toast(e.message, true); } b.disabled = false; };
  $("thead", el).onclick = e => { const th = e.target.closest("th[data-s]"); if (!th) return; if (ed) ed(true); const i = +th.dataset.s; if (T.col !== i) { T.col = i; T.dir = 1; } else if (T.dir > 0) T.dir = -1; else T.col = -1; draw(); };
  tb.onclick = e => {
    if (!T.edit) return; const x = e.target.closest("[data-x]"), td = e.target.closest("td"), tr = e.target.closest("tr[data-k]"); if (!tr) return; const r = T.view[+tr.dataset.k];
    if (x) { T.undo.push({ r, c: r.c.slice(), del: r.del }); r.del = !r.del; if (r.add) draw(); else redraw(r); return; } if (td && !td.classList.contains("in") && !td.classList.contains("no")) open(+tr.dataset.k, [...tr.children].indexOf(td) - 1);
  };
  let raf = 0; box.onscroll = () => { if (!raf) raf = requestAnimationFrame(() => { raf = 0; body(); }); };
  $(".lmo", el).onclick = e => { const b = e.target.closest("[data-more]"); if (b) busy(b, async () => { await load(T.R.length + LOAD); draw(); }); };
  wb.onclick = () => big ? fvBig(d.size, "file", () => fvDown(f)) : busy(wb, async () => { await load(Infinity); draw(); });
  if (eb) eb.onclick = () => big ? fvBig(d.size, "file", () => fvDown(f), true) : busy(eb, async () => { await load(Infinity); if (xl) { const x = await ask({ limit: 1, edit: 1 }); if (x.sha !== d.sha) throw new Error("The file was changed on the server. Close it and open it again."); T.nodel = x.nodelete; } T.edit = true; draw(); });
  bar.onclick = async e => {
    const b = e.target.closest("[data-a]"), a = b && b.dataset.a; if (!a) return;
    if (a === "add") { const r = { add: true, c: d.header.map(() => ""), o: d.header.map(() => "") }; T.R.push(r); T.undo.push({ r, gone: true }); draw(); box.scrollTop = box.scrollHeight; body(); open(T.view.indexOf(r), 0); }
    if (a === "undo") { const u = T.undo.pop(); if (!u) return; if (u.gone) T.R.splice(T.R.indexOf(u.r), 1); else Object.assign(u.r, { c: u.c, del: u.del }); draw(); }
    if (a === "stop") { if (G.dirty() && await fvDrop(sum()) !== "go") return; again(); }
    if (a === "save") {
      if (await fvAsk(f, sum(), d.note) !== "go") return; b.disabled = true;
      try { const r = await post(xl ? "/api/explorer/sheet" : "/api/explorer/csv", { id: f.id, sha: d.sha, ...(xl ? { sheet: d.sheet } : {}), changed: T.R.filter(changed).map(x => [x.n, x.c]), deleted: T.R.filter(x => x.del && !x.add).map(x => x.n), added: T.R.filter(x => x.add && !x.del).map(x => x.c) }); G.dirty = null; fvSaved(f, r); await again(); }
      catch (x) { tools(); fvFail(x); }
    }
  };
  let tm; qb.oninput = () => { if (d.big) return; clearTimeout(tm); tm = setTimeout(() => { if (ed) ed(true); T.q = qb.value.trim(); box.scrollTop = 0; draw(); }, 250); };
  qb.onkeydown = e => { if (e.key === "Enter" && d.big) busy(wb, async () => { info.textContent = "Searching…"; T.bq = qb.value.trim(); T.R = []; T.next = [0, 0]; await load(LOAD); box.scrollTop = 0; draw(); }); };
  el.querySelectorAll("[data-sh]").forEach(b => b.onclick = async () => { if (b.dataset.sh === f.sheet || G.dirty && G.dirty() && await fvDrop(sum()) !== "go") return; f.sheet = b.dataset.sh; fvGrid(el, f, G); });
  draw(); if (keep && keep.y) { box.scrollTop = keep.y; body(); }
}

/* ---- Markdown preview. Own small renderer: all text is escaped first, HTML inside a file is shown as text and never run ---- */
function mdInline(src) {
  const keep = [], put = h => `\u0000${keep.push(h) - 1}\u0000`, un = s => s.replace(/\u0000(\d+)\u0000/g, (m, i) => un(keep[i]));
  const link = (text, url) => /^(https?:\/\/|mailto:)/i.test(url) ? put(`<a href="${esc(url)}" target="_blank" rel="noopener noreferrer">${text}</a>`)
    : /^[a-z][a-z0-9+.-]*:/i.test(url) ? text : put(`<a href="#files" data-md="${esc(url)}">${text}</a>`);
  const marks = s => s.replace(/\*\*(\S(?:[\s\S]*?\S)??)\*\*/g, "<strong>$1</strong>").replace(/(^|[^\w])__(\S(?:[\s\S]*?\S)??)__(?!\w)/g, "$1<strong>$2</strong>")
    .replace(/\*([^\s*](?:[^*]*[^\s*])?)\*/g, "<em>$1</em>").replace(/(^|[^\w])_([^\s_](?:[^_]*[^\s_])?)_(?!\w)/g, "$1<em>$2</em>").replace(/~~(\S(?:[\s\S]*?\S)??)~~/g, "<del>$1</del>");
  let s = src.replace(/\u0000/g, "").replace(/\\([\\`*_{}[\]()#+\-.!|<>~])|(`+)([\s\S]*?[^`])\2(?!`)/g, (m, c, t, code) => put(c ? esc(c) : `<code>${esc(code.replace(/\n/g, " ").replace(/^ (.*\S.*) $/, "$1"))}</code>`));
  s = s.replace(/!\[([^\]]*)\]\([^)]*\)/g, (m, a) => put(`<span class="mut">[image${a ? ": " + esc(a) : ""}]</span>`))
    .replace(/\[((?:[^[\]]|\[[^[\]]*\])+)\]\(\s*<?([^\s()<>]*(?:\([^\s()]*\)[^\s()<>]*)*)>?(?:\s+(?:"[^"]*"|'[^']*'))?\s*\)/g, (m, t, u) => link(marks(esc(t)), u.replace(/\u0000\d+\u0000/g, "")))
    .replace(/<(https?:\/\/[^\s<>]+)>/gi, (m, u) => link(esc(u), u)).replace(/https?:\/\/[^\s<>()\u0000]*[^\s<>()\u0000.,;:!?'"*_]/gi, u => link(esc(u), u))
    .replace(/<br\s*\/?>/gi, () => put("<br>")).replace(/( {2,}|\\)\n/g, () => put("<br>") + "\n");
  return un(marks(esc(s)));
}
const MDL = /^(\s*)([-*+]|\d{1,9}[.)])(\s+)(.*)$/, MDF = /^ {0,3}(`{3,}|~{3,})([^`]*)$/, MDHR = /^ {0,3}([-*_])(?:\s*\1){2,}\s*$/, MDH = /^ {0,3}(#{1,6})(?:\s+(.*?))?(?:\s+#+)?\s*$/;
const mdSep = l => l !== undefined && l.includes("|") && /^\s*\|?\s*:?-+:?\s*(\|\s*:?-+:?\s*)*\|?\s*$/.test(l), mdInd = l => l.replace(/\t/g, "    ").search(/\S/);
const mdCells = l => { const c = l.trim().replace(/^\|/, "").replace(/\\\|/g, "\u0001").replace(/\|$/, "").split("|"); return c.map(x => x.replace(/\u0001/g, "|").trim()); };
function mdBlocks(L, heads, tight) {
  const out = [], code = t => out.push(`<div class="mdc"><button class="btn g" data-cp title="Copy" aria-label="Copy">⧉ Copy</button><pre><code>${esc(t)}</code></pre></div>`);
  const head = (n, t) => { const h = mdInline(t); heads.push({ n, h }); out.push(`<h${n} data-h="${heads.length - 1}">${h}</h${n}>`); };
  let i = 0;
  const starts = k => MDF.test(L[k]) || MDH.test(L[k]) || MDHR.test(L[k]) || /^ {0,3}>/.test(L[k]) || (MDL.test(L[k]) && !/^\s*\d+[.)]/.test(L[k]) || /^\s*1[.)]\s/.test(L[k])) || (L[k].includes("|") && mdSep(L[k + 1]));
  while (i < L.length) {
    const l = L[i]; let m;
    if (!l.trim()) { i++; continue; }
    if ((m = l.match(MDF))) {
      const ind = mdInd(l), end = new RegExp(`^ {0,3}\\${m[1][0]}{${m[1].length},}\\s*$`), t = []; i++;
      while (i < L.length && !end.test(L[i])) t.push(L[i++].replace(new RegExp(`^ {0,${ind}}`), ""));
      i++; code(t.join("\n")); continue;
    }
    if (/^( {4}|\t)/.test(l)) { const t = []; while (i < L.length && (/^( {4}|\t)/.test(L[i]) || !L[i].trim())) t.push(L[i++].replace(/^( {4}|\t)/, "")); code(t.join("\n").replace(/\s+$/, "")); continue; }
    if ((m = l.match(MDH))) { head(m[1].length, m[2] || ""); i++; continue; }
    if (MDHR.test(l)) { out.push("<hr>"); i++; continue; }
    if (/^ {0,3}>/.test(l)) { const t = []; while (i < L.length && L[i].trim() && (/^ {0,3}>/.test(L[i]) || !starts(i))) t.push(L[i++].replace(/^ {0,3}> ?/, "")); out.push(`<blockquote>${mdBlocks(t, heads)}</blockquote>`); continue; }
    if (l.includes("|") && mdSep(L[i + 1])) {
      const H = mdCells(l), al = mdCells(L[i + 1]).map(c => /^:-+:$/.test(c) ? "center" : /-:$/.test(c) ? "right" : ""), row = (c, t) => `<tr>${H.map((_, k) => `<${t}${al[k] ? ` style="text-align:${al[k]}"` : ""}>${mdInline(c[k] || "")}</${t}>`).join("")}</tr>`, b = []; i += 2;
      while (i < L.length && L[i].includes("|")) b.push(row(mdCells(L[i++]), "td"));
      out.push(`<div class="mdt"><table>${row(H, "th")}${b.join("")}</table></div>`); continue;
    }
    if ((m = l.match(MDL))) {
      const base = mdInd(l), num = /\d/.test(m[2]), same = x => { const y = x.match(MDL); return y && mdInd(x) < base + 2 && /\d/.test(y[2]) === num && (num || y[2] === m[2]) && !MDHR.test(x) ? y : null; }, items = []; let loose = false, y;
      while (i < L.length && (y = same(L[i]))) {
        const w = y[1].length + y[2].length + Math.min(y[3].length, 4), t = [y[4]]; i++;
        while (i < L.length) {
          if (!L[i].trim()) { let k = i; while (k < L.length && !L[k].trim()) k++; if (k < L.length && mdInd(L[k]) >= base + 2) { t.push(""); if (!MDL.test(L[k])) loose = true; i = k; continue; } if (k < L.length && same(L[k])) { loose = true; i = k; } break; }
          const ind = mdInd(L[i]);
          if (ind >= base + 2) t.push(L[i].replace(/\t/g, "    ").slice(Math.min(ind, w)));
          else if (!starts(i) && t[t.length - 1] !== "" && !MDL.test(L[i])) t.push(L[i].trim());
          else break;
          i++;
        }
        items.push(t);
      }
      out.push(`<${num ? `ol start="${parseInt(m[2], 10)}"` : "ul"}>${items.map(t => { const x = t[0].match(/^\[([ xX])\]\s+/); if (x) t[0] = t[0].slice(x[0].length); return `<li${x ? ' class="tk"' : ""}>${x ? (x[1] === " " ? "☐ " : "☑ ") : ""}${mdBlocks(t, heads, !loose)}</li>`; }).join("")}</${num ? "ol" : "ul"}>`); continue;
    }
    const t = [l.trimStart()]; i++; let hd = 0;
    while (i < L.length && L[i].trim()) { if (/^ {0,3}=+\s*$/.test(L[i])) hd = 1; else if (/^ {0,3}-+\s*$/.test(L[i])) hd = 2; if (hd) { i++; break; } if (starts(i)) break; t.push(L[i++].trimStart()); }
    if (hd) head(hd, t.join(" ")); else out.push(tight ? mdInline(t.join("\n")) : `<p>${mdInline(t.join("\n"))}</p>`);
  }
  return out.join("\n");
}
const mdSlug = t => t.trim().toLowerCase().replace(/[^\p{L}\p{N}\s_-]/gu, "").replace(/\s/g, "-");
const MD_MAX = 3000000;
async function mountMd(el, f, anchor) {
  el.innerHTML = '<span class="mut">Loading…</span>';
  let text = "", at = 0, size = 1;
  while (at < size) { const r = await api("/api/file?" + new URLSearchParams({ id: f.id, start: at, exact: 1 })); if (r.error) { el.innerHTML = err(r); return; } size = r.size; if (size > MD_MAX) { el.innerHTML = `<div class="mut">This file is too large for the preview (${bytes(size)}). Use Text.</div>`; return; } if (r.end <= at) break; text += r.text; at = r.end; }
  const heads = [], html = mdBlocks(text.replace(/^\ufeff/, "").replace(/\r\n?/g, "\n").split("\n"), heads), seen = {};
  el.innerHTML = `<div class="mdw"><nav class="mdn" aria-label="Contents"></nav><div class="md" tabindex="0">${html || '<span class="mut">This file is empty.</span>'}</div></div>`;
  const box = $(".md", el), nav = $(".mdn", el), at2 = {};
  box.querySelectorAll("[data-h]").forEach(h => { let s = mdSlug(h.textContent); const k = seen[s] = (seen[s] ?? -1) + 1; if (k) s += "-" + k; at2[s] = h; h.dataset.s = s; });
  const show = s => { const h = at2[s] || at2[mdSlug(s)]; if (h) box.scrollTop += h.getBoundingClientRect().top - box.getBoundingClientRect().top - 8; return !!h; };
  const toc = [...box.querySelectorAll("h1,h2,h3")].filter(h => h.dataset.s !== undefined);
  if (toc.length > 3) { nav.innerHTML = `<div class="fh">Contents</div>` + toc.map(h => `<a href="#files" data-s="${esc(h.dataset.s)}" class="l${h.tagName[1]}">${esc(h.textContent)}</a>`).join(""); nav.querySelectorAll("a").forEach(a => a.onclick = e => { e.preventDefault(); show(a.dataset.s); }); } else nav.remove();
  box.querySelectorAll("[data-cp]").forEach(b => b.onclick = () => copyText($("code", b.parentElement).textContent).then(() => toast("Copied")));
  box.addEventListener("click", e => {
    const a = e.target.closest("[data-md]"); if (!a) return; e.preventDefault();
    let u = a.dataset.md, h = ""; const i = u.indexOf("#"); if (i >= 0) { h = u.slice(i + 1); u = u.slice(0, i); }
    try { u = decodeURIComponent(u); h = decodeURIComponent(h); } catch (x) { /* a % that is not an escape */ }
    if (!u) { if (!show(h)) toast("This heading was not found"); return; }
    const p = []; for (const x of (u.startsWith("/") ? u : `${f.track}/${f.name}`.split("/").slice(0, -1).join("/") + "/" + u).split("/")) { if (x === "..") p.pop(); else if (x && x !== ".") p.push(x); }
    const path = p.join("/"), root = Object.entries(XP.roots || {}).find(([, r]) => path.startsWith(r + "/"));
    if (!root) { toast(`${path || u} is not in the File Explorer`, true); return; }
    const rel = path.slice(root[1].length + 1), n = rel.split("/").pop();
    if (!/\.\w+$/.test(n)) { toast(`${path} is a folder`, true); return; }
    openFile({ sel: { id: `${root[0]}:${rel}`, name: n, track: path.split("/").slice(0, -1).join("/"), kind: /\.xlsx$/i.test(n) ? "sheet" : "text" }, sheet: "", off: 0, anchor: h });
  });
  if (anchor) show(anchor);
}

/* ---- File Explorer (Admin): folder tree on the left, the selected folder on the right; delete moves to the trash ---- */
const XP = { dir: "", q: "", page: 1, sel: new Map(), last: "", sort: "name", view: localStorage.getItem("sweep.xpview") || "cards" }, XPN = 200;
const xpWhen = t => t ? new Date((t + 19800) * 1000).toISOString().replace("T", " ").slice(0, 16) : "—", xpN = (n, w) => `${fmt(n)} ${w}${n === 1 ? "" : "s"}`;
const xpGo = d => { XP.dir = d; XP.q = ""; XP.page = 1; XP.sel.clear(); render(); };
function xpBox(title, body, buttons) {                        // dialog; the answer is the key of the button, or "" for Escape
  return new Promise(done => {
    const m = document.createElement("div"); m.className = "modal";
    m.innerHTML = `<div class="card" style="width:min(560px,94vw)"><h3><span style="overflow-wrap:anywhere">${esc(title)}</span></h3>${body}<div style="margin-top:16px;display:flex;gap:8px;justify-content:flex-end">${buttons.map(([k, t, c]) => `<button class="btn ${c || ""}" data-k="${k}">${esc(t)}</button>`).join("")}</div></div>`;
    const end = k => { m.remove(); document.removeEventListener("keydown", key); done(k); }, key = e => { if (e.key === "Escape") end(""); };
    document.addEventListener("keydown", key); document.body.appendChild(m);
    m.querySelectorAll("[data-k]").forEach(b => b.onclick = () => end(b.dataset.k)); m.querySelector("[data-k]").focus();
  });
}
const xpNames = (l, max) => `<div class="xl mono">${l.slice(0, max || 200).map(x => `<div>${x}</div>`).join("")}${l.length > (max || 200) ? `<div class="mut">… and ${fmt(l.length - (max || 200))} more</div>` : ""}</div>`;
const xpErrors = (title, l) => xpBox(title, xpNames(l.map(e => `${esc(e.name || e.path)} <span class="err">${esc(e.why)}</span>`)), [["", "Close", "g"]]);
async function xpDo(path, ids, word) {
  try { const r = await post("/api/explorer/" + path, { ids }); XP.sel.clear(); if (r.done) toast(`${word} ${xpN(r.done, "item")}`); await render(); if (r.errors.length) xpErrors(`${xpN(r.errors.length, "item")} not done`, r.errors); }
  catch (e) { toast(e.message, true); }
}
const xpSum = l => { const d = l.filter(x => x.isdir), f = l.length - d.length, all = f + d.reduce((a, x) => a + x.files, 0); return { d: d.length, f, all, size: l.reduce((a, x) => a + (x.size || 0), 0), txt: [d.length ? xpN(d.length, "folder") : "", f ? xpN(f, "file") : ""].filter(Boolean).join(", ") }; };
const BIN = '<svg class="bin" viewBox="0 0 24 24" aria-hidden="true"><path d="M4 7h16M9.5 7V4.5h5V7M6 7l1 13h10l1-13M10 11v5.5M14 11v5.5"/></svg>';
async function xpDelete(items) {
  const s = xpSum(items), keep = items.filter(x => x.keep);
  const k = await xpBox(`Delete ${items.length === 1 ? items[0].name : s.txt}?`, xpNames(items.map(x => `${x.isdir ? "📁 " : "📄 "}${esc(x.name)}${x.isdir ? ` <span class="mut">${xpN(x.files, "file")}</span>` : ""}`))
    + `<p style="margin-top:12px"><b>${xpN(s.all, "file")} · ${bytes(s.size)}</b> will move to the Trash. You can restore them from there.</p>` + (keep.length ? `<p class="mut" style="margin-top:6px">SWEEP needs ${esc(keep.map(x => x.name).join(", "))}: the files go to the Trash, the empty folder stays.</p>` : ""), [["", "Cancel", "g"], ["go", "Delete", "d"]]);
  if (k) xpDo("delete", items.map(x => x.id), "Moved to the Trash:");
}
async function xpDownload(items) {
  if (items.length === 1 && !items[0].isdir) { location.href = "/api/files/download?id=" + encodeURIComponent(items[0].id); return; }
  try { const r = await post("/api/explorer/zip", { ids: items.map(x => x.id) }); toast(`Downloading ${xpN(r.files, "file")} as one zip`); location.href = "/api/explorer/download?token=" + r.token; } catch (e) { toast(e.message, true); }
}
async function xpDropped(dt) {                                // files and folders dropped on the page
  const out = [], walk = async (en, pre) => {
    if (en.isFile) { const f = await new Promise((ok, no) => en.file(ok, no)); out.push({ file: f, path: pre + f.name }); return; }
    const rd = en.createReader(); for (;;) { const l = await new Promise((ok, no) => rd.readEntries(ok, no)); if (!l.length) break; for (const x of l) await walk(x, pre + en.name + "/"); }
  };
  const ens = [...dt.items].map(i => i.webkitGetAsEntry && i.webkitGetAsEntry()).filter(Boolean);
  if (!ens.length) return [...dt.files].map(f => ({ file: f, path: f.name }));
  for (const e of ens) await walk(e, "");
  return out;
}
let XPUP = false;
async function xpUpload(list, dir, d) {
  if (XPUP || !list.length) return;
  XPUP = true;
  try {
    const c = await post("/api/explorer/check", { dir, files: list.map(x => ({ path: x.path, size: x.file.size })) });
    const why = new Map(c.refused.map(r => [r.path, r.why])), exists = new Set(c.exists); let mode = "";
    if (c.exists.length) {
      mode = await xpBox(`${xpN(c.exists.length, "file")} already exist${c.exists.length === 1 ? "s" : ""}`, xpNames(c.exists.map(esc)) + '<p class="mut" style="margin-top:12px">Replaced files move to the Trash.</p>', [["", "Cancel", "g"], ["skip", "Skip existing", "g"], ["replace", c.exists.length === 1 ? "Replace" : "Replace all"]]);
      if (!mode) return;
    }
    const jobs = list.map(x => ({ ...x, state: why.has(x.path) ? "refused" : mode === "skip" && exists.has(x.path) ? "skipped" : "waiting", why: why.get(x.path) || "", pc: 0 }));
    const m = document.createElement("div"); m.className = "modal"; let xhr = null, stop = false;
    m.innerHTML = `<div class="card" style="width:min(720px,94vw)"><h3><span>Upload to ${esc(d.path)}</span></h3><div class="mut" data-sum style="margin-bottom:10px"></div><div class="xl" style="max-height:52vh">${jobs.map((j, i) => `<div class="xu" data-i="${i}"><span class="mono" title="${esc(j.path)}">${esc(j.path)}</span><span class="mut n">${bytes(j.file.size)}</span><span class="xs"></span></div>`).join("")}</div><div style="margin-top:16px;text-align:right"><button class="btn g" data-x>Cancel</button></div></div>`;
    document.body.appendChild(m);
    const draw = i => { const j = jobs[i]; m.querySelector(`[data-i="${i}"] .xs`).innerHTML = j.state === "sending" ? `<div class="bar"><b style="width:${j.pc}%"></b></div>` : pill(j.state, { done: "ok", replaced: "ok", failed: "err", refused: "err", skipped: "warn" }[j.state]) + (j.why ? `<div class="err" style="font-size:12px">${esc(j.why)}</div>` : "");
      const n = s => jobs.filter(x => s.includes(x.state)).length; m.querySelector("[data-sum]").textContent = `${n(["done", "replaced"])} of ${jobs.length} uploaded` + (n(["skipped"]) ? ` · ${n(["skipped"])} skipped` : "") + (n(["failed", "refused"]) ? ` · ${n(["failed", "refused"])} not uploaded` : ""); };
    jobs.forEach((_, i) => draw(i));
    const leave = e => { e.preventDefault(); e.returnValue = ""; }; window.addEventListener("beforeunload", leave);
    const x = m.querySelector("[data-x]"); x.onclick = () => { stop = true; if (xhr) xhr.abort(); };
    for (let i = 0; i < jobs.length; i++) {
      const j = jobs[i]; if (j.state !== "waiting") continue;
      if (stop) { j.state = "skipped"; draw(i); continue; }
      j.state = "sending"; draw(i); m.querySelector(`[data-i="${i}"]`).scrollIntoView({ block: "nearest" });
      await new Promise(end => {
        xhr = new XMLHttpRequest(); xhr.open("POST", "/api/explorer/upload?" + new URLSearchParams({ dir, path: j.path, replace: mode === "replace" ? 1 : 0 }));
        xhr.setRequestHeader("X-Requested-With", "sweep-ui"); xhr.setRequestHeader("X-Sweep-Active", "1"); xhr.setRequestHeader("Content-Type", "application/octet-stream");
        xhr.upload.onprogress = e => { if (e.lengthComputable) { j.pc = Math.round(100 * e.loaded / e.total); const b = m.querySelector(`[data-i="${i}"] .bar>b`); if (b) b.style.width = j.pc + "%"; } };
        xhr.onloadend = () => { let r = {}; try { r = JSON.parse(xhr.responseText); } catch (e) { /* no answer */ } if (xhr.status === 200) j.state = r.replaced ? "replaced" : "done"; else { j.state = "failed"; j.why = stop ? "cancelled" : r.detail || "the connection was lost"; } end(); };
        xhr.send(j.file);
      });
      draw(i);
    }
    window.removeEventListener("beforeunload", leave); xhr = null;
    x.textContent = "Close"; x.onclick = () => m.remove(); x.focus(); await render();
  } catch (e) { toast(e.message, true); } finally { XPUP = false; }
}
/* ---- File Explorer: a start page with the main folders, then the files as cards or as a list ---- */
const FXC = { sql: ["--p2", "SQL"], csv: ["--p1", "CSV"], tsv: ["--p1", "TSV"], xlsx: ["--p1", "XLS"], md: ["--a", "MD"], py: ["--p3", "PY"], cpy: ["--b", "CPY"], cbl: ["--b", "CBL"], cob: ["--b", "COB"], json: ["--mut", "{ }"], log: ["--mut", "LOG"], txt: ["--mut", "TXT"], gz: ["--mut", "GZ"], html: ["--mut", "HTM"], yaml: ["--mut", "YML"], yml: ["--mut", "YML"] };
const fdI = (s, c = "--p3") => `<svg width="${s}" height="${Math.round(s * .82)}" viewBox="0 0 44 36" aria-hidden="true" style="flex:none"><path d="M2 6a4 4 0 014-4h10l5 5h17a4 4 0 014 4v19a4 4 0 01-4 4H6a4 4 0 01-4-4z" fill="var(${c})" opacity=".32"/><path d="M2 13h40v17a4 4 0 01-4 4H6a4 4 0 01-4-4z" fill="var(${c})" opacity=".85"/></svg>`;
const fiI = (n, s = 46) => { const x = /\.([a-z0-9]+)$/i.exec(n), [c, t] = FXC[x ? x[1].toLowerCase() : ""] || ["--mut", x ? x[1].slice(0, 4).toUpperCase() : "FILE"]; return `<svg width="${Math.round(s * .82)}" height="${s}" viewBox="0 0 36 44" aria-hidden="true" style="flex:none"><path d="M6 2h19l9 9v27a4 4 0 01-4 4H6a4 4 0 01-4-4V6a4 4 0 014-4z" fill="var(--card2)" stroke="var(--line)" stroke-width="1.5"/><rect x="0" y="22" width="31" height="14" rx="3" fill="var(${c})"/><text x="15.5" y="32.5" text-anchor="middle" font-size="9.5" font-weight="700" style="fill:#fff">${esc(t)}</text></svg>`; };
const HOME = { "x-oracle-in": ["Oracle inputs", "the SQL dump", "--p2"], "x-oracle-out": ["Oracle outputs", "written by the steps", "--p2"], "x-vsam-in": ["VSAM inputs", "mapping, copybooks", "--b"], "x-vsam-out": ["VSAM outputs", "written by the steps", "--b"], "x-layers": ["Manifest", "table and object lists", "--a"], "x-fe": ["FE DDL", "FE SQL files", "--p1"], "x-models": ["Data models", "scripts and config", "--p3"], "x-docs": ["Docs", "read only", "--mut"] };
const xpHome = id => HOME[String(id).split(":")[0]] || [String(id).split(":")[0], "", "--mut"], xpNat = (a, b) => String(a).localeCompare(String(b), undefined, { numeric: true, sensitivity: "base" });
const XPS = { name: ["name", (a, b) => xpNat(a.name, b.name)], new: ["newest first", (a, b) => b.mtime - a.mtime], size: ["largest first", (a, b) => b.size - a.size] };
function xpMenu(at, items) {                                  // the menu of one file: [[text, what to do, disabled]]
  const m = document.createElement("div"), r = at.getBoundingClientRect(); m.className = "xmn"; m.setAttribute("role", "menu"); m.innerHTML = items.map(([t, , off], i) => `<button role="menuitem" data-i="${i}" ${off ? `disabled title="${esc(off)}"` : ""}>${t}</button>`).join(""); document.body.appendChild(m);
  m.style.left = Math.max(8, Math.min(r.right - m.offsetWidth, innerWidth - m.offsetWidth - 8)) + "px"; m.style.top = (r.bottom + m.offsetHeight + 8 > innerHeight ? r.top - m.offsetHeight - 4 : r.bottom + 4) + "px";
  const end = back => { m.remove(); document.removeEventListener("mousedown", out, true); document.removeEventListener("keydown", key, true); window.removeEventListener("scroll", gone, true); if (back) at.focus(); }, gone = () => end(), out = e => { if (!m.contains(e.target)) end(); };
  const key = e => { const l = [...m.querySelectorAll("button:not(:disabled)")], i = l.indexOf(document.activeElement); if (e.key === "Escape") { e.stopPropagation(); end(true); } else if (e.key === "ArrowDown" || e.key === "ArrowUp") { e.preventDefault(); l[(i + (e.key === "ArrowDown" ? 1 : l.length - 1)) % l.length].focus(); } };
  document.addEventListener("mousedown", out, true); document.addEventListener("keydown", key, true); window.addEventListener("scroll", gone, true); m.querySelectorAll("button").forEach(b => b.onclick = () => { end(); items[+b.dataset.i][1](); }); (m.querySelector("button:not(:disabled)") || m).focus();
}
V.files = async () => {
  const home = !XP.dir, trash = XP.dir === "trash", find = home && !!XP.q, [t, d] = await Promise.all([api("/api/explorer/tree"), trash ? api("/api/explorer/trash") : home && !find ? { dirs: [], files: [], readonly: true } : api("/api/explorer/list?" + new URLSearchParams({ dir: home ? "*" : XP.dir, q: XP.q }))]);
  XP.roots = t.roots; const ro = !!d.readonly || home, cards = XP.view !== "list" && !trash, roots = t.groups.flatMap(g => g.roots).sort((a, b) => xpNat(xpHome(a.id)[0], xpHome(b.id)[0]));
  const busy = t.busy.length > 0, lock = busy ? 'disabled title="Files cannot be changed while a job is running"' : "", srt = (XPS[XP.sort] || XPS.name)[1];
  let all = trash ? d.items.map(x => ({ ...x, isdir: x.dir, mtime: x.time })) : d.dirs.map(x => ({ ...x, isdir: true })).sort(srt).concat([...d.files].sort(srt));
  if (trash && XP.q) all = all.filter(x => (x.name + " " + x.from).toLowerCase().includes(XP.q.toLowerCase()));
  const ids = new Map(all.map(x => [x.id, x])); [...XP.sel.keys()].forEach(k => { if (ids.has(k)) XP.sel.set(k, ids.get(k)); else XP.sel.delete(k); });
  const pages = Math.max(1, Math.ceil(all.length / XPN)); XP.page = Math.min(XP.page, pages); const rows = all.slice((XP.page - 1) * XPN, XP.page * XPN), isRo = x => x.readonly === undefined ? !!d.readonly : x.readonly;
  after(() => {
    document.querySelectorAll("#view [data-dir]").forEach(n => n.onclick = e => { if (e.target.closest("[data-ck],[data-mn]")) return; e.preventDefault(); xpGo(n.dataset.dir); });
    let tm; const box = $("#xp-q"); box.oninput = () => { clearTimeout(tm); tm = setTimeout(async () => { if (!box.isConnected) return; XP.q = box.value.trim(); XP.page = 1; XP.sel.clear(); await render(); const i = $("#xp-q"); if (i) { i.focus(); i.setSelectionRange(i.value.length, i.value.length); } }, 400); };
    const card = $("#xp-card"); if (!card) return;
    const picked = () => [...XP.sel.values()];
    const bar = () => {
      const l = picked(), s = xpSum(l), b = $("#xp-bar"); b.hidden = !l.length; const a = $("#xp-all"); if (a) { a.checked = !!all.length && l.length === all.length; a.indeterminate = !!l.length && l.length < all.length; }
      b.innerHTML = l.length ? `<b>${s.txt}</b><span class="mut">${s.d ? xpN(s.all, "file") + " in total · " : ""}${bytes(s.size)}</span><span style="flex:1"></span>` + (trash ? `<button class="btn" data-b="restore" ${lock}>↩ Restore</button><button class="btn d" data-b="purge">Delete for good</button>` : `<button class="btn g" data-b="dl">⬇ Download${l.length > 1 || s.d ? " as zip" : ""}</button>${l.some(isRo) ? "" : `<button class="btn d" data-b="del" ${lock}>${BIN} Delete</button>`}`) + '<button class="btn g" data-b="clear">Clear</button>' : "";
      const on = (k, f) => { const e = b.querySelector(`[data-b="${k}"]`); if (e) e.onclick = f; };
      on("dl", () => xpDownload(picked())); on("del", () => xpDelete(picked())); on("restore", () => xpDo("restore", l.map(x => x.id), "Restored")); on("purge", () => purge(picked()));
      on("clear", () => { XP.sel.clear(); marks(); });
    };
    const marks = () => { card.querySelectorAll("[data-ck]").forEach(c => { c.checked = XP.sel.has(c.dataset.ck); c.closest(".xpi").classList.toggle("sel", c.checked); }); bar(); };
    const purge = async l => { const s = xpSum(l); if (await xpBox(l.length === all.length && !XP.q ? "Empty the Trash?" : `Delete ${xpN(l.length, "item")} for good?`, xpNames(l.map(x => `${x.isdir ? "📁 " : "📄 "}${esc(x.name)}`)) + `<p style="margin-top:12px"><b>${xpN(s.all, "file")} · ${bytes(s.size)}</b> will be deleted for good. This cannot be undone.</p>`, [["", "Cancel", "g"], ["go", "Delete for good", "d"]])) xpDo("purge", l.map(x => x.id), "Deleted for good:"); };
    marks();
    card.querySelectorAll("[data-ck]").forEach((c, i, l) => c.onclick = e => {
      e.stopPropagation(); const at = [...l].findIndex(x => x.dataset.ck === XP.last), r = e.shiftKey && at >= 0 ? [...l].slice(Math.min(at, i), Math.max(at, i) + 1) : [c];      // Shift + click = a range
      r.forEach(x => { if (c.checked) XP.sel.set(x.dataset.ck, ids.get(x.dataset.ck)); else XP.sel.delete(x.dataset.ck); }); XP.last = c.dataset.ck; marks();
    });
    if ($("#xp-all")) $("#xp-all").onclick = e => { XP.sel.clear(); if (e.target.checked) all.forEach(x => XP.sel.set(x.id, x)); marks(); };
    const open = f => { if (f.isdir) xpGo(f.id); else if (f.kind) openFile({ sel: { ...f, track: f.root || d.path }, sheet: "", off: 0 }); else toast("This file type cannot be shown here. Download it instead."); };
    card.querySelectorAll("[data-open]").forEach(n => { n.onclick = e => { if (e.target.closest("[data-ck],[data-mn]")) return; e.preventDefault(); open(ids.get(n.dataset.open)); }; });
    card.querySelectorAll(".fc").forEach(n => n.onkeydown = e => { if (e.target === n && e.key === "Enter") { e.preventDefault(); open(ids.get(n.dataset.open || n.dataset.dir)); } });
    card.querySelectorAll("[data-mn]").forEach(n => n.onclick = e => { e.stopPropagation(); const x = ids.get(n.dataset.mn), no = busy ? "Files cannot be changed while a job is running" : ""; xpMenu(n, trash ? [["↩ Restore", () => xpDo("restore", [x.id], "Restored"), no], [`${BIN} Delete for good`, () => purge([x])]] : [[x.isdir ? "Open" : "Open", () => open(x)], [`⬇ Download${x.isdir ? " as zip" : ""}`, () => xpDownload([x])]].concat(isRo(x) ? [] : [[`${BIN} Delete`, () => xpDelete([x]), no]])); });
    if ($("#xp-empty")) $("#xp-empty").onclick = () => purge(all);
    if ($("#xp-prev")) { $("#xp-prev").onclick = () => { if (XP.page > 1) { XP.page--; render(); } }; $("#xp-next").onclick = () => { if (XP.page < pages) { XP.page++; render(); } }; }
    card.querySelectorAll("[data-vw]").forEach(b => b.onclick = () => { XP.view = b.dataset.vw; localStorage.setItem("sweep.xpview", XP.view); render(); }); if ($("#xp-s")) $("#xp-s").onchange = e => { XP.sort = e.target.value; XP.page = 1; render(); };
    if (trash || ro) return;
    const um = on => { const x = $("#xp-um"); if (!x) return; x.hidden = !on; $("#xp-ub").setAttribute("aria-expanded", on); if (on) $("#xp-up").focus(); };
    $("#xp-ub").onclick = e => { e.stopPropagation(); um($("#xp-um").hidden); }; card.addEventListener("click", e => { if (!e.target.closest(".xum")) um(false); }); $("#xp-um").onkeydown = e => { if (e.key === "Escape") { um(false); $("#xp-ub").focus(); } };
    [["#xp-up", "#xp-f"], ["#xp-upd", "#xp-fd"]].forEach(([b, i]) => { $(b).onclick = () => { um(false); $(i).click(); }; $(i).onchange = e => { const l = [...e.target.files].map(f => ({ file: f, path: f.webkitRelativePath || f.name })); e.target.value = ""; xpUpload(l, XP.dir, d); }; });
    card.ondragover = e => { if (busy || ![...e.dataTransfer.types].includes("Files")) return; e.preventDefault(); card.classList.add("drop"); };
    card.ondragleave = e => { if (!card.contains(e.relatedTarget)) card.classList.remove("drop"); };
    card.ondrop = async e => { if (busy) return; e.preventDefault(); card.classList.remove("drop"); const dir = XP.dir; try { xpUpload(await xpDropped(e.dataTransfer), dir, d); } catch (x) { toast("The dropped files could not be read", true); } };
  });
  const n = x => xpN(x, "file"), search = ph => `<input id="xp-q" class="ts" placeholder="🔍 ${ph}…" value="${esc(XP.q)}" spellcheck="false">`, warn = busy ? `<div class="xw warn">⚠ ${esc(t.busy.slice(0, 3).join(", "))} running: files can be viewed and downloaded, but not changed until the job has finished.</div>` : "";
  if (home && !find) return `<div data-rc="files">${gbar(search("search"), "", `<span class="mut">${n(roots.reduce((a, r) => a + r.files, 0))} · ${bytes(roots.reduce((a, r) => a + r.size, 0))}</span>`)}</div>${warn}
   <div class="hg">${roots.map(r => { const [name, what, c] = xpHome(r.id); return `<button type="button" class="ht" data-dir="${esc(r.id)}"><div class="icn">${fdI(34, c)}</div><div style="min-width:0"><div class="hn">${esc(name)}</div><div class="hd">${esc(what)}</div><div class="hd"><b>${n(r.files)}</b> · ${bytes(r.size)}</div></div></button>`; }).join("")}
    <button type="button" class="ht" data-dir="trash" style="border-style:dashed"><div class="icn">${svgI('<path d="M4 7h16M9 7V4h6v3M6 7l1 13h10l1-13M10 11v6M14 11v6"/>', 26)}</div><div><div class="hn">Trash</div><div class="hd">restore or delete for good</div><div class="hd">${t.trash.items ? `<b>${xpN(t.trash.items, "item")}</b> · ${bytes(t.trash.size)}` : "empty"}</div></div></button></div>`;
  const root = XP.dir.split(":")[0] + ":", parts = home || trash ? [] : XP.dir.slice(root.length).split("/").filter(Boolean), sep = '<span class="mut">/</span>', here = trash ? "Trash" : find ? `Files with “${XP.q}”` : parts[parts.length - 1] || xpHome(root)[0];
  const crumbs = `<a href="#files" data-dir="">⌂ All folders</a>${sep}` + (trash || find || !parts.length ? "" : [xpHome(root)[0], ...parts.slice(0, -1)].map((p, i) => `<a href="#files" data-dir="${esc(root + parts.slice(0, i).join("/"))}">${esc(p)}</a>${sep}`).join("")) + `<b>${esc(here)}</b>`;
  const where = x => x.from.replace(/^([\w-]+):/, (m, k) => (t.roots[k] || k) + "/"), base = x => x.name.split("/").pop(), sub = x => [x.root].concat(x.name.split("/").slice(0, -1)).filter(Boolean).join("/"), col = xpHome(XP.dir)[2], ic = (x, s) => x.isdir ? fdI(s, trash ? "--mut" : col) : fiI(x.name, s);
  const ck = x => `<input type="checkbox" class="tick" data-ck="${esc(x.id)}" aria-label="Select ${esc(x.name)}">`, dots = x => `<button type="button" class="mor" data-mn="${esc(x.id)}" aria-label="Menu of ${esc(x.name)}" aria-haspopup="menu">⋯</button>`, link = x => x.isdir ? `data-dir="${esc(x.id)}"` : `data-open="${esc(x.id)}"`;
  const body = !all.length ? `<div class="mut" style="padding:18px 4px">${XP.q ? "Nothing found." : trash ? "The Trash is empty." : ro ? "This folder is empty." : "This folder is empty. Drop files here or use Upload."}</div>`
    : cards ? `<div class="gg">${rows.map(x => `<div class="fc xpi" ${link(x)} tabindex="0" title="${esc(sub(x) ? sub(x) + "/" + base(x) : x.name)}">${ck(x)}${dots(x)}<div class="pic">${ic(x, x.isdir ? 54 : 46)}</div><div class="fnm">${esc(base(x))}</div><div class="fin2">${XP.q ? esc(sub(x) || xpHome(root)[0]) : `${x.isdir ? n(x.files) : bytes(x.size)} · ${xpWhen(x.mtime).slice(0, 10)}`}</div></div>`).join("")}</div>`
    : `<table><tr><th class="xc"><input type="checkbox" class="tick" id="xp-all" title="Select all" aria-label="Select all"></th><th>Name</th>${trash ? "<th>Folder</th><th>Deleted by</th>" : ""}<th class="n">Size</th><th>${trash ? "Deleted" : "Modified"}</th><th></th></tr>`
      + rows.map(x => `<tr class="xpi"><td class="xc">${ck(x)}</td><td class="mono">${trash ? `<span class="xnm">${ic(x, 20)}${esc(x.name)}${x.why === "replaced" ? ' <span class="pill">replaced</span>' : ""}</span>` : `<a class="xa" href="#files" ${link(x)}><span class="xnm">${ic(x, 20)}<span>${XP.q && sub(x) ? `<span class="mut">${esc(sub(x))}/</span>` : ""}${esc(base(x))}</span></span></a>`}</td>${trash ? `<td class="mono">${esc(where(x).split("/").slice(0, -1).join("/"))}</td><td>${esc(x.user || "—")}</td>` : ""}<td class="n">${x.isdir ? n(x.files) + " · " : ""}${bytes(x.size)}</td><td class="mono">${xpWhen(x.mtime)}</td><td class="n">${dots(x)}</td></tr>`).join("") + "</table>";
  return `<div data-rc="files">${gbar(search("search"), `<div class="bc">${crumbs}</div>`, `${trash ? "" : `<select id="xp-s" title="Sort">${Object.entries(XPS).map(([k, x]) => `<option value="${k}" ${(XP.sort || "name") === k ? "selected" : ""}>Sort: ${x[0]}</option>`).join("")}</select>`}${pages > 1 ? `${gPage('id="xp-prev"', "", 'id="xp-next"', `page ${XP.page} of ${pages} · ${fmt(all.length)}${d.more ? "+" : ""}`)}` : ""}${trash ? `<button class="btn d" id="xp-empty" ${all.length ? "" : "disabled"}>Empty trash</button>` : `<span class="sw2" role="group" aria-label="View"><button class="${cards ? "on" : ""}" data-vw="cards">▦ Cards</button><button class="${cards ? "" : "on"}" data-vw="list">☰ List</button></span>`}${trash || ro ? "" : `<span class="xum"><button class="btn" id="xp-ub" aria-haspopup="true" aria-expanded="false" ${lock}>⬆ Upload ▾</button><div id="xp-um" hidden><button id="xp-up">📄 Files…</button><button id="xp-upd">📁 Folder…</button><small>or drop them on this page</small></div></span><input type="file" id="xp-f" multiple hidden><input type="file" id="xp-fd" webkitdirectory hidden>`}`)}<div class="card" id="xp-card" style="margin-top:16px">
  ${warn}${!trash && d.note ? `<div class="xw mut">ⓘ ${esc(d.note)}</div>` : ""}${d.more ? '<div class="xw mut">Only the first items are shown. Use the search to find the others.</div>' : ""}
  <div id="xp-bar" class="toolbar" hidden></div>${body}
  ${trash ? '<div class="mut" style="margin-top:12px;font-size:12px">Files stay here, and use disk space, until you delete them for good.</div>' : ro ? "" : `<div class="xdz">Drop files or folders here to upload<div style="font-size:12px;margin-top:4px">types: ${esc(d.types.join(" "))} · up to ${fmt(t.max_files)} files, ${bytes(t.max_file)} each</div></div>`}</div></div>`;
};

/* below the step cards: one line with the state of the chosen step, and what its last real run did (/api/step_run) */
const PLIO = { "oracle extract": ["the Oracle SQL dump in track_oracle/inputs", "the metadata lists: columns, keys, indexes, partitions"], "oracle inventory": ["the metadata of step 1 and the files in S3", "the file map: which file goes to which table"],
  "oracle gate": ["sample rows of the files in S3", "the type gate report"], "oracle gen-ddl": ["the metadata of step 1", "the scripts of the tables, partitions, keys, indexes and triggers"], "oracle apply-ddl": ["the table scripts of step 4", "schemas, tables and partitions in bronze"],
  "oracle load-data": ["the file map and the files in S3", "rows in the bronze tables, the load log, deltas and rejected rows"], "oracle load-obj": ["the key, index and trigger scripts of step 4", "keys, checks, indexes, foreign keys, triggers, views and sequences"], "oracle validate": ["the metadata of step 1, the load log and the bronze tables", "the validation report"],
  "vsam extract": ["the copybooks in track_vsam/inputs", "the fields, types and keys of the copybooks"], "vsam inventory": ["the files in S3 and the mapping sheet", "the load matrix: which file goes to which table"], "vsam type-gate": ["sample rows of the files in S3", "the column types and the type gate report"],
  "vsam gen-ddl": ["the copybook fields and the type gate", "the scripts of the tables and keys"], "vsam apply-ddl": ["the scripts of step 4", "schemas and tables in bronze"], "vsam load-obj": ["the planned keys of the load matrix", "primary keys in bronze"],
  "vsam load-data": ["the load matrix and the files in S3", "rows in the bronze tables, the load log, deltas and rejected rows"], "vsam validate": ["the load matrix, the load log and the bronze tables", "the validation report"] };
const whenT = s => { const t = String(s || "").replace("T", " "), d = t.slice(0, 10), h = t.slice(11, 16); return !t ? "" : d === istDay(0) ? "today " + h : d === istDay(1) ? "yesterday " + h : d.slice(5) + " " + h; };      // "today 10:02", "12-14 10:02"
async function plLast(track, step) {
  const ban = $("#pl-ban"), box = $("#pl-last"); if (!ban || !box) return; const mine = () => PL.track === track && PL.step === step && ban.isConnected;
  let x; try { x = await api("/api/step_run?" + new URLSearchParams({ track, step })); } catch (e) { x = { error: e.message }; } if (!mine()) return;
  const io = PLIO[`${track} ${step}`], ran = x.state && !x.error, st = { done: ["FINISHED", "ok"], failed: ["FAILED", "err"], stopped: ["STOPPED", "warn"], running: ["RUNNING", "run"] }[x.state];
  const paint = more => { const bad = ran && (x.numbers.find(n => n[0] === "Failed") || [])[1];
    ban.innerHTML = !ran || x.state === "done" ? "" : `<div class="bn ${st[1]}">${x.state === "running" ? `<b>This step is running</b> since ${esc(whenT(x.started_at))}${more || ""}.` : x.state === "stopped" ? `<b>The last run was stopped</b> ${esc(whenT(x.ended_at || x.started_at))}. The log says how far it came.` : `<b>The last run failed.</b> ${bad && bad !== "0" ? `${esc(bad)} failed. ` : ""}${x.why ? `First error: <span class="mono">${esc(x.why)}</span>` : "The log says why."}`}</div>`; };
  paint();
  box.innerHTML = `<div class="lrun ${io && (ran || x.error) ? "" : "one"}">${io ? `<div class="card"><h3>Reads and creates</h3><table><tr><td class="mut" style="width:80px">Reads</td><td>${esc(io[0])}</td></tr><tr><td class="mut">Creates</td><td>${esc(io[1])}</td></tr></table></div>` : ""}
    ${x.error ? `<div class="card">${errLine(x.error)}</div>` : !ran ? "" : `<div class="card"><h3>Last run <span class="acts">${pill(st[0], st[1])}${x.report ? '<button class="btn g" id="pl-xl" style="padding:4px 11px">⬇ Excel</button>' : ""}<button class="btn g" id="pl-lg" style="padding:4px 11px">Log</button></span></h3>
      ${x.numbers.length ? `<div class="fact">${x.numbers.map(([k, v]) => `<div><span>${esc(k)}</span><b class="${k === "Failed" && v !== "0" ? "err" : ""}">${esc(v)}</b></div>`).join("")}</div>` : `<span class="mut">${x.state === "running" ? "The numbers appear when the run has finished." : "This run wrote no summary. The log says what happened."}</span>`}
      <p class="mut" style="font-size:12.5px;margin-top:12px">${x.state === "running" ? "started" : st[0].toLowerCase()} ${esc(whenT(x.state === "running" ? x.started_at : x.ended_at || x.started_at))}${x.runtime ? " · " + esc(x.runtime) : ""}</p></div>`}</div>`;
  if ($("#pl-lg")) $("#pl-lg").onclick = () => jobsOpen({ label: `${track} ${step}`, names: [x.job] }); if ($("#pl-xl")) $("#pl-xl").onclick = () => fvDown(x.report);
  if (ran && x.state === "running" && step === "load-data") try { const m = await api("/api/monitor"), t = m[track], n = (Array.isArray(m.workers) ? m.workers : []).filter(w => w.track.toLowerCase() === track).length; if (mine() && !t.error && t.total) paint(`${n ? ` with ${fmt(n)} busy worker${n > 1 ? "s" : ""}` : ""}: ${fmt(t.done)} of ${fmt(t.total)} files${t.eta ? `, about ${esc(t.eta)} left` : ""}`); } catch (e) { /* the line stays short */ }
}

let PL = { track: "oracle", step: "", vals: {}, spec: null, steps: (() => { try { return JSON.parse(localStorage.getItem("sweep.plsteps") || "{}"); } catch (e) { return {}; } })() };
V.pipeline = async () => {
  if (!PL.spec) PL.spec = await api("/api/spec");
  PL.edit = false;
  if (PL.track === "reports") { const pane = await filesPane(RS, "Reports", "read-only · both tracks · click a report to open it", "No reports here yet. They appear after the inventory, gate, validate and reconcile steps."); setTimeout(plBindTabs, 0); return plTabs() + pane; }      // bind the tabs only once the pane is ready
  const sp = PL.spec, steps = sp.steps[PL.track];
  PL.step = steps.includes(PL.steps[PL.track]) ? PL.steps[PL.track] : steps[0];      // remembered per tab; step 1 only the first time
  const tracked = PL.track !== "layers";
  const key = `${PL.track} ${PL.step}`, fields = (sp.fields[key] || []).filter(f => f.flag !== "--owners");     // --owners is an alias of --schemas
  const vals = PL.vals[key] = PL.vals[key] || { "--layer": tracked ? undefined : "bronze", "--dry-run": true, "--layers": key === "layers reset-table" ? "bronze" : undefined };
    const field = f => {
    const v = vals[f.flag];
    const head = `<b>${esc(f.label)}</b> <span class="mono mut" style="font-size:11px">(${esc(f.flag)})</span>`, hint = `<div class="mut" style="font-size:11px">${esc(f.hint)}</div>`;
    if (f.kind === "flag") return `<div class="frow sw"><input type="checkbox" data-flag="${f.flag}" ${v ? "checked" : ""} aria-label="${esc(f.label)}"><div>${head}${hint}</div></div>`;
    let inp;
    if (f.kind === "choice") inp = `<select data-flag="${f.flag}">${f.flag === "--layer" ? "" : '<option value="">(default)</option>'}${f.choices.map(c => `<option ${c === v ? "selected" : ""}>${esc(c)}</option>`).join("")}</select>`;
    else if (f.kind === "int" || f.kind === "float") inp = `<input type="number" min="0" ${f.kind === "float" ? 'step="any"' : ""} data-flag="${f.flag}" value="${esc(v ?? "")}" placeholder="${f.default !== undefined ? esc(f.default) + " (default)" : ""}">`;
    else inp = `<input data-flag="${f.flag}" value="${esc(v ?? "")}" placeholder="${f.kind === "rows" ? (f.default ? f.default + " (default), or all" : "number or all") : f.flag === "--tables" || f.flag === "--exclude-tables" ? "table or schema.table, comma-separated" : ""}">`;
    return `<div class="frow vl"><div>${head}</div>${inp}${hint}</div>`;
  };
  const two = list => {                    // values on both sides (the important ones left), switches always on the right
    const v = list.filter(f => f.kind !== "flag").sort(byName), w = list.filter(f => f.kind === "flag").sort(byName), n = v.length,
      h = Math.min(n > 2 ? n - 1 : n, Math.ceil((n + 0.65 * w.length) / 2));      // equal heights: a switch is about 2/3 of a value field
    const none = '<div class="mut" style="padding:9px 0">none</div>', right = v.slice(h).map(field).join("");
    return `<div class="cols2"><div><div class="fh">Values</div>${v.slice(0, h).map(field).join("") || none}</div>
    <div><div class="fh">Switches</div>${w.map(field).join("") || none}${right ? `<div class="fh" style="margin-top:14px">Values</div>${right}` : ""}</div></div>`;
  };
  const TOP = ["--layer", "--stage", "--schemas", "--tables", "--workers", "--exclude-tables", "--file", "--filename"], rank = f => { const i = TOP.indexOf(f.flag); return i < 0 ? 99 : i; };
  const byName = (a, b) => rank(a) - rank(b) || a.label.localeCompare(b.label, undefined, { sensitivity: "base" });
  const collect = () => {
    const o = {}; document.querySelectorAll("[data-flag]").forEach(el => {
      const v = el.type === "checkbox" ? el.checked : el.value.trim();
      if (v !== "" && v !== false) o[el.dataset.flag] = v;
    }); return o;
  };
  const preview = () => {
    const o = collect(), parts = ["python3 sweep.py"].concat(PL.track === "layers" && PL.step === "migrate" ? ["migrate"] : [PL.track, PL.step]);
    fields.forEach(f => { if (o[f.flag] === undefined) return; parts.push(f.flag); if (f.kind !== "flag") parts.push(String(o[f.flag]).replace(/\s*,\s*/g, ",")); });
    const el = $("#pl-prev"); if (el) el.textContent = parts.join(" ");
  };
  after(() => {
    plBindTabs();
    document.querySelectorAll("[data-step]").forEach(e => e.onclick = () => { PL.steps[PL.track] = PL.step = e.dataset.step; try { localStorage.setItem("sweep.plsteps", JSON.stringify(PL.steps)); } catch (x) { } render(); });
    const form = $("#pl-form");
    const sync = () => { PL.vals[key] = collect(); preview(); };
    form.addEventListener("input", sync); form.addEventListener("change", sync);
    const track = PL.track;
    const counter = (e, r) => {                        // ×N in the corner of a step: real runs only
      let b = e.querySelector(".cnt"); if (!r || !r.n) { if (b) b.remove(); return; }
      if (!b) { b = document.createElement("button"); b.type = "button"; b.className = "cnt"; e.appendChild(b); }
      const step = e.dataset.step;
      const parts = [["done", "completed"], ["failed", "failed"], ["stopped", "stopped"], ["running", "running"]].filter(([k]) => r[k]).map(([k, w]) => `${fmt(r[k])} ${w}`).join(", "), ls = Object.entries(r.layers || {});
      b.textContent = "×" + fmt(r.n); b.classList.toggle("bad", r.failed > 0);
      b.title = [`${fmt(r.n)} run${r.n === 1 ? "" : "s"}: ${parts}`, ls.length ? ls.map(([l, n]) => `${l} ×${n}`).join(", ") : "", r.dry ? `${fmt(r.dry)} dry run${r.dry === 1 ? "" : "s"} (not counted)` : "", r.at ? "last run " + r.at.replace("T", " ").slice(0, 16) : "", r.counted_since ? "counting since " + r.counted_since.replace("T", " ").slice(0, 16) : ""].filter(Boolean).join(" · ") + "\nClick to see these runs";
      b.setAttribute("aria-label", b.title);
      b.onclick = ev => { ev.stopPropagation(); jobsOpen({ label: `${track} ${step}`, names: r.jobs }); };
    };
    let seen = null, n = 0;
    const paint = async strict => {
      let st; try { st = await api(`/api/steps?track=${track}&layer=bronze`); } catch (e) { if (strict === true) throw e; return; }
      if (strict === true && st && st.error) throw new Error(st.error);
      if (PL.track !== track || !st || st.error) return;      // answered for another tab
      document.querySelectorAll("[data-step]").forEach(e => {
        const x = st[e.dataset.step] || {};
        counter(e, x.runs); if (!tracked) return;
        ["done", "running", "failed"].forEach(c => e.classList.toggle(c, x.state === c));
        const at = whenT(x.at); e.querySelector(".st").textContent = ({ done: at || "completed", running: at ? "since " + at.replace("today ", "") : "running…", failed: "failed " + at.replace("today ", ""), stopped: "stopped " + at.replace("today ", "") })[x.state] || "never run";
        e.title = x.job ? x.job + (x.at ? " · " + x.at : "") : "";
      });
      rfStamp("steps");
      const me = st[PL.step] || {}, sig = `${me.state}|${me.job}|${((me.runs || {}).jobs || [])[0]}`, tick = me.state === "running" && ++n % 6 === 0;      // the lower cards: after a change, and every 30 seconds while the step runs
      if (sig !== seen || tick || strict === true) { seen = sig; plLast(track, PL.step); }
    };
    RFN.steps = async () => { await paint(true); jobsTick(); };
    paint(); vClear(); VT.push(setInterval(paint, 5000));
    preview();
    const setEdit = on => { PL.edit = on; $("#pl-prev").style.display = on ? "none" : ""; $("#pl-cmd").style.display = $("#pl-cmd-note").style.display = $("#pl-reset").style.display = on ? "" : "none"; $("#pl-edit").style.display = on ? "none" : ""; if (on) { $("#pl-cmd").value = $("#pl-prev").textContent; $("#pl-cmd").focus(); } };
    $("#pl-edit").onclick = () => setEdit(true); $("#pl-reset").onclick = () => setEdit(false);
    $("#pl-run").onclick = () => PL.edit ? runAction("command", { track: PL.track, step: PL.step, text: $("#pl-cmd").value.trim() }, `${PL.track} ${PL.step} (edited command)`)
      : runAction("step", { track: PL.track, step: PL.step, values: collect() }, `${PL.track} ${PL.step}`, { cmd: $("#pl-prev").textContent });
    if ($("#pl-all")) $("#pl-all").onclick = () => {
      const ra = new Set((sp.fields["run-all " + PL.track] || []).map(f => f.flag)), o = {};
      Object.entries(collect()).forEach(([k, v]) => { if (ra.has(k)) o[k] = v; });
      runAction("run_all", { track: PL.track, values: o }, `run-all ${PL.track} (all steps)`, { cmd: `python3 sweep.py run-all --track ${PL.track}` + Object.entries(o).map(([k, v]) => " " + k + (v === true ? "" : " " + v)).join("") });
    };
  });
  const lay = PL.track === "layers";
  return plTabs() + `
  <div class="card" data-rc="steps"><h3>${steps.length} steps <span class="mut" style="text-transform:none">${lay ? "control-schema migrations, layer manifests (manifest/*.csv), schema-level objects and leftover staging tables" : "run-all stops at the first failing step"}</span>${tracked ? `<span class="acts"><span class="mut" style="text-transform:none">always works on</span> <b style="color:var(--b)">BRONZE</b></span>` : ""}</h3><div class="steps">${steps.map((s, i) => `<div class="step ${s === PL.step ? "on" : ""}" data-step="${s}">${lay ? "" : `<div class="c">${i + 1}</div>`}<b>${esc(s)}</b><span class="st"></span></div>`).join("")}</div><div class="stephelp"><b>${esc(PL.step)}</b> ${esc((sp.help || {})[key] || "")}</div></div><div id="pl-ban"></div>
  <div class="card"><h3><span>Options for: ${esc(PL.track)} ${esc(PL.step)} <span class="mut" style="text-transform:none">only the flags this step accepts</span></span><span class="acts">${lay ? "" : '<button class="btn g" id="pl-all">Run all steps…</button>'}<button class="btn" id="pl-run">▶ Run step</button></span></h3>
  <div style="margin-bottom:14px"><div class="toolbar" style="margin:0 0 6px"><b class="mut" style="font-size:11px;letter-spacing:.6px">COMMAND</b><span style="flex:1"></span><button class="btn g" id="pl-edit" style="padding:2px 12px">✎ Edit</button><button class="btn g" id="pl-reset" style="padding:2px 12px;display:none">↺ Back to the form</button></div>
    <div class="log" id="pl-prev" style="max-height:none"></div><textarea id="pl-cmd" spellcheck="false" style="display:none;width:100%;min-height:76px;font:12px/1.6 ui-monospace,Menlo,monospace"></textarea>
    <div id="pl-cmd-note" class="mut" style="display:none;font-size:12px;margin-top:4px">Editing the command: it must stay on this step; every flag and value is checked before anything runs. Run step runs exactly this text.</div></div>
  <div id="pl-form">${two(fields)}</div>
  <p class="mut" style="margin-top:10px;font-size:12px">Dry run is on by default where a step has it. Jobs run in the background; see <b>Jobs &amp; Logs</b> at the bottom right.</p></div><div id="pl-last"></div>`;
};

/* the Workers card: one row per busy worker with the file it loads. One block per batch; a file that is loaded in one piece gets a bar with the share that is read */
function liveWorkers(W) {
  if (W && W.error) return `<div class="card" data-rc="workers"><h3>Workers</h3>${errLine(W.error)}</div>`; W = Array.isArray(W) ? W : [];
  const say = w => { const of = w.total ? ` of ${w.exact ? "" : "about "}${fmt(w.total)}` : "", rows = w.rows ? `, ${big(w.rows)} rows` : "", mb = w.mb >= 1 ? ` of ${bytes(w.mb * 1048576)}` : "";
    if (w.done) return w.total && w.done >= w.total ? `all ${fmt(w.done)} batches loaded${rows} · finishing` : `batch ${fmt(w.done + 1)}${of} · ${fmt(w.done)} loaded${rows}${w.skipped ? ` · 1 to ${fmt(w.skipped)} were loaded earlier` : ""}`;
    if (w.total) return `batch 1${of}`;
    const read = w.read_end ? "the file is read" : w.read !== null && w.read !== undefined ? `${w.read}%${mb} read` : "";
    return w.mode === "delta" ? `${read || "the file is read"}, then its batches are loaded` : w.mode === "one" ? `loaded in one piece${read ? " · " + read : ""}${w.read_end ? ", the rows are written to the table" : ""}` : `batch 1${read ? " · " + read : ""}`; };
  const STG = { cluster: "The staging tables are in sweep_stage on the cluster volume", temp: "Temporary staging tables on the local disk of the database server", none: "The file goes straight into the table" };
  const stg = w => STG[w.staging] ? `<span class="pill stg ${w.staging}" title="${esc(STG[w.staging] + (w.staging_why && w.staging_why !== w.staging ? `\n${w.staging_why}` : ""))}">${w.staging === "none" ? "no staging" : "staging: " + w.staging}</span>` : "";
  const pic = w => w.total && w.total <= 80 ? `<div class="blk" title="${fmt(w.done)} of ${fmt(w.total)} batches">${Array.from({ length: w.total }, (_, i) => `<i class="${i < w.done ? "d" : i === w.done ? "r" : ""}"></i>`).join("")}</div>` : bar(w.pct || 0);
  return `<div class="card" data-rc="workers"><h3>Workers <span class="mut" style="text-transform:none">which file each worker loads now${W.length ? ` · ${fmt(W.length)} busy` : ""}</span></h3>${W.length ? W.map(w => `<div class="wk"><div class="no">Worker ${esc(w.worker)}<small>${esc(w.track)}</small></div><div><div class="f">${w.files.length ? w.files.slice(0, 3).map(s3f).join("") : `<span class="mono">${esc(w.file)}</span>`}${w.files.length > 3 ? `<span class="mut">and ${fmt(w.files.length - 3)} more</span>` : ""}${w.idle ? pill(`no progress for ${fmt(Math.round(w.idle / 60))} min`, "warn") : ""}</div><div class="m">→ <span class="mono">${esc(w.table)}</span>${stg(w)}</div>${pic(w)}<div class="m">${say(w)}</div></div><div class="rt"><b>${w.pct === null || w.pct === undefined ? "" : w.pct + "%"}</b>${dur(w.seconds)}</div></div>`).join("") + '<div class="wkl"><span><i style="background:var(--ok)"></i>batch loaded</span><span><i style="background:var(--run)"></i>loading now</span><span><i style="background:var(--line)"></i>still to do</span></div>' : '<span class="mut">No file is being loaded now.</span>'}</div>`;
}
async function liveTab() {
  const d = await api("/api/monitor"), t = x => x && !x.error ? x : null;
  const T = Array.isArray(d.top) ? d.top : [], files = T.some(x => x.uri);
  const pct = x => x.pct ?? (x.total ? Math.round(100 * x.done / x.total) : 0);
  const gb = n => n === undefined || n === null ? "—" : Number(n) >= 1000 ? (Number(n) / 1000).toFixed(2) + " TB" : Number(n).toFixed(1) + " GB";
  const kv = (k, v) => `<div class="mk"><div class="mut">${k}</div><div class="mono">${v}</div></div>`;
  const card = (name, x, cls) => { const m = t(x); if (!m) return `<div class="card kpi" data-rc="${esc(name)}"><h3>${name}</h3>${err(x)}</div>`;
    return `<div class="card kpi" data-rc="${esc(name)}"><h3>${name} <span style="float:right">${pill(m.status || (m.alive ? "RUNNING" : "IDLE"), sc(m.status || (m.alive ? "RUNNING" : "")))}</span></h3><div class="v">${pct(m)}%</div>${bar(pct(m), cls)}
      <div class="mgrid">${kv("Files loaded", fmt(m.done) + " / " + fmt(m.total))}${kv("Rows committed", fmt(m.rows_loaded))}${kv("Volume", gb(m.gb_loaded) + " / " + gb(m.gb_planned))}${kv("Average speed", fmt(m.speed) + " rows/s")}
      ${kv("Runtime", esc(m.runtime || "—"))}${kv("Estimated time left", m.eta ? esc(m.eta) + ' <span class="mut">(estimate)</span>' : '<span class="mut">needs a few minutes of data</span>')}${!isAdmin() ? "" : kv("Daemon", esc(m.daemon || "—") + (m.pid ? " · PID " + esc(m.pid) : "") + (m.unmanaged ? ' <span class="pill warn">not started from the UI</span>' : ""))}</div></div>`; };
  after(() => { timer = setInterval(() => render(true), 3000); });
  return `<div class="mut" style="margin-bottom:10px;font-size:12px">Server time (IST) <b class="mono">${esc((d.now || "").replace("T", " "))}</b> · page refreshed <b class="mono">${new Date().toLocaleTimeString("en-IN", { timeZone: "Asia/Kolkata" })}</b> · live, every 3 s</div>
  ${d.copy ? `<div class="card" data-rc="copy"><h3>Layer copy <span class="mut" style="text-transform:none">${esc(d.copy.from)} → ${esc(d.copy.to)}</span><span style="float:right">${pill("RUNNING", "run")}</span></h3><div style="display:flex;align-items:baseline;gap:14px;flex-wrap:wrap"><b style="font-size:30px">${d.copy.pct}%</b><span>Step ${d.copy.step} of 6: ${esc(d.copy.text)}</span></div>${bar(d.copy.pct)}<div class="mgrid">${kv("Tables", fmt(d.copy.tables) + " / " + fmt(d.copy.tables_total))}${kv("Rows copied", fmt(d.copy.rows))}${kv("Volume", gb(d.copy.gb) + " / " + gb(d.copy.gb_total))}${kv("Average speed", fmt(d.copy.speed) + " rows/s")}${kv("Runtime", esc(d.copy.runtime))}${kv("Estimated time left", d.copy.eta ? esc(d.copy.eta) + ' <span class="mut">(estimate)</span>' : '<span class="mut">needs a few minutes of data</span>')}</div></div>` : ""}
  <div class="row">${card("Oracle track", d.oracle)}${card("VSAM track", d.vsam, "ok")}</div>
  ${!isAdmin() ? "" : liveWorkers(d.workers)}
  <div class="card" data-rc="recent"><h3>Recently completed <span class="mut" style="text-transform:none">the 10 newest loads of both tracks</span></h3>${T.length ? `<table><tr><th>Track</th><th>Table</th>${files ? "<th>File</th>" : ""}<th class="n">Rows</th><th class="n">Duration</th><th class="n">Rows / s</th></tr>${T.slice(0, 10).map(x => `<tr><td>${esc(x.track || "")}</td><td class="mono">${esc(x.table || x.name)}</td>${files ? `<td>${s3f(x.uri)}</td>` : ""}<td class="n">${fmt(x.rows)}</td><td class="n">${esc(x.dur || x.duration || "")}</td><td class="n">${fmt(x.rate)}</td></tr>`).join("")}</table>` : '<span class="mut">Nothing completed yet.</span>'}</div>`;
}

/* ---- databases of the layers: the Extra layers card of Promote & Purge, and Settings > Databases ---- */
const XL = { from: "diamond", to: "", go: false };
const DBS = { ready: ["ready", "ok"], empty: ["empty", ""], copying: ["copying…", "run"], unfinished: ["copy not finished", "warn"], other: ["other layer", "err"], migrate: ["needs migrate", "warn"], unreachable: ["not reachable", "err"], unnamed: ["no database name", "err"] };
const dbPill = r => pill(...(DBS[r.state] || [r.state, ""])) + (r.note ? `<div class="mut" style="font-size:12px;margin-top:4px;overflow-wrap:anywhere">${esc(r.note)}</div>` : "");
const dbName = r => `<b style="color:var(${LCOL[r.name] || "--fg"})">${esc(r.name)}</b>`;
const dbCopied = r => r.copied_from ? `${esc(r.copied_from)} <span class="mut">${esc(r.copied_at)}</span>` : '<span class="mut">—</span>';
const dbLast = r => r.last_promote ? `<span class="dot ${sc(r.last_promote.status)}"></span>${esc(r.last_promote.at)}` : '<span class="mut">—</span>';
function goCopy(name) { XL.to = name; XL.go = true; PT.tab = "promote"; if (pageKey() === "promote") render(); else location.hash = "#promote"; }
function boxDialog(title, body, buttons) {
  const m = document.createElement("div"); m.className = "modal";
  m.innerHTML = `<div class="card"><h3>${esc(title)}</h3><div data-body>${body}</div><div style="margin-top:14px;display:flex;gap:8px;justify-content:flex-end">${buttons}</div></div>`;
  document.body.appendChild(m); m.querySelector("[data-x]").onclick = () => m.remove();
  return m;
}
function addDatabase() {
  formDialog("Add database", `<p class="mut" style="margin-bottom:12px">Adds an extra layer after diamond. Create the empty database first, for example in pgAdmin, on the same server. The connection is tested before anything is saved.</p>
    <label>Layer name<input data-k="name" placeholder="diamond_1" autocomplete="off" spellcheck="false" style="width:100%;margin:4px 0 12px"></label>
    <label>Database name<input data-k="database" placeholder="name of the empty database" autocomplete="off" spellcheck="false" style="width:100%;margin-top:4px"></label>`, "Add", async m => {
    const v = k => m.querySelector(`[data-k=${k}]`).value.trim(), r = await post("/api/databases/add", { name: v("name"), database: v("database") });
    setLayers(r.layers); toast(`Layer ${r.name} was added`); render();
    const q = boxDialog(`Copy data into ${r.name} now?`, `<p>${r.state === "filled" ? `The database is <b>not empty</b>: a copy replaces everything in it.` : "The database is still empty."} You choose the source, gold or diamond, on the next page.</p>`,
      '<button class="btn g" data-x>Later</button><button class="btn" data-go>Go to Copy layer</button>');
    q.querySelector("[data-go]").onclick = () => { q.remove(); goCopy(r.name); };
  });
}
async function removeDatabase(r) {
  if (!confirm(`Remove ${r.name} from the settings?\n\nThe database ${r.database} and its data stay as they are. A backup of the settings file is made first.`)) return;
  try { const x = await post("/api/databases/remove", { name: r.name }); setLayers(x.layers); toast(`Layer ${r.name} was removed from the settings`); render(); } catch (e) { toast(e.message, true); }
}
async function copyDialog(from, to, workers, start) {
  const m = boxDialog(`${start ? "Copy" : "Check"} ${from} → ${to}`, '<div class="ck-run"><span class="spin"></span> Checking source and target …</div>', `<button class="btn g" data-x>${start ? "Cancel" : "Close"}</button>${start ? '<button class="btn" data-go disabled>Start copy</button>' : ""}`);
  m.firstElementChild.style.width = "min(760px,94vw)"; const box = m.querySelector("[data-body]"), go = m.querySelector("[data-go]"); let d;
  try { d = await post("/api/copy_check", { from, to }); } catch (e) { box.innerHTML = `<div class="err">⚠ ${esc(e.message)}</div>`; return; }
  const line = (st, l, x) => `<div class="ck-row"><span class="ck-ic">${ck(st)}</span><span class="ck-l">${esc(l)}</span><span class="ck-d" style="overflow-wrap:anywhere">${esc(x)}</span></div>`;
  box.innerHTML = d.facts.map(([k, v]) => line("info", k, v)).join("") + d.notes.map(n => line("warn", "Note", n)).join("") + d.blockers.map(b => line("err", "Not possible", b)).join("")
    + `<p style="margin-top:12px">${d.blockers.length ? '<b class="err">The copy cannot start.</b>' : start ? "Everything is copied: schemas, tables, rows, keys, indexes, views, functions, triggers, rights and the SWEEP history. The source stays in use." : '<b class="ok">The copy can start.</b> Nothing was changed.'}</p>`
    + (start && d.filled && !d.blockers.length ? `<p class="err" style="margin:12px 0 6px"><b>This deletes everything in the database ${esc(d.database)}</b> and fills it again. Type <b>${esc(d.database)}</b> to confirm:</p><input data-conf style="width:100%" autocomplete="off" spellcheck="false">` : "");
  if (!start || d.blockers.length) return;
  const conf = m.querySelector("[data-conf]"); if (conf) { go.classList.add("d"); conf.oninput = () => { go.disabled = conf.value.trim() !== d.database; }; conf.focus(); } else go.disabled = false;
  go.onclick = async () => { go.disabled = true;
    try { const r = await post("/api/action", { kind: "copy", params: { from, to, workers, replace: d.filled }, confirm: conf ? conf.value.trim() : undefined }); toast((r.demo ? "[demo] " : "") + "Started: " + r.command + " (see Jobs & Logs)"); m.remove(); OVD = null; document.dispatchEvent(new Event("jobstarted")); render(true); }
    catch (e) { toast(e.message, true); go.disabled = false; } };
}
async function drawExtra() {
  const box = $("#xl-b"); if (!box) return;
  let d; try { d = await api("/api/databases"); if (d.error) throw new Error(d.error); } catch (e) { box.innerHTML = `<div class="err">⚠ ${esc(e.message)}</div>`; return; }
  const X = d.rows.filter(r => r.extra), opt = (l, cur) => l.map(n => `<option ${n === cur ? "selected" : ""}>${esc(n)}</option>`).join("");
  if (!X.some(r => r.name === XL.to)) XL.to = X.length ? X[0].name : "";
  const add = '<a href="#settings" id="xl-add">Settings › DATABASES</a>';
  box.innerHTML = !X.length ? `<span class="mut">No extra layers yet. Add a database in ${add}, then copy gold or diamond into it here.</span>` :
    `<table><tr><th>Layer</th><th>Database</th><th>Status</th><th>Copied from</th><th class="n">Rows copied</th><th>Last promote</th><th class="n">Promote from gold</th></tr>${X.map(r => `<tr><td>${dbName(r)}</td><td class="mono">${esc(r.database)}</td><td>${dbPill(r)}</td><td>${dbCopied(r)}</td><td class="n">${r.copied_from ? fmt(r.copied_rows) : "—"}</td><td>${dbLast(r)}</td>
      <td class="n" style="white-space:nowrap"><button class="btn g" data-xp="${esc(r.name)}" data-dry="1" ${r.state === "ready" ? "" : "disabled"}>Dry-run</button> <button class="btn" data-xp="${esc(r.name)}" ${r.state === "ready" ? "" : 'disabled title="Copy gold or diamond into it first"'}>Promote</button></td></tr>`).join("")}</table>
    <div class="toolbar" id="xl-copy" style="margin:16px 0 0"><b>Copy layer</b><span class="mut">From</span><select id="xl-f" aria-label="Copy from">${opt(["gold", "diamond"], XL.from)}</select><span class="mut">To</span><select id="xl-t" aria-label="Copy to">${opt(X.map(r => r.name), XL.to)}</select>
      <span class="mut">Workers</span><input id="xl-w" type="number" min="1" max="64" value="4" style="width:70px" aria-label="Workers"><button class="btn g" id="xl-chk">Check first</button><button class="btn" id="xl-go">Start copy…</button></div><p class="mut" style="font-size:12px;margin-top:12px">To add another database, go to ${add}.</p>`;
  $("#xl-add").onclick = () => { ST.tab = "dbs"; };
  if (!X.length) { XL.go = false; return; }
  $("#xl-f").onchange = e => { XL.from = e.target.value; }; $("#xl-t").onchange = e => { XL.to = e.target.value; };
  $("#xl-chk").onclick = () => copyDialog(XL.from, XL.to, 0, false); $("#xl-go").onclick = () => copyDialog(XL.from, XL.to, +$("#xl-w").value || 4, true);
  box.querySelectorAll("[data-xp]").forEach(b => b.onclick = () => runAction("promote", { from: "gold", to: b.dataset.xp, dry_run: b.dataset.dry === "1" }, `promote gold → ${b.dataset.xp}`, { cmd: `python3 sweep.py promote --from gold --to ${b.dataset.xp}` + (b.dataset.dry === "1" ? " --dry-run" : "") }));
  if (XL.go) { XL.go = false; $("#xl").scrollIntoView({ block: "center" }); $("#xl-f").focus(); }
}
async function databasesTab() {
  const d = await api("/api/databases");
  after(() => { drawDbs(d); RFN.dbs = async () => { const n = await api("/api/databases"); if (n.error) throw new Error(n.error); drawDbs(n); }; });      // its own refresh: the layer profiles below may be being edited
  return '<div class="card" data-rc="dbs"><h3>Databases</h3><div id="dbs-b"></div></div>';
}
function drawDbs(d) {
  const box = $("#dbs-b"), free = f => () => { if (LP.edit && lpCount()) { toast("Save or cancel your changes in Layer profiles first", true); $("#lp-save").scrollIntoView({ block: "center" }); } else f(); };
  if (d.error) { box.innerHTML = err(d); return; }
  box.innerHTML = `<div class="toolbar"><span class="mut">The four main layers, and any number of extra layers after diamond. Saved in <span class="mono">${esc(d.file)}</span>.</span><span class="tr"><button class="btn" id="db-add">+ Add database</button></span></div>
    ${d.problems.map(x => `<div class="warn" style="margin-bottom:8px">⚠ ${esc(x)}</div>`).join("")}<table><tr><th class="n" style="width:40px">No.</th><th>Layer</th><th>Database</th><th>Status</th><th>Copied from</th><th>Last promote</th><th></th></tr>${d.rows.map(r => `<tr><td class="n">${r.number}</td><td>${dbName(r)}</td><td class="mono">${r.database ? esc(r.database) : '<span class="mut">not set</span>'}</td><td>${dbPill(r)}</td><td>${r.extra ? dbCopied(r) : '<span class="mut">main layer</span>'}</td><td>${dbLast(r)}</td>
      <td class="n" style="white-space:nowrap">${r.extra ? `<button class="btn g" data-dbc="${esc(r.name)}">Copy into…</button> <button class="btn g" data-dbr="${esc(r.name)}">Remove</button>` : ""}</td></tr>`).join("")}</table>
    <p class="mut" style="font-size:12px;margin-top:10px">Database names of existing layers are changed under Environment. Remove only takes the layer out of the settings; the database is never deleted.</p>`;
  $("#db-add").onclick = free(addDatabase);
  box.querySelectorAll("[data-dbc]").forEach(b => b.onclick = free(() => goCopy(b.dataset.dbc))); box.querySelectorAll("[data-dbr]").forEach(b => b.onclick = free(() => removeDatabase(d.rows.find(r => r.name === b.dataset.dbr))));
}

/* ---- purge of the stored deltas: the Purge deltas tab, and the Purge overview card of the dashboard (dashPurge) ---- */
const PT = { tab: "promote" };
const PGK = [["ready", "Ready to purge", "--p1"], ["needed", "Still needed", "--p2"], ["new", "Too new", "--p3"]];
const pgSum = (d, k) => d.layers.reduce((a, l) => a + l[k], 0), pgDays = n => `${fmt(n)} day${n === 1 ? "" : "s"}`, pgAnd = a => a.length > 1 ? a.slice(0, -1).join(", ") + " and " + a[a.length - 1] : a.join("");
const pgName = n => `<b style="color:var(${LCOL[n] || "--fg"})">${esc(n)}</b>`;
function dashPurge() {
  const d = DASH.purge; if (!d) return '<span class="mut">Counting…</span>'; if (d.error) return errLine(d.error);
  const all = pgSum(d, "saved"), max = Math.max(1, ...d.layers.map(l => l.saved)), ready = pgSum(d, "ready");
  if (!all) return '<span class="dot ok"></span>Nothing to purge: no deltas are kept.';
  return `<div class="pgo"><div><b class="v">${fmt(ready)}</b><div>delta${ready === 1 ? "" : "s"} ready to purge</div><div class="mut" style="font-size:12px;margin-top:4px">of ${fmt(all)} kept · your tables are not affected</div></div>
    <div><div class="pgl">${PGK.map(k => `<span><i style="background:var(${k[2]})"></i>${k[1]}</span>`).join("")}</div>
    ${d.layers.map(l => `<div class="pgr">${pgName(l.name)}<div class="pgb" style="width:${100 * l.saved / max}%" role="img" aria-label="${esc(l.name + ": " + PGK.map(k => l[k[0]] + " " + k[1].toLowerCase()).join(", "))}">${PGK.map(k => l[k[0]] ? `<span style="flex:${l[k[0]]} 0 0;background:var(${k[2]})" data-pgt="${esc([l.name, k[1], k[2], l[k[0]], l.saved].join("|"))}">${l[k[0]] / max > .02 + .012 * fmt(l[k[0]]).length ? fmt(l[k[0]]) : ""}</span>` : "").join("")}</div><b>${fmt(l.saved)}</b></div>`).join("")}</div></div>`;
}
document.addEventListener("mousemove", e => {
  const s = e.target.closest ? e.target.closest("[data-pgt]") : null; let b = document.querySelector(".pgt"); if (!s) { if (b) b.remove(); return; }
  if (!b) { b = document.createElement("div"); b.className = "pgt"; document.body.appendChild(b); }
  const [l, n, c, v, all] = s.dataset.pgt.split("|");
  b.innerHTML = `<i style="background:var(${esc(c)})"></i><b>${fmt(+v)}</b> ${esc(n.toLowerCase())}<div class="mut">${esc(l)} · ${Math.round(100 * v / all)}% of ${fmt(+all)} delta${+all === 1 ? "" : "s"}</div>`;
  b.style.left = Math.min(e.clientX + 14, innerWidth - 220) + "px"; b.style.top = Math.min(e.clientY + 16, innerHeight - 70) + "px";
});
function purgeTable(d) {
  const sub = (s, c) => `<div class="mut ${c || ""}" style="font-size:12px">${s}</div>`, dy = pgDays(d.days), L = d.layers;
  const R = [["saved", "Saved", "all deltas kept now"], ["ready", "Ready to purge", `every later layer has it, ${dy} or more`], ["needed", "Still needed", "a later layer does not have it yet"], ["new", "Too new", `every later layer has it, less than ${dy}`]];
  const btn = (l, n) => `<td class="n"><div class="pgx"><button class="btn g" data-pgd="${esc(l)}">Dry-run</button><button class="btn" data-pgg="${esc(l)}" ${n ? "" : 'disabled title="Nothing is ready to purge"'}>${l ? "Purge…" : "Purge all…"}</button></div></td>`;
  return `<table><tr><th></th>${L.map(l => `<th class="n"><span style="color:var(${LCOL[l.name] || "--fg"})">${esc(l.name)}</span>${sub("must reach " + esc(pgAnd(l.later)), "pgh")}</th>`).join("")}<th class="n">All layers</th></tr>
    ${R.map(([k, t, x]) => { const v = n => k === "ready" && n ? `<b class="ok">${fmt(n)}</b>` : fmt(n); return `<tr><td><b>${t}</b>${sub(x)}</td>${L.map(l => `<td class="n">${v(l[k])}${k === "saved" ? sub(`in ${fmt(l.tables)} table${l.tables === 1 ? "" : "s"}`) : ""}</td>`).join("")}<td class="n"><b>${v(pgSum(d, k))}</b></td></tr>`; }).join("")}
    <tr><td></td>${L.map(l => btn(l.name, l.ready)).join("")}${btn("", pgSum(d, "ready"))}</tr></table>
    <p class="mut" style="font-size:12px;margin-top:12px">Nothing is purged automatically. The ${dy} start${d.days === 1 ? "s" : ""} when the last layer gets the delta (SWEEP_DELTA_RETENTION_DAYS, Settings → ENVIRONMENT). Diamond has nothing to purge: no main layer comes after it.</p>`;
}
async function drawPurge(strict) {
  let d; try { d = await api("/api/purge?refresh=1"); } catch (e) { d = { error: e.message }; }
  const box = $("#pg-b"); if (!box) return;
  if (d.error && strict) throw new Error(d.error);
  box.innerHTML = d.error ? (noSetup(d.error) ? setupCard("", "") : `<div class="err">⚠ ${esc(d.error)}</div>`) : purgeTable(d); if (d.error) return;
  DASH.purge = d;
  box.querySelectorAll("[data-pgd]").forEach(b => b.onclick = () => runAction("purge", { layer: b.dataset.pgd || undefined, dry_run: true }, `Dry run: purge ${b.dataset.pgd || "all layers"}`, { cmd: "python3 sweep.py promote --purge" + (b.dataset.pgd ? " --layer " + b.dataset.pgd : "") + " --dry-run" }));
  box.querySelectorAll("[data-pgg]").forEach(b => b.onclick = () => purgeDialog(d, b.dataset.pgg));
}
function purgeDialog(d, layer) {
  const L = d.layers.filter(l => (!layer || l.name === layer) && l.ready), n = L.reduce((a, l) => a + l.ready, 0), gold = L.some(l => l.name === "gold"), one = n === 1 ? "delta" : "deltas";
  const m = boxDialog(`Purge ${fmt(n)} ${one} from ${layer || "all layers"}?`, `<table><tr><th>Layer</th><th class="n">Deltas to delete</th></tr>${L.map(l => `<tr><td>${pgName(l.name)}</td><td class="n">${fmt(l.ready)}</td></tr>`).join("")}</table>
    <p style="margin-top:14px"><b class="err">This cannot be undone.</b> Your tables and their rows stay as they are.${layer ? " The other layers are not changed." : ""}</p>
    ${gold && d.behind.length ? `<p class="warn" style="margin-top:10px">⚠ <b>${esc(pgAnd(d.behind))}</b> ${d.behind.length > 1 ? "have" : "has"} not applied all of these deltas. Promote gold into ${d.behind.length > 1 ? "them" : "it"} first, or make a new copy afterwards.</p>` : ""}
    ${gold && d.unchecked.length ? `<p class="mut" style="margin-top:10px">Not checked, because the database could not be read: ${esc(pgAnd(d.unchecked))}.</p>` : ""}`,
    '<button class="btn g" data-x>Cancel</button><button class="btn d" data-go>Purge</button>'), go = m.querySelector("[data-go]");
  go.onclick = async () => { go.disabled = true;
    try { const r = await post("/api/action", { kind: "purge", params: { layer: layer || undefined } }); toast((r.demo ? "[demo] " : "") + "Started: " + r.command + " (see Jobs & Logs)"); m.remove(); document.dispatchEvent(new Event("jobstarted"));
      if (!r.demo) [4000, 12000].forEach(t => setTimeout(() => drawPurge().catch(() => {}), t)); }
    catch (e) { toast(e.message, true); go.disabled = false; } };
}
const purgeTab = () => `<div class="card"><h3>What is purged?</h3><p><b>One delta = the rows that one load changed in one table.</b> SWEEP keeps these rows so that promote can send them to the next layer. When every later layer has them, they only take up space.</p>
    <p style="margin-top:8px">Purge deletes the deltas that are <b class="ok">ready to purge</b>. <b>Your tables and their rows are never touched.</b></p></div>
  <div class="card" data-rc="purge"><h3>Deltas per layer</h3><div id="pg-b"><span class="mut">Counting…</span></div></div>`;

/* ---- the chain as a graph: S3 -> bronze -> silver (models) -> gold -> diamond. FL = what is chosen: the last layer, or one hop ---- */
const FL = { until: "gold", hop: "", load: true, models: true, d: null };
const FX = { s3: 80, bronze: 275, silver: 470, gold: 860, diamond: 1065 }, FY = 104, FM = [752, 236], FF = [578, 236];
async function drawFlow(strict) {
  let d; try { d = await api("/api/promote/flow"); } catch (e) { d = { error: e.message }; }
  if (d.error && strict) throw new Error(d.error);
  FL.d = d; paintFlow();
  clearTimeout(FL.t); if (((d.running || []).length || (d.last || {}).running) && $("#fl-b") && !ME.demo) FL.t = setTimeout(() => { if ($("#fl-b")) drawFlow(); }, 10000);
}
document.addEventListener("jobstarted", () => { if ($("#fl-b")) setTimeout(() => { if ($("#fl-b")) drawFlow(); }, 2500); });
function flowPlan() {                        // what the buttons start
  const L = ["bronze", "silver", "gold", "diamond"], i = L.indexOf(FL.until);
  if (FL.hop) { const [f, t] = FL.hop.split(">"), l = ((FL.d || {}).layers || []).find(x => x.name === t) || {}, copy = !!(l.empty || l.unfinished); return { hop: [f, t], copy, steps: [f, t], cmd: `${copy ? "layers copy" : "promote"} --from ${f} --to ${t}` }; }
  const models = FL.models && i >= 1, until = FL.until === "silver" && models ? "models" : FL.until, skip = !FL.models && i >= 2;
  const steps = [...(FL.load ? ["S3"] : []), "bronze", ...(i >= 1 ? ["silver", "FE files"] : []), ...(models ? ["data models"] : []), ...L.slice(2, i + 1)];
  return { until, skip, steps, none: !FL.load && i === 0, cmd: `chain --until ${until}${FL.load ? "" : " --skip-load"}${skip ? " --skip-models" : ""}` };
}
function paintFlow() {
  const box = $("#fl-b"), d = FL.d || {}; if (!box) return;
  const L = ["bronze", "silver", "gold", "diamond"], NT = d.new_tables || [], end = L.indexOf(FL.until), hop = FL.hop.split(">"), P = flowPlan(), chain = !FL.hop, info = n => (d.layers || []).find(l => l.name === n) || {};
  const inPath = n => chain ? L.indexOf(n) <= end : hop.includes(n), mod = chain && FL.models && end >= 1;
  const line = (p, on) => `${on ? `<path class="ln bg" d="${p}"/>` : ""}<path class="ln ${on ? "on" : ""}" d="${p}"/>`;
  const seg = (a, b, on) => line(`M${FX[a] + 52} ${FY}H${FX[b] - 52}`, on);
  const node = n => { const x = FX[n], l = info(n), on = inPath(n), last = chain && n === FL.until, c = `var(${LCOL[n]})`, st = l.last_promote;
    return `<g data-n="${n}" role="button" tabindex="0" class="${on ? "" : "off"}" aria-label="Chain until ${n}" aria-pressed="${last}">
      ${last ? `<circle cx="${x}" cy="${FY}" r="56" fill="none" stroke="${c}" stroke-width="2" stroke-dasharray="4 5"/><rect x="${x - 38}" y="${FY - 86}" width="76" height="21" rx="10.5" fill="${c}"/><text x="${x}" y="${FY - 71}" text-anchor="middle" font-size="11.5" font-weight="700" style="fill:var(--card)">stops here</text>` : ""}
      <circle class="ring" cx="${x}" cy="${FY}" r="46" stroke="${c}"/>
      <text x="${x}" y="${FY + 1}" text-anchor="middle" font-size="18" font-weight="700">${l.error ? "—" : l.empty ? "empty" : l.unfinished ? "…" : big(l.rows)}</text><text class="m" x="${x}" y="${FY + 18}" text-anchor="middle" font-size="11">${l.empty || l.unfinished ? "" : "rows"}</text>
      <text x="${x}" y="${FY + 70}" text-anchor="middle" font-size="14" font-weight="700" style="fill:${c}">${n.toUpperCase()}</text>
      <text class="m" x="${x}" y="${FY + 88}" text-anchor="middle" font-size="11.5">${noSetup(l.error) ? "not set up yet" : l.error ? "not readable" : l.unfinished ? "copy not finished" : n === "bronze" ? fmt(l.tables) + " tables" : l.empty ? "will be copied" : st ? "last promote " + esc(st.at) : l.copied_at ? "copied " + esc(l.copied_at.slice(0, 16)) : "no promote yet"}</text></g>`; };
  const arrow = (a, b) => { const x = (FX[a] + FX[b]) / 2, k = a + ">" + b, w = (d.waiting || {})[k], run = (d.running || []).includes(k), to = info(b), cp = !run && (to.empty || to.unfinished), t = run ? "running…" : cp ? "copy" : w === undefined || w === null ? "" : w ? `promote ${fmt(w)}` : "up to date";
    return `<g data-h="${k}" role="button" tabindex="0" class="${FL.hop === k ? "sel" : ""} ${!chain && FL.hop !== k ? "off" : ""}" aria-label="Only promote ${a} to ${b}"><title>Only this step: ${cp ? "copy " : ""}${a} → ${b}</title>
      <circle class="hop" cx="${x}" cy="${FY}" r="17"/><path d="M${x - 5} ${FY - 6}l7 6l-7 6" fill="none" stroke-width="2.6" stroke-linecap="round" stroke-linejoin="round"/>
      ${t ? `<text x="${x}" y="${FY - 28}" text-anchor="middle" font-size="12" font-weight="600" style="fill:var(${run || cp ? "--run" : w ? "--warn" : "--mut"})">${t}</text>` : ""}</g>`; };
  const sw = (x, y, on) => `<rect x="${x}" y="${y}" width="30" height="16" rx="8" style="fill:var(${on ? "--btn" : "--line"})"/><circle cx="${x + (on ? 22 : 8)}" cy="${y + 8}" r="6" fill="#fff"/>`;
  const [mx, my] = FM, [ex, ey] = FF, fe = d.fe || {}, feo = chain && end >= 1, up = `M${FX.silver + 41} ${FY + 28}C${ex - 30} ${FY + 42} ${ex - 25} ${ey - 70} ${ex - 25} ${ey - 30}`, mid = `M${ex + 72} ${ey}H${mx - 72}`, dn = `M${mx + 25} ${my - 30}C${mx + 25} ${my - 70} ${mx + 30} ${FY + 42} ${FX.gold - 41} ${FY + 28}`, m = d.models || {};
  box.innerHTML = `<div class="fl"><svg viewBox="0 0 1145 278" role="group" aria-label="Chain">
    ${seg("s3", "bronze", chain && FL.load)}${seg("bronze", "silver", chain ? end >= 1 : FL.hop === "bronze>silver")}${seg("silver", "gold", chain ? end >= 2 : FL.hop === "silver>gold")}${seg("gold", "diamond", chain ? end >= 3 : FL.hop === "gold>diamond")}
    ${line(up, feo)}${line(mid, mod)}${line(dn, mod && end >= 2)}
    <g class="${feo ? "" : "off"}" data-fe-box><rect class="ring" x="${ex - 70}" y="${ey - 27}" width="140" height="54" rx="12" stroke="var(--mut)" style="stroke-width:2.5"/><text x="${ex - 54}" y="${ey - 4}" font-size="13" font-weight="700">FE files</text><text x="${ex - 54}" y="${ey + 14}" font-size="11.5" style="fill:var(${fe.waiting ? "--warn" : "--mut"})">${fe.total === undefined ? "run in silver" : fe.waiting ? fmt(fe.waiting) + " waiting" : fmt(fe.total) + " done"}</text></g>
    <g data-t="load" role="switch" tabindex="0" aria-checked="${FL.load}" aria-label="Load new files from S3" class="${chain && FL.load ? "" : "off"}"><circle class="ring" cx="${FX.s3}" cy="${FY}" r="46" stroke="var(--mut)"/>
      <path d="M${FX.s3 - 17} ${FY - 20}h34l-5 30h-24z" fill="none" stroke="var(--fg)" stroke-width="2.4" stroke-linejoin="round"/><ellipse cx="${FX.s3}" cy="${FY - 20}" rx="17" ry="4.5" style="fill:var(--card2)" stroke="var(--fg)" stroke-width="2.4"/><text x="${FX.s3}" y="${FY + 29}" text-anchor="middle" font-size="12" font-weight="700">S3</text>
      <text x="${FX.s3}" y="${FY + 70}" text-anchor="middle" font-size="13" font-weight="700">Load files</text>${sw(FX.s3 - 15, FY + 80, FL.load)}</g>
    ${node("bronze")}${node("silver")}${node("gold")}${node("diamond")}
    <g data-t="models" role="switch" tabindex="0" aria-checked="${FL.models}" aria-label="Run the data models" class="${mod ? "" : "off"}"><rect class="ring" x="${mx - 70}" y="${my - 27}" width="140" height="54" rx="12" stroke="var(--mut)" style="stroke-width:2.5"/>
      <text x="${mx - 54}" y="${my - 4}" font-size="13" font-weight="700">Data models</text><text class="m" x="${mx - 54}" y="${my + 14}" font-size="11.5">${m.total ? `${fmt(m.ok)} of ${fmt(m.total)} ok` : "run in silver"}</text>${sw(mx + 28, my + 3, FL.models)}</g>
    ${arrow("bronze", "silver")}${arrow("silver", "gold")}${arrow("gold", "diamond")}</svg></div>
  <div class="fgo"><div><div class="fst">${chain ? '<span class="mut" style="font-weight:400">Chain</span>' : '<span class="mut" style="font-weight:400">Only this step</span>'} ${P.steps.map(s => LCOL[s] ? `<span style="color:var(${LCOL[s]})">${s}</span>` : `<span>${s}</span>`).join("<i>→</i>")}${chain ? "" : ' <button class="btn g" data-back style="padding:3px 10px;margin-left:8px">Back to the chain</button>'}</div>
    ${chain && d.note ? `<div style="font-size:13px;margin-top:5px" data-note>${esc(d.note)}</div>` : ""}<div class="mono mut" style="font-size:12px;margin-top:4px">${P.none ? "Turn on Load files or choose a later layer." : "python3 sweep.py " + P.cmd}</div></div>
    <button class="btn g" data-dry ${P.none ? "disabled" : ""}>Dry-run</button><button class="btn" data-run ${P.none ? "disabled" : ""}>${chain ? "Run chain" : P.copy ? "Copy" : "Promote"}</button></div>
  ${NT.length ? `<div class="setup" data-newt style="margin-top:12px"><div><b class="t">${fmt(NT.length)} new table${NT.length > 1 ? "s" : ""} will be created</b><span class="mono" style="font-size:12.5px;overflow-wrap:anywhere">${esc(NT.slice(0, 15).join(", "))}${NT.length > 15 ? ` and ${fmt(NT.length - 15)} more` : ""}</span><div class="mut" style="margin-top:3px;font-size:13px">The chain creates them in the layers that do not have them yet, with keys and indexes, before the rows move.</div></div></div>` : ""}`;
  const lr = $("#lr-b"), R = d.last; if (lr) lr.innerHTML = !R ? '<span class="mut">No chain has run yet.</span>' : `<div style="display:flex;gap:10px;flex-wrap:wrap;align-items:center;margin-bottom:10px">${pill(R.title, R.cls)}<span class="mut" style="font-size:13px">${esc(R.when)}</span></div>${R.rows.map(x => `<div class="lrr"><span>${ck(x[0])}</span><b>${esc(x[1])}</b><span>${esc(x[2])}${x[3] ? `<div class="mut" style="font-size:12.5px;margin-top:2px">${esc(x[3])}</div>` : ""}</span></div>`).join("")}`;
  const pick = (sel, f) => box.querySelectorAll(sel).forEach(g => { g.onclick = () => { const k = g.dataset.n || g.dataset.h || g.dataset.t; f(k); paintFlow(); const n = box.querySelector(`[data-n="${k}"],[data-h="${k}"],[data-t="${k}"]`); if (n && document.activeElement === document.body) n.focus({ focusVisible: false }); }; g.onkeydown = e => { if (e.key === "Enter" || e.key === " ") { e.preventDefault(); g.onclick(); } }; });
  pick("[data-n]", n => { FL.hop = ""; FL.until = n; }); pick("[data-h]", h => { FL.hop = FL.hop === h ? "" : h; }); pick("[data-t]", t => { if (FL.hop) FL.hop = ""; else FL[t] = !FL[t]; });
  const back = box.querySelector("[data-back]"); if (back) back.onclick = () => { FL.hop = ""; paintFlow(); };
  const go = dry => P.hop ? runAction(P.copy ? "copy" : "promote", { from: P.hop[0], to: P.hop[1], dry_run: dry }, `${P.copy ? "copy" : "promote"} ${P.hop.join(" → ")}`, { cmd: "python3 sweep.py " + P.cmd + (dry ? " --dry-run" : "") }) : runAction("chain", { until: P.until, skip_load: !FL.load, skip_models: P.skip, dry_run: dry }, `chain until ${P.until}`, { cmd: "python3 sweep.py " + P.cmd + (dry ? " --dry-run" : "") });
  box.querySelector("[data-dry]").onclick = () => go(true); box.querySelector("[data-run]").onclick = () => go(false);
}

V.promote = async () => {
  const tabs = `<div class="tabs">${[["promote", "Promote & Chain"], ["purge", "Purge deltas"]].map(([k, t]) => `<div class="${k === PT.tab ? "on" : ""}" data-pt="${k}">${esc(t)}</div>`).join("")}</div>`;
  after(() => document.querySelectorAll("[data-pt]").forEach(b => b.onclick = () => { PT.tab = b.dataset.pt; render(); }));
  if (PT.tab === "purge") { after(() => { RFN.purge = () => drawPurge(true); drawPurge(); }); return tabs + purgeTab(); }
  const m = await api("/api/promote/matrix");
  after(() => {
    RFN.extra = drawExtra; drawExtra();
    RFN.flow = () => drawFlow(true); drawFlow();
  });
  const cell = c => c ? `<div class="cell ${c.status === "ok" ? "ok" : c.status === "failed" ? "err" : "run"}" title="${esc(c.error || c.at)}">${c.status === "ok" ? "applied" : c.status}</div>` : '<div class="cell">—</div>';
  const fails = [];
  (m.seqs || []).forEach(s => (m.layers || []).forEach(l => { const c = (m.cells[l] || {})[s]; if (c && c.status === "failed") fails.push(`#${s} → ${l}: ${c.error || ""}`); }));
  return tabs + `<div class="card" data-rc="flow"><h3>Chain <span class="mut" style="text-transform:none">click a layer: the chain stops there · click an arrow: only that step</span></h3><div id="fl-b"><span class="mut">Loading…</span></div></div>
  <div class="card" id="lr" data-rc="last"><h3>Last run <span class="mut" style="text-transform:none">what worked, what failed and what is tried again</span></h3><div id="lr-b"></div></div>
  <div class="card" id="xl" data-rc="extra"><h3>Extra layers <span class="mut" style="text-transform:none">copies of gold or diamond · updated by promote from gold or by a new copy</span></h3><div id="xl-b"><span class="mut">Loading…</span></div></div>
  <div class="card" id="pm-wrap" data-rc="matrix"><h3>Delta × layer status matrix</h3>${Object.entries(m.cells || {}).filter(([, x]) => x && x.error).map(([l, x]) => x.error.startsWith("not filled yet") || noSetup(x.error) ? `<p class="mut" style="font-size:12px;margin-bottom:8px">${esc(l)}: ${noSetup(x.error) ? "not set up yet" : "not filled yet"}</p>` : `<div class="err" style="margin-bottom:8px">⚠ ${esc(l)}: ${esc(x.error)}</div>`).join("")}
   <table><tr><th>Delta seq</th>${(m.layers || []).map(l => `<th>${esc(l)}</th>`).join("")}</tr>${(m.seqs || []).map(s => `<tr><td class="mono">#${esc(s)}</td>${m.layers.map(l => `<td>${cell((m.cells[l] || {})[s])}</td>`).join("")}</tr>`).join("")}</table>
   ${fails.map(f => `<div class="err mono" style="margin-top:8px">${esc(f)}</div>`).join("")}</div>`;
};

/* ---- Table Explorer: every table on the left, one table in all layers on the right ---- */
let TB = { layer: "bronze", q: "", f: "", sel: null, tab: "columns", ob: null, open: new Set(), more: 0, d: null, x: null, n: 0 };
const TXF = [["", "All", () => true], ["bad", "Failed", x => x.status === "FAILED"], ["rej", "With rejects", x => x.rejects], ["lag", "Not promoted", x => x.lag], ["new", "Never loaded", x => !x.status], ["fresh", "New", x => x.fresh], ["nokey", "No key", x => x.nokey]];
const TXN = 400, txKey = x => x.schema + "." + x.table, txDot = x => x.status === "FAILED" ? "err" : !x.status ? "" : x.rejects ? "warn" : "ok";
V.tables = async () => {
  const d = await api("/api/tables" + (RF === "*" ? "?refresh=1" : "")); if (d.error) return err(d);
  TB.d = d; const has = k => k && d.tables.some(x => txKey(x) === k);
  if (!has(TB.sel)) { const f = d.tables.find(x => x.status === "FAILED") || d.tables.find(x => x.status) || d.tables[0]; TB.sel = f ? txKey(f) : null; if (f) TB.open.add(f.schema); }
  after(() => {
    RFN.list = async () => { const n = await api("/api/tables?refresh=1"); if (n.error) throw new Error(n.error); TB.d = n; txList(); };
    RFN.detail = () => txLoad(true);
    const s = $("#tb-q"); s.oninput = () => { TB.q = s.value; TB.more = 0; txList(); };
    txList(); txLoad(); const on = document.querySelector(".txr.on"); if (on) on.scrollIntoView({ block: "nearest" });
  });
  return `<div class="tx"><div class="card txl" data-rc="list"><div class="top"><input id="tb-q" class="ts" placeholder="🔍 search schema.table…" value="${esc(TB.q)}" spellcheck="false"><div class="chips" id="tx-c"></div>${Object.entries(d.errors).map(([l, e]) => `<div style="font-size:12px;margin-top:8px">${errLine(e, l)}</div>`).join("")}</div><div class="txs" id="tx-l"></div></div>
   <div>${TB.sel ? '<div class="card" data-rc="detail"><div id="tx-h"><span class="mut">Loading…</span></div><div id="tx-t" hidden></div></div>' : '<div class="card mut">There are no tables yet. They appear after the first apply-ddl or load.</div>'}</div></div>`;
};
function txList() {
  const box = $("#tx-l"); if (!box) return;
  const all = TB.d.tables, q = TB.q.trim().toLowerCase(), S = q ? all.filter(x => txKey(x).toLowerCase().includes(q)) : all, L = S.filter(TXF.find(f => f[0] === TB.f)[2]), by = new Map();
  L.forEach(x => { if (!by.has(x.schema)) by.set(x.schema, []); by.get(x.schema).push(x); });
  $("#tx-c").innerHTML = TXF.map(([k, n, f]) => `<button class="chip ${TB.f === k ? "on" : ""}" data-f="${k}">${n}<b>${fmt(S.filter(f).length)}</b></button>`).join("");
  let left = TXN + TB.more, cut = 0;                           // a search can match thousands of tables: draw some hundred, the rest on demand
  box.innerHTML = [...by].map(([s, l]) => { const open = !!q || !!TB.f || TB.open.has(s), show = open ? l.slice(0, Math.max(0, left)) : []; if (open) { left -= show.length; cut += l.length - show.length; }
    return `<div class="txg" data-g="${esc(s)}" role="button" tabindex="0" aria-expanded="${open}"><span>${open ? "▾" : "▸"}</span>${esc(s)}${l.some(x => x.status === "FAILED") ? '<span class="dot err" title="A load failed"></span>' : ""}<span class="n">${fmt(l.length)}</span></div>`
      + show.map(x => `<div class="txr ${txKey(x) === TB.sel ? "on" : ""}" data-tbl="${esc(txKey(x))}" role="button" tabindex="0" title="${esc(txKey(x))}"><span class="dot ${txDot(x)}"></span><span class="mono">${esc(x.table)}${x.fresh ? ' <span class="kdx" style="color:var(--run);background:var(--runbg)">new</span>' : ""}</span><small>${x.rows === null ? "—" : big(x.rows)}</small></div>`).join(""); }).join("")
    + (cut ? `<div style="padding:10px 14px"><button class="btn g" data-more>Show ${fmt(Math.min(cut, TXN))} more of ${fmt(cut)}</button></div>` : "") || '<div class="mut" style="padding:14px">No tables match.</div>';
  $("#tx-c").querySelectorAll("[data-f]").forEach(b => b.onclick = () => { TB.f = b.dataset.f; TB.more = 0; txList(); });
  const act = (sel, f) => box.querySelectorAll(sel).forEach(e => { e.onclick = () => f(e); e.onkeydown = k => { if (k.key === "Enter" || k.key === " ") { k.preventDefault(); f(e); } }; });
  act("[data-g]", e => { const s = e.dataset.g; if (q || TB.f) return; if (!TB.open.delete(s)) TB.open.add(s); txList(); });
  act("[data-tbl]", e => { TB.sel = e.dataset.tbl; TB.layer = "bronze"; TB.parts = false; box.querySelectorAll(".txr.on").forEach(x => x.classList.remove("on")); e.classList.add("on"); txLoad(); });
  act("[data-more]", () => { TB.more += TXN; txList(); });
}
async function txLoad(strict) {
  if (!TB.sel || !$("#tx-h")) return; const n = ++TB.n, at = TB.sel.indexOf("."), t0 = setTimeout(() => { if (n === TB.n && $("#tx-t")) $("#tx-t").style.opacity = .5; }, 200);
  let x; try { x = await api("/api/tables/page?" + new URLSearchParams({ schema: TB.sel.slice(0, at), table: TB.sel.slice(at + 1), layer: TB.layer })); } catch (e) { x = { error: e.message }; }
  clearTimeout(t0); if (n !== TB.n || !$("#tx-h")) return; $("#tx-t").style.opacity = "";
  if (x.error) { if (strict) throw new Error(x.error); $("#tx-h").innerHTML = errLine(x.error); $("#tx-t").hidden = true; return; }
  if (TB.layer === "bronze" && !x.layers[0].there) { const f = x.layers.find(l => l.there); if (f) { TB.layer = f.name; return txLoad(strict); } }      // a table that a data model writes starts in silver
  TB.x = x; txPage();
}
const MIX = [["rows_inserted", "inserts", "--p1"], ["rows_updated", "updates", "--p2"], ["rows_unchanged", "unchanged", "--line"], ["rows_duplicates", "duplicates", "--mut"], ["rows_rejected", "rejected", "--p3"]];
/* Keys & objects: what belongs to the table in every layer, from the list of the Objects Explorer. It is read after the page is drawn */
const TXS = { pk: "pk", uk: "pk", check: "alter", index: "index", fk: "fk", trigger: "triggers" };      // the stages of `oracle load-obj`
async function txObjects(again) {
  const f = TB.sel; if (!again && TB.ob && TB.ob.f === f && Date.now() - TB.ob.at < 60000) return;
  TB.ob = { f, at: Date.now(), d: TB.ob && TB.ob.f === f ? TB.ob.d : null }; let d; try { d = await api("/api/objects/table?" + new URLSearchParams({ table: f })); } catch (e) { d = { error: e.message }; }
  if (TB.sel !== f || !$("#tx-h")) return; TB.ob = { f, at: Date.now(), d }; if (TB.x && `${TB.x.schema}.${TB.x.table}` === f) txPage();
}
const shortT = t => String(t).replace("character varying", "varchar").replace(/^character\b/, "char").replace(" without time zone", "").replace("timestamp with time zone", "timestamptz");
const txOff = d => new Set([...(d.absent || []), ...(d.left || []), ...((TB.x || {}).layers || []).filter(l => !l.there).map(l => l.name)]);      // layers without the table: its keys come together with it
const txGone = d => d && !d.error ? d.layers.filter(l => !txOff(d).has(l)).map(l => [l, d.groups.flatMap(g => g.rows).filter(o => o[l] === "missing")]).filter(x => x[1].length) : [];      // [[layer, [missing objects]]]
function txKeys(d, track) {
  if (!d) return '<span class="mut"><span class="spin"></span>Reading the objects of all layers…</span>'; if (d.error) return /not in the list/.test(d.error) ? '<span class="mut">This table has no keys, indexes or other objects.</span>' : errLine(d.error);
  const L = d.layers, off = txOff(d), rows = d.groups.flatMap(g => g.rows), cell = v => `<td style="text-align:center">${v === "missing" ? pill("missing", "err") : v === "yes" ? '<span class="ok">✓</span>' : `<span class="mut">${v === "?" ? "?" : "–"}</span>`}</td>`, line = o => o.type === "fk" ? `${o.d1} → ${o.d2}` : o.d1;
  const own = o => track === "oracle" && TXS[o.type] || track === "vsam" && o.type === "pk", gone = txGone(d), none = L.filter(l => off.has(l));
  return (rows.length ? `<table><tr><th>Object</th><th>Name</th>${L.map(l => `<th style="text-align:center;color:var(${LCOL[l]})">${esc(l)}</th>`).join("")}</tr>${rows.map(o => `<tr><td>${esc(OBT[o.type][0])}</td><td class="mono" style="white-space:normal;overflow-wrap:anywhere">${esc(o.name)}${line(o) ? `<div class="mut" style="font-size:12px;margin-top:2px">${esc(line(o))}</div>` : ""}</td>${L.map(l => cell(off.has(l) && o[l] === "missing" ? "no" : o[l])).join("")}</tr>`).join("")}</table>` : '<span class="mut">This table has no keys, indexes or other objects.</span>')
    + (rows.length && none.length ? `<p class="mut" style="font-size:12.5px;margin-top:10px">The table is not in ${esc(pgAnd(none))}. Its keys and objects are created together with it.</p>` : "") + gone.map(([l, m]) => { const mine = m.filter(own), rest = m.length - mine.length; return `<div class="bn ${mine.length ? "run" : "warn"} act" style="margin-top:14px"><div><b>${mine.length ? `Create what is missing in ${esc(l)}, for this table only.` : `Missing in ${esc(l)}.`}</b><small>${mine.length ? `${esc(mine.slice(0, 3).map(o => o.name).join(", "))}${mine.length > 3 ? ` and ${fmt(mine.length - 3)} more` : ""}. No row is changed.` : ""}${rest ? ` ${mine.length ? `${fmt(rest)} more came` : "It came"} with an FE file or a data model: the FE Files page or the next promote brings ${rest > 1 ? "them" : "it"}.` : ""}</small></div>${mine.length ? `<button class="btn g" data-mk="${esc(l)}">Create missing objects…</button>` : ""}</div>`; }).join("");
}
function txCreate(l, d, track) {
  const own = d.groups.flatMap(g => g.rows).filter(o => o[l] === "missing" && (track === "vsam" ? o.type === "pk" : TXS[o.type])), st = track === "oracle" ? [...new Set(own.map(o => TXS[o.type]))] : [], stage = st.length === 1 ? st[0] : "", table = TB.sel;
  askDialog(`Create missing objects in ${l}`, `<p style="margin-bottom:10px">Creates ${fmt(own.length)} object${own.length === 1 ? "" : "s"} of <b class="mono">${esc(table)}</b> in <b style="color:var(${LCOL[l]})">${esc(l)}</b>. No row is changed. While a key or an index is built, writing to this table waits.</p><div class="log" style="white-space:pre-wrap;overflow-wrap:anywhere">python3 sweep.py ${track} load-obj --layer ${esc(l)}${stage ? " --stage " + stage : ""} --tables ${esc(table)}</div>`, "Create", async (dry, m) => {
    try { const x = await post("/api/action", { kind: "table_objects", params: { track, table, layer: l, stage, dry_run: dry } }); toast((x.demo ? "[demo] " : "") + "Started: " + x.command); m.remove(); document.dispatchEvent(new Event("jobstarted")); } catch (e) { toast(e.message, true); } });
}
function txParts(P, layer) {
  if (!P || P.error) return errLine((P || {}).error || "not readable"); const R = P.rows; if (!R.length) return `<span class="mut">This table has no partitions in ${esc(layer)}.</span>`;
  const col = (/\(([^()]*)\)/.exec(P.key) || [0, ""])[1], range = R.some(x => x.to), all = R.reduce((a, x) => a + (x.rows || 0), 0), top = R.reduce((a, x) => (x.rows || 0) > (a.rows || 0) ? x : a, R[0]), part = all ? Math.round(100 * (top.rows || 0) / all) : 0, show = TB.parts ? R : R.slice(0, 50);
  return `<table><tr><th>Partition</th><th>${esc(col)} ${range ? "from" : "values"}</th>${range ? "<th>to</th>" : ""}<th class="n">Rows</th><th class="n">Size</th></tr>${show.map(x => `<tr><td class="mono">${esc(x.name)}</td><td class="mono">${esc(x.from)}</td>${range ? `<td class="mono">${esc(x.to)}</td>` : ""}<td class="n">${x.rows === null ? "—" : big(x.rows)}</td><td class="n">${bytes(x.size)}</td></tr>`).join("")}</table>${show.length < R.length ? `<div style="margin-top:10px"><button class="btn g" id="tx-ap">Show all ${fmt(R.length)} partitions</button></div>` : ""}
    <p class="mut" style="font-size:12px;margin-top:10px">Row counts are estimates.</p>${R.length > 1 && all >= 1e6 && part >= 80 ? `<div class="bn warn" style="margin-top:12px"><b>${part}% of the rows are in one partition</b> (<span class="mono">${esc(top.name)}</span>). Its indexes are very large, so key checks there are slow.</div>` : ""}`;
}
function txPage() {
  const d = TB.x, L = d.layers.filter(l => !l.extra), X = d.layers.filter(l => l.extra && (l.there || l.error) && !/^not filled yet/.test(l.error || "")), cur = d.layers.find(l => l.name === d.layer), item = (TB.d.tables.find(x => txKey(x) === TB.sel) || {}), st = item.status;
  const word = l => l.error ? (noSetup(l.error) ? "not set up yet" : "not readable") : !l.there ? (item.fresh ? '<span class="run">will be created</span>' : l.expected ? "not there yet" : "not in this layer") : l.behind === null ? (l.seq ? `delta ${fmt(l.seq)}` : "") : l.behind ? `<span class="warn">${fmt(l.behind)} delta${l.behind > 1 ? "s" : ""} behind</span>` : "up to date";
  const rows = l => !l.there ? "" : l.rows === null ? "not counted" : big(l.rows) + " rows";
  const H = Array.isArray(d.history) ? d.history : [], total = H.length ? H[0].total : 0, C = Array.isArray(d.columns) ? d.columns : [], P = d.partitions || {}, rj = (d.rejects || {}).total || 0, ob = TB.ob && TB.ob.f === TB.sel ? TB.ob.d : null, box = $("#tx-t"); box.hidden = false;
  const fact = (a, b, more) => `<div><span>${a}</span><b>${b}</b>${more || ""}</div>`, last = H.find(h => h.status !== "FAILED") || H[0];
  $("#tx-h").innerHTML = `<div class="txh"><div style="flex:1;min-width:240px"><h2 class="mono"><span>${esc(d.schema)}.</span>${esc(d.table)}</h2><div class="txm">${item.fresh ? pill("new table", "run") : ""}${d.track ? pill(d.track === "model_output" ? "data model" : d.track, "") : ""}${st === "FAILED" ? pill("last load failed", "err") : st === "SUCCESS" ? pill("last load ok", "ok") : st === "" ? pill("never loaded", "") : ""}${d.insert_only ? `<span title="Oracle only sends new rows: they are inserted, never updated (SWEEP_INSERT_ONLY_TABLES)">${pill("inserts only", "run")}</span>` : ""}${txGone(ob).map(([l, m]) => pill(`${m.some(o => o.type === "pk") ? "primary key" : `${fmt(m.length)} object${m.length > 1 ? "s" : ""}`} missing in ${l}`, "err")).join("")}</div></div><button class="btn d" id="tb-reset">⟲ Reset table…</button></div>
    <div class="lsw" role="group" aria-label="Layer">${L.concat(X).map(l => `<button class="${l.name === d.layer ? "on" : ""} ${l.there ? "" : "no"}" data-jl="${esc(l.name)}" style="--lc:var(${LCOL[l.name] || "--fg"})" title="${esc(l.error || "Show " + l.name)}"><b>${esc(l.name)}</b><small>${[rows(l), word(l)].filter(Boolean).join(" · ") || "&nbsp;"}</small></button>`).join("")}</div>
    <div class="fact" style="margin-top:16px">${cur.there ? fact("Rows (estimate)", cur.rows === null ? "not counted" : big(cur.rows), '<div id="tx-c1"><button class="btn g" id="tx-n">Get Exact Count</button></div>') + fact("Size", bytes(cur.size)) + fact("Partitions", cur.parts ? fmt(cur.parts) : "none") : ""}${fact(d.layer === "bronze" ? "Loads" : "Promotes", fmt(total))}${d.layer === "bronze" ? fact("Rejected rows", rj ? `<a href="#loads" data-go="rejects" data-v="${esc(TB.sel)}" id="tx-rj" title="Open the rejected rows of this table">${fmt(rj)}</a>` : "0") : ""}${last ? fact(d.layer === "bronze" ? "Last load" : "Last promote", esc(whenT(last.at))) : ""}${cur.there ? fact("Key", esc(d.pk.join(", ") || "none")).replace("<b>", '<b class="mono">') : ""}</div>`;
  document.querySelectorAll("#tx-h [data-jl]").forEach(e => { e.onclick = () => { TB.layer = e.dataset.jl; TB.parts = false; txLoad(); }; });
  if ($("#tx-rj")) $("#tx-rj").onclick = e => { e.preventDefault(); GO.rejects(TB.sel); location.hash = "loads"; };
  $("#tb-reset").onclick = () => resetDialog(TB.sel);
  const c = $("#tx-n"); if (c) c.onclick = async () => { const o = $("#tx-c1"); c.disabled = true; c.textContent = "Counting…"; try { const r = await api("/api/count?" + new URLSearchParams({ layer: cur.name, schema: d.schema, table: d.table })); if (r.error) throw new Error(r.error); o.innerHTML = `<div style="margin-top:4px;font-size:13px"><b style="font-size:13px" class="ok">${fmt(r.count)}</b> <span class="mut" style="display:inline">exact, ${r.seconds} s</span></div>`; } catch (x) { o.innerHTML = errLine(x.message); } };
  const tabs = [["columns", "Columns", C.length], ["keys", "Keys & objects", ob && !ob.error ? ob.groups.reduce((a, g) => a + g.rows.length, 0) : ""], ["parts", "Partitions", (P.rows || []).length], ["loads", d.layer === "bronze" ? "Loads" : "Loads & promotes", total]];
  const mix = h => { const M = MIX.filter(m => h[m[0]]); return M.length ? `<div class="mixb">${M.map(m => `<i style="flex:${h[m[0]]} 0 0;background:var(${m[2]})"></i>`).join("")}</div><div class="mixl">${M.map(m => `<span><i style="background:var(${m[2]})"></i>${fmt(h[m[0]])} ${m[1]}</span>`).join("")}</div>` : '<div class="mut" style="font-size:12px;margin-top:3px">no rows</div>'; };
  const what = h => { const p = /^promote:\/\/([^/]+)\/.*#(\w+)$/.exec(h.uri || ""), again = /^rejected rows loaded again/.test(h.message || ""), bad = h.status === "FAILED";
    return `<b>${bad ? '<span class="err">Failed</span>' : h.status !== "SUCCESS" ? esc(h.status.toLowerCase()) : p ? "Promoted" : again ? "Rejected rows loaded again" : "Loaded"}</b>${p ? `<span class="mut">from ${esc(p[1])}, ${p[2] === "full" ? "the whole table" : p[2] === "model" ? "changes of the data model" : "delta " + esc(p[2])}</span>` : s3f(h.uri)}`; };
  const body = TB.tab === "loads" ? (d.history && d.history.error ? errLine(d.history.error) : H.length ? `<div class="tl">${H.map(h => `<div class="lv ${h.status === "FAILED" ? "bad" : h.status === "SUCCESS" ? "" : "old"}"><div class="t">${what(h)}<span class="mut w">${esc(h.at)}${h.sec ? " · " + dur(h.sec) : ""}</span></div>${h.status === "FAILED" ? `<div class="err" style="font-size:13px;margin-top:5px;overflow-wrap:anywhere">${esc(h.message)}</div>` : mix(h)}</div>`).join("")}</div>${total > H.length ? `<p class="mut" style="font-size:12px">The newest ${H.length} of ${fmt(total)}. All of them: Loads &amp; Monitor, Load log.</p>` : ""}` : `<span class="mut">Nothing was loaded into this table in ${esc(d.layer)} yet.</span>`)
    : TB.tab === "keys" ? txKeys(ob, d.track) : TB.tab === "parts" ? txParts(P, d.layer)
      : d.columns && d.columns.error ? errLine(d.columns.error) : C.length ? `<table><tr><th class="n" style="width:44px">#</th><th>Column</th><th>Type</th>${C.some(x => x.source) ? `<th>${d.track === "vsam" ? "Copybook type" : "Oracle type"}</th>` : ""}<th>Default</th><th>Key</th><th>Nullability</th></tr>${C.map((x, i) => `<tr><td class="n mut">${i + 1}</td><td class="mono"><b>${esc(x.name)}</b></td><td class="mono" title="${esc(x.type)}">${esc(shortT(x.type))}</td>${C.some(y => y.source) ? `<td class="${x.source ? "mono" : "mut"}">${x.source ? esc(x.source) : x.added ? "added by SWEEP" : "—"}</td>` : ""}<td class="mono">${esc(x.default || "")}</td><td>${d.pk.includes(x.name) ? pill("primary key", "run") : ""}</td><td class="mut">${x.nullable ? "NULL" : "NOT NULL"}</td></tr>`).join("")}</table>` : `<span class="mut">The table is not in ${esc(d.layer)}.</span>`;
  box.innerHTML = `<div class="tabs" style="margin:20px 0 14px">${tabs.map(([k, n, c]) => `<div class="${TB.tab === k ? "on" : ""}" data-tab="${k}" role="button" tabindex="0">${n} <span class="mut" style="font-size:12px">${c === "" ? "" : fmt(c)}</span></div>`).join("")}<span class="shw">showing <b style="color:var(${LCOL[d.layer] || "--fg"})">${esc(d.layer)}</b></span></div><div style="overflow-x:auto">${body}</div>`;
  box.querySelectorAll("[data-tab]").forEach(b => { b.onclick = () => { TB.tab = b.dataset.tab; txPage(); }; b.onkeydown = k => { if (k.key === "Enter") b.onclick(); }; });
  box.querySelectorAll("[data-mk]").forEach(b => b.onclick = () => txCreate(b.dataset.mk, ob, d.track)); if ($("#tx-ap")) $("#tx-ap").onclick = () => { TB.parts = true; txPage(); };
  txObjects();
}
/* a load, reset or reload was started from this page: look again when it is probably done */
document.addEventListener("jobstarted", () => { if (!$("#tx-h") || ME.demo) return; [4000, 12000, 30000].forEach(t => setTimeout(() => { if (!$("#tx-h") || document.querySelector(".modal")) return; if (RFN.list) RFN.list().catch(() => { }); txLoad(); }, t)); });

/* ---- FE Files: all files on the left, the chosen file on the right; a file goes to silver, then gold, then diamond ---- */
const FEX = { sel: "", q: "", f: "", tab: "", layer: "" };      // tab "" = the failed statements when there are any, else the file
const feT = f => { const m = /^FE0*(\d+)_(.*)\.sql$/.exec(f) || [0, "?", f], w = m[2].split("_"), k = w[0].toLowerCase(), t = [w[0]].concat(w.slice(1)).join(" "); return { no: m[1], kind: ["create", "alter", "drop", "rename"].includes(k) ? k : "", title: t[0].toUpperCase() + t.slice(1) }; };
const KDC = { create: ["--ok", "--okbg"], alter: ["--run", "--runbg"], drop: ["--err", "--errbg"], rename: ["--warn", "--warnbg"] }, feKd = k => k ? `<span class="kdx" style="color:var(${KDC[k][0]});background:var(${KDC[k][1]})">${k}</span>` : "";
const FEDT = '<span class="kdx" style="color:var(--warn);background:var(--warnbg)" title="This file inserts or changes rows">data</span>';
/* apply the FE files that are due in a layer, or try them (dry): files that change rows in diamond need the typed confirmation */
function feRun(d, to, from, dry) {
  const ok = f => ["PENDING", "FAILED", "CHANGED"].includes(f[to]), L = d.files.filter(f => ok(f) && (!from || ["APPLIED", "PARTLY"].includes(f[from]))), data = d.data || [], n = L.length, nd = L.filter(f => data.includes(f.file)).length;
  const prof = LAYERS.indexOf(to) > 3 ? "diamond" : to, not = f => ((d.only || {})[f.file] || [prof]).indexOf(prof) < 0, live = LAYERS.indexOf(to) >= 3, chg = L.filter(f => f[to] === "CHANGED"), files = `${n} file${n === 1 ? "" : "s"}`, m = document.createElement("div"), had = document.activeElement; m.className = "modal";
  m.innerHTML = `<div class="card few" role="dialog"><h2>${dry ? "Dry run: " + files + " in " : `Apply ${files} to `}${esc(to)}</h2><div class="mut" style="font-size:13.5px">${dry ? "All statements are tried in the database and rolled back: nothing is written. The log shows what would fail." : n ? `They are applied in this order, statement by statement. After an error SWEEP goes on and lists it at the end. What already exists is skipped.` : "No file is due."}</div>
    ${n ? `<div class="fwl">${L.map(f => { const t = feT(f.file); return `<div title="${esc(f.file)}"><span class="nb">${esc(t.no)}</span><span>${esc(t.title)}${not(f) ? ` <small class="mut">not for ${esc(to)}: skipped</small>` : ""}</span>${data.includes(f.file) ? FEDT : ""}${feKd(t.kind)}</div>`; }).join("")}</div>` : '<div style="height:14px"></div>'}
    ${chg.length ? `<p style="margin-bottom:12px;font-size:13px"><b class="warn">Changed:</b> of ${esc(chg.map(f => "FE" + feT(f.file).no).join(", "))} only the new or changed statements are applied.</p>` : ""}
    <div data-ph hidden><p class="err" style="margin:0 0 6px"><b>${nd === 1 ? "One of these files changes" : nd + " of these files change"} rows in ${esc(to.toUpperCase())}, ${to === "diamond" ? "the live database" : "an extra layer"}.</b> Type <b>${esc(ME.confirm_phrase)}</b> to confirm:</p><input data-cf style="width:100%;margin-bottom:14px" autocomplete="off" aria-label="Confirmation"></div>
    <div class="log" data-cmd style="margin-bottom:16px"></div><div style="display:flex;gap:8px;justify-content:flex-end"><button class="btn g" data-x>Cancel</button><button class="btn ${live && !dry ? "d" : ""}" data-go>${dry ? "Start dry run" : `Apply ${files}`}</button></div></div>`;
  const $m = s => m.querySelector(s), go = $m("[data-go]"), cf = $m("[data-cf]");
  const close = () => { m.remove(); document.removeEventListener("keydown", key); if (had && had.isConnected) had.focus({ preventScroll: true }); }, key = e => { if (e.key === "Escape") close(); };
  const mark = () => { const ask = nd > 0 && live && !dry; $m("[data-ph]").hidden = !ask; go.disabled = !n || ask && cf.value.trim() !== ME.confirm_phrase;
    $m("[data-cmd]").textContent = `python3 sweep.py fe-ddl apply --layer ${to}${dry ? " --dry-run" : ""}`; };
  const run = async () => { go.disabled = true; try { const r = await post("/api/action", { kind: "fe", params: { op: "apply", layer: to, dry_run: dry || undefined }, confirm: cf.value }); toast((r.demo ? "[demo] " : "") + "Started: " + r.command + " (see Jobs & Logs)"); close(); document.dispatchEvent(new Event("jobstarted")); } catch (e) { toast(e.message, true); mark(); } };
  m.addEventListener("input", mark); m.addEventListener("mousedown", e => { if (e.target === m) close(); }); document.addEventListener("keydown", key); $m("[data-x]").onclick = close; go.onclick = run;
  document.body.appendChild(m); mark(); $m("[data-x]").focus();
}
const shq = t => /^[\w@%+=:,.\/-]+$/.test(t) ? t : "'" + t.replace(/'/g, "'\"'\"'") + "'";      // a word of a shell command, in quotes when it needs them
function feAgain(f, d, lay) {                                       // e.g. a data file whose table was still empty on day 1
  const t = feT(f.file), main = d.layers.filter(l => LAYERS.slice(1, 4).includes(l) && !["PENDING", "error", "not set up"].includes(f[l])), rows = (d.data || []).includes(f.file);
  const m = askDialog(`Apply FE${t.no} again`, `<p>All statements of <b class="mono" style="overflow-wrap:anywhere">${esc(f.file)}</b> are applied again. What already exists is skipped.</p><p class="mut" style="margin:10px 0">Useful for a file that changes rows, when its table received its first rows later.</p>
    <b>Layers</b><div style="display:flex;gap:18px;margin:8px 0 14px;flex-wrap:wrap">${main.map(l => `<label style="display:flex;gap:8px;align-items:center"><input type="checkbox" data-l="${esc(l)}" ${l === lay ? "checked" : ""}> <b style="color:var(${LCOL[l]})">${esc(l)}</b></label>`).join("")}</div>
    <div class="log" data-cmd style="white-space:pre-wrap;overflow-wrap:anywhere"></div><div data-ph hidden><p class="err" style="margin:12px 0 6px"><b>This file changes rows in DIAMOND, the live database.</b> Type <b>${esc(ME.confirm_phrase)}</b> to confirm:</p><input data-cf style="width:100%" autocomplete="off" aria-label="Confirmation"></div>`, "Apply again", async dry => {
    try { for (const l of on()) await post("/api/action", { kind: "fe", params: { op: "apply", layer: l, file: f.file, again: true, dry_run: dry || undefined }, confirm: cf.value }); toast(`Started for ${on().join(", ")} (see Jobs & Logs)`); m.remove(); document.dispatchEvent(new Event("jobstarted")); } catch (e) { toast(e.message, true); } });
  const cf = m.querySelector("[data-cf]"), on = () => [...m.querySelectorAll("[data-l]:checked")].map(x => x.dataset.l);
  const mark = () => { const L = on(), ask = rows && L.includes("diamond"); m.querySelector("[data-ph]").hidden = !ask; m.querySelector("[data-cmd]").textContent = L.map(l => `python3 sweep.py fe-ddl apply --layer ${l} --file ${shq(f.file)} --again`).join("\n") || "Choose a layer.";
    m.querySelector("[data-dry]").disabled = !L.length; m.querySelector("[data-go]").disabled = !L.length || ask && cf.value.trim() !== ME.confirm_phrase; };
  m.oninput = mark; mark();
}
V.fe = async () => {                                          // one layer at a time: its files on the left, the chosen file on the right
  const d = await api("/api/fe"); if (d.error) return err(d);
  const F = d.files, errs = d.errors || {}, L = d.layers.filter(l => !/^not filled yet/.test(errs[l] || "")); if (!L.includes(FEX.layer)) FEX.layer = L[0];
  const lay = FEX.layer, main = LAYERS.slice(1, 4), from = main.includes(lay) ? main[main.indexOf(lay) - 1] : "gold", isIn = s => ["APPLIED", "CHANGED", "PARTLY"].includes(s), nFiles = n => `${fmt(n)} file${n === 1 ? "" : "s"}`;
  const info = f => ((d.info || {})[f.file] || {})[lay] || {}, sta = f => ((d.stat || {})[f.file] || {})[lay], fst = f => ((d.failed || {})[f.file] || {})[lay] || [], isData = f => (d.data || []).includes(f.file);
  const st = f => /^not applicable/.test(info(f).message || "") ? "skip" : ["FAILED", "PARTLY"].includes(f[lay]) ? "bad" : f[lay] === "CHANGED" ? "chg" : f[lay] === "PENDING" ? "new" : "ok", early = f => from && !isIn(f[from]);      // early: the layer before does not have it yet
  const due = F.filter(f => ["PENDING", "FAILED", "CHANGED"].includes(f[lay]) && !early(f)).length;
  const G = [["bad", "Failed", "err", "✕"], ["chg", "Changed", "warn", "+"], ["new", "Waiting", "", "…"], ["ok", "Applied", "ok", "✓"], ["skip", "Not for this layer", "", "–"]], g = k => G.find(x => x[0] === k), nOf = k => F.filter(f => st(f) === k).length;
  if (FEX.f && !nOf(FEX.f)) FEX.f = ""; if (!F.some(f => f.file === FEX.sel && (!FEX.f || st(f) === FEX.f))) { FEX.sel = ((G.map(x => F.find(f => st(f) === x[0] && (!FEX.f || x[0] === FEX.f))).find(Boolean)) || {}).file || ""; FEX.tab = ""; }
  const cur = () => F.find(f => f.file === FEX.sel), sql = {}, chgs = {}, tags = f => isData(f) ? " " + FEDT : "";
  const word = f => { const k = st(f), x = sta(f) || [0, 0, 0], v = info(f); return k === "bad" ? `<span class="err">${fmt(x[2])} failed</span> · ${fmt(x[0])} passed` : k === "chg" ? `${fmt(((d.fresh || {})[f.file] || {})[lay] || 0)} new or changed` : k === "new" ? (early(f) ? `waits for ${esc(from)}` : "ready to apply") : k === "skip" ? "skipped" : `${fmt(x[0])} passed${v.at ? " · " + esc(v.at.slice(0, 10)) : ""}`; };
  const item = f => { const t = feT(f.file), x = g(st(f)); return `<button type="button" class="fxr" data-fe="${esc(f.file)}" title="${esc(f.file)}"><span class="no">${esc(t.no)}</span><b>${esc(t.title)}</b><small>${word(f)}</small><span class="fxi ${x[2]}" title="${x[1]}">${x[3]}</span></button>`; };
  const list = () => { const q = FEX.q.trim().toLowerCase(), hit = f => !q || `${f.file} ${feT(f.file).title}`.toLowerCase().includes(q);
    $("#fe-c").innerHTML = [["", "All"], ...G.map(x => [x[0], x[1]])].filter(x => !x[0] || nOf(x[0])).map(([k, n]) => `<button type="button" class="chip ${FEX.f === k ? "on" : ""}" data-ff="${k}">${esc(n)}<b>${k ? nOf(k) : F.length}</b></button>`).join("");
    $("#fe-l").innerHTML = G.map(([k, n]) => { const l = F.filter(f => st(f) === k && hit(f) && (!FEX.f || FEX.f === k)); return l.length ? `<div class="fxg"><span>${n}</span><span>${l.length}</span></div>${l.map(item).join("")}` : ""; }).join("") || '<div class="mut" style="padding:16px">No file matches.</div>'; mark(); };
  const mark = () => document.querySelectorAll("[data-fe]").forEach(e => { const on = e.dataset.fe === FEX.sel; e.classList.toggle("on", on); e.setAttribute("aria-pressed", on); });
  const fails = f => fst(f).map(x => `<div class="fxf"><div class="hd"><span class="mono">Lines ${esc(x[0])}</span><button type="button" class="lk" data-line="${esc(String(x[0]).split(" ")[0])}">Show in the file</button></div><div class="er">${esc(x[1])}</div><div class="so"><b>Solution:</b> ${esc(x[2]).replace(/`([^`]+)`/g, "<code>$1</code>")}</div></div>`).join("") + (sta(f) && sta(f)[2] > fst(f).length ? `<p class="mut">${fmt(sta(f)[2] - fst(f).length)} more in the Excel report</p>` : "");
  const code = f => { const s = sql[f.file]; if (!s) return '<div class="mut">Loading…</div>'; if (s.error) return `<div class="err">⚠ ${esc(s.error)}</div>`; const no = new Set(); fst(f).forEach(x => { const [a, b] = String(x[0]).split(" to ").map(Number); for (let n = a; n <= (b || a); n++) no.add(n); });
    return `<div class="log fxc">${s.sql.split("\n").map((l, i) => `<div class="${no.has(i + 1) ? "bad" : ""}" data-ln="${i + 1}"><i>${i + 1}</i><span>${esc(l) || " "}</span></div>`).join("")}</div>${s.cut ? '<p class="mut" style="margin-top:8px">The file is longer: the File Explorer shows all of it.</p>' : ""}`; };
  const changes = f => { const c = chgs[f.file]; if (!c) return '<div class="mut">Loading…</div>'; if (c.error) return `<div class="err">⚠ ${esc(c.error)}</div>`; const W = { added: "ok", changed: "warn", dropped: "err" }, R = c.rows.filter(r => r.layers.includes(lay));
    return `${R.length ? `<table><tr><th>What</th><th>Kind</th><th>Object</th></tr>${R.map(r => `<tr><td>${pill(r.action, W[r.action])}</td><td>${esc(r.kind)}</td><td class="mono">${esc(r.object)}</td></tr>`).join("")}</table>${c.cut ? '<p class="mut" style="margin-top:8px">Only the first 500 changes are shown.</p>' : ""}` : `<p class="mut">This file has not changed the structure of ${esc(lay)}.</p>`}${isData(f) ? '<p class="mut" style="margin-top:10px">This file also changes rows. Rows are not listed here.</p>' : ""}`; };
  const detail = () => { const f = cur(); if (!f) return '<div class="mut">Choose a file on the left.</div>'; const t = feT(f.file), k = st(f), x = sta(f), n = fst(f).length, v = info(f), ran = isAdmin() && isIn(f[lay]) || f[lay] === "FAILED", tab = FEX.tab || (n ? "bad" : "sql");
    const say = { bad: `${fmt((x || [0, 0, n])[2] || n)} statement${((x || [0, 0, n])[2] || n) === 1 ? "" : "s"} failed`, chg: "new or changed statements wait", new: early(f) ? `waits: ${esc(from)} does not have this file yet` : "ready to apply", ok: "applied", skip: "not for this layer" }[k];
    return `<div class="fxd"><span class="fxo ${g(k)[2]}">${g(k)[3]}</span><div><h2 class="fxh">FE${esc(t.no)} · ${esc(t.title)}${tags(f)}</h2><div class="fxw"><b style="color:var(${LCOL[lay] || "--fg"});text-transform:capitalize">${esc(lay)}</b>: ${say}${v.at && !["new", "skip"].includes(k) ? ` <span class="mut">· ${esc(v.at.slice(0, 16))}</span>` : ""}</div><div class="mut mono" style="font-size:12.5px;overflow-wrap:anywhere">${esc(f.file)}</div></div></div>
      ${((d.notes || {})[f.file] || []).map(n => `<div class="warn" style="font-size:12.5px;margin-bottom:10px;overflow-wrap:anywhere">⚠ ${esc(n)}</div>`).join("")}
      ${x ? `<div class="fxn"><div><b>${fmt(x[0] + x[1] + x[2])}</b><span>statements</span></div><div><b class="ok">${fmt(x[0])}</b><span>passed</span></div><div><b class="mut">${fmt(x[1])}</b><span>skipped, exist already</span></div><div><b class="${x[2] ? "err" : "mut"}">${fmt(x[2])}</b><span>failed</span></div></div>` : ""}
      <div class="tabs fxt">${[...(n ? [["bad", `FAILED STATEMENTS ${pill(fmt(x && x[2] || n), "err")}`]] : []), ["sql", "SQL FILE"], ["chg", "CHANGES"]].map(([k, w]) => `<div role="button" tabindex="0" class="${k === tab ? "on" : ""}" data-ft="${k}">${w}</div>`).join("")}</div>
      <div id="fe-p">${tab === "bad" ? fails(f) : tab === "chg" ? changes(f) : code(f)}</div>${ran ? `<div style="display:flex;gap:8px;flex-wrap:wrap;margin-top:14px">${n ? `<button type="button" class="btn" data-again-bad>Apply the ${(x && x[2] || n) === 1 ? "failed statement" : fmt(x && x[2] || n) + " failed statements"} again</button>` : ""}<button type="button" class="btn g" data-again-all>Apply this file again…</button></div>` : ""}`; };
  const need = async () => { const f = cur(); if (!f) return; const n = fst(f).length, tab = FEX.tab || (n ? "bad" : "sql"), box = tab === "sql" ? sql : tab === "chg" ? chgs : null; if (!box || box[f.file]) return;
    const r = await api(`/api/fe/${tab === "sql" ? "sql" : "changes"}?name=` + encodeURIComponent(f.file)).catch(e => ({ error: e.message })); box[f.file] = r; if (cur() === f && $("#fe-d")) paint(); };
  const paint = () => { const p = $("#fe-d"); if (!p) return; p.innerHTML = detail(); need(); };
  const line = n => { FEX.tab = "sql"; paint(); const go = k => { const e = document.querySelector(`#fe-d [data-ln="${n}"]`); if (e) { const b = e.parentElement; b.scrollTop += e.getBoundingClientRect().top - b.getBoundingClientRect().top - 60; } else if (k) setTimeout(() => go(k - 1), 150); }; go(20); };
  const oops = errs[lay] ? (noSetup(errs[lay]) ? setupCard(esc(lay)) : `<div class="card">${errLine(errs[lay], lay)}</div>`) : "";
  after(() => {
    const q = $("#fe-q"); q.oninput = () => { FEX.q = q.value; if (!oops) list(); }; document.querySelectorAll("[data-fl]").forEach(b => b.onclick = () => { FEX.layer = b.dataset.fl; FEX.tab = ""; render(); });
    if ($("#fe-go")) $("#fe-go").onclick = () => feRun(d, lay, from || ""); $("#fe-dry").onclick = () => feRun(d, lay, from || "", true); $("#fe-xl").onclick = () => { location.href = "/api/fe/report"; };
    if (oops || !F.length) return; list(); paint(); $("#fe-c").onclick = e => { const b = e.target.closest("[data-ff]"); if (b) { FEX.f = b.dataset.ff; const c = cur(); if (FEX.f && c && st(c) !== FEX.f) { FEX.sel = (F.find(f => st(f) === FEX.f) || {}).file || ""; FEX.tab = ""; } list(); paint(); } };
    $("#fe-l").onclick = e => { const b = e.target.closest("[data-fe]"); if (!b) return; FEX.sel = b.dataset.fe; if (FEX.tab !== "chg") FEX.tab = ""; mark(); paint(); if (innerWidth <= 1000) $("#fe-d").scrollIntoView({ block: "start", behavior: "smooth" }); };
    const act = e => { const f = cur(), b = e.target.closest("[data-ft]"), l = e.target.closest("[data-line]"); if (b) { FEX.tab = b.dataset.ft; paint(); } else if (l) line(l.dataset.line); else if (e.target.closest("[data-again-all]")) feAgain(f, d, lay);
      else if (e.target.closest("[data-again-bad]")) { const live = LAYERS.indexOf(lay) >= 3 && isData(f); runAction("fe", { op: "apply", layer: lay, file: f.file }, `FE${feT(f.file).no}: failed statements in ${lay}`, { cmd: `python3 sweep.py fe-ddl apply --layer ${lay} --file ${shq(f.file)}`, live: live && lay }); } };
    $("#fe-d").onclick = act; $("#fe-d").onkeydown = e => { if ((e.key === "Enter" || e.key === " ") && e.target.matches("[data-ft]")) { e.preventDefault(); act(e); } };
  });
  return `<div data-rc="fe">${gbar(`<input id="fe-q" class="ts" placeholder="🔍 search…" value="${esc(FEX.q)}" spellcheck="false" aria-label="Search">`,
      `<span class="sw2 fxy" role="group" aria-label="Layer">${L.map(l => `<button type="button" data-fl="${esc(l)}" class="${l === lay ? "on" : ""}" aria-pressed="${l === lay}" style="--lc:var(${LCOL[l] || "--fg"})">${esc(l)}</button>`).join("")}</span><span class="chips" id="fe-c"></span>`,
      `<button type="button" class="btn g" id="fe-dry" ${due && !oops ? "" : "disabled"} title="Try the files that are due in ${esc(lay)}: nothing is written">Dry Run…</button><button type="button" class="btn g" id="fe-xl" ${F.length ? "" : "disabled"} title="Excel report of all layers">⬇ Excel</button>${due && !oops ? `<button type="button" class="btn ${lay === "diamond" ? "d" : ""}" id="fe-go">Apply ${nFiles(due)}…</button>` : ""}`)}</div>
   ${oops || (F.length ? '<div class="tx fxx"><div class="card txl"><div class="fxl" id="fe-l"></div></div><div><div class="card" id="fe-d"></div></div></div>' : '<div class="card mut">There are no FE files in the folder fe_ddl.</div>')}`;
};

/* ---- interactive graph: dependency graph and lineage (hover = highlight related, click = focus like an ERD) ---- */
function buildGraph(M, mode, ov) {
  const lin = mode === "lineage", prod = {}, nodes = {}, edges = [], mcol = {}, seen = {}, base = lin ? 2 : 0;
  M.forEach(m => m.outputs.forEach(t => { prod[t] = m.name; }));
  const stc = m => m.last ? ({ SUCCESS: "var(--ok)", FAILED: "var(--err)", RUNNING: "var(--run)" })[m.last.status] || "var(--mut)" : "var(--mut)";
  const cnt = (t, l) => { if (!ov || !ov.map) return l === "bronze" ? "bronze" : l; const e = ov.map[t] && ov.map[t][l]; return e ? (e.rows == null ? "rows ?" : "~" + big(e.rows) + " rows") : "missing"; };
  const miss = (t, l) => !!(ov && ov.map && !(ov.map[t] && ov.map[t][l]));
  const tcol = t => prod[t] ? mcolOf(prod[t]) + 1 : base;
  const mcolOf = n => { if (mcol[n] !== undefined) return mcol[n]; if (seen[n]) return base + 1; seen[n] = 1; const m = M.find(x => x.name === n); let c = base; m.inputs.forEach(t => { c = Math.max(c, tcol(t)); }); return (mcol[n] = c + 1); };
  M.forEach(m => mcolOf(m.name));
  const maxc = Math.max(base, ...M.map(m => mcol[m.name] + 1)), tabs = [...new Set(M.flatMap(m => m.inputs.concat(m.outputs)))].sort();
  const nid = t => (lin ? "silver:" : "t:") + t, add = (id, o) => { nodes[id] = Object.assign({ id }, o); };
  tabs.forEach(t => {
    if (!prod[t]) {
      if (lin) {
        add("src:" + t, { label: t, sub: "Oracle / VSAM → S3", col: 0, c: "var(--mut)", kind: "src", table: t, layer: "bronze" });
        add("bronze:" + t, { label: t, sub: cnt(t, "bronze"), col: 1, c: miss(t, "bronze") ? "var(--err)" : "var(--b)", kind: "table", layer: "bronze", table: t });
        add("silver:" + t, { label: t, sub: cnt(t, "silver"), col: 2, c: miss(t, "silver") ? "var(--err)" : "var(--s)", kind: "table", layer: "silver", table: t });
        edges.push(["src:" + t, "bronze:" + t], ["bronze:" + t, "silver:" + t]);
      } else add("t:" + t, { label: t, sub: "input table", col: 0, c: "var(--s)", kind: "table", layer: "silver", table: t });
    } else {
      add(nid(t), { label: t, sub: lin ? cnt(t, "silver") : "output table", col: mcol[prod[t]] + 1, c: lin && miss(t, "silver") ? "var(--err)" : "var(--s)", kind: "table", layer: "silver", table: t });
      if (lin) {
        add("gold:" + t, { label: t, sub: cnt(t, "gold"), col: maxc + 1, c: miss(t, "gold") ? "var(--err)" : "var(--g)", kind: "table", layer: "gold", table: t });
        add("diamond:" + t, { label: t, sub: cnt(t, "diamond"), col: maxc + 2, c: miss(t, "diamond") ? "var(--err)" : "var(--a)", kind: "table", layer: "diamond", table: t });
        edges.push([nid(t), "gold:" + t], ["gold:" + t, "diamond:" + t]);
        extraL().filter(x => ov && ov.map && !(ov.errors || {})[x]).forEach(x => { add(x + ":" + t, { label: t, sub: x + " · " + cnt(t, x), col: maxc + 2, c: miss(t, x) ? "var(--err)" : `var(${LCOL[x]})`, kind: "table", layer: x, table: t }); edges.push(["gold:" + t, x + ":" + t]); });
      }
    }
  });
  M.forEach(m => {
    add("m:" + m.name, { label: m.name, sub: m.last ? m.last.status + " · " + (m.last.at || "") : "never run", col: mcol[m.name], c: stc(m), kind: "model", model: m });
    m.inputs.forEach(t => edges.push([nid(t), "m:" + m.name]));
    m.outputs.forEach(t => edges.push(["m:" + m.name, nid(t)]));
    (m.depends_on || []).forEach(dn => { if (M.some(x => x.name === dn) && !m.inputs.some(t => prod[t] === dn)) edges.push(["m:" + dn, "m:" + m.name]); });
  });
  const label = c => lin ? (c === 0 ? "Source / S3" : c === 1 ? "Bronze" : c === 2 ? "Silver" : c === maxc + 1 ? "Gold" : c === maxc + 2 ? (extraL().length ? "Diamond · extra layers" : "Diamond") : (c - 3) % 2 === 0 ? "Model" : "Silver · model output") : (c % 2 === 0 ? "Tables" : "Models");
  return { nodes, edges, label };
}
function graphClosure(g, id) {
  const out = new Set([id]), walk = (from, to) => { const q = [id]; while (q.length) { const x = q.pop(); g.edges.forEach(e => { if (e[from] === x && !out.has(e[to])) { out.add(e[to]); q.push(e[to]); } }); } };
  walk(0, 1); walk(1, 0); return out;
}
function graphLayout(g, keep) {
  const ns = Object.values(g.nodes).filter(n => !keep || keep.has(n.id)), cols = [...new Set(ns.map(n => n.col))].sort((a, b) => a - b), rowH = 64, pos = {};
  const by = {}; ns.forEach(n => (by[n.col] = by[n.col] || []).push(n));
  const maxN = Math.max(1, ...cols.map(c => by[c].length));
  cols.forEach((c, ci) => {
    const list = by[c], bary = n => { const ys = g.edges.filter(e => e[1] === n.id && pos[e[0]]).map(e => pos[e[0]].y); return ys.length ? ys.reduce((a, b) => a + b, 0) / ys.length : 1e9; };
    list.sort((a, b) => (ci ? bary(a) - bary(b) : 0) || a.label.localeCompare(b.label));
    const off = (maxN - list.length) * rowH / 2;
    list.forEach((n, i) => { pos[n.id] = { x: 10 + ci * 250, y: 34 + off + i * rowH, col: c }; });
  });
  return { ns, pos, cols, w: 10 + cols.length * 250 - 40, h: 34 + maxN * rowH + 10 };
}
function drawGraph(el, g, opts = {}) {
  const st = opts.st || { pin: null }; if (st.pin && !g.nodes[st.pin]) st.pin = null;
  const render = () => {
    const keep = st.pin ? graphClosure(g, st.pin) : null, L = graphLayout(g, keep), W = 206, Hh = 48;
    const es = g.edges.filter(e => L.pos[e[0]] && L.pos[e[1]]);
    el.innerHTML = `<div class="gbar">${st.pin ? `<button class="btn g" data-all>← Show all</button><span class="mut">Focused on <b>${esc(g.nodes[st.pin].label)}</b> and everything upstream / downstream of it. Click it again to go back.</span>` : '<span class="mut">Hover a box to highlight what is related to it · click one to focus on it (ERD view)</span>'}</div>
    <div class="gscroll"><svg width="${L.w + 40}" height="${L.h}" viewBox="0 0 ${L.w + 40} ${L.h}"><defs><marker id="ar" viewBox="0 0 8 8" refX="7" refY="4" markerWidth="7" markerHeight="7" orient="auto"><path d="M0,0 L8,4 L0,8 z" fill="var(--mut)"/></marker></defs>
    ${L.cols.map((c, ci) => `<text x="${10 + ci * 250}" y="18" font-size="11" font-weight="600" style="fill:var(--mut)">${esc(g.label(c).toUpperCase())}</text>`).join("")}
    ${es.map(e => { const a = L.pos[e[0]], b = L.pos[e[1]], x1 = a.x + W, y1 = a.y + Hh / 2, x2 = b.x, y2 = b.y + Hh / 2, k = Math.max(30, (x2 - x1) / 2);
      return `<path class="ge" data-a="${esc(e[0])}" data-b="${esc(e[1])}" d="M${x1},${y1} C${x1 + k},${y1} ${x2 - k},${y2} ${x2 - 3},${y2}" fill="none" stroke="var(--mut)" stroke-width="1.5" marker-end="url(#ar)"/>`; }).join("")}
    ${L.ns.map(n => { const p = L.pos[n.id]; return `<g class="gn" data-id="${esc(n.id)}"><rect x="${p.x}" y="${p.y}" width="${W}" height="${Hh}" rx="8" fill="var(--card)" stroke="${n.c}" stroke-width="${st.pin === n.id ? 3.5 : 1.8}"/>
      <text x="${p.x + 10}" y="${p.y + 20}" font-size="${Math.min(12, 330 / n.label.length).toFixed(1)}" font-weight="600">${esc(n.label)}</text><text x="${p.x + 10}" y="${p.y + 37}" font-size="10" style="fill:var(--mut)">${esc(n.sub)}</text><title>${esc(n.label)} · ${esc(n.sub)}</title></g>`; }).join("")}</svg></div>`;
    const hl = id => {
      const cl = id ? graphClosure(g, id) : null;
      el.querySelectorAll(".gn").forEach(x => x.classList.toggle("dim", !!cl && !cl.has(x.dataset.id)));
      el.querySelectorAll(".ge").forEach(x => { const inn = !!cl && cl.has(x.dataset.a) && cl.has(x.dataset.b); x.classList.toggle("hl", inn); x.classList.toggle("dim", !!cl && !inn); });
    };
    el.querySelectorAll(".gn").forEach(x => { x.onmouseenter = () => hl(x.dataset.id); x.onmouseleave = () => hl(null);
      x.onclick = () => { st.pin = st.pin === x.dataset.id ? null : x.dataset.id; render(); if (opts.onSelect) opts.onSelect(st.pin ? g.nodes[st.pin] : null); }; });
    const all = el.querySelector("[data-all]"); if (all) all.onclick = () => { st.pin = null; render(); if (opts.onSelect) opts.onSelect(null); };
  };
  render();
}

/* ---- column-level lineage (curated mappings from data_models/lineage/*.lineage.json) ---- */
let CLS = { data: null, table: "", dir: "both", q: "", schema: "", stale: null };
const reEsc = x => x.replace(/[.*+?^${}()|[\]\\]/g, "\\$&");
const tMatch = (pat, name) => pat === name || (pat.includes("<schema>") && new RegExp("^" + reEsc(pat).replace("<schema>", "[a-z0-9_]+") + "$", "i").test(name));
const tOf = id => id.slice(0, id.lastIndexOf(".")), cOf = id => id.slice(id.lastIndexOf(".") + 1);
const CL_COL = { key: "var(--run)", copy: "var(--s)", derived: "var(--g)", constant: "var(--mut)", audit: "var(--mut)", source: "var(--b)" };
function colModel(d) {
  const ent = {}, edges = [], nodes = {};
  d.models.forEach(m => m.columns.forEach(c => {
    ent[c.target] = Object.assign({ model: m.file }, c);
    nodes[c.target] = 1;
    c.sources.forEach(sr => { nodes[sr] = 1; edges.push([sr, c.target]); });
  }));
  const depth = {}, seen = {}, dep = id => { if (depth[id] !== undefined) return depth[id]; if (seen[id]) return 0; seen[id] = 1; let m = 0; edges.forEach(e => { if (e[1] === id) m = Math.max(m, dep(e[0]) + 1); }); return (depth[id] = (m === 0 && ent[id]) ? 1 : m); };
  Object.keys(nodes).forEach(dep);
  return { ent, edges, ids: Object.keys(nodes), depth };
}
function colGraph(cm, table, dir, qs) {
  const q = qs.trim().toLowerCase();
  const seeds = cm.ids.filter(id => (!table || tOf(id) === table) && (!q || cOf(id).toLowerCase().includes(q) || (!table && id.toLowerCase().includes(q))));
  const keep = new Set(seeds), walk = (a, b) => { const st = seeds.slice(); while (st.length) { const x = st.pop(); cm.edges.forEach(e => { if (e[a] === x && !keep.has(e[b])) { keep.add(e[b]); st.push(e[b]); } }); } };
  if (dir !== "down") walk(1, 0); if (dir !== "up") walk(0, 1);
  const nodes = {}, bad = CLS.stale || {};
  [...keep].forEach(id => { const e = cm.ent[id], st = bad[id];
    nodes[id] = { id, label: cOf(id), sub: tOf(id), col: cm.depth[id] || 0, c: st === "missing" ? "var(--err)" : CL_COL[e ? e.type : "source"], kind: "col", ent: e || null, ref: id, stale: st }; });
  const edges = cm.edges.filter(e => keep.has(e[0]) && keep.has(e[1]));
  return { nodes, edges, label: c => (c === 0 ? "Source columns" : "Level " + c), seeds };
}
async function colView(keep) {
  if (!keep || !CLS.st) CLS.st = { pin: null };
  const host = $("#cl-g"); if (!host) return;
  if (!CLS.data) { host.innerHTML = '<span class="mut">Loading…</span>'; try { CLS.data = await api("/api/lineage"); } catch (e) { host.innerHTML = `<span class="err">⚠ ${esc(e.message)}</span>`; return; } if (CLS.data.error) { host.innerHTML = `<span class="err">⚠ ${esc(CLS.data.error)}</span>`; return; } render(); return; }
  const cm = colModel(CLS.data), g = colGraph(cm, CLS.table, CLS.dir, CLS.q), info = $("#dm-info");
  const show = n => { if (!info) return; if (!n) { info.innerHTML = ""; return; } const e = n.ent;
    info.innerHTML = `<div class="card"><h3>${esc(n.ref)}</h3>${e ? `<table><tr><td class="mut">Type</td><td><span class="pill">${esc(e.type)}</span></td></tr><tr><td class="mut">Model</td><td class="mono">${esc(e.model)}</td></tr><tr><td class="mut">Built from</td><td class="mono">${esc(e.sources.join(", ") || "— (no source column)")}</td></tr><tr><td class="mut">Rule</td><td>${esc(e.expr)}</td></tr></table>` : '<span class="mut">Source column — read by a model; it is not written by any model.</span>'}</div>`; };
  if (!g.seeds.length) host.innerHTML = '<span class="mut">Choose a table (or type part of a column name) to see where its columns come from and what they feed.</span>';
  else drawGraph(host, g, { onSelect: show, st: CLS.st });
  const rows = Object.values(cm.ent).filter(e => (!CLS.table || tOf(e.target) === CLS.table) && (!CLS.q || cOf(e.target).toLowerCase().includes(CLS.q.toLowerCase())));
  const mp = $("#cl-map"); if (mp) mp.innerHTML = rows.length ? `<table><tr><th>Column</th><th>Type</th><th>Built from</th><th>Rule</th><th>Model</th>${CLS.stale ? "<th>In database</th>" : ""}</tr>${rows.map(e => `<tr><td class="mono">${esc(tOf(e.target) === CLS.table ? cOf(e.target) : e.target)}</td><td><span class="pill">${esc(e.type)}</span></td><td class="mono" style="max-width:340px;overflow-wrap:anywhere">${esc(e.sources.join(", ") || "—")}</td><td style="max-width:420px;overflow-wrap:anywhere">${esc(e.expr)}</td><td class="mono mut">${esc(e.model)}</td>${CLS.stale ? `<td>${CLS.stale[e.target] === "missing" ? '<span class="pill err">missing</span>' : CLS.stale[e.target] === "skip" ? '<span class="mut">not checked</span>' : '<span class="pill ok">✓</span>'}</td>` : ""}</tr>`).join("")}</table>` : '<span class="mut">No mapped columns for this selection.</span>';
}
async function colCheck() {
  const msg = $("#cl-msg"), cm = colModel(CLS.data), pick = CLS.table ? cm.ids.filter(id => tOf(id) === CLS.table) : cm.ids;
  const conc = t => t.includes("<schema>") ? (CLS.schema ? t.replace("<schema>", CLS.schema.trim().toLowerCase()) : null) : t, tabs = new Set(), map = {};
  pick.forEach(id => { const t = conc(tOf(id)); if (t && !/[{(]/.test(cOf(id))) { tabs.add(t); map[id] = t; } });
  if (!tabs.size) { msg.textContent = "Nothing to check: tables with <schema> need a schema typed in the Schema box."; return; }
  msg.textContent = "Checking silver…";
  const r = await api(`/api/columns?layer=silver&tables=${encodeURIComponent([...tabs].slice(0, 200).join(","))}`);
  if (r.error) { msg.textContent = "⚠ " + r.error; return; }
  const st = {}; let bad = 0;
  pick.forEach(id => { const t = map[id]; if (!t) { st[id] = "skip"; return; } const have = r.tables[t]; if (!have || !have.length) { st[id] = "missing"; bad++; } else st[id] = have.includes(cOf(id).toLowerCase()) ? "ok" : (bad++, "missing"); });
  CLS.stale = st; msg.innerHTML = bad ? `<span class="warn">⚠ ${bad} mapped column(s) not found in silver — the mapping may be out of date.</span>` : '<span class="ok">✓ every checked column exists in silver.</span>';
  colView();
}
function colTab() {
  if (CLS.data) { const cm = colModel(CLS.data); var tabs = [...new Set(Object.values(cm.ent).map(e => tOf(e.target)).concat(cm.ids.map(tOf)))].sort(); } else tabs = [];
  const miss = CLS.data && CLS.data.missing.length ? `<p class="mut" style="margin-top:8px">No column mapping yet for: ${esc(CLS.data.missing.join(", "))}</p>` : "";
  after(() => {
    const on = (id, ev, fn) => { const e = $(id); if (e) e[ev] = fn; };
    on("#cl-t", "onchange", e => { CLS.table = e.target.value; CLS.stale = null; colView(); });
    on("#cl-d", "onchange", e => { CLS.dir = e.target.value; colView(); });
    on("#cl-q", "oninput", e => { CLS.q = e.target.value; colView(); });
    on("#cl-s", "oninput", e => { CLS.schema = e.target.value; });
    on("#cl-chk", "onclick", colCheck);
    colView(!!RF);
  });
  return `${gbar(`<input id="cl-q" placeholder="🔍 search…" value="${esc(CLS.q)}" class="ts">`, `<select id="cl-t" style="max-width:300px"><option value="">Table: choose…</option>${tabs.map(t => `<option ${t === CLS.table ? "selected" : ""}>${esc(t)}</option>`).join("")}</select><select id="cl-d"><option value="both" ${CLS.dir === "both" ? "selected" : ""}>upstream + downstream</option><option value="up" ${CLS.dir === "up" ? "selected" : ""}>upstream only</option><option value="down" ${CLS.dir === "down" ? "selected" : ""}>downstream only</option></select>`,
    !isAdmin() ? "" : `<input id="cl-s" data-suggest="schema" placeholder="Schema to check" value="${esc(CLS.schema)}" style="width:150px;height:34px"><button class="btn g" id="cl-chk">Check against database</button><span id="cl-msg" class="mut"></span>`)}<div class="card" data-rc="columns"><h3>Column lineage <span class="mut" style="text-transform:none">documented mapping read from the model scripts (data_models/lineage) · hover to highlight, click to focus</span></h3>
  <div id="cl-g"></div><div class="mut" style="font-size:12px;margin-top:8px">Colour: <span style="color:var(--run)">■</span> key · <span style="color:var(--s)">■</span> copied · <span style="color:var(--g)">■</span> derived · <span style="color:var(--mut)">■</span> constant / audit · <span style="color:var(--b)">■</span> source column · <span style="color:var(--err)">■</span> not found in silver</div>${miss}</div>
  <div id="dm-info"></div><div class="card" id="cl-wrap" data-rc="colmap"><h3>Mapping table</h3><div id="cl-map"></div></div>`;
}
let DMS = { tab: "graph", st: null };
/* ---- Data Models > Models: the run order as a line of circles; a click opens the model in a pop-up ---- */
const DMX = { d: null, f: "", n: 0 };
const dmNo = m => (/^(?:dm)?0*(\d+)[_-]/i.exec(m.file) || [0, ""])[1], dmT = m => m.name.replace(/^dm\d+[_-]/i, "").replace(/_/g, " "), dmL = m => (dmNo(m) ? `DM${dmNo(m)} ` : "") + dmT(m);
const DMS_ST = { SUCCESS: ["ok", "--p1", "ok"], FAILED: ["failed", "--err", "err"], RUNNING: ["running", "--p2", "run"], SKIPPED: ["skipped", "--p3", "warn"], "": ["never run", "--mut", ""] };
const dmSt = m => { const s = String((m.last || {}).status || "").toUpperCase(); return ["OK", "DONE", "FINISHED"].includes(s) ? "SUCCESS" : s in DMS_ST ? s : s ? "FAILED" : ""; }, dmAt = m => m.last && m.last.at ? m.last.at.slice(5, 16) : "";
const dmWarn = m => (m.source === "scan" ? ["This script has no SWEEP_MODEL header. Its tables are guessed from the SQL. Add a header so that the order is right."] : []).concat((m.hints || []).map(h => `It reads ${h.table} from ${h.model}, but does not wait for it, so it could run too early. Add ${h.model} to depends_on in its header.`));
const TBI = '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" aria-hidden="true"><rect x="3" y="4" width="18" height="16" rx="2"/><path d="M3 10h18M9 10v10"/></svg>';
function dmSteps(M) {                                         // [[models of step 1], ...]: a model is one step after the last model it waits for
  const by = new Map(M.map(m => [m.name, m])), lv = new Map(), open = new Set();
  const level = m => { if (lv.has(m.name)) return lv.get(m.name); if (open.has(m.name)) return 0; open.add(m.name); const v = Math.max(-1, ...m.depends_on.filter(d => by.has(d)).map(d => level(by.get(d)))) + 1; open.delete(m.name); lv.set(m.name, v); return v; };
  const S = []; M.forEach(m => { const v = level(m); (S[v] = S[v] || []).push(m); });
  const num = m => +dmNo(m) || 1e6; S[0] && S[0].sort((a, b) => num(a) - num(b));
  S.slice(1).forEach((l, i) => { const row = new Map(S[i].map((m, k) => [m.name, k])), at = m => Math.min(1e6, ...m.depends_on.map(d => row.has(d) ? row.get(d) : 1e6)); l.sort((a, b) => at(a) - at(b) || num(a) - num(b)); });
  return { S, by, lv };
}
const dmLone = M => M.filter(m => !m.depends_on.some(d => M.some(x => x.name === d)) && !M.some(x => x.depends_on.includes(m.name)));
function dmRows(M, S) {                                       // the same steps as columns, but a model stands in the line of the model it waits for; null = empty place
  const lone = new Set(dmLone(M).length === M.length ? [] : dmLone(M)), row = new Map(), lvl = new Map(); S.forEach((l, i) => l.forEach(m => lvl.set(m.name, i))); let next = 0;
  const main = m => { const p = m.depends_on.filter(d => lvl.has(d)); return p.length ? p.reduce((a, b) => lvl.get(b) > lvl.get(a) ? b : a) : null; };
  const put = m => { row.set(m.name, next); const kids = M.filter(x => !row.has(x.name) && main(x) === m.name); if (!kids.length) next++; kids.forEach(k => { if (!row.has(k.name)) put(k); }); };
  S[0].filter(m => !lone.has(m)).forEach(put); M.forEach(m => { if (!row.has(m.name) && !lone.has(m)) put(m); });
  return S.map(l => { const a = []; l.filter(m => !lone.has(m)).forEach(m => { a[row.get(m.name)] = m; }); return Array.from(a, x => x || null); });
}
const dmRel = (M, name) => { const by = new Map(M.map(m => [m.name, m])), r = new Set([name]), up = n => by.get(n) && by.get(n).depends_on.forEach(d => { if (!r.has(d)) { r.add(d); up(d); } }), dn = n => M.forEach(m => { if (m.depends_on.includes(n) && !r.has(m.name)) { r.add(m.name); dn(m.name); } }); up(name); const u = new Set(r); dn(name); return new Set([...u, ...r]); };
async function dmLoad(strict) {
  const n = ++DMX.n, d = await api("/api/models"); if (d.error) { if (strict) throw new Error(d.error); return; }
  if (n !== DMX.n || !$("#dm-b")) return; DMX.d = d; dmPaint();
}
const dmTabs = () => `<div class="tabs">${[["graph", "Models"], ["lineage", "Table lineage"], ["columns", "Column lineage"]].map(([k, t]) => `<div class="${k === DMS.tab ? "on" : ""}" data-dmtab="${k}">${t}</div>`).join("")}</div>`;
function dmGraph(d) {
  DMX.d = d;
  after(() => {
    document.querySelectorAll("[data-dmtab]").forEach(e => e.onclick = () => { DMS.tab = e.dataset.dmtab; render(); });
    RFN.models = () => dmLoad(true);
    if ($("#dm-add")) $("#dm-add").onclick = dmAdd; if ($("#dm-run")) $("#dm-run").onclick = () => dmRun();
    dmPaint(); new ResizeObserver(dmLines).observe($("#dm-b"));
    timer = setInterval(() => { if (DMX.d && DMX.d.active && !ME.demo && !document.querySelector(".modal")) dmLoad().catch(() => { }); }, 5000);
  });
  return dmTabs() + `${gbar('', '<span class="chips" id="dm-c"></span>', isAdmin() ? '<button class="btn g" id="dm-add">＋ Add script…</button><button class="btn" id="dm-run">▶ Run due models…</button>' : "")}
    <div class="card" data-rc="models"><h3>Run order <span class="mut" style="text-transform:none">a line shows which model waits for which · click a model to open it</span></h3><div id="dm-b"></div></div>`;
}
function dmPaint() {
  const d = DMX.d, M = d.models, box = $("#dm-b"); if (!box) return; const { S, lv } = dmSteps(M), cnt = s => M.filter(m => dmSt(m) === s).length;
  const hit = m => !DMX.f || dmSt(m) === (DMX.f === "none" ? "" : DMX.f);
  if (DMX.f && !cnt(DMX.f === "none" ? "" : DMX.f)) DMX.f = "";
  $("#dm-c").innerHTML = [["", "All", M.length], ["FAILED", "Failed", cnt("FAILED")], ["SKIPPED", "Skipped", cnt("SKIPPED")], ["RUNNING", "Running", cnt("RUNNING")], ["none", "Never run", cnt("")]].filter(x => !x[0] || x[2]).map(([k, t, n]) => `<button class="chip ${DMX.f === k ? "on" : ""}" data-mf="${k}">${t}<b>${n}</b></button>`).join("");
  document.querySelectorAll("#dm-c [data-mf]").forEach(e => e.onclick = () => { DMX.f = e.dataset.mf; dmPaint(); });
  const node = m => { const s = dmSt(m), w = dmWarn(m).length || (m.warnings || []).length && m.source === "scan"; return `<button type="button" class="nd ${s === "SKIPPED" || !s ? "hol" : ""} ${hit(m) ? "" : "dim"}" data-c="${esc(m.name)}" style="--sc:var(${DMS_ST[s][1]})" title="${esc(m.file)}"><div class="cir">${esc(dmNo(m) || "•")}${w ? '<span class="wrn">⚠</span>' : ""}</div><div class="ttl">${esc(dmT(m))}</div><div class="inf"><b>${DMS_ST[s][0]}</b> ${esc(dmAt(m))}</div></button>`; }; box.innerHTML = (d.problem ? `<div class="setup" style="border-left-color:var(--err);margin-bottom:16px"><div><b class="t err">No data model can run now</b><span style="overflow-wrap:anywhere">${esc(d.problem)}</span><div class="mut" style="margin-top:4px">Correct the script in the File Explorer (Data models).</div></div></div>` : "") + (d.runs_error && !noSetup(d.runs_error) ? `<p class="warn" style="margin-bottom:12px">The last runs could not be read from silver: ${esc(d.runs_error)}</p>` : "")
    + ((d.notes || []).length ? `<div class="setup" data-notes style="border-left-color:var(--warn);margin-bottom:16px"><div><b class="t warn">${d.notes.length} warning${d.notes.length === 1 ? "" : "s"}. The models run anyway.</b>${d.notes.map(n => `<div style="margin-top:3px">• ${esc(n)}</div>`).join("")}</div></div>` : "") + (M.length ? `<div class="mtr"><svg></svg>${dmRows(M, S).map((l, i) => `<div class="mst" data-lv="${i}">${l.map(m => { if (!m) return '<div class="nd ndx" aria-hidden="true"></div>'; const s = dmSt(m), w = dmWarn(m).length || (m.warnings || []).length && m.source === "scan"; return `<button type="button" class="nd ${s === "SKIPPED" || !s ? "hol" : ""} ${hit(m) ? "" : "dim"}" data-c="${esc(m.name)}" style="--sc:var(${DMS_ST[s][1]})" title="${esc(m.file)}"><div class="cir">${esc(dmNo(m) || "•")}${w ? '<span class="wrn">⚠</span>' : ""}</div><div class="ttl">${esc(dmT(m))}</div><div class="inf"><b>${DMS_ST[s][0]}</b> ${esc(dmAt(m))}</div></button>`; }).join("")}</div>`).join("")}</div>${dmLone(M).length && dmLone(M).length < M.length ? `<div class="dvt" style="margin:6px 0 10px" data-lone>These models wait for no other model</div><div style="display:flex;flex-wrap:wrap">${dmLone(M).map(node).join("")}</div>` : ""}
      <div class="lgd">${Object.entries(DMS_ST).map(([k, x]) => `<span style="--c:var(${x[1]})"><i class="${k && k !== "SKIPPED" ? "full" : ""}"></i>${x[0]}</span>`).join("")}</div>` : '<span class="mut">There are no data model scripts yet. Add one, or put the files into the folder data_models.</span>');
  box.querySelectorAll("[data-c]").forEach(e => { e.onclick = () => dmOpen(e.dataset.c);
    const lit = on => { const r = on ? dmRel(M, e.dataset.c) : null; box.querySelectorAll("[data-c]").forEach(x => x.classList.toggle("dim", r ? !r.has(x.dataset.c) : !hit(M.find(m => m.name === x.dataset.c)))); box.querySelectorAll("path[data-fr]").forEach(p => p.classList.toggle("dim", !!r && !(r.has(p.dataset.fr) && r.has(p.dataset.to)))); };
    e.onmouseenter = e.onfocus = () => { if (M.length > 1 && !(e.matches(":focus") && !e.matches(":focus-visible, :hover"))) lit(true); }; e.onmouseleave = e.onblur = () => lit(false); });
  dmLines();
}
function dmLines() {
  const g = $("#dm-b .mtr"); if (!g) return; const M = DMX.d.models, R = g.getBoundingClientRect(), P = new Map(), foot = {}, rad = 27;
  g.querySelectorAll(".mst").forEach(s => { const q = s.getBoundingClientRect(), row = Math.round(q.top - R.top); foot[row] = Math.max(foot[row] || 0, s.lastElementChild.getBoundingClientRect().bottom - R.top);
    s.querySelectorAll("[data-c]").forEach(n => { const c = n.querySelector(".cir"), t = n.getBoundingClientRect(); P.set(n.dataset.c, { x: (t.left + t.right) / 2 - R.left, y: t.top - R.top + 4 + c.offsetHeight / 2, row, l: q.left - R.left, r: q.right - R.left, lv: +s.dataset.lv }); }); });
  const up = (n, s = new Set()) => { ((M.find(k => k.name === n) || {}).depends_on || []).forEach(d => { if (!s.has(d)) { s.add(d); up(d, s); } }); return s; }, E = M.flatMap(m => m.depends_on.filter(x => P.has(x) && !m.depends_on.some(o => o !== x && up(o).has(x))).map(x => ({ x, y: m.name, a: P.get(x), b: P.get(m.name), s: dmSt(M.find(k => k.name === x)) }))), lane = {}, chan = {}, near = e => e.a.row === e.b.row && e.b.lv - e.a.lv === 1, key = b => b.row + ":" + Math.round(b.l);
  E.filter(e => near(e) && Math.abs(e.a.y - e.b.y) >= 3).forEach(e => { const l = lane[key(e.b)] = lane[key(e.b)] || []; if (!l.includes(e.x)) l.push(e.x); }); Object.values(lane).forEach(l => l.sort((p, q) => P.get(q).y - P.get(p).y));
  E.filter(e => !near(e)).forEach(e => { const l = chan[e.a.row] = chan[e.a.row] || []; if (!l.includes(e.x)) l.push(e.x); });
  const poly = p => { const q = p.filter((v, i) => !i || Math.abs(v[0] - p[i - 1][0]) + Math.abs(v[1] - p[i - 1][1]) > .5); let d = `M${q[0]}`; for (let i = 1; i < q.length - 1; i++) { const [a, b, c] = [q[i - 1], q[i], q[i + 1]], l1 = Math.hypot(b[0] - a[0], b[1] - a[1]), l2 = Math.hypot(c[0] - b[0], c[1] - b[1]), k = Math.min(10, l1 / 2, l2 / 2); d += `L${b[0] + (a[0] - b[0]) * k / l1} ${b[1] + (a[1] - b[1]) * k / l1}Q${b} ${b[0] + (c[0] - b[0]) * k / l2} ${b[1] + (c[1] - b[1]) * k / l2}`; } return d + `L${q[q.length - 1]}`; };
  const draw = e => { const { a, b, s } = e, x1 = a.x + rad, x2 = b.x - rad; let p;
    if (near(e)) { const l = lane[key(b)] || [], v = b.l + (l.indexOf(e.x) - (l.length - 1) / 2) * 13; p = Math.abs(a.y - b.y) < 3 ? [[x1, a.y], [x2, a.y]] : [[x1, a.y], [v, a.y], [v, b.y], [x2, b.y]]; }
    else { const out = a.r > R.width - 40 ? R.width - 10 : a.r, inn = b.l < 40 ? 10 : b.l, k = chan[a.row].indexOf(e.x) % 3, y = foot[a.row] + 12 + k * 6; p = Math.abs(out - inn) < 12 ? [[x1, a.y], [out, a.y], [out, b.y], [x2, b.y]] : [[x1, a.y], [out, a.y], [out, y], [inn, y], [inn, b.y], [x2, b.y]]; }
    const c = s === "SUCCESS" ? "--p1" : s === "RUNNING" ? "--p2" : s === "FAILED" ? "--err" : "--line", ds = s === "FAILED" ? 'stroke-dasharray="2 9"' : s === "RUNNING" ? 'stroke-dasharray="9 8"' : "";
    return `<path data-fr="${esc(e.x)}" data-to="${esc(e.y)}" d="${poly(p)}" fill="none" stroke="var(${c})" stroke-width="5" stroke-linecap="round" ${ds}/>`; };
  g.querySelector("svg").innerHTML = E.sort((p, q) => (p.s === "SUCCESS") - (q.s === "SUCCESS")).map(draw).join("");
}
function dmOpen(name) {
  const old = $(".modal .pop"), M = DMX.d.models, m = M.find(x => x.name === name); if (!m) return; if (old) old.closest(".modal").close();
  const { S, by, lv } = dmSteps(M), s = dmSt(m), made = {}, next = M.filter(x => x.depends_on.includes(name)), prev = m.depends_on.map(d => by.get(d)).filter(Boolean), L = m.last || {}; M.forEach(x => x.outputs.forEach(o => { made[o] = x; }));
  const group = (l, k) => { const g = new Map(); l.forEach(x => { const [sc, n] = x.split("."); if (!g.has(n)) g.set(n, []); g.get(n).push(sc); }); const a = [...g].sort((p, q) => q[1].length - p[1].length), one = ([n, sc], i) => { const w = k === "rd" && sc.map(x => made[x + "." + n]).find(x => x && x !== m), tag = w ? "button" : "div";
      return `<${tag} class="tb ${k}" ${w ? `data-m="${esc(w.name)}"` : ""} ${i > 7 && a.length > 9 ? "hidden" : ""} title="${esc(sc.map(x => x + "." + n).join("\n"))}">${TBI}<div><b class="mono">${esc(n)}</b><div class="mut" style="font-size:12px;margin-top:2px">${sc.length > 1 ? sc.length + " schemas: " : ""}${esc(sc.slice(0, 3).join(", "))}${sc.length > 3 ? " +" + (sc.length - 3) : ""}</div></div>${w ? `<b style="color:var(--run);font-size:12px;white-space:nowrap">${dmNo(w) ? "DM" + dmNo(w) : esc(dmT(w))} ›</b>` : ""}</${tag}>`; };
    return a.map(one).join("") + (a.length > 9 ? `<button class="btn g" data-all>Show ${a.length - 8} more</button>` : "") || '<span class="mut">none</span>'; };
  const n = (l, w) => `${w} ${fmt(l.length)} table${l.length === 1 ? "" : "s"}`, go = (l, back) => l.length ? l.slice(0, 3).map(x => `<button class="btn g" data-m="${esc(x.name)}">${back ? "‹ " : ""}${esc(dmL(x))}${back ? "" : " ›"}</button>`).join("") + (l.length > 3 ? `+${l.length - 3}` : "") : back ? "Waits for no other model" : "No model waits for it";
  const msg = s === "FAILED" ? L.message || "failed; see the job log" : s === "SKIPPED" ? "Skipped: " + (L.message || "a model it waits for failed") : "", el = document.createElement("div"); el.className = "modal";
  el.innerHTML = `<div class="card pop" role="dialog" aria-label="${esc(dmL(m))}" style="--sc:var(${DMS_ST[s][1]})"><div class="ph"><span class="mono mut" style="font-size:12.5px;flex:1;overflow-wrap:anywhere">${esc(m.file)}</span><button class="btn g" data-col>Column lineage</button><button class="btn g" data-x aria-label="Close">✕</button></div>
    <div class="pb"><div class="spt"><svg></svg><div><h3>${n(m.inputs, "Reads")}</h3>${group(m.inputs, "rd")}</div><div class="bigm"><div class="mut" style="font-size:12px;font-weight:700">STEP ${lv.get(m.name) + 1} OF ${S.length}</div><div style="font-size:20px;font-weight:700;margin:6px 0 10px;overflow-wrap:anywhere">${esc(dmT(m))}</div>${pill(DMS_ST[s][0], DMS_ST[s][2])}<div class="mut" style="font-size:12.5px;margin:10px 0">${dmAt(m) ? "last run " + esc(dmAt(m)) + (L.mode ? " · " + esc(L.mode) : "") : ""}</div>
      ${msg && isAdmin() ? `<div class="msg ${s === "FAILED" ? "err" : "warn"}">${esc(msg)}</div>` : ""}${isAdmin() ? '<button class="btn g" data-dr>Dry-run</button> <button class="btn" data-run>▶ Run…</button>' : ""}</div><div><h3>${n(m.outputs, "Writes")}</h3>${group(m.outputs, "wr")}</div></div>${dmWarn(m).map(w => `<div class="warn" style="margin-top:14px;font-size:13px;overflow-wrap:anywhere">⚠ ${esc(w)}</div>`).join("")}</div>
    <div class="pf"><span>${go(prev, true)}</span><span>${go(next)}</span></div></div>`;
  const key = e => { if (e.key === "Escape" && !document.querySelector(".modal~.modal")) el.close(); }; el.close = () => { el.remove(); document.removeEventListener("keydown", key); window.removeEventListener("resize", lines); };
  const lines = () => { const q = el.querySelector(".spt"), B = q.getBoundingClientRect(), at = e => { const r = e.getBoundingClientRect(); return { l: r.left - B.left, r: r.right - B.left, y: (r.top + r.bottom) / 2 - B.top }; }, c = at(q.querySelector(".bigm")), curve = (x1, y1, x2, y2, v) => `<path d="M${x1} ${y1}C${x1 + 34} ${y1} ${x2 - 34} ${y2} ${x2} ${y2}" fill="none" stroke="var(${v})" stroke-width="2.5" opacity=".6"/>`;
    q.querySelector("svg").innerHTML = [...q.querySelectorAll(".tb.rd:not([hidden])")].map(e => { const a = at(e); return curve(a.r, a.y, c.l, c.y, "--run"); }).join("") + [...q.querySelectorAll(".tb.wr:not([hidden])")].map(e => { const a = at(e); return curve(c.r, c.y, a.l, a.y, "--p1"); }).join(""); };
  document.body.appendChild(el); document.addEventListener("keydown", key); window.addEventListener("resize", lines); lines();
  el.addEventListener("mousedown", e => { if (e.target === el) el.close(); }); el.querySelector("[data-x]").onclick = el.close; el.querySelector("[data-x]").focus({ preventScroll: true });
  el.querySelectorAll("[data-m]").forEach(e => e.onclick = () => dmOpen(e.dataset.m)); el.querySelectorAll("[data-all]").forEach(e => e.onclick = () => { e.parentElement.querySelectorAll("[hidden]").forEach(x => { x.hidden = false; }); e.remove(); lines(); });
  if (isAdmin()) { el.querySelector("[data-run]").onclick = () => { el.close(); dmRun(m); }; el.querySelector("[data-dr]").onclick = () => { el.close(); runAction("models", { op: "run", models: m.name, dry_run: true }, "Dry run: " + dmL(m), { cmd: `python3 sweep.py models run --models ${m.name} --dry-run` }); }; }
  el.querySelector("[data-col]").onclick = async () => { try { CLS.data = CLS.data || await api("/api/lineage"); } catch (e) { return toast(e.message, true); } const all = [...new Set(colModel(CLS.data).ids.map(tOf))], hit = m.outputs.map(o => [o, all.find(t => tMatch(t, o))]).find(x => x[1]); if (!hit) return toast("There is no column lineage for this model yet"); el.close(); Object.assign(CLS, { table: hit[1], q: "", stale: null }); if (hit[1].includes("<schema>")) CLS.schema = hit[0].split(".")[0]; DMS.tab = "columns"; render(); };
}
function dmRun(m) {                                           // m: one model; without it every model that has something new
  const sw = (k, t, h) => `<label style="display:flex;gap:11px;align-items:flex-start;margin:11px 0"><input type="checkbox" data-o="${k}"><span><b>${t}</b><div class="mut" style="font-size:12px;margin-top:2px">${h}</div></span></label>`;
  const box = askDialog(m ? "Run " + dmL(m) : "Run due models", `<p class="mut">${m ? "Runs this model if it has something to do." : "Runs every model that never succeeded, whose tables received new data, or that waits for a model that runs."} The models run in silver.</p>
    ${m && m.depends_on.length ? sw("with_deps", "Also the models it waits for", "each one only if it has something to do (--with-deps)") : ""}${sw("force", "Run even if nothing changed", "(--force)")}${sw("full", "Full run", "reads the whole tables instead of only the changes (--full)")}
    ${m ? "" : '<label style="display:flex;gap:11px;align-items:center;margin:13px 0"><span><b>Models at the same time</b> <span class="mut" style="font-size:12px">(--workers)</span></span><input type="number" min="1" max="16" value="1" data-w style="width:80px"></label>'}<div class="log" data-cmd style="margin-top:12px"></div>`, "Run", async (dry, b) => {
    try { const r = await post("/api/action", { kind: "models", params: { ...read(), dry_run: dry } }); toast((r.demo ? "[demo] " : "") + "Started: " + r.command + " (see Jobs & Logs)"); b.remove(); document.dispatchEvent(new Event("jobstarted")); } catch (e) { toast(e.message, true); } });
  const read = () => { const p = { op: "run" }; if (m) p.models = m.name; box.querySelectorAll("[data-o]:checked").forEach(e => { p[e.dataset.o] = true; }); const w = box.querySelector("[data-w]"); if (w && +w.value > 1) p.workers = +w.value; return p; };
  const show = () => { const p = read(); box.querySelector("[data-cmd]").textContent = "python3 sweep.py models run" + (p.models ? " --models " + p.models : "") + (p.with_deps ? " --with-deps" : "") + (p.full ? " --full" : "") + (p.force ? " --force" : "") + (p.workers ? " --workers " + p.workers : ""); };
  box.querySelectorAll("input").forEach(e => { e.oninput = show; }); show();
}
function dmAdd() {                                            // a new script is checked before it is saved
  const m = boxDialog("Add data model script", `<input type="file" accept=".py" data-f hidden><div data-p style="border:2px dashed var(--line);border-radius:12px;padding:26px;text-align:center"><button class="btn" data-c>Choose a Python file…</button><div class="mut" style="margin-top:9px;font-size:13px">or drop it here · SWEEP checks it before it is saved in the folder data_models</div></div><div data-r></div>`, '<button class="btn g" data-x>Cancel</button><button class="btn" data-go disabled>Add script</button>');
  m.firstElementChild.style.cssText = "width:min(680px,95vw);max-height:90vh;overflow:auto"; const f = m.querySelector("[data-f]"), res = m.querySelector("[data-r]"), go = m.querySelector("[data-go]"), drop = m.querySelector("[data-p]"); let file = null;
  const take = async x => { if (!x) return; file = x; go.disabled = true; drop.innerHTML = `<div style="display:flex;gap:14px;align-items:center;text-align:left">${fiI(x.name, 48)}<div style="flex:1;min-width:0"><b class="mono" style="font-size:15px;overflow-wrap:anywhere">${esc(x.name)}</b><div class="mut" style="font-size:12.5px;margin-top:3px">${bytes(x.size)}</div></div><button class="btn g" data-c>Choose another…</button></div>`; drop.style.cssText = "margin-bottom:12px"; wireC(); res.innerHTML = '<span class="mut">Checking…</span>';
    if (x.size > 700000) { res.innerHTML = '<span class="err">The file is larger than 700 kB. A data model script is a small text file.</span>'; return; }
    let c; try { c = await post("/api/explorer/model_check", { name: x.name, text: await x.text() }); } catch (e) { res.innerHTML = `<div class="err">⚠ ${esc(e.message)}</div>`; return; } if (file !== x) return;
    const warn = c.checks.some(k => k.state === "warn"); res.innerHTML = (c.exists ? `<div class="ckl"><span class="warn">!</span><div>A file with this name exists. If you add it, the old one moves to the Trash.</div></div>` : "") + c.checks.map(k => `<div class="ckl"><span class="${k.state}">${{ ok: "✓", warn: "!", err: "✕" }[k.state]}</span><div><span class="${k.state === "ok" ? "" : k.state}" ${k.state === "ok" ? "" : 'style="font-weight:600"'}>${esc(k.text)}</span>${k.hint ? `<div class="mut" style="font-size:12.5px;margin-top:3px">${esc(k.hint)}</div>` : ""}</div></div>`).join("");
    go.disabled = !c.ok; go.textContent = warn ? "Add anyway" : "Add script"; };
  const wireC = () => { m.querySelector("[data-c]").onclick = () => f.click(); }; wireC(); f.onchange = () => { take(f.files[0]); f.value = ""; };
  m.ondragover = e => { e.preventDefault(); }; m.ondrop = e => { e.preventDefault(); take(e.dataTransfer.files[0]); };
  go.onclick = () => { m.remove(); xpUpload([{ file, path: file.name }], "x-models:", { path: "data_models" }); };
}
document.addEventListener("jobstarted", () => { if (ME.demo) return; [4000, 12000, 30000].forEach(t => setTimeout(() => { if (document.querySelector(".modal")) return; if ($("#dm-b")) dmLoad().catch(() => { }); else if ($("#fe-d")) refresh("fe"); }, t)); });
V.models = async () => {
  const d = await api("/api/models"); if (d.error) return err(d);
  if (DMS.tab === "graph") return dmGraph(d);
  const M = d.models; if (!RF || !DMS.st) DMS.st = { pin: null };
  const info = async n => {
    const box = $("#dm-info"); if (!box) return; if (!n) { box.innerHTML = ""; return; }
    if (n.kind === "model") { const m = n.model; box.innerHTML = `<div class="card"><h3>Model · ${esc(m.name)}</h3><table><tr><td class="mut">File</td><td class="mono">${esc(m.file)}</td></tr><tr><td class="mut">Reads</td><td class="mono">${esc(m.inputs.join(", ") || "—")}</td></tr><tr><td class="mut">Writes</td><td class="mono">${esc(m.outputs.join(", ") || "—")}</td></tr><tr><td class="mut">Depends on</td><td class="mono">${esc((m.depends_on || []).join(", ") || "—")}</td></tr><tr><td class="mut">Last run</td><td>${m.last ? pill(m.last.status, sc(m.last.status)) + " <span class='mut'>" + esc(m.last.mode || "") + " · " + esc(m.last.at || "") + "</span>" + (m.last.message ? `<div class="mono mut">${esc(m.last.message)}</div>` : "") : '<span class="mut">never</span>'}</td></tr></table></div>`; return; }
    if (n.kind === "src") { box.innerHTML = `<div class="card"><h3>Source · ${esc(n.table)}</h3><span class="mut">Extracted from Oracle / VSAM, written to S3, then loaded into bronze.</span></div>`; return; }
    const [s, t] = n.table.split("."); if (!t || !isAdmin()) { box.innerHTML = ""; return; }
    box.innerHTML = `<div class="card"><h3>${esc(n.table)} · ${esc(n.layer)}</h3><span class="mut">Loading columns…</span></div>`;
    try { const x = await api(`/api/tables/detail?layer=${n.layer}&schema=${encodeURIComponent(s)}&table=${encodeURIComponent(t)}`);
      box.innerHTML = `<div class="card"><h3>${esc(n.table)} <span class="mut" style="text-transform:none">columns in ${esc(n.layer)} · ${esc(n.sub)}</span> <button class="btn g" data-tocol style="float:right;margin-top:-4px">Show column lineage →</button></h3>${Array.isArray(x.columns) && x.columns.length ? `<table><tr><th>Column</th><th>Type</th><th>Null</th></tr>${x.columns.map(c => `<tr><td class="mono">${esc(c.name)}${(x.pk || []).includes(c.name) ? ' <span class="pill ok">PK</span>' : ""}</td><td>${esc(c.type)}</td><td>${esc(c.nullable)}</td></tr>`).join("")}</table>` : `<span class="mut">${esc((x.columns && x.columns.error) || "No columns found in this layer.")}</span>`}</div>`;
      const tc = box.querySelector("[data-tocol]"); if (tc) tc.onclick = async () => { CLS.data = CLS.data || await api("/api/lineage"); const cm = colModel(CLS.data), all = [...new Set(cm.ids.map(tOf))]; const hit = all.find(t => tMatch(t, n.table)); CLS.table = hit || ""; CLS.q = ""; CLS.stale = null; if (hit && hit.includes("<schema>")) CLS.schema = n.table.split(".")[0]; DMS.tab = "columns"; render(); };
    } catch (e) { box.innerHTML = `<div class="card err">⚠ ${esc(e.message)}</div>`; }
  };
  setTimeout(async () => {
    document.querySelectorAll("[data-dmtab]").forEach(e => e.onclick = () => { DMS.tab = e.dataset.dmtab; render(); });
    const host = $("#dm-g"); if (!host) return;
    let ov = null;
    if (DMS.tab === "lineage") { host.innerHTML = '<span class="mut">Loading lineage…</span>'; try { OVD = OVD || await api("/api/overview_tables"); ov = { map: {}, errors: OVD.errors }; OVD.tables.forEach(t => { ov.map[t.schema + "." + t.table] = t; }); } catch (e) { ov = null; } }
    drawGraph(host, buildGraph(M, "lineage", ov), { onSelect: info, st: DMS.st });
  }, 0);
  const legend = '<div class="mut" style="font-size:12px;margin-top:8px">Border colour: <span style="color:var(--b)">■</span> bronze · <span style="color:var(--s)">■</span> silver · <span style="color:var(--g)">■</span> gold · <span style="color:var(--a)">■</span> diamond · <span style="color:var(--err)">■</span> missing in that layer · models: <span class="ok">■</span> ok <span class="err">■</span> failed <span class="run">■</span> running</div>';
  return dmTabs() + (DMS.tab === "columns" ? colTab()
    : `<div class="card" data-rc="graph"><h3>Detailed lineage <span class="mut" style="text-transform:none">source → S3 → bronze → silver → model → output → gold → diamond · row counts are estimates</span></h3><div id="dm-g"></div>${legend}</div><div id="dm-info"></div>`);
};


/* ---- Validate & Reconcile: the layers in a row, each with its last validation, and between two layers their last reconcile (/api/validation) ---- */
const VL = { tab: "main", sel: "bronze", exact: false, d: null }, VS = { only: "validation", track: "", layer: "", q: "", page: 1, sel: null, sheet: "", off: 0 };
const VST = { ok: ["complete", "ok"], warn: ["not complete", "warn"], err: ["not complete", "err"] }, VC = { ok: "--ok", warn: "--warn", err: "--err" };
const vlName = l => `<span style="color:var(${LCOL[l] || "--fg"})">${esc(l)}</span>`, plN = (n, a, b) => `${fmt(n)} ${n === 1 ? a : b}`;
const vlOpen = { files: n => plN(n, "file is", "files are") + " not loaded", rows: n => plN(n, "table has", "tables have") + " a different row count", ledger: n => plN(n, "table does", "tables do") + " not fit the load history", schemas: n => plN(n, "schema is", "schemas are") + " missing", tables: n => plN(n, "table is", "tables are") + " missing or different",
  columns: n => plN(n, "column is", "columns are") + " missing or different", keys: n => plN(n, "key or check is", "keys or checks are") + " missing", indexes: n => plN(n, "index is", "indexes are") + " missing", sequences: n => plN(n, "sequence is", "sequences are") + " missing", views: n => plN(n, "view is", "views are") + " missing", triggers: n => plN(n, "trigger is", "triggers are") + " missing",
  partitions: n => plN(n, "partition differs", "partitions differ"), objects: n => plN(n, "view, sequence or function is", "views, sequences or functions are") + " missing" };
V.validate = async () => {
  const tabs = pgTabs([["main", "Validation"], ["reports", "Reports"]], VL.tab, "data-vlt"), bind = () => document.querySelectorAll("[data-vlt]").forEach(e => e.onclick = () => { VL.tab = e.dataset.vlt; render(); });
  if (VL.tab === "reports") { const pane = await filesPane(VS, "Reports", "the Excel reports of validate and reconcile, the newest first · click a report to open it", "No reports yet. They appear after the first validate or reconcile."); after(bind); return tabs + pane; }
  const d = await api("/api/validation"); if (d.error) return err(d); VL.d = d;
  if (VL.sel.includes(">") ? !d.pairs.some(p => `${p.from}>${p.to}` === VL.sel) : !(VL.sel in d.layers)) VL.sel = "bronze";
  after(() => { bind(); RFN.vl = async () => { const x = await api("/api/validation"); if (x.error) throw new Error(x.error); VL.d = x; vlPaint(); }; vlPaint(); });
  return `${tabs}<div class="card" data-rc="vl"><h3>Is everything there? <span class="mut" style="text-transform:none">click a layer for its validation, a circle for the reconcile of the two layers</span></h3><div id="vl-c"></div></div><div id="vl-d"></div>`;
};
document.addEventListener("jobended", () => { if ($("#vl-c") && RFN.vl) RFN.vl().catch(() => { }); });
function vlPaint() {
  if (!$("#vl-c")) return; const D = VL.d, main = LAYERS.slice(0, 4), extra = extraL().filter(l => l in D.layers), at = x => esc(whenT(x.at));
  const node = l => { const x = D.layers[l], [t, c] = x ? VST[x.state] : ["not validated yet", ""]; return `<button type="button" class="vn ${VL.sel === l ? "on" : ""}" data-vl="${esc(l)}" style="--lc:var(${LCOL[l] || "--fg"})"><h4>${esc(l)}</h4>${main.includes(l) ? `<div class="big">${x ? `${fmt(x.open)} open` : "—"}</div>` : ""}${pill(t, c)}<small>${x ? "validated " + at(x) : "&nbsp;"}</small></button>`; };
  const link = (a, b) => { const x = (D.pairs.find(p => p.from === a && p.to === b) || {}).result, k = `${a}>${b}`; return `<button type="button" class="va ${VL.sel === k ? "on" : ""}" data-vl="${esc(k)}" style="--c:var(${x ? VC[x.state] : "--mut"})" title="Reconcile ${esc(a)} and ${esc(b)}"><span class="vb">${x ? { ok: "=", warn: "!", err: "≠" }[x.state] : "?"}</span><small>${x ? `${x.state === "ok" ? "all equal" : x.state === "warn" ? plN(x.warn, "warning", "warnings") : plN(x.bad, "table differs", "tables differ")}<br>${at(x)}` : "not compared<br>yet"}</small></button>`; };
  $("#vl-c").innerHTML = `<div class="vcw"><div class="vc">${main.map((l, i) => (i ? link(main[i - 1], l) : "") + node(l)).join("")}</div></div>${extra.length ? `<div class="vx"><span class="mut" style="font-size:12.5px">Extra layers, filled from gold</span>${extra.map(l => `<div>${link("gold", l)}${node(l)}</div>`).join("")}</div>` : ""}`;
  document.querySelectorAll("#vl-c [data-vl]").forEach(b => b.onclick = () => { VL.sel = b.dataset.vl; vlPaint(); const n = document.querySelector(`#vl-c [data-vl="${CSS.escape(VL.sel)}"]`); if (n) n.focus({ preventScroll: true }); });
  $("#vl-d").innerHTML = VL.sel.includes(">") ? vlPair(...VL.sel.split(">")) : vlLayer(VL.sel);
  const ex = $("#vl-x"); ex.onchange = () => { VL.exact = ex.checked; }; const flag = () => ex.checked ? " --exact" : "";
  $("#vl-run").onclick = () => { const [a, b] = VL.sel.split(">"); if (b) runAction("reconcile", { from: a, to: b, exact: ex.checked }, `reconcile ${a} → ${b}`, { readonly: true, cmd: `python3 sweep.py layers reconcile --from ${a} --to ${b}${flag()}` }); else runAction("validate", { layer: a, exact: ex.checked }, "validate " + a, { readonly: true, cmd: `python3 sweep.py validate --layer ${a}${flag()}` }); };
  document.querySelectorAll("#vl-d [data-xl]").forEach(b => b.onclick = () => fvDown({ id: b.dataset.xl }));
  document.querySelectorAll("#vl-d [data-st]").forEach(b => b.onclick = () => { const [t, k] = b.dataset.st.split(" "); PL.track = t; PL.steps[t] = k; location.hash = "pipeline"; });
  document.querySelectorAll("#vl-d [data-tb]").forEach(b => b.onclick = () => { const [f, l] = b.dataset.tb.split(" "); Object.assign(TB, { sel: f, layer: l, q: "", f: "", tab: "loads" }); TB.open.add(f.split(".")[0]); location.hash = "tables"; });
  document.querySelectorAll("#vl-d [data-ls]").forEach(b => b.onclick = () => vlList(b.dataset.ls));
}
const vlHead = (title, note, xl, run) => `<div class="vh"><h2>${title}</h2><span class="mut" style="font-size:13px">${note}</span><span class="sp"></span><label class="f"><input type="checkbox" id="vl-x" ${VL.exact ? "checked" : ""}> exact</label>${xl}<button class="btn" id="vl-run">▶ ${run}</button></div>`;
const vlXl = (x, t) => x && x.file ? `<button class="btn g" data-xl="${esc(x.file)}" title="${esc(x.report)}">⬇ Excel${t || ""}</button>` : "";
function vlLayer(l) {
  const x = VL.d.layers[l], prev = LAYERS.indexOf(l) > 3 ? "gold" : LAYERS[LAYERS.indexOf(l) - 1], parts = x ? Object.entries(x.parts || {}) : [], up = t => t === "vsam" ? "VSAM" : "Oracle";
  const head = vlHead(vlName(l), prev ? `compared with ${esc(prev)} and the load history` : "compared with the Oracle dump, the VSAM plan and the load history", !x ? "" : parts.length ? parts.map(([t, p]) => vlXl(p, " " + up(t))).join("") : vlXl(x), "Validate " + esc(l));
  if (!x) return `<div class="card">${head}<div class="bn run"><b>Not validated yet.</b> The validation only reads. It can take some minutes.</div></div>`;
  const C = x.checks.filter(c => c.state !== "ok" || c.want !== null && c.want !== undefined && c.k !== "schemas").sort((a, b) => (b.state !== "ok") - (a.state !== "ok")), bad = C.filter(c => c.state !== "ok"), only = parts.length === 1 ? ` Only the ${up(parts[0][0])} track was validated.` : "";
  const tile = c => { const tr = Object.entries(c.tracks || {}).filter(([, v]) => v.open); return `<div class="cm ${c.state === "ok" ? "" : c.state}"><span>${esc(c.label)}</span><b>${c.want === null || c.want === undefined ? fmt(c.open) : `${fmt(c.have)} <span>of ${fmt(c.want)}</span>`}</b><i class="${c.state}">${c.state === "ok" ? (c.want === null || c.want === undefined ? "✓ none" : "✓ all right") : `${fmt(c.open)} open${tr.length > 1 && c.k !== "ledger" ? ` · ${tr.map(([t, v]) => `${up(t)} ${fmt(v.open)}`).join(", ")}` : ""}`}</i></div>`; };
  return `<div class="card">${head}<div class="bn ${x.state}">${bad.length ? `<b>Not complete yet.</b> ${esc(pgAnd(bad.map(c => vlOpen[c.k](c.open))))}.` : "<b>Complete.</b> Everything that is expected is there."}${only} <span class="mut">Validated ${esc(whenT(x.at))}${(parts.length ? parts.every(([, p]) => p.exact) : x.exact) ? ", with exact row counts" : ""}.</span></div><div class="cmp">${C.map(tile).join("")}</div></div>${vlTodo(l, x, bad)}`;
}
function vlTodo(l, x, bad) {
  if (!bad.length) return ""; const T = [], has = k => bad.find(c => c.k === k), rows = k => x.rows.filter(y => y.k === k), show = k => rows(k).length ? `<button class="btn g" data-ls="${k}">Show list</button>` : "", go = (t, s, w) => `<button class="btn g" data-st="${t} ${s}">${w}</button>`, bronze = l === "bronze";
  const names = k => { const n = [...new Set(rows(k).map(y => y.table ? y.table + (y.name && y.name !== y.table.split(".")[1] ? " · " + y.name : "") : y.name))]; return n.slice(0, 2).join(", ") + (n.length > 2 ? ` and ${fmt(n.length - 2)} more` : ""); }, tr = c => Object.entries(c.tracks || {}).filter(([, v]) => v.open).map(([t]) => t);
  let c; if (bronze && (c = has("files"))) tr(c).forEach(t => T.push([`Load the open ${t === "vsam" ? "VSAM" : "Oracle"} files`, plN(c.tracks[t].open, "file", "files"), show("files") + go(t, "load-data", "Load…")]));
  if (bronze && (c = has("tables") || has("schemas"))) (tr(c).length ? tr(c) : ["oracle"]).forEach(t => T.push(["Create the missing tables", names("tables"), show("tables") + go(t, "apply-ddl", "Create…")]));
  ["rows", "ledger"].forEach(k => { if (!has(k)) return; const R = rows(k); R.slice(0, 3).forEach(y => T.push([`Look at a table with ${k === "rows" ? "a different row count" : "rows that no load explains"}`, `<span class="mono">${esc(y.table)}</span>: ${esc(y.text)}`, `<button class="btn g" data-tb="${esc(y.table)} ${esc(l)}">Open table</button>`, 1])); if (R.length > 3) T.push([`${fmt(R.length - 3)} more tables like this`, "", show(k)]); if (!R.length) T.push([esc(vlOpen[k](has(k).open)), "The Excel report has the list.", ""]); });
  if ((c = has("columns"))) T.push(["Look at the columns that differ", names("columns"), show("columns")]);
  const obj = ["keys", "indexes", "sequences", "views", "triggers"].filter(has); if (bronze && obj.length) { const ts = [...new Set(obj.flatMap(k => tr(has(k))))]; (ts.length ? ts : ["oracle"]).forEach(t => T.push([`Create the missing ${pgAnd(obj.filter(k => !tr(has(k)).length || tr(has(k)).includes(t)))}`, names(obj[0]), obj.map(show).filter(Boolean)[0] || "", 0, go(t, "load-obj", "Create…")])); }
  if (has("partitions")) T.push(["Look at the partitions that differ", names("partitions"), show("partitions")]);
  if (has("objects")) T.push(["Create the missing views, sequences and functions", names("objects"), show("objects") + go("layers", "schema-obj", "Create…")]);
  return `<div class="card"><h3>What to do</h3>${T.map(([a, b, btn, html, more], i) => `<div class="td"><i>${i + 1}</i><div>${a}${b ? `<small>${html ? b : esc(b)}</small>` : ""}</div>${btn}${more || ""}</div>`).join("")}</div>`;
}
function vlList(k) {
  const x = VL.d.layers[VL.sel], keys = ["keys", "indexes", "sequences", "views", "triggers"].includes(k) ? ["keys", "indexes", "sequences", "views", "triggers"] : [k], R = x.rows.filter(y => keys.includes(y.k)), own = x.rows.length < x.listed;
  const m = boxDialog("What differs in " + VL.sel, `<div style="max-height:60vh;overflow:auto"><table><tr><th>Table</th><th>Name</th><th>Difference</th></tr>${R.map(y => `<tr><td class="mono">${esc(y.table)}</td><td class="mono">${esc(y.name)}</td><td style="white-space:normal">${esc(y.text)}</td></tr>`).join("")}</table></div>${own ? '<p class="mut" style="font-size:12.5px;margin-top:10px">Only the first differences are listed here. The Excel report has all of them.</p>' : ""}`, '<button class="btn g" data-x>Close</button>');
  m.firstElementChild.classList.add("wide"); escClose(m);
}
function vlPair(a, b) {
  const x = (VL.d.pairs.find(p => p.from === a && p.to === b) || {}).result, head = vlHead(`${vlName(a)} <span class="mut">→</span> ${vlName(b)}`, x && x.exact ? "every row was compared" : "row counts and a 1% sample of the keys", vlXl(x), `Reconcile ${esc(a)} → ${esc(b)}`);
  if (!x) return `<div class="card">${head}<div class="bn run"><b>Not compared yet.</b> The reconcile only reads both layers. It can take some minutes.</div></div>`;
  const diff = x.target === undefined ? null : x.target - x.source, tile = (t, v, w, st) => `<div class="cm ${st === "ok" ? "" : st}"><span>${t}</span><b>${v}</b><i class="${st}">${w}</i></div>`;
  return `<div class="card">${head}<div class="bn ${x.state}">${x.bad ? `<b>${esc(plN(x.bad, "table differs", "tables differ"))}.</b> Rows or keys of ${esc(a)} are missing or different in ${esc(b)}.` : x.warn ? `<b>Nothing is missing in ${esc(b)}.</b> ${esc(plN(x.warn, "table needs", "tables need"))} a look.` : "<b>Both layers are equal.</b>"} <span class="mut">Compared ${esc(whenT(x.at))}.</span></div>
    <div class="cmp">${tile("Tables equal", `${fmt(x.equal)} <span>of ${fmt(x.tables)}</span>`, x.equal === x.tables ? "✓ all equal" : `${fmt(x.tables - x.equal)} not equal`, x.state)}${tile("Tables with missing or different rows", fmt(x.bad), x.bad ? "see below" : "✓ none", x.bad ? "err" : "ok")}${diff === null ? "" : tile(`Rows in ${esc(b)}`, fmt(x.target), diff ? `${fmt(Math.abs(diff))} ${diff > 0 ? "more" : "fewer"} than in ${esc(a)}` : `✓ the same as in ${esc(a)}`, diff ? (x.bad ? "err" : "warn") : "ok")}</div>
    ${x.rows.length ? `<table style="margin-top:14px"><tr><th>Table</th><th class="n">${esc(a)}</th><th class="n">${esc(b)}</th><th>Result</th></tr>${x.rows.map(y => `<tr><td class="mono">${esc(y.table)}</td><td class="n">${fmt(y.source)}</td><td class="n">${fmt(y.target)}</td><td class="${y.state}" style="white-space:normal">${esc(y.text)}</td></tr>`).join("")}</table>${x.listed > x.rows.length ? `<p class="mut" style="margin-top:8px">${fmt(x.listed - x.rows.length)} more in the Excel report.</p>` : ""}` : ""}</div>`;
}

/* ---- pre-flight and layers check pop-up; Settings: settings file and layer profile editors, users, certificate ---- */
const CKI = { ok: "✓", err: "✕", warn: "!", skip: "–", info: "i" };
const ck = (st, n) => `<span class="ck ${st}" title="${st}">${CKI[st] || "i"}</span>`;
function drawCheck(r) {
  const c = r.counts || {};
  return `<div class="ck-sum">${pill("✓ " + (c.ok || 0) + " passed", "ok")} ${pill("! " + (c.warn || 0) + " warnings", c.warn ? "warn" : "")} ${pill("✕ " + (c.err || 0) + " failed", c.err ? "err" : "")}</div>` +
    r.groups.map(g => {
      const rows = g.items.map(i => `<div class="ck-row"><span class="ck-ic">${ck(i.state)}</span><span class="ck-l">${esc(i.label)}</span><span class="ck-d mono">${esc(i.detail || "")}</span></div>` +
        (i.children || []).map(k => `<div class="ck-row sub"><span class="ck-ic">${ck(k.state)}</span><span class="ck-l">${esc(k.label)}</span><span class="ck-d">${esc(k.detail || "")}</span></div>`).join("")).join("");
      const bad = g.items.some(i => i.state === "err" || i.state === "warn" || (i.children || []).some(k => k.state === "err"));
      const st = g.items.some(i => i.state === "err" || (i.children || []).some(k => k.state === "err")) ? "err" : g.items.some(i => i.state === "warn") ? "warn" : "ok";
      return g.title === "Environment" ? `<details class="ck-g"><summary>${ck(st)} <b>${esc(g.title)}</b> <span class="mut">${g.items.length} entries</span></summary>${rows}</details>`
        : `<div class="ck-g"><div class="ck-h">${ck(bad ? st : "ok")} <b>${esc(g.title)}</b></div>${rows}</div>`;
    }).join("");
}
/* settings file (Settings > Environment): a picture of the connection and one card per topic; a click opens the settings of a topic in a window */
const EV = { d: null, q: "", f: "", ok: false }, ST = { tab: "dbs" }, LP = { d: null, edit: false };
const DBI = '<ellipse cx="12" cy="5" rx="8" ry="3"/><path d="M4 5v14c0 1.7 3.6 3 8 3s8-1.3 8-3V5M4 12c0 1.7 3.6 3 8 3s8-1.3 8-3"/>', S3I = '<path d="M7 18a4.5 4.5 0 01-.5-9A6 6 0 0118 8.5a4.7 4.7 0 01-.5 9.5z"/>';
const EVG = [["conn", "Database connection", "the server that all layers use", DBI], ["dbs", "Databases of the layers", "one database per layer", '<path d="M12 3l9 5-9 5-9-5z"/><path d="M3 13l9 5 9-5"/>'], ["aws", "AWS and S3", "where the source files are", S3I],
  ["load", "Loading", "speed and size of the loads", '<path d="M12 3v12M7 10l5 5 5-5M4 20h16"/>'], ["vsam", "VSAM files", "how VSAM files are read", '<path d="M6 2h9l4 4v16H6zM14 2v5h5M9 12h7M9 16h7"/>'], ["time", "Timeouts and retries", "how long SWEEP waits and tries again", '<circle cx="12" cy="13" r="8"/><path d="M12 9v4l3 2M9 2h6"/>'],
  ["prom", "Promote and deltas", "moving data to the next layer", '<path d="M4 17l6-6 4 4 6-8M15 7h5v5"/>'], ["more", "Other settings", "", '<circle cx="5" cy="12" r="1.5"/><circle cx="12" cy="12" r="1.5"/><circle cx="19" cy="12" r="1.5"/>']];
/* variable: [topic, readable name, unit, what 0 means]; the order here is the order on the page */
const EVM = { PGHOST: ["conn", "Host"], PGPORT: ["conn", "Port"], PGUSER: ["conn", "User"], PGPASSWORD: ["conn", "Password"], PGSSLMODE: ["conn", "SSL mode"],
  ORACLE_S3_BUCKET: ["aws", "Oracle files"], VSAM_S3_BUCKET: ["aws", "VSAM files"], AWS_REGION: ["aws", "Region for Python (boto3)"], AWS_DEFAULT_REGION: ["aws", "Region for the AWS CLI"],
  ORACLE_WORKERS: ["load", "Oracle workers", "in parallel"], SWEEP_CHUNK_ROWS: ["load", "Rows per chunk", "rows", "never chunk"], SWEEP_CHUNK_MIN_MB: ["load", "Chunk files from", "MB"], SWEEP_DELTA_BATCH_ROWS: ["load", "Rows per batch", "rows", "one transaction per file"], SWEEP_DELTA_WORK_MEM: ["load", "Memory per batch"], SWEEP_STAGING: ["load", "Staging tables in"], SWEEP_STAGING_MIN_MB: ["load", "Cluster staging from", "MB"],
  SWEEP_INSERT_ONLY_TABLES: ["load", "Inserts only, no updates"], SWEEP_FAST_BULK: ["load", "Fast bulk load"], SWEEP_PLAIN_INSERT: ["load", "Insert first, check clashes after"], SWEEP_MAX_REJECTS: ["load", "Fail a file at", "rejected rows", "never"], SWEEP_ALT_KEY_TEMP_LIMIT_GB: ["load", "Temporary files limit", "GB", "no limit"],
  VSAM_WORKERS: ["vsam", "VSAM workers", "in parallel"], VSAM_DELIM: ["vsam", "Delimiter"], VSAM_QUOTE: ["vsam", "Quote character"], VSAM_ENCODING: ["vsam", "Encoding"], VSAM_COMMON_SCHEMA_CASE: ["vsam", "Schema names in"], VSAM_TBL_COL: ["vsam", "Column names from"], VSAM_MAP_ACCEPT: ["vsam", "Accept a header match from"], VSAM_MAP_MIN: ["vsam", "Review a header match from"], SWEEP_AGILE_MODE: ["vsam", "Types and keys from"],
  SWEEP_LOAD_TIMEOUT: ["time", "One file load", "s", "no limit"], SWEEP_PSQL_TIMEOUT: ["time", "One database call", "s", "no limit"], SWEEP_MODEL_TIMEOUT: ["time", "One data model", "s"], SWEEP_MERGE_LOCK_TIMEOUT: ["time", "Wait for the file lock", "s"], SWEEP_CONNECT_RETRIES: ["time", "Try to connect again", "times", "never"], SWEEP_FILE_RETRIES: ["time", "Restart a failed load", "times", "never"], SWEEP_FILE_RETRY_PAUSE: ["time", "Pause before a restart", "s"], SWEEP_STALL_WARN_MIN: ["time", "Warn when nothing moves for", "min", "never warn"],
  SWEEP_DELTA_RETENTION_DAYS: ["prom", "Keep deltas for", "days"], SWEEP_PROMOTE_TRANSPORT: ["prom", "Copy rows by"], SWEEP_TRIGGER_MODE: ["prom", "Triggers during promote"] };
const evM = v => EVM[v.name] || (/^PGDATABASE_/.test(v.name) ? ["dbs", v.layer || v.name] : ["more", v.name]), evOf = g => { const k = Object.keys(EVM), at = v => { const i = k.indexOf(v.name); return i < 0 ? 999 : i; }; return EV.d.vars.filter(v => evM(v)[0] === g).sort((a, b) => at(a) - at(b)); };
const evDur = n => { const [u, w] = n && n % 3600 === 0 ? [3600, "hour"] : n && n % 60 === 0 ? [60, "minute"] : [1, "second"]; return `${fmt(n / u)} ${w}${n === u ? "" : "s"}`; };
function evSay(v, value) {                                    // the value as a person says it: 21600 -> 6 hours, 0 -> no limit
  const x = value === undefined ? v.value : value, [, , unit, zero] = evM(v), n = Number(x); if (v.kind === "secret") return v.set ? "••••••••" : "not set"; if (v.kind === "switch") return x === "1" ? "on" : "off"; if (x === "") return "not set";
  if (!unit || !/^\d+$/.test(x)) return x; if (n === 0 && zero) return zero; return unit === "s" ? evDur(n) : unit === "min" ? evDur(n * 60) : `${fmt(n)} ${n === 1 ? unit.replace(/^(days|times|rows)$/, w => w.slice(0, -1)) : unit}`;
}
const evSame = (v, a, b) => a === b || ((v.kind === "int" || v.kind === "float") && a !== "" && b !== "" && Number(a) === Number(b)), evOwn = v => !!v.default && v.value !== "" && !["PGHOST", "PGUSER"].includes(v.name) && !evSame(v, v.value, v.default);
const evIco = (g, s) => `<span class="eic">${svgI(EVG.find(x => x[0] === g)[3], s || 19)}</span>`;
async function loadEnv() { const d = await api("/api/env"); if (d.error) throw new Error(d.error); EV.d = d; drawEnv(); }
function drawEnv() {
  const d = EV.d, V = d.vars, get = n => V.find(v => v.name === n) || { value: "", kind: "text", name: n }, q = EV.q.trim().toLowerCase(), hit = v => !q || `${evM(v)[1]} ${v.name} ${v.layer || ""} ${v.desc}`.toLowerCase().includes(q), own = V.filter(evOwn), shown = v => hit(v) && (!EV.f || evOwn(v));
  $("#env-c").innerHTML = [["", "All", V.filter(hit).length], ["own", "Changed from default", own.filter(hit).length]].map(([k, t, n]) => `<button class="chip ${EV.f === k ? "on" : ""}" data-ef="${k}">${t}<b>${n}</b></button>`).join(""); $("#env-i").innerHTML = `<span class="mono">${esc(d.file)}</span> · ${fmt(d.backups)} backup${d.backups === 1 ? "" : "s"} ${EV.ok ? pill("EDITING UNLOCKED", "warn") + ' <button type="button" class="btn g" id="env-lock" style="padding:2px 10px">Lock</button>' : pill("read-only", "")}`;
  if ($("#env-lock")) $("#env-lock").onclick = () => { EV.ok = false; drawEnv(); };
  const edit = async f => { if (!EV.ok) { if (!await envUnlock()) return; EV.ok = true; drawEnv(); } f(); };
  document.querySelectorAll("#env-c [data-ef]").forEach(e => e.onclick = () => { EV.f = e.dataset.ef; drawEnv(); });
  const say = (v, c) => `<b class="${c || ""} ${evOwn(v) ? "own" : ""} ${evSay(v) === "not set" ? "mut" : ""}">${esc(evSay(v))}</b>`, line = v => `<div class="ekv" data-ev="${v.name}" title="${esc(`${v.name}${v.kind === "secret" ? "" : " = " + v.value}\n${v.desc}`)}"><span>${v.layer ? `<span style="color:var(${LCOL[v.layer] || "--x"});font-weight:600">${esc(v.layer)}</span>` : esc(evM(v)[1])}</span><span>${say(v)}${v.in_force ? `<small class="warn">in force: ${esc(v.in_force)}</small>` : ""}</span></div>`;
  const card = g => { const [, t, w] = EVG.find(x => x[0] === g), l = evOf(g).filter(shown); return l.length ? `<button type="button" class="ecd" data-eg="${g}"><span class="pen" aria-hidden="true">✎</span><div class="hh">${evIco(g)}<div><b>${t}</b><small>${w}</small></div></div>${l.map(line).join("")}</button>` : ""; };
  const s3 = (n, t) => `<button type="button" class="ebx" data-eg="aws" data-ev="${n}"><span class="pen" aria-hidden="true">✎</span><div class="t1">${svgI(S3I, 17)}${t}</div><div class="t2">${esc(get(n).value || "not set")}</div><div class="t3">region ${esc(get("AWS_REGION").value || get("AWS_DEFAULT_REGION").value || "not set")}</div></button>`;
  const db = v => `<button type="button" class="edb" data-eg="dbs" data-ev="${v.name}" style="--lc:var(${LCOL[v.layer] || "--x"})">${svgI(DBI, 22)}<div class="ln">${esc(v.layer || v.name)}</div><div class="dn ${v.value ? "" : "mut"}">${esc(v.value || "not set")}</div></button>`, D = evOf("dbs"), main = D.filter(v => LAYERS.indexOf(v.layer) < 4 && LAYERS.includes(v.layer)), more = D.filter(v => !main.includes(v)), arrow = '<i aria-hidden="true">→</i>', warn = V.filter(v => v.in_force && ["conn", "dbs", "aws"].includes(evM(v)[0]));
  const pic = () => `<div class="card"><h3>Where the data comes from and where it goes</h3><div class="epic"><div class="es3">${s3("ORACLE_S3_BUCKET", "S3 · Oracle files")}${s3("VSAM_S3_BUCKET", "S3 · VSAM files")}</div><div class="arw" aria-hidden="true"><svg viewBox="0 0 70 200" preserveAspectRatio="none" fill="none" stroke="var(--line)" stroke-width="3"><path d="M2 50C35 50 30 100 60 100M2 150C35 150 30 100 60 100" vector-effect="non-scaling-stroke"/></svg><b>▸</b></div>
    <div class="eau"><button type="button" class="ehd" data-eg="conn"><span class="pen" aria-hidden="true">✎</span>${evIco("conn", 22)}<div><div class="t1">AURORA POSTGRESQL</div><b class="mono">${esc(get("PGHOST").value || "not set")}</b><div class="efx">${[["PGPORT", "port"], ["PGUSER", "user"], ["PGPASSWORD", "password"], ["PGSSLMODE", "SSL"]].map(([n, t]) => `<span data-ev="${n}">${t} ${say(get(n))}</span>`).join("")}</div></div></button>
      <div class="edbs">${main.map(db).join(arrow)}</div>${more.length ? `<div class="t1" style="margin:14px 0 7px">EXTRA LAYERS</div><div class="edbs xt">${more.map(db).join("")}</div>` : ""}</div></div>${warn.map(v => `<p class="warn" style="font-size:12.5px;margin-top:10px">⚠ ${v.name} was set in the shell that started the UI. In force: ${esc(v.in_force)}</p>`).join("")}</div>`;
  const note = [d.exists ? "" : "The file does not exist yet. It is created from the sample with the first save.", d.missing.length && d.exists ? `${fmt(d.missing.length)} setting${d.missing.length === 1 ? " is" : "s are"} not in the file yet: the default shown here applies.` : "", d.commented ? `${fmt(d.commented)} variable${d.commented === 1 ? " is" : "s are"} commented out.` : "", d.dropped.length ? `Not used by SWEEP any more: ${d.dropped.join(", ")}.` : ""].filter(Boolean);
  const cards = EVG.map(g => card(g[0])).filter(Boolean);
  $("#env-b").innerHTML = ((!d.tidy || !d.exists) && note.length ? `<div class="setup"><div><b class="t">${d.exists ? "The file can be tidied up" : "Settings file"}</b><span>${esc(note.join(" "))}</span></div>${d.tidy ? "" : `<button class="btn g" id="env-tidy">${d.exists ? "Tidy up…" : "Create the file…"}</button>`}</div>` : "")
    + (q || EV.f ? (cards.length ? `<div class="ecs">${cards.join("")}</div>` : '<div class="card mut">No settings match.</div>') : pic() + `<div class="ecs"><div class="ecl">${card("load")}${card("prom")}</div><div class="ecl">${card("vsam")}${card("time")}</div>${card("more")}</div>`)
    + `<p class="mut" style="font-size:12.5px;margin:0" ${cards.length ? "" : "hidden"}>${own.length ? '<span style="color:var(--run);font-size:9px">●</span> changed from the default. ' : ""}Click a box to change it. Point at a line for the name of the variable.${d.others.length ? ` Also in this file, kept but not shown: <span class="mono">${esc(d.others.join(", "))}</span>` : ""}</p>`;
  document.querySelectorAll("#env-b [data-eg]").forEach(e => e.onclick = x => { const v = x.target.closest("[data-ev]"), n = v ? v.dataset.ev : e.dataset.ev; edit(() => envEdit(e.dataset.eg, n)); }); if ($("#env-tidy")) $("#env-tidy").onclick = () => edit(() => saveEnv({}).catch(e => toast(e.message, true)));
}
function envAsk(title, body, no, yes, risky) {                 // a question in a window; resolves to true only with a click on the second button. risky: the first button has the focus
  return new Promise(done => {
    const m = document.createElement("div"), had = document.activeElement; m.className = "modal";
    m.innerHTML = `<div class="card ewn ${risky ? "rk" : ""}" role="alertdialog" aria-modal="true" aria-label="${esc(title)}"><h2>${risky ? '<span aria-hidden="true">⚠</span> ' : ""}${esc(title)}</h2>${body}<div class="ewb"><button type="button" class="btn g" data-no>${esc(no)}</button><button type="button" class="btn ${risky ? "d" : ""}" data-yes>${esc(yes)}</button></div></div>`;
    const end = r => { m.remove(); document.removeEventListener("keydown", key, true); if (had && had.isConnected) had.focus({ preventScroll: true }); done(r); }, no_ = m.querySelector("[data-no]"), yes_ = m.querySelector("[data-yes]");
    const key = e => { if (e.key === "Escape") { e.preventDefault(); e.stopPropagation(); end(false); } else if (e.key === "Tab") { e.preventDefault(); (document.activeElement === no_ ? yes_ : no_).focus(); } };
    no_.onclick = () => end(false); yes_.onclick = () => end(true); m.addEventListener("mousedown", e => { if (e.target === m) end(false); });
    document.addEventListener("keydown", key, true); document.body.appendChild(m); (risky ? no_ : yes_).focus();
  });
}
const envUnlock = () => envAsk("You are about to change the environment settings", `<p>These settings control how SWEEP works and which databases and S3 buckets it connects to. <b>A wrong value can stop loads or connect SWEEP to the wrong database.</b></p>
  <ul><li>The changes apply to <b>all users</b> and to every job started from now on.</li><li>Jobs that are already running keep their old values.</li><li>A backup of the file is made before every save.</li></ul>`, "Cancel", "I understand, edit settings", true);
function envField(v) {
  const at = `data-env="${v.name}" data-orig="${esc(v.value)}" aria-label="${esc(evM(v)[1])}"`;
  if (v.kind === "switch") return `<label class="f"><input type="checkbox" ${at} ${v.value === "1" ? "checked" : ""}> <span data-on></span></label>`;
  if (v.kind === "secret") return `<input type="password" autocomplete="new-password" ${at} placeholder="${v.set ? "•••••••• (unchanged)" : "not set"}">`;
  if (v.kind === "choice" && v.choices.length < 4 && v.choices.includes(v.value)) return `<span class="sw2" role="group" aria-label="${esc(evM(v)[1])}"><input type="hidden" ${at} value="${esc(v.value)}">${v.choices.map(c => `<button type="button" data-pick="${esc(c)}">${esc(c)}</button>`).join("")}</span>`;
  if (v.kind === "choice") return `<select ${at}>${(v.choices.includes(v.value) ? v.choices : [v.value, ...v.choices]).map(c => `<option value="${esc(c)}" ${c === v.value ? "selected" : ""}>${esc(c || "(not set)")}</option>`).join("")}</select>`;
  const u = { s: "seconds", min: "minutes" }[evM(v)[2]] || evM(v)[2]; return `<input ${at} value="${esc(v.value)}" placeholder="${v.default ? esc(v.default) + " (default)" : "not set"}" autocomplete="off" spellcheck="false" ${v.kind === "int" || v.kind === "float" ? 'inputmode="decimal"' : ""}>${u ? `<span class="u">${esc(u)}</span>` : ""}`;
}
const envVal = i => i.type === "checkbox" ? (i.checked ? "1" : "0") : i.value.trim();
const envChanged = i => { const v = envVal(i); return v === (i.type === "checkbox" ? i.dataset.orig || "0" : i.dataset.orig) ? undefined : v; };
const envChanges = m => { const c = {}; m.querySelectorAll("[data-env]").forEach(i => { const v = envChanged(i); if (v !== undefined) c[i.dataset.env] = v; }); return c; };
function envEdit(g, name) {                                   // the settings of one topic
  const [, title, what] = EVG.find(x => x[0] === g), L = evOf(g), m = document.createElement("div"), had = document.activeElement; m.className = "modal";
  m.innerHTML = `<form class="card eed" role="dialog" aria-label="${esc(title)}" autocomplete="off"><div class="eh2">${evIco(g)}<div><h2>${title}</h2><span class="mut">${what}</span></div><button type="button" class="btn g" data-x aria-label="Close">✕</button></div>
    <div class="efs">${L.map(v => `<div class="efd" data-row="${v.name}"><div class="a"><b ${v.layer ? `style="color:var(${LCOL[v.layer] || "--x"});text-transform:capitalize"` : ""}>${esc(evM(v)[1])}</b><code>${v.name}</code><small>${esc(v.desc)}</small>${v.state === "missing" && EV.d.missing.includes(v.name) && EV.d.exists ? '<small>Not in the file yet: this value applies and is written with the next save.</small>' : ""}${v.in_force ? `<small class="warn">Set in the shell that started the UI. In force: ${esc(v.in_force)}</small>` : ""}</div><div><div class="c">${envField(v)}</div><div class="df"></div></div></div>`).join("")}</div>
    <div class="eft"><span class="mut">${EV.d.exists ? "A backup of the file is made first. " : ""}Steps that are already running keep their old values.</span><button type="button" class="btn g" data-x>Cancel</button><button class="btn" data-save>Save</button></div></form>`;
  const count = () => Object.keys(envChanges(m)).length, close = () => { m.remove(); document.removeEventListener("keydown", key); if (had && had.isConnected) had.focus({ preventScroll: true }); }, ask = () => { if (!count() || confirm("Discard your changes?")) close(); }, key = e => { if (e.key === "Escape") { e.preventDefault(); ask(); } }, save = m.querySelector("[data-save]"), of = n => EV.d.vars.find(v => v.name === n);
  const mark = () => { m.querySelectorAll("[data-row]").forEach(r => { const i = r.querySelector("[data-env]"), v = of(r.dataset.row), x = envVal(i), num = (v.kind === "int" || v.kind === "float") && x !== "", on = r.querySelector("[data-on]"), say = num ? evSay(v, x) : x, own = v.default && !["PGHOST", "PGUSER"].includes(v.name) && !evSame(v, x, v.default);
      r.classList.toggle("dirty", envChanged(i) !== undefined); if (on) on.textContent = x === "1" ? "on" : "off"; r.querySelectorAll("[data-pick]").forEach(b => { b.classList.toggle("on", b.dataset.pick === x); b.setAttribute("aria-pressed", b.dataset.pick === x); });
      r.querySelector(".df").innerHTML = [num && say !== x && (Number(x) >= 10000 || !say.startsWith(x)) ? "= " + esc(say) : "", own ? `default ${esc(v.kind === "switch" ? evSay(v, v.default) : v.default)} <button type="button" data-def="${esc(v.default)}">use it</button>` : ""].filter(Boolean).join(" · "); });
    const n = count(); save.disabled = !n; save.textContent = n ? `Save ${n} change${n > 1 ? "s" : ""}` : "Save"; };
  m.addEventListener("input", mark); m.addEventListener("change", mark); m.addEventListener("mousedown", e => { if (e.target === m) ask(); }); document.addEventListener("keydown", key); m.querySelectorAll("[data-x]").forEach(b => { b.onclick = ask; });
  m.addEventListener("click", e => { const b = e.target.closest("[data-pick],[data-def]"); if (!b) return; const i = b.closest("[data-row]").querySelector("[data-env]"), x = b.dataset.pick === undefined ? b.dataset.def : b.dataset.pick; if (i.type === "checkbox") i.checked = x === "1"; else i.value = x; mark(); if (i.type !== "hidden") i.focus(); });
  m.firstElementChild.onsubmit = async e => { e.preventDefault(); const c = envChanges(m); if (!Object.keys(c).length) return; save.disabled = true; try { if (await saveEnv(c)) close(); } catch (x) { toast(x.message, true); } mark(); };
  document.body.appendChild(m); mark(); const row = name && m.querySelector(`[data-row="${name}"]`), i = (row || m).querySelector("[data-env]:not([type=hidden]),[data-pick].on"); if (row) row.scrollIntoView({ block: "nearest" }); if (i) { i.focus({ preventScroll: true }); if (row && i.select && i.type !== "checkbox") i.select(); }
}
async function saveEnv(ch) {                                  // true = saved; {} = only bring the file into its form
  const d = EV.d, names = Object.keys(ch), of = n => d.vars.find(v => v.name === n), add = d.missing.filter(n => !names.includes(n)), also = [];
  if (d.commented) also.push(`${d.commented} commented-out variable(s) and all notes are removed`);
  if (add.length) also.push(`${add.length} missing variable(s) are added with the value shown`);
  if (d.dropped.length) also.push(`removed, not used by SWEEP: ${d.dropped.join(", ")}`);
  if (d.others.length) also.push(`kept at the bottom: ${d.others.join(", ")}`);
  const line = n => { const v = of(n); return `<div><b>${esc(evM(v)[1])}</b> <code>${esc(n)}</code><div>${v.kind === "secret" ? "will be changed" : `<s>${esc(evSay(v))}</s> → <b>${esc(evSay(v, ch[n]))}</b>`}</div></div>`; };
  const link = names.filter(n => ["conn", "dbs", "aws"].includes(evM(of(n))[0])), rest = names.filter(n => !link.includes(n)), list = l => `<div class="ewl">${l.map(line).join("")}</div>`;
  const body = (link.length ? `<p class="err"><b>These changes decide which server, databases and S3 buckets SWEEP uses.</b> Check every name before you save.</p>${list(link)}` : "") + (rest.length ? (link.length ? '<p class="mut">Other changes</p>' : "") + list(rest) : "")
    + (!d.tidy && also.length ? `<p class="mut">${names.length ? "The file is also brought into its new form" : "The file is brought into its new form"}:</p><ul>${also.map(x => `<li>${esc(x)}</li>`).join("")}</ul>` : "") + `<p class="mut">${d.exists ? "A backup of the file is made first. " : ""}Steps that are already running keep their old values.</p>`;
  if (!await envAsk(link.length ? "Save the new connection settings?" : names.length ? "Save the changes?" : d.exists ? "Tidy up the file?" : "Create the file?", body, "Back", names.length ? "Save changes" : d.exists ? "Tidy up" : "Create the file", !!link.length)) return false;
  const r = await post("/api/env/save", { mtime: d.mtime, changes: ch }); toast((r.saved.length ? `Saved ${r.saved.length} change${r.saved.length === 1 ? "" : "s"}` : d.exists ? "File tidied up" : "File created") + (r.backup ? " · backup " + r.backup : "")); await loadEnv(); return true;
}
/* layer profiles: values of sweep_layers.json; layer names, their order and manifests are not editable, the database comes from the settings file */
const LPF = [["lock_timeout", "Lock timeout"], ["statement_timeout", "Statement timeout"], ["objects", "Objects"]];
const LPH = { lock_timeout: "How long a statement waits for a lock: 0 = no limit, or a number with a unit (30s, 5min)", statement_timeout: "How long one statement may run: 0 = no limit, or a number with a unit (30min, 2h)", objects: "apply = schema-obj creates the views and other objects of the layer; report = it only reports them" };
function drawLP() {
  const d = LP.d, E = LP.edit;
  const cell = (l, f) => { const v = l[f], at = `data-lp="${l.name}" data-f="${f}" aria-label="${l.name} ${f}"`;
    if (!E) return `<span class="mono">${esc(v)}</span>`;
    return f === "objects" ? `<select ${at}>${["apply", "report"].map(o => `<option ${o === v ? "selected" : ""}>${o}</option>`).join("")}</select>` : `<input ${at} value="${esc(v)}" autocomplete="off" spellcheck="false">`; };
  $("#prof-t").innerHTML = `<div class="toolbar"><span class="mono mut">${esc(d.file || "sweep_layers.json")}</span>${E ? pill("EDITING", "warn") : pill("read-only", "")}<span class="tr">${d.error ? "" : E ? '<button class="btn" id="lp-save">Save</button><button class="btn g" id="lp-cancel">Cancel</button>' : '<button class="btn g" id="lp-edit" title="Unlock the fields to change them">✎ Edit</button>'}</span></div>${err(d)}
    <table class="lpt"><tr><th>Layer</th>${LPF.map(([f, t]) => `<th title="${esc(LPH[f] || "")}">${t}</th>`).join("")}</tr>${(d.layers || []).map(l => `<tr><td style="color:var(${LCOL[l.name]})"><b>${esc(l.name)}</b></td>${LPF.map(([f]) => `<td>${cell(l, f)}</td>`).join("")}</tr>`).join("")}</table>`;
  if ($("#lp-edit")) $("#lp-edit").onclick = () => { LP.edit = true; drawLP(); };
  if (!E) return;
  const mark = () => { document.querySelectorAll("[data-lp]").forEach(i => { i.closest("td").classList.toggle("dirty", lpVal(i) !== lpOrig(i));});
    const n = lpCount(); $("#lp-save").disabled = !n; $("#lp-save").textContent = n ? `Save ${n} change${n > 1 ? "s" : ""}` : "Save"; };
  $("#prof-t").oninput = $("#prof-t").onchange = mark; mark();
  $("#lp-cancel").onclick = () => { if (lpCount() && !confirm("Discard your changes?")) return; LP.edit = false; drawLP(); };
  $("#lp-save").onclick = saveLP;
}
const lpVal = i => i.value.trim(), lpOrig = i => LP.d.layers.find(l => l.name === i.dataset.lp)[i.dataset.f];
function lpChanges() { const c = {}; document.querySelectorAll("[data-lp]").forEach(i => { if (lpVal(i) !== lpOrig(i)) (c[i.dataset.lp] = c[i.dataset.lp] || {})[i.dataset.f] = lpVal(i); }); return c; }
const lpCount = () => Object.values(lpChanges()).reduce((n, c) => n + Object.keys(c).length, 0);
async function saveLP() {
  const ch = lpChanges(), L = LP.d.layers, of = n => L.find(l => l.name === n), list = [];
  Object.entries(ch).forEach(([n, c]) => Object.entries(c).forEach(([f, v]) => list.push(`${n} ${LPF.find(x => x[0] === f)[1]}: ${of(n)[f]} → ${v}`)));
  if (!confirm(`Save to ${LP.d.file}?\n\n${list.join("\n")}\n\nA backup is made first. Steps that are already running keep their old values.\nThe file is tracked in git: a git pull that also changes it will stop with an error.`)) return;
  try { const r = await post("/api/layers/save", { mtime: LP.d.mtime, changes: ch }); toast(`Saved ${r.saved.length} change(s)` + (r.backup ? " · backup " + r.backup : "")); LP.d = await api("/api/settings"); LP.edit = false; if ($("#prof-t")) drawLP(); }
  catch (e) { toast(e.message, true); }
}
function openCheck(title, busy, url) {
  const m = document.createElement("div"); m.className = "modal";
  m.innerHTML = '<div class="card wide"><h3><span>' + esc(title) + '</span><span class="acts"><button class="btn g" id="ck-re">↻ Re-run</button><button class="btn g" id="ck-x">✕ Close</button></span></h3><div id="ck-body"></div></div>';
  document.body.appendChild(m);
  const body = $("#ck-body", m), re = $("#ck-re", m), close = () => { m.remove(); document.removeEventListener("keydown", esc_); }, esc_ = e => { if (e.key === "Escape") close(); };
  document.addEventListener("keydown", esc_); $("#ck-x", m).onclick = close; m.addEventListener("mousedown", e => { if (e.target === m) close(); });
  const run = async () => { re.disabled = true; body.innerHTML = '<div class="ck-run"><span class="spin"></span> ' + esc(busy) + '</div>';
    try { body.innerHTML = drawCheck(await post(url)); } catch (e) { body.innerHTML = `<div class="err">⚠ ${esc(e.message)}</div>`; } re.disabled = false; };
  re.onclick = run; run();
}
const STABS = [["dbs", "Databases"], ["env", "Environment"], ["users", "Users"], ["https", "Security"]];
V.settings = async () => {
  const tab = ST.tab, pane = await { dbs: async () => (await Promise.all([databasesTab(), profilesTab()])).join(""), env: environmentTab, users: usersTab, https: httpsTab }[tab]();
  after(() => document.querySelectorAll("[data-sttab]").forEach(e => e.onclick = () => {
    if (e.dataset.sttab === tab) return;
    if (tab === "dbs" && LP.edit && lpCount() && !confirm("Discard your changes?")) return;
    ST.tab = e.dataset.sttab; render(); }));
  return `<div class="tabs">${STABS.map(([k, t]) => `<div class="${k === tab ? "on" : ""}" data-sttab="${k}">${t}</div>`).join("")}</div>` + pane;
};
const editing = what => new Error(`the ${what} being edited (Save or Cancel first). Nothing you typed was changed.`);
async function profilesTab() {
  const d = await api("/api/settings");
  after(() => { LP.d = d; LP.edit = false; drawLP(); RFN.prof = async () => { if (LP.edit) throw editing("layer profiles are"); LP.d = await api("/api/settings"); drawLP(); }; });
  return '<div class="card" data-rc="prof"><h3>Layer profiles</h3><div id="prof-t"></div></div>';
}
async function environmentTab() {
  const ef = await api("/api/env").catch(e => ({ error: e.message })); if (ef.error) return `<div class="card" data-rc="env"><h3>Settings file</h3><div class="err">⚠ ${esc(ef.error)}</div></div>`;
  EV.ok = false;                                              // the warning comes again with every visit of the tab
  after(() => { EV.d = ef; RFN.env = loadEnv; drawEnv(); $("#env-q").oninput = e => { EV.q = e.target.value; drawEnv(); }; });
  return `<div data-rc="env">${gbar(`<input id="env-q" class="ts" placeholder="🔍 search…" value="${esc(EV.q)}" spellcheck="false" aria-label="Find a setting">`, '<span class="chips" id="env-c"></span>', '<span id="env-i"></span>')}</div><div id="env-b"></div>`;
}

/* ---- Users (admins) ---- */
function formDialog(title, body, word, run) {
  const m = document.createElement("div"); m.className = "modal";
  m.innerHTML = `<form class="card"><h3>${esc(title)}</h3>${body}<div class="err" data-msg style="min-height:18px;margin-top:10px;font-size:13px"></div><div style="margin-top:8px;display:flex;gap:8px;justify-content:flex-end"><button type="button" class="btn g" data-x>Cancel</button><button class="btn" data-go>${esc(word)}</button></div></form>`;
  document.body.appendChild(m); m.querySelector("[data-x]").onclick = () => m.remove();
  const go = m.querySelector("[data-go]");
  m.querySelector("form").onsubmit = async e => { e.preventDefault(); go.disabled = true; try { await run(m); m.remove(); } catch (x) { m.querySelector("[data-msg]").textContent = x.message; } go.disabled = false; };
  const first = m.querySelector("input,select"); if (first) first.focus();
  return m;
}
const field = (label, html) => `<label style="display:block;font-size:12px;color:var(--mut);margin:12px 0 5px">${label}</label>${html}`;
const tempField = min => field(`Temporary password (at least ${min} characters; the user must choose a new one at the first login)`, `<div style="display:flex;gap:8px"><input data-pw autocomplete="off" class="mono" style="flex:1"><button type="button" class="btn g" data-gen>Generate</button></div>`);
function bindGen(m) { const g = () => { const A = "abcdefghjkmnpqrstuvwxyzABCDEFGHJKLMNPQRSTUVWXYZ23456789", b = crypto.getRandomValues(new Uint32Array(16)); m.querySelector("[data-pw]").value = [...b].map((x, i) => (i && i % 4 === 0 ? "-" : "") + A[x % A.length]).join(""); }; m.querySelector("[data-gen]").onclick = g; g(); }
const passwordDialog = () => formDialog("Change password", (ME.demo && !ME.auth ? `<p class="mut" style="font-size:13px">Demo: the current password is <code>${(DLU[ME.user] || DLU.admin)[1]}</code>. Nothing is saved.</p>` : "") + field("Current password", '<input type="password" data-old autocomplete="current-password" style="width:100%">') + field(`New password (at least ${ME.min_password} characters)`, '<input type="password" data-new autocomplete="new-password" style="width:100%">') + field("Repeat the new password", '<input type="password" data-rep autocomplete="new-password" style="width:100%">'), "Change password", async m => {
  const v = k => m.querySelector(`[data-${k}]`).value; if (v("new") !== v("rep")) throw new Error("The new passwords are not the same."); await post("/api/password", { old: v("old"), new: v("new") }); toast(ME.demo && !ME.auth ? "Password changed (demo: nothing is saved)" : "Password changed"); });
const ME_CERT = { warn: 30, red: 7 };      // the same limits as CERT_WARN_DAYS / CERT_RED_DAYS
const certState = n => n === null || n === undefined ? "" : n < ME_CERT.red ? "err" : n < ME_CERT.warn ? "warn" : "ok";
const certLeft = n => n < 0 ? "expired" : n === 0 ? "expires within 24 hours" : `${fmt(n)} day${n === 1 ? "" : "s"} left`;
async function httpsTab() {
  const d = await api("/api/https"); if (d.error) return err(d);
  const day = t => t ? new Date((t + 19800) * 1000).toISOString().replace("T", " ").slice(0, 16) + " IST" : "—", row = (k, v) => `<tr><td class="mut" style="width:210px">${k}</td><td>${v}</td></tr>`;
  const cmd = c => `<div class="log" style="margin:6px 0 12px;white-space:pre-wrap;user-select:all">${esc(c)}</div>`, ip = /^\d+(\.\d+){3}$/.test(location.hostname) && location.hostname !== "127.0.0.1" ? location.hostname : "YOUR_EC2_IP";
  const make = `mkdir -p settings && openssl req -x509 -newkey rsa:2048 -nodes -days 365 -subj "/CN=sweep" -addext "subjectAltName=IP:${ip}" -keyout settings/sweep_key.pem -out settings/sweep_certificate.pem && chmod 600 settings/sweep_key.pem`;
  const start = cmd("python3 sweep_ui.py --stop") + cmd(`python3 sweep_ui.py --bg${d.port === 8000 ? "" : " --port " + d.port}`);
  if (!d.on) return `<div class="card" data-rc="cert"><h3><span>HTTPS certificate</span>${pill("HTTPS is off", "warn")}</h3><p style="margin-bottom:12px">Passwords and pages cross the network unencrypted. The UI was started with <span class="mono">--http</span>. Run these commands on the server, in the SWEEP folder, to turn HTTPS on.</p>
    <p class="mut">1. Create a certificate. Skip this when you have one: then put it into the ui folder as <span class="mono">sweep_certificate.pem</span> and <span class="mono">sweep_key.pem</span>.</p>${cmd(make)}<p class="mut">2. Restart the UI without <span class="mono">--http</span>:</p>${start}
    <p class="mut">Then open <b>https://</b> instead of http://. A certificate you made yourself shows a browser warning; one from your company or a public CA does not.</p></div>`;
  const st = certState(d.days), total = d.until && d.since ? (d.until - d.since) / 86400 : 0;
  const note = (c, t) => `<div class="card" style="border-left:4px solid var(--${c})">${t}</div>`;
  return (d.problem ? note("err", `<b class="err">⚠ Problem with the files:</b> ${esc(d.problem)}`) : "")
    + (d.changed ? note("warn", `<b class="warn">Restart needed.</b> The files were replaced after the UI started${d.new_until ? `; the new certificate is valid until <b>${day(d.new_until)}</b>` : ""}. The UI uses the old one until you restart it:${start}`) : "")
    + (!d.changed && (st === "warn" || st === "err") ? note(st, `<b class="${st}">⚠ The certificate ${d.days < 0 ? "has expired" : "expires soon"}.</b> Replace the two files with a new certificate and key, then restart the UI.${d.self_signed ? cmd(make) : ""}${start}`) : "")
    + `<div class="row"><div class="card" data-rc="cert"><h3><span>Certificate</span>${pill("HTTPS is on", "ok")}</h3>
      <div style="font-size:30px;font-weight:700" class="${st}">${d.days === null ? "Expiry unknown" : certLeft(d.days)}</div>${total ? bar(100 * Math.max(0, d.days) / total, st === "ok" ? "ok" : "") : ""}
      <table style="margin-top:12px">${row("Expires", `<b>${day(d.until)}</b>`)}${row("Valid from", day(d.since))}${row("Issued to", esc(d.subject || "—"))}${row("Names and addresses covered", (d.names || []).map(n => `<span class="pill">${esc(n)}</span>`).join(" ") || "—")}
      ${row("Issued by", `${esc(d.issuer || "—")} ${d.self_signed ? pill("self-signed", "warn") : ""}`)}${row("File", `<span class="mono">${esc(d.cert)}</span>`)}</table>${d.self_signed ? '<p class="mut" style="font-size:12px;margin-top:10px">Self-signed: the connection is encrypted, but browsers show a warning.</p>' : ""}</div>
    <div class="card" data-rc="key"><h3>Private key</h3><table>${row("Belongs to the certificate", d.match === "yes" ? pill("yes", "ok") : d.match ? pill(d.match, "err") : "—")}
      ${row("Readable only by its owner", d.mode ? (d.key_private ? pill("yes", "ok") : pill("no", "err")) + ` <span class="mut mono">${esc(d.mode)}</span>` : "—")}${row("File", `<span class="mono">${esc(d.key)}</span>`)}</table>
      ${d.mode && !d.key_private ? `<p class="err" style="margin-top:12px">Other users of the server can open the key. Run:</p>${cmd("chmod 600 " + d.key)}` : ""}<p class="mut" style="font-size:12px;margin-top:12px">The content of the key is never shown here: whoever has it can pretend to be this site.</p></div></div>`;
}
async function usersTab() {
  const d = await api("/api/users"), when = t => t ? new Date((t + 19800) * 1000).toISOString().replace("T", " ").slice(0, 16) : "never";
  const op = async (o, msg) => { await post("/api/users", o); toast(msg); render(); };
  const gsel = cur => `<select data-g style="width:100%">${Object.entries(d.groups).map(([k, t]) => `<option value="${k}" ${k === cur ? "selected" : ""}>${t}${k === "admin" ? " (full access)" : " (read-only pages)"}</option>`).join("")}</select>`;
  after(() => {
    $("#us-add").onclick = () => bindGen(formDialog("Add user", field("Username", '<input data-n autocomplete="off" autocapitalize="off" style="width:100%">') + field("Role", gsel("viewer")) + tempField(d.min_password), "Add user", m => { const n = m.querySelector("[data-n]").value.trim().toLowerCase(); return op({ op: "add", name: n, group: m.querySelector("[data-g]").value, password: m.querySelector("[data-pw]").value }, "Added " + n); }));
    document.querySelectorAll("[data-uop]").forEach(b => b.onclick = () => {
      const n = b.dataset.u, u = d.users.find(x => x.name === n), k = b.dataset.uop;
      if (k === "group") formDialog("Change role of " + n, field("Role", gsel(u.group)), "Save", m => op({ op: k, name: n, group: m.querySelector("[data-g]").value }, "Saved " + n));
      else if (k === "reset") bindGen(formDialog("Reset password of " + n, tempField(d.min_password), "Reset password", m => op({ op: k, name: n, password: m.querySelector("[data-pw]").value }, "Password reset for " + n)));
      else formDialog({ disable: "Disable ", enable: "Enable ", delete: "Delete " }[k] + n + "?", `<p class="mut">${{ disable: "The user is logged out and cannot log in until you enable the account again.", enable: "The user can log in again with the same password.", delete: "The user is logged out and the account is removed. The audit log keeps its entries." }[k]}</p>`, { disable: "Disable", enable: "Enable", delete: "Delete" }[k], () => op({ op: k, name: n }, "Done: " + n));
    });
  });
  const btn = (k, t, c) => n => `<button class="btn ${c || "g"}" style="padding:3px 10px" data-uop="${k}" data-u="${esc(n)}">${t}</button>`;
  return `${gbar('<input data-filter="#us-wrap" placeholder="🔍 search…" class="ts">', "", '<button class="btn" id="us-add">+ Add user</button>')}<div class="card" id="us-wrap" data-rc="users"><h3>Users <span class="mut" style="text-transform:none">Admin: everything · Viewer: only status, numbers and the validate / reconcile reports</span></h3>
  <table><tr><th>Username</th><th>Role</th><th>Status</th><th>Last login</th><th>Created</th><th></th></tr>${d.users.map(u => `<tr><td><b>${esc(u.name)}</b>${u.name === ME.user ? ' <span class="mut">(you)</span>' : ""}</td><td>${pill(d.groups[u.group], u.group === "admin" ? "err" : "run")}</td><td>${u.disabled ? pill("disabled", "warn") : u.must_change ? pill("temporary password", "") : pill("active", "ok")}</td><td class="mono">${when(u.last_login)}</td><td class="mono">${when(u.created)}</td>
    <td><span style="display:inline-flex;gap:6px">${btn("group", "Role")(u.name)}${btn("reset", "Reset password")(u.name)}${u.disabled ? btn("enable", "Enable")(u.name) : btn("disable", "Disable")(u.name)}${btn("delete", "Delete", "d")(u.name)}</span></td></tr>`).join("")}</table></div>`;
}

/* ---- shell ---- */
/* ---- generic filterable, sortable, paged table (search, filters, date range, page size, CSV export) ---- */
const TS = {}; let DSM = null;
const dsMeta = async () => DSM || (DSM = await api("/api/datasets"));
const dur = s => { s = Number(s); if (!isFinite(s)) return "—"; if (s >= 59.95) s = Math.round(s); if (s >= 3600) return `${Math.floor(s / 3600)}h ${String(Math.floor(s % 3600 / 60)).padStart(2, "0")}m`; if (s >= 60) return `${Math.floor(s / 60)}m ${String(s % 60).padStart(2, "0")}s`; return s.toFixed(1) + "s"; };
/* a file shows its name; a click opens the full S3 path with Copy */
const s3f = v => /^promote:/.test(v || "") ? `<span title="${esc(v)}">${/#\d+$/.test(v) ? "delta " + v.split("#").pop() : /#model$/.test(v) ? "changes of the data model" : "whole table"}</span>` : v ? `<a class="s3f mono" role="button" tabindex="0" data-s3="${esc(v)}" title="${esc(v)}&#10;Click to copy the full path">${esc(String(v).replace(/\/+$/, "").split("/").pop())}</a>` : '<span class="mut">—</span>';
function cell(v, kind) {
  if (v === null || v === undefined || v === "") return '<span class="mut">—</span>';
  switch (kind) {
    case "int": return `<span class="n">${fmt(v)}</span>`;
    case "bytes": return `<span class="n">${bytes(v)}</span>`;
    case "secs": return `<span class="n">${dur(v)}</span>`;
    case "ts": return `<span class="mono">${esc(String(v).slice(0, 19))}</span>`;
    case "status": return pill(v, sc(v));
    case "bool": return v === true || v === "t" || v === "true" ? '<span class="ok">✓</span>' : '<span class="mut">—</span>';
    case "mono": return `<span class="mono">${esc(v)}</span>`;
    case "s3": return s3f(v);
    case "long": return `<span class="mut" title="${esc(v)}">${esc(String(v).slice(0, 70))}${String(v).length > 70 ? "…" : ""}</span>`;
    default: return esc(v);
  }
}
async function mountTable(el, cfg) {
  const S = TS[cfg.id] = TS[cfg.id] || { q: "", f: {}, from: "", to: "", sort: "", dir: "desc", page: 0, size: 50 };
  const meta = (await dsMeta()).datasets[cfg.meta || cfg.ds];
  const qs = (extra) => { const p = new URLSearchParams(Object.assign({ layer: cfg.layer ? cfg.layer() : "bronze", q: S.q, from: S.from, to: S.to, sort: S.sort, dir: S.dir, page: S.page, size: S.size }, cfg.params ? cfg.params() : {}, extra || {})); Object.entries(S.f).forEach(([k, v]) => { if (v) p.set("f_" + k, v); }); return p; };
  const filt = meta.filters.filter(f => f.options).map(f => `<select data-f="${f.k}" title="${esc(f.label)}"><option value="">${esc(f.label)}: any</option>${f.options.map(o => `<option ${S.f[f.k] === o ? "selected" : ""}>${esc(o)}</option>`).join("")}</select>`).join("");
  el.innerHTML = gbar(`<input data-q placeholder="🔍 search…" value="${esc(S.q)}" class="ts">`, (cfg.lead || "") + filt + (meta.date ? gDate(S) : ""),
    `<select data-size title="Rows per page">${[25, 50, 100, 200, 500].map(n => `<option value="${n}" ${n === S.size ? "selected" : ""}>${n} rows</option>`).join("")}</select>${gPage("data-prev disabled", "data-page", "data-next disabled", "page 1")}<button class="btn g" data-clear>Clear</button>${isAdmin() ? '<a class="btn g" data-export download style="text-decoration:none">⬇ CSV</a>' : ""}`)
    + '<div class="dt-extra"></div><div class="card dt-body"><span class="mut">Loading…</span></div>';
  if (cfg.wire) cfg.wire(el);
  const body = el.querySelector(".dt-body"), prev = el.querySelector("[data-prev]"), next = el.querySelector("[data-next]");
  prev.onclick = () => { S.page = Math.max(0, S.page - 1); prev.disabled = next.disabled = true; draw(); };
  next.onclick = () => { S.page++; prev.disabled = next.disabled = true; draw(); };
  const draw = el._draw = async strict => {
    if (isAdmin()) el.querySelector("[data-export]").href = "/api/export?" + qs({ ds: cfg.exportKey || cfg.ds, page: 0 });
    let d; try { d = await api(cfg.endpoint + "?" + qs({ ds: cfg.ds })); } catch (e) { if (strict === true) throw e; body.innerHTML = `<div class="err">⚠ ${esc(e.message)}</div>`; return; }
    if (d.error && strict === true) throw new Error(d.error);
    if (d.error) { body.innerHTML = noSetup(d.error) ? setupCard("", "") : `<div class="err">⚠ ${esc(d.error)}</div>`; return; }
    if (cfg.extra) el.querySelector(".dt-extra").innerHTML = cfg.extra(d);
    const arrow = k => S.sort === k ? (S.dir === "asc" ? " ▲" : " ▼") : "";
    body.innerHTML = `<table><tr>${d.cols.map(c => `<th class="sortable ${["int", "bytes", "secs"].includes(c.kind) ? "n" : ""}" data-sort="${c.k}">${esc(c.label)}${arrow(c.k)}</th>`).join("")}</tr>
      ${d.rows.map((r, i) => `<tr class="${cfg.onRow ? "click" : ""}" data-i="${i}">${d.cols.map(c => `<td class="${["int", "bytes", "secs"].includes(c.kind) ? "n" : ""}">${cell(r[c.k], c.kind)}</td>`).join("")}</tr>`).join("") || `<tr><td colspan="${d.cols.length}" class="mut">${esc(cfg.empty && cfg.empty() || "No rows match.")}</td></tr>`}</table>`;
    body.querySelectorAll("[data-sort]").forEach(th => th.onclick = () => { const k = th.dataset.sort; S.dir = S.sort === k && S.dir === "desc" ? "asc" : "desc"; S.sort = k; S.page = 0; draw(); });
    el.querySelector("[data-page]").textContent = `page ${d.page + 1}`; prev.disabled = !d.page; next.disabled = !d.has_more;
    if (cfg.onRow) body.querySelectorAll("tr.click").forEach(tr => tr.onclick = () => cfg.onRow(d.rows[+tr.dataset.i]));
  };
  let t = null; const later = () => { clearTimeout(t); t = setTimeout(() => { S.page = 0; draw(); }, 350); };
  el.querySelector("[data-q]").oninput = e => { S.q = e.target.value; later(); };
  el.querySelectorAll("[data-f]").forEach(x => { x.onchange = x.oninput = e => { S.f[x.dataset.f] = e.target.value; later(); }; });
  gDateOn(el, S, later);
  el.querySelector("[data-size]").onchange = e => { S.size = +e.target.value; S.page = 0; draw(); };
  el.querySelector("[data-clear]").onclick = () => { Object.assign(S, { q: "", f: {}, from: "", to: "", days: "", sort: "", dir: "desc", page: 0 }); mountTable(el, cfg); };
  draw();
}
/* the one bar of every list: the search over the full width; below it what is shown (view, layer, filters, dates) on the left, pages and buttons on the right */
const gbar = (search, left, right) => `<div class="card gb">${search}<div class="gr"><div class="gl">${left || ""}</div><div class="gp">${right || ""}</div></div></div>`;
const gPage = (prev, info, next, text) => `<button class="btn g pgb" ${prev} aria-label="Previous page" title="Previous page">‹</button><span class="mut" ${info}>${text || ""}</span><button class="btn g pgb" ${next} aria-label="Next page" title="Next page">›</button>`;
const layerSel = (id, cur) => `<select id="${id}" title="Layer">${LAYERS.map(l => `<option value="${l}" ${l === cur ? "selected" : ""}>Layer: ${l}</option>`).join("")}</select>`;
const istDay = n => new Date(Date.now() + 19800000 - n * 86400000).toISOString().slice(0, 10), GDAYS = [["", "Date: any"], ["0", "Today"], ["6", "Last 7 days"], ["29", "Last 30 days"], ["x", "Choose dates…"]];
const gDate = S => { const m = S.days !== undefined ? S.days : S.from || S.to ? "x" : ""; return `<select data-days title="Date">${GDAYS.map(([v, l]) => `<option value="${v}" ${v === m ? "selected" : ""}>${l}</option>`).join("")}</select><span class="gdx" ${m === "x" ? "" : "hidden"}><input type="date" data-from value="${esc(S.from)}" aria-label="from"><span class="mut">to</span><input type="date" data-to value="${esc(S.to)}" aria-label="to"></span>`; };
const gDateOn = (el, S, go) => { const d = el.querySelector("[data-days]"), x = el.querySelector(".gdx"); if (!d) return;
  d.onchange = () => { S.days = d.value; x.hidden = d.value !== "x"; if (d.value === "x") return; S.from = d.value === "" ? "" : istDay(+d.value); S.to = ""; go(); };
  x.querySelector("[data-from]").onchange = e => { S.from = e.target.value; go(); }; x.querySelector("[data-to]").onchange = e => { S.to = e.target.value; go(); }; };
const segBtn = (items, cur, attr) => `<div style="display:inline-flex;gap:0">${items.map(([k, t]) => `<button class="btn ${k === cur ? "" : "g"}" style="border-radius:0" ${attr}="${k}">${t}</button>`).join("")}</div>`;

/* ---- Deltas & Rejects > DELTA REGISTRY and REJECTS ---- */
const DLB = { v: "table", q: "", f: "", page: 1, day: 1, d: null, n: 0 }, RJB = { v: "over", q: "", track: "", from: "", to: "", open: "", more: 0, d: null, n: 0 };
const ldSeg = (a, cur, at) => `<span class="sw2" role="group" aria-label="View">${a.map(([k, t]) => `<button type="button" class="${k === cur ? "on" : ""}" ${at}="${k}" aria-pressed="${k === cur}">${t}</button>`).join("")}</span>`;
const ldTab = (s, t) => `<b class="mono"><span class="mut">${esc(s)}.</span>${esc(t)}</b>`, some = (n, w) => `${fmt(n)} ${w}${n === 1 ? "" : "s"}`, mdhm = t => String(t || "").slice(5, 16);
/* the pop-up of one delta: its rows, how far it got, its files and run */
async function deltaPop(layer, schema, table, seq) {
  const m = boxDialog(`Delta ${seq}`, '<div class="ck-run"><span class="spin"></span> Reading the delta…</div>', '<button class="btn g" data-all>All deltas of this table</button><button class="btn g" data-tx>Open in Table Explorer</button><button class="btn g" data-x>Close</button>'), box = m.querySelector("[data-body]"); m.firstElementChild.style.cssText = "width:min(780px,95vw);max-width:none;max-height:92vh;overflow:auto"; escClose(m);
  m.querySelector("[data-tx]").onclick = () => { m.remove(); TB.sel = `${schema}.${table}`; TB.open.add(schema); TB.layer = layer; location.hash = "#tables"; };
  m.querySelector("[data-all]").onclick = () => { m.remove(); DLB.v = "all"; TS["ld-deltas"] = { ...fresh(), q: `${schema}.${table}` }; render(); };
  let d; try { d = await api("/api/deltas/one?" + new URLSearchParams({ layer, schema, table, seq })); if (d.error) throw new Error(d.error); } catch (e) { box.innerHTML = errLine(e.message); return; }
  const rst = d.status === "RESET", files = String(d.source_uris || "").split(/\s*[,;\n]\s*/).filter(Boolean), line = (k, v) => v ? `<tr><td class="mut" style="width:140px">${k}</td><td>${v}</td></tr>` : "";
  box.innerHTML = `<h2 class="mono" style="font-size:19px;margin:0 0 8px;overflow-wrap:anywhere"><span class="mut" style="font-weight:500">${esc(schema)}.</span>${esc(table)}</h2><div style="font-size:15px">${rst ? "<b>The table was reset here.</b> The deltas before this number no longer count." : `<b>${some(d.rows_total, "row")}</b>${d.full_copy ? " as a full copy of the table" : `: ${fmt(d.rows_inserted)} inserted and ${fmt(d.rows_updated)} updated`}`} ${esc(String(d.applied_at || "").slice(0, 16))}</div>
    <div class="olp">${d.layers.map(l => { const has = l.seq !== null && l.seq >= d.seq; return `<div class="${has ? "" : "o"}" style="${layVar(l.name)}"><i>${has ? "✓" : l.seq === null ? "?" : "–"}</i><b>${esc(l.name)}</b><small>${has ? "has it" : l.seq === null ? "not readable" : l.seq ? "is at delta " + fmt(l.seq) : "has no delta"}</small></div>`; }).join("")}</div>
    <table>${line(files.length === 1 ? "File" : `Files (${fmt(files.length)})`, files.length ? files.slice(0, 30).map(s3f).join("<br>") + (files.length > 30 ? `<div class="mut">and ${fmt(files.length - 30)} more</div>` : "") : "")}${line("Run", `<span class="mono">${esc(d.run_id)}</span>`)}${line("First loaded into", esc(d.origin_layer || ""))}${line("Rows kept in", rst ? "" : d.purged ? "purged: the rows are no longer kept" : d.delta_table ? `<span class="mono">${esc(d.delta_table)}</span>` : "")}${line("Written", d.created_at && d.created_at !== d.applied_at ? `<span class="mono">${esc(d.created_at)}</span>` : "")}${line("Message", esc(d.message || ""))}</table>`;
}
function escClose(m) { const key = e => { if (!m.isConnected) return document.removeEventListener("keydown", key); if (e.key === "Escape" && [...document.querySelectorAll(".modal")].pop() === m) { document.removeEventListener("keydown", key); if (m.back && m.back()) { document.addEventListener("keydown", key); return; } m.remove(); } }; document.addEventListener("keydown", key); }
function deltasTab() {
  const view = ldSeg([["table", "▥ By table"], ["day", "◷ By day"], ["all", "☰ All deltas"]], DLB.v, "data-dv"), all = DLB.v === "all";
  after(() => {
    const dvOn = () => { document.querySelectorAll("[data-dv]").forEach(e => e.onclick = () => { DLB.v = e.dataset.dv; render(); }); $("#ld-layer").onchange = e => { LD.layer = e.target.value; DLB.page = DLB.day = 1; render(); }; };
    if (!all) dvOn();
    if (all) { const host = $("#ld-table"); RFN.table = () => host._draw && host._draw(true); mountTable(host, { lead: view + layerSel("ld-layer", LD.layer), wire: dvOn, id: "ld-deltas", ds: "deltas", endpoint: "/api/data", layer: () => LD.layer, onRow: r => deltaPop(LD.layer, r.schema, r.table, r.seq) }); return; }
    let tm; $("#dl-q").oninput = e => { clearTimeout(tm); tm = setTimeout(() => { DLB.q = e.target.value.trim(); DLB.page = DLB.day = 1; dlLoad().catch(x => toast(x.message, true)); }, 300); }; RFN.deltas = () => dlLoad(true); dlLoad().catch(e => { if ($("#dl-b")) $("#dl-b").innerHTML = `<div class="card">${errLine(e.message)}</div>`; });
  });
  if (all) return `<div data-rc="table"><div id="ld-table"></div></div>`;
  return `<div data-rc="deltas">${gbar(`<input id="dl-q" class="ts" placeholder="🔍 search…" value="${esc(DLB.q)}" spellcheck="false" aria-label="Search">`, view + layerSel("ld-layer", LD.layer) + '<span class="chips" id="dl-c"></span>', '<span id="dl-p" style="display:contents"></span>')}</div><div class="l5k" id="dl-k"></div><div id="dl-b"><div class="card mut">Loading…</div></div>`;
}
async function dlLoad(strict) {
  const n = ++DLB.n, day = DLB.v === "day", ask = x => api(x).then(d => { if (d.error) throw new Error(d.error); return d; }), P = { layer: LD.layer, q: DLB.q };
  const [b, d] = await Promise.all([ask("/api/deltas/board?" + new URLSearchParams({ ...P, f: day ? "" : DLB.f, page: DLB.page })), day ? ask("/api/deltas/days?" + new URLSearchParams({ ...P, page: DLB.day })) : null]);
  if (n !== DLB.n || !$("#dl-b")) return; const k = b.kpi, box = $("#dl-b"), kc = (v, t, c) => `<div class="card ${v && c || ""}"><b>${fmt(v)}</b><span>${t}</span></div>`;
  $("#dl-k").innerHTML = kc(k.deltas, `delta${k.deltas === 1 ? "" : "s"} of ${some(k.tables, "table")}`) + kc(k.missing, `table${k.missing === 1 ? "" : "s"} with a missing number`, "bad") + kc(k.behind, `table${k.behind === 1 ? "" : "s"} where a layer is behind`, "wrn") + (k.failed ? kc(k.failed, `failed delta${k.failed === 1 ? "" : "s"}`, "bad") : kc(k.purged, `purged delta${k.purged === 1 ? "" : "s"}, rows no longer kept`));
  $("#dl-c").innerHTML = day ? "" : [["", "All"], ["missing", "With a gap"], ["behind", "Behind"], ["failed", "Failed"]].concat(DLB.f.startsWith("behind:") ? [[DLB.f, "Behind in " + DLB.f.slice(7)]] : []).filter(x => x[0] !== "failed" || b.counts.failed).map(([f, t]) => `<button class="chip ${DLB.f === f ? "on" : ""}" data-df="${esc(f)}">${esc(t)}<b>${fmt(b.counts[f])}</b></button>`).join("");
  document.querySelectorAll("#dl-c [data-df]").forEach(e => e.onclick = () => { DLB.f = e.dataset.df; DLB.page = 1; dlLoad().catch(x => toast(x.message, true)); });
  box.innerHTML = day ? dlDays(d) : dlTables(b);
  $("#dl-p").innerHTML = day ? gPage(`data-dp="${d.page - 1}" ${d.page > 1 ? "" : "disabled"}`, "", `data-dp="${d.page + 1}" ${d.more ? "" : "disabled"}`, `page ${fmt(d.page)}`) : gPage(`data-dp="${b.page - 1}" ${b.page > 1 ? "" : "disabled"}`, "", `data-dp="${b.page + 1}" ${b.page < b.pages ? "" : "disabled"}`, `page ${fmt(b.page)} of ${fmt(Math.max(1, b.pages))}`);
  box.querySelectorAll("[data-dq]").forEach(e => e.onclick = () => deltaPop(LD.layer, e.dataset.ds, e.dataset.dt, e.dataset.dq)); $("#dl-p").querySelectorAll("[data-dp]").forEach(e => e.onclick = () => { if (day) DLB.day = +e.dataset.dp; else DLB.page = +e.dataset.dp; dlLoad().catch(x => toast(x.message, true)); scrollTo(0, 0); });
  box.querySelectorAll("[data-dd]").forEach(e => e.onclick = () => { DLB.v = "all"; TS["ld-deltas"] = { ...fresh({ status: "SUCCESS" }), from: e.dataset.dd, to: e.dataset.dd }; render(); });
  box.querySelectorAll("[data-do]").forEach(e => e.onclick = () => { DLB.v = "all"; TS["ld-deltas"] = { ...fresh(), q: `${e.dataset.ds}.${e.dataset.dt}` }; render(); });
}
const dlTip = r => `Delta ${r.seq}: ${r.status === "RESET" ? "table reset" : some(r.rows, "row") + (r.full ? ", full copy" : "") + (r.purged ? ", purged" : "")} · ${String(r.applied_at || "").slice(0, 16)}`;
function dlTables(b) {
  if (!b.tables.length) return `<div class="card mut">${DLB.q || DLB.f ? "No tables match." : `There are no deltas in ${esc(LD.layer)} yet.`}</div>`;
  const L = b.layers, max = Math.max(1, ...b.tables.flatMap(t => t.bars.map(x => x.rows))), tall = n => Math.max(5, Math.round(46 * Math.sqrt(n / max)));
  const strip = t => { const by = new Map(t.bars.map(x => [x.seq, x])), from = Math.max(t.first || 1, t.last - b.bars + 1), low = Math.min(from, ...t.bars.map(x => x.seq)), out = [], at = `data-ds="${esc(t.schema)}" data-dt="${esc(t.table)}"`, old = t.n - t.bars.filter(x => x.status !== "RESET").length;
    if (old > 0) out.push(`<button type="button" class="dbo" ${at} data-do title="Show all deltas of this table">+${fmt(old)}<small>older</small></button>`);
    for (let s = low; s <= t.last; s++) { const r = by.get(s); if (r) out.push(r.status === "RESET" ? `<button type="button" class="dbr z" data-dq="${s}" ${at} title="${esc(dlTip(r))}"><i>⟲</i><small>${s}</small></button>` : `<button type="button" class="dbr ${r.status !== "SUCCESS" ? "f" : r.purged ? "p" : r.full ? "c" : ""}" data-dq="${s}" ${at} title="${esc(dlTip(r))}"><i style="height:${tall(r.rows)}px">${r.status !== "SUCCESS" ? "✕" : ""}</i><small>${s}</small></button>`); else if (s >= from) out.push(`<span class="dbr g" title="Delta ${s} is missing"><i>?</i><small>${s}</small></span>`); }
    return `<div class="dst">${out.join("")}</div>`; };
  const cell = (v, l) => v === "?" ? `<div class="dly" title="${esc(l)} could not be read">?</div>` : !v ? `<div class="dly" title="not in ${esc(l)}">–</div>` : v.behind ? `<div class="dly lag">${v.seq ? "at " + fmt(v.seq) : "none"}<small>${fmt(v.behind)} behind</small></div>` : `<div class="dly ok5">✓<small>${v.seq ? "delta " + fmt(v.seq) : ""}</small></div>`;
  return `<div class="card" style="padding:0;overflow:hidden"><div style="overflow-x:auto"><div class="dgr" style="--n:${L.length}"><div class="dsr hd"><span>Table</span><span>The last ${b.bars} deltas · the height shows the number of rows</span>${L.map(l => `<span style="color:var(${LCOL[l] || "--fg"})" title="${esc(l)}">${esc(l)}</span>`).join("")}</div>
    ${b.tables.map(t => { const last = t.bars[t.bars.length - 1]; return `<div class="dsr"><div class="dnm">${ldTab(t.schema, t.table)}<small>${last && last.status !== "RESET" ? `last ${esc(mdhm(last.applied_at))} · ${some(last.rows, "row")}` : `reset ${esc(mdhm(t.applied_at))}`}${t.missing ? ` · <span class="err">${some(t.missing, "number")} missing</span>` : ""}</small></div>${strip(t)}${L.map(l => cell(t.layers[l], l)).join("")}</div>`; }).join("")}</div></div>
    <div class="l5g"><span><i></i>delta</span><span><i class="c"></i>full copy</span><span><i class="p"></i>purged, rows no longer kept</span><span><i class="g"></i>number is missing</span>${b.tables.some(t => t.bars.some(x => x.status === "RESET")) ? "<span>⟲ table was reset</span>" : ""}<span style="margin-left:auto">Click a bar for its details</span></div></div>`;
}
function dlDays(d) {
  if (!d.days.length) return `<div class="card mut">${DLB.q ? "No deltas match." : `There are no deltas in ${esc(LD.layer)} yet.`}</div>`; const max = Math.max(1, ...d.days.flatMap(x => x.top.map(r => r.rows)));
  return d.days.map(x => { const D = new Date(x.day + "T00:00:00"), at = r => `data-ds="${esc(r.schema)}" data-dt="${esc(r.table)}"`; return `<div class="dyc ${x.failed ? "bad" : ""}"><div class="dyd"><b>${D.getDate()} ${D.toLocaleString("en", { month: "short" })}</b><small>${D.toLocaleString("en", { weekday: "long" })}</small></div><div class="dyx"><div class="dyb"><div class="dyh"><span><b>${some(x.n, "delta")}</b> · ${some(x.rows, "row")}${x.failed ? ` · <b class="err">${fmt(x.failed)} failed</b>` : ""}</span><span class="mut">${x.runs === 1 ? `run <span class="mono">${esc(x.run_id)}</span>` : some(x.runs, "run")}</span></div>
    ${x.top.map(r => `<button type="button" class="dyr" data-dq="${r.seq}" ${at(r)} title="${esc(dlTip(r))}"><span>${ldTab(r.schema, r.table)}</span><span class="mut">#${fmt(r.seq)}</span><span class="dyt"><i class="${r.status !== "SUCCESS" ? "f" : r.full ? "c" : r.purged ? "p" : ""}" style="width:${Math.max(.6, 100 * r.rows / max)}%"></i></span><span class="dyn">${r.status !== "SUCCESS" ? '<b class="err">✕ failed</b>' : some(r.rows, "row")} <span class="mut">${esc(String(r.applied_at || "").slice(11, 16))}</span></span></button>`).join("")}${x.n > x.top.length ? `<button type="button" class="dym" data-dd="${esc(x.day)}">Show all ${fmt(x.n)} deltas of this day</button>` : ""}</div></div></div>`; }).join("");
}
/* rejects: reason -> [name, what is wrong] */
const RJN = { BAD_VALUE: ["Wrong value", "does not fit the column type"], NOT_NULL: ["Empty value", "a column must not be empty"], CHECK: ["Rule broken", "a rule (CHECK) of the table refuses it"], FK_MISSING: ["Parent row missing", "load the parent table first"], ALT_KEY_CONFLICT: ["Value already used", "another row has this unique value"], DUPLICATE_KEY: ["Key already there", "the table already has this key"], KEY_EXISTS: ["Newer row kept", "a newer file brought this key"],
  DUP_IN_FILE: ["Duplicate in the file", "the last row with this key was used"], PK_BLANK: ["No key", "the row has no key value"], PK_SENTINEL: ["Placeholder key", "the key is only a placeholder"], ALL_NULL: ["Empty row", "nothing to load"], AUDIT_VALUE_TOO_LONG: ["Audit value too long", "createdby or modifiedby is too long"] };
const rjn = r => RJN[r] || [r, ""];
const HOW = { BAD_VALUE: "The value does not fit the column type. Change the type and reload, or correct the file and load it again.", NOT_NULL: "The column must not be empty. Allow empty values and reload, or correct the file and load it again.",
  FK_MISSING: "The parent row is missing. Load the parent table first, then reload.", CHECK: "A rule (CHECK) of the table refuses the value. Change the rule and reload, or correct the file and load it again.",
  ALT_KEY_CONFLICT: "Another row already has this unique value. Correct the file, or remove the other row and reload.", DUPLICATE_KEY: "The table already has a row with this key.", KEY_EXISTS: "A newer file brought a row with this key; the newer row was kept.",
  DUP_IN_FILE: "The key is in the file twice; the last row was used. Nothing to do.", PK_BLANK: "The row has no key value. Nothing can be loaded.", PK_SENTINEL: "The key is only a placeholder value. Nothing can be loaded.", ALL_NULL: "The row is empty. Nothing to do." };
function rejectsTab() {
  const view = ldSeg([["over", "▤ Overview"], ["all", "☰ All rows"]], RJB.v, "data-rv"), all = RJB.v === "all";
  after(() => {
    const rvOn = () => { document.querySelectorAll("[data-rv]").forEach(e => e.onclick = () => { RJB.v = e.dataset.rv; render(); }); $("#ld-layer").onchange = e => { LD.layer = e.target.value; RJB.open = ""; render(); }; };
    if (!all) rvOn();
    if (all) { const host = $("#ld-table"); RFN.table = () => host._draw && host._draw(true); mountTable(host, { lead: view + layerSel("ld-layer", LD.layer), wire: rvOn, id: "ld-rejects", ds: "rejects", endpoint: "/api/data", layer: () => LD.layer, onRow: r => rejectPop(r.reason, [{ schema: r.schema, table: r.table, track: r.track, rows: 0, again: false }], r) }); return; }
    const load = () => rjLoad().catch(e => { if ($("#rj-b")) $("#rj-b").innerHTML = `<div class="card">${errLine(e.message)}</div>`; }); RFN.rejects = () => rjLoad(); load();
    $("#rj-q").oninput = e => { RJB.q = e.target.value; RJB.more = 0; rjPaint(); }; $("#rj-t").onchange = e => { RJB.track = e.target.value; rjPaint(); }; gDateOn($(".gb"), RJB, load);
  });
  if (all) return `<div data-rc="table"><div id="ld-table"></div></div>`;
  return `<div data-rc="rejects">${gbar(`<input id="rj-q" class="ts" placeholder="🔍 search…" value="${esc(RJB.q)}" spellcheck="false" aria-label="Search">`, view + layerSel("ld-layer", LD.layer) + `<select id="rj-t" title="Track">${[["", "Track: any"], ["oracle", "oracle"], ["vsam", "vsam"]].map(([v, t]) => `<option value="${v}" ${v === RJB.track ? "selected" : ""}>${t}</option>`).join("")}</select>` + gDate(RJB), "")}</div><div id="rj-k"></div><div id="rj-b"><div class="card mut">Loading…</div></div>`;
}
async function rjLoad() { const n = ++RJB.n, d = await api("/api/rejects/board?" + new URLSearchParams({ layer: LD.layer, from: RJB.from, to: RJB.to })); if (d.error) throw new Error(d.error); if (n !== RJB.n || !$("#rj-b")) return; RJB.d = d; rjPaint(); }
function rjPaint() {
  if (!RJB.d || !$("#rj-b")) return; const q = RJB.q.trim().toLowerCase(), T = RJB.d.tables.filter(t => (!q || `${t.schema}.${t.table}`.toLowerCase().includes(q)) && (!RJB.track || t.track === RJB.track)), sum = (l, f) => l.reduce((a, x) => a + f(x), 0), tot = sum(T, t => t.rows), can = sum(T, t => t.again), by = new Map(), bronze = LD.layer === LAYERS[0], any = RJB.q || RJB.track || RJB.from || RJB.to;
  T.forEach(t => t.reasons.forEach(r => { const x = by.get(r.reason) || { rows: 0, again: r.again }; x.rows += r.rows; by.set(r.reason, x); })); const R = [...by].sort((a, b) => b[1].rows - a[1].rows), max = Math.max(1, ...T.map(t => t.rows)), show = T.slice(0, 50 + RJB.more), key = t => `${t.schema}.${t.table}`;
  $("#rj-k").innerHTML = tot ? `<div class="card"><div class="ldb" style="gap:8px 26px"><div style="flex:1;min-width:240px"><div style="font-size:19px;font-weight:700">${some(tot, "row")} ${tot === 1 ? "was" : "were"} not loaded${bronze ? "" : " into " + esc(LD.layer)}</div><div class="mut" style="margin-top:3px">${bronze ? "They are kept in a list. Fix the cause, then load them again; the files are not read again." : "They were refused while promoting. Only the rejected rows of bronze can be loaded again from the list."}</div></div>${bronze ? `<div style="flex:0 1 420px;min-width:260px"><div style="display:flex;justify-content:space-between;font-size:13px;margin-bottom:6px"><span><b>${fmt(can)}</b> can be loaded again</span><span class="mut">${fmt(tot - can)} never</span></div><div class="rbt"><i style="width:${100 * can / tot}%;background:var(--p1)"></i></div></div>` : ""}</div></div>
    <div class="rcs">${obFill(R.map(([r, x]) => `<button type="button" class="rcd fb" data-rr="${esc(r)}" title="${esc(HOW[r] || "")} Click to see the rows."><b>${esc(rjn(r)[0])}</b><code>${esc(r)}</code><div class="rcv">${fmt(x.rows)}</div><small>${bronze ? x.again ? "↻ " : "– " : ""}${esc(rjn(r)[1])}</small></button>`))}</div>` : "";
  $("#rj-b").innerHTML = !tot ? `<div class="card">${any ? '<span class="mut">No rejected rows match.</span>' : `<span class="dot ok"></span>No rejected rows in ${esc(LD.layer)}.`}</div>` : `<div class="card" style="padding:0;overflow:hidden">${show.map(t => { const open = RJB.open === key(t); return `<div class="rtr" data-rt="${esc(key(t))}" role="button" tabindex="0" aria-expanded="${open}"><span class="mut">${open ? "▾" : "▸"}</span><div>${ldTab(t.schema, t.table)}<small>${esc(t.track)} · ${some(t.reasons.length, "reason")}</small></div><div class="rbt"><i style="width:${100 * t.rows / max}%"></i></div><div class="rtn">${fmt(t.rows)}</div>${bronze ? `<button type="button" class="btn g" data-rl="${esc(key(t))}" ${t.again ? "" : 'disabled title="None of these rows can be loaded again"'}>↻ Reload…</button>` : ""}</div>${open ? `<div class="rdt">${t.reasons.map(r => `<button type="button" class="rgl" data-rr="${esc(r.reason)}" data-rk="${esc(key(t))}" title="${esc(HOW[r.reason] || "")} Click to see the rows."><b>${esc(rjn(r.reason)[0])}</b><code>${esc(r.reason)}</code><span class="mut">${esc(rjn(r.reason)[1])}</span><span class="rgn">${some(r.rows, "row")}</span><span class="rgc">›</span></button>`).join("")}</div>` : ""}`; }).join("")}
    ${T.length > show.length ? `<div style="padding:12px 16px;border-top:1px solid var(--line)"><button class="btn g" id="rj-m">Show ${fmt(Math.min(50, T.length - show.length))} more of ${fmt(T.length - show.length)} tables</button></div>` : ""}</div>`;
  const find = k => T.find(t => key(t) === k), rows = (r, k) => rejectPop(r, (k ? [find(k)] : T.filter(t => t.reasons.some(x => x.reason === r))).map(t => { const x = t.reasons.find(y => y.reason === r); return { schema: t.schema, table: t.table, track: t.track, rows: x.rows, again: x.again }; }).sort((a, b) => b.rows - a.rows));
  document.querySelectorAll("#rj-k [data-rr],#rj-b [data-rr]").forEach(e => e.onclick = () => rows(e.dataset.rr, e.dataset.rk)); if ($("#rj-m")) $("#rj-m").onclick = () => { RJB.more += 50; rjPaint(); };
  document.querySelectorAll("#rj-b [data-rl]").forEach(e => e.onclick = x => { x.stopPropagation(); const t = find(e.dataset.rl); rejectsDialog({ track: t.track, schema: t.schema, table: t.table }); });
  document.querySelectorAll("#rj-b [data-rt]").forEach(e => { const f = () => { RJB.open = RJB.open === e.dataset.rt ? "" : e.dataset.rt; rjPaint(); const y = [...document.querySelectorAll("#rj-b [data-rt]")].find(z => z.dataset.rt === e.dataset.rt); if (y) y.focus({ preventScroll: true }); }; e.onclick = f; e.onkeydown = k => { if (k.target === e && (k.key === "Enter" || k.key === " ")) { k.preventDefault(); f(); } }; });
  obFits($("#rj-k"));
}
/* the rows of one reason as load_rejects saved them; T = the tables that have it (more than one: choose on the left), at = only this row (clicked in the list of all rows) */
function rejectPop(reason, T, at = null) {
  const m = document.createElement("div"), W = { t: T[0], page: 1, q: "", one: -1, at, d: null, n: 0 }, [name, what] = rjn(reason), bronze = LD.layer === LAYERS[0], had = document.activeElement; m.className = "modal"; document.body.appendChild(m);
  m.innerHTML = `<div class="card r6m" role="dialog" aria-label="${esc(name)}"><div style="display:flex;gap:14px;align-items:flex-start;margin-bottom:14px"><div style="flex:1;min-width:0"><h2>${esc(name)} <code>${esc(reason)}</code></h2><div class="mut" style="font-size:13.5px;margin-top:3px" data-h></div></div><button class="btn" data-rl>↻ Reload…</button><button class="btn g" data-x aria-label="Close">✕</button></div>
    <div class="r6b ${T.length > 1 ? "two" : ""}">${T.length > 1 ? `<div class="r6l">${T.map((t, i) => `<button type="button" data-k="${i}">${ldTab(t.schema, t.table)}<span class="mut">${fmt(t.rows)}</span></button>`).join("")}</div>` : ""}<div class="r6r"><div class="ldb" data-bar style="margin-bottom:12px"></div><div class="r5t" data-g></div><p class="mut" style="font-size:12.5px;margin-top:12px" data-f></p></div></div></div>`;
  const $m = s => m.querySelector(s), close = () => { m.remove(); if (had && had.isConnected) had.focus({ preventScroll: true }); }; $m("[data-x]").onclick = close; m.addEventListener("mousedown", e => { if (e.target === m) close(); }); const list = () => { W.one = -1; if (W.at) { W.at = null; load(); } else draw(); }; m.back = () => W.one >= 0 && (list(), true); escClose(m);
  m.querySelectorAll("[data-k]").forEach(e => e.onclick = () => { Object.assign(W, { t: T[+e.dataset.k], page: 1, one: -1, q: "" }); load(); }); $m("[data-rl]").onclick = () => rejectsDialog({ track: W.t.track, schema: W.t.schema, table: W.t.table, reason });
  const val = (v, bad) => `<td class="${bad ? "bdc" : ""} ${v === null ? "nul" : ""}">${v === null ? "empty" : esc(v)}</td>`, file = u => String(u || "").replace(/\/+$/, "").split("/").pop();
  const draw = () => { const d = W.d, r = d.rows[W.one], C = d.cols, from = (d.page - 1) * d.size, card = m.firstElementChild; if (!r) card.style.minHeight = "";
    $m("[data-h]").innerHTML = `<b style="color:var(--fg)">${some(d.total, "row")}</b> of <b class="mono" style="color:var(--fg)">${esc(W.t.schema)}.${esc(W.t.table)}</b>${what ? " · " + esc(what) : ""}`; m.querySelectorAll("[data-k]").forEach((e, i) => e.classList.toggle("on", T[i] === W.t)); $m("[data-rl]").hidden = !bronze || !W.t.again;
    $m("[data-bar]").innerHTML = r ? `<button class="btn g" data-o="-1">‹ All rows</button><b style="font-size:15px">Row ${fmt(+r.row_no)}</b><span style="font-size:13px">${s3f(r.uri)}</span><span style="flex:1"></span><button class="btn g" data-s="-1" ${from + W.one > 0 ? "" : "disabled"}>‹ Previous row</button><button class="btn g" data-s="1" ${from + W.one + 1 < d.total ? "" : "disabled"}>Next row ›</button>`
      : `<input class="ts" placeholder="🔍 search in the rows, the file or a row number…" value="${esc(W.q)}" spellcheck="false" aria-label="Search in the rows"><button class="btn g" data-p="-1" ${d.page > 1 ? "" : "disabled"}>‹ Prev</button><span class="mut" style="font-size:13px;white-space:nowrap">${d.total ? `${fmt(from + 1)}–${fmt(from + d.rows.length)} of ${fmt(d.total)}` : "no rows"}</span><button class="btn g" data-p="1" ${d.page < d.pages ? "" : "disabled"}>Next ›</button>`;
    $m("[data-g]").innerHTML = r ? `${r.v ? `<table><tr><th style="width:240px">Column</th><th>Value in the file</th><th style="width:230px">Column type</th></tr>${C.map((c, i) => `<tr><td class="mono"><b>${esc(c.name)}</b></td>${val(r.v[i], r.bad.includes(i))}<td class="mono mut">${esc(c.type || "not in the table")}${r.bad.includes(i) ? ' <b class="err">← refused</b>' : ""}</td></tr>`).join("")}</table>` : '<p class="mut" style="padding:16px">The values of this row were not saved.</p>'}`
      : d.rows.length ? `<table class="r6t"><tr><th class="n sk">Row</th>${C.map((c, i) => `<th class="${d.rows.some(x => x.bad.includes(i)) ? "bdh" : ""}" title="${esc(c.type)}">${esc(c.name)}</th>`).join("")}<th>Detail</th><th>File</th></tr>${d.rows.map((x, i) => `<tr data-o="${i}" tabindex="0"><td class="n sk">${fmt(+x.row_no)}</td>${x.v ? x.v.map((v, k) => val(v, x.bad.includes(k))).join("") : C.length ? `<td class="nul" colspan="${C.length}">values not saved</td>` : ""}<td class="mut">${esc(x.detail || "")}</td><td class="mut" title="${esc(x.uri)}">${esc(file(x.uri))}</td></tr>`).join("")}</table>` : '<p class="mut" style="padding:16px">No rows match.</p>';
    $m("[data-f]").innerHTML = `🔒 Real values of the source file, for Admins only. ${r ? `${r.detail ? `Detail: ${esc(r.detail)}. ` : ""}Rejected ${esc(String(r.rejected_at || "").slice(0, 16))}.` : `${d.rows.some(x => x.bad.length) ? "Red marks the value that was refused. " : ""}Click a row to see it column by column.`}${d.empty || reason === "DUP_IN_FILE" ? ` SWEEP saves only a sample of the duplicates${d.empty ? `: ${some(d.empty, "row")} here without values` : ""}.` : ""}`;
    m.querySelectorAll("[data-o]").forEach(e => { e.onclick = () => { if (e.tagName === "TR" && String(getSelection())) return; if (e.dataset.o === "-1") return list(); W.one = +e.dataset.o; draw(); $m("[data-g]").scrollTop = 0; }; e.onkeydown = k => { if (e.tagName === "TR" && k.key === "Enter") e.onclick(); }; }); m.querySelectorAll("[data-p]").forEach(e => e.onclick = () => { W.page = d.page + +e.dataset.p; load(); });
    m.querySelectorAll("[data-s]").forEach(e => e.onclick = async () => { const n = W.one + +e.dataset.s; if (n >= 0 && n < d.rows.length) { W.one = n; draw(); } else { W.page = d.page + +e.dataset.s; W.one = -1; if (await load(true)) { W.one = +e.dataset.s > 0 ? 0 : W.d.rows.length - 1; draw(); } } });
    if (!r) card.style.minHeight = card.offsetHeight + "px";      /* the window keeps its size while a row is shown */
    const i = $m("[data-bar] input"); let tm; if (i) i.oninput = () => { clearTimeout(tm); tm = setTimeout(async () => { W.q = i.value; W.page = 1; if (await load()) { const x = $m("[data-bar] input"); if (x) { x.focus(); x.setSelectionRange(x.value.length, x.value.length); } } }, 400); }; };
  const load = async quiet => { const n = ++W.n, g = $m("[data-g]"); if (W.d) g.style.opacity = .5; else g.innerHTML = '<div class="ck-run" style="padding:16px"><span class="spin"></span> Reading the rows…</div>';
    let d; try { d = await api("/api/rejects/rows?" + new URLSearchParams({ layer: LD.layer, schema: W.t.schema, table: W.t.table, reason, q: W.q.trim(), page: W.page, ...(RJB.v === "over" ? { from: RJB.from, to: RJB.to } : { any: 1 }), ...(W.at ? { row: W.at.row_no ?? "", uri: W.at.uri || "" } : {}) })); if (d.error) throw new Error(d.error); } catch (e) { if (n === W.n) { g.style.opacity = ""; g.innerHTML = `<div style="padding:16px">${errLine(e.message)}</div>`; } return false; }
    if (n !== W.n || !m.isConnected) return false; W.d = d; g.style.opacity = ""; if (W.at && d.rows.length) W.one = 0; if (!quiet) draw(); return true; };
  load(); $m("[data-x]").focus();
}
const pgTabs = (T, cur, a) => T.length > 1 ? `<div class="tabs">${T.map(([k, t]) => `<div class="${k === cur ? "on" : ""}" ${a}="${k}">${t}</div>`).join("")}</div>` : "";
let LD = { tab: "deltas", layer: "bronze" }, LM = { tab: "live", layer: "bronze", src: "load_log", by: "table" };
V.loads = async () => {
  after(() => document.querySelectorAll("[data-ldtab]").forEach(e => e.onclick = () => { LD.tab = e.dataset.ldtab; render(); }));
  return pgTabs([["deltas", "Delta registry"], ["rejects", "Rejects"]], LD.tab, "data-ldtab") + (LD.tab === "rejects" ? rejectsTab : deltasTab)();
};
/* ---- Loads & Monitor: Live monitor, Load log, Load time, Runs ---- */
V.monitor = async () => {
  const tabs = [["live", "Live monitor"], ["log", "Load log"], ["time", "Load time"], ["runs", "Runs"]].filter(t => isAdmin() || ["time", "live"].includes(t[0]));
  if (!tabs.some(t => t[0] === LM.tab)) LM.tab = "live"; if (!isAdmin() && LM.by === "file") LM.by = "table";
  const bar = pgTabs(tabs, LM.tab, "data-lmtab"), live = LM.tab === "live" ? await liveTab() : "";
  after(() => {
    document.querySelectorAll("[data-lmtab]").forEach(e => e.onclick = () => { LM.tab = e.dataset.lmtab; render(); });
    if (live) return;
    const layer = () => LM.layer;
    const files = LM.tab === "log" && LM.src === "load_log", later = !files && LM.layer !== "bronze", by = later && LM.by === "file" ? "table" : LM.by;
    const wire = () => { if ($("#ld-layer")) $("#ld-layer").onchange = e => { LM.layer = e.target.value; render(); }; document.querySelectorAll("[data-src]").forEach(b => b.onclick = () => { LM.src = b.dataset.src; render(); }); document.querySelectorAll("[data-by]").forEach(b => b.onclick = () => { LM.by = b.dataset.by; render(); }); };
    const lead = (LM.tab === "log" ? ldSeg([["load_log", "Files"], ["attempts", "All attempts"]], LM.src, "data-src") : LM.tab === "time" ? ldSeg([["file", "File"], ["table", "Table"], ["schema", "Schema"]].filter(x => isAdmin() && !later || x[0] !== "file"), by, "data-by") : "") + (files ? "" : layerSel("ld-layer", LM.layer));
    const empty = () => later ? "No promotes yet, or none match." : "";
    const copied = d => { const c = d.copy; return c ? note(`Day 1: the whole layer was copied from ${esc(c.from)}`, [`finished ${esc(c.at)}`, c.seconds === null ? "" : `took ${dur(c.seconds)}`, `${fmt(c.tables)} tables`, `${big(c.rows)} rows`].filter(Boolean).join(" · ")) : ""; };
    const note = (a, b) => `<div class="card" style="margin-bottom:12px;padding:13px 18px;border-left:4px solid var(--run)"><b>${a}</b> <span class="mut" style="margin-left:6px">${b}</span></div>`;
    const host = $("#ld-table"); RFN.table = () => host._draw && host._draw(true);
    if (files) mountTable(host, { lead, wire, id: "ld-load_log", ds: "load_log", endpoint: "/api/data", layer: () => "bronze", extra: () => note("Only bronze loads files from S3.", "The other layers are copied on day 1, so the load times are the ones of bronze.") });
    else if (LM.tab === "log") mountTable(host, { lead, wire, empty, id: "ld-attempts", ds: "attempts", endpoint: "/api/data", layer, params: () => ({ own: 1 }), extra: copied });
    else if (LM.tab === "time") mountTable(host, { lead, wire, empty, id: "ld-time-" + by, ds: "loadtime", meta: "load_log", exportKey: "loadtime", endpoint: "/api/loadtime", layer, params: () => ({ by }),
      extra: d => { const t = d.totals || {}, mx = Math.max(1, ...(d.chart || []).map(c => +c.seconds));
        return `${copied(d)}<div style="display:grid;grid-template-columns:repeat(auto-fit,minmax(170px,1fr));gap:12px;margin-bottom:12px"><div class="card kpi"><h3>${later ? "Promotes" : "Files"}</h3><div class="v">${fmt(t.files)}</div></div><div class="card kpi"><h3>Rows</h3><div class="v">${big(t.rows)}</div></div>
          <div class="card kpi"><h3>Total ${later ? "promote" : "load"} time</h3><div class="v">${dur(t.seconds)}</div></div><div class="card kpi"><h3>Avg rows/s</h3><div class="v">${fmt(t.rows_per_sec)}</div>${later ? "" : `<div class="s">${bytes(t.size_bytes)} loaded</div>`}</div></div>
          <div class="card" style="margin-bottom:12px"><h3>Slowest ${esc(by)}s (by total ${later ? "promote" : "load"} time)</h3>${(d.chart || []).map(c => `<div class="hbar"><span class="lbl mono" title="${esc(c.label)}">${c.uri ? s3f(c.uri) : esc(c.label)}</span><span class="track"><b style="width:${100 * c.seconds / mx}%"></b></span><span class="mono">${dur(c.seconds)}</span></div>`).join("") || '<span class="mut">No data.</span>'}</div>`; } });
    else mountTable(host, { lead, wire, id: "ld-runs", ds: "runs", endpoint: "/api/data", layer });
  });
  if (live) return bar + live;
  return `${bar}<div data-rc="table"><div id="ld-table"></div></div>`;
};

/* ---- Data Overview ---- */
let OVS = { tab: "tables", ctl: "promote_log", layer: "bronze", q: "", presence: "", sort: "name", page: 0, size: 50, sel: null }, OVD = null;
/* ---- Objects Explorer: by schema and table (what belongs to it), by object type, one object in a window, and a map of one table ---- */
const svgI = (d, s = 20) => `<svg width="${s}" height="${s}" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.9" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true">${d}</svg>`;
const OIC = { pk: '<circle cx="8" cy="15" r="4"/><path d="M11 12l9-9M17 6l3 3M14 9l2 2"/>', fk: '<path d="M9 15l6-6M8 9L5.5 11.5a4 4 0 005.7 5.7L13 15.5M16 15l2.5-2.5a4 4 0 00-5.7-5.7L11 8.5"/>', uk: '<path d="M5 9h14M5 15h14M10 4L8 20M16 4l-2 16"/>', check: '<path d="M9 11l3 3 8-8"/><path d="M20 12v7H4V5h9"/>', index: '<path d="M13 2L4 14h7l-1 8 9-12h-7z"/>',
  view: '<path d="M2 12s4-7 10-7 10 7 10 7-4 7-10 7S2 12 2 12z"/><circle cx="12" cy="12" r="3"/>', matview: '<rect x="3" y="4" width="18" height="16" rx="2"/><path d="M3 10h18M9 10v10"/>', sequence: '<path d="M4 18V9M10 18V5M16 18v-7M21 18H3"/>', trigger: '<path d="M12 3v3M5 6l2 2M19 6l-2 2M12 10a5 5 0 015 5v4H7v-4a5 5 0 015-5z"/>',
  trigfunc: '<path d="M8 4c-3 0-3 4-3 8s0 8-3 8M5 12h6M14 9l6 7M20 9l-6 7"/>', function: '<path d="M10 4c-3 0-3 4-3 8s0 8-3 8M5 11h6M14 9l6 7M20 9l-6 7"/>', procedure: '<circle cx="12" cy="12" r="3"/><path d="M12 2v4M12 18v4M2 12h4M18 12h4M5 5l3 3M16 16l3 3M19 5l-3 3M8 16l-3 3"/>', type: '<path d="M4 6V4h16v2M12 4v16M9 20h6"/>' };
const layVar = l => `--lc:var(${LCOL[l] || "--fg"})`;
const OB0 = { schema: "", track: "", missing: "", q: "", page: 1, map: "", trail: [] };
const OB = Object.assign({ view: "table", type: "pk", s: "", t: "", open: new Set(), miss: false, tq: "", more: 0, tree: null, pick: "", layer: "", hide: new Set(), all: {}, b: null, d: null, n: 0, dn: 0 }, OB0);
const obNo = l => /^not filled yet/.test(((OB.tree || OB.b || {}).errors || {})[l] || "") ? "not filled yet" : "could not be read";
const obQs = x => new URLSearchParams(Object.assign({ type: OB.type, schema: OB.schema, track: OB.track, missing: OB.missing, q: OB.q, page: OB.page, size: 50 }, x || {}));
const obErrs = e => Object.entries(e || {}).filter(([, t]) => !/^not filled yet/.test(t)).map(([l, t]) => `<div style="margin-bottom:8px">${errLine(t, l)}</div>`).join("");
const obParts = p => (p.length > 1 ? '<div class="warn" style="margin-bottom:8px">The SQL is not the same in every layer.</div>' : "") + p.map(x => `${p.length > 1 ? `<div style="margin-bottom:6px">${x.layers.map(l => `<span class="pill" style="color:var(${LCOL[l] || "--fg"})">${esc(l)}</span>`).join(" ")}</div>` : ""}<pre class="log">${esc(x.sql)}</pre>`).join("");
/* type: [one, heading in a table, short word, more than one] */
const OBT = { pk: ["Primary key", "Primary key", "PK", "PK"], fk: ["Foreign key", "Foreign keys", "FK", "FK"], uk: ["Unique key", "Unique keys", "unique", "unique"], check: ["Check", "Checks", "check", "checks"], index: ["Index", "Indexes", "index", "indexes"], trigger: ["Trigger", "Triggers", "trigger", "triggers"], sequence: ["Sequence", "Sequences", "sequence", "sequences"], view: ["View", "Views that read this table", "view", "views"],
  matview: ["Materialized view", "Materialized views that read this table", "mat. view", "mat. views"], trigfunc: ["Trigger function", "Trigger functions", "trigger func.", "trigger func."], function: ["Function", "Functions", "function", "functions"], procedure: ["Procedure", "Procedures", "procedure", "procedures"], type: ["Type", "Types", "type", "types"] };
const obMis = (L, r) => L.filter(l => r[l] === "missing"), obSh = (t, s) => String(t || "").split(", ").map(x => x.startsWith(s + ".") ? x.slice(s.length + 1) : x).join(", "), obCol = (t, c) => c.includes(",") ? `${t} (${c})` : `${t}.${c}`;
const obRef = r => { const m = /^(.*) \((.*)\)$/.exec(r.d2 || ""); return m ? [m[1], m[2]] : [r.d2 || "", ""]; }, obIx = r => { const m = /^\w+ \(([\w$", ]+)\)$/.exec(r.d1 || ""); return m ? m[1] : ""; };
const obLine = (r, at) => {                                   // one short line about an object; at = its table is known from the page
  const t = obSh(r.tables, r.schema), ix = obIx(r), on = x => at ? x : `table ${t}${x ? ", " + x : ""}`, cols = c => c ? `column${c.includes(",") ? "s" : ""} ${c}` : "", low = s => String(s || "").toLowerCase();
  const f = { pk: () => on(cols(r.d1)), uk: () => on(cols(r.d1)), fk: () => { const [ref, c] = obRef(r); return `${at ? r.d1 : obCol(t, r.d1)} → ${obCol(obSh(ref, r.schema), c)}`; }, check: () => on(r.d1), index: () => on((ix ? cols(ix) : r.d1) + (r.d2 ? " · unique" : "")), trigger: () => on(low(r.d1)), sequence: () => t ? "numbers for " + obCol(t, r.d1) : "not tied to a table",
    view: () => t ? "reads " + t : "", matview: () => t ? "reads " + t : "", trigfunc: () => t ? "used by " + t : "used by no trigger", function: () => `(${r.d1}) → ${r.d2}`, procedure: () => `(${r.d1})`, type: () => r.d1 + (r.d2 ? ": " + r.d2 : "") }[r.type], x = f ? f() : ""; return x.length > 170 ? x.slice(0, 168) + "…" : x; };
const obSay = r => {                                          // what an object does, in one plain sentence
  const b = x => `<b>${esc(x)}</b>`, two = String(r.d1 || "").includes(","), T = b(r.tables), ix = obIx(r);
  return { pk: () => two ? `${b(r.d1)} together identify each row of ${T}. They cannot be empty, and a combination cannot be repeated.` : `${b(r.d1)} identifies each row of ${T}. It cannot be empty or repeated.`, uk: () => `${two ? "The combination of " : ""}${b(r.d1)} cannot be repeated in ${T}.`,
    fk: () => `Every ${two ? "combination of " : ""}${b(r.d1)} in ${T} must exist in ${b(obRef(r)[0])}.`, check: () => `A rule that every row of ${T} must follow.`, index: () => `Makes searching ${T}${ix ? ` by ${b(ix)}` : ""} faster.${r.d2 ? " It also makes sure that a value is there only once." : ""}`,
    trigger: () => `Runs by itself on ${T}: ${esc(String(r.d1).toLowerCase())}.${r.d2 ? ` It calls ${b(r.d2)}.` : ""}`, sequence: () => r.tables ? `Gives the next number for ${b(r.d1)} of ${T}.` : "Gives out numbers one after the other.", view: () => `A saved query${r.tables ? ` that reads ${T}` : ""}. It holds no rows of its own.`,
    matview: () => `A saved query${r.tables ? ` that reads ${T}` : ""}. Its result is stored and must be refreshed.`, trigfunc: () => `The code that a trigger runs.${r.tables ? ` Used by ${T}.` : ""}`, function: () => `Code that returns ${b(r.d2 || "a value")}.`, procedure: () => "Code that is started by its name.", type: () => `A data type of its own (${esc(r.d1)}).` }[r.type](); };
const OBR = new Map();
const obCell = (s, l, n) => s === "missing" ? `<span class="lx x" title="missing in ${esc(l)}"><i>${n ? n + " " : ""}missing</i></span>` : s === "yes" ? `<span class="lx" title="in ${esc(l)}">✓</span>` : `<span class="lx o" title="${s === "?" ? `${esc(l)}: ${obNo(l)}` : `not in ${esc(l)}`}">${s === "?" ? "?" : "–"}</span>`;
const obHead = (L, t) => `<div class="hd"><span>${t}</span>${L.map(l => `<span style="color:var(${LCOL[l] || "--fg"})" title="${esc(l)}">${esc(l)}</span>`).join("")}</div>`;
const obGrid = (L, body) => `<div class="ogw"><div class="ogt" style="--n:${L.length}">${body}</div></div>`;
const obRow = (L, r, at, line) => { OBR.set(r.id, r); return `<button type="button" class="rw ${obMis(L, r).length ? "bd" : ""}" data-o="${esc(r.id)}"><div><b>${at ? (r.schema === at ? "" : `<span>${esc(r.schema)}.</span>`) : `<span>${esc(r.schema)}.</span>`}${esc(r.name)}</b><small>${line || esc(obLine(r, !!at))}</small></div>${L.map(l => obCell(r[l], l)).join("")}</button>`; };
const obSec = (k, title, n) => `<div class="sec">${svgI(OIC[k], 16)}<span>${esc(title)}</span><i>${fmt(n)}</i></div>`;
const obClicks = root => { root.querySelectorAll("[data-o]").forEach(e => { e.onclick = () => obPop(e.dataset.o); }); root.querySelectorAll("[data-tb]").forEach(e => { e.onclick = () => obPick(e.dataset.tb); }); };
/* boxes in two rows, every row as wide as the page; more rows only when a number would not fit */
const obFill = l => `<div class="flr">${l.join("")}</div>`;
function obFit(f) {
  const l = [...f.querySelectorAll(".fb")], n = l.length, had = document.activeElement; let k = n > 7 ? 2 : 1;
  for (; ; k++) { const rows = []; let at = 0; for (let i = 0; i < k; i++) { const c = Math.ceil((n - at) / (k - i)), d = document.createElement("div"); d.className = "fl1"; d.append(...l.slice(at, at + c)); rows.push(d); at += c; } f.replaceChildren(...rows);
    if (k >= n || !l.some(b => b.scrollWidth > b.clientWidth + 1 || [...b.children].some(x => x.scrollWidth > x.clientWidth + 1))) break; }
  if (l.includes(had)) had.focus({ preventScroll: true });
}
const obFits = root => root.querySelectorAll(".flr").forEach(f => { obFit(f); let w = f.clientWidth; new ResizeObserver(() => { if (f.clientWidth !== w) { w = f.clientWidth; obFit(f); } }).observe(f); });

V.objects = async () => {
  if (OB.map) return obMapPage();
  after(() => document.querySelectorAll("[data-obv]").forEach(e => e.onclick = () => { OB.view = e.dataset.obv; render(); }));
  const tabs = `<div class="tabs">${[["table", "By schema & table"], ["type", "By object type"]].map(([k, t]) => `<div class="${OB.view === k ? "on" : ""}" data-obv="${k}">${t}</div>`).join("")}</div>`;
  return tabs + await (OB.view === "type" ? obTypes() : obTables());
};
async function obTables() {
  const d = await api("/api/objects/tree"); if (d.error) return err(d);
  OB.tree = d; if (!d.schemas.length) return `<div class="card">${obErrs(d.errors)}<span class="mut">There are no objects yet. They appear after the first apply-ddl.</span></div>`;
  if (OB.pick) { [OB.s, OB.t] = obSplit(OB.pick); OB.pick = ""; OB.open.add(OB.s); } let s = d.schemas.find(x => x.s === OB.s); if (!s) { s = d.schemas[0]; OB.s = s.s; OB.t = ""; OB.open.add(s.s); } if (OB.t && !s.tables.some(t => t[0] === OB.t)) OB.t = "";
  after(() => {
    const q = $("#ol-q"); let tm; q.oninput = () => { clearTimeout(tm); tm = setTimeout(() => { OB.tq = q.value; OB.more = 0; obList(); }, 150); };
    RFN.list = RFN.detail = async () => { const n = await api("/api/objects/tree?refresh=1"); if (n.error) throw new Error(n.error); OB.tree = n; obList(); await obDetail(true); };
    obList(); obDetail(); const on = document.querySelector("#ol .on"); if (on) on.scrollIntoView({ block: "nearest" });
  });
  return `<div class="tx obx"><div class="card txl" data-rc="list"><div class="top"><input id="ol-q" class="ts" placeholder="🔍 search schema or table…" value="${esc(OB.tq)}" spellcheck="false"><div class="chips" id="ol-c"></div></div><div class="txs" id="ol"></div></div><div><div class="card" data-rc="detail"><div id="od"><span class="mut">Loading…</span></div></div></div></div>`;
}
function obList() {
  const box = $("#ol"); if (!box) return; const T = OB.tree.schemas, q = OB.tq.trim().toLowerCase(), all = q || OB.miss, hit = (s, t) => !q || `${s.s}.${t[0]}`.toLowerCase().includes(q);
  const S = T.map(s => ({ s, l: s.tables.filter(t => hit(s, t) && (!OB.miss || t[2])) })).filter(x => x.l.length || (q ? x.s.s.toLowerCase().includes(q) && (!OB.miss || x.s.miss) : !OB.miss || x.s.miss)), n = f => T.reduce((a, s) => a + s.tables.filter(t => hit(s, t) && f(t)).length, 0);
  $("#ol-c").innerHTML = [["", "All", () => true], ["1", "Something missing", t => t[2]]].map(([k, t, f]) => `<button class="chip ${!!k === OB.miss ? "on" : ""}" data-om="${k}">${t}<b>${fmt(n(f))}</b></button>`).join("");
  let left = 300 + OB.more, cut = 0;                          // thousands of tables: draw some hundred, the rest on demand
  box.innerHTML = S.map(({ s, l }) => { const open = all || OB.open.has(s.s), show = open ? l.slice(0, Math.max(0, left)) : []; if (open) { left -= show.length; cut += l.length - show.length; }
    return `<div class="txg ${s.s === OB.s && !OB.t ? "on" : ""}" data-os="${esc(s.s)}" role="button" tabindex="0" aria-expanded="${!!open}"><span>${open ? "▾" : "▸"}</span>${esc(s.s)}${s.miss ? '<span class="dot err" title="Something is missing in a later layer"></span>' : ""}<span class="n">${fmt(l.length)}</span></div>`
      + show.map(t => `<div class="txr ${s.s === OB.s && t[0] === OB.t ? "on" : ""}" data-ot="${esc(t[0])}" data-in="${esc(s.s)}" role="button" tabindex="0" title="${esc(`${s.s}.${t[0]}`)}"><span class="dot ${t[2] ? "err" : t[1] ? "ok" : ""}"></span><span class="mono">${esc(t[0])}</span><small class="${t[2] ? "err" : ""}" title="${fmt(t[1])} objects">${t[2] ? fmt(t[2]) + " missing" : fmt(t[1])}</small></div>`).join(""); }).join("")
    + (cut ? `<div style="padding:10px 14px"><button class="btn g" data-more>Show ${fmt(Math.min(cut, 300))} more of ${fmt(cut)}</button></div>` : "") || '<div class="mut" style="padding:14px">No tables match.</div>';
  $("#ol-c").querySelectorAll("[data-om]").forEach(b => b.onclick = () => { OB.miss = !!b.dataset.om; OB.more = 0; obList(); });
  const act = (sel, f) => box.querySelectorAll(sel).forEach(e => { e.onclick = () => f(e); e.onkeydown = k => { if (k.key === "Enter" || k.key === " ") { k.preventDefault(); f(e); } }; }), again = sel => { const x = [...box.querySelectorAll(sel)].find(y => y.classList.contains("on")); if (x) x.focus({ preventScroll: true }); };
  act("[data-os]", e => { const s = e.dataset.os; if (OB.s === s && !OB.t && OB.open.has(s) && !all) OB.open.delete(s); else OB.open.add(s); const same = OB.s === s && !OB.t; OB.s = s; OB.t = ""; obList(); again("[data-os]"); if (!same) obDetail(); });
  act("[data-ot]", e => { OB.s = e.dataset.in; OB.t = e.dataset.ot; obList(); again("[data-ot]"); obDetail(); if (innerWidth <= 1000) $("#od").parentElement.scrollIntoView(); });
  act("[data-more]", () => { OB.more += 300; obList(); });
}
function obSplit(f) { const s = OB.tree.schemas.find(x => f.startsWith(x.s + ".") && x.tables.some(t => t[0] === f.slice(x.s.length + 1))), at = s ? s.s.length : f.indexOf("."); return [f.slice(0, at), f.slice(at + 1)]; }      // a name can have a dot of its own
function obPick(f) {                                          // show one table, from wherever it was clicked
  if (OB.view !== "table" || OB.map || !$("#ol")) { Object.assign(OB, { view: "table", map: "", trail: [], pick: f }); return render(); }
  [OB.s, OB.t] = obSplit(f); OB.open.add(OB.s);
  obList(); let on = document.querySelector("#ol .on"); if (!on && (OB.tq || OB.miss)) { OB.tq = $("#ol-q").value = ""; OB.miss = false; obList(); on = document.querySelector("#ol .on"); } if (on) on.scrollIntoView({ block: "nearest" }); obDetail(); scrollTo(0, 0);
}
async function obDetail(strict) {
  const n = ++OB.dn, one = !!OB.t, f = `${OB.s}.${OB.t}`, box = $("#od"), slow = setTimeout(() => { if (n === OB.dn) box.style.opacity = .5; }, 200);
  let d; try { d = await api(one ? "/api/objects/table?" + new URLSearchParams({ table: f }) : "/api/objects/schema?" + new URLSearchParams({ schema: OB.s })); } catch (e) { d = { error: e.message }; }
  clearTimeout(slow); if (n !== OB.dn || !$("#od")) return; box.style.opacity = "";
  if (d.error) { if (strict) throw new Error(d.error); box.innerHTML = errLine(d.error); return; }
  const L = d.layers, miss = k => k ? `<b class="err">${fmt(k)} missing in a later layer</b>` : '<b class="ok">nothing missing</b>', plural = (k, w) => `${fmt(k)} ${w}${k === 1 ? "" : "s"}`;
  if (one) {
    const rows = d.groups.flatMap(g => g.rows), bad = rows.filter(r => obMis(L, r).length).length;
    box.innerHTML = `<div class="ohd"><div><div class="mut" style="font-size:12px;font-weight:700">TABLE</div><h2 class="mono"><span>${esc(OB.s)}.</span>${esc(OB.t)}</h2><p>${plural(rows.length, "object")} · ${miss(bad)}${d.absent.length ? ` · <span class="warn">the table is not in ${esc(d.absent.join(", "))}</span>` : ""}${(d.left || []).length ? ` · <span title="The table list of the layer does not have this table. SWEEP leaves it out, for example a VSAM table that no data model reads.">not planned for ${esc(d.left.join(", "))}</span>` : ""}</p></div>${rows.length || d.kids.length ? '<span class="sw2" role="group" aria-label="View"><button class="on">☰ List</button><button id="od-map">◫ Map</button></span>' : ""}</div>${obErrs(d.errors)}
      ${rows.length || d.kids.length ? obGrid(L, obHead(L, "") + d.groups.map(g => obSec(g.k, OBT[g.k][1], g.rows.length) + g.rows.map(r => obRow(L, r, OB.s)).join("")).join("") + (d.kids.length ? obSec("fk", "Tables that point to this one", d.kids.length) + d.kids.map(r => obRow(L, r, OB.s, `from <b>${esc(r.tables)}</b>, ${r.d1.includes(",") ? "columns" : "column"} ${esc(r.d1)}`)).join("") : "")) : '<span class="mut">This table has no keys, indexes or other objects.</span>'}`;
    if ($("#od-map")) $("#od-map").onclick = () => obOpen(f);
  } else {
    const words = c => Object.keys(OBT).filter(k => c[k]).map(k => `${fmt(c[k])} ${OBT[k][c[k] === 1 ? 2 : 3]}`).join(" · ") || "no keys, indexes or other objects", total = d.types.reduce((a, t) => a + t.n, 0), max = OB.all.tabs ? Infinity : 200;
    box.innerHTML = `<div class="ohd"><div><div class="mut" style="font-size:12px;font-weight:700">SCHEMA</div><h2 class="mono">${esc(OB.s)}</h2><p>${plural(d.tables.length, "table")} · ${plural(total, "object")} · ${miss(d.types.reduce((a, t) => a + t.missing, 0))}</p></div></div>${obErrs(d.errors)}
      <div class="okr">${obFill(d.types.map(t => `<button type="button" class="fb ${t.missing ? "bad" : ""}" data-okt="${t.k}" title="Show ${esc(OBT[t.k][1].split(" that ")[0].toLowerCase())} of ${esc(OB.s)}"><b>${fmt(t.n)}</b><u>${esc(t.label)}</u><i class="${t.missing ? "err" : "ok"}">${t.missing ? fmt(t.missing) + " missing" : "✓ complete"}</i></button>`))}</div>
      ${obGrid(L, (d.tables.length ? obHead(L, "Tables") : obHead(L, "")) + d.tables.slice(0, max).map(t => `<button type="button" class="rw ${t.miss.some(x => x) ? "bd" : ""}" data-tb="${esc(`${OB.s}.${t.t}`)}"><div><b>${esc(t.t)}</b><small>${esc(words(t.c))}</small></div>${L.map((l, i) => t.miss[i] ? obCell("missing", l, fmt(t.miss[i])) : obCell(t.in[i] === "missing" ? "no" : t.in[i] || "yes", l)).join("")}</button>`).join("")
        + (d.tables.length > max ? `<div class="sec"><button class="btn g" id="od-more">Show all ${fmt(d.tables.length)} tables</button></div>` : "") + d.rest.map(g => obSec(g.k, OBT[g.k][1].split(" that ")[0], g.rows.length) + g.rows.map(r => obRow(L, r, OB.s, esc(obLine(r)))).join("")).join(""))}`;
    if ($("#od-more")) $("#od-more").onclick = () => { OB.all.tabs = true; obDetail(); };
    box.querySelectorAll("[data-okt]").forEach(e => e.onclick = () => { const t = d.types.find(x => x.k === e.dataset.okt); Object.assign(OB, OB0, { trail: [], view: "type", type: t.k, schema: OB.s, missing: t.missing ? "any" : "" }); render(); }); obFits(box);
  }
  obClicks(box);
}
async function obTypes() {
  const b = await api("/api/objects/board?type=" + OB.type); if (b.error) return err(b); OB.b = b; OB.d = null;
  after(() => {
    RFN.objects = () => obLoad(true); let tm;
    $("#ob-q").oninput = e => { clearTimeout(tm); tm = setTimeout(() => obGo({ q: e.target.value.trim() }), 350); };
    $("#ob-k").onchange = e => obGo({ track: e.target.value });
    $("#ob-prev").onclick = () => obGo({ page: Math.max(1, OB.page - 1) }); $("#ob-next").onclick = () => obGo({ page: OB.page + 1 });
    obTiles(); obPaint(); obLoad().catch(e => toast(e.message, true));
  });
  return `<div data-rc="objects">${gbar(`<input id="ob-q" class="ts" value="${esc(OB.q)}" spellcheck="false" aria-label="Search">`, `<select id="ob-k" title="Track">${[["", "Track: any"], ["Oracle", "Oracle"], ["VSAM", "VSAM"], ["none", "no track"]].map(([v, t]) => `<option value="${v}" ${v === OB.track ? "selected" : ""}>${t}</option>`).join("")}</select><span class="chips" id="ob-c"></span>`,
    gPage('id="ob-prev"', 'id="ob-info"', 'id="ob-next"') + (isAdmin() ? '<a class="btn g" id="ob-csv" download style="text-decoration:none">⬇ CSV</a>' : ""))}</div><div class="ot2" id="ob-t"></div><div class="card"><div id="ob-body"><span class="mut">Loading…</span></div></div>`;
}
const obGo = o => { Object.assign(OB, { page: 1 }, o); obPaint(); obLoad().catch(e => toast(e.message, true)); };
async function obLoad(refresh) {
  const n = ++OB.n, b = await api("/api/objects/board?type=" + OB.type + (refresh ? "&refresh=1" : "")), d = await api("/api/objects?" + obQs());
  if (b.error || d.error) throw new Error(b.error || d.error);
  if (n !== OB.n || !$("#ob-body")) return; OB.b = b; OB.d = d; OB.page = d.page; if (refresh) obTiles(); obPaint();
}
function obTiles() {
  const box = $("#ob-t"); box.innerHTML = obFill(OB.b.types.map(t => `<button type="button" class="oc fb" data-ty="${t.k}" title="${esc(t.long)}"><div class="otp"><span class="ic">${svgI(OIC[t.k], 17)}</span><span class="l">${esc(t.label)}</span></div><div class="nn">${fmt(t.n)}</div><div class="st ${t.missing ? "err" : t.n ? "ok" : "mut"}">${t.missing ? fmt(t.missing) + " missing" : t.n ? "✓ complete" : "none"}</div></button>`));
  obFits(box); box.querySelectorAll("[data-ty]").forEach(e => e.onclick = () => { if (e.dataset.ty !== OB.type) { $("#ob-q").value = ""; $("#ob-k").value = ""; obGo(Object.assign({}, OB0, { trail: [], type: e.dataset.ty })); } });
}
function obPaint() {
  const b = OB.b, body = $("#ob-body"); if (!body) return; const T = b.types.find(t => t.k === OB.type), d = OB.d && OB.d.type === OB.type ? OB.d : null, H = b.type === OB.type ? b.schemas : null;
  document.querySelectorAll("#ob-t [data-ty]").forEach(e => { e.classList.toggle("on", e.dataset.ty === OB.type); e.setAttribute("aria-pressed", e.dataset.ty === OB.type); });
  $("#ob-q").placeholder = `🔍 search…`;
  const at = H && OB.schema ? H.find(h => h.schema === OB.schema) || { n: 0, bad: 0 } : null;
  $("#ob-c").innerHTML = [["", "All", at ? at.n : T.n], ["any", "Missing", at ? at.bad : T.missing]].map(([k, t, n]) => `<button class="chip ${OB.missing === k ? "on" : ""}" data-mi="${k}">${t}<b>${fmt(n)}</b></button>`).join("") + (OB.schema ? `<button class="chip" data-osx title="Show all schemas">Schema: ${esc(OB.schema)} ✕</button>` : "");
  if ($("#ob-c [data-osx]")) $("#ob-c [data-osx]").onclick = () => obGo({ schema: "" });
  document.querySelectorAll("#ob-c [data-mi]").forEach(e => e.onclick = () => obGo({ missing: e.dataset.mi }));
  if ($("#ob-csv")) $("#ob-csv").href = "/api/export?" + obQs({ ds: "objects" });
  if (!d) return;
  $("#ob-info").textContent = `page ${fmt(d.page)} of ${fmt(d.pages)} · ${fmt(d.total)}`; $("#ob-prev").disabled = d.page <= 1; $("#ob-next").disabled = d.page >= d.pages;
  body.innerHTML = obErrs(d.errors) + (d.rows.length ? obGrid(d.layers, obHead(d.layers, esc(T.long)) + d.rows.map(r => obRow(d.layers, { tables: "", d1: "", d2: "", ...r, type: d.type })).join("")) : `<p class="mut">No ${esc(d.what)} match.</p>`); obClicks(body);
}
/* one object in a window: what it does, in which layers it is, its SQL and how a missing one is created */
async function obPop(id) {
  let r = OBR.get(id), L = OB.tree ? OB.tree.layers : OB.b ? OB.b.layers : []; const m = document.createElement("div"); m.className = "modal"; m.innerHTML = '<div class="card ops" role="dialog"></div>'; const c = m.firstElementChild;
  const key = e => { if (e.key === "Escape") close(); }, had = document.activeElement, close = () => { m.remove(); document.removeEventListener("keydown", key); if (had && had.isConnected) had.focus({ preventScroll: true }); };
  document.addEventListener("keydown", key); m.addEventListener("mousedown", e => { if (e.target === m) close(); });
  const draw = x => {
    const head = t => `<div class="kd"><span>${esc(t)}</span><button class="btn g" data-x aria-label="Close">✕</button></div>`;
    if (!r) c.innerHTML = head("") + (x && x.error ? errLine(x.error) : '<span class="mut">Reading the SQL…</span>');
    else {
      const mis = obMis(L, r), tabs = String(r.real || "").split(", ").filter(Boolean), here = $("#od") ? `${OB.s}.${OB.t}` : "", go = [...new Set(tabs.concat(r.type === "fk" ? [obRef(r)[0]] : []))].filter(t => t && t !== here), names = mis.map(l => `<b>${esc(l)}</b>`).join(", ").replace(/, (?=[^,]*$)/, " and ");
      c.setAttribute("aria-label", r.name);
      c.innerHTML = head(OBT[r.type][0]) + `<h2><span>${esc(r.schema)}.</span>${esc(r.name)}</h2><div class="say">${obSay(r)}</div>
        <div class="olp">${L.map(l => { const s = r[l]; return `<div class="${s === "yes" ? "" : s === "missing" ? "x" : "o"}" style="${layVar(l)}"><i>${s === "yes" ? "✓" : s === "missing" ? "✕" : s === "?" ? "?" : "–"}</i><b>${esc(l)}</b><small>${s === "yes" ? "there" : s === "missing" ? "missing" : s === "?" ? obNo(l) : "not in this layer"}</small></div>`; }).join("")}</div>
        ${mis.length ? `<div class="fxb"><span class="err">Missing in ${names}.</span>${x && x.fix ? " " + esc(x.fix) : ""}</div>` : ""}
        ${isAdmin() ? `<h3>SQL</h3>${!x ? '<p class="mut">Reading the SQL…</p>' : x.error ? errLine(x.error) : obParts(x.parts)}` : ""}
        <div class="acts2">${x && x.parts ? '<button class="btn g" data-cp>⧉ Copy SQL</button>' : ""}${go.slice(0, 3).map(t => `<button class="btn g" data-go="${esc(t)}">Open ${esc(t)}</button>`).join("")}${tabs.length && !$(".omap") ? `<button class="btn g" data-mp="${esc(tabs[0])}">◫ Table map</button>` : ""}</div>`;
    }
    c.querySelector("[data-x]").onclick = close; const cp = c.querySelector("[data-cp]"), mp = c.querySelector("[data-mp]"); if (cp) cp.onclick = () => copyText(x.parts.map(p => p.sql).join("\n\n")).then(() => toast("SQL copied"));
    if (mp) mp.onclick = () => { close(); obOpen(mp.dataset.mp); }; c.querySelectorAll("[data-go]").forEach(e => e.onclick = () => { close(); obPick(e.dataset.go); });
  };
  draw(); document.body.appendChild(m); c.querySelector("[data-x]").focus(); if (!isAdmin()) return;
  let d; try { d = await api("/api/objects/sql?id=" + encodeURIComponent(id)); } catch (e) { d = { error: e.message }; }
  if (!m.isConnected) return; if (d.object) { r = d.object; L = d.layers; } draw(d);
}
const obOpen = t => { OB.trail.push(OB.map); OB.map = t; OB.all = {}; render(); };
const OMC = { pk: ["--p3", "Primary key"], uk: ["--x", "Unique"], check: ["--ok", "Checks"], sequence: ["--b", "Sequences"], fk: ["--run", "Foreign keys"], index: ["--a", "Indexes"], trigger: ["--err", "Triggers"], view: ["--s", "Views"], matview: ["--s", "Mat. views"], trigfunc: ["--warn", "Trigger func."] };
async function obMapPage() {
  const m = await api("/api/objects/map?" + new URLSearchParams({ table: OB.map, layer: OB.layer })); const prev = OB.trail[OB.trail.length - 1];
  const back = () => { OB.map = OB.trail.pop() || ""; OB.all = {}; render(); };
  after(() => {
    $("#om-b").onclick = back; let tm; const q = $("#om-q"), jump = v => { if (v && v !== OB.map) obOpen(v); };
    q.oninput = () => { clearTimeout(tm); tm = setTimeout(async () => { try { const r = await api("/api/objects/tables?" + new URLSearchParams({ q: q.value })); if ($("#om-l")) $("#om-l").innerHTML = r.tables.map(t => `<option value="${esc(t)}">`).join(""); if (r.tables.includes(q.value.trim())) jump(q.value.trim()); } catch (e) { /* the next letter asks again */ } }, 250); };
    q.onkeydown = async e => { if (e.key !== "Enter") return; try { const r = await api("/api/objects/tables?" + new URLSearchParams({ q: q.value })); if (r.tables[0]) jump(r.tables[0]); else toast("No table with this name", true); } catch (x) { toast(x.message, true); } };
    if (m.error) return;
    document.querySelectorAll("[data-oly]").forEach(e => e.onclick = () => { OB.layer = e.dataset.oly; render(); });
    document.querySelectorAll("[data-ohi]").forEach(e => e.onclick = () => { const k = e.dataset.ohi; if (!OB.hide.delete(k)) OB.hide.add(k); render(); });
    document.querySelectorAll("[data-oal]").forEach(e => e.onclick = () => { OB.all[e.dataset.oal] = true; render(); });
    document.querySelectorAll(".omap [data-map]").forEach(e => e.onclick = () => obOpen(e.dataset.map)); document.querySelectorAll(".omap [data-id]").forEach(e => e.onclick = () => obPop(e.dataset.id));
    if ($("#om-x")) $("#om-x").onclick = () => { TB.sel = m.table; TB.open.add(m.table.split(".")[0]); TB.layer = "bronze"; location.hash = "#tables"; };
    obLines(); new ResizeObserver(obLines).observe($(".omap"));
  });
  const head = `<div class="toolbar"><button class="btn g" id="om-b">‹ ${prev ? esc(prev) : "Back to the list"}</button><input id="om-q" class="ts" list="om-l" value="${esc(OB.map)}" placeholder="🔍 choose a table…" spellcheck="false" aria-label="Table"><datalist id="om-l"></datalist>`;
  if (m.error) return `<div class="card" data-rc="objects">${head}</div>${errLine(m.error)}</div>`;
  const L = m.layers, cur = m.layer || L[0], shown = k => !OB.hide.has(k), self = o => o.table.toLowerCase() === m.table.toLowerCase(), kids = m.children.filter(o => !self(o)), cnt = k => k === "fk" ? m.parents.length + kids.length : m.groups[k].length;
  const box = (o, big, small, go) => { const mis = L.filter(l => o.layers[l] === "missing"), no = o.layers[cur] !== "yes", tag = go || isAdmin() ? "button" : "div"; return `<${tag} class="bx ${mis.length ? "mis" : ""} ${no ? "no" : ""}" style="--c:var(${OMC[o.type][0]})" ${go ? `data-map="${esc(go)}"` : isAdmin() ? `data-id="${esc(o.id)}"` : ""} data-k="${o.type}" title="${esc(OMC[o.type][1])} · ${esc(o.name)}${no && !mis.length ? ` · not in ${cur}` : ""}"><b>${esc(big)}</b><small>${esc(small)}</small>${mis.length ? `<small class="err">missing in ${esc(mis.join(", "))}</small>` : ""}</${tag}>`; };
  const area = (k, l, f, max) => { const all = OB.all[k] || l.length <= max + 1, s = all ? l : l.slice(0, max); return s.map(f).join("") + (all ? "" : `<button class="bx" data-oal="${k}" style="--c:var(--line)"><b>+${l.length - max} more</b></button>`); };
  const cut = t => t.length > 46 ? t.slice(0, 44) + "…" : t, pick = ks => ks.filter(shown).flatMap(k => m.groups[k]), say = o => cut(o.text || (o.type === "view" || o.type === "matview" ? "reads this table" : OMC[o.type][1].toLowerCase()));
  const top = pick(["pk", "uk", "check", "sequence"]), bot = pick(["index", "trigger", "trigfunc", "view", "matview"]), role = {}, mark = (l, k) => l.forEach(o => (k === "index" ? (/\((.*)\)/.exec(o.text) || ["", ""])[1] : o.text).split(/,\s*/).forEach(c => { const n = c.trim().replace(/^"|"$/g, "").split(" ")[0]; if (n && !role[n]) role[n] = k; }));
  mark(m.groups.pk, "pk"); mark(m.parents, "fk"); mark(m.groups.uk, "uk"); mark(m.groups.index, "index");
  const C = m.columns || [], full = OB.all.cols || C.length <= 15, cols = full ? C : C.slice(0, 14);
  return `<div class="card" data-rc="objects">${head}<span class="tr"><span class="mut">Layer</span><span class="sw2">${L.map(l => `<button class="${l === cur ? "on" : ""}" data-oly="${esc(l)}" style="${layVar(l)}">${esc(l)}</button>`).join("")}</span>${isAdmin() ? '<button class="btn g" id="om-x">Open in Table Explorer</button>' : ""}</span></div>${obErrs(m.errors)}
   <div class="chips" style="margin:2px 0 14px">${Object.keys(OMC).filter(cnt).map(k => `<button class="chip" data-ohi="${k}" aria-pressed="${shown(k)}" title="Show or hide" style="border-color:var(${shown(k) ? OMC[k][0] : "--line"});${shown(k) ? "color:var(--fg)" : "opacity:.55"}"><span style="color:var(${OMC[k][0]})">●</span> ${OMC[k][1]}<b>${cnt(k)}</b></button>`).join("")}</div>
   <div style="overflow-x:auto"><div class="omap"><svg></svg><div class="omr" data-a="top">${area("top", top, o => box(o, o.name, say(o)), 8)}</div>
    <div class="omm"><div data-a="left">${shown("fk") ? area("left", m.parents, o => box(o, o.table, (self(o) ? "itself" : "parent") + " · by " + o.text, self(o) ? "" : o.table), 7) : ""}</div>
     <div class="tcd"><h4>${esc(m.table)}</h4>${cols.map(c => `<div><span>${role[c.name] ? `<i style="--c:var(${OMC[role[c.name]][0]})" title="${esc(OMC[role[c.name]][1])}"></i>` : ""}<b style="font-weight:${role[c.name] ? 700 : 400}">${esc(c.name)}</b></span><small>${esc(c.type)}</small></div>`).join("")}${full ? "" : `<div><button class="btn g" data-oal="cols" style="width:100%">${C.length - 14} more columns</button></div>`}${isAdmin() && !C.length ? `<div class="mut">not in ${esc(cur)}</div>` : ""}${!isAdmin() ? `<div class="mut">${fmt(cnt("fk"))} linked by foreign keys</div>` : ""}</div>
     <div data-a="right">${shown("fk") ? area("right", kids, o => box(o, o.table, "child · by " + o.text, o.table), 7) : ""}</div></div>
    <div class="omr" data-a="bottom">${area("bottom", bot, o => box(o, o.name, say(o)), 8)}</div></div></div>
   <p class="mut" style="font-size:12.5px;margin-top:10px">Click a linked table to go there${isAdmin() ? ", or any other box to read its SQL" : ""}. Dashed: missing in a later layer.</p></div>`;
}
function obLines() {
  const g = $(".omap"); if (!g) return; const R = g.getBoundingClientRect(), pos = e => { const r = e.getBoundingClientRect(); return { l: r.left - R.left, r: r.right - R.left, t: r.top - R.top, b: r.bottom - R.top, x: (r.left + r.right) / 2 - R.left, y: (r.top + r.bottom) / 2 - R.top }; }, c = pos(g.querySelector(".tcd")), out = [];
  const each = (k, f) => { const l = [...g.querySelectorAll(`[data-a="${k}"] .bx[data-k]`)]; l.forEach((e, i) => { const b = pos(e), w = `stroke="${getComputedStyle(e).borderColor}"`, s = l.length === 1 ? .5 : i / (l.length - 1); out.push(f(b, s, w)); }); };
  each("top", (b, s, w) => { const x = c.l + 30 + s * (c.r - c.l - 60); return `<path d="M${b.x} ${b.b}C${b.x} ${b.b + 30} ${x} ${c.t - 30} ${x} ${c.t}" ${w}/>`; });
  each("bottom", (b, s, w) => { const x = c.l + 30 + s * (c.r - c.l - 60); return `<path d="M${b.x} ${b.t}C${b.x} ${b.t - 30} ${x} ${c.b + 30} ${x} ${c.b}" ${w}/>`; });
  each("left", (b, s, w) => { const y = c.t + 50 + s * Math.max(0, c.b - c.t - 80), m = (b.r + c.l) / 2; return `<path d="M${c.l} ${y}C${m} ${y} ${m} ${b.y} ${b.r + 7} ${b.y}M${b.r + 9} ${b.y - 5}L${b.r + 2} ${b.y}L${b.r + 9} ${b.y + 5}" ${w}/>`; });
  each("right", (b, s, w) => { const y = Math.min(c.b - 14, c.t + 52), m = (b.l + c.r) / 2; return `<path d="M${b.l} ${b.y}C${m} ${b.y} ${m} ${y} ${c.r + 7} ${y}M${c.r + 9} ${y - 5}L${c.r + 2} ${y}L${c.r + 9} ${y + 5}" ${w}/>`; });
  g.querySelector("svg").innerHTML = `<g fill="none" stroke-width="2" opacity=".7">${out.join("")}</g>`;
}
V.data = async () => {
  const tabs = [["tables", "Tables in all layers"], ["ctl", "Control tables"]].filter(t => isAdmin() || t[0] === "tables");
  let tableHtml = "", ovBar = "";
  if (OVS.tab === "tables") {
    if (!OVD) OVD = await api("/api/overview_tables");
    const d = OVD, L = d.layers;
    const out = (t, l) => (t.left_out || []).includes(l), gone = (t, l) => !t[l] && !out(t, l);
    let rows = d.tables.filter(t => (!OVS.q || (t.schema + "." + t.table).toLowerCase().includes(OVS.q.toLowerCase()))
      && (!OVS.presence || (OVS.presence === "all" ? L.every(l => t[l]) : OVS.presence === "any_missing" ? L.some(l => gone(t, l)) : gone(t, OVS.presence))));
    rows.sort((a, b) => OVS.sort === "rows" ? ((b.bronze || {}).rows || 0) - ((a.bronze || {}).rows || 0) : OVS.sort === "size" ? ((b.bronze || {}).size || 0) - ((a.bronze || {}).size || 0) : (a.schema + a.table).localeCompare(b.schema + b.table));
    const pages = rows.slice(OVS.page * OVS.size, OVS.page * OVS.size + OVS.size), cellL = (t, l) => t[l] ? `<span class="n">${t[l].rows === null ? '<span class="mut" title="not analysed yet">?</span>' : "~" + fmt(t[l].rows)}</span> <span class="mut" style="font-size:11px">${bytes(t[l].size)}</span>` : out(t, l) ? '<span class="mut" title="Not planned for this layer: its table list leaves this table out">–</span>' : '<span class="err">missing</span>';
    ovBar = gbar(`<input id="ov-q" placeholder="🔍 search…" value="${esc(OVS.q)}" class="ts">`, `<select id="ov-p"><option value="">Presence: any</option><option value="all" ${OVS.presence === "all" ? "selected" : ""}>in all layers</option><option value="any_missing" ${OVS.presence === "any_missing" ? "selected" : ""}>missing somewhere</option>${L.map(l => `<option value="${l}" ${OVS.presence === l ? "selected" : ""}>missing in ${l}</option>`).join("")}</select>
      <select id="ov-o"><option value="name">Sort: name</option><option value="rows" ${OVS.sort === "rows" ? "selected" : ""}>Sort: bronze rows</option><option value="size" ${OVS.sort === "size" ? "selected" : ""}>Sort: bronze size</option></select>`,
      gPage(`id="ov-prev" ${OVS.page ? "" : "disabled"}`, "", `id="ov-next" ${(OVS.page + 1) * OVS.size < rows.length ? "" : "disabled"}`, `page ${OVS.page + 1} of ${Math.max(1, Math.ceil(rows.length / OVS.size))} · ${fmt(rows.length)}`));
    tableHtml = `${Object.entries(d.errors || {}).map(([l, e]) => `<div class="err">⚠ ${esc(l)}: ${esc(e)}</div>`).join("")}<p class="mut" style="font-size:12px;margin-bottom:8px">${esc(d.note)}</p>
    <table><tr><th>Table</th>${L.map(l => `<th style="color:var(${LCOL[l]})">${esc(l)}</th>`).join("")}</tr>${pages.map(t => `<tr class="${isAdmin() ? "click" : ""}" data-t="${esc(t.schema)}.${esc(t.table)}"><td class="mono">${esc(t.schema)}.${esc(t.table)}${t.kind === "p" ? ' <span class="pill">partitioned</span>' : ""}</td>${L.map(l => `<td>${cellL(t, l)}</td>`).join("")}</tr>`).join("") || '<tr><td class="mut">No tables match.</td></tr>'}</table>`;
  } else {
    const m = (await dsMeta()).ctl;
  }
  after(() => {
    document.querySelectorAll("[data-ovtab]").forEach(e => e.onclick = () => { OVS.tab = e.dataset.ovtab; render(); });
    if (OVS.tab === "ctl") { const m = DSM.ctl;
      mountTable($("#ov-ctl"), { lead: `<select id="ov-ds" title="Control table">${m.map(k => `<option value="${k}" ${k === OVS.ctl ? "selected" : ""}>${k}</option>`).join("")}</select>` + layerSel("ov-layer", OVS.layer), wire: () => { $("#ov-layer").onchange = e => { OVS.layer = e.target.value; render(); }; $("#ov-ds").onchange = e => { OVS.ctl = e.target.value; render(); }; }, id: "ov-" + OVS.ctl, ds: OVS.ctl, endpoint: "/api/data", layer: () => OVS.layer }); RFN.main = () => $("#ov-ctl")._draw && $("#ov-ctl")._draw(true); return; }
    const re = () => render(), set = (k, v) => { OVS[k] = v; OVS.page = 0; re(); };
    $("#ov-q").onchange = e => set("q", e.target.value); $("#ov-p").onchange = e => set("presence", e.target.value); $("#ov-o").onchange = e => set("sort", e.target.value);
    $("#ov-prev").onclick = () => { OVS.page--; re(); }; $("#ov-next").onclick = () => { OVS.page++; re(); };
    if (isAdmin()) document.querySelectorAll("[data-t]").forEach(r => r.onclick = async () => {
      const [s, t] = r.dataset.t.split("."); OVS.sel = r.dataset.t;
      const L = OVD.layers, ly = L.find(l => (OVD.tables.find(x => x.schema === s && x.table === t) || {})[l]) || "bronze";
      const det = await api(`/api/tables/detail?layer=${ly}&schema=${s}&table=${t}`);
      $("#ov-detail").innerHTML = `<div class="card"><h3>${esc(r.dataset.t)} <span class="mut" style="text-transform:none">columns from ${esc(ly)}</span></h3><div class="row"><div><table><tr><th>Column</th><th>Type</th><th>Null</th></tr>${(Array.isArray(det.columns) ? det.columns : []).map(c => `<tr><td class="mono">${esc(c.name)}${(det.pk || []).includes(c.name) ? ' <span class="pill ok">PK</span>' : ""}</td><td>${esc(c.type)}</td><td>${esc(c.nullable)}</td></tr>`).join("")}</table></div>
        <div><h3>Exact row count</h3>${L.map(l => `<div style="margin:6px 0"><span style="color:var(${LCOL[l]});display:inline-block;width:110px">${l}</span><button class="btn g" data-cnt="${l}">Count</button> <span id="cnt-${l}" class="mono"></span></div>`).join("")}<p class="mut" style="font-size:12px">A count scans the table and can take a while on big tables (2 minute limit).</p></div></div></div>`;
      document.querySelectorAll("[data-cnt]").forEach(b => b.onclick = async () => { const o = $("#cnt-" + b.dataset.cnt); o.textContent = "counting…"; try { const c = await api(`/api/count?layer=${b.dataset.cnt}&schema=${s}&table=${t}`); o.textContent = c.error ? c.error : `${fmt(c.count)} rows (${c.seconds}s)`; } catch (e) { o.textContent = e.message; } });
    });
  });
  return `${isAdmin() ? `<div class="tabs">${tabs.map(([k, t]) => `<div class="${k === OVS.tab ? "on" : ""}" data-ovtab="${k}">${t}</div>`).join("")}</div>` : ""}${OVS.tab === "ctl" ? '<div data-rc="main"><div id="ov-ctl"></div></div>' : `<div data-rc="main">${ovBar}<div class="card" style="margin-top:16px">${tableHtml}</div></div>`}<div id="ov-detail"></div>`;
};

/* live text filter for plain tables: <input data-filter="#wrapper"> hides rows of the tables inside #wrapper that do not contain the text (kept across refreshes) */
const FILT = {};
function applyFilter(t) {
  const q = t.value.toLowerCase();
  document.querySelectorAll(t.dataset.filter + " tr").forEach(tr => { if (tr.querySelector("th")) return; tr.style.display = tr.textContent.toLowerCase().includes(q) ? "" : "none"; });
}

/* ---- tables never wrap: cells are one line; a cut-off cell shows its full content in a small box when clicked ---- */
const wrapTables = root => (root.querySelectorAll ? [...root.querySelectorAll("table")] : []).forEach(t => { if (!t.parentElement.classList.contains("tw") && !/auto|scroll/.test(getComputedStyle(t.parentElement).overflowX)) { const w = document.createElement("div"); w.className = "tw"; t.parentElement.insertBefore(w, t); w.appendChild(t); } });
new MutationObserver(ms => ms.forEach(m => m.addedNodes.forEach(n => { if (n.nodeType === 1) { if (n.tagName === "TABLE") wrapTables(n.parentElement || document); else wrapTables(n); } }))).observe(document.body, { childList: true, subtree: true });
let CP = null;
const cellClose = () => { if (CP) { CP.remove(); CP = null; } };
function copyText(t, old) { if (!old && navigator.clipboard && window.isSecureContext) return navigator.clipboard.writeText(t).catch(() => copyText(t, true)); const a = document.createElement("textarea"); a.value = t; document.body.appendChild(a); a.select(); try { document.execCommand("copy"); } catch (e) { /* ignore */ } a.remove(); return Promise.resolve(); }
const s3Copy = f => copyText(f.dataset.s3).then(() => toast("Copied: " + f.dataset.s3));      // a click on an S3 file name, on every page
function cellPop(at, txt) {
  const r = at.getBoundingClientRect();
  CP = document.createElement("div"); CP.className = "cellpop"; CP.innerHTML = `<pre></pre><button class="btn g">Copy</button>`; CP.querySelector("pre").textContent = txt;
  CP.querySelector("button").onclick = ev => { ev.stopPropagation(); copyText(txt).then(() => toast("Copied")); };
  document.body.appendChild(CP); CP.style.left = Math.min(Math.max(4, r.left), innerWidth - CP.offsetWidth - 8) + "px"; CP.style.top = Math.min(r.bottom + 4, innerHeight - CP.offsetHeight - 8) + "px";
}
document.addEventListener("click", e => {
  const td = e.target.closest ? e.target.closest("td") : null, f = e.target.closest ? e.target.closest("[data-s3]") : null;
  if (CP && !(e.target.closest && e.target.closest(".cellpop"))) cellClose();
  if (f) { s3Copy(f); return; }
  if (!td || (e.target.closest && e.target.closest("button,a,input,select,textarea,label"))) return;
  if (td.scrollWidth <= td.clientWidth + 1 || td.querySelector("[data-s3]")) return;      // beside a file name there is nothing to open
  cellPop(td, td.innerText || td.textContent);
});
document.addEventListener("keydown", e => { if (e.key === "Escape") cellClose(); else if (e.key === "Enter" && e.target.matches && e.target.matches("[data-s3]")) { cellClose(); s3Copy(e.target); } });
window.addEventListener("scroll", e => { if (!(e.target.closest && e.target.closest(".cellpop"))) cellClose(); }, true);
document.addEventListener("mouseover", e => { const td = e.target.closest ? e.target.closest("td") : null; if (td) td.classList.toggle("cut", td.scrollWidth > td.clientWidth + 1 && !td.querySelector("[data-s3]")); });

/* ---- name suggestions: tables / schemas parsed from the Oracle SQL dump and the VSAM mapping sheet ---- */
let NAMES = null, SG = { el: null, box: null, items: [], i: -1 };
const sgKind = el => {
  if (!el || el.tagName !== "INPUT" || (el.type && el.type !== "text" && el.type !== "search")) return null;
  const d = el.dataset || {};
  if (d.suggest) return d.suggest;
  if (el.id === "ov-q") return "qname";
  if (d.flag) return /^--(tables|exclude-tables|exclude|objects)$/.test(d.flag) ? "tables" : /^--(schemas|schema|owners)$/.test(d.flag) ? "schemas" : null;
  if (d.f) return d.f === "schema" ? "schema" : d.f === "table" ? "table" : null;
  return null;
};
async function sgLoad(force) { if (force || !NAMES) { try { NAMES = await api("/api/names" + (force ? "?refresh=1" : "")); } catch (e) { NAMES = { schemas: [], tables: [], notes: [e.message], sources: {} }; } } return NAMES; }
function sgClose() { if (SG.box) SG.box.style.display = "none"; SG.i = -1; SG.items = []; }
function sgAccept(it) {
  const el = SG.el, multi = /^(tables|schemas)$/.test(sgKind(el) || ""), v = el.value, k = multi ? v.lastIndexOf(",") : -1;
  el.value = (k >= 0 ? v.slice(0, k + 1) + " " : "") + it.name + (multi ? ", " : "");
  sgClose(); el.dispatchEvent(new Event("input", { bubbles: true })); el.focus();
}
async function sgShow(el) {
  const kind = sgKind(el); if (!kind) return; SG.el = el;
  const nm = await sgLoad(false); if (!el.isConnected) return;
  const multi = /^(tables|schemas)$/.test(kind), v = el.value, tok = (multi ? v.slice(v.lastIndexOf(",") + 1) : v).trim().toLowerCase();
  const list = /schema/.test(kind) ? nm.schemas : nm.tables;
  const trk = el.dataset.flag && PL.track === "vsam" ? "VSAM" : el.dataset.flag && PL.track === "oracle" ? "Oracle" : "", bare = x => tok.includes(".") ? 0 : x.name.includes(".") ? 1 : 0;
  const hit = list.filter(x => (!tok || x.name.includes(tok)) && (!trk || String(x.src).includes(trk))).sort((a, b) => (b.active - a.active) || (bare(a) - bare(b)) || ((b.name.startsWith(tok) ? 1 : 0) - (a.name.startsWith(tok) ? 1 : 0)) || a.name.localeCompare(b.name)), all = hit.length; hit.length = Math.min(all, 500);
  if (!SG.box) { SG.box = document.createElement("div"); SG.box.className = "sgbox"; document.body.appendChild(SG.box); }
  SG.items = hit; SG.i = hit.length ? 0 : -1;
  const b = SG.box;
  const src = Object.entries(nm.sources || {}).map(([k, f]) => k + ": " + f).join(" · ");
  b.innerHTML = `<div class="sgl">${hit.length ? hit.map((x, i) => `<div class="sgi${i === SG.i ? " on" : ""}${x.active ? "" : " off"}" data-i="${i}"><span class="mono">${esc(x.name)}</span><span class="pill">${esc(x.src)}${x.active ? "" : " · inactive"}</span></div>`).join("") : `<div class="sgn">${tok ? "No match for “" + esc(tok) + "”" : "No names available"}</div>`}</div><div class="sgf"><span ${all ? `class="one" title="${esc((nm.notes || []).join(" · ") || src)}"` : ""}>${all ? `<b>${fmt(all)} ${all === 1 ? "name" : "names"}</b>${all > 500 ? " · type to find more" : ""} · ` : ""}${esc((nm.notes || []).join(" · ") || src || "")}</span><a data-sgr>↻ refresh</a></div>`;
  sgPlace();
}
function sgPlace() {                                           // 10 rows, below the field or above it, wherever they fit
  const b = SG.box; if (!b || !SG.el || !SG.el.isConnected) return sgClose(); const r = SG.el.getBoundingClientRect(); if (r.bottom < 0 || r.top > innerHeight) return sgClose();
  b.style.cssText = `display:block;left:${Math.max(4, r.left)}px;width:${Math.min(innerWidth - 8, Math.max(260, r.width))}px`;
  const l = b.querySelector(".sgl"), rest = b.offsetHeight - l.offsetHeight, one = b.querySelector(".sgi"), h = one ? one.offsetHeight : 34, want = Math.min(10, Math.max(1, SG.items.length)) * h, low = innerHeight - r.bottom - 8, high = r.top - 8, up = low < want + rest && high > low;
  l.style.maxHeight = Math.min(want, Math.max(2 * h, (up ? high : low) - rest)) + "px"; if (up) b.style.bottom = innerHeight - r.top + 2 + "px"; else b.style.top = r.bottom + 2 + "px";
}
document.addEventListener("focusin", e => { if (sgKind(e.target)) sgShow(e.target); });
document.addEventListener("input", e => { if (e.isTrusted && sgKind(e.target)) sgShow(e.target); });
document.addEventListener("keydown", e => {
  if (!SG.box || SG.box.style.display === "none" || e.target !== SG.el) return;
  const mv = d => { SG.i = (SG.i + d + SG.items.length) % SG.items.length; SG.box.querySelectorAll(".sgi").forEach((x, i) => x.classList.toggle("on", i === SG.i)); const on = SG.box.querySelector(".sgi.on"); if (on) on.scrollIntoView({ block: "nearest" }); };
  if (e.key === "Escape") { sgClose(); return; }
  if (!SG.items.length) return;
  if (e.key === "ArrowDown") { e.preventDefault(); mv(1); } else if (e.key === "ArrowUp") { e.preventDefault(); mv(-1); }
  else if (e.key === "Enter" || e.key === "Tab") { if (SG.i >= 0) { e.preventDefault(); sgAccept(SG.items[SG.i]); } }
});
document.addEventListener("mousedown", e => {
  const t = e.target;
  if (t.closest && t.closest(".sgbox")) { e.preventDefault(); const it = t.closest(".sgi"); if (it) sgAccept(SG.items[+it.dataset.i]); else if (t.matches("[data-sgr]")) sgLoad(true).then(() => sgShow(SG.el)); return; }
  if (t !== SG.el) sgClose();
});
["scroll", "resize"].forEach(n => window.addEventListener(n, e => { if (SG.box && SG.box.style.display !== "none" && !(e.target.closest && e.target.closest(".sgbox"))) sgPlace(); }, true));
document.addEventListener("input", e => { const t = e.target; if (t.dataset && t.dataset.filter) { FILT[t.dataset.filter] = t.value; applyFilter(t); } });

async function render(quiet) {
  if (quiet && (document.querySelector(".modal") || ["INPUT", "SELECT"].includes((document.activeElement || {}).tagName))) return;
  if (timer) { clearInterval(timer); timer = null; }
  vClear(); RSEQ++; Object.keys(RFN).forEach(k => delete RFN[k]);
  if ((location.hash || "").slice(1).split("?")[0] === "logs") { location.hash = "#pipeline"; if (isAdmin()) setTimeout(jobsOpen, 600); return; }
  if (location.hash === "#users" && isAdmin()) { ST.tab = "users"; location.replace("#settings"); return; }      // old address of the Users page
  const key = (location.hash || "#overview").slice(1).split("?")[0], nav = NAV.find(n => n[0] === key) || NAV[0];
  $("#nav").innerHTML = NAV.map(([k, ic, n]) => `<a class="nav ${k === nav[0] ? "on" : ""}" href="#${k}" title="${n}"><i>${ic}</i><span class="nl">${n}</span></a>`).join("");
  $("#title").textContent = nav[2]; document.body.dataset.page = nav[0]; jobsStart();
  const seq = RSEQ, view = $("#view"), slow = SHOWN === nav[0] ? null : setTimeout(() => { if (seq === RSEQ) { SHOWN = null; view.innerHTML = '<div class="ck-run"><span class="spin"></span>Loading…</div>'; } }, 250);
  let html, bad = null;
  try { html = await V[nav[0]](); } catch (e) { bad = e; }
  clearTimeout(slow);
  if (seq !== RSEQ) { AFT = []; return; }                    // another page or tab was opened while this one was loading
  SHOWN = nav[0];
  if (bad) { AFT = []; view.innerHTML = `<div class="card err">⚠ ${esc(bad.message)}</div>`; return; }
  view.innerHTML = html;
  if (SG.el && !SG.el.isConnected) sgClose();             // the field of the suggestion box is gone
  view.querySelectorAll("[data-stop]").forEach(b => { if (!b.onclick) b.onclick = () => stopDialog(b.dataset.stop, () => render()); });
  applyFilters(); wire(); rfAdd(); rfStamp();
}
function applyTheme(t) {
  document.documentElement.dataset.theme = t; const dark = t === "dark";
  $("#theme").innerHTML = `<span>Switch to ${dark ? "Light" : "Dark"} Mode</span><svg width="16" height="16" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true">${dark ? '<circle cx="12" cy="12" r="4"/><path d="M12 2v2M12 20v2M4.9 4.9l1.4 1.4M17.7 17.7l1.4 1.4M2 12h2M20 12h2M4.9 19.1l1.4-1.4M17.7 6.3l1.4-1.4"/>' : '<path d="M21 13A9 9 0 1111 3a7 7 0 0010 10z"/>'}</svg>`;
}
applyTheme(localStorage.getItem("sweep.theme") === "dark" ? "dark" : "light");          // light, until the person chooses dark (the older key "sweep-theme" also held themes that nobody chose)
$("#rb-page").onclick = () => refresh();
const applyMotion = on => { document.documentElement.dataset.motion = on ? "on" : "off"; $("#motion").innerHTML = `<span>Turn ${on ? "off" : "on"} Animation</span><svg width="16" height="16" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true">${on ? '<circle cx="12" cy="12" r="9.5"/><path d="M10 9v6M14 9v6"/>' : '<circle cx="12" cy="12" r="9.5"/><path d="M10 8.5l5.5 3.5-5.5 3.5z"/>'}</svg>`; };
applyMotion(localStorage.getItem("sweep.motion") !== "off");          // on, also when the computer asks for less motion (remote desktops do): they are small and show that something runs
$("#motion").onclick = () => { const on = document.documentElement.dataset.motion === "off"; applyMotion(on); localStorage.setItem("sweep.motion", on ? "on" : "off"); meOpen(false); $("#me-b").focus(); };
$("#theme").onclick = () => { const t = document.documentElement.dataset.theme === "dark" ? "light" : "dark"; applyTheme(t); localStorage.setItem("sweep.theme", t); meOpen(false); $("#me-b").focus(); };
/* user menu: opens on hover, on click / touch and with the keyboard; Esc or a click elsewhere closes it */
const meOpen = on => { $("#me").classList.toggle("open", on); $("#me-b").setAttribute("aria-expanded", on); };
$("#me-b").onclick = () => meOpen(!$("#me").classList.contains("open"));
document.addEventListener("click", e => { if ($("#me") && !$("#me").contains(e.target)) meOpen(false); });
document.addEventListener("keydown", e => { if (e.key === "Escape" && $("#me") && $("#me").classList.contains("open")) { meOpen(false); $("#me-b").focus(); } });
window.addEventListener("hashchange", () => { document.body.classList.remove("navopen"); render(); });
if (localStorage.getItem("sweep-mini") === "1") document.body.classList.add("mini");
$("#burger").onclick = () => { if (matchMedia("(max-width:800px)").matches) document.body.classList.toggle("navopen"); else localStorage.setItem("sweep-mini", document.body.classList.toggle("mini") ? "1" : "0"); };
/* ---- demo only: a pretended login. It lives in this browser tab, the server knows nothing of it and no password that is typed is kept ---- */
const DLU = { admin: ["admin", "demo"], viewer: ["viewer", "demo"], "new.user": ["viewer", "temporary"] }, dlSet = o => o ? sessionStorage.setItem("sweep-demo-login", JSON.stringify(o)) : sessionStorage.removeItem("sweep-demo-login"), dlGet = () => JSON.parse(sessionStorage.getItem("sweep-demo-login") || "null");
const DLG = {
  "/api/login": async d => { const n = String(d.user || "").trim().toLowerCase(), u = DLU[n]; if (!n || !d.password) throw new Error("Enter your username and password."); if (!u || d.password !== u[1]) throw new Error("Wrong username or password.");
    document.cookie = `sweep_demo_role=${u[0]}; path=/; samesite=strict`; dlSet({ user: n, change: n === "new.user" }); },
  "/api/logout": async () => dlSet({ out: true }),
  "/api/password": async d => { const s = dlGet() || {}, u = DLU[s.user] || DLU.admin, n = String(d.new || "");
    if (n.length < ME.min_password || n.length > 200) throw new Error(`the password needs ${ME.min_password} to 200 characters`); if (n.toLowerCase().includes(String(ME.user).toLowerCase()) || new Set(n).size < 5) throw new Error("choose a password that is harder to guess (not the username, not a repeated character)"); if (n === d.old) throw new Error("the new password is the same as the old one"); if (d.old !== u[1]) throw new Error("The current password is wrong.");
    if (s.change) dlSet({ user: s.user }); }
};
/* ---- login page (also: choose a new password after the first login with a temporary one) ---- */
function loginPage(change) {
  const msg = sessionStorage.getItem("sweep-msg") || ""; sessionStorage.removeItem("sweep-msg");
  const inp = (id, label, type, ac) => `<label for="${id}">${label}</label><input id="${id}" type="${type}" autocomplete="${ac}" ${type === "text" ? 'autocapitalize="off" spellcheck="false"' : ""}>`;
  document.body.innerHTML = `<div id="login"><img class="brand" src="/static/logo.png" alt="Capgemini" width="160"><form class="card"><div class="logo">DCC <span class="d">|</span> FDICSWEEP</div><p class="mut" style="text-align:center">${change ? "Choose a new password to continue" : "Log in to continue"}</p>
    ${change ? inp("lg-o", "Temporary password", "password", "current-password") + inp("lg-n", `New password (at least ${ME.min_password} characters)`, "password", "new-password") + inp("lg-r", "Repeat the new password", "password", "new-password") : inp("lg-u", "Username", "text", "username") + inp("lg-p", "Password", "password", "current-password")}
    <button class="btn" id="lg-go">${change ? "Save password" : "Log in"}</button><div class="msg err" id="lg-m" role="alert">${esc(msg)}</div>
    ${location.protocol === "https:" || ["localhost", "127.0.0.1"].includes(location.hostname) || ME.demo ? "" : '<p class="mut" style="font-size:12px;margin-top:6px">⚠ This connection is not encrypted (http).</p>'}</form>${!ME.demo || ME.auth ? "" : `<div class="card dlh"><b>Demo: this login is not real</b>${change ? '<p>Temporary password: <code>temporary</code>. Choose any new password that follows the rules. It is not saved.</p>' : `<p>Click a user to fill in the form:</p>${[["admin", "sees everything"], ["viewer", "sees only status and numbers"], ["new.user", "first login, has to choose a new password"]].map(([u, w]) => `<button type="button" data-du="${u}"><b>${u}</b><span class="mut">${w}</span><code>${DLU[u][1]}</code></button>`).join("")}`}</div>`}</div>`;
  document.querySelectorAll("[data-du]").forEach(b => b.onclick = () => { $("#lg-u").value = b.dataset.du; $("#lg-p").value = DLU[b.dataset.du][1]; $("#lg-go").focus(); });
  const go = $("#lg-go"), say = t => { $("#lg-m").textContent = t; };
  $("#login form").onsubmit = async e => {
    e.preventDefault(); say(""); go.disabled = true;
    try {
      if (!change) await post("/api/login", { user: $("#lg-u").value, password: $("#lg-p").value });
      else { if ($("#lg-n").value !== $("#lg-r").value) throw new Error("The new passwords are not the same."); await post("/api/password", { old: $("#lg-o").value, new: $("#lg-n").value }); }
      location.reload();
    } catch (x) { say(x.message); go.disabled = false; }
  };
  $("#login input").focus();
}
(async () => {
  try { ME = await api("/api/me"); } catch (e) {
    if (e.status === 401) return loginPage(false);
    $("#view").innerHTML = `<div class="card err">⚠ ${esc(e.message || "The server does not answer")}</div>`; return;
  }
  if (ME.demo && !ME.auth) { const s = dlGet() || {}; if (s.out) return loginPage(false); if (s.user) ME.user = s.user; if (s.change) return loginPage(true); }
  if (ME.must_change) return loginPage(true);
  setLayers(ME.layers);
  if (!isAdmin()) NAV = VIEWER_NAV;
  $("#me-n").textContent = ME.user; $("#me-b").title = ME.user; $("#me").hidden = false;
  $("#me-r").innerHTML = pill(ME.group, isAdmin() ? "err" : "run");
  $("#me-x").innerHTML = '<button class="mi" id="me-pw">Change password</button><button class="mi" id="me-out">Log out<span>⏻</span></button>';
  if ($("#me-out")) $("#me-out").onclick = async () => { try { await post("/api/logout"); } catch (e) { /* the page asks again */ } sessionStorage.removeItem("sweep-msg"); location.hash = ""; location.reload(); };
  if ($("#me-pw")) $("#me-pw").onclick = () => { meOpen(false); passwordDialog(); };
  const cd = ME.cert_days;
  $("#hdr").innerHTML = (isAdmin() && typeof cd === "number" && cd < ME_CERT.warn ? `<a id="cert-note" class="pill ${certState(cd)}" href="#settings" style="text-decoration:none;margin-right:6px">⚠ HTTPS certificate: ${certLeft(cd)}</a>` : "") + (ME.demo ? pill("DEMO DATA", "warn") + " " : "") + '<span class="mut" style="font-size:12px">Times in IST</span>';
  if ($("#cert-note")) $("#cert-note").onclick = () => { ST.tab = "https"; if (location.hash === "#settings") render(); };
  if (ME.auth) setInterval(() => { api("/api/me").then(m => setLayers(m.layers)).catch(() => { /* 401 reloads the page: login */ }); }, 60000);
  render();
})();
'''

INDEX_HTML = """<!doctype html>
<html lang="en" data-theme="light"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>DCC | FDICSWEEP</title><link rel="icon" type="image/png" href="/static/icon.png"><link rel="stylesheet" href="/static/style.css"></head>
<body><aside><a class="logo" href="#overview" title="Dashboard">DCC<span class="lf"> <span class="d">|</span> FDICSWEEP</span></a><nav id="nav"></nav>
<div id="brand"><img class="lf" src="/static/logo.png" alt="Capgemini" width="110"><img class="mk" src="/static/mark.png" alt="Capgemini" width="26"><div class="lf" id="arr">All Rights Reserved</div></div></aside>
<main><header><button class="btn g" id="burger" title="Show / hide the menu" aria-label="Menu">☰</button><h1 id="title"></h1><span class="sp"></span><span id="hdr"></span>
<button class="rb" id="rb-page" title="Refresh this page" aria-label="Refresh this page"><span>↻</span></button>
<div id="me" hidden><button id="me-b" aria-haspopup="true" aria-expanded="false"><span class="av"><svg width="16" height="16" viewBox="0 0 16 16" fill="currentColor" aria-hidden="true"><circle cx="8" cy="5" r="3"/><path d="M2 14c0-3.3 2.7-5 6-5s6 1.7 6 5z"/></svg></span><span id="me-n"></span></button>
<div class="mm"><div class="mb"><div class="mi ro"><span class="mut">Role</span><span id="me-r"></span></div><button class="mi" id="theme"></button><button class="mi" id="motion"></button><div id="me-x"></div></div></div></div></header>
<div class="content" id="view">Loading…</div></main>
<script src="/static/app.js"></script></body></html>
"""


# =====================================================================================================================
# Actions: structured request -> argv of `python3 sweep.py ...` (whitelisted, validated, never a shell string)
# =====================================================================================================================
LAYERS = ("bronze", "silver", "gold", "diamond")          # the main layers; layer_names() adds the extra ones of the settings file


def layer_names():
    """Every layer, read from the settings file each time: a new one appears without a restart."""
    if layer_numbers is None:
        return LAYERS
    return tuple(layer_numbers({n: e["value"] for n, e in env_parse(_env_read()[0]).items()} if STATE["demo"] else None))


def extra_names():
    return layer_names()[len(LAYERS):]


def spec_view():
    """FLAG_SPEC with the current layers as the choices of --layer."""
    names = list(layer_names())
    return {**FLAG_SPEC, "fields": {k: [{**f, "choices": names} if f["flag"] == "--layer" else f for f in fs] for k, fs in FLAG_SPEC["fields"].items()}}


CONFIRM_PHRASE = "CONFIRM PROMOTE"
# Flags per track and step, copied from the sweep.py parsers (tests/test_ui.py checks every flag still exists there).
# kind: flag | int | float | text | rows | choice; adv = shown under "Advanced". The Oracle and VSAM steps have no --layer here: they always work on bronze.
FLAG_SPEC = json.loads(r'''
{"steps":{"oracle":["extract","inventory","gate","gen-ddl","apply-ddl","load-data","load-obj","validate"],"vsam":["extract","inventory","type-gate","gen-ddl","apply-ddl","load-obj","load-data","validate"],"layers":["migrate","init-manifests","scan-models","accept-drafts","sync-manifests","schema-obj","cleanup-stage","reset-table"]},"fields":{
"oracle extract":[{"flag":"--tables","kind":"text","label":"Tables","hint":"Comma-separated tables: SCHEMA.TABLE or TABLE (case-insensitive)","adv":false},{"flag":"--schemas","kind":"text","label":"Schemas","hint":"Comma-separated schemas / owners (case-insensitive)","adv":false},{"flag":"--dry-run","kind":"flag","label":"Dry run (write nothing)","hint":"Print what would be touched; write nothing","adv":false},{"flag":"--file","kind":"text","label":"S3 file","hint":"Specific dump file path","adv":true},{"flag":"--owners","kind":"text","label":"Owners","hint":"Comma-separated owners to filter","adv":true},{"flag":"--exclude-tables","kind":"text","label":"Exclude tables","hint":"Comma-separated tables to leave out (same syntax as --tables)","adv":true}],
"oracle inventory":[{"flag":"--s3","kind":"text","label":"S3 location","hint":"Target S3 prefix","adv":false},{"flag":"--tables","kind":"text","label":"Tables","hint":"Comma-separated tables","adv":false},{"flag":"--schemas","kind":"text","label":"Schemas","hint":"Comma-separated schemas / owners (case-insensitive)","adv":false},{"flag":"--dry-run","kind":"flag","label":"Dry run (write nothing)","hint":"Print what would be touched; write nothing","adv":false},{"flag":"--owners","kind":"text","label":"Owners","hint":"Comma-separated owners","adv":true},{"flag":"--exclude-tables","kind":"text","label":"Exclude tables","hint":"Comma-separated tables to leave out (same syntax as --tables)","adv":true},{"flag":"--file","kind":"text","label":"S3 file","hint":"Specific S3 file (full URI, key suffix or file name)","adv":true},{"flag":"--filename","kind":"text","label":"S3 file name","hint":"Specific S3 file name (basename)","adv":true}],
"oracle gate":[{"flag":"--rows","kind":"int","label":"Rows per file","hint":"Rows to sample per file","adv":false,"default":1000},{"flag":"--tables","kind":"text","label":"Tables","hint":"Comma-separated tables","adv":false},{"flag":"--schemas","kind":"text","label":"Schemas","hint":"Comma-separated schemas / owners (case-insensitive)","adv":false},{"flag":"--dry-run","kind":"flag","label":"Dry run (write nothing)","hint":"Print what would be touched; write nothing","adv":false},{"flag":"--max-tables","kind":"int","label":"Max tables","hint":"Limit number of tables tested","adv":true},{"flag":"--exclude-tables","kind":"text","label":"Exclude tables","hint":"Comma-separated tables to leave out (same syntax as --tables)","adv":true},{"flag":"--file","kind":"text","label":"S3 file","hint":"Specific S3 file (full URI, key suffix or file name)","adv":true},{"flag":"--filename","kind":"text","label":"S3 file name","hint":"Specific S3 file name (basename)","adv":true}],
"oracle gen-ddl":[{"flag":"--tables","kind":"text","label":"Tables","hint":"Comma-separated tables","adv":false},{"flag":"--schemas","kind":"text","label":"Schemas","hint":"Comma-separated schemas / owners (case-insensitive)","adv":false},{"flag":"--dry-run","kind":"flag","label":"Dry run (write nothing)","hint":"Print what would be touched; write nothing","adv":false},{"flag":"--owners","kind":"text","label":"Owners","hint":"Comma-separated owners","adv":true},{"flag":"--exclude-tables","kind":"text","label":"Exclude tables","hint":"Comma-separated tables to leave out (same syntax as --tables)","adv":true}],
"oracle apply-ddl":[{"flag":"--schemas","kind":"text","label":"Schemas","hint":"Comma-separated schemas","adv":false},{"flag":"--skip-meta","kind":"flag","label":"Skip meta","hint":"Skip re-deploying sweep_meta.sql","adv":false},{"flag":"--tables","kind":"text","label":"Tables","hint":"Comma-separated tables: SCHEMA.TABLE or TABLE (case-insensitive)","adv":false},{"flag":"--dry-run","kind":"flag","label":"Dry run (write nothing)","hint":"Print what would be touched; write nothing","adv":false},{"flag":"--owners","kind":"text","label":"Owners","hint":"Comma-separated schemas / owners (case-insensitive)","adv":true},{"flag":"--exclude-tables","kind":"text","label":"Exclude tables","hint":"Comma-separated tables to leave out (same syntax as --tables)","adv":true}],
"oracle load-data":[{"flag":"--workers","kind":"int","label":"Workers","hint":"Parallel workers","adv":false,"default":4},{"flag":"--tables","kind":"text","label":"Tables","hint":"Comma-separated tables","adv":false},{"flag":"--dry-run","kind":"flag","label":"Dry run (write nothing)","hint":"Simulate load","adv":false},{"flag":"--reload","kind":"flag","label":"Reload files","hint":"Force reloading/upserting files even if previously loaded","adv":false},{"flag":"--schemas","kind":"text","label":"Schemas","hint":"Comma-separated schemas / owners (case-insensitive)","adv":false},{"flag":"--exclude-tables","kind":"text","label":"Exclude tables","hint":"Comma-separated tables to exclude","adv":true},{"flag":"--file","kind":"text","label":"S3 file","hint":"Specific S3 URI to load","adv":true},{"flag":"--filename","kind":"text","label":"S3 file name","hint":"Specific S3 filename/basename to load","adv":true},{"flag":"--gate-pass","kind":"flag","label":"Only gate-passed tables","hint":"Load only passed tables","adv":true},{"flag":"--limit-files","kind":"int","label":"Limit files","hint":"Limit files loaded","adv":true},{"flag":"--max-size-mb","kind":"float","label":"Max file size MB","hint":"Filter files with size <= max_size_mb","adv":true},{"flag":"--min-size-mb","kind":"float","label":"Min file size MB","hint":"Filter files with size >= min_size_mb","adv":true},{"flag":"--max-rejects","kind":"int","label":"Max rejects per file","hint":"Fail a file when this many rows are rejected (default 0 = never fail; N = fail the file at N rejects)","adv":true},{"flag":"--fast-bulk","kind":"flag","label":"Fast bulk COPY","hint":"Direct COPY (no temp staging) into BARE tables (no key, FK, CHECK, index or trigger), empty or not - part files of one table; registered as full copies (no bad-row isolation)","adv":true},{"flag":"--chunk-rows","kind":"int","label":"Rows per chunk","hint":"Records per chunk for staged loads of big files (default 1,000,000; 0 = never chunk)","adv":true},{"flag":"--chunk-min-mb","kind":"float","label":"Chunk from MB","hint":"Only files at least this big (compressed MB) are chunked (default 256)","adv":true},{"flag":"--staging","kind":"choice","label":"Staging","hint":"Where big staging tables live: temp (TEMP tables on the instance's LOCAL disk), cluster (UNLOGGED tables in schema sweep_stage on the cluster volume) or auto = cluster for big work, temp for small …","adv":true,"choices":["auto","cluster","temp"]},{"flag":"--staging-min-mb","kind":"float","label":"Staging min MB","hint":"auto staging uses the cluster volume from this size on: compressed MB of an S3 file (load) / uncompressed MB of the source delta or table (promote). Default 256; env SWEEP_STAGING_MIN_MB","adv":true},{"flag":"--plain-insert","kind":"flag","label":"Plain insert","hint":"Delta batches: INSERT ... ON CONFLICT DO NOTHING per batch (sorted by partition key + primary key); only clashing rows are probed and upserted","adv":true},{"flag":"--skip-batches","kind":"int","label":"Skip batches","hint":"Delta batches: do not load the first N batches (committed by an earlier run)","adv":true},{"flag":"--stop-after-batches","kind":"int","label":"Stop after batches","hint":"Delta batches: stop after batch N (partial load; continue later with --skip-batches N)","adv":true},{"flag":"--full","kind":"flag","label":"Full copy (no delta)","hint":"Do not capture the applied delta: the promote hop copies the whole table","adv":true},{"flag":"--trigger-mode","kind":"choice","label":"Trigger mode","hint":"How triggers are switched off while loading","adv":true,"choices":["auto","replica","disable"]}],
"oracle load-obj":[{"flag":"--stage","kind":"choice","label":"Object stage","hint":"","adv":false,"choices":["all","pk","alter","index","fk","validate","views","triggers"]},{"flag":"--schemas","kind":"text","label":"Schemas","hint":"Comma-separated schemas","adv":false},{"flag":"--tables","kind":"text","label":"Tables","hint":"Comma-separated tables: SCHEMA.TABLE or TABLE (case-insensitive)","adv":false},{"flag":"--dry-run","kind":"flag","label":"Dry run (write nothing)","hint":"Print what would be touched; write nothing","adv":false},{"flag":"--only-loaded","kind":"flag","label":"Only loaded tables","hint":"Only load objects for tables with loaded data (default: all tables)","adv":true},{"flag":"--owners","kind":"text","label":"Owners","hint":"Comma-separated schemas / owners (case-insensitive)","adv":true},{"flag":"--exclude-tables","kind":"text","label":"Exclude tables","hint":"Comma-separated tables to leave out (same syntax as --tables)","adv":true}],
"oracle validate":[{"flag":"--exact-counts","kind":"flag","label":"Exact counts","hint":"Perform exact count(*) queries","adv":false},{"flag":"--tables","kind":"text","label":"Tables","hint":"Comma-separated tables","adv":false},{"flag":"--schemas","kind":"text","label":"Schemas","hint":"Comma-separated schemas","adv":false},{"flag":"--dry-run","kind":"flag","label":"Dry run (write nothing)","hint":"Print what would be touched; write nothing","adv":false},{"flag":"--file","kind":"text","label":"S3 file","hint":"Specific master Oracle SQL dump file path","adv":true},{"flag":"--owners","kind":"text","label":"Owners","hint":"Comma-separated schemas / owners (case-insensitive)","adv":true},{"flag":"--exclude-tables","kind":"text","label":"Exclude tables","hint":"Comma-separated tables to leave out (same syntax as --tables)","adv":true}],
"vsam extract":[{"flag":"--copybook","kind":"text","label":"Copybooks","hint":"Comma-separated copybook files (name with or without extension)","adv":false},{"flag":"--dry-run","kind":"flag","label":"Dry run (write nothing)","hint":"Print what would be touched; write nothing","adv":false}],
"vsam inventory":[{"flag":"--s3","kind":"text","label":"S3 location","hint":"Target S3 prefix","adv":false},{"flag":"--company","kind":"text","label":"Company","hint":"Comma-separated companies","adv":false},{"flag":"--tbl-col","kind":"choice","label":"Column names from","hint":"Table column names: S3 file headers (default) or mapped copybook column names","adv":false,"choices":["headers","copybook"]},{"flag":"--tables","kind":"text","label":"Tables","hint":"Comma-separated tables: SCHEMA.TABLE or TABLE (case-insensitive)","adv":false},{"flag":"--schemas","kind":"text","label":"Schemas","hint":"Comma-separated schemas / owners (case-insensitive)","adv":false},{"flag":"--dry-run","kind":"flag","label":"Dry run (write nothing)","hint":"Print what would be touched; write nothing","adv":false},{"flag":"--agile-mode","kind":"choice","label":"AGILETIC mode","hint":"AGILETIC source company only. cpy (default): handled like every other company (columns, key and types from the copybook; a file with no copybook follows the normal no-copybook path). infer: the …","adv":false,"choices":["cpy","infer"]},{"flag":"--exclude-tables","kind":"text","label":"Exclude tables","hint":"Comma-separated tables to leave out (same syntax as --tables)","adv":true},{"flag":"--file","kind":"text","label":"S3 file","hint":"Specific S3 file (full URI, key suffix or file name)","adv":true},{"flag":"--filename","kind":"text","label":"S3 file name","hint":"Specific S3 file name (basename)","adv":true}],
"vsam type-gate":[{"flag":"--workers","kind":"int","label":"Workers","hint":"Parallel workers","adv":false,"default":4},{"flag":"--company","kind":"text","label":"Company","hint":"Comma-separated company tokens to filter","adv":false},{"flag":"--tables","kind":"text","label":"Tables","hint":"Comma-separated tables: SCHEMA.TABLE or TABLE (case-insensitive)","adv":false},{"flag":"--schemas","kind":"text","label":"Schemas","hint":"Comma-separated schemas / owners (case-insensitive)","adv":false},{"flag":"--dry-run","kind":"flag","label":"Dry run (write nothing)","hint":"Print what would be touched; write nothing","adv":false},{"flag":"--rows","kind":"rows","label":"Rows per file","default":1000,"hint":"Rows to read per file: a number or 'all' (default: 1000; 'all' reads every row)","adv":false},{"flag":"--agile-mode","kind":"choice","label":"AGILETIC mode","hint":"AGILETIC source company only. cpy (default): handled like every other company (columns, key and types from the copybook; a file with no copybook follows the normal no-copybook path). infer: the …","adv":false,"choices":["cpy","infer"]},{"flag":"--exclude-tables","kind":"text","label":"Exclude tables","hint":"Comma-separated tables to leave out (same syntax as --tables)","adv":true},{"flag":"--file","kind":"text","label":"S3 file","hint":"Specific S3 file (full URI, key suffix or file name)","adv":true},{"flag":"--filename","kind":"text","label":"S3 file name","hint":"Specific S3 file name (basename)","adv":true}],
"vsam gen-ddl":[{"flag":"--company","kind":"text","label":"Company","hint":"Comma-separated companies","adv":false},{"flag":"--execute","kind":"flag","label":"Execute DDL","hint":"Execute generated pre-load DDL","adv":false},{"flag":"--agile-mode","kind":"choice","label":"AGILETIC mode","hint":"AGILETIC source company only. cpy (default): handled like every other company (columns, key and types from the copybook; a file with no copybook follows the normal no-copybook path). infer: the …","adv":false,"choices":["cpy","infer"]},{"flag":"--tables","kind":"text","label":"Tables","hint":"Comma-separated tables: SCHEMA.TABLE or TABLE (case-insensitive)","adv":false},{"flag":"--schemas","kind":"text","label":"Schemas","hint":"Comma-separated schemas / owners (case-insensitive)","adv":false},{"flag":"--dry-run","kind":"flag","label":"Dry run (write nothing)","hint":"Print what would be touched; write nothing","adv":false},{"flag":"--exclude-tables","kind":"text","label":"Exclude tables","hint":"Comma-separated tables to leave out (same syntax as --tables)","adv":true}],
"vsam apply-ddl":[{"flag":"--skip-meta","kind":"flag","label":"Skip meta","hint":"Skip sweep_meta.sql","adv":false},{"flag":"--tables","kind":"text","label":"Tables","hint":"Comma-separated tables: SCHEMA.TABLE or TABLE (case-insensitive)","adv":false},{"flag":"--schemas","kind":"text","label":"Schemas","hint":"Comma-separated schemas / owners (case-insensitive)","adv":false},{"flag":"--dry-run","kind":"flag","label":"Dry run (write nothing)","hint":"Print what would be touched; write nothing","adv":false},{"flag":"--exclude-tables","kind":"text","label":"Exclude tables","hint":"Comma-separated tables to leave out (same syntax as --tables)","adv":true}],
"vsam load-obj":[{"flag":"--tables","kind":"text","label":"Tables","hint":"Comma-separated tables: SCHEMA.TABLE or TABLE (case-insensitive)","adv":false},{"flag":"--schemas","kind":"text","label":"Schemas","hint":"Comma-separated schemas / owners (case-insensitive)","adv":false},{"flag":"--dry-run","kind":"flag","label":"Dry run (write nothing)","hint":"Print what would be touched; write nothing","adv":false},{"flag":"--exclude-tables","kind":"text","label":"Exclude tables","hint":"Comma-separated tables to leave out (same syntax as --tables)","adv":true}],
"vsam load-data":[{"flag":"--workers","kind":"int","label":"Workers","hint":"Parallel workers","adv":false,"default":4},{"flag":"--company","kind":"text","label":"Company","hint":"Comma-separated companies","adv":false},{"flag":"--tables","kind":"text","label":"Tables","hint":"Comma-separated tables","adv":false},{"flag":"--force-truncate","kind":"flag","label":"Force truncate","hint":"Allow replacing a table that already has rows and no PK in a PARTIAL run (--company/--tables/--limit-files); full runs replace such tables automatically","adv":false},{"flag":"--schemas","kind":"text","label":"Schemas","hint":"Comma-separated schemas / owners (case-insensitive)","adv":false},{"flag":"--dry-run","kind":"flag","label":"Dry run (write nothing)","hint":"Print what would be touched; write nothing","adv":false},{"flag":"--reload","kind":"flag","label":"Reload files","hint":"Load files again even when their S3 LastModified/ETag/size are unchanged","adv":false},{"flag":"--limit-files","kind":"int","label":"Limit files","hint":"Limit files loaded","adv":true},{"flag":"--exclude-tables","kind":"text","label":"Exclude tables","hint":"Comma-separated tables to leave out (same syntax as --tables)","adv":true},{"flag":"--file","kind":"text","label":"S3 file","hint":"Specific S3 file (full URI, key suffix or file name)","adv":true},{"flag":"--filename","kind":"text","label":"S3 file name","hint":"Specific S3 file name (basename)","adv":true},{"flag":"--full","kind":"flag","label":"Full copy (no delta)","hint":"Do not capture the applied delta: the promote hop copies the whole table","adv":true},{"flag":"--max-rejects","kind":"int","label":"Max rejects per file","hint":"Fail a file when this many rows are rejected (default 0 = never fail; N = fail the file at N rejects)","adv":true},{"flag":"--staging","kind":"choice","label":"Staging","hint":"Where big staging tables live: temp (TEMP tables on the instance's LOCAL disk), cluster (UNLOGGED tables in schema sweep_stage on the cluster volume) or auto = cluster for big work, temp for small …","adv":true,"choices":["auto","cluster","temp"]},{"flag":"--staging-min-mb","kind":"float","label":"Staging min MB","hint":"auto staging uses the cluster volume from this size on: compressed MB of an S3 file (load) / uncompressed MB of the source delta or table (promote). Default 256; env SWEEP_STAGING_MIN_MB","adv":true}],
"vsam validate":[{"flag":"--exact-counts","kind":"flag","label":"Exact counts","hint":"Exact row count queries","adv":false},{"flag":"--tables","kind":"text","label":"Tables","hint":"Comma-separated tables","adv":false},{"flag":"--schema","kind":"text","label":"Schema","hint":"Validate only this schema","adv":false},{"flag":"--schemas","kind":"text","label":"Schemas","hint":"Comma-separated schemas / owners (case-insensitive)","adv":false},{"flag":"--company","kind":"text","label":"Company","hint":"Comma-separated company tokens","adv":false},{"flag":"--dry-run","kind":"flag","label":"Dry run (write nothing)","hint":"Print what would be touched; write nothing","adv":false},{"flag":"--exclude-tables","kind":"text","label":"Exclude tables","hint":"Comma-separated tables to leave out (same syntax as --tables)","adv":true}],
"run-all oracle":[{"flag":"--workers","kind":"int","label":"Workers","hint":"Parallel workers (default: 4)","adv":false,"default":4},{"flag":"--tables","kind":"text","label":"Tables","hint":"Comma-separated tables: SCHEMA.TABLE or TABLE (case-insensitive)","adv":false},{"flag":"--schemas","kind":"text","label":"Schemas","hint":"Comma-separated schemas / owners (case-insensitive)","adv":false},{"flag":"--dry-run","kind":"flag","label":"Dry run (write nothing)","hint":"Print what would be touched; write nothing","adv":false},{"flag":"--exclude-tables","kind":"text","label":"Exclude tables","hint":"Comma-separated tables to leave out (same syntax as --tables)","adv":true}],
"run-all vsam":[{"flag":"--workers","kind":"int","label":"Workers","hint":"Parallel workers (default: 4)","adv":false,"default":4},{"flag":"--force-truncate","kind":"flag","label":"Force truncate","hint":"Pass --force-truncate to the VSAM load step","adv":false},{"flag":"--agile-mode","kind":"choice","label":"AGILETIC mode","hint":"AGILETIC source company only. cpy (default): handled like every other company (columns, key and types from the copybook; a file with no copybook follows the normal no-copybook path). infer: the …","adv":false,"choices":["cpy","infer"]},{"flag":"--skip-load-obj","kind":"flag","label":"Skip keys (load-obj)","hint":"VSAM: skip Step 06 (primary keys): every VSAM table is loaded keyless","adv":false},{"flag":"--tbl-col","kind":"choice","label":"Column names from","hint":"VSAM table column names: S3 file headers (default) or copybook column names","adv":false,"choices":["headers","copybook"]},{"flag":"--rows","kind":"rows","label":"Rows per file","hint":"Rows per file for the VSAM type gate (Step 03): a number or 'all'","adv":false},{"flag":"--tables","kind":"text","label":"Tables","hint":"Comma-separated tables: SCHEMA.TABLE or TABLE (case-insensitive)","adv":false},{"flag":"--schemas","kind":"text","label":"Schemas","hint":"Comma-separated schemas / owners (case-insensitive)","adv":false},{"flag":"--company","kind":"text","label":"Company","hint":"Comma-separated company tokens","adv":false},{"flag":"--dry-run","kind":"flag","label":"Dry run (write nothing)","hint":"Print what would be touched; write nothing","adv":false},{"flag":"--exclude-tables","kind":"text","label":"Exclude tables","hint":"Comma-separated tables to leave out (same syntax as --tables)","adv":true}],
"run-all all":[{"flag":"--workers","kind":"int","label":"Workers","hint":"Parallel workers (default: 4)","adv":false,"default":4},{"flag":"--force-truncate","kind":"flag","label":"Force truncate","hint":"Pass --force-truncate to the VSAM load step","adv":false},{"flag":"--agile-mode","kind":"choice","label":"AGILETIC mode","hint":"AGILETIC source company only. cpy (default): handled like every other company (columns, key and types from the copybook; a file with no copybook follows the normal no-copybook path). infer: the …","adv":false,"choices":["cpy","infer"]},{"flag":"--skip-load-obj","kind":"flag","label":"Skip keys (load-obj)","hint":"VSAM: skip Step 06 (primary keys): every VSAM table is loaded keyless","adv":false},{"flag":"--tbl-col","kind":"choice","label":"Column names from","hint":"VSAM table column names: S3 file headers (default) or copybook column names","adv":false,"choices":["headers","copybook"]},{"flag":"--rows","kind":"rows","label":"Rows per file","hint":"Rows per file for the VSAM type gate (Step 03): a number or 'all'","adv":false},{"flag":"--tables","kind":"text","label":"Tables","hint":"Comma-separated tables: SCHEMA.TABLE or TABLE (case-insensitive)","adv":false},{"flag":"--schemas","kind":"text","label":"Schemas","hint":"Comma-separated schemas / owners (case-insensitive)","adv":false},{"flag":"--company","kind":"text","label":"Company","hint":"Comma-separated company tokens","adv":false},{"flag":"--dry-run","kind":"flag","label":"Dry run (write nothing)","hint":"Print what would be touched; write nothing","adv":false},{"flag":"--exclude-tables","kind":"text","label":"Exclude tables","hint":"Comma-separated tables to leave out (same syntax as --tables)","adv":true}],
"layers migrate":[{"flag":"--layer","kind":"choice","choices":["bronze","silver","gold","diamond"],"label":"Layer","hint":"Layer whose sweep_ctl schema is migrated","adv":false},{"flag":"--all-layers","kind":"flag","label":"Every layer","hint":"Migrate every layer, in chain order","adv":false},{"flag":"--dry-run","kind":"flag","label":"Dry run (show pending)","hint":"Show the pending migrations; change nothing","adv":false}],
"layers init-manifests":[{"flag":"--force","kind":"flag","label":"Replace existing manifests","hint":"Replace existing manifests (a .bak is kept); without it existing manifests are kept","adv":false}],
"layers scan-models":[{"flag":"--models-dir","kind":"text","label":"Models folder","hint":"Folder with the data-model Python scripts (default data_models/; they are only read)","adv":false}],
"layers accept-drafts":[{"flag":"--layers","kind":"text","label":"Layers","hint":"Comma-separated layers (default: silver, gold, diamond)","adv":false},{"flag":"--dry-run","kind":"flag","label":"Dry run (write nothing)","hint":"Print what would be added / changed; write nothing","adv":false}],
"layers sync-manifests":[{"flag":"--layer","kind":"choice","choices":["bronze","silver","gold","diamond"],"label":"Layer","hint":"One layer","adv":false},{"flag":"--all-layers","kind":"flag","label":"Every layer","hint":"Check every layer","adv":false}],
"layers schema-obj":[{"flag":"--layer","kind":"choice","choices":["bronze","silver","gold","diamond"],"label":"Layer","hint":"Medallion layer to work on: bronze, silver, gold or diamond (required for steps that touch a database)","adv":false},{"flag":"--objects","kind":"text","label":"Objects","hint":"Comma-separated schema.name list (default: all of manifest/<layer>_objects.csv)","adv":false},{"flag":"--dry-run","kind":"flag","label":"Dry run (trial creation)","hint":"Eligibility analysis + a trial creation in a transaction that is rolled back","adv":false}],
"layers cleanup-stage":[{"flag":"--layer","kind":"choice","choices":["bronze","silver","gold","diamond"],"label":"Layer","hint":"Medallion layer to work on: bronze, silver, gold or diamond (required for steps that touch a database)","adv":false},{"flag":"--all-layers","kind":"flag","label":"Every layer","hint":"Clean the staging tables of every layer","adv":false},{"flag":"--dry-run","kind":"flag","label":"Dry run (list only)","hint":"List the tables and their sizes; drop nothing","adv":false},{"flag":"--lock-timeout","kind":"text","label":"Lock timeout","hint":"Per table: give up on a table that cannot be locked in this time (reported, skipped). Default 2s","adv":false}],
"layers reset-table":[{"flag":"--tables","kind":"text","label":"Table","hint":"ONE table as schema.table (several at once: command line)","adv":false},{"flag":"--layers","kind":"text","label":"Layers to reset","hint":"bronze, silver, gold (comma-separated; default bronze). Diamond can only be reset from the command line","adv":false},{"flag":"--reload","kind":"flag","label":"Reload after the reset","hint":"Load the files of the file map into bronze; run inventory first to pick up a new snapshot","adv":false},{"flag":"--dry-run","kind":"flag","label":"Dry run (show what would go)","hint":"Show the rows and control entries that would be removed; change nothing","adv":false}]}}
''')
_LIST = re.compile(r"^[A-Za-z0-9_.,*-]{1,2000}$")
_NAME = re.compile(r"^[A-Za-z0-9_.-]{1,120}$")
_TEXT = re.compile(r"^[A-Za-z0-9_.,*:/@=+~#%-]{1,2000}$")
_NUM = re.compile(r"^\d{1,9}$")
_FLOAT = re.compile(r"^\d{1,9}(\.\d{1,4})?$")


class ActionError(ValueError):
    pass


def _a_layer(v, field="layer"):
    names = layer_names()
    if v not in names:
        raise ActionError(f"{field}: must be one of {', '.join(names)}")
    return v


def _list(v, field):
    if v in (None, ""):
        return None
    if not isinstance(v, str) or not _LIST.match(v):
        raise ActionError(f"{field}: letters, digits, _ . , * - only")
    return v


def _workers(v):
    if v in (None, ""):
        return None
    try:
        n = int(v)
    except (TypeError, ValueError):
        raise ActionError("workers: integer 1-64")
    if not 1 <= n <= 64:
        raise ActionError("workers: integer 1-64")
    return str(n)


def _opt(argv, p, key, flag, kind="flag"):
    v = p.get(key)
    if kind == "flag":
        if v is True:
            argv.append(flag)
    elif kind == "list":
        v = _list(v, key)
        if v:
            argv += [flag, v]
    elif kind == "workers":
        v = _workers(v)
        if v:
            argv += [flag, v]
    elif kind == "choice":
        if v:
            if v not in ("auto", "cluster", "temp"):
                raise ActionError(f"{key}: auto|cluster|temp")
            argv += [flag, v]

# One-line description of each step, shown below the step cards on the Pipelines page.
FLAG_SPEC["help"] = {
    "oracle extract": "Reads the master Oracle SQL dump and extracts the table metadata (columns, types, keys).",
    "oracle inventory": "Finds the data files in S3, maps them to tables and lists them by size. The load itself runs parent tables first, then the files of a table in filename order.",
    "oracle gate": "Pre-flight check: samples rows from the files to confirm they fit the column types.",
    "oracle gen-ddl": "Generates the table and partition DDL for the layer.",
    "oracle apply-ddl": "Creates the tables in PostgreSQL from that DDL.",
    "oracle load-data": "Streams the S3 files into the tables.",
    "oracle load-obj": "After the load, adds keys, checks, indexes, foreign keys and triggers, then the views and sequences of the Oracle dump. Functions, procedures and materialized views are not translated: the end of the log says how many.",
    "oracle validate": "Reconciles the loaded data with the source and writes the audit report.",
    "vsam extract": "Reads the copybooks and extracts the fields, types and keys.",
    "vsam inventory": "Finds the files in S3 and maps each source file to its target table.",
    "vsam type-gate": "Checks primary key uniqueness and detects columns and types from the data.",
    "vsam gen-ddl": "Generates the table DDL, including the planned primary keys.",
    "vsam apply-ddl": "Creates the tables in PostgreSQL, without keys.",
    "vsam load-obj": "Adds the primary keys from the copybooks and the override sheet. A table whose key is not applied stays keyless.",
    "vsam load-data": "Streams the S3 files into the tables, updating rows by key. A table with no key is replaced by the new snapshot.",
    "vsam validate": "Checks row counts, columns, types and keys against the source and writes the audit report.",
    "layers migrate": "Creates or updates the control tables (sweep_ctl) in a layer's database. Safe to run again.",
    "layers init-manifests": "Drafts the table list of each layer (manifest/<layer>_tables.csv) from the inventory. The first chain does this by itself when there are no lists: run it before only if you want to review the lists or leave tables out (enabled=false). Existing lists are kept unless you choose to replace them.",
    "layers scan-models": "Reads the data model scripts and drafts the silver VSAM table list and the model output tables for your review.",
    "layers accept-drafts": "Adds the drafts of init-manifests and scan-models to the table lists, keeping a .bak copy: the VSAM tables the data models read and the tables they write. Needed after init-manifests, not when the first chain creates the lists.",
    "layers sync-manifests": "Finds partitions and objects that exist in the database but are missing from the lists, and writes them to separate files for review. It does not edit the lists.",
    "layers schema-obj": "Repair tool: creates the views and sequences of the Oracle dump in ONE layer. Normally you do not need it: Oracle step 7 (load-obj) creates them in bronze, the day 1 copy takes them to the other layers, and every chain creates what is new or missing. Use it when (1) one view is missing, failed or was corrected and you do not want to wait for the next chain, (2) an FE file dropped a view and you want it back, or (3) you build a layer by hand. For (1) and (2) put schema.name into Objects. It never touches tables or rows.",
    "layers cleanup-stage": "Drops leftover staging tables after a failed or stopped load or promote, and reports the space freed.",
    "layers reset-table": "Empties one table and removes its load, reject, delta and promote entries, so the next load starts from scratch. Tables that other tables reference are refused.",
}


DB_STEPS = ("gen-ddl", "apply-ddl", "load-data", "load-obj", "validate")      # the Oracle / VSAM steps that work on a layer: always bronze


def build_flags(key, values, a):
    """Validates `values` ({flag: value}) against FLAG_SPEC['fields'][key] and appends the flags to argv list `a`. Unknown flags are refused."""
    spec = {f["flag"]: f for f in FLAG_SPEC["fields"][key]}
    if not isinstance(values, dict):
        raise ActionError("values: object expected")
    if "--layer" in values and (key.startswith("run-all ") or key.split()[1] in DB_STEPS):      # typed in an edited command, or from an older page
        if values["--layer"] not in ("", None, "bronze"):
            raise ActionError("the Oracle and VSAM steps always work on bronze; the later layers are filled by promote")
        values = {k: v for k, v in values.items() if k != "--layer"}
    bad = [k for k in values if k not in spec]
    if bad:
        raise ActionError(f"not valid for '{key}': {', '.join(sorted(map(str, bad)))}")
    if "--layer" in spec and (values.get("--layer") or not values.get("--all-layers")):       # --all-layers (sync-manifests, cleanup-stage) replaces --layer
        _a_layer(values.get("--layer"))
    for flag, f in spec.items():
        v = values.get(flag)
        if v in (None, "", False):
            continue
        k = f["kind"]
        if k == "flag":
            if v is not True:
                raise ActionError(f"{flag}: true/false")
            a.append(flag)
            continue
        v = str(v).strip()
        if k == "choice":
            choices = layer_names() if flag == "--layer" else f["choices"]
            if v not in choices:
                raise ActionError(f"{flag}: one of {', '.join(choices)}")
        elif k == "int":
            if not _NUM.match(v) or (flag == "--workers" and not 1 <= int(v) <= 64):
                raise ActionError(f"{flag}: whole number" + (" 1-64" if flag == "--workers" else ""))
        elif k == "float":
            if not _FLOAT.match(v):
                raise ActionError(f"{flag}: number")
        elif k == "rows":
            if not (_NUM.match(v) or v.lower() == "all"):
                raise ActionError(f"{flag}: a number or 'all'")
        else:
            v = re.sub(r"\s*,\s*", ",", v)
            if not _TEXT.match(v) or v.startswith("-"):
                raise ActionError(f"{flag}: letters, digits and _ . , * : / @ = + ~ # % - only (not starting with -)")
        a += [flag, v]
    return a


def _head(track, step):
    """The words a step's command starts with: 'layers migrate' is the top-level 'sweep.py migrate'."""
    return ["migrate"] if (track, step) == ("layers", "migrate") else [track, step]


def parse_command(text, track, step):
    """Turns an edited command line ('python3 sweep.py oracle load-data --layer silver --tables a.b') into {flag: value} of THAT step.
    No shell is involved: the text is only split into words, every flag is looked up in FLAG_SPEC and its value validated by build_flags()."""
    text = str(text or "")
    if len(text) > 4000:
        raise ActionError("command too long")
    try:
        tok = shlex.split(text)
    except ValueError as e:
        raise ActionError(f"command: {e}")
    while tok and tok[0] in ("python3", "python", "sweep.py", "./sweep.py"):
        tok.pop(0)
    head = _head(track, step)
    if tok[:len(head)] != head:
        raise ActionError(f"the command must start with: python3 sweep.py {' '.join(head)}")
    spec = {f["flag"]: f for f in FLAG_SPEC["fields"][f"{track} {step}"]}
    vals, rest, i = {}, tok[len(head):], 0
    while i < len(rest):
        t = rest[i]
        flag, eq, val = t.partition("=")
        if not flag.startswith("--") or flag not in spec and not (flag == "--layer" and step in DB_STEPS):
            raise ActionError(f"not a flag of '{track} {step}': {t}")
        if flag in spec and spec[flag]["kind"] == "flag":
            if eq:
                raise ActionError(f"{flag} takes no value")
            vals[flag] = True
        else:
            if not eq:
                i += 1
                if i >= len(rest):
                    raise ActionError(f"{flag} needs a value")
                val = rest[i]
            vals[flag] = val
        i += 1
    return vals


_ONE_TABLE = re.compile(r"^[A-Za-z0-9_$]{1,63}\.[A-Za-z0-9_$]{1,63}$")


def check_reset(vals):
    """reset-table from the UI: one table, never diamond (command line only)."""
    if not _ONE_TABLE.match(str(vals.get("--tables") or "").strip()):
        raise ActionError("--tables: one table as schema.table (several at once: command line)")
    _reset_layers(vals)


def _reset_layers(vals):
    names = [x.strip() for x in str(vals.get("--layers") or "bronze").split(",") if x.strip()]
    if any(n not in layer_names() for n in names):
        raise ActionError(f"--layers: {', '.join(LAYERS[:-1])}")
    final = [n for n in names if n not in LAYERS[:-1]]
    if final:
        raise ActionError(f"{', '.join(final)} can only be reset from the command line (python3 sweep.py layers reset-table)")


_DATA_JOB = re.compile(r"load|promote|chain|run.?all|models|reset|copy|purge", re.I)


def busy_jobs():
    """Running jobs that may write tables: a reset waits for them."""
    return [str(j.get("name")) for j in jobs() if j.get("alive") and _DATA_JOB.search(str(j.get("name")))]


def build(kind, p):
    """Returns (argv_after_sweep_py, writes the live layer, mutating, label). Raises ActionError."""
    p = p or {}
    a, live, mut = [], False, True
    if kind == "command":
        track, step = p.get("track"), p.get("step")
        if f"{track} {step}" not in FLAG_SPEC["fields"]:
            raise ActionError("track/step not allowed")
        return build("step", {"track": track, "step": step, "values": parse_command(p.get("text"), track, step)})
    if kind == "step":
        track, step, vals = p.get("track"), p.get("step"), p.get("values") or {}
        key = f"{track} {step}"
        if key not in FLAG_SPEC["fields"]:
            raise ActionError("track/step not allowed")
        a = build_flags(key, vals, _head(track, step))
        if key == "layers reset-table":
            check_reset(vals)
        # the typed confirmation is only for promoting data into diamond (promote / chain), not for pipeline steps or layer commands
        mut = not vals.get("--dry-run")
        label = f"{track} {step}" + (f" --layer {vals['--layer']}" if vals.get("--layer") else "")
    elif kind == "run_all":
        track, vals = p.get("track"), p.get("values") or {}
        if track not in ("oracle", "vsam", "all"):
            raise ActionError("track: oracle|vsam|all")
        a = build_flags(f"run-all {track}", vals, ["run-all", "--track", track])
        mut = not vals.get("--dry-run")
        label = f"run-all {track}"
    elif kind == "load_rejects":                    # Deltas & Rejects > Rejects
        track, table = p.get("track"), str(p.get("table") or "")
        if track not in ("oracle", "vsam"):
            raise ActionError("track: oracle|vsam")
        if not _ONE_TABLE.match(table):
            raise ActionError("table: one table as schema.table")
        a = [track, "load-rejects", "--layer", "bronze", "--tables", table]
        _opt(a, p, "reason", "--reason", "list")
        _opt(a, p, "dry_run", "--dry-run", "flag")
        mut = not p.get("dry_run")
        label = f"{track} load-rejects {table}"
    elif kind == "table_objects":                   # Table Explorer > Keys & objects: what a layer misses for ONE table; no row is changed
        track, table, stage = p.get("track"), str(p.get("table") or ""), p.get("stage") or ""
        if track not in ("oracle", "vsam"):
            raise ActionError("track: oracle|vsam")
        if not _ONE_TABLE.match(table):
            raise ActionError("table: one table as schema.table")
        a = [track, "load-obj", "--layer", _a_layer(p.get("layer"))]
        if stage:
            if track != "oracle" or stage not in set(_LOAD_STAGE.values()):
                raise ActionError("stage not allowed")
            a += ["--stage", stage]
        a += ["--tables", table]
        _opt(a, p, "dry_run", "--dry-run", "flag")
        mut = not p.get("dry_run")
        label = f"{track} load-obj {table} --layer {p.get('layer')}"
    elif kind == "promote":
        frm, to = _a_layer(p.get("from"), "from"), _a_layer(p.get("to"), "to")
        extra = to in extra_names()
        if (frm != "gold") if extra else (frm, to) not in zip(LAYERS, LAYERS[1:]):
            raise ActionError("promote moves ONE hop: to must be the layer after from (extra layers are filled from gold)")
        a = ["promote", "--from", frm, "--to", to]
        live = extra or to == "diamond"
        for k, f, t in (("tables", "--tables", "list"), ("schemas", "--schemas", "list"), ("workers", "--workers", "workers"),
                        ("dry_run", "--dry-run", "flag"), ("full", "--full", "flag"),
                        ("staging", "--staging", "choice")):
            _opt(a, p, k, f, t)
        mut = not p.get("dry_run")
        label = f"promote {frm}->{to}"
    elif kind == "reset":                           # Table Explorer: one table, and the tables that point to it when they are reset together
        names = [p.get("table")] + list(p.get("linked") or [])
        layers = p.get("layers") or []
        if len(names) > 50 or len(set(map(str, names))) != len(names) or not all(isinstance(x, str) and _ONE_TABLE.match(x) for x in names):
            raise ActionError("table: schema.table")
        if not isinstance(layers, list) or not layers or not all(isinstance(x, str) for x in layers):
            raise ActionError("layers: choose at least one")
        _reset_layers({"--layers": ",".join(layers)})
        if p.get("reload") and "bronze" not in layers:
            raise ActionError("the files are loaded into bronze: bronze must be one of the layers")
        a = ["layers", "reset-table", "--tables", ",".join(names), "--layers", ",".join(x for x in LAYERS if x in layers)]
        _opt(a, p, "reload", "--reload", "flag")
        _opt(a, p, "dry_run", "--dry-run", "flag")
        mut, label = not p.get("dry_run"), f"layers reset-table {names[0]}"
    elif kind == "purge":                           # stored deltas only, never a table: no typed confirmation
        a = ["promote", "--purge"]
        layer = p.get("layer") or ""
        if layer:
            if layer not in LAYERS[:-1]:
                raise ActionError(f"layer: {', '.join(LAYERS[:-1])}")
            a += ["--layer", layer]
        _opt(a, p, "dry_run", "--dry-run", "flag")
        mut, label = not p.get("dry_run"), f"purge deltas {layer or 'all layers'}"
    elif kind == "chain":
        until = p.get("until", "gold")
        if until not in ("bronze", "silver", "models", "gold", "diamond"):
            raise ActionError("until: bronze|silver|models|gold|diamond")
        a = ["chain", "--until", until]
        live = until == "diamond"
        for k, f, t in (("skip_models", "--skip-models", "flag"), ("skip_load", "--skip-load", "flag"), ("dry_run", "--dry-run", "flag"),
                        ("workers", "--workers", "workers"), ("tables", "--tables", "list"), ("schemas", "--schemas", "list"),
                        ("models", "--models", "list"), ("staging", "--staging", "choice")):
            _opt(a, p, k, f, t)
        mut = not p.get("dry_run")
        label = f"chain --until {until}"
    elif kind == "fe":
        op = p.get("op")
        if op not in ("status", "check", "apply"):
            raise ActionError("op: status|check|apply")
        a = ["fe-ddl", op]
        if p.get("layer"):
            a += ["--layer", _a_layer(p["layer"])]
        name = p.get("file")
        if name and op == "apply":
            if name not in _fe_names():
                raise ActionError("file: not an FE file")
            a += ["--file", name]
            _opt(a, p, "again", "--again", "flag")
        if op == "apply":
            _opt(a, p, "dry_run", "--dry-run", "flag")
        mut = op == "apply" and p.get("dry_run") is not True
        # files that may change rows, into the live database or an extra layer: the same typed confirmation as promoting data
        live = mut and p.get("layer") in {"diamond", *extra_names()} and _fe_data_due(p["layer"], name)
        label = "fe-ddl " + op
    elif kind == "models":
        op = p.get("op", "run")
        if op == "status":
            a, mut = ["models", "status"], False
        elif op == "run":
            a = ["models", "run"]
            for k, f, t in (("models", "--models", "list"), ("with_deps", "--with-deps", "flag"), ("full", "--full", "flag"),
                            ("force", "--force", "flag"), ("dry_run", "--dry-run", "flag"), ("workers", "--workers", "workers")):
                _opt(a, p, k, f, t)
            mut = not p.get("dry_run")
        else:
            raise ActionError("op: run|status")
        label = "models " + op
    elif kind == "validate":
        a = ["validate", "--layer", _a_layer(p.get("layer"))]
        _opt(a, p, "tables", "--tables", "list")
        _opt(a, p, "exact", "--exact", "flag")
        mut, label = False, f"validate {p.get('layer')}"
    elif kind == "reconcile":
        frm, to = _a_layer(p.get("from"), "from"), _a_layer(p.get("to"), "to")
        a = ["layers", "reconcile", "--from", frm, "--to", to]
        _opt(a, p, "tables", "--tables", "list")
        _opt(a, p, "exact", "--exact", "flag")
        mut, label = False, f"reconcile {frm}->{to}"
    elif kind == "check":
        a, mut, label = ["check"], False, "check"
    elif kind == "copy":                            # Promote & Purge: the arrow to an empty main layer, and Extra layers
        frm, to = _copy_pair(p)
        a = ["layers", "copy", "--from", frm, "--to", to]
        _opt(a, p, "workers", "--workers", "workers")
        if to in LAYERS and p.get("replace"):
            raise ActionError(f"{to} is only copied when it is empty; replacing it is done in a terminal")
        _opt(a, p, "replace", "--replace", "flag")
        _opt(a, p, "dry_run", "--dry-run", "flag")
        mut = not p.get("dry_run")
        live = to == LAYERS[-1] and mut
        label = f"copy {frm}->{to}"
    else:
        raise ActionError("unknown action")
    return a, live, mut, label


def _copy_pair(p):
    frm, to = p.get("from"), p.get("to")
    if (frm, to) in zip(LAYERS, LAYERS[1:]):                   # a main layer gets a copy of the layer before it, when it is empty (sweep_copy checks that)
        return frm, to
    if frm not in LAYERS[-2:]:
        raise ActionError(f"from: {' or '.join(LAYERS[-2:])}")
    if to not in extra_names():
        raise ActionError("to: must be an extra layer, or the main layer after the source")
    return frm, to


def stop_args(name=None, kill_db=False):
    a = ["stop"]
    if name:
        if not _NAME.match(name):
            raise ActionError("job name not allowed")
        a += ["--name", name]
    if kill_db:
        a.append("--kill-db")
    return a


def _cap(word):
    return "".join(p[:1].upper() + p[1:] for p in re.split(r"[-_ ]+", str(word or "")) if p)


def job_name(kind, p, after, now=None):
    """Clean job name, e.g. ORACLE_04_Genddl_Bronze_1797860301 (track, step number in its track, step, layer, epoch seconds)."""
    p, ts, parts = p or {}, int(now or time.time()), []
    vals = p.get("values") or {}
    layer = vals.get("--layer") or ""
    if kind in ("step", "command"):
        track, step = p.get("track"), p.get("step")
        steps = FLAG_SPEC["steps"].get(track, [])
        n = steps.index(step) + 1 if step in steps else 0
        parts = ["LAYERS", _cap(step)] if track == "layers" else [str(track).upper(), f"{n:02d}", str(step).replace("-", "").capitalize()]      # LAYERS_AcceptDrafts, ORACLE_04_Genddl
        if kind == "command":
            layer = after[after.index("--layer") + 1] if "--layer" in after else ""
        if "--all-layers" in after:
            layer = "all-layers"
        if track != "layers":
            layer = "bronze" if step in DB_STEPS else ""
        if layer and (track != "layers" or any(f["flag"] == "--layer" for f in FLAG_SPEC["fields"].get(f"{track} {step}", []))):
            parts.append(_cap(layer))
    elif kind == "load_rejects":
        parts = [str(p.get("track")).upper(), "LoadRejects", "Bronze"]
    elif kind == "run_all":
        parts = [str(p.get("track")).upper(), "RunAll", "Bronze"]
    elif kind == "promote":
        parts = ["PROMOTE", _cap(p.get("from")), _cap(p.get("to"))]
    elif kind == "reset":
        parts = ["LAYERS", "ResetTable"] + [_cap(x) for x in LAYERS if x in p.get("layers", [])]
    elif kind == "purge":
        parts = ["PURGE", _cap(p.get("layer") or "all")]
    elif kind == "copy":
        parts = ["COPY", _cap(p.get("from")), _cap(p.get("to"))]
    elif kind == "chain":
        parts = ["CHAIN", _cap(p.get("until", "gold"))]
    elif kind == "fe":
        parts = ["FE", _cap(p.get("op"))] + ([_cap(p.get("layer"))] if p.get("layer") else [])
    elif kind == "models":
        parts = ["MODELS", _cap(p.get("op", "run"))]
    else:
        parts = [re.sub(r"[^A-Za-z0-9]", "", str(kind).upper()) or "JOB"] + [_cap(a) for a in after[1:2] if re.match(r"^[a-z_-]+$", a)]
    name = re.sub(r"[^A-Za-z0-9_]", "", "_".join(parts))
    return f"{name}_{ts}"[:80]


def _fe_names():
    if STATE["demo"]:
        return {f["file"] for f in demo_fe()["files"]}
    from engine.evolution.sweep_fe_ddl import FE_DIR, FILE_RE
    return {p.name for p in Path(FE_DIR).glob("*.sql") if FILE_RE.match(p.name) and "," not in p.name}


def _fe_data_due(layer, name=None):
    """True when an FE file that runs in `layer` (the one with this name, or all that wait) inserts or changes rows."""
    d = demo_fe() if STATE["demo"] else fe()
    return any(f["file"] in d["data"] and (f["file"] == name if name else f.get(layer) not in ("APPLIED", "not set up")) for f in d["files"])


def argv(after):
    return [sys.executable, "sweep.py"] + after


# =====================================================================================================================
# Live data (read-only): jobs, logs, sweep_ctl of each layer, FE files, models
# =====================================================================================================================
_IDENT = re.compile(r"^[A-Za-z0-9_$]{1,63}$")


def _lit(v):
    return "'" + str(v).replace("'", "''") + "'"


def _layers():
    return load_layers()


def _find_layer(name):
    for ly in _layers():
        if ly.name == name:
            return ly
    raise ValueError(f"unknown layer {name!r}")


NOT_SET_UP = "not set up yet: the control tables of SWEEP are missing in this database"
NOT_FILLED = "not filled yet: Promote & Purge > Extra layers > Copy layer"


def _query(layer_name, sql, options=None, timeout=None):
    """Rows of a SELECT in the database of a layer (text values). The settings are collected under DB_LOCK, the query itself runs without it."""
    ly = _find_layer(layer_name)
    with DB_LOCK, use_layer(ly):
        if not has_db_auth():
            raise RuntimeError(AUTH_HELP)
        args, env = psql_base_args(ly.database), psql_env(options=options)
    copy_sql = "COPY (\n" + sql.strip().rstrip(";") + "\n) TO STDOUT WITH (FORMAT csv, HEADER true)"
    with DB_SLOTS:
        try:
            res = run_subprocess_checked(args + ["-v", "ON_ERROR_STOP=1", "-c", copy_sql], env=env, what="psql query", **({"timeout": timeout} if timeout else {}))
        except RuntimeError as e:
            if ly.extra and re.search(r'(relation|schema) "[^"]*" does not exist', str(e)):
                raise RuntimeError(NOT_FILLED) from None
            if re.search(r'relation "sweep_\w+\.\w+" does not exist|schema "sweep_\w+" does not exist', str(e)):
                raise RuntimeError(NOT_SET_UP) from None
            raise
    return list(csv.DictReader(io.StringIO(res.stdout, newline="")))


def q(layer_name, sql):
    return _query(layer_name, sql)


def _par(*jobs):
    """Runs the functions at the same time; returns their results in order (the first error is raised)."""
    if not jobs:
        return []
    with ThreadPoolExecutor(len(jobs)) as ex:
        return [f.result() for f in [ex.submit(j) for j in jobs]]


def _safe(fn, *a, **k):
    try:
        return fn(*a, **k)
    except Exception as e:      # noqa: BLE001 - the UI shows the message instead of a 500
        return {"error": str(e)[:400]}


def _int(v):
    try:
        return int(float(v))
    except (TypeError, ValueError):
        return 0


# ---------------------------------------------------------------- jobs / logs
def jobs():
    from engine.monitor.sweep_jobs import _load_jobs_registry, list_jobs
    out = sorted(list_jobs(), key=lambda j: j.get("started_at", ""), reverse=True)
    reg = _safe(_load_jobs_registry)
    for j in out:                                              # what was started, as a person would type it
        text = str((reg.get(j["name"]) or {}).get("command") or "") if isinstance(reg.get(j["name"]), dict) else ""
        j["command"] = "python3 sweep.py" + text.split("sweep.py", 1)[1] if "sweep.py" in text else text
    return out


_RUNALL_MOD = re.compile(r"=== EXECUTING: .*?-m track_(oracle|vsam)\.(?:oracle|vsam)_0(\d)_")


def _job_state(info):
    if info.get("alive"):
        return "running"
    code, status = info.get("exit_code"), str(info.get("status") or "").upper()
    if status == "STOPPED":
        return "stopped"
    if code not in (None, 0) or status in ("ERRORED", "FAILED"):
        return "failed"
    return "done"


def _job_marks(j, track, layer):
    """(dry run, {step: state}) of one job for a Pipelines tab. A run-all job marks every step it has started: earlier ones done, the last one with
    the job's own state. `layer` (a command without --layer worked on bronze) is ignored for steps that touch no database and on the LAYERS tab."""
    tok = str(j.get("command") or "").split()
    k = next((i for i, t in enumerate(tok) if t.endswith("sweep.py")), None)
    if k is None:
        return False, {}
    steps, tok = FLAG_SPEC["steps"][track], tok[k + 1:]
    lay = tok[tok.index("--layer") + 1] if "--layer" in tok[:-1] else "bronze"
    dry, state, marks = "--dry-run" in tok, _job_state(j), {}
    if track == "layers":
        s = "migrate" if tok[:1] == ["migrate"] else tok[1] if len(tok) > 1 and tok[0] == "layers" else ""
        return dry, {s: state} if s in steps else {}
    if "run-all" in tok:
        tr = tok[tok.index("--track") + 1] if "--track" in tok[:-1] else tok[0]
        if tr not in (track, "all") or lay != layer:
            return dry, {}
        found = _runall_steps(j.get("log_file"))
        names_ = [steps[n - 1] for t, n in found if t == track and 0 < n <= len(steps)]
        for s in names_[:-1]:
            marks[s] = "done"
        if names_:
            marks[names_[-1]] = state if found[-1][0] == track else "done"
    elif len(tok) > 1 and tok[0] == track:
        s = {"type-gate": "type-gate", "gate": "type-gate" if track == "vsam" else "gate"}.get(tok[1], tok[1])
        if s in steps and (lay == layer or s not in DB_STEPS):
            marks[s] = state
    return dry, marks


def _newest_first(job_list):
    return sorted(job_list, key=lambda x: x.get("started_at") or "", reverse=True)


def step_states(job_list, track, layer):
    """{step: {state, job, at}} for the Pipelines page, from the newest job of each step (dry runs are only shown while they run)."""
    out = {}
    for j in _newest_first(job_list):
        dry, marks = _job_marks(j, track, layer)
        for s, st in marks.items():
            if not dry or st == "running":
                out.setdefault(s, {"state": st, "job": j.get("name"), "at": j.get("ended_at") or j.get("started_at")})
    return out


def _job_layers(j):
    tok = str(j.get("command") or "").split()
    if "--all-layers" in tok:
        return ["all layers"]
    val = next((tok[tok.index(f) + 1] for f in ("--layer", "--layers") if f in tok[:-1]), "")
    return [x for x in val.split(",") if x]


def _counters_file():
    from engine.monitor.sweep_jobs import JOBS_METADATA_FILE
    return Path(JOBS_METADATA_FILE).with_name(".sweep_run_counters.json")


_DEMO_COUNTERS = {"since": ""}


def counters_since():
    """Server time of the last 'Reset counters' ('' = never): only runs started later are counted."""
    if STATE["demo"]:
        return _DEMO_COUNTERS["since"]
    try:
        return str(json.loads(_counters_file().read_text(encoding="utf-8")).get("since") or "")
    except (OSError, ValueError, AttributeError):
        return ""


def reset_counters(who):
    """Starts every run counter again (all tabs, all layers). Jobs, logs and step states are not touched."""
    now = datetime.now().isoformat()
    if STATE["demo"]:
        _DEMO_COUNTERS["since"] = now
    else:
        path = _counters_file()
        tmp = path.with_name(path.name + ".tmp")
        try:
            tmp.write_text(json.dumps({"since": now, "by": getattr(who, "user", "") or str(who)}) + "\n", encoding="utf-8")
            os.replace(tmp, path)
        except OSError as e:
            raise HttpError(500, f"cannot write {path.name}: {e.strerror or e}")
    audit(who, "reset run counters")
    return {"reset": True, "since": now}


def step_runs(job_list, track, layer, since=""):
    """{step: {n, done, failed, stopped, running, dry, at, jobs, layers}}: how often each step ran. Dry runs are counted apart (n leaves them out);
    jobs = names of the counted runs, newest first; layers = runs per layer (LAYERS tab only, where n covers every layer).
    since = time of the last reset: jobs that started before it are left out."""
    out = {}
    for j in _newest_first(job_list):
        if since and (j.get("started_at") or "") <= since:
            continue
        dry, marks = _job_marks(j, track, layer)
        for s, st in marks.items():
            r = out.setdefault(s, {"n": 0, "done": 0, "failed": 0, "stopped": 0, "running": 0, "dry": 0, "at": "", "jobs": [], "layers": {}, "counted_since": since})
            if dry:
                r["dry"] += 1
                continue
            r["n"] += 1
            r[st] += 1
            r["at"] = r["at"] or j.get("started_at") or ""
            r["jobs"].append(j.get("name"))
            for x in _job_layers(j) if track == "layers" else ():
                r["layers"][x] = r["layers"].get(x, 0) + 1
    return out


def _steps_answer(job_list, track, layer, since=""):
    """What /api/steps returns: the state of each step (not on the LAYERS tab) and its run counter."""
    out = {} if track == "layers" else step_states(job_list, track, layer)
    for s, r in step_runs(job_list, track, layer, since).items():
        out.setdefault(s, {})["runs"] = r
    return out


_RUNALL_SEEN = {}


def _runall_steps(path):
    """[(track, step number)] a run-all log has started; read again only when the file has changed (the page asks every 5 seconds)."""
    try:
        st = os.stat(path)
    except (OSError, TypeError):
        return []
    key = (st.st_size, st.st_mtime_ns)
    if _RUNALL_SEEN.get(path, (None,))[0] != key:
        _RUNALL_SEEN[path] = (key, [(t, int(n)) for t, n in _RUNALL_MOD.findall(_log_text(path))])
    return _RUNALL_SEEN[path][1]


def _log_text(path):
    try:
        with open(path, "r", encoding="utf-8", errors="replace") as f:
            return f.read()
    except (OSError, TypeError):
        return ""


def steps_status(track, layer):
    if track not in ("oracle", "vsam", "layers") or layer not in layer_names():
        raise HttpError(400, "track oracle|vsam|layers and a layer are required")
    from engine.monitor.sweep_jobs import list_jobs, _load_jobs_registry
    js = list_jobs()
    reg = _load_jobs_registry()
    for j in js:
        info = reg.get(j["name"]) or {}
        j["command"], j["exit_code"] = info.get("command", ""), info.get("exit_code")
    return _steps_answer(js, track, layer, counters_since())


def stop_info(p):
    """What is interrupted when a job is stopped, for the Stop window."""
    name = str(p.get("name") or "")
    j = next((x for x in (demo_jobs() if STATE["demo"] else jobs()) if x["name"] == name), None)
    if j is None:
        return {"error": "this job is not in the list any more"}
    return {"name": name, "alive": bool(j.get("alive")), **_stop_kind(j.get("command") or "", _demo_workers() if STATE["demo"] else _safe_list(_load_workers))}


def _load_workers():
    from engine.monitor.sweep_metrics import loading_workers
    return loading_workers()


def _stop_kind(command, workers):
    """{kind: load | promote | copy | read | other, files, batched}: files = files that are loaded now, batched = those whose finished batches stay in the table."""
    w = command.split("sweep.py", 1)[-1].split()
    if "--dry-run" in w or "validate" in w or "reconcile" in w or "check" in w:
        return {"kind": "read", "files": 0, "batched": 0}
    if "load-data" in w or "run-all" in w:
        tr = next((t for t in ("oracle", "vsam") if t in w), "")
        mine = [x for x in workers if tr in ("", x["track"].lower())]
        return {"kind": "load", "files": len(mine), "batched": sum(1 for x in mine if x["mode"] in ("delta", "insert") and x["done"])}
    return {"kind": "copy" if "copy" in w else "promote" if {"promote", "chain"} & set(w) else "other", "files": 0, "batched": 0}


# the numbers of the end-of-step summary (log_summary in the log of each step) that the Last run card shows: {step: {label in the log: label on the page}}
_RUN_NUMBERS = {
    "oracle extract": {"tables extracted": "Tables", "columns extracted": "Columns", "constraints extracted": "Keys and checks", "indexes extracted": "Indexes", "views extracted": "Views"},
    "oracle inventory": {"tables identified": "Tables", "files selected for load": "Files to load", "total volume to load (GB)": "GB to load", "files ignored / skipped": "Files left out"},
    "oracle gate": {"tables evaluated": "Tables", "tables passed (ready)": "Passed", "tables blocked (failed)": "Failed", "total findings": "Findings"},
    "oracle gen-ddl": {"schemas processed": "Schemas", "tables generated": "Tables", "partitioned tables": "Partitioned", "child partitions generated": "Partitions"},
    "oracle apply-ddl": {"ddl scripts executed": "Scripts", "tables deployed in postgres": "Tables", "declarative partitions": "Partitions"},
    "oracle load-data": {"- loaded": "Files loaded", "- failed": "Failed", "skipped (already loaded, unchanged)": "Loaded before", "loaded (inserted + updated)": "Rows loaded", "rejected (see Rejected_Rows sheet)": "Rows rejected"},
    "oracle load-obj": {"objects applied (created)": "Created", "objects skipped (exists)": "Already there", "objects failed": "Failed", "total objects evaluated": "Total"},
    "oracle validate": {"tables audited": "Tables right", "constraints audited": "Keys right", "row count parity": "Row counts right", "total discrepancies": "Differences"},
    "vsam extract": {"copybooks in inputs": "Copybooks", "fields extracted (excluding FILLER)": "Fields", "copybooks with keys": "With a key", "copybooks without keys": "Without a key", "copybooks that failed to parse": "Failed"},
    "vsam inventory": {"files mapped": "Files mapped", "files not mapped": "Not mapped", "tables to be loaded with data": "Tables", "total file size": "Size"},
    "vsam type-gate": {"files profiled": "Files", "files with PK": "With a key", "PK passed files": "Key passed", "PK failed files": "Key failed", "columns with type issues": "Type issues"},
    "vsam gen-ddl": {"schemas generated": "Schemas", "tables generated": "Tables", "PKs generated": "Keys"},
    "vsam apply-ddl": {"schemas applied": "Schemas", "tables applied": "Tables"},
    "vsam load-obj": {"keys created": "Created", "keys already in place": "Already there", "keys failed": "Failed", "tables with a planned key": "Planned"},
    "vsam load-data": {"loaded": "Files loaded", "failed": "Failed", "skipped": "Loaded before", "inserted": "Rows inserted", "updated": "Rows updated", "rejected": "Rows rejected"},
    "vsam validate": {"files reconciled": "Files", "files NOT loaded": "Not loaded", "missing columns": "Columns missing", "type mismatches": "Types that differ", "ledger mismatches": "Row counts wrong"},
}
_SUM_LINE = re.compile(r"^  \s*(\S.*?) \.{2,} (\S.*)$")
_STEP_START = re.compile(r"^=== EXECUTING: .*?-m track_(oracle|vsam)\.(?:oracle|vsam)_0(\d)_.*$", re.M)
RUN_TAIL = 3_000_000


def _run_text(path, track, no):
    """The end of a log, and of a run-all log only the part of one step (`no` = number of the module)."""
    try:
        with open(path, "rb") as f:
            f.seek(max(0, os.fstat(f.fileno()).st_size - RUN_TAIL))
            text = f.read().decode("utf-8", "replace")
    except (OSError, TypeError):
        return ""
    marks = list(_STEP_START.finditer(text))
    if not marks:
        return text
    mine = [i for i, m in enumerate(marks) if (m.group(1), int(m.group(2))) == (track, no)]
    if not mine:
        return ""
    i = mine[-1]
    return text[marks[i].end():marks[i + 1].start() if i + 1 < len(marks) else len(text)]


def run_numbers(text, key):
    """[[label, value]] of the last summary block in a step log."""
    want, got = _RUN_NUMBERS.get(key, {}), {}
    if "SUMMARY - " in text:
        for line in text.rsplit("SUMMARY - ", 1)[1].splitlines()[2:]:
            if line.startswith("  ===="):
                break
            m = _SUM_LINE.match(line)
            if m:
                got[m.group(1)] = m.group(2)
    return [[short, got[k]] for k, short in want.items() if k in got]


def run_error(text):
    """The first error of a step log in one line ('' = the log names none)."""
    m = re.search(r"\[ERROR\] (?:\[[^\]]*\] )?(.+)", text)
    if m is None:
        m = next(iter(reversed(list(re.finditer(r"^(?:\w+(?:Error|Exception)|ERROR|Error|psql)\b:? ?.*$", text, re.M)))), None)
        return m.group(0).strip()[:300] if m else ""
    return m.group(1).strip()[:300]


def step_run(track, step):
    """The last real run of a step, for the line and the Last run card below the step cards: {} = it never ran."""
    if step not in FLAG_SPEC["steps"].get(track, ()):
        raise HttpError(400, "unknown step")
    from engine.monitor.sweep_jobs import list_jobs, _load_jobs_registry
    js, reg = list_jobs(), _load_jobs_registry()
    for j in js:
        j["command"] = (reg.get(j["name"]) or {}).get("command", "")
        j["exit_code"] = (reg.get(j["name"]) or {}).get("exit_code")
    for j in _newest_first(js):
        dry, marks = _job_marks(j, track, "bronze")
        if not dry and step in marks:
            return _run_answer(j, marks[step], track, step)
    return {}


def _run_answer(j, state, track, step):
    key, no = f"{track} {step}", FLAG_SPEC["steps"][track].index(step) + 1
    text = "" if state == "running" else _run_text(j.get("log_file"), track, no)
    out = {"state": state, "job": j["name"], "started_at": j.get("started_at") or "", "ended_at": j.get("ended_at") or "", "runtime": j.get("runtime") or "", "numbers": run_numbers(text, key),
           "why": run_error(text) if state == "failed" else "", "report": None}
    if track != "layers" and state != "running":
        out["report"] = _run_report(track, no, j)
    return out


def _run_report(track, no, j):
    """The Excel report that a job wrote for a step: {id, name}, or None."""
    try:
        a = datetime.fromisoformat(j["started_at"]).timestamp() - 2
        b = datetime.fromisoformat(j["ended_at"]).timestamp() + 120 if j.get("ended_at") else time.time()
    except (KeyError, TypeError, ValueError):
        return None
    hit = [r for r in _scan_files(("report",)) if r["kind"] == "sheet" and f"{track}_0{no}_" in r["name"] and a <= r["mtime"] <= b]
    return {k: max(hit, key=lambda r: r["mtime"])[k] for k in ("id", "name", "track", "kind", "size")} if hit else None


def demo_steps_status(track, layer):
    if track not in ("oracle", "vsam", "layers"):
        return {}
    return _steps_answer(demo_jobs(), track, layer, counters_since())


# ---------------------------------------------------------------- times are shown in IST
IST = 19800                                                   # seconds east of UTC (+05:30)
_TS = re.compile(r"^(\d{4}-\d\d-\d\d)[ T](\d\d:\d\d:\d\d)(?:\.\d+)?(Z|[+-]\d\d(?::?\d\d)?)?$")
_TS_KEYS = {"started_at", "ended_at", "completed_at", "finished_at", "loaded_at", "applied_at", "created_at", "rejected_at",
            "action_time", "last_applied", "counted_since", "updated_at", "copied_at", "at", "now"}
_DB_OFF = {}


def to_ist(value, naive_offset):
    """'YYYY-MM-DD HH:MM:SS' in IST; a value without a zone was written in a clock `naive_offset` seconds east of UTC."""
    m = _TS.match(value)
    if not m:
        return value
    zone, off = m.group(3), naive_offset
    if zone == "Z":
        off = 0
    elif zone:
        d = zone[1:].replace(":", "")
        off = (int(d[:2]) * 3600 + int(d[2:4] or 0) * 60) * (-1 if zone[0] == "-" else 1)
    t = datetime.strptime(m.group(1) + " " + m.group(2), "%Y-%m-%d %H:%M:%S") + timedelta(seconds=IST - off)
    return t.strftime("%Y-%m-%d %H:%M:%S")


def ist_times(data, naive_offset):
    """Converts the time fields (by key name) of an API answer to IST; everything else is left as it is."""
    if isinstance(data, dict):
        return {k: to_ist(v, naive_offset) if k in _TS_KEYS and isinstance(v, str) else ist_times(v, naive_offset) for k, v in data.items()}
    if isinstance(data, list):
        return [ist_times(v, naive_offset) for v in data]
    return data


def _server_offset():
    return int(datetime.now().astimezone().utcoffset().total_seconds())


def _db_offset():
    """Offset of the database session clock (the one that wrote the `localtimestamp` columns)."""
    if "v" not in _DB_OFF:
        if time.time() < _DB_OFF.get("retry", 0):
            return _server_offset()
        try:
            r = q("bronze", "SELECT EXTRACT(EPOCH FROM (localtimestamp - (now() AT TIME ZONE 'UTC')))::int AS o")
            _DB_OFF["v"] = int(round(float(r[0]["o"]) / 900.0) * 900)
        except Exception:      # noqa: BLE001 - no database yet: assume the server clock, try again later
            _DB_OFF["retry"] = time.time() + 60
            return _server_offset()
    return _DB_OFF["v"]


def _log_roots():
    from engine.core.sweep_common import ORACLE_LOGS_DIR, VSAM_LOGS_DIR, LOGS_DIR
    return [Path(p).resolve() for p in (ORACLE_LOGS_DIR, VSAM_LOGS_DIR, LOGS_DIR)]


# ---------------------------------------------------------------- unlimited, chunked reading of logs and generated files
CHUNK = 1_000_000                  # bytes per request; the browser asks for more chunks (earlier / whole file), there is no line limit
CHUNK_MAX = 8_000_000


def _slice_range(read, size, start, end, cap=CHUNK_MAX, exact=False):
    """Bytes [start, end) of a source of `size` bytes, as text, aligned to whole lines at the start and whole UTF-8 characters at the end."""
    start = max(0, min(int(start), size))
    end = size if end is None else max(start, min(int(end), size))
    end = min(end, start + cap)
    if start > 0 and not exact and read(start - 1, 1) != b"\n":
        while start < size:
            b = read(start, 4096)
            if not b:
                break
            i = b.find(b"\n")
            if i >= 0:
                start += i + 1
                break
            start += len(b)
    end = max(end, start) if end >= start else start
    data = read(start, end - start)
    cut = 0
    while cut < 4:
        try:
            text = data[:len(data) - cut].decode("utf-8")
            break
        except UnicodeDecodeError:
            cut += 1
    else:
        text, cut = data.decode("utf-8", "replace"), 0
    return {"size": size, "start": start, "end": start + len(data) - cut, "text": text}


def _file_slice(p, start, end, tail, exact=False, n=None):
    """n: bytes at the end of the file for `tail` (at most one CHUNK)."""
    size = p.stat().st_size

    def read(off, n):
        with open(p, "rb") as fh:
            fh.seek(off)
            return fh.read(n)
    if tail:
        start, end = max(0, size - min(n or CHUNK, CHUNK)), size
    elif start is None:
        start = 0
    r = _slice_range(read, size, start, end, exact=exact)
    r["mtime"] = p.stat().st_mtime
    return r


def _qint(v):
    try:
        return None if v in (None, "") else max(0, int(v))
    except (TypeError, ValueError):
        return None


def log_path(file=None):
    roots = _log_roots()
    if file:
        p = Path(file).resolve()
        return p if any(r == p or r in p.parents for r in roots) and p.is_file() else None
    cands = [f for r in roots if r.is_dir() for f in r.glob("*.log")]
    return max(cands, key=lambda f: f.stat().st_mtime) if cands else None


def log_range(q):
    p = log_path(q.get("file") or None)
    if p is None:
        return {"error": "log file not allowed" if q.get("file") else "no log yet", "file": None, "size": 0, "start": 0, "end": 0, "text": ""}
    return {"file": str(p), **_file_slice(p, _qint(q.get("start")), _qint(q.get("end")), q.get("tail") == "1", q.get("exact") == "1", _qint(q.get("n")))}


# ---------------------------------------------------------------- demo catalogue: the real schema and table names of the migration.
# Only names. Every row count, column, key, file date and value of the demo is made up, and nothing is read from a database.
_DEMO_BCS = """accesscontrollist aclpermission apiendpoint bank bank_a bankinstitution bankinvoice bankscorecard branch broker broker_a brokercontact brokerdeposittype brokerevaluationdate brokerproduct brokerscorecard
capacityhistory capacityplan capacityplan_a cashflow catalog category comparisonoperator cusip cusipcusipgroup cusipgroup dailyaccrualoverride dailyaccrualoverride_a daysinyear emaillistusetype
emailtyperecipient entry factor factordatatype factortype flattier highlighthistoryproduct hogan_product_config holiday holiday_a holidayname importhistory indexedtier interestcalculation interval journal
journalentry metric metricinstance metrictype notification notification_a notificationrecipient notificationrecipient_a override_change_request overridereason overridetype page pageelement
pageelementdefaultdaterange plan processstatus product program_bank_capacity_history program_bank_change_request program_bank_draft program_bank_setup_audit publishedindex publishedindexfactors
publishedindexvalue publishedindexvalue_a rate rate_a ratetier ratetype registrationcodes registrationcodes_a registrationeditreason registrationeditreason_a report reportoptionkeys reportoptiontype
requestclass roundingmethod servicelevelagreement slaevaluation slaevaluationmetricinstance slatimerule source_company_audit source_company_change_request source_company_draft sweep_override_logic_audit
sweeprole sweeprolepage sysconfigparm sysconfigparm_a sysfunc sysfunc_a sysfuncconfigparm sysfuncconfigparm_a tenant_behavior_config tenant_registry timeunit tranchetier umbfee umbfee_a umbfeeschedule
user_page_activity userloginhistory waterfall_change_request waterfall_draft waterfall_program_bank_rate waterfall_program_bank_rate_tier waterfall_setup_audit"""
_DEMO_BCS_CODE = """brokerdriver_temp err$_metricinstance_errlog err$_monthlyinterest_errlog err_metricinstance_errlog err_monthlyinterest_errlog"""
_DEMO_BSS = (
    ("*", """accountaudit balanceoverride balanceoverride_a bank bankcapacityprojection bankcapacityprojection_a bankdailysummary broker brokeraccount brokeraccountdetail brokerholiday brokerholiday_a brokerproduct
                brokerproductdailysummary cashflow cusip dailyaccountentry dailyaccountentry_a depositprojection emailaddress emailaddress_a emaildomain emaildomain_a emaillist emaillist_a emaillistaddress
                emaillistaddress_a highlighthistorybank incident incidentcomment investoraccount investoraccountdetail monthlyinterest notification notification_a notificationrecipient notificationrecipient_a
                rateprojection reportbatch revenuesummary scheduledreport scheduledreport_a scheduledreportbatch umbcapacitybillingfee"""),
    ("001 106 107 108 110 112 115 116 120", """brokeraccount_ref brokeraccount_temp investoraccount_ref umbaccount_refresh"""),
    ("001 104 105 108 110 112 115 116", """account_level_reconciliation brokeraccountdetail_holidays fdic_daily_activity investoraccountdetail_holidays now_mmda_reallocation optout_change_request programbank_baidetail programbank_reconciliation
                reconciliation_result reconciliation_result_account reconciliation_run reg_d_counter_audit umbcapacitybillingfeeconfig"""),
    ("001 104 108 112 115 116", """waterfall_customer_opt_out_bank"""),
    ("105 108 115 116", """customer_account_interest_override customer_account_interest_override_a"""),
    ("001", """waterfall_customer"""),
)
_DEMO_CODE = (
    ("*", """brokeraccount_ext brokeraccountdetail_ext err$_accountaudit_errlog err$_brokeraccount_errlog err$_brokeraccountdtl_errlog err$_brokeracct_errlog err$_dailyaccountentry_errlog err$_investoraccount_errlog
                err$_investoraccountdtl_errlog err_accountaudit_errlog err_brokeraccount_errlog err_brokeraccountdtl_errlog err_brokeracct_errlog err_dailyaccountentry_errlog err_investoraccount_errlog
                err_investoraccountdtl_errlog investoraccount_ext investoraccountdetail_ext metrics_ext monthly_audit_temp monthlyinterest_ext omnibus_amounts_ext program_bank_totals_ext"""),
    ("001 105 108 110 112 115 116", """broker_temp brokeracct_fdlty_ext brokeracctdetail_fdlty_ext err$_umbaccount_errlog err$_umbaccountdtl_errlog err_umbaccount_errlog err_umbaccountdtl_errlog umbaccount_ext umbaccountdetail_ext"""),
    ("001 108 110 112 115 116", """err$_monthlyinterest_errlog err_monthlyinterest_errlog"""),
)
_DEMO_VSAM = """accumulated_transactions achfile balance_history bcsxref_rec blkfund_wrk_rec branchnameadd broker_tot_rec capital_gains citynameaddrec closedx_rec costcenternumrec customer_rec ddmast districtnameaddrec
fdic_rec fdicxref feeparameters_rec fidxref ftxref fund_balance fund_history fund_master genledgeinterface helpscrnmsgrec ismast management_feerates msdda msname msrcfl mxsdebit mxsexcfd mxsopt_wrk
mxstatus_rec mxstbl_rec newcustomerdefaultrec next_model_info_rec nsstmr_rec officernamaddrec organization_parameters orgnameaddrec predeterminationsweeprec product_info_rec_type4 product_info_rec_type7
productdefparameter_rec program_bank_primary_rec program_table_bank_rec regionnameaddrec reportparamrec securitydef signonparametersrec ssnblk statement_msg_rec statenameaddrec stmprior taxstatuscoderec
tradeprocesingparametersrec transactionaccessrec transactiondescrec transcodedescptrec xlk_email_record"""
_DEMO_OUT = {"bcs": "brokerglpair ledger_config program_bank_capacity program_bank_rate program_bank_rate_tier waterfall waterfall_program_bank",             # the tables that the data models write
             "*": "cusip_amount_range ledger_config"}
_DEMO_WC, _DEMO_OPT = ("bss01104", "bss01105", "bss01108", "bss01110", "bss01112", "bss01115", "bss01116"), ("bss01105", "bss01110")
_DEMO_DM = ("bss01001", *_DEMO_WC)                              # the schemas of the data models
_DEMO_VS = ("bcs", "bss00098", *_DEMO_DM)                       # the schemas of the VSAM track
_DEMO_FAILED = {("bss01104", "dailyaccountentry"): "count mismatch: the file has {n:,} rows, {m:,} were accounted for; rolled back", ("bss00098", "stg_genledgeinterface_v"): "Too many rejected rows: 1000 (limit 1000). First: amount",
                ("bss01112", "cashflow"): "psql: error: connection to server was lost"}
_DEMO_NEW = (("bss01105", "customer_account_interest_override"), ("bss01105", "customer_account_interest_override_a"))
_DEMO_NEVER_LOADED = {("bcs", "tenant_registry"), ("bcs", "tenant_behavior_config"), ("bss01120", "scheduledreport_a")}
_DEMO_NOT_IN_DIAMOND = {("bcs", "importhistory"), ("bss01112", "reg_d_counter_audit")}
_DEMO_PARTS = {"dailyaccountentry", "cashflow", "brokeraccountdetail"}      # partitioned tables
_DEMO_S3 = "s3://your-migration-bucket/{}-migration-qa/"        # the example of the settings file
_DEMO_CO = {s: c for c, l in {"SWP": "bcs bss00098", "FDIC": "bss01104 bss01112", "FINTEC": "bss01115 bss01116", "AGILETIC": "bss01001 bss01105 bss01108 bss01110"}.items() for s in l.split()}
_DEMO_CAT = {}


def _demo_catalog():
    """{(schema, table): track} of the demo, sorted."""
    if not _DEMO_CAT:
        out = {("bcs", t): "oracle" for t in _DEMO_BCS.split()} | {("bcs_code", t): "oracle" for t in _DEMO_BCS_CODE.split()}
        for groups, every, end in ((_DEMO_BSS, "001 104 105 106 107 108 110 112 115 116 120", ""), (_DEMO_CODE, "001 104 105 108 110 112 115 116", "_code")):
            for who, tables_ in groups:
                out.update({(f"bss01{n}{end}", t): "oracle" for n in (every if who == "*" else who).split() for t in tables_.split()})
        out.update({(s, f"stg_{t}_v"): "vsam" for s in _DEMO_VS for t in _DEMO_VSAM.split()})
        out.update({k: "model_output" for k in _demo_outputs()})
        _DEMO_CAT.update(sorted(out.items()))
    return _DEMO_CAT


def _demo_outputs():
    return [("bcs", t) for t in _DEMO_OUT["bcs"].split()] + [(s, t) for s in _DEMO_DM for t in _DEMO_OUT["*"].split()] + [(s, "waterfall_customer") for s in _DEMO_WC] + [(s, "waterfall_customer_opt_out_bank") for s in _DEMO_OPT]


def _demo_model_list():
    """[(name, models it waits for, inputs, outputs, last status)] of the data models."""
    of = lambda t, ss=_DEMO_DM: [f"{s}.{t}" for s in ss]      # noqa: E731
    p4, bk, opt = "stg_product_info_rec_type4_v", "stg_program_table_bank_rec_v", "stg_mxsopt_wrk_v"
    return [("DM01_cusip", "", of("cusip") + of(bk) + ["bcs.stg_mxstbl_rec_v"], of("cusip_amount_range"), "SUCCESS"), ("DM02_bank", "", ["bcs.stg_program_bank_primary_rec_v"], ["bcs.bank"], "SUCCESS"),
            ("DM03_waterfall", "", of(p4, _DEMO_WC) + ["bcs.broker"], ["bcs.waterfall"], "SUCCESS"),
            ("DM04_waterfall_program_bank", "DM03_waterfall", of(bk, _DEMO_WC) + of(p4, _DEMO_WC) + of("cusip", _DEMO_WC) + ["bcs.waterfall"], ["bcs.waterfall_program_bank"], "FAILED"),
            ("DM05_waterfall_customer", "DM03_waterfall", of("investoraccount", _DEMO_WC) + of(opt, _DEMO_WC) + ["bcs.waterfall"], of("waterfall_customer", _DEMO_WC), "SUCCESS"),
            ("DM06_waterfall_customer_opt_out_bank", "DM03_waterfall DM04_waterfall_program_bank DM05_waterfall_customer",
             of("cusip", _DEMO_OPT) + of("investoraccount", _DEMO_OPT) + of(opt, _DEMO_OPT) + of("waterfall_customer", _DEMO_OPT) + ["bcs.waterfall", "bcs.waterfall_program_bank"], of("waterfall_customer_opt_out_bank", _DEMO_OPT), "SKIPPED"),
            ("DM07_program_bank_capacity", "DM02_bank", ["bcs.bank", "bcs.capacityplan", "bcs.cusip"], ["bcs.program_bank_capacity"], "SUCCESS"),
            ("DM08_program_bank_rate", "DM02_bank", ["bcs.bank", "bcs.cusip", "bcs.daysinyear", "bcs.rate", "bcs.ratetier"], ["bcs.program_bank_rate"], "SUCCESS"),
            ("DM09_program_bank_rate_tier", "DM08_program_bank_rate", ["bcs.flattier", "bcs.indexedtier", "bcs.program_bank_rate", "bcs.ratetier"], ["bcs.program_bank_rate_tier"], "SUCCESS"),
            ("DM10_brokerglpair", "", ["bcs.broker", "bss00098.stg_genledgeinterface_v"], ["bcs.brokerglpair"], "SUCCESS"),
            ("DM11_ledger_config", "", of("stg_transcodedescptrec_v", ("bcs", *_DEMO_DM)), of("ledger_config", ("bcs", *_DEMO_DM)), "RUNNING")]


_DEMO_HAS = {}


def _demo_has(k):
    """The main layers that hold a table: VSAM tables are in bronze, the ones a data model reads also in silver; the outputs of the models start in silver."""
    if not _DEMO_HAS:
        used = {tuple(x.split(".")) for m in _demo_model_list() for x in m[2]}
        out = {}                                               # filled first, then put in place at once: several requests can ask at the same time
        for x, track in _demo_catalog().items():
            has = LAYERS[1:] if track == "model_output" else LAYERS[:1] if x in _DEMO_NEW or track == "vsam" and x not in used else LAYERS[:2] if track == "vsam" else LAYERS
            out[x] = tuple(ly for ly in has if not (ly == "diamond" and x in _DEMO_NOT_IN_DIAMOND))
        _DEMO_HAS.update(out)
    return _DEMO_HAS.get(k, ())


def _demo_size(k):
    """Rows of a table, always the same."""
    s, t = k
    big = {"dailyaccountentry": 88_402_771, "cashflow": 41_300_000, "brokeraccountdetail": 26_900_000, "investoraccountdetail": 12_400_000, "accountaudit": 9_800_000, "stg_accumulated_transactions_v": 61_200_000, "stg_balance_history_v": 38_500_000,
           "stg_fund_history_v": 29_700_000, "dailyaccountentry_a": 7_100_000}
    rnd = random.Random(f"{s}.{t}")
    if k in _DEMO_NEVER_LOADED:
        return 0
    if k in _demo_tables():
        return 8_840_277 if k == ("bss01104", "dailyaccountentry") else int(1e6 * (rnd.uniform(.2, .9) if s == "bcs" else rnd.uniform(.6, 6)))
    if t in big:
        return int(big[t] * rnd.uniform(.15, 1.1))
    return int(10 ** (rnd.uniform(0, 2.6) if t.startswith("err") else rnd.uniform(1.2, 3.6) if _demo_catalog().get(k) == "model_output" or s == "bcs" else rnd.uniform(1.5, 6.2)))


def _demo_uri(k, day, part=0):
    """S3 file of a table as SWEEP expects it: BSS01104.INVESTORACCOUNT_001.csv.gz, FDICSWP_<company>_<source>_FLAT_<day>.csv.gz"""
    s, t = k
    if _demo_catalog().get(k) == "vsam":
        return f"{_DEMO_S3.format('vsam')}FDICSWP_{_DEMO_CO[s]}_{t[4:-2].upper()}_FLAT_{day.replace('-', '')}.csv.gz"
    return f"{_DEMO_S3.format('oracle')}{s.upper()}.{t.upper()}_{f'{part:03d}' if part else day.replace('-', '')}.csv.gz"


def _demo_run(day, clock="06:10:00"):
    """Run id, e.g. 20261214_061000_48211 (start and process id)."""
    return f"{day.replace('-', '')}_{clock.replace(':', '')}_{48000 + random.Random(day + clock).randint(0, 999)}"


def _demo_now():
    return datetime(1970, 1, 1) + timedelta(seconds=time.time() + IST)          # the demo shows its times as they are, so they are IST from the start


def _demo_tables():
    """The tables with loads and deltas in the last days."""
    return [("bss01001", "investoraccount"), ("bss01104", "dailyaccountentry"), ("bss01104", "investoraccount"), ("bcs", "stg_mxstbl_rec_v"), ("bss01105", "investoraccount"), ("bcs", "bank"), ("bss01108", "brokeraccount"),
            ("bss01112", "cashflow"), ("bss00098", "stg_genledgeinterface_v"), ("bcs", "broker"), ("bss01116", "dailyaccountentry"), ("bss01110", "monthlyinterest"), ("bcs", "cusip"), ("bss01104", "stg_mxsopt_wrk_v"),
            ("bss01115", "bankdailysummary"), ("bcs", "publishedindexvalue"), ("bss01001", "brokeraccountdetail"), ("bss01112", "stg_product_info_rec_type4_v"), ("bss01106", "revenuesummary"), ("bcs", "rate"),
            ("bss01108", "cusip"), ("bss01105", "stg_transcodedescptrec_v"), ("bss01107", "accountaudit"), ("bcs", "capacityplan"), ("bss01120", "broker"), ("bss01116", "stg_program_table_bank_rec_v")]


def _demo_reject_map():
    """{(schema, table): [(reason, rows, detail)]} of the demo, the most rows first."""
    if "reject_map" not in _DEMO_MEMO:
        what = {"BAD_VALUE": "tradedate", "NOT_NULL": "branchid", "FK_MISSING": "fk_{t}_{r} -> {s}.{r}({r}id)", "ALT_KEY_CONFLICT": "key ak_{t} (accountno) is used by another row", "DUP_IN_FILE": "key pk_{t} (id)", "PK_BLANK": "PK column id is NULL / empty / blank", "ALL_NULL": ""}
        out = {}
        for k in _demo_tables()[:14]:
            rnd, vsam = random.Random("rej" + ".".join(k)), _demo_catalog()[k] == "vsam"
            why = rnd.sample(("BAD_VALUE", "NOT_NULL", "PK_BLANK", "ALL_NULL") if vsam else ("BAD_VALUE", "NOT_NULL", "FK_MISSING", "ALT_KEY_CONFLICT", "DUP_IN_FILE"), rnd.randint(1, 4))
            out[k] = sorted(((x, rnd.randint(4, max(60, min(1400, _demo_size(k) // 900))), what[x].format(s=k[0], t=k[1], r="broker" if k[1] == "bank" else "bank")) for x in why), key=lambda x: -x[1])
        _DEMO_MEMO["reject_map"] = out
    return _DEMO_MEMO["reject_map"]


_DEMO_MEMO = {}
_DEMO_FE = {1: "programbanksetup", 2: "addsource_company", 3: "waterfall_new", 4: "bcs.report_viewer_config", 5: "fdic_batch", 6: "makerchecker", 7: "wireinstructions", 8: "querynotinscripts", 9: "hogan_product_update",
            10: "closed_acct_ach", 11: "report_viewer_favorite", 12: "hogan_product_config_history", 13: "user_page_activity", 14: "sweepscript", 15: "fdiccutover", 16: "add_region_to_broker", 17: "data_region_values"}


def _demo_columns(k):
    """[(column, type, may be empty)], a made-up structure."""
    s, t = k
    if _demo_catalog().get(k) == "vsam":                       # raw bronze: text columns
        return [("korg", "character varying(20)", False), ("record_type", "character varying(4)", True), ("account_number", "character varying(17)", True), ("branch", "character varying(6)", True), ("amount", "character varying(18)", True), ("eff_date", "character varying(10)", True)]
    a = re.sub(r"_(a|ref|temp|ext)$", "", t)
    return [(f"{a}id"[:60], "bigint", False), ("accountno", "character varying(20)", True), ("branchid", "integer", True), ("name", "character varying(80)", True), ("status", "character(1)", True), ("tradedate", "date", True), ("amount", "numeric(18,2)", True),
            ("createdby", "character varying(40)", False), ("createddate", "timestamp without time zone", False), ("modifiedby", "character varying(40)", True), ("modifieddate", "timestamp without time zone", True)]


DEMO_JOB_S = 20                                                # a job started in the demo is shown as running for this long


def _demo_add_job(name, command):
    """The demo runs nothing, but a started job appears in the list: first RUNNING, then FINISHED. Gone after a restart."""
    STATE["demo_jobs"] = [{"name": name, "command": command, "start": time.time()}, *STATE.get("demo_jobs", [])][:50]


def _demo_job_name(kind, params, start):
    """The name that SWEEP gives such a job; start: its time in IST."""
    p = {"values": {}, **params}
    after = [p.get("track", ""), p.get("step", "")] + ([x for f, v in p["values"].items() for x in (f, v)] if kind == "step" else [])
    return job_name(kind, p, after, (datetime.fromisoformat(start) - datetime(1970, 1, 1)).total_seconds() - IST)


def _demo_text(key, n=4000):
    rows, keys = [], [k for k, tr in _demo_catalog().items() if tr == "oracle"]
    if key.startswith("ddl:") or key.endswith(".sql"):
        for i in range(n):
            s, t = keys[(i // 3 * 7) % len(keys)]
            rows.append(f'CREATE TABLE {s}."{t}" (' + ", ".join(f"{c} {ty}{'' if null else ' NOT NULL'}" for c, ty, null in _demo_columns((s, t))[:5]) + ");" if i % 3 == 0 else f'ALTER TABLE {s}."{t}" ADD CONSTRAINT "pk_{t}" PRIMARY KEY ({_demo_columns((s, t))[0][0]});' if i % 3 == 1 else "")
    else:                                                      # the log of a load as SWEEP writes it
        kind = "vsam" if key.startswith("VSAM") else "promote" if key.startswith("PROMOTE") else "oracle"
        T = [k for k in _demo_tables() if "silver" in _demo_has(k) and k[1] != "bankdailysummary"] if kind == "promote" else [k for k in _demo_tables() if _demo_catalog()[k] == kind]
        who, start = {"vsam": "vsam_07_load_data", "promote": "sweep_promote", "oracle": "oracle_06_load_data"}[kind], datetime(2026, 12, 15, 5, 28)
        for i in range(n):
            m, no, k = i // 2, i // 2 + 1, T[(i // 2) % len(T)]
            f, name, r = _demo_uri(k, "2026-12-15", m // len(T) + 1).rsplit("/", 1)[1], ".".join(k), random.Random(m).randint(900, 900_000)
            lv, bad = "ERROR" if i % 397 == 396 else "WARNING" if i % 83 == 82 else "INFO", "count mismatch: rows read and rows accounted for differ; rolled back"
            if lv == "WARNING":
                text = f"{name}: 12 row(s) rejected, see sweep_ctl.load_rejects"
            elif kind == "promote":
                text = f"{name}: delta {m // len(T) + 1} -> silver: " + (bad if lv == "ERROR" else f"inserted {r}, updated {r // 9}, unchanged 0, rejected 0")
            elif i % 2 == 0 and lv == "INFO":
                text = f"[Worker {m % 8 + 1}] Started" + (f": {f} -> {name} (upsert on korg)" if kind == "vsam" else f" stream: {f} ({r / 9000:.1f} MB) -> {name} (delta load)")
            elif kind == "vsam":
                text = f"[FAILED] {name} <- {f} (0 rows, 0.1s)" if lv == "ERROR" else f"[SUCCESS] {name} <- {f} ({r} rows, {r / 128_000:.1f}s)"
            else:
                text = f"[{no}/{n // 2}] FAILED: {f} -> {bad}" if lv == "ERROR" else f"[{no}/{n // 2}] OK: {f} -> {name} ({r:,} rows in {r / 128_000:.1f}s ~ 128,000 r/s; inserted {r:,}, updated 0, rejected 0, duplicates dropped 0)"
            rows.append(f"[{start + timedelta(seconds=i)} IST] [{lv}] [{who}] {text}")
    return ("\n".join(rows) + "\n").encode("utf-8")


def _demo_log(name=""):
    """The log of a demo job. Loads and promotes have a long one, the other jobs only their first and last line."""
    j = next((x for x in demo_jobs() if x["name"] + ".log" == name), None)
    if j is None:
        return _demo_text("log")
    at = datetime.fromisoformat(j["started_at"])
    head, end = f"=== [START JOB: {j['name']}] PID: {j['pid'] or 47000} at {at} ===\n{j['command']}\n", "" if j["alive"] else f"\n=== [END JOB: {j['name']}] Status: {j['status']} (Code: {int(j['status'] != 'FINISHED')}) Duration: {j['runtime']} ===\n"
    if j["pid"] == 52000:
        body = b"This is the demo: nothing is run, no database is changed.\n"
    else:
        body = _demo_text(j["name"]) if re.match(r"(ORACLE|VSAM)_\d+_Loaddata|PROMOTE", j["name"]) else b""
    return head.encode("utf-8") + body + end.encode("utf-8")


def demo_log_range(q):
    data = _demo_log(q.get("file") or "")
    size = len(data)
    tail = q.get("tail") == "1"
    start, end = (max(0, size - min(_qint(q.get("n")) or CHUNK, CHUNK)), size) if tail else (_qint(q.get("start")) or 0, _qint(q.get("end")))
    return {"file": q.get("file") or "demo_bronze_oracle_06_load_data_20261215_052800.log", **_slice_range(lambda o, n: data[o:o + n], size, start, end, exact=q.get("exact") == "1"), "mtime": time.time()}


# ---------------------------------------------------------------- reports and generated DDL (read-only viewer)
TEXT_EXT = {".sql", ".ddl", ".txt", ".csv", ".json", ".md", ".html", ".log", ".out", ".tsv", ".yaml", ".yml"}
FILE_GROUPS = (("report", "Reports"), ("pre", "Pre-load DDL"), ("post", "Post-load DDL"), ("fe", "Forward DDL (FE)"),
               ("in-oracle", "Oracle inputs"), ("in-vsam", "VSAM inputs"), ("model", "Data model scripts"))
COPYBOOK_EXT = {".cpy", ".cbl", ".cob"}


def _ext_ok(group, path):
    """File types a group may show: Python only from data_models, copybooks only from the input folders."""
    ext = path.suffix.lower()
    if group == "model":
        return ext == ".py"
    return ext in TEXT_EXT or ext == ".xlsx" or (group.startswith("in-") and ext in COPYBOOK_EXT)


_RESULT_FILE = re.compile(r"(^|_)last(_\w+)?\.json$|^chain_last|_progress\.json$")      # what the pages read themselves; not a report
_VALIDATION = re.compile(r"(validate|reconcile).*\.xlsx$", re.I)


def _file_roots():
    b = BASE_DIR
    return {"rep-oracle": ("report", "oracle", b / "track_oracle" / "reports"), "rep-vsam": ("report", "vsam", b / "track_vsam" / "reports"),
            "rep-all": ("report", "all", b / "reports"), "pre-oracle": ("pre", "oracle", b / "track_oracle" / "outputs" / "pre_load"),
            "pre-vsam": ("pre", "vsam", b / "track_vsam" / "outputs" / "gen_ddl"), "post-oracle": ("post", "oracle", b / "track_oracle" / "outputs" / "post_load"),
            "fe": ("fe", "oracle", b / "fe_ddl"),
            "in-oracle": ("in-oracle", "oracle", b / "track_oracle" / "inputs"), "in-vsam": ("in-vsam", "vsam", b / "track_vsam" / "inputs"),
            "model": ("model", "", b / "data_models")}


def _scan_files(groups=None):
    out, names = [], layer_names()
    for key, (grp, track, root) in _file_roots().items():
        if not root.is_dir() or groups and grp not in groups:
            continue
        for f in root.rglob("*"):
            try:
                if not f.is_file() or not _ext_ok(grp, f) or (grp == "report" and _RESULT_FILE.search(f.name)):
                    continue
                rel = f.relative_to(root)
                st = f.stat()
            except (OSError, ValueError):
                continue
            layer = rel.parts[0] if len(rel.parts) > 1 and rel.parts[0] in names else ""
            out.append({"id": f"{key}:{rel.as_posix()}", "name": rel.as_posix(), "group": grp, "track": track, "layer": layer, "size": st.st_size,
                        "mtime": st.st_mtime, "kind": "sheet" if f.suffix.lower() == ".xlsx" else "text"})
    return out


def _files_filter(rows, q):
    g, tr, ly, qs = q.get("group", ""), q.get("track", ""), q.get("layer", ""), (q.get("q") or "").lower()
    if q.get("scope") == "ddl":                                # everything but the reports
        rows = [r for r in rows if r["group"] != "report"]
    if q.get("only") == "validation":                          # the Reports tab of Validate & Reconcile
        rows = [r for r in rows if r["group"] == "report" and _VALIDATION.search(r["name"])]
    rows = [r for r in rows if (not tr or r["track"] == tr) and (not ly or r["layer"] == ly) and (not qs or qs in r["name"].lower())]
    counts = {k: sum(1 for r in rows if r["group"] == k) for k, _ in FILE_GROUPS}         # chip counts ignore the group chip itself
    rows = [r for r in rows if not g or r["group"] == g]
    rows.sort(key=lambda r: (-r["mtime"], r["name"]))
    size = {"25": 25, "50": 50, "100": 100, "200": 200}.get(q.get("size", "50"), 50)
    page = max(1, _qint(q.get("page")) or 1)
    return {"total": len(rows), "page": page, "size": size, "rows": rows[(page - 1) * size: page * size], "counts": counts}


def files_list(q):
    return _files_filter(_scan_files(), q)


def _demo_file_rows():
    day = "20261215"
    files = [("report", "oracle", "", f"demo_silver_layers_reconcile_bronze_to_silver_{day}_074102.xlsx", 48211, "sheet"), ("report", "vsam", "", f"demo_bronze_vsam_03_type_gate_report_{day}_055210.xlsx", 91823, "sheet"),
             *(("pre", "oracle", ly, f"{s}_tables.sql", n, "text") for ly, s, n in (("silver", "bss01104", 182733), ("silver", "bcs", 77020), ("diamond", "bss01105", 160110))), ("pre", "vsam", "silver", "bss00098.sql", 51200, "text"),
             ("post", "oracle", "silver", "bss01104_unique_and_pk.sql", 90412, "text"), ("post", "oracle", "silver", "bcs_indexes.sql", 33001, "text"), ("fe", "oracle", "", f"FE1_{_DEMO_FE[1]}.sql", 2210, "text"),
             ("in-oracle", "oracle", "", "oracle_master_ddl.sql", 48211000, "text"), ("in-vsam", "vsam", "", "vsam_master_mapping.xlsx", 88120, "sheet"), ("in-vsam", "vsam", "", "vsam_master_overrides.xlsx", 21400, "sheet"),
             ("in-vsam", "vsam", "", "copybooks/ACHFILE.txt", 4210, "text"), *(("model", "", "", f"{m[0]}.py", 31200 - 900 * i, "text") for i, m in enumerate(_demo_model_list())),
             ("report", "oracle", "", "demo_bronze_oracle_08_validate_report_20261214_181502.xlsx", 96120, "sheet"), ("report", "vsam", "", "demo_bronze_vsam_08_validate_report_20261214_190011.xlsx", 71230, "sheet"),
             ("report", "oracle", "", "demo_gold_layers_reconcile_silver_to_gold_20261214_201530.xlsx", 38804, "sheet"), ("report", "oracle", "", "demo_bronze_oracle_03_type_gate_report_20261213_140205.xlsx", 210333, "sheet")]
    files += [("report", tr, "", f"demo_{n}.xlsx", sz, "sheet") for tr, n, sz in (("oracle", "bronze_oracle_08_validate_report_20261215_104102", 97210), ("vsam", "bronze_vsam_08_validate_report_20261215_104011", 71804), ("oracle", "silver_validate_silver_20261215_105200", 188204),
              ("oracle", "silver_layers_reconcile_bronze_to_silver_20261215_105802", 48911), ("oracle", "gold_layers_reconcile_silver_to_gold_20261215_110230", 47022), ("oracle", "gold_validate_gold_20261214_231000", 181377), ("oracle", "bronze_oracle_07_load_objects_report_20261214_091500", 120411))]
    def when(name, i):                                         # the time in the file name, else some hours before
        m = re.search(r"_(\d{8})_(\d{6})\.", name)
        return (datetime.strptime(m.group(1) + m.group(2), "%Y%m%d%H%M%S") - datetime(1970, 1, 1)).total_seconds() - IST if m else 1797298200 - i * 3600
    return [{"id": f"demo-{i}:{n}", "name": (ly + "/" if ly else "") + n, "group": g, "track": t, "layer": ly, "size": sz, "mtime": when(n, i), "kind": k} for i, (g, t, ly, n, sz, k) in enumerate(files)]


def demo_files_list(q):
    return _files_filter(_demo_file_rows(), q)


def file_path(fid):
    key, _, rel = str(fid).partition(":")
    if key.startswith("x-"):                                   # File Explorer
        try:
            p = _x_path(fid)[3]
        except HttpError:
            return None
        return p if p.is_file() else None
    root = _file_roots().get(key)
    if not root or not rel:
        return None
    base = root[2].resolve()
    p = (base / rel).resolve()
    if base not in p.parents or not p.is_file() or not _ext_ok(root[0], p):
        return None
    return p


def file_view(q):
    p = file_path(q.get("id", ""))
    if p is None or (str(q.get("id")).startswith("x-") and _x_kind(p.name) != "text"):
        return {"error": "file not found", "size": 0, "start": 0, "end": 0, "text": ""}
    more = {}
    if q.get("count") == "1":                                  # the first request of a file window: number of rows, and may it be edited
        ed, why, _ = _x_rights(str(q.get("id")))
        more = {"editable": ed, "why": why, "lines": _line_count(p) if p.stat().st_size <= EDIT_MAX else None}
    return {"file": p.name, **more, **_file_slice(p, _qint(q.get("start")), _qint(q.get("end")), q.get("tail") == "1", q.get("exact") == "1")}


EDIT_MAX = 20 * 10 ** 6             # larger files are shown in parts and can only be downloaded and uploaded again


def _x_rights(fid):
    """(may be edited, why not, note) of a file id. Only the folders of the File Explorer can be changed, never reports, logs and docs."""
    key = fid.partition(":")[0]
    if key in X_READONLY:
        return False, X_NOTE.get(key, "Read-only here."), ""
    if not key.startswith("x-"):
        return False, "Read-only here.", ""
    return True, "", "SWEEP writes this file: the next run of the step can overwrite your changes." if key in X_GENERATED else ""


def _line_count(p):
    n, last = 0, b"\n"
    with open(p, "rb") as fh:
        for b in iter(lambda: fh.read(1 << 20), b""):
            n, last = n + b.count(b"\n"), b[-1:]
    return n + (last != b"\n")


def _edit_text(p):
    """(bytes, encoding, BOM or not, text) of a text file for the editor. Every byte can be written back: UTF-8, else Latin-1."""
    data = p.read_bytes()
    if b"\0" in data:
        raise ValueError("this is not a text file and cannot be edited here")
    enc = _csv_encoding(data)
    text = data.decode(enc)
    bom = text.startswith("\ufeff")
    return data, enc, bom, text[1:] if bom else text


def text_view(q):
    """A whole text file for the editor, with the checksum that the save sends back. The line ends stay as they are."""
    fid = str(q.get("id", ""))
    p = file_path(fid)
    if p is None or _x_kind(p.name) != "text" or not fid.startswith("x-"):
        raise ValueError("file not found")
    ok, why, note = _x_rights(fid)
    if not ok:
        raise ValueError(why)
    if p.stat().st_size > EDIT_MAX:
        raise ValueError("this file is too large to edit here")
    data, enc, _, text = _edit_text(p)
    return {"text": text, "sha": hashlib.sha256(data).hexdigest(), "note": note, "utf8": enc == "utf-8"}


def _save_target(fid, kinds):
    """(root key, parts, path) of a file that may be saved, or an HttpError."""
    key, _, parts, p = _x_path(fid)
    if key in X_READONLY:
        raise HttpError(403, "this folder is read-only")
    if not p.is_file() or not kinds(p):
        raise HttpError(404, "file not found")
    return key, parts, p


def _same_file(p, sha, limit=None):
    """The bytes of the file that was opened for editing, or an HttpError."""
    if p.stat().st_size > (limit or EDIT_MAX):
        raise HttpError(413, "this file is too large to edit here")
    data = p.read_bytes()
    if hashlib.sha256(data).hexdigest() != sha:
        raise HttpError(409, "the file was changed on the server after you opened it. Note your changes, close the file and open it again.")
    return data


def _replace_file(key, parts, p, new, who):
    """Writes the new content beside the file and moves it in place; the version before goes to the trash."""
    if len(new) + X_SPARE > shutil.disk_usage(_x_base()).free:
        raise HttpError(507, "not enough disk space")
    tmp = p.with_name(f".upload-{secrets.token_hex(8)}.part")
    try:
        with open(tmp, "xb") as f:
            f.write(new)
            f.flush()
            os.fsync(f.fileno())
        shutil.copymode(p, tmp)
        _x_to_trash(key, parts, p, who, "replaced")
        os.replace(tmp, p)
    finally:
        tmp.unlink(missing_ok=True)


def _python_error(new, name):
    """'line 12: invalid syntax' of a Python file, or ''. The file is only parsed, never run."""
    try:
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            compile(new, name, "exec", ast.PyCF_ONLY_AST, dont_inherit=True)
    except SyntaxError as e:
        return f"line {e.lineno or '?'}: {e.msg}"
    except (ValueError, RecursionError, MemoryError) as e:
        return str(e) or type(e).__name__
    return ""


def text_save(q, raw, who):
    """Saves the text of the editor (UTF-8 in the request, on the disk the encoding of the file). A Python file with a syntax error needs force=1."""
    key, parts, p = _save_target(q.get("id"), lambda p: _x_kind(p.name) == "text")
    with X_LOCK:
        _x_check_busy()
        try:
            _same_file(p, q.get("sha"))
            data, enc, bom, _ = _edit_text(p)
            text = raw.decode("utf-8")
            if "\0" in text:
                raise HttpError(400, "the text holds a character that cannot be saved")
            try:
                new = (("\ufeff" if bom else "") + text).encode(enc)
            except UnicodeEncodeError as e:
                raise HttpError(400, f"the character {e.object[e.start]!r} cannot be saved: this file is not UTF-8")
            if new == data:
                raise HttpError(400, "nothing was changed")
            bad = _python_error(new, p.name) if p.suffix.lower() == ".py" and q.get("force") != "1" else ""
            if bad:
                raise HttpError(422, bad)
            if key == "x-layers" and p.suffix.lower() in CSV_EXT:
                t = _Csv(new, p.name)
                problems = _list_problems(p.name, t.header, [(f"Row {n}", f) for n, f in t.rows().items()])
                if problems:
                    raise HttpError(400, _first(problems))
            _replace_file(key, parts, p, new, who)
        except UnicodeDecodeError:
            raise HttpError(400, "bad request")
        except ValueError as e:
            raise HttpError(400, str(e))
        except OSError as e:
            raise HttpError(500, f"not saved: {_x_why(e)}")
    if key == "x-layers":
        _layers_changed()
    audit(who, "file edited", target=_x_id(key, parts), size=len(new), before=len(data))
    return {"ok": True, "size": len(new)}


def _first(problems):
    return "\n".join(problems[:20]) + (f"\n… and {len(problems) - 20} more" if len(problems) > 20 else "")


def demo_file_view(q):
    data = _demo_text("ddl:" + q.get("id", ""))
    size = len(data)
    start, end = (max(0, size - CHUNK), size) if q.get("tail") == "1" else (_qint(q.get("start")) or 0, _qint(q.get("end")))
    return {"file": q.get("id", ""), "editable": False, "why": "Read-only here.", "lines": data.count(b"\n"), **_slice_range(lambda o, n: data[o:o + n], size, start, end, exact=q.get("exact") == "1"), "mtime": time.time()}


# ---------------------------------------------------------------- Excel files as a table (8.58): read, and in the File Explorer edit and save
# A save changes the XML of the changed cells only. Styles, formulas, charts, pictures, other sheets and everything else in the file stay as they are.
XLSX_XML_MAX = 300 * 10 ** 6
_XL_ROW = re.compile(rb"<row\b([^>]*?)(?:/>|>(.*?)</row>)", re.S)
_XL_CELL = re.compile(rb"<c\b([^>]*?)(?:/>|>(.*?)</c>)", re.S)
_XL_ATTR = re.compile(rb'([\w:]+)="([^"]*)"')
_XL_FAST = re.compile(rb'<c r="([A-Z]+)\d+"(?: s="(\d+)")?(?: t="(\w+)")?(?:/>|>(.*?)</c>)', re.S)          # how nearly every program writes a cell
_XL_F = re.compile(rb"<f\b[^>]*?(?:/>|>(.*?)</f>)", re.S)
_XL_REF = re.compile(rb"([A-Z]{1,3})(\d+)")
_XL_V = re.compile(rb"<v\b[^>]*?>(.*?)</v>", re.S)
_XL_T = re.compile(rb"<t\b[^>]*?(?:/>|>(.*?)</t>)", re.S)
_XL_NUM = re.compile(r"-?(?:0|[1-9]\d*)(?:\.\d+)?(?:[eE][+-]?\d+)?")
_XL_DATES = {*range(14, 23), *range(27, 37), *range(45, 48), *range(50, 59)}          # the built-in date and time formats
_XL_BAD = re.compile("[\x00-\x08\x0b\x0c\x0e-\x1f\ud800-\udfff\ufffe\uffff]")
_XL_CACHE, _XL_LOCK = {}, threading.Lock()


def _xl_text(b):
    """Text of an XML element of a cell: entities and the _x000D_ notation of Excel."""
    s = b.decode("utf-8")
    if "&" in s:
        s = html.unescape(s)
    return re.sub(r"_x([0-9A-Fa-f]{4})_", lambda m: chr(int(m.group(1), 16)), s) if "_x" in s else s


def _xl_col(letters):
    n = 0
    for c in letters:
        n = n * 26 + c - 64
    return n - 1


def _xl_letters(i):
    s, i = "", i + 1
    while i:
        i, k = divmod(i - 1, 26)
        s = chr(65 + k) + s
    return s


def _xl_target(z, name):
    """(sheet names, chosen name, file of its XML, workbook XML)."""
    from xml.etree import ElementTree as ET
    ns, rel = "{http://schemas.openxmlformats.org/spreadsheetml/2006/main}", "{http://schemas.openxmlformats.org/officeDocument/2006/relationships}id"
    raw = z.read("xl/workbook.xml")
    sheets = [(s.get("name", ""), s.get(rel)) for s in ET.fromstring(raw).iter(ns + "sheet")]
    rels = {x.get("Id"): x.get("Target", "") for x in ET.fromstring(z.read("xl/_rels/workbook.xml.rels"))}
    have = [(n, rels[i].lstrip("/")) for n, i in sheets if "worksheets/" in rels.get(i, "")]        # no chart sheets
    if not have:
        return [], "", "", raw
    n, f = next((x for x in have if x[0] == name), have[0])
    return [x[0] for x in have], n, f if f.startswith("xl/") else "xl/" + f, raw


class _Sheet:
    """One sheet of an .xlsx file. rows: [(row number of Excel, [cell texts])] without empty rows; locked: {row number: [columns with a formula or inside a merged cell]}."""

    def __init__(self, path, name):
        with zipfile.ZipFile(path) as z:
            self.names, self.name, self.file, self.book = _xl_target(z, name)
            self.rows, self.locked, self.why, self.hint, self.last = [], {}, "", {}, 0
            if not self.file:
                return
            if z.getinfo(self.file).file_size > XLSX_XML_MAX or sum(i.file_size for i in z.infolist()) > 3 * XLSX_XML_MAX:
                raise ValueError("this sheet is too large to show here; download the file")
            self.xml, parts = z.read(self.file), set(z.namelist())
            self.sst = self._strings(z) if "xl/sharedStrings.xml" in parts else []
            self.dates = self._dates(z.read("xl/styles.xml")) if "xl/styles.xml" in parts else {}
        a, b = self.xml.find(b"<sheetData"), self.xml.find(b"</sheetData>")
        self.span = (self.xml.find(b">", a) + 1, b) if 0 <= a < b else None
        self.tail = self.xml[b:] if self.span else b""       # what follows the rows: merged cells, links, drop-down lists ...
        head = self.xml[:200].lower()
        if b"<worksheet" not in self.xml or (b"encoding=" in head and b"utf-8" not in head) or (self.span is None and b"<sheetData/>" not in self.xml):
            self.why, self.span = "This file was written in a form that cannot be edited here.", None            # a prefix for every element: read it as before
            self.rows = [(i + 1, x) for i, x in enumerate(_xlsx_rows(path, self.name))]
            return
        self._read()
        if any(x.startswith("_xmlsignatures/") for x in parts):
            self.why = "This file is signed: a change would break the signature."
        elif b"<sheetProtection" in self.xml:
            self.why = "This sheet is protected in Excel."

    @staticmethod
    def _strings(z):
        out = []
        for m in re.finditer(rb"<si\b[^>]*?(?:/>|>(.*?)</si>)", z.read("xl/sharedStrings.xml"), re.S):
            body = re.sub(rb"<rPh\b.*?</rPh>", b"", m.group(1) or b"", flags=re.S)
            out.append("".join(_xl_text(x or b"") for x in _XL_T.findall(body)))
        return out

    def _dates(self, xml):
        """{style number: 'd' date, 't' time, 'dt' both} from the number formats."""
        kinds = {}
        for a in re.findall(rb"<numFmt\b([^>]*)/?>", xml):
            d = dict(_XL_ATTR.findall(a))
            code = re.sub(r'"[^"]*"|\\.|\[(?!h+\]|m+\]|s+\])[^\]]*\]|_.|\*.', "", html.unescape(d.get(b"formatCode", b"").decode("utf-8"))).lower().partition(";")[0]
            if re.search(r"\[[hms]+\]", code) or not re.search(r"[ymdhs]", code) or "general" in code:
                continue
            clock = bool(re.search(r"[hs]", code))
            day = bool(re.search(r"[yd]", code)) or not clock
            kinds[int(d.get(b"numFmtId", b"0"))] = "dt" if day and clock else "d" if day else "t"
        out, m = {}, re.search(rb"<cellXfs\b.*?</cellXfs>", xml, re.S)
        for i, a in enumerate(re.findall(rb"<xf\b([^>]*)>", m.group(0)) if m else []):
            f = int(dict(_XL_ATTR.findall(a)).get(b"numFmtId", b"0"))
            k = kinds.get(f) or ({22: "dt", 18: "t", 19: "t", 20: "t", 21: "t", 45: "t", 46: None, 47: "t"}.get(f, "d") if f in _XL_DATES else None)
            if k:
                out[str(i).encode()] = k
        return out

    @property
    def epoch(self):
        return datetime(1904, 1, 1) if re.search(rb'<workbookPr\b[^>]*date1904="(?:1|true)"', self.book) else datetime(1899, 12, 30)

    def value(self, at, body):
        """(text, kind) of a cell. kind: s text, n number, d / t / dt date and time, b true or false, e error, '' empty."""
        kind = at.get(b"t", b"n")
        if kind == b"inlineStr":
            return "".join(_xl_text(x or b"") for x in _XL_T.findall(re.sub(rb"<rPh\b.*?</rPh>", b"", body or b"", flags=re.S))), "s"
        m = _XL_V.search(body or b"")
        v = m.group(1) if m else b""
        if not v:
            return "", ""
        if kind == b"s":
            return self.sst[int(v)], "s"
        if kind == b"b":
            return "TRUE" if v.strip() == b"1" else "FALSE", "b"
        s = _xl_text(v)
        if kind != b"n":
            return s, "e" if kind == b"e" else "s"
        day = self.dates.get(at.get(b"s"))
        if day:
            try:
                x = self.epoch + timedelta(seconds=round(float(s) * 86400))
                if day != "t" and not (float(s) == int(float(s)) and day == "d") and (x.hour or x.minute or x.second):
                    return x.strftime("%Y-%m-%d %H:%M:%S" if x.second else "%Y-%m-%d %H:%M"), "dt"
                return (x.strftime("%H:%M:%S") if day == "t" and float(s) < 1 else x.strftime("%Y-%m-%d")), "t" if day == "t" and float(s) < 1 else "d"
            except (ValueError, OverflowError):
                pass
        if len(s) > 15 and "." in s:                          # 0.30000000000000004 is shown as Excel shows it
            try:
                s = f"{float(s):.15g}"
            except ValueError:
                pass
        return s, "n"

    def cells(self, body):
        """[(column, attributes, inner XML, whole XML)] of a row."""
        out, col = [], -1
        for m in _XL_CELL.finditer(body or b""):
            at = dict(_XL_ATTR.findall(m.group(1)))
            ref = _XL_REF.fullmatch(at.get(b"r", b""))
            if ref is None:
                self.why = self.why or "This file was written in a form that cannot be edited here."
            col = _xl_col(ref.group(1)) if ref else col + 1
            out.append((col, at, m.group(2), m.group(0)))
        return out

    def _read(self):
        n, cols = 0, {}
        for m in _XL_ROW.finditer(self.xml, *self.span) if self.span else ():
            r = dict(_XL_ATTR.findall(m.group(1))).get(b"r")
            if r is None:
                self.why = self.why or "This file was written in a form that cannot be edited here."
            n = int(r) if r else n + 1
            row, lock, raw = [], [], m.group(2) or b""
            quick = _XL_FAST.findall(raw)
            cells = [(cols.get(a) if a in cols else cols.setdefault(a, _xl_col(a)), {b"s": s, b"t": k or b"n"}, x) for a, s, k, x in quick] if len(quick) == raw.count(b"<c ") else [x[:3] for x in self.cells(raw)]
            for col, at, body in cells:
                if at[b"t"] == b"s" if b"t" in at else False:                              # most cells
                    v = _XL_V.search(body)
                    text, kind = (self.sst[int(v.group(1))], "s") if v else ("", "")
                else:
                    text, kind = self.value(at, body)
                if body and not text and b"<f" in body:                                     # never calculated: show the formula
                    text = "=" + _xl_text(_XL_F.search(body).group(1) or b"")
                if text:
                    row += [""] * (col + 1 - len(row))
                    row[col] = text
                    if self.rows and kind and col not in self.hint:                         # not from the header
                        self.hint[col] = kind
                if body and b"<f" in body:
                    lock.append(col)
            self.last = max(self.last, n)
            if row:
                self.rows.append((n, row))
            if lock:
                self.locked[n] = lock
        merged = re.findall(rb'<mergeCell\b[^>]*ref="([A-Z]+)(\d+):([A-Z]+)(\d+)"', self.tail)
        for a, r1, b, r2 in merged[:2000]:
            for r in range(int(r1), min(int(r2), int(r1) + 500) + 1):
                self.locked.setdefault(r, []).extend(c for c in range(_xl_col(a), min(_xl_col(b), _xl_col(a) + 100) + 1) if (r, c) != (int(r1), _xl_col(a)))

    def no_delete(self, path):
        """Why rows cannot be deleted ('' = they can): what points to rows would point to the wrong ones."""
        names = re.findall(rb"<definedName\b([^>]*)>", self.book)
        if any(x in self.tail for x in (b"<mergeCells", b"<hyperlinks", b"<drawing", b"<legacyDrawing", b"<tableParts", b"<rowBreaks", b"<picture")) or any(b'name="_xlnm.' not in x for x in names):
            return NO_DELETE
        name = self.name.replace("'", "''")
        with zipfile.ZipFile(path) as z:                      # formulas of this sheet, and formulas and charts elsewhere that name it
            for x in z.namelist():
                if x == self.file and _XL_F.search(z.read(x)):
                    return NO_DELETE
                if x != self.file and x.endswith(".xml") and x.startswith(("xl/worksheets/", "xl/charts/", "xl/pivotCache/")) and name in html.unescape(z.read(x).decode("utf-8", "replace")):
                    return NO_DELETE
        return ""

    # ---- save
    def new_cell(self, ref, style, text, kind):
        """The XML of a cell with this text. A cell with a date format takes a date, else the kind of the cell before counts: a number stays a number, a text a text."""
        day = self.dates.get(style)
        s = b' s="' + style + b'"' if style else b""
        if text == "":
            return b'<c r="' + ref + b'"' + s + b"/>" if s else b""
        if not day and kind in ("n", "") and _XL_NUM.fullmatch(text) and len(re.sub(r"\D", "", text.lower().partition("e")[0]).lstrip("0")) <= 15:
            return b'<c r="' + ref + b'"' + s + b"><v>" + text.encode() + b"</v></c>"
        if day:
            for f in ("%Y-%m-%d", "%Y-%m-%d %H:%M", "%Y-%m-%d %H:%M:%S") + (("%H:%M:%S", "%H:%M") if day == "t" else ()):
                try:
                    x = datetime.strptime(text, f)
                except ValueError:
                    continue
                d = timedelta(hours=x.hour, minutes=x.minute, seconds=x.second) if f.startswith("%H") else x - self.epoch
                return b'<c r="' + ref + b'"' + s + b"><v>" + f"{d.days + d.seconds / 86400:.10f}".rstrip("0").rstrip(".").encode() + b"</v></c>"
        if not day and kind == "b" and text.upper() in ("TRUE", "FALSE"):
            return b'<c r="' + ref + b'"' + s + b' t="b"><v>' + (b"1" if text.upper() == "TRUE" else b"0") + b"</v></c>"
        if _XL_BAD.search(text):
            raise HttpError(400, "the text holds a character that cannot be saved in an Excel file")
        if len(text) > 32767:
            raise HttpError(400, "a cell of Excel holds at most 32,767 characters")
        x = re.sub(r"_(?=x[0-9A-Fa-f]{4}_)", "_x005F_", text).replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;").replace("\r", "&#13;")
        return b'<c r="' + ref + b'"' + s + b' t="inlineStr"><is><t xml:space="preserve">' + x.encode("utf-8") + b"</t></is></c>"

    def edit(self, changed, deleted, added):
        """The new XML of the sheet. changed: {row number: fields}, deleted: {row numbers}, added: [fields]."""
        old, out, gone, last, wide = dict(self.rows), [], 0, None, 0
        a, b = self.span
        at = a
        for m in _XL_ROW.finditer(self.xml, a, b):
            n = int(dict(_XL_ATTR.findall(m.group(1)))[b"r"])
            out.append(self.xml[at:m.start()])
            at = m.end()
            if n in deleted:
                gone += 1
                continue
            raw = m.group(0)
            if n in old:
                last = m.group(2)
            if n in changed:
                want, had, cells = changed[n], old[n], {c: (x, body, whole) for c, x, body, whole in self.cells(m.group(2))}
                for c in range(max(len(want), len(had))):
                    v, w = want[c] if c < len(want) else "", had[c] if c < len(had) else ""
                    if v == w:
                        continue
                    if c in self.locked.get(n, ()):
                        raise HttpError(400, f"Row {n}: the cell in column {_xl_letters(c)} has a formula or belongs to a merged cell and cannot be changed here")
                    x, body, _ = cells.get(c, ({}, b"", b""))
                    kind = self.value(x, body)[1] or self.hint.get(c, "")
                    cells[c] = (x, body, self.new_cell(f"{_xl_letters(c)}{n}".encode(), x.get(b"s", b""), v, kind))
                    wide = max(wide, c)
                raw = b"<row" + re.sub(rb'\s+spans="[^"]*"', b"", m.group(1)).rstrip(b"/") + b">" + b"".join(cells[c][2] for c in sorted(cells)) + b"</row>"
            if gone:
                raw = re.sub(rb'(<row\b[^>]*?\br=")\d+"', lambda k: k.group(1) + str(n - gone).encode() + b'"', raw, count=1)
                raw = re.sub(rb'(<c\b[^>]*?\br="[A-Z]+)\d+"', lambda k: k.group(1) + str(n - gone).encode() + b'"', raw)
            out.append(raw)
        out.append(self.xml[at:b])
        style, n = {c: x.get(b"s", b"") for c, x, _, _ in self.cells(last)}, self.last - gone
        for f in added:
            n += 1
            out.append(f'<row r="{n}">'.encode() + b"".join(self.new_cell(f"{_xl_letters(c)}{n}".encode(), style.get(c, b""), v, self.hint.get(c, "")) for c, v in enumerate(f)) + b"</row>")
            wide = max([wide] + [c for c, v in enumerate(f) if v])
        head, tail = self.xml[:a], self.xml[b:]
        d = re.search(rb'<dimension ref="([A-Z]+)(\d+)(?::([A-Z]+)(\d+))?"', head)
        if d:
            ref = d.group(1) + d.group(2) + b":" + _xl_letters(max(wide, _xl_col(d.group(3) or d.group(1)))).encode() + str(max(n, int(d.group(2)))).encode()
            head = head[:d.start()] + b'<dimension ref="' + ref + b'"' + head[d.end():]
        if deleted:                                           # filters, colours by rule and drop-down lists move up with their rows
            cut = sorted(deleted)

            def up(k):
                return k.group(1) + str(max(1, int(k.group(2)) - bisect.bisect_left(cut, int(k.group(2))))).encode()
            tail = re.sub(rb'\b(?:sqref|ref)="[^"]*"', lambda k: re.sub(rb"([A-Z]+)(\d+)", up, k.group(0)), tail)
        return head + b"".join(out) + tail


NO_DELETE = "Rows cannot be deleted in this sheet: formulas, merged cells, links, pictures, charts or a table would point to the wrong rows."


def _sheet(p, name):
    """The sheet of a file, kept until another one is asked for: a window loads it in parts."""
    s = p.stat()
    key = (str(p), s.st_mtime_ns, s.st_size, name)
    with _XL_LOCK:
        if _XL_CACHE.get("key") != key:
            try:
                v = _Sheet(p, name)
                v.xml, v.sst = b"", []                        # not needed to show the rows
                _XL_CACHE.update(key=key, v=v)
            except (zipfile.BadZipFile, KeyError, IndexError, SyntaxError, UnicodeDecodeError):
                raise ValueError("this is not a valid Excel file")
        return _XL_CACHE["v"]


def _part(rows, q):
    """The rows from `offset` on, `limit` of them (0 or nothing = all)."""
    off, lim = _qint(q.get("offset")) or 0, _qint(q.get("limit"))
    return rows[off:off + lim] if lim else rows[off:]


def sheet_view(q):
    fid = str(q.get("id", ""))
    p = file_path(fid)
    if p is None or p.suffix.lower() != ".xlsx":
        return {"error": "workbook not found"}
    s = _sheet(p, q.get("sheet") or "")
    if not s.file:
        return {"sheets": [], "header": [], "rows": [], "total": 0, "editable": False, "why": "", "note": ""}
    ok, why, note = _x_rights(fid)
    why = why or s.why
    head = s.rows[0] if s.rows else (0, [])
    part = _part(s.rows[1:], q)
    small = p.stat().st_size <= EDIT_MAX
    edit = ok and not why and small and bool(head[1])
    return {"sheets": s.names, "sheet": s.name, "header": head[1], "rows": [[n, *r] for n, r in part], "total": max(0, len(s.rows) - 1), "offset": _qint(q.get("offset")) or 0, "size": p.stat().st_size,
            "sha": hashlib.sha256(p.read_bytes()).hexdigest() if edit else "", "editable": ok and not why and bool(head[1]), "why": why, "note": note,
            "locked": {n: s.locked[n] for n, _ in part if n in s.locked}, "nodelete": s.no_delete(p) if edit and q.get("edit") == "1" else ""}


def sheet_save(body, who):
    """Saves the changed cells and rows of one sheet. Refused like a CSV file: a job is running, or the file changed meanwhile."""
    key, parts, p = _save_target(body.get("id"), lambda p: p.suffix.lower() == ".xlsx")
    with X_LOCK:
        _x_check_busy()
        try:
            _same_file(p, body.get("sha"))
            s = _Sheet(p, str(body.get("sheet") or ""))
            if s.name != body.get("sheet") or s.why or not s.rows:
                raise HttpError(400, s.why or "this sheet is not in the file")
            changed, deleted, added = _table_changes(body, dict(s.rows[1:]), len(s.rows[0][1]))
            if deleted and s.no_delete(p):
                raise HttpError(400, NO_DELETE)
            want = [r if n not in changed else changed[n] for n, r in s.rows if n not in deleted] + added
            xml, buf, calc = s.edit(changed, deleted, added), io.BytesIO(), bool(s.locked)
            with zipfile.ZipFile(p) as z, zipfile.ZipFile(buf, "w") as out:
                for i in z.infolist():
                    data = xml if i.filename == s.file else z.read(i)
                    calc = calc or i.filename == "xl/calcChain.xml"
                    if i.filename == "xl/workbook.xml" and (calc or "xl/calcChain.xml" in z.namelist()) and b"fullCalcOnLoad" not in data:
                        data = re.sub(rb"<calcPr\b", b'<calcPr fullCalcOnLoad="1"', data, count=1)          # Excel calculates the formulas again when it opens the file
                    out.writestr(i, data)
            new = buf.getvalue()
            tmp = p.with_name(f".check-{secrets.token_hex(8)}.part")
            try:                                              # must read back exactly as it was typed
                tmp.write_bytes(new)
                got = [r for _, r in _Sheet(tmp, s.name).rows]
            finally:
                tmp.unlink(missing_ok=True)
            trim = [x for x in (_xl_trim(r) for r in want) if x]
            if len(got) != len(trim) or not all(len(g) == len(w) and all(a == b or _xl_same(a, b) for a, b in zip(g, w)) for g, w in zip(got, trim)):
                raise HttpError(500, "the file would not read back as you see it; nothing was saved")
            _replace_file(key, parts, p, new, who)
        except (zipfile.BadZipFile, KeyError, IndexError, SyntaxError):
            raise HttpError(400, "this is not a valid Excel file")
        except ValueError as e:
            raise HttpError(400, str(e))
        except OSError as e:
            raise HttpError(500, f"not saved: {_x_why(e)}")
    audit(who, "file edited", target=_x_id(key, parts), sheet=s.name, changed=len(changed), added=len(added), deleted=len(deleted))
    return {"ok": True, "size": len(new)}


def _xl_trim(r):
    r = list(r)
    while r and not r[-1]:
        r.pop()
    return r


def _xl_same(a, b):
    """1.50 is saved as the number 1.5, and 2026-01-02 00:00 as the date 2026-01-02."""
    try:
        return float(a) == float(b)
    except ValueError:
        a, b = a.upper(), b.upper()
        return bool(re.match(r"\d", a)) and re.sub(r"( 00:00)?(:00)?$", "", a) == re.sub(r"( 00:00)?(:00)?$", "", b) or a == b and a in ("TRUE", "FALSE")


def demo_sheet_view(q):
    keys = [k for k in _demo_catalog() if {"bronze", "silver"} <= set(_demo_has(k))]
    rows = [[i + 2, s, t, str(n), str(n - (i % 97 == 5)), str(int(i % 97 == 5))] for i, (s, t) in enumerate(keys) for n in [_demo_size((s, t))]]
    return {"sheets": ["Summary", "Reconcile"], "sheet": q.get("sheet") or "Summary", "header": ["schema", "table", "rows_bronze", "rows_silver", "difference"], "rows": _part(rows, q), "total": len(rows), "offset": _qint(q.get("offset")) or 0,
            "size": 48211, "sha": "", "editable": False, "why": "Read-only here.", "note": "", "locked": {}, "nodelete": ""}


# ---------------------------------------------------------------- CSV files as a table (8.41): read, and in the File Explorer edit and save
CSV_EXT = {".csv", ".tsv"}
CSV_EDIT_MAX, CSV_ROWS, CSV_LINE_MAX, CSV_SCAN_S = EDIT_MAX, 500, 4 << 20, 2.0


class _Csv:
    """A CSV text as records [(raw text, fields)]. The raw text of a record that nobody changed is written back as it was."""

    def __init__(self, data, name):
        if b"\0" in data:
            raise ValueError("this file cannot be shown as a table (it is not UTF-8 text)")
        self.enc = _csv_encoding(data)
        text = data.decode(self.enc)
        self.bom = text.startswith("\ufeff")
        self.text = text[1:] if self.bom else text
        self.delim = _csv_delim(name, self.text.partition("\n")[0])
        try:
            self.recs = _csv_records(self.text, self.delim)
        except csv.Error as e:
            raise ValueError(f"this file cannot be shown as a table: {e}")
        self.head = next((i for i, (_, f) in enumerate(self.recs) if f), None)
        self.header = self.recs[self.head][1] if self.head is not None else []
        self.eol = _csv_eol(self.recs[0][0]) or "\n" if self.recs else "\n"

    def rows(self):
        """{number: fields} of the data rows. The number is the row of the file as a spreadsheet shows it (the header is usually row 1)."""
        return {i + 1: f for i, (_, f) in enumerate(self.recs) if f and i != self.head}


def _csv_encoding(data):
    try:
        data.decode("utf-8")
        return "utf-8"
    except UnicodeDecodeError:
        return "latin-1"                                       # every byte can be read and written back


def _csv_delim(name, line):
    if name.lower().endswith(".tsv"):
        return "\t"
    line = re.sub(r'"[^"]*"', "", line)
    return max(",;|\t", key=line.count)                       # a tie, or none at all: the comma


def _csv_eol(raw):
    return "\r\n" if raw.endswith("\r\n") else raw[-1:] if raw[-1:] in ("\n", "\r") else ""


def _csv_records(text, delim):
    lines, out, at = list(io.StringIO(text, newline="")), [], 0
    rd = csv.reader(lines, delimiter=delim)
    for row in rd:
        out.append(("".join(lines[at:rd.line_num]), row))
        at = rd.line_num
    return out


_CSV_QUOTED = re.compile(r'"(?:[^"]|"")*"')


def _csv_quotes(raw, delim, n):
    """Which of the n fields of a record are written in quotes."""
    out, i = [], 0
    while len(out) < n:
        m = _CSV_QUOTED.match(raw, i)
        out.append(bool(m))
        j = raw.find(delim, m.end() if m else i)
        if j < 0:
            break
        i = j + 1
    return out + [False] * (n - len(out))


def _csv_line(fields, quotes, delim, eol):
    def cell(v, q):
        return '"' + v.replace('"', '""') + '"' if q or any(x in v for x in (delim, '"', "\n", "\r")) else v
    if fields == [""]:
        return '""' + eol                                      # an empty line would not be a row
    return delim.join(cell(v, q) for v, q in zip(fields, quotes)) + eol


def _csv_edit(t, changed, deleted, added):
    """The new text. changed: {number: fields}, deleted: {numbers}, added: [fields]; only these records are written new."""
    rows, first = t.rows(), None
    out = []
    for i, (raw, fields) in enumerate(t.recs):
        n = i + 1
        if n in rows and first is None:
            first = _csv_quotes(raw, t.delim, len(fields))
        if n in deleted:
            continue
        if n in changed:
            new = changed[n]
            q = _csv_quotes(raw, t.delim, len(fields))
            raw = _csv_line(new, q + [bool(first) and all(first)] * (len(new) - len(q)), t.delim, _csv_eol(raw))
        out.append(raw)
    if added and out and not _csv_eol(out[-1]):
        out[-1] += t.eol
    quotes = [bool(first) and i < len(first) and first[i] for i in range(len(t.header))]
    out += [_csv_line(f, quotes, t.delim, t.eol) for f in added]
    text = "".join(out)
    if t.text and not _csv_eol(t.text) and _csv_eol(text):     # the file had no line end after its last row
        text = text[:-len(_csv_eol(text))]
    return text


def _csv_page(p, at, n, q):
    """CSV_ROWS records of a large file from byte `at` on (n = records before it); q: only records that contain the text, searched for CSV_SCAN_S at a time."""
    size = p.stat().st_size
    with open(p, "rb") as fh:
        enc = "utf-8"
        try:
            fh.read(1 << 20).decode("utf-8")
        except UnicodeDecodeError as e:
            enc = "utf-8" if e.start > (1 << 20) - 5 else "latin-1"
        pos = 0

        def lines():
            nonlocal pos
            while True:
                b = fh.readline(CSV_LINE_MAX)
                if not b:
                    return
                if len(b) >= CSV_LINE_MAX:
                    raise ValueError("this file cannot be shown as a table (a line is longer than 4 MB)")
                pos += len(b)
                yield b.decode(enc, "replace")
        fh.seek(0)
        first = fh.readline(CSV_LINE_MAX).decode(enc, "replace").lstrip("\ufeff")
        delim = _csv_delim(p.name, first)
        fh.seek(0)
        rows, more, end = [], False, time.time() + CSV_SCAN_S
        try:
            header = [x.lstrip("\ufeff") for x in next((r for r in csv.reader(lines(), delimiter=delim) if r), [])]
            if at:
                fh.seek(at)
                pos = at
            else:
                n = 1
            for r in csv.reader(lines(), delimiter=delim):
                n += 1
                if r and (not q or any(q in v.lower() for v in r)):
                    rows.append([n, *r])
                if len(rows) >= CSV_ROWS or time.time() > end:
                    more = pos < size
                    break
        except csv.Error as e:
            raise ValueError(f"this file cannot be shown as a table: {e}")
    return {"big": True, "header": header, "rows": rows, "next": [pos, n] if more else None, "at": pos, "size": size, "editable": False,
            "why": f"Files over {CSV_EDIT_MAX // 10 ** 6} MB cannot be edited here. Download the file to change it."}


def csv_view(q):
    fid = str(q.get("id", ""))
    p = file_path(fid)
    if p is None or p.suffix.lower() not in CSV_EXT:
        raise ValueError("file not found")
    if p.stat().st_size > CSV_EDIT_MAX:
        ok, why, _ = _x_rights(fid)
        d = _csv_page(p, _qint(q.get("at")) or 0, _qint(q.get("n")) or 0, (q.get("q") or "").strip().lower())
        return {**d, "can": ok, "why": why or d["why"]}
    data = p.read_bytes()
    t = _Csv(data, p.name)
    ok, why, note = _x_rights(fid)
    rows = list(t.rows().items())
    return {"header": t.header, "rows": [[n, *f] for n, f in _part(rows, q)], "total": len(rows), "size": len(data), "sha": hashlib.sha256(data).hexdigest(), "editable": ok and bool(t.header), "why": why, "note": note}


def demo_csv_view(q):
    rows = [[i + 2, s, t, str(_demo_size((s, t))), "OK" if i % 97 else "DIFF"] for i, (s, t) in enumerate(_demo_catalog())]
    return {"header": ["schema", "table", "rows", "status"], "rows": _part(rows, q), "total": len(rows), "size": 58000, "sha": "", "editable": False, "why": "Read-only here.", "note": ""}


def _table_changes(body, rows, width):
    """The checked input of a save: ({number: fields}, {numbers}, [fields]). rows: {number: fields} of the file, width: columns of its header."""

    def fields(f, low, high):
        if not isinstance(f, list) or not low <= len(f) <= high or not all(isinstance(v, str) and "\0" not in v for v in f):
            raise HttpError(400, "a changed row does not fit the columns of the file")
        return f
    try:
        changed = {int(n): f for n, f in body.get("changed") or []}
        deleted = {int(n) for n in body.get("deleted") or []}
        added = list(body.get("added") or [])
    except (TypeError, ValueError):
        raise HttpError(400, "invalid changes")
    if not (set(changed) | deleted) <= set(rows) or set(changed) & deleted:
        raise HttpError(400, "invalid changes")
    changed = {n: fields(f, len(rows[n]), max(width, len(rows[n]))) for n, f in changed.items()}
    changed = {n: f for n, f in changed.items() if f != rows[n]}
    added = [fields(f, width, width) for f in added]
    if not (changed or deleted or added):
        raise HttpError(400, "nothing was changed")
    return changed, deleted, added


def csv_save(body, who):
    """Saves the changes of the table editor. The version before goes to the trash. Refused: a job is running, the file changed meanwhile, a wrong table list."""
    key, parts, p = _save_target(body.get("id"), lambda p: p.suffix.lower() in CSV_EXT)
    with X_LOCK:
        _x_check_busy()
        try:
            data = _same_file(p, body.get("sha"), CSV_EDIT_MAX)
            t = _Csv(data, p.name)
            changed, deleted, added = _table_changes(body, t.rows(), len(t.header))
            text = _csv_edit(t, changed, deleted, added)
            want = [changed.get(n, f) for n, f in t.rows().items() if n not in deleted] + added
            labels = list(zip([f"Row {n}" for n in t.rows() if n not in deleted] + [f"New row {i + 1}" for i in range(len(added))], want))        # as the page numbers them
            recs = _csv_records(text, t.delim)
            if [f for _, f in recs if f] != ([t.header] + want):          # must read back exactly as it was typed
                raise HttpError(500, "the file would not read back as you see it; nothing was saved")
            problems = _list_problems(p.name, t.header, labels) if key == "x-layers" else []
            if problems:
                raise HttpError(400, _first(problems))
            try:
                new = (("\ufeff" if t.bom else "") + text).encode(t.enc)
            except UnicodeEncodeError as e:
                raise HttpError(400, f"the character {e.object[e.start]!r} cannot be saved: this file is not UTF-8")
            _replace_file(key, parts, p, new, who)
        except ValueError as e:
            raise HttpError(400, str(e))
        except OSError as e:
            raise HttpError(500, f"not saved: {_x_why(e)}")
    if key == "x-layers":
        _layers_changed()
    audit(who, "file edited", target=_x_id(key, parts), changed=len(changed), added=len(added), deleted=len(deleted))
    return {"ok": True, "size": len(new)}


def _list_problems(name, header, rows):
    """What is wrong in a table or object list of a layer. rows: [(label, fields)]; gives ['Row 5: ...']."""
    kind = next((k for k in ("tables", "objects") if name.endswith(f"_{k}.csv")), None)
    if kind is None or list_problems is None:
        return []
    return [f"{rows[i][0]}: {text}" for i, text in list_problems(kind, [dict(zip(header, f)) for _, f in rows])]


# ---------------------------------------------------------------- File Explorer: view, upload, download, delete and restore (Admin only)
# Ids are "<root>:<path in it>". Links are not listed and never followed. Deleted and replaced files go to X_TRASH and stay there until it is emptied.
X_ROOTS = (("x-oracle-in", "ORACLE", "inputs", "track_oracle/inputs"), ("x-oracle-out", "ORACLE", "outputs", "track_oracle/outputs"),
           ("x-vsam-in", "VSAM", "inputs", "track_vsam/inputs"), ("x-vsam-out", "VSAM", "outputs", "track_vsam/outputs"), ("x-layers", "MANIFEST", "manifest", "manifest"),
           ("x-fe", "FE DDL", "fe_ddl", "fe_ddl"), ("x-models", "DATA MODELS", "data_models", "data_models"), ("x-docs", "DOCS", "docs", "docs"))
X_READONLY = {"x-docs"}           # view and download only: the files come with every release
X_GENERATED = {"x-oracle-out", "x-vsam-out"}
X_KEEP = {"x-oracle-out": {"pre_load", "post_load", "oracle_metadata", "objects"}, "x-vsam-in": {"copybooks"}, "x-vsam-out": {"gen_ddl", "approvals"},
          "x-models": {"analysis", "config", "lineage"}}           # deleting one of these empties it: the steps expect the folder
_X_IN = TEXT_EXT | COPYBOOK_EXT | {".xlsx", ".gz", ".dat"}
X_UPLOAD = {"x-oracle-in": _X_IN, "x-vsam-in": _X_IN | {""}, "x-oracle-out": TEXT_EXT | {".xlsx"}, "x-vsam-out": TEXT_EXT | {".xlsx"}, "x-fe": {".sql"}, "x-layers": {".csv", ".bak", ".md", ".txt"}, "x-docs": set(),
            "x-models": {".py", ".sql", ".json", ".csv", ".md", ".txt", ".xlsx"}}
X_NOTE = {"x-oracle-out": "SWEEP writes this folder: a step can overwrite uploaded files, and later steps can need the files you delete.",
          "x-fe": "Names must be FE<number>_<description>.sql. Deleting a file does not undo it in a database. This folder is in git: commit the changes you want to keep.",
          "x-models": "Python files here run as programs on this server. This folder is in git: commit the changes you want to keep."}
X_NOTE["x-vsam-out"] = X_NOTE["x-oracle-out"]
X_NOTE["x-layers"] = "The steps read these lists: the tables and objects of each layer. Changes count from the next run on. Commit the lists you want to keep."
X_NOTE["x-docs"] = "Read-only: the documentation comes with every release."
X_ENV = {"x-fe": ("SWEEP_FE_DDL_DIR", "SWEEP_FWD_DDL_DIR"), "x-models": ("SWEEP_MODELS_DIR",)}
X_MAX_FILE, X_MAX_FILES, X_MAX_LIST, X_SPARE = 2 * 10 ** 9, 500, 5000, 200 * 10 ** 6
X_LOCK = threading.RLock()
X_ZIPS = {}                      # token -> (expires, user, [(path, name in the zip)], file name)
_X_DEMO = {}
_X_BAD = re.compile(r'[\x00-\x1f\\:*?"<>|]')


def _x_base():
    """The repository; for --demo a temporary folder with sample files, so everything can be tried."""
    if not STATE["demo"]:
        return Path(BASE_DIR)
    with X_LOCK:
        if "dir" not in _X_DEMO:
            d = Path(tempfile.mkdtemp(prefix="sweep_ui_demo_"))
            atexit.register(shutil.rmtree, d, ignore_errors=True)
            _x_demo_files(d)
            _X_DEMO["dir"] = d
        return _X_DEMO["dir"]


def _x_demo_files(d):
    def put(name, data):
        p = d / name
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_bytes(data if isinstance(data, bytes) else data.encode("utf-8"))
        put.n += 1
        t = time.time() - 7000 * put.n
        os.utime(p, (t, t))
    put.n = 0
    cat, sql, models = _demo_catalog(), _demo_text("ddl:", 600), [m[0] for m in _demo_model_list()]
    csv_ = lambda head, rows: "".join(",".join(map(str, r)) + "\n" for r in [head, *rows])      # noqa: E731
    put("track_oracle/inputs/oracle_master_ddl.sql", sql)
    sheets = {"schema_mapping": [["schemaname", "sourcecompany", "brokername", "status"], *([s, c, "", "active"] for s, c in _DEMO_CO.items())],
              "copybook_mapping": [["filename", "copybook", "postgres_tablename", "korg", "pkey"], *([t.upper(), t.upper(), f"stg_{t}_v", "korg", "korg"] for t in _DEMO_VSAM.split())]}
    for name, sh in (("vsam_master_mapping.xlsx", sheets), ("vsam_master_overrides.xlsx", {"korg_overrides": [["sourcecompany", "filename", "korg", "pkey"], ["SWP", "ACHFILE", "korg", "korg"]]})):
        (d / "track_vsam/inputs").mkdir(parents=True, exist_ok=True)
        _x_demo_xlsx(d / "track_vsam/inputs" / name, sh)
    put("track_oracle/outputs/oracle_metadata/oracle_01_metadata_tables.csv", csv_(("owner", "table_name"), [(s.upper(), t.upper()) for (s, t), tr in cat.items() if tr == "oracle"]))
    put("track_oracle/outputs/oracle_02_s3_file_map.csv", csv_(("target_schema", "target_table", "s3_uri"), [(*k, _demo_uri(k, "2026-12-15", 1)) for k, tr in cat.items() if tr == "oracle"]))
    put("track_vsam/outputs/vsam_02_inventory.csv", csv_(("schema", "table", "s3_filename"), [(*k, _demo_uri(k, "2026-12-15").rsplit("/", 1)[1]) for k, tr in cat.items() if tr == "vsam"]))
    for no, name in _DEMO_FE.items():
        put(f"fe_ddl/FE{no}_{name}.sql", demo_fe_sql(f"FE{no}_{name}.sql")["sql"])
    for i, m in enumerate(models):
        put(f"data_models/{m}.py", '"""Data model script (demo)."""\nimport sys\n\n\ndef main():\n    print("demo")\n\n\nif __name__ == "__main__":\n    sys.exit(main())\n' * (i % 5 + 1))
    put("data_models/config/dm10_brokerglpair/hogan_broker_map.csv", "demo,file\n1,2\n" * 9)
    put(f"data_models/analysis/{models[0]}.analysis.md", f"# {models[0]}\n\nDemo text.\n")
    put(f"data_models/lineage/{models[0]}.lineage.json", "{}\n")
    for i, t in enumerate(("achfile", "customer_rec", "ftxref", "fund_master", "genledgeinterface")):
        put(f"track_vsam/inputs/copybooks/{t.upper()}.txt", "       01  RECORD-AREA.\n           05  KORG             PIC X(20).\n           05  ACCOUNT-NUMBER   PIC X(17).\n           05  AMOUNT           PIC S9(13)V99 COMP-3.\n" * (i % 7 + 1))
    for ly in ("silver", "diamond"):
        for i, s in enumerate(("bcs", "bss01104", "bss01105")):
            put(f"track_oracle/outputs/pre_load/{ly}/{s}_tables.sql", sql[:4000 + 9137 * i])
    put("track_oracle/outputs/post_load/silver/bcs_indexes.sql", sql[:3000])
    for s in ("bcs", "bss00098"):
        put(f"track_vsam/outputs/gen_ddl/silver/{s}.sql", "".join(f'CREATE TABLE {s}."{t}" (' + ", ".join(f"{c} {ty}" for c, ty, _ in _demo_columns((s, t))) + ");\n" for x, t in cat if x == s and cat[(x, t)] == "vsam"))
    for ly in LAYERS:
        put(f"manifest/{ly}_tables.csv", csv_(("track", "schema", "table", "promote_mode", "conflict_policy", "enabled", "kind", "parent"),
                                              [(tr, *k, "insert_only" if k[1] == "brokeraccountdetail" else "upsert", "source_wins", "true", "table", "") for k, tr in cat.items() if ly in _demo_has(k)]))
        put(f"manifest/{ly}_objects.csv", "object_type,schema,name,reads,source,enabled,note\nview,bcs,v_bank_broker,bcs.bank;bcs.broker,oracle_dump,true,\n")
    (d / "docs").mkdir(exist_ok=True)
    for f in (ROOT / "docs").glob("*.md"):
        shutil.copyfile(f, d / "docs" / f.name)


def _x_demo_xlsx(p, sheets):
    ns, rel = 'xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main"', "http://schemas.openxmlformats.org/officeDocument/2006/relationships"
    with zipfile.ZipFile(p, "w", zipfile.ZIP_DEFLATED) as z:
        z.writestr("xl/workbook.xml", f'<workbook {ns} xmlns:r="{rel}"><sheets>' + "".join(f'<sheet name="{n}" sheetId="{i}" r:id="rId{i}"/>' for i, n in enumerate(sheets, 1)) + "</sheets></workbook>")
        z.writestr("xl/_rels/workbook.xml.rels", '<Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships">' + "".join(
            f'<Relationship Id="rId{i}" Type="{rel}/worksheet" Target="worksheets/sheet{i}.xml"/>' for i in range(1, len(sheets) + 1)) + "</Relationships>")
        for n, rows in enumerate(sheets.values(), 1):
            body = "".join(f'<row r="{i}">' + "".join(f'<c r="{"ABCDEFGH"[j]}{i}" t="inlineStr"><is><t>{v}</t></is></c>' for j, v in enumerate(r)) + "</row>" for i, r in enumerate(rows, 1))
            z.writestr(f"xl/worksheets/sheet{n}.xml", f"<worksheet {ns}><sheetData>{body}</sheetData></worksheet>")


def _x_hidden(name):
    return name.startswith(".") or name == "__pycache__"


def _x_path(fid):
    """(root key, root folder, parts, path) of an id. Refuses everything that leaves the root, hidden names and links."""
    key, _, rel = str(fid).partition(":")
    sub = next((r[3] for r in X_ROOTS if r[0] == key), None)
    parts = [p for p in rel.split("/") if p]
    if sub is None or "\\" in rel or "\x00" in rel or any(_x_hidden(p) for p in parts):
        raise HttpError(400, "this path is not allowed")
    base = (_x_base() / sub).resolve()
    p = base
    for part in parts:
        p = p / part
        if p.is_symlink():
            raise HttpError(400, "links are not opened")
    if parts and base not in p.parents:
        raise HttpError(400, "this path is not allowed")
    return key, base, parts, p


def _x_id(key, parts):
    return f"{key}:{'/'.join(parts)}"


def _x_scan(d):
    """(folders, files) directly in d, as DirEntry lists sorted by name; no hidden names, no links."""
    try:
        with os.scandir(d) as it:
            e = sorted((x for x in it if not _x_hidden(x.name) and not x.is_symlink()), key=lambda x: x.name.lower())
    except OSError:
        return [], []
    return [x for x in e if x.is_dir()], [x for x in e if x.is_file()]


def _x_files(d):
    """Every file below d (path, stat)."""
    dirs, files = _x_scan(d)
    for f in files:
        try:
            yield Path(f.path), f.stat()
        except OSError:
            continue
    for s in dirs:
        yield from _x_files(s.path)


def _x_count(p):
    if p.is_file():
        return 1, p.stat().st_size
    n = size = 0
    for _, st in _x_files(p):
        n, size = n + 1, size + st.st_size
    return n, size


def _x_kind(name):
    ext = Path(name[:-4] if name.lower().endswith(".bak") else name).suffix.lower()
    return "sheet" if ext == ".xlsx" else "text" if ext in TEXT_EXT | COPYBOOK_EXT | {".py", ""} else ""


def _x_busy():
    """Names of the running jobs: files do not change under a job."""
    if STATE["demo"]:
        return []
    return [str(j.get("name")) for j in jobs() if j.get("alive")]


def _x_check_busy():
    b = _x_busy()
    if b:
        raise HttpError(409, f"Files cannot be changed while a job is running: {', '.join(b[:3])}{' …' if len(b) > 3 else ''}. Try again when it has finished.")


def _x_why(e):
    return e.detail if isinstance(e, HttpError) else (getattr(e, "strerror", None) or str(e) or type(e).__name__)[:200]


def _x_trash_dir():
    return _x_base() / ".sweep_trash"


def _x_trash():
    out = []
    try:
        ids = os.listdir(_x_trash_dir())
    except OSError:
        return out
    for i in ids:
        try:
            m = json.loads((_x_trash_dir() / i / "meta.json").read_text(encoding="utf-8"))
            if (_x_trash_dir() / i / "item").exists():
                out.append({k: m.get(k) for k in ("name", "from", "dir", "files", "size", "user", "time", "why")} | {"id": i})
        except (OSError, ValueError, AttributeError):
            continue
    return sorted(out, key=lambda m: -(m["time"] or 0))


def explorer_tree():
    def node(key, d, parts, label):
        dirs, files = _x_scan(d)
        kids = [node(key, s.path, parts + [s.name], s.name) for s in dirs]
        size = 0
        for f in files:
            with contextlib.suppress(OSError):
                size += f.stat().st_size
        return {"id": _x_id(key, parts), "label": label, "files": len(files) + sum(k["files"] for k in kids), "size": size + sum(k["size"] for k in kids), "dirs": kids}
    groups = []
    for key, title, label, sub in X_ROOTS:
        if not groups or groups[-1]["title"] != title:
            groups.append({"title": title, "roots": []})
        groups[-1]["roots"].append(node(key, (_x_base() / sub).resolve(), [], label))
    t = _x_trash()
    return {"groups": groups, "roots": {r[0]: r[3] for r in X_ROOTS}, "trash": {"items": len(t), "size": sum(m["size"] or 0 for m in t)}, "busy": _x_busy(), "max_file": 5 * 10 ** 6 if STATE["demo"] else X_MAX_FILE, "max_files": X_MAX_FILES}


def explorer_list(q):
    if q.get("dir") == "*":                                    # the start page: search in every folder
        files, more = [], False
        for key, _title, _label, sub in X_ROOTS:
            x = explorer_list({"dir": f"{key}:", "q": q.get("q") or ""}) if (q.get("q") or "").strip() else {"files": [], "more": False}
            files += [{**f, "root": sub, "readonly": x["readonly"]} for f in x["files"]]
            more = more or x["more"]
        return {"dir": "*", "path": "all folders", "dirs": [], "files": files[:X_MAX_LIST], "more": more or len(files) > X_MAX_LIST, "note": "", "readonly": False, "types": []}
    key, base, parts, d = _x_path(q.get("dir", ""))
    qs = (q.get("q") or "").strip().lower()
    row = lambda p, st: {"id": _x_id(key, list(p.relative_to(base).parts)), "name": p.relative_to(d).as_posix(), "size": st.st_size, "mtime": st.st_mtime, "kind": _x_kind(p.name)}  # noqa: E731
    dirs, files, more = [], [], False
    if qs:
        for p, st in _x_files(d):
            if qs in p.relative_to(d).as_posix().lower():
                if len(files) >= X_MAX_LIST:
                    more = True
                    break
                files.append(row(p, st))
    else:
        ds, fs = _x_scan(d)
        for s in ds:
            n, size = _x_count(Path(s.path))
            dirs.append({"id": _x_id(key, parts + [s.name]), "name": s.name, "files": n, "size": size, "mtime": s.stat().st_mtime, "keep": not parts and s.name in X_KEEP.get(key, ())})
        more = len(fs) > X_MAX_LIST
        for f in fs[:X_MAX_LIST]:
            with contextlib.suppress(OSError):
                files.append(row(Path(f.path), f.stat()))
    note = X_NOTE.get(key, "")
    other = next((os.environ[v] for v in X_ENV.get(key, ()) if os.environ.get(v)), "")
    if key == "x-layers" and not STATE["demo"] and manifest_dir().resolve() != base:
        note = f"SWEEP does not use this folder now: SWEEP_LAYERS_FILE points to {LAYERS_FILE}."
    if other and not STATE["demo"] and Path(other).resolve() != base:
        note = f"SWEEP does not use this folder now: {X_ENV[key][0]} points to {other}."
    return {"dir": _x_id(key, parts), "path": "/".join([next(r[3] for r in X_ROOTS if r[0] == key)] + parts), "dirs": dirs, "files": files, "more": more, "note": note, "readonly": key in X_READONLY,
            "types": sorted(x or "(no extension)" for x in X_UPLOAD[key])}


def _x_target(dir_id, rel, size):
    """Where an uploaded file goes; raises HttpError when it is not allowed."""
    names = str(rel or "").split("/")
    for n in names:
        if not n or _x_hidden(n) or _X_BAD.search(n) or n != n.strip() or n.endswith(".") or len(n.encode("utf-8", "replace")) > 200:
            raise HttpError(400, "this file name is not allowed")
    if len(names) > 12:
        raise HttpError(400, "too many subfolders")
    key, base, parts, d = _x_path(f"{dir_id}/{rel}" if not str(dir_id).endswith(":") else f"{dir_id}{rel}")
    if key in X_READONLY:
        raise HttpError(403, "this folder is read-only")
    ext = d.suffix.lower()
    if ext not in X_UPLOAD[key]:
        raise HttpError(400, f"{ext or 'files without an extension'} is not a file type of this folder" if ext else "files without an extension do not belong in this folder")
    limit = 5 * 10 ** 6 if STATE["demo"] else X_MAX_FILE
    if size > limit:
        raise HttpError(413, f"larger than {limit // 10 ** 6:,} MB")
    if d.is_dir():
        raise HttpError(409, "a folder with this name exists")
    q = base
    for n in parts[:-1]:
        q = q / n
        if q.exists() and not q.is_dir():
            raise HttpError(409, f"{n} is a file, not a folder")
    return key, base, parts, d


def explorer_check(body):
    """Before an upload: which files are refused, which exist already, is there room."""
    files = body.get("files")
    if not isinstance(files, list) or not files:
        raise HttpError(400, "no files")
    if len(files) > X_MAX_FILES:
        raise HttpError(400, f"at most {X_MAX_FILES} files at a time")
    _x_check_busy()
    refused, exists, total = [], [], 0
    for f in files:
        rel, size = str((f or {}).get("path") or ""), _int((f or {}).get("size"))
        try:
            p = _x_target(body.get("dir", ""), rel, size)[3]
            total += size
            if p.exists():
                exists.append(rel)
        except HttpError as e:
            refused.append({"path": rel, "why": e.detail})
    free = shutil.disk_usage(_x_base()).free
    if total + X_SPARE > free:
        raise HttpError(507, f"not enough disk space: {total // 10 ** 6:,} MB to upload, {free // 10 ** 6:,} MB free (200 MB must stay free)")
    return {"refused": refused, "exists": exists}


def explorer_upload(q, size, read, who):
    """One file from the request body: written beside the target under a hidden name, then moved in place."""
    key, base, parts, p = _x_target(q.get("dir", ""), q.get("path", ""), size)
    replace = q.get("replace") == "1"
    _x_check_busy()
    if p.exists() and not replace:
        raise HttpError(409, "the file exists already")
    if size + X_SPARE > shutil.disk_usage(_x_base()).free:
        raise HttpError(507, "not enough disk space")
    try:
        p.parent.mkdir(parents=True, exist_ok=True)
        for old in p.parent.glob(".upload-*.part"):            # left over from an upload that was cut off
            if time.time() - old.stat().st_mtime > 3600:
                old.unlink()
        tmp = p.parent / f".upload-{secrets.token_hex(8)}.part"
        try:
            left = size
            with open(tmp, "xb") as f:
                while left:
                    b = read(min(1 << 20, left))
                    if not b:
                        raise HttpError(400, "the upload was cut off")
                    f.write(b)
                    left -= len(b)
            with X_LOCK:
                _x_check_busy()                                # a job may have started during the upload
                _x_target(q.get("dir", ""), q.get("path", ""), size)
                had = p.exists()
                if had and not replace:
                    raise HttpError(409, "the file exists already")
                if had:
                    _x_to_trash(key, parts, p, who, "replaced")
                os.replace(tmp, p)
        finally:
            tmp.unlink(missing_ok=True)
    except OSError as e:
        raise HttpError(500, f"not saved: {_x_why(e)}")
    audit(who, "file replaced" if had else "file uploaded", target=_x_id(key, parts), size=size)
    return {"ok": True, "replaced": had}


def _x_to_trash(key, parts, p, who, why):
    """Moves a file or folder to the trash. A folder that the steps expect stays, empty."""
    is_dir = p.is_dir()
    n, size = _x_count(p)
    d = _x_trash_dir() / f"{int(time.time())}-{secrets.token_hex(6)}"
    d.mkdir(parents=True)
    (d / "meta.json").write_text(json.dumps({"name": p.name, "from": _x_id(key, parts), "dir": is_dir, "files": n, "size": size, "user": who.user, "time": time.time(), "why": why}), encoding="utf-8")
    try:
        if is_dir and len(parts) == 1 and parts[0] in X_KEEP.get(key, ()):
            (d / "item").mkdir()
            for c in list(p.iterdir()):
                if not c.name.startswith("."):
                    shutil.move(str(c), str(d / "item" / c.name))
        else:
            shutil.move(str(p), str(d / "item"))
    except OSError:
        if not (d / "item").exists():                          # nothing was moved
            shutil.rmtree(d, ignore_errors=True)
        raise
    return n


def _x_ids(body):
    ids = body.get("ids")
    if not isinstance(ids, list) or not ids or len(ids) > X_MAX_LIST or not all(isinstance(i, str) for i in ids):
        raise HttpError(400, "select files or folders first")
    ids = sorted(set(i.rstrip("/") for i in ids))
    have = set(ids)                                            # an item inside a selected folder goes with the folder
    return [i for i in ids if not any(i[:k] in have for k, c in enumerate(i) if c == "/")]


def explorer_delete(body, who):
    done, errors = 0, []
    with X_LOCK:
        _x_check_busy()
        for i in _x_ids(body):
            try:
                key, _, parts, p = _x_path(i)
                if not parts:
                    raise HttpError(400, "the main folders cannot be deleted")
                if key in X_READONLY:
                    raise HttpError(403, "this folder is read-only")
                if not p.exists():
                    raise HttpError(404, "not found")
                n = _x_to_trash(key, parts, p, who, "deleted")
                audit(who, "file deleted", target=i, files=n)
                done += 1
            except (HttpError, OSError) as e:
                errors.append({"name": i.partition(":")[2], "why": _x_why(e)})
    return {"done": done, "errors": errors}


def _x_trash_item(i):
    if not re.fullmatch(r"\d+-[0-9a-f]{12}", str(i)):
        raise HttpError(400, "not a trash item")
    d = _x_trash_dir() / i
    try:
        return d, json.loads((d / "meta.json").read_text(encoding="utf-8"))
    except (OSError, ValueError):
        raise HttpError(404, "not in the trash any more")


def _x_put_back(src, dst):
    """Moves src to dst; folders are merged. Files that exist at the destination stay in the trash. Returns how many."""
    if not dst.exists() and not dst.is_symlink():
        shutil.move(str(src), str(dst))
        return 0
    if not (src.is_dir() and dst.is_dir()) or dst.is_symlink():
        return 1
    left = sum(_x_put_back(c, dst / c.name) for c in list(src.iterdir()))
    if not left:
        src.rmdir()
    return left


def explorer_restore(body, who):
    done, errors = 0, []
    with X_LOCK:
        _x_check_busy()
        for i in _x_ids(body):
            name = i
            try:
                d, m = _x_trash_item(i)
                name = str(m["name"])
                key, _, parts, p = _x_path(m["from"])
                p.parent.mkdir(parents=True, exist_ok=True)
                if m.get("why") == "replaced" and p.is_file():         # the two versions change places
                    _x_to_trash(key, parts, p, who, "replaced")
                left = _x_put_back(d / "item", p)
                if left:
                    raise HttpError(409, f"{left} file(s) stay in the trash because a file with the same name exists in the folder")
                shutil.rmtree(d, ignore_errors=True)
                audit(who, "file restored", target=m["from"])
                done += 1
            except (HttpError, OSError, KeyError) as e:
                errors.append({"name": name, "why": _x_why(e)})
    return {"done": done, "errors": errors}


def explorer_purge(body, who):
    """Deletes trash items for good."""
    done, errors = 0, []
    with X_LOCK:
        for i in _x_ids(body):
            name = i
            try:
                d, m = _x_trash_item(i)
                name = str(m.get("name"))
                shutil.rmtree(d)
                audit(who, "trash item deleted for good", target=m.get("from"))
                done += 1
            except (HttpError, OSError) as e:
                errors.append({"name": name, "why": _x_why(e)})
    return {"done": done, "errors": errors}


def explorer_zip(body, who):
    """Prepares a zip of the selection; the browser then fetches it with the token."""
    items = [_x_path(i) for i in _x_ids(body)]
    if any(not p.exists() for _, _, _, p in items):
        raise HttpError(404, "a selected file does not exist any more; refresh the page")
    if len({(k, str(b)) for k, b, _, _ in items}) != 1:
        raise HttpError(400, "select items of one main folder")
    base = Path(os.path.commonpath([str(p.parent if parts else p) for _, _, parts, p in items]))
    files = []
    for _, _, _, p in items:
        files += [(p, p.relative_to(base).as_posix())] if p.is_file() else [(f, f.relative_to(base).as_posix()) for f, _ in _x_files(p)]
    if not files:
        raise HttpError(400, "the selected folders are empty")
    token, now = secrets.token_urlsafe(24), time.time()
    name = f"{items[0][3].name if len(items) == 1 else base.name}_{datetime.now():%Y%m%d_%H%M}.zip"
    with X_LOCK:
        for t in [t for t, z in X_ZIPS.items() if z[0] < now]:
            del X_ZIPS[t]
        X_ZIPS[token] = (now + 300, who.user, files, name)
    audit(who, "files downloaded", target=", ".join(_x_id(k, parts) for k, _, parts, _ in items)[:500], files=len(files))
    return {"token": token, "files": len(files)}


def x_write_zip(out, files):
    """Streams a zip, no temporary file. A file that cannot be read is named in _NOT_INCLUDED.txt."""
    missed = []
    with zipfile.ZipFile(out, "w", zipfile.ZIP_DEFLATED, compresslevel=1) as z:
        for p, name in files:
            try:
                f = open(p, "rb")
            except OSError as e:
                missed.append(f"{name}: {_x_why(e)}")
                continue
            with f:
                info = zipfile.ZipInfo.from_file(p, name, strict_timestamps=False)
                info.compress_type = zipfile.ZIP_DEFLATED
                with z.open(info, "w", force_zip64=info.file_size > 1 << 30) as t:
                    shutil.copyfileobj(f, t, 1 << 20)
        if missed:
            z.writestr("_NOT_INCLUDED.txt", "\n".join(missed) + "\n")


class _Chunked:
    """File object that writes HTTP chunks, so the browser notices a download that was cut off."""
    def __init__(self, w):
        self.w = w

    def write(self, b):
        if len(b):
            self.w.write(b"%x\r\n" % len(b) + bytes(b) + b"\r\n")
        return len(b)

    def flush(self):
        self.w.flush()


def _attachment(name):
    safe = re.sub(r'[^A-Za-z0-9 ._()+-]', "_", name)
    return {"Content-Disposition": f"attachment; filename=\"{safe}\"; filename*=UTF-8''{quote(name, safe='')}"}


# ---------------------------------------------------------------- monitor
MON = {"oracle": [], "vsam": []}      # samples taken while the Live Monitor tab is open (kept in memory, ~10 minutes)
MON_LOCK = threading.Lock()
MON_KEEP = 200


def _dur(sec):
    sec = int(max(0, sec or 0))
    d, r = divmod(sec, 86400)
    h, r = divmod(r, 3600)
    m, sc = divmod(r, 60)
    return (f"{d}d {h}h" if d else f"{h}h {m:02d}m" if h else f"{m}m {sc:02d}s" if m else f"{sc}s")


def _mon_eta(tracks, now=None):
    """Puts an estimate of the time left into each track, from the volume loaded since the page is open."""
    now = now or time.time()
    with MON_LOCK:
        for name, t in tracks.items():
            if "error" in t:
                continue
            g = MON[name]
            if not g or now - g[-1][0] >= 1:
                g.append((now, float(t.get("gb_loaded") or 0)))
                del g[:-MON_KEEP]
            first = next((x for x in g if x[1] < float(t.get("gb_loaded") or 0)), None)
            eta = None
            if first and now - first[0] >= 60 and float(t.get("gb_planned") or 0) > float(t.get("gb_loaded") or 0):
                per_s = (float(t["gb_loaded"]) - first[1]) / (now - first[0])
                if per_s > 0:
                    eta = _dur((float(t["gb_planned"]) - float(t["gb_loaded"])) / per_s)
            t["eta"] = eta


def monitor():
    """Track progress, volume, speed, runtime, what each worker loads and the last completed loads, normalised to the shape the UI draws."""
    from engine.monitor.sweep_metrics import get_track_metrics, get_top_completed, loading_workers
    js = jobs()

    def track(name):
        with DB_LOCK:
            m = _safe(get_track_metrics, name, js)
        if "error" in m:
            return m
        return {"pct": m.get("pct", 0), "done": m.get("files_loaded", 0), "total": m.get("files_planned", 0), "status": m.get("status"),
                "rows_loaded": m.get("rows_loaded", 0), "speed": m.get("speed", 0), "runtime": m.get("runtime"), "daemon": m.get("daemon"), "pid": m.get("pid"),
                "alive": bool(m.get("is_alive")), "unmanaged": bool(m.get("unmanaged")), "gb_loaded": m.get("gb_loaded", 0), "gb_planned": m.get("gb_planned", 0)}

    tr = {"oracle": track("oracle"), "vsam": track("vsam")}
    _mon_eta(tr)
    t = _safe(get_top_completed, 10)
    top = t if isinstance(t, dict) else [{"table": x.get("filename"), "uri": x.get("uri", ""), "track": x.get("track"), "rows": x.get("rows"), "dur": _dur(x.get("time", 0)), "rate": x.get("speed")} for x in t]
    return {"oracle": tr["oracle"], "vsam": tr["vsam"], "workers": _safe(loading_workers), "top": top, "now": datetime.now().isoformat(timespec="seconds"), "copy": copy_now()}


def copy_now():
    """The progress of a layer copy that runs now, or None."""
    from engine.core.sweep_platform import pid_alive
    from engine.core.sweep_common import ORACLE_REPORTS_DIR
    from engine.pipeline.sweep_copy import PROGRESS_FILE
    try:
        d = json.loads((ORACLE_REPORTS_DIR / PROGRESS_FILE).read_text(encoding="utf-8"))
        if d["status"] != "RUNNING" or not pid_alive(d["pid"]):
            return None
        sec, part = max(1, time.time() - d["started"]), min(1.0, d["bytes"] / d["bytes_total"]) if d["bytes_total"] else 0.0
        return {"from": d["from"], "to": d["to"], "step": d["step"], "text": d["text"], "pct": round(100 * part), "tables": d["tables"], "tables_total": d["tables_total"], "rows": d["rows"],
                "gb": round(d["bytes"] / 1e9, 1), "gb_total": round(d["bytes_total"] / 1e9, 1), "speed": round(d["rows"] / sec), "runtime": _dur(sec), "eta": _dur(sec / part - sec) if part > 0.02 and sec > 60 and d["step"] == 3 else ""}
    except (OSError, ValueError, KeyError, TypeError):
        return None


# ---------------------------------------------------------------- overview
def _layer_counts(ly):
    rows, last = _par(lambda: q(ly.name, "SELECT count(*) FILTER (WHERE NOT c.relispartition) AS tables, count(DISTINCT n.nspname) AS schemas, COALESCE(sum(s.n_live_tup), 0)::bigint AS rows FROM pg_class c "
                      f"JOIN pg_namespace n ON n.oid = c.relnamespace LEFT JOIN pg_stat_user_tables s ON s.relid = c.oid WHERE c.relkind IN ('r', 'p') AND {_OBJ_NS} AND {_NOT_EXT.format('pg_class', 'c')}"),
                      lambda: q(ly.name, f"SELECT run_id, status, finished_at::timestamp(0) AS at FROM {CTL_SCHEMA}.promote_log WHERE target_layer = {_lit(ly.name)} "
                      "ORDER BY id DESC LIMIT 1"))
    out = {"tables": _int(rows[0]["tables"]), "schemas": _int(rows[0]["schemas"]), "rows": _int(rows[0]["rows"]), "last_promote": last[0] if last else None}
    if not ly.extra and ly.upstream:                           # 8.54: an empty layer gets a copy of the layer before it by the next chain
        st = _ro(ly.name, "SELECT to_regnamespace('sweep_copy') IS NOT NULL AS part, (SELECT copied_at::timestamp(0)::text FROM sweep_ctl.layer_identity LIMIT 1) AS at")[0]
        out.update(empty=not out["tables"] and st["part"] != "t", unfinished=st["part"] == "t", copied_at=st["at"][:19])
    return out


def overview():
    lay = _layers()
    failed_sql = ("SELECT target_schema||'.'||target_table AS t, left(message,120) AS m FROM sweep_ctl.load_history WHERE status='FAILED' ORDER BY id DESC LIMIT 5")
    js, failed, kpi, *counts = _par(jobs, lambda: _safe(q, "bronze", failed_sql), lambda: _safe(_bronze_kpi), *[lambda ly=ly: _safe(_layer_counts, ly) for ly in lay])
    out = [{"name": ly.name, "database": ly.database, "upstream": ly.upstream, "extra": ly.extra, **c} for ly, c in zip(lay, counts)]
    return {"layers": out, "jobs": js[:8], "failed": failed if isinstance(failed, list) else [], "kpi": kpi}


def _bronze_kpi():
    r = q("bronze", "SELECT count(DISTINCT target_schema||'.'||target_table) FILTER (WHERE status='SUCCESS') AS ok_tables, "
                    "count(DISTINCT target_schema||'.'||target_table) FILTER (WHERE status='FAILED') AS failed_tables, "
                    "COALESCE(sum(rows_inserted+rows_updated),0)::bigint AS rows, COALESCE(sum(rows_rejected),0)::bigint AS rejected, "
                    "COALESCE(sum(s3_size),0)::bigint AS bytes FROM sweep_ctl.load_history WHERE source='s3'")[0]
    total = len(manifest_rows(_find_layer("bronze")))
    return {k: _int(v) for k, v in r.items()} | {"manifest_tables": total}


# ---------------------------------------------------------------- promote matrix
def promote_matrix(limit=12):
    limit = max(1, min(int(limit), 50))
    cells = {}

    def read(ly):
        return _safe(q, ly.name, "SELECT seq, bool_or(status='FAILED') AS failed, bool_and(status IN ('SUCCESS','OK','DONE','APPLIED')) AS ok, "
                                 "max(finished_at)::timestamp(0) AS at, count(*) AS tables, left(max(message) FILTER (WHERE status='FAILED'),160) AS err "
                                 f"FROM {CTL_SCHEMA}.promote_log WHERE target_layer = {_lit(ly.name)} AND seq IS NOT NULL GROUP BY seq ORDER BY seq DESC LIMIT {limit}")

    lay = _layers()[1:]
    for ly, rows in zip(lay, _par(*[lambda ly=ly: read(ly) for ly in lay])):
        if isinstance(rows, dict):
            cells[ly.name] = rows
            continue
        for r in rows:
            st = "failed" if r["failed"] in ("t", "true") else ("ok" if r["ok"] in ("t", "true") else "running")
            cells.setdefault(ly.name, {})[r["seq"]] = {"status": st, "at": r["at"], "tables": _int(r["tables"]), "error": r["err"]}
    seqs = sorted({s for v in cells.values() if isinstance(v, dict) and "error" not in v for s in v}, key=_int, reverse=True)[:limit]
    return {"layers": [ly.name for ly in _layers()[1:]], "seqs": seqs, "cells": cells}


def promote_flow():
    """The chain graph: rows and last promote of the main layers, deltas that wait for the next layer, models, running hops."""
    main = [ly for ly in _layers() if not ly.extra]
    regs = _par(*[lambda ly=ly: _safe(q, ly.name, f"SELECT target_schema AS s, target_table AS t, seq, status FROM {CTL_SCHEMA}.delta_registry") for ly in main])
    counts = _par(*[lambda ly=ly: _safe(_layer_counts, ly) for ly in main])
    waiting = {}
    for (a, ra), (b, rb) in zip(zip(main, regs), list(zip(main, regs))[1:]):
        if isinstance(ra, dict) or isinstance(rb, dict):
            continue
        last = {}
        for r in rb:
            if r["status"] in ("SUCCESS", "RESET"):
                last[(r["s"], r["t"])] = max(_int(r["seq"]), last.get((r["s"], r["t"]), 0))
        waiting[f"{a.name}>{b.name}"] = sum(1 for r in ra if r["status"] == "SUCCESS" and _int(r["seq"]) > last.get((r["s"], r["t"]), 0))
    running = [f"{m.group(1)}>{m.group(2)}" for cmd in _commands_running().values() for m in [re.search(r"(?:promote|layers copy) --from (\S+) --to (\S+)", cmd)] if m]
    sc = _safe(scripts)
    m, fe_ = sc.get("models") or {}, sc.get("fe") or {}
    done = (fe_.get("applied") or {}).get("silver")
    out = {"layers": [{"name": ly.name, **c} for ly, c in zip(main, counts)], "waiting": waiting, "running": running, "models": {} if m.get("unknown") else m}
    if "total" in fe_ and done is not None:
        out["fe"] = {"total": fe_["total"], "waiting": max(0, fe_["total"] - done)}
    return {**out, "note": _flow_note(out["layers"]), "new_tables": sorted(_new_tables()), "last": chain_last()}


def _flow_note(lay):
    """One sentence: which layers the next chain copies and which get the deltas."""
    if any("error" in x for x in lay) or not lay[0]["tables"]:
        return ""
    new = [x["name"] for x in lay[1:] if x.get("empty") or x.get("unfinished")]
    if not new:
        return "All layers have data: SWEEP promotes only the deltas."
    from engine.pipeline.sweep_newtables import missing_lists
    lists = " The table lists do not exist yet: the chain creates them first, a dry run shows them." if _safe_list(missing_lists) else ""
    text = " and ".join([", ".join(new[:-1]), new[-1]] if len(new) > 1 else new).capitalize()
    return f"{text} {'are' if len(new) > 1 else 'is'} empty or not copied completely: SWEEP copies the whole layer before {'each of them' if len(new) > 1 else 'it'}.{lists}"


NEW_CACHE, NEW_LOCK, NEW_TTL = {}, threading.Lock(), 60


def _new_tables(refresh=False):
    """{"schema.table"} that the next chain creates in a layer (kept for a minute)."""
    with NEW_LOCK:
        age = time.time() - NEW_CACHE.get("at", 0)
        if "data" not in NEW_CACHE or age > NEW_TTL or (refresh and age > 2):
            from engine.pipeline.sweep_newtables import waiting
            with DB_LOCK, use_layer(_layers()[0]):
                got = _safe(waiting)
            NEW_CACHE.update(at=time.time(), data=set() if isinstance(got, dict) else set(got))      # not readable: the page shows the error of the layer
        return NEW_CACHE["data"]


def chain_last():
    """The last chain run stage by stage (written by the chain itself), or None."""
    from engine.core.sweep_platform import pid_alive
    from engine.core.sweep_common import ORACLE_REPORTS_DIR
    from engine.pipeline.sweep_promote import CHAIN_FILE
    try:
        d = json.loads((ORACLE_REPORTS_DIR / CHAIN_FILE).read_text(encoding="utf-8"))
        rows, run = d["rows"], d["status"] == "RUNNING" and pid_alive(d["pid"])
        bad, look = (sum(1 for x in rows if x["state"] == s) for s in ("err", "warn"))
        title, cls = ("running", "run") if run else ("stopped before its end", "err") if d["status"] == "RUNNING" else ("finished without problems", "ok") if not bad + look else (
            f"finished, {bad} stage{'s' if bad > 1 else ''} failed" if bad else f"finished with {look} note{'s' if look > 1 else ''}", "err" if bad else "warn")
        return {"title": title, "cls": cls, "running": run, "when": f"chain until {d['until']} · {d['started']}" + (f" to {d['finished'][11:] if d['finished'][:10] == d['started'][:10] else d['finished']}" if d["finished"] else ""),
                "rows": [[x["state"], x["stage"], x["text"], x["detail"]] for x in rows]}
    except (OSError, ValueError, KeyError, TypeError):
        return None


# ---------------------------------------------------------------- stored deltas (Purge deltas tab, Purge overview card)
PURGE_CACHE, PURGE_LOCK, PURGE_TTL = {}, threading.Lock(), 60


def purge_overview(refresh=False):
    """How many deltas each main layer keeps, sorted the way `promote --purge` does it (purge_state), and the extra layers that still need one of them."""
    with PURGE_LOCK:                                           # one reader at a time; the others get its result
        age = time.time() - PURGE_CACHE.get("at", 0)
        if "data" in PURGE_CACHE and age < PURGE_TTL and not (refresh and age > 2):
            return PURGE_CACHE["data"]
        d = _purge_read()
        PURGE_CACHE.update(data=d, at=time.time())
        return d


def _purge_read():
    from engine.pipeline.sweep_promote import PURGE_COLS, purge_state, registry_map
    days = int(os.getenv("SWEEP_DELTA_RETENTION_DAYS") or 14)
    lay = _layers()
    main = [ly for ly in lay if not ly.extra]
    got = dict(zip([ly.name for ly in lay], _par(*[lambda ly=ly: _safe(q, ly.name, f"SELECT {PURGE_COLS} FROM {CTL_SCHEMA}.delta_registry") for ly in lay])))
    for ly in main:
        if isinstance(got[ly.name], dict):
            raise RuntimeError(f"{ly.name}: {got[ly.name]['error']}")
    regs = {n: registry_map(rows) for n, rows in got.items() if not isinstance(rows, dict)}
    out, ready = [], []
    for i, ly in enumerate(main[:-1]):
        s = purge_state(regs[ly.name], [regs[x.name] for x in main[i + 1:]], days)
        ready = [k for k, _ in s["ready"]]                      # after the loop: gold, the layer the extra layers are filled from
        keys = ready + s["needed"] + s["new"]
        out.append({"name": ly.name, "later": [x.name for x in main[i + 1:]], "saved": len(keys), "tables": len({k[:2] for k in keys}), **{k: len(v) for k, v in s.items()}})
    behind, unchecked = [], []
    for ly in lay:
        if not ly.extra:
            continue
        if ly.name not in regs:
            if not got[ly.name]["error"].startswith("not filled yet"):
                unchecked.append(ly.name)
            continue
        last = {}
        for (s, t, seq), r in regs[ly.name].items():
            if r["status"] in ("SUCCESS", "RESET"):
                last[(s, t)] = max(seq, last.get((s, t), 0))
        if any(k[2] > last.get(k[:2], 0) for k in ready):
            behind.append(ly.name)
    return {"days": days, "layers": out, "behind": behind, "unchecked": unchecked}


# ---------------------------------------------------------------- tables
TAB_CACHE, TAB_LOCK, TAB_TTL = {}, threading.Lock(), 60
_REG_SQL = f"SELECT target_schema AS s, target_table AS t, max(seq) AS n FROM {CTL_SCHEMA}.delta_registry WHERE status IN ('SUCCESS', 'RESET')"


def tables(refresh=False):
    """Every table of the four main layers for the Table Explorer (kept for a minute)."""
    with TAB_LOCK:                                             # one reader at a time; the others get its result
        age = time.time() - TAB_CACHE.get("at", 0)
        if "data" in TAB_CACHE and age < TAB_TTL and not (refresh and age > 2):
            return TAB_CACHE["data"]
        d = _table_list()
        TAB_CACHE.update(data=d, at=time.time())
        return d


_NO_KEY_SQL = ("SELECT n.nspname AS s, c.relname AS t FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace WHERE c.relkind IN ('r', 'p') AND NOT c.relispartition "
               "AND n.nspname !~ '^(pg_|information_schema$|sweep_)' AND NOT EXISTS (SELECT 1 FROM pg_index i WHERE i.indrelid = c.oid AND i.indisprimary)")


def _manifest_tracks(ly):
    rows = _safe(manifest_rows, ly)
    return {(r["schema"], r["table"]): r["track"] for r in rows} if isinstance(rows, list) else {}


def _table_list():
    """
    {"tables": [{schema, table, track, status, at, rows, rejects, lag, has}], "errors": {layer: text}}: the tables of the databases and of the manifests.
    status = last load into bronze ('' = never loaded, 'MODEL' = written by a data model); lag = a later layer has not applied every delta of bronze.
    """
    main = [ly for ly in _layers() if not ly.extra]
    first = main[0].name
    ov, hist, rej, *more = _par(
        lambda: _safe(overview_tables),
        lambda: _safe(_ro, first, "SELECT DISTINCT ON (target_schema, target_table) target_schema AS s, target_table AS t, track, status, finished_at::timestamp(0) AS at "
                                  f"FROM {CTL_SCHEMA}.load_history WHERE status IN ('SUCCESS', 'FAILED') ORDER BY 1, 2, id DESC", 60000),
        lambda: _safe(_ro, first, f"SELECT DISTINCT target_schema AS s, target_table AS t FROM {CTL_SCHEMA}.load_rejects WHERE COALESCE(file_status, 'LOADED') = 'LOADED'", 60000),
        *[lambda ly=ly: _safe(_ro, ly.name, _REG_SQL + " GROUP BY 1, 2", 60000) for ly in main],
        *[lambda ly=ly: _safe(_ro, ly.name, _NO_KEY_SQL, 60000) for ly in main])
    regs, keyless = more[:len(main)], {ly.name: {(x["s"], x["t"]) for x in g} if isinstance(g, list) else set() for ly, g in zip(main, more[len(main):])}
    if "error" in ov:
        raise RuntimeError(ov["error"])
    errors = {n: e for n, e in ov["errors"].items() if n in {ly.name for ly in main}}
    for n, res in [(first, hist), (first, rej)] + [(ly.name, g) for ly, g in zip(main, regs)]:
        if isinstance(res, dict):
            errors.setdefault(n, res["error"])
    man = {ly.name: _manifest_tracks(ly) for ly in main}
    seq = {ly.name: {(x["s"], x["t"]): _int(x["n"]) for x in g} if isinstance(g, list) else None for ly, g in zip(main, regs)}
    last = {(x["s"], x["t"]): x for x in hist} if isinstance(hist, list) else {}
    bad = {(x["s"], x["t"]) for x in rej} if isinstance(rej, list) else set()
    size = {(x["schema"], x["table"]): x for x in ov["tables"]}
    out, fresh = [], _new_tables()
    for k in sorted(set(size) | set(last) | {k for m in man.values() for k in m}):
        o, h = size.get(k, {}), last.get(k)
        track = next((m[k] for m in man.values() if k in m), h["track"] if h else "")
        has = [ly.name for ly in main if ly.name in o]
        if not has and all(ly.name in errors for ly in main):
            continue
        base = (seq[first] or {}).get(k, 0)
        lag = any(seq[ly.name] is not None and (ly.name in has or k in man[ly.name]) and seq[ly.name].get(k, 0) < base for ly in main[1:])
        out.append({"schema": k[0], "table": k[1], "track": track, "status": h["status"] if h else "MODEL" if track == "model_output" else "", "at": h["at"] if h else "",
                    "rows": next((o[n]["rows"] for n in has if o[n]["rows"] is not None), None), "rejects": k in bad, "lag": lag, "has": has, "fresh": f"{k[0]}.{k[1]}" in fresh,
                    "nokey": bool(has) and k in keyless[has[0]]})
    if not out and errors:
        raise RuntimeError(next((e for e in errors.values() if NOT_SET_UP not in e), NOT_SET_UP))
    return {"tables": out, "errors": errors}


def table_rejects(layer, schema, table):
    """Rejected rows of a table by reason. A row that broke several rules counts once per reason and once in the total. The rows themselves: reject_rows."""
    from engine.pipeline.sweep_rejects import NOT_RETRIED
    where = f"FROM {CTL_SCHEMA}.load_rejects WHERE target_schema = {_lit(schema)} AND target_table = {_lit(table)} AND COALESCE(file_status, 'LOADED') = 'LOADED'"
    rows = _ro(layer, f"SELECT reason, min(COALESCE(track, 'oracle')) AS track, count(DISTINCT (uri, row_no)) AS n, min(left(detail, 160)) AS detail {where} GROUP BY 1 ORDER BY 3 DESC, 1", 60000)
    total = _int(_ro(layer, f"SELECT count(DISTINCT (uri, row_no)) AS n {where}", 60000)[0]["n"]) if rows else 0
    return {"track": rows[0]["track"] if rows else "", "total": total,
            "reasons": [{"reason": x["reason"], "rows": _int(x["n"]), "detail": x["detail"], "again": x["reason"] not in NOT_RETRIED.get(x["track"], ())} for x in rows]}


def rejects_of(p):
    schema, table = p.get("schema", ""), p.get("table", "")
    if not (_IDENT.match(schema) and _IDENT.match(table)):
        return {"error": "bad table name"}
    return table_rejects(_layers()[0].name, schema, table)


def rejects_board(p):
    """REJECTS > Overview: rejected rows per table and reason in one layer. A row that broke several rules counts under each reason and once in the total of its table."""
    from engine.pipeline.sweep_rejects import NOT_RETRIED
    layer = p.get("layer") or "bronze"
    if layer not in layer_names():
        return {"error": "bad layer"}
    never = " OR ".join(f"(tr = {_lit(tr)} AND reason IN ({', '.join(_lit(x) for x in sorted(v))}))" for tr, v in NOT_RETRIED.items() if v) or "false"
    rows = _ro(layer, f"WITH r AS (SELECT COALESCE(track, 'oracle') AS tr, target_schema AS s, target_table AS t, reason, uri, row_no FROM {CTL_SCHEMA}.load_rejects WHERE COALESCE(file_status, 'LOADED') = 'LOADED'{''.join(' AND ' + x for x in _ist_days('rejected_at', p))}) "
                      f"SELECT s, t, reason, grouping(reason) AS total, min(tr) AS track, count(DISTINCT (uri, row_no)) AS n, count(DISTINCT (uri, row_no)) FILTER (WHERE NOT ({never})) AS again FROM r GROUP BY GROUPING SETS ((s, t, reason), (s, t))", 60000)
    by = {}
    for x in rows:
        o = by.setdefault((x["s"], x["t"]), {"schema": x["s"], "table": x["t"], "track": "", "rows": 0, "again": 0, "reasons": []})
        if x["total"] == "1":
            o.update(track=x["track"], rows=_int(x["n"]), again=_int(x["again"]))
        else:
            o["reasons"].append({"reason": x["reason"], "rows": _int(x["n"]), "again": x["reason"] not in NOT_RETRIED.get(x["track"], ())})
    for o in by.values():
        o["reasons"].sort(key=lambda x: (-x["rows"], x["reason"]))
    return {"tables": sorted(by.values(), key=lambda o: (-o["rows"], o["schema"], o["table"]))}


REJECT_PAGE, _REASON = 50, re.compile(r"[A-Z][A-Z0-9_]{0,60}")


def _wrong_columns(detail, names, cons):
    """The columns a rejected row was refused for, read from the detail text of the loaders: `a, b` | `a = 'value'; b = 'value'` | `PK column a is ...` | `key k (a,b) ...` |
    the name of a constraint (`fk -> parent(id)`). Quoted values are never searched. names: the columns in lower case, cons: {constraint: [columns]}"""
    text = re.sub(r"'(?:[^']|'')*'", " ", str(detail or "").partition(" -> ")[0])
    word = r"[A-Za-z_$][\w$]*"
    for found in ([w for part in re.findall(r"\(([^()]*)\)", text) for w in re.findall(word, part)], re.findall(rf"PK column ({word})", text), re.findall(rf"(?:^|[;,])\s*({word})", text)):
        out = {c.lower() for w in found for c in [w, *cons.get(w.lower(), ())]} & names
        if out:
            return out
    return set()


def _reject_table(rows, cols, cons, page, total, empty):
    """The saved rows as a table: the columns in the order of the database table, then the ones that only the file has."""
    data = [json.loads(x["row_data"], parse_int=str, parse_float=str) if x["row_data"] else None for x in rows]
    keys = {k: None for d in data if isinstance(d, dict) for k in d}
    order = [c["name"] for c in cols if c["name"] in keys]
    order += [k for k in keys if k not in set(order)]
    typ, at = {c["name"]: c["type"] for c in cols}, {k.lower(): i for i, k in enumerate(order)}
    text = lambda v: None if v is None else v if isinstance(v, str) else json.dumps(v, ensure_ascii=False)      # noqa: E731
    cut = lambda v: v if v is None or len(v) <= 4000 else v[:4000] + f" … ({len(v):,} characters)"      # noqa: E731
    return {"cols": [{"name": k, "type": typ.get(k, "")} for k in order], "total": total, "empty": empty, "page": page, "pages": max(1, -(-total // REJECT_PAGE)), "size": REJECT_PAGE,
            "rows": [{"row_no": x["row_no"], "uri": x["uri"], "detail": x["detail"], "rejected_at": x["rejected_at"], "v": [cut(text(d.get(k))) for k in order] if isinstance(d, dict) else None,
                      "bad": sorted(at[c] for c in _wrong_columns(x["detail"], set(at), cons)) if isinstance(d, dict) else []} for x, d in zip(rows, data)]}


def reject_rows(p, who):
    """The rows of one table and reason exactly as load_rejects saved them, 50 at a time. Real values of the source files: Admins only (Viewers have no route), every read is in the audit log, without values."""
    layer, schema, table, reason = p.get("layer") or "bronze", p.get("schema", ""), p.get("table", ""), p.get("reason", "")
    if layer not in layer_names() or not (_IDENT.match(schema) and _IDENT.match(table)) or not _REASON.fullmatch(reason):
        return {"error": "bad name"}
    page, s = max(1, _qint(p.get("page")) or 1), _clean(p.get("q", ""))
    audit(who, "rejects_view", layer=layer, table=f"{schema}.{table}", reason=reason, page=page)
    w = (f"FROM {CTL_SCHEMA}.load_rejects WHERE target_schema = {_lit(schema)} AND target_table = {_lit(table)} AND reason = {_lit(reason)}{''.join(' AND ' + x for x in _ist_days('rejected_at', p))}")
    if p.get("any") != "1":                                     # like the overview: without the sample of files that failed completely
        w += " AND COALESCE(file_status, 'LOADED') = 'LOADED'"
    if p.get("uri"):                                           # one row, clicked in the list of all rows
        w += f" AND uri = {_lit(p['uri'])} AND COALESCE(row_no::text, '') = {_lit(p.get('row', ''))}"
    if s:
        like = _lit("%" + s + "%")
        w += f" AND (row_no::text = {_lit(s.replace(',', ''))} OR uri ILIKE {like} OR (jsonb_typeof(row_data) = 'object' AND EXISTS (SELECT 1 FROM jsonb_each_text(row_data) e WHERE e.value ILIKE {like})))"
    cls = f"(SELECT c.oid FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace WHERE n.nspname = {_lit(schema)} AND c.relname = {_lit(table)})"
    n, rows, cols, cons = _par(
        lambda: _ro(layer, f"SELECT count(*) AS n, count(*) FILTER (WHERE row_data IS NULL) AS empty {w}", 60000),
        lambda: _ro(layer, f"SELECT row_no, uri, left(detail, 600) AS detail, rejected_at::timestamp(0) AS rejected_at, row_data::text AS row_data {w} ORDER BY row_no, uri, id LIMIT {REJECT_PAGE} OFFSET {(page - 1) * REJECT_PAGE}", 60000),
        lambda: _ro(layer, f"SELECT attname AS name, format_type(atttypid, atttypmod) AS type FROM pg_attribute WHERE attrelid = {cls} AND attnum > 0 AND NOT attisdropped ORDER BY attnum"),
        lambda: _ro(layer, f"SELECT k.conname AS name, string_agg(a.attname, ',') AS cols FROM pg_constraint k JOIN pg_attribute a ON a.attrelid = k.conrelid AND a.attnum = ANY(k.conkey) WHERE k.conrelid = {cls} GROUP BY 1"))
    return _reject_table(rows, cols, {x["name"].lower(): x["cols"].split(",") for x in cons}, page, _int(n[0]["n"]), _int(n[0]["empty"]))


def _quick_count(layer, schema, table):
    """Rows of a table without statistics (it was never analyzed), when it has at most a million; None = more, or not readable."""
    r = _safe(_ro, layer, f'SELECT count(*) AS n FROM (SELECT 1 FROM "{schema}"."{table}" LIMIT 1000001) x', 10000)
    return None if isinstance(r, dict) or _int(r[0]["n"]) > 1000000 else _int(r[0]["n"])


PARTS_MAX = 1000


def _parts_sql(schema, table):
    name = _lit(f'"{schema}"."{table}"')
    return ("SELECT c.relname AS name, pg_get_expr(c.relpartbound, c.oid) AS bound, pg_get_partkeydef(i.inhparent) AS key, "
            "(SELECT CASE WHEN max(x.reltuples) >= 0 THEN sum(GREATEST(x.reltuples, 0))::bigint END FROM pg_partition_tree(c.oid) p JOIN pg_class x ON x.oid = p.relid WHERE p.isleaf) AS rows, "
            "(SELECT sum(pg_total_relation_size(p.relid)) FROM pg_partition_tree(c.oid) p) AS size "
            f"FROM pg_inherits i JOIN pg_class c ON c.oid = i.inhrelid WHERE i.inhparent = to_regclass({name}) AND c.relispartition ORDER BY 1 LIMIT {PARTS_MAX}")


def _bound(text):
    """(from, to) of a range partition, (values, '') of the others, from pg_get_expr(relpartbound)."""
    m = re.match(r"FOR VALUES FROM \((.*)\) TO \((.*)\)$", text or "", re.S)
    clean = lambda v: re.sub(r"'((?:[^']|'')*)'", lambda x: re.sub(r" 00:00:00(\+00)?$", "", x.group(1)), v)      # noqa: E731
    if m:
        return clean(m.group(1)), clean(m.group(2))
    m = re.match(r"FOR VALUES (?:IN|WITH) \((.*)\)$", text or "", re.S)
    return (clean(m.group(1)) if m else "all other values" if (text or "").strip() == "DEFAULT" else text or ""), ""


def _partitions(rows):
    """{key: how the table is partitioned, rows: [{name, from, to, rows, size}]}, or {error}."""
    if isinstance(rows, dict):
        return rows
    out = [{"name": r["name"], "from": a, "to": b, "rows": None if r["rows"] in ("", None) else _int(r["rows"]), "size": _int(r["size"])} for r in rows for a, b in [_bound(r["bound"])]]
    natural = lambda t: [(0, int(w), "") if w.isdigit() else (1, 0, w) for w in re.findall(r"\d+|\D+", t)]      # noqa: E731
    out.sort(key=lambda x: (x["from"] == "all other values", not x["from"].startswith("MINVALUE"), natural(x["from"]), x["name"]))
    return {"key": rows[0]["key"] if rows else "", "rows": out}


def _default(text):
    """The default of a column without the type PostgreSQL appends: 'A'::bpchar -> 'A'"""
    return re.sub(r"^('(?:[^']|'')*'|\(?-?[\d.]+\)?)::[\w \"().]+$", r"\1", text or "").strip()


def _oracle_types(path):
    out = {}
    with open(path, encoding="utf-8", newline="") as f:
        for r in csv.DictReader(f):
            ty, prec, scale, n = (str(r.get(k) or "").strip() for k in ("data_type", "data_precision", "data_scale", "data_length"))
            if ty and "(" not in ty:
                ty += f"({prec}{',' + scale if scale not in ('', '0') else ''})" if prec else f"({n})" if n and re.search(r"CHAR|RAW", ty.upper()) else ""
            out.setdefault((str(r.get("owner")).lower(), str(r.get("table_name")).lower()), {})[str(r.get("column_name")).lower()] = ty
    return out


def _copybook_types(path):
    out = {}
    with open(path, encoding="utf-8", newline="") as f:
        for r in csv.DictReader(f):
            out.setdefault(str(r.get("copybook_file")).upper().split(".")[0], {})[str(r.get("col_name")).lower()] = " ".join(x for x in (f"PIC {r['pic']}" if r.get("pic") else "", str(r.get("usage") or "")) if x and x != "DISPLAY")
    return out


def _copybook_of(path):
    """{table: copybook} from the load matrix of the VSAM inventory."""
    with open(path, encoding="utf-8", newline="") as f:
        return {str(r.get("target_table")).lower(): str(r.get("copybook_map")).upper().split(".")[0] for r in csv.DictReader(f) if r.get("copybook_map")}


def source_types(schema, table, track):
    """{column: type in the source}: the Oracle type from the metadata of step 1, or the picture of the copybook. {} where it is not known."""
    from engine.core.sweep_common import META_TABLES_CSV, VSAM_OUTPUTS_DIR
    try:
        if track == "vsam":
            book = _cached(Path(VSAM_OUTPUTS_DIR) / "vsam_02_load_matrix.csv", _copybook_of).get(table.lower(), "")
            return _cached(Path(VSAM_OUTPUTS_DIR) / "vsam_01_copybook_extracts.csv", _copybook_types).get(book, {})
        return _cached(Path(META_TABLES_CSV), _oracle_types).get((schema.lower(), table.lower()), {}) if track in ("oracle", "") else {}
    except (OSError, csv.Error, UnicodeDecodeError):
        return {}


def _column_rows(cols, schema, table, track):
    from engine.core.sweep_audit import AUDIT_SET
    src = _safe(source_types, schema, table, track)
    src = {} if "error" in src and len(src) == 1 else src
    return [{"name": x["name"], "type": x["type"], "nullable": x["required"] not in ("t", "true"), "default": {"a": "identity", "d": "identity"}.get(x["ident"], "") or ("generated: " if x["gen"] else "") + _default(x["dflt"]),
             "source": src.get(x["name"].lower(), ""), "added": bool(src) and x["name"].lower() not in src and x["name"].lower() in AUDIT_SET} for x in cols]


def table_page(p):
    """One table in every layer, and its loads, columns and rejected rows in the chosen layer."""
    schema, table, layer = p.get("schema", ""), p.get("table", ""), p.get("layer") or "bronze"
    if not (_IDENT.match(schema) and _IDENT.match(table)):
        return {"error": "bad table name"}
    lay = _layers()
    if layer not in [ly.name for ly in lay]:
        return {"error": "bad layer"}
    where = f"target_schema = {_lit(schema)} AND target_table = {_lit(table)}"
    size_sql = (_OV_SQL.replace(" ORDER BY 1, 2 LIMIT 20000", f" AND n.nspname = {_lit(schema)} AND c.relname = {_lit(table)}")
                .replace("SELECT n.nspname", "SELECT (SELECT count(*) FROM pg_inherits i WHERE i.inhparent = c.oid) AS parts, n.nspname", 1))
    seq_sql = f"SELECT COALESCE(max(seq), 0) AS n FROM {CTL_SCHEMA}.delta_registry WHERE status IN ('SUCCESS', 'RESET') AND {where}"
    hist = lambda: _safe(_ro, layer, "SELECT id, track, source, uri, status, rows_read, rows_inserted, rows_updated, rows_unchanged, rows_rejected, rows_duplicates, left(message, 300) AS message, "
                                     "finished_at::timestamp(0) AS at, round(extract(epoch FROM finished_at - started_at)::numeric, 1) AS sec, count(*) OVER () AS total "
                                     f"FROM {CTL_SCHEMA}.load_history WHERE {where} ORDER BY id DESC LIMIT 30")
    pk = lambda: _safe(_ro, layer, "SELECT a.attname AS name FROM pg_index i JOIN pg_class c ON c.oid = i.indrelid JOIN pg_namespace n ON n.oid = c.relnamespace JOIN pg_attribute a "
                                   f"ON a.attrelid = i.indrelid AND a.attnum = ANY(i.indkey) WHERE i.indisprimary AND n.nspname = {_lit(schema)} AND c.relname = {_lit(table)} ORDER BY array_position(i.indkey::int2[], a.attnum)")
    cols = lambda: _safe(_ro, layer, "SELECT a.attname AS name, format_type(a.atttypid, a.atttypmod) AS type, a.attnotnull AS required, a.attidentity AS ident, a.attgenerated AS gen, "
                                     "COALESCE(pg_get_expr(d.adbin, d.adrelid), '') AS dflt FROM pg_attribute a JOIN pg_class c ON c.oid = a.attrelid "
                                     f"JOIN pg_namespace n ON n.oid = c.relnamespace LEFT JOIN pg_attrdef d ON d.adrelid = a.attrelid AND d.adnum = a.attnum WHERE n.nspname = {_lit(schema)} AND c.relname = {_lit(table)} AND a.attnum > 0 AND NOT a.attisdropped ORDER BY a.attnum")
    jobs_ = [hist, pk, cols, lambda: _safe(table_rejects, layer, schema, table), lambda: _safe(_ro, layer, _parts_sql(schema, table), 60000)]
    jobs_ += [f for ly in lay for f in (lambda ly=ly: _safe(_ro, ly.name, size_sql), lambda ly=ly: _safe(_ro, ly.name, seq_sql))]
    hist, pk, cols, rej, parts, *per = _par(*jobs_)
    out, track, seqs = [], "", {}
    for n, ly in enumerate(lay):
        size, seq = per[2 * n], per[2 * n + 1]
        man = _manifest_tracks(ly)
        track = track or man.get((schema, table), "")
        seqs[ly.name] = None if isinstance(seq, dict) else _int(seq[0]["n"])
        row = {"name": ly.name, "extra": ly.extra, "expected": (schema, table) in man, "seq": seqs[ly.name], "there": False}
        if isinstance(size, dict):
            row["error"] = size["error"]
        elif size:
            row.update(there=True, rows=None if size[0]["est_rows"] == "" else _int(size[0]["est_rows"]), size=_int(size[0]["size_bytes"]), parts=_int(size[0]["parts"]))
            if isinstance(seq, dict):
                row["error"] = seq["error"]
        out.append(row)
    unknown = [x for x in out if x["there"] and x["rows"] is None]
    for x, n in zip(unknown, _par(*[lambda x=x: _quick_count(x["name"], schema, table) for x in unknown])):
        x["rows"] = n
    main = [x for x in out if not x["extra"]]
    for x in out:                                              # an extra layer is filled from gold, the main layers follow bronze
        base = seqs[main[2]["name"]] if x["extra"] and len(main) > 2 else seqs[main[0]["name"]]
        x["behind"] = None if x is main[0] or not base or x["seq"] is None else max(0, base - x["seq"])
    for h in hist if isinstance(hist, list) else []:
        h.update({k: _int(h[k]) for k in ("rows_read", "rows_inserted", "rows_updated", "rows_unchanged", "rows_rejected", "rows_duplicates", "total")})
    track = track or (hist[0]["track"] if isinstance(hist, list) and hist else "")
    return {"schema": schema, "table": table, "layer": layer, "track": track, "layers": out, "history": hist, "rejects": {k: rej[k] for k in ("total", "error") if k in rej}, "partitions": _partitions(parts),
            "columns": cols if isinstance(cols, dict) else _column_rows(cols, schema, table, track),
            "pk": [x["name"] for x in pk] if isinstance(pk, list) else [], "insert_only": _insert_only(schema, table, track)}


def _insert_only(schema, table, track="oracle"):
    from engine.pipeline.sweep_insert_only import is_insert_only
    return track in ("", "oracle") and is_insert_only(schema, table)


def _reset_links(rs, layer, table):
    return rs.linked_tables(table, lambda sql: _ro(layer, sql))


def reset_check(p):
    """What `layers reset-table` would delete, for the Reset window: rows and log entries per layer, linked tables, the files of a reload. Nothing is changed."""
    import engine.pipeline.sweep_reset as rs
    table = str(p.get("table") or "").strip().lower()
    if not _ONE_TABLE.match(table):
        return {"error": "bad table name"}
    s, t = table.split(".")
    main = [ly for ly in _layers() if not ly.extra]

    def look(ly):
        if _ro(ly.name, f"SELECT to_regclass({_lit(chr(34) + s + chr(34) + '.' + chr(34) + t + chr(34))}) IS NOT NULL AS ok")[0]["ok"] not in ("t", "true"):
            return {"there": False}
        state = rs.table_state(_ro(ly.name, rs.state_sql(s, t), 60000)[0])
        if state["filled"] and not state["rows"]:
            state["rows"] = _quick_count(ly.name, s, t) or 0
        return {"there": True, **state, "linked": [] if ly.final else _reset_links(rs, ly.name, table)}
    rows = _par(*[lambda ly=ly: _safe(look, ly) for ly in main])
    linked = sorted({x for r in rows for x in r.get("linked", [])})
    track, problem = "", ""
    try:
        track = rs.tracks([(s, t)], main)[(s, t)]
        rs.tracks([tuple(x.split(".")) for x in linked if x.count(".") == 1], main)
    except LayerError as e:
        problem = str(e)
    files = rs.files_in_map(track, s, t) if track in ("oracle", "vsam") else {}
    return {"table": table, "layers": [{"name": ly.name, "lock": ly.final, **r} for ly, r in zip(main, rows)], "linked": linked, "problem": problem, "insert_only": rs.is_insert_only(s, t, track),
            "files": len(files), "bytes": sum(files.values()), "busy": busy_jobs()}


def table_detail(layer, schema, table):
    if not (_IDENT.match(schema) and _IDENT.match(table)):
        return {"error": "bad table name"}
    get_hist = lambda: q(layer, "SELECT id, track, source, uri, status, rows_read, rows_inserted, rows_updated, rows_rejected, left(message,300) AS message, "
                    f"finished_at::timestamp(0) AS at FROM {CTL_SCHEMA}.load_history WHERE target_schema={_lit(schema)} AND target_table={_lit(table)} "
                    "ORDER BY id DESC LIMIT 30")
    get_rej = lambda: _safe(q, layer, "SELECT id, row_no, reason, left(detail, 300) AS detail, file_status, rejected_at FROM sweep_ctl.load_rejects WHERE target_schema=" + _lit(schema) + " AND target_table=" + _lit(table) + " ORDER BY id DESC LIMIT 50")   # never row_data: it holds source values
    get_pk = lambda: _safe(q, layer, "SELECT a.attname AS name FROM pg_index i JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = ANY(i.indkey) "
                         f"WHERE i.indisprimary AND i.indrelid = '{schema}.{table}'::regclass")
    get_cols = lambda: _safe(q, layer, "SELECT column_name AS name, data_type AS type, is_nullable AS nullable FROM information_schema.columns "
                           f"WHERE table_schema={_lit(schema)} AND table_name={_lit(table)} ORDER BY ordinal_position")
    hist, rej, pk, cols = _par(get_hist, get_rej, get_pk, get_cols)
    return {"history": hist, "rejects": rej, "columns": cols, "pk": [x["name"] for x in pk] if isinstance(pk, list) else []}


# ---------------------------------------------------------------- FE files
def _fe_states():
    """(files, [(layer, FileStates or {"error"})]) of the layers that get FE files."""
    from engine.evolution.sweep_fe_ddl import file_state, list_files
    files, lay = list_files(), _layers()[1:]

    def read(ly):
        log = {x["file_name"]: x for x in q(ly.name, "SELECT file_name, status, checksum, applied_by, applied_at::timestamp(0) AS at, round(duration_sec) AS sec, left(message, 600) AS message "
                                                     f"FROM {CTL_SCHEMA}.fe_ddl_log")}
        rows, got = {}, _safe(q, ly.name, f"SELECT file_name, stmt_hash, nth, status, sqlstate, CASE WHEN status = 'FAILED' THEN message END AS message FROM {CTL_SCHEMA}.fe_ddl_statements")
        for x in got if isinstance(got, list) else []:                 # the table is missing until the control tables are updated (8.53)
            rows.setdefault(x["file_name"], {})[(x["stmt_hash"], _int(x["nth"]))] = x
        return [file_state(f, ly, log.get(f.name), rows.get(f.name, {})) for f in files]
    return files, list(zip(lay, _par(*[lambda ly=ly: _safe(read, ly) for ly in lay])))


def fe():
    """Every FE file with its state in each layer (the same states as the engine): APPLIED | PARTLY | PENDING | FAILED | CHANGED, or why the layer could not be read."""
    from engine.evolution.sweep_fe_ddl import is_data_file
    from engine.evolution.sweep_fe_run import failures
    files, got = _fe_states()
    out, info, errors = {f.name: {"file": f.name} for f in files}, {}, {ly.name: st["error"] for ly, st in got if isinstance(st, dict)}
    stat, fresh, failed, before = {}, {}, {}, None
    for ly, st in got:
        if isinstance(st, dict):
            for f in files:
                out[f.name][ly.name] = "not set up" if st["error"] == NOT_SET_UP else "error"
            continue
        for x in st:
            n, src = x.file.name, next((y for y in before or [] if y.file is x.file), None) if not ly.extra else None
            again = [s for s in x.failed if src is not None and src.done(s) and str(x.rows[s.key].get("message") or "").startswith("not run:")]      # corrected in the layer before
            out[n][ly.name] = "CHANGED" if again else x.state
            if x.log:
                info.setdefault(n, {})[ly.name] = {"at": x.log["at"], "by": x.log["applied_by"], "sec": x.log["sec"], "message": x.log["message"]}
            if x.rows and x.applicable:
                stat.setdefault(n, {})[ly.name] = [x.count("PASSED"), x.count("SKIPPED"), x.count("FAILED")]
            if out[n][ly.name] == "CHANGED":
                fresh.setdefault(n, {})[ly.name] = len(x.waiting) + len(again)
        for b in failures(st, ly.name):
            if b["error"].startswith("not run:"):
                continue
            rows = failed.setdefault(b["file"], {}).setdefault(ly.name, [])
            if len(rows) < 40:
                rows.append([b["lines"], b["error"][:400], b["solution"]])
        before = st if not ly.extra else before
    return {"files": list(out.values()), "layers": [ly.name for ly, _ in got], "info": info, "errors": errors, "data": [f.name for f in files if is_data_file(f)], "stat": stat, "fresh": fresh, "failed": failed,
            "notes": {f.name: f.problems for f in files if f.problems}, "only": {f.name: list(f.layers) for f in files if len(f.layers) < 3}}


def fe_report():
    """(name, bytes) of the Excel report of the FE files in all layers."""
    from engine.core.sweep_common import generate_excel_report
    with tempfile.TemporaryDirectory(prefix="sweep_fe_") as d:
        name = f"all_layers_fe_ddl_{datetime.now():%Y%m%d_%H%M%S}.xlsx"
        if STATE["demo"]:
            x = demo_fe()
            path = generate_excel_report(Path(d) / name, {"Files": [{"file": f["file"], **{k: f.get(k, "") for k in LAYERS[1:]}} for f in x["files"]],
                                                          "Failed": [{"file": n, "lines": b[0], "error": b[1], "what to do": b[2]} for n, bad in x["failed"].items() for b in bad["silver"]]})
        else:
            from engine.evolution.sweep_fe_ddl import fe_layers, list_files
            from engine.evolution.sweep_fe_run import write_report
            path = write_report([ly for ly in fe_layers() if ly.database], list_files(), Path(d) / name)
        return Path(path).name, Path(path).read_bytes()


def fe_sql(name):
    from engine.evolution.sweep_fe_ddl import FE_DIR
    if name not in _fe_names():
        return {"error": "file not found"}
    text = (Path(FE_DIR) / name).read_text(encoding="utf-8", errors="replace")
    return {"file": name, "sql": text[:600000], "cut": len(text) > 600000}


def fe_changes(name):
    """What one FE file changed in the structure of each layer: {"layers", "rows": [{action, kind, object, layers}], "cut"}."""
    if name not in _fe_names():
        return {"error": "file not found"}
    lay = [ly for ly in _layers()[1:] if not ly.extra]
    got = _par(*[lambda ly=ly: _safe(_ro, ly.name, f"SELECT action, kind, concat_ws('.', schema_name, object_name) AS object FROM {CTL_SCHEMA}.fe_ddl_changes WHERE file_name = {_lit(name)} AND kind <> 'rule' ORDER BY id LIMIT 501") for ly in lay])
    rows = {}
    for ly, res in zip(lay, got):
        for r in res if isinstance(res, list) else []:
            rows.setdefault((r["action"], r["kind"], r["object"]), []).append(ly.name)
    ok = [ly.name for ly, res in zip(lay, got) if isinstance(res, list)]
    if not ok:
        return {"error": got[0]["error"] if got else NOT_SET_UP}
    return {"layers": ok, "rows": [{"action": a, "kind": k, "object": o, "layers": list(dict.fromkeys(ls))} for (a, k, o), ls in list(rows.items())[:500]], "cut": len(rows) > 500}


# ---------------------------------------------------------------- models
def _models_running():
    """(does a job run models, {models it is working on}). A model opens its own log file when it starts; model_run_log names that file when the model has ended."""
    from engine.evolution import sweep_models as sm
    commands = _commands_running()
    since = [j.get("started_at", "") for j in jobs() if re.search(r"\bmodels run\b|\bchain\b", commands.get(j["name"], ""))]
    if not since:
        return False, set()
    t0, new, form = datetime.fromisoformat(min(since)).timestamp(), {}, re.compile(re.escape(sm.silver_layer().database) + r"_(.+)_\d{8}_\d{6}\.log")
    for f in sorted((sm.models_dir() / "logs").glob("*.log")):
        m = form.fullmatch(f.name)
        with contextlib.suppress(OSError):
            if m and f.stat().st_mtime >= t0 - 1:
                new[m.group(1)] = f.name
    ended = {Path(x["log_file"]).name for x in q("silver", f"SELECT log_file FROM {CTL_SCHEMA}.model_run_log WHERE log_file IS NOT NULL ORDER BY id DESC LIMIT 500")} if new else set()
    return True, {m for m, f in new.items() if f not in ended}


def _model_row(m):
    return {"file": Path(m.file).name, "name": m.name, "inputs": list(m.inputs), "outputs": list(m.outputs), "depends_on": list(m.depends_on), "source": m.source, "warnings": list(m.warnings)}


def _models_by_hand():
    """The scripts with a readable header, for when the engine refuses the folder (one bad script stops `models run`, but the page still shows the others)."""
    found = []
    for p in sorted((BASE_DIR / "data_models").glob("*.py")):
        if p.name.startswith("_"):
            continue
        hdr = {}
        with contextlib.suppress(OSError, SyntaxError, ValueError):
            for n in ast.parse(p.read_text(encoding="utf-8")).body:
                if isinstance(n, ast.Assign) and any(getattr(t, "id", "") == "SWEEP_MODEL" for t in n.targets):
                    v = ast.literal_eval(n.value)
                    hdr = v if isinstance(v, dict) else {}
        lst = lambda k: [str(x).lower() for x in hdr.get(k) or []] if isinstance(hdr.get(k), (list, tuple)) else []      # noqa: E731, B023
        found.append({"file": p.name, "name": str(hdr.get("name") or p.stem).lower(), "inputs": lst("inputs"), "outputs": lst("outputs"), "depends_on": lst("depends_on"), "source": "header" if hdr else "scan", "warnings": []})
    return found


def _model_hints(rows):
    """{model: [text]}: it reads the output of a model that it does not wait for, so it could run too early."""
    by, made = {m["name"]: m for m in rows}, {o: m["name"] for m in rows for o in m["outputs"]}

    def before(name):
        seen, todo = set(), [name]
        while todo:
            for d in by[todo.pop()]["depends_on"]:
                if d in by and d not in seen:
                    seen.add(d)
                    todo.append(d)
        return seen
    up = {n: before(n) for n in by}
    out = {}
    for m in rows:
        for i in m["inputs"]:
            w = made.get(i)
            if w and w != m["name"] and w not in up[m["name"]] and m["name"] not in up[w]:
                out.setdefault(m["name"], []).append({"table": i, "model": w})
    return out


def models():
    """The data models as `models run` sees them, with their last run. problem: why `models run` would refuse to start."""
    from engine.evolution.sweep_models import discover, order_models
    problem = ""
    try:
        found = discover()
        rows = [_model_row(m) for m in found]
        order_models(found)
    except (LayerError, ValueError, OSError) as e:
        problem = str(e)
        rows = rows if "rows" in locals() else _models_by_hand()
    hints = _model_hints(rows)
    runs = _safe(q, "silver", "SELECT DISTINCT ON (model) model, status, mode, started_at::timestamp(0) AS at, left(message, 400) AS message "
                              f"FROM {CTL_SCHEMA}.model_run_log ORDER BY model, id DESC")
    last = {x["model"]: x for x in runs} if isinstance(runs, list) else {}
    got = _safe(_models_running)
    active, running = got if isinstance(got, tuple) else (False, set())
    for m in rows:
        m["last"] = last.get(m["name"])
        m["hints"] = hints.get(m["name"], [])
        if m["name"] in running:
            m["last"] = {"status": "RUNNING", "mode": "", "at": "", "message": ""}
    return {"models": rows, "problem": problem, "active": active, "runs_error": runs.get("error") if isinstance(runs, dict) else None,
            "notes": [] if isinstance(runs, dict) else x if isinstance(x := _safe(_model_notes, rows), list) else []}


MODEL_NOTES = {}


def _model_notes(rows):
    """What is open in silver before the data models run (the models run anyway): FE files that wait, tables that wait for their delta. Read at most every 30 seconds."""
    if time.time() - MODEL_NOTES.get("at", 0) < 30:
        return MODEL_NOTES["notes"]
    notes, d = [], fe()
    wait = [f["file"].split("_")[0] for f in d["files"] if f.get("silver") in ("PENDING", "FAILED", "CHANGED")]
    if wait:
        notes.append(f"{len(wait)} FE file{'s wait' if len(wait) > 1 else ' waits'} in silver: {', '.join(wait[:6])}{' ...' if len(wait) > 6 else ''}. A model that needs {'their' if len(wait) > 1 else 'its'} columns may fail.")
    sql = f"SELECT target_schema || '.' || target_table AS t, max(seq) AS n FROM {CTL_SCHEMA}.delta_registry WHERE status IN ('SUCCESS', 'RESET') GROUP BY 1"
    b, sv = (_safe(q, ly, sql) for ly in ("bronze", "silver"))
    if isinstance(b, list) and isinstance(sv, list):
        have, inputs = {x["t"]: _int(x["n"]) for x in sv}, {i for m in rows for i in m["inputs"]}
        late = sorted(x["t"] for x in b if x["t"] in inputs and _int(x["n"]) > have.get(x["t"], 0))
        if late:
            notes.append(f"{len(late)} table{'s wait for their' if len(late) > 1 else ' waits for its'} delta from bronze: {', '.join(late[:6])}{' ...' if len(late) > 6 else ''}")
    MODEL_NOTES.update(at=time.time(), notes=notes)
    return notes


def model_check(body):
    """What SWEEP would make of a new data model script, before it is saved. Nothing is written and the script is never executed."""
    from engine.evolution import sweep_models as sm
    name, text = str(body.get("name") or ""), body.get("text")
    if not isinstance(text, str) or not text.strip():
        raise HttpError(400, "the file is empty")
    p = _x_target("x-models:", name, len(text.encode("utf-8", "replace")))[3]
    if p.suffix.lower() != ".py" or "/" in name or name.startswith("_"):
        raise HttpError(400, "choose a Python file (.py) whose name does not start with _")
    out, ok = [], True

    def say(state, line, hint=""):
        out.append({"state": state, "text": line, "hint": hint})
        return state != "err"
    done = lambda m=None: {"checks": out, "ok": ok, "exists": p.is_file(), "name": m.name if m else ""}      # noqa: E731
    if not STATE["demo"] and sm.models_dir() != (BASE_DIR / "data_models").resolve():
        ok = say("err", f"SWEEP reads the models from another folder: {sm.models_dir()}", "SWEEP_MODELS_DIR is set. Copy the script there, or remove the setting.")
        return done()
    if STATE["demo"]:
        others = [sm.model_from_dict(Path(m["file"]), {k: m[k] for k in ("name", "inputs", "outputs", "depends_on")}) for m in demo_models()["models"] if m["file"].lower() != name.lower()]
    else:
        try:
            others = [m for m in sm.discover() if m.file.name != name]
        except (LayerError, ValueError, OSError) as e:
            ok = say("err", f"The scripts in the folder already have a problem: {e}", "Correct or remove that script first: no model can run until then.")
            return done()
    with tempfile.TemporaryDirectory(prefix="sweep_model_") as d:
        f = Path(d) / name
        f.write_text(text, encoding="utf-8")
        try:
            head = sm.parse_header(f)
            m = sm.model_from_dict(f, sm._scan_header(f) if head is None else head, source="scan" if head is None else "header")
        except (LayerError, ValueError, SyntaxError) as e:
            ok = say("err", str(e))
            return done()
    same = next((x for x in others if x.name == m.name), None)
    if same:
        ok = say("err", f"The name {m.name} is already used by {same.file.name}.", "Every script needs its own name in the header.")
        return done(m)
    if head is None:
        say("warn", "The script has no SWEEP_MODEL header. Its tables are guessed from the SQL, and it waits for no other model.", "Add the header so that the order is right (docs/data_models.md, section 3).")
    else:
        say("ok", f"Header found, the name {m.name} is new.")
    if m.prefix >= 10 ** 6:
        say("warn", "The file name has no number, so it is listed last.", "Use a name like DM12_my_model.py.")
    say("ok" if m.inputs else "warn", "Reads " + (", ".join(m.inputs[:12]) + (f" and {len(m.inputs) - 12} more" if len(m.inputs) > 12 else "") if m.inputs else "no table."))
    if not m.outputs:
        say("warn", "Writes no table, as far as the header says.", "Without outputs nothing is checked after the run and nothing is promoted.")
    else:
        loaded = set() if STATE["demo"] else _safe(sm.loaded_tables)
        clash = sm.output_collisions(m, loaded) if isinstance(loaded, set) else []
        line = "Writes " + ", ".join(m.outputs[:12]) + (f" and {len(m.outputs) - 12} more" if len(m.outputs) > 12 else "")
        if clash:
            ok = say("err", f"It writes {', '.join(clash)}, which the loads fill.", "A model must write to a table of its own, or it fails without writing anything.")
        elif not isinstance(loaded, set):
            say("warn", line, "Not checked against the loaded tables: the databases could not be read.")
        else:
            say("ok", line)
    missing = [x for x in m.depends_on if x != m.name and x not in {o.name for o in others}]
    if missing:
        ok = say("err", f"It waits for {', '.join(missing)}, but there is no model with this name.", "Correct depends_on. With a wrong name no model can run, not even the others.")
        return done(m)
    try:
        sm.order_models(others + [m])
    except LayerError as e:
        ok = say("err", str(e), "Two models may not wait for each other.")
        return done(m)
    if m.depends_on:
        say("ok", "Waits for " + ", ".join(m.depends_on))
    for h in _model_hints([_model_row(x) for x in others + [m]]).get(m.name, []):
        say("warn", f"It reads {h['table']} from {h['model']}, but does not wait for it, so it could run too early.", f'Add to the header: "depends_on": ["{h["model"]}"]')
    return done(m)


# ---------------------------------------------------------------- column lineage (curated mapping files) and name suggestions
LINEAGE_DIR = BASE_DIR / "data_models" / "lineage"
LINEAGE_TYPES = ("copy", "derived", "constant", "key", "audit")
AUDIT_COLS = ("createdby", "createddate", "modifiedby", "modifieddate", "createddate_m", "createdby_m")
_COLREF = re.compile(r"^[<>\w{}\-$()./]+$")


def lineage_load():
    """Reads data_models/lineage/*.lineage.json (documented column mappings, written from the model scripts)."""
    out, problems = {}, []
    for p in sorted(LINEAGE_DIR.glob("*.lineage.json")) if LINEAGE_DIR.is_dir() else []:
        try:
            d = json.loads(p.read_text(encoding="utf-8"))
            cols = []
            for c in d.get("columns", []):
                if c.get("type") not in LINEAGE_TYPES or not c.get("target"):
                    raise ValueError(f"bad column entry {c.get('target')!r}")
                cols.append({"target": str(c["target"]), "type": c["type"], "sources": [str(x) for x in c.get("sources", [])], "expr": str(c.get("expr", ""))})
            for t in d.get("audit_for", []):
                for a in AUDIT_COLS:
                    cols.append({"target": f"{t}.{a}", "type": "audit", "sources": [], "expr": "_dm_support / sweep_audit"})
            out[p.name[:-len(".lineage.json")]] = {"model": d.get("model", ""), "note": d.get("note", ""), "also_reads": d.get("also_reads", []), "columns": cols}
        except (OSError, ValueError) as e:
            problems.append(f"{p.name}: {e}")
    return out, problems


def lineage():
    maps, problems = lineage_load()
    found = [m["file"][:-3] for m in models().get("models", [])] if not STATE["demo"] else sorted(maps)
    return {"models": [{"file": k, **v} for k, v in maps.items()], "missing": [f for f in found if f not in maps], "problems": problems}


def demo_lineage():
    return lineage()


_IDENT = re.compile(r"^[A-Za-z_][A-Za-z0-9_$]{0,62}$")


def columns_info(layer, tables):
    """Real column names (information_schema) of schema.table pairs, to flag mapped columns that do not exist."""
    pairs = []
    for t in str(tables).split(",")[:200]:
        sc, _, tb = t.strip().partition(".")
        if _IDENT.match(sc) and _IDENT.match(tb):
            pairs.append((sc.lower(), tb.lower()))
    if not pairs:
        return {"tables": {}}
    cond = " OR ".join(f"(lower(table_schema)='{a}' AND lower(table_name)='{b}')" for a, b in pairs)
    rows = _ro(layer, f"SELECT lower(table_schema) AS s, lower(table_name) AS t, lower(column_name) AS c FROM information_schema.columns WHERE {cond}")
    out = {f"{a}.{b}": [] for a, b in pairs}
    for r in rows:
        out.setdefault(f"{r['s']}.{r['t']}", []).append(r["c"])
    return {"tables": out}


def demo_columns_info(layer, tables):
    maps, _ = lineage_load()
    out = {}
    for m in maps.values():
        for c in m["columns"]:
            refs = [c["target"]] + c["sources"]
            for r in refs:
                r = r.replace("<schema>", "bss01104")
                if "{" in r or "(" in r:
                    continue
                t, _, col = r.rpartition(".")
                if t and col != "capacity_percent_high_limit":      # one deliberately missing column, to show the stale marker
                    out.setdefault(t, []).append(col)
    want = {x.strip().lower() for x in str(tables).split(",")}
    return {"tables": {k: v for k, v in out.items() if k in want}}


def _xlsx_rows(path, sheet):
    """Minimal standard-library .xlsx reader: rows of one sheet as lists of strings."""
    from xml.etree import ElementTree as ET
    ns = {"m": "http://schemas.openxmlformats.org/spreadsheetml/2006/main"}
    rel = "{http://schemas.openxmlformats.org/officeDocument/2006/relationships}id"
    with zipfile.ZipFile(path) as z:
        sst = []
        if "xl/sharedStrings.xml" in z.namelist():
            for si in ET.fromstring(z.read("xl/sharedStrings.xml")).findall("m:si", ns):
                sst.append("".join(t.text or "" for t in si.iter("{%s}t" % ns["m"])))
        wb = ET.fromstring(z.read("xl/workbook.xml"))
        rels = {r.get("Id"): r.get("Target") for r in ET.fromstring(z.read("xl/_rels/workbook.xml.rels"))}
        target = None
        for sh in wb.find("m:sheets", ns):
            if sh.get("name", "").strip().lower() == sheet.lower():
                target = rels.get(sh.get(rel))
        if not target:
            return []
        target = target.lstrip("/")
        target = target if target.startswith("xl/") else "xl/" + target
        rows = []
        for row in ET.fromstring(z.read(target)).iter("{%s}row" % ns["m"]):
            cells = {}
            for c in row.findall("m:c", ns):
                ref = re.match(r"([A-Z]+)", c.get("r", "A"))
                idx = 0
                for ch in ref.group(1):
                    idx = idx * 26 + ord(ch) - 64
                v = c.find("m:v", ns)
                if c.get("t") == "s" and v is not None:
                    val = sst[int(v.text)]
                elif c.get("t") == "inlineStr":
                    val = "".join(t.text or "" for t in c.iter("{%s}t" % ns["m"]))
                else:
                    val = v.text if v is not None and v.text else ""
                cells[idx - 1] = val.strip()
            if cells:
                rows.append([cells.get(i, "") for i in range(max(cells) + 1)])
        return rows


_NAMES_CACHE = {}
_CT_RE = re.compile(r"CREATE\s+(?:GLOBAL\s+TEMPORARY\s+)?TABLE\s+(?:\"?(\w+)\"?\s*\.\s*)?\"?(\w+)\"?", re.I)
_CONN_RE = re.compile(r"^\s*--\s*CONNECT\s+\"?(\w+)\"?", re.I | re.M)


def _oracle_dump_path():
    try:
        from engine.core.sweep_common import find_oracle_dump
        p = find_oracle_dump()
        if p:
            return Path(p)
    except Exception:       # noqa: BLE001
        pass
    d = BASE_DIR / "track_oracle" / "inputs"
    for pat in ("oracle_master_ddl.sql", "*.sql", "*.ddl", "*.txt"):
        for f in sorted(d.glob(pat)) if d.is_dir() else []:
            return f
    return None


def _vsam_sheet_path():
    p = os.environ.get("VSAM_MASTER_MAPPING")
    if p and Path(p).is_file():
        return Path(p)
    c = BASE_DIR / "track_vsam" / "inputs" / "vsam_master_mapping.xlsx"
    if c.is_file():
        return c
    for f in BASE_DIR.rglob("vsam_master_mapping.xlsx"):
        return f
    return None


def _cached(path, fn):
    key = str(path)
    mt = path.stat().st_mtime
    hit = _NAMES_CACHE.get(key)
    if hit and hit[0] == mt:
        return hit[1]
    val = fn(path)
    _NAMES_CACHE[key] = (mt, val)
    return val


def _parse_dump(path):
    text = path.read_text(encoding="utf-8", errors="replace")
    pairs, owner = set(), ""
    pos = [(m.start(), m.group(1)) for m in _CONN_RE.finditer(text)]
    for m in _CT_RE.finditer(text):
        owner = m.group(1) or next((o for st, o in reversed(pos) if st < m.start()), "")
        pairs.add((owner.lower(), m.group(2).lower()))
    return sorted(pairs)


def _parse_sheet(path):
    sch = []
    rows = _xlsx_rows(path, "schema_mapping")
    if rows:
        h = [c.lower() for c in rows[0]]
        i = h.index("schemaname") if "schemaname" in h else 0
        st = h.index("status") if "status" in h else -1
        for r in rows[1:]:
            if len(r) > i and r[i]:
                sch.append((r[i].lower(), not (st >= 0 and len(r) > st and r[st].strip().lower().startswith("inact"))))
    tbl = []
    rows = _xlsx_rows(path, "copybook_mapping")
    if rows:
        h = [c.lower() for c in rows[0]]
        i = h.index("postgres_tablename") if "postgres_tablename" in h else -1
        if i >= 0:
            tbl = sorted({r[i].lower() for r in rows[1:] if len(r) > i and r[i]})
    return sch, tbl


def names(refresh=False):
    """Schema and table names for the autocomplete fields, parsed from the Oracle SQL dump and the VSAM mapping sheet."""
    if refresh:
        _NAMES_CACHE.clear()
    out = {"schemas": [], "tables": [], "notes": [], "sources": {}}
    sc, tb = {}, {}
    dump = _oracle_dump_path()
    if dump and dump.is_file():
        try:
            pairs = _cached(dump, _parse_dump)
            out["sources"]["oracle"] = dump.name
            for o, t in pairs:
                if o:
                    sc.setdefault(o, {"name": o, "src": "Oracle", "active": True})
                    tb.setdefault(f"{o}.{t}", {"name": f"{o}.{t}", "src": "Oracle", "active": True})
                tb.setdefault(t, {"name": t, "src": "Oracle", "active": True})
        except OSError as e:
            out["notes"].append(f"Oracle dump unreadable: {e}")
    else:
        out["notes"].append("Oracle SQL dump not found (expected track_oracle/inputs/oracle_master_ddl.sql)")
    sheet = _vsam_sheet_path()
    if sheet:
        try:
            schemas, tables = _cached(sheet, _parse_sheet)
            out["sources"]["vsam"] = sheet.name
            for s, act in schemas:
                sc.setdefault(s, {"name": s, "src": "VSAM", "active": act})
            for t in tables:
                t = t.rsplit(".", 1)[-1]                       # offer the bare table name even if the sheet qualifies it
                if tb.setdefault(t, {"name": t, "src": "VSAM", "active": True})["src"] == "Oracle":
                    tb[t]["src"] = "Oracle, VSAM"
                for s, act in schemas:
                    tb.setdefault(f"{s}.{t}", {"name": f"{s}.{t}", "src": "VSAM", "active": act})
        except Exception as e:      # noqa: BLE001 - a damaged sheet must not break the page
            out["notes"].append(f"VSAM mapping sheet unreadable: {str(e)[:120]}")
    else:
        out["notes"].append("VSAM mapping sheet not found (expected track_vsam/inputs/vsam_master_mapping.xlsx)")
    out["schemas"] = sorted(sc.values(), key=lambda x: x["name"])
    out["tables"] = sorted(tb.values(), key=lambda x: x["name"])
    return out


def demo_names(refresh=False):
    src, sc, tb = {"oracle": "Oracle", "vsam": "VSAM"}, {}, {}
    for (s, t), track in sorted(_demo_catalog().items(), key=lambda x: x[1]):
        sc.setdefault(s, src.get(track, "Oracle"))
        tb.setdefault(t, src.get(track, "Oracle"))
        tb.setdefault(f"{s}.{t}", src.get(track, "Oracle"))
    out = lambda d: [{"name": n, "src": x, "active": True} for n, x in sorted(d.items())]      # noqa: E731
    return {"schemas": out(sc), "tables": out(tb), "notes": [], "sources": {"oracle": "oracle_master_ddl.sql (demo)", "vsam": "vsam_master_mapping.xlsx (demo)"}}


# ---------------------------------------------------------------- validate / reports
def validation():
    """The last validation of every layer and the last reconcile of every pair of layers, for the Validate & Reconcile page."""
    from engine.checks.sweep_results import reconcile_last, validate_last
    names, extra = ([ly.name for ly in _layers() if ly.extra == x] for x in (False, True))
    pairs = list(zip(names, names[1:])) + [(names[2], x) for x in extra if len(names) > 2]
    files = {r["name"]: r["id"] for r in _scan_files(("report",))}

    def link(d):                                               # the Excel report of a result, when it is still there
        return {**d, "file": files.get(d.get("report") or "", "")}
    out = {}
    for n in [*names, *extra]:
        d = validate_last(n)
        out[n] = {**link(d), "parts": {t: link(p) for t, p in d.get("parts", {}).items()}} if d else None
    return {"layers": out, "pairs": [{"from": a, "to": b, "result": link(d) if d else None} for a, b in pairs for d in [reconcile_last(a, b)]]}


# ---------------------------------------------------------------- settings
def settings():
    prof = [{"name": ly.name, "database": ly.database, "lock_timeout": ly.lock_timeout,
             "statement_timeout": ly.statement_timeout, "objects": ly.objects, "upstream": ly.upstream, "extra": ly.extra} for ly in _layers()]
    return {"layers": prof, "file": "settings/" + LAYERS_FILE.name if LAYERS_FILE.parent == BASE_DIR / "settings" else str(LAYERS_FILE), "mtime": str(LAYERS_FILE.stat().st_mtime_ns)}


# ---- layer profiles editor: only these fields of sweep_layers.json can be changed; name, order and manifest stay as they are, database names are in the settings file
LAYERS_LOCK = threading.Lock()


def _layer_value(layer, field, v):
    if field in ("lock_timeout", "statement_timeout") and isinstance(v, str) and re.fullmatch(r"0|[1-9]\d{0,8}(us|ms|s|min|h|d)", v):
        return v
    if field == "objects" and v in OBJECTS_MODES:
        return v
    hint = {"lock_timeout": "0 or a number with a unit, e.g. 30s, 5min", "statement_timeout": "0 or a number with a unit, e.g. 30s, 5min",
            "objects": " or ".join(OBJECTS_MODES)}
    if field not in hint:
        raise ValueError(f"{field}: this value cannot be changed here")
    raise ValueError(f"{layer}: {field.replace('_', ' ')} must be {hint[field]}")


def layers_save(body, who):
    """Changes values of sweep_layers.json: {"mtime", "changes": {layer: {field: value}}}. Backup first; the result must load, or nothing is written."""
    changes = body.get("changes")
    if not isinstance(changes, dict) or not changes or not all(isinstance(c, dict) and c for c in changes.values()):
        raise ValueError("nothing to save")
    demo = STATE["demo"]
    with LAYERS_LOCK:
        if demo:
            cur, token = demo_settings()["layers"], str(STATE.get("demo_layers_mtime", 1))
        else:
            token = str(LAYERS_FILE.stat().st_mtime_ns)
            doc = json.loads(LAYERS_FILE.read_text(encoding="utf-8"))
            cur = doc["layers"]
        if str(body.get("mtime")) != token:
            raise PermissionError("the file changed since you opened it; reload and try again")
        by = {ly["name"]: ly for ly in cur}
        for name in set(changes) & set(extra_names()) - set(by):          # the first own rule of an extra layer
            by[name] = {"name": name}
            cur.append(by[name])
        for name, fields in changes.items():
            if name not in by:
                raise ValueError(f"unknown layer {name!r}")
            for f, v in fields.items():
                v = _layer_value(name, f, v)
                by[name][f] = v
        backup = None
        if demo:
            STATE["demo_layers"], STATE["demo_layers_mtime"] = cur, int(token) + 1
        else:
            tmp = LAYERS_FILE.with_name(f".{LAYERS_FILE.name}.tmp{os.getpid()}")
            try:
                tmp.write_text(json.dumps(doc, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
                shutil.copymode(LAYERS_FILE, tmp)
                load_layers(tmp)
                backup = _new_backup(LAYERS_FILE)
                os.replace(tmp, LAYERS_FILE)
            except LayerError as e:
                raise ValueError(str(e)) from None
            finally:
                tmp.unlink(missing_ok=True)
    changed = sorted(f"{n}.{f}" for n, c in changes.items() for f in c)
    audit(who, "layers_edit", file=LAYERS_FILE.name, names=changed, backup=backup)
    return {"saved": changed, "backup": backup}


def _new_backup(p):
    """Copies p to <name>.bak.<time> and keeps the newest ENV_BACKUPS_KEEP; returns the name of the copy."""
    stamp, n_ = f"{p.name}.bak.{datetime.now():%Y%m%d_%H%M%S}", 0
    b = p.with_name(stamp)
    while b.exists():
        n_ += 1
        b = p.with_name(f"{stamp}_{n_}")
    shutil.copy2(p, b)
    for o in sorted(p.parent.glob(p.name + ".bak.*"))[:-ENV_BACKUPS_KEEP]:
        o.unlink()
    return b.name


# ---------------------------------------------------------------- read-only paged queries: load logs, load time, deltas, control tables
PAGE_SIZES = (25, 50, 100, 200, 500)
EXPORT_MAX = 50000
_DATE = re.compile(r"^\d{4}-\d{2}-\d{2}$")


def _ro(layer_name, sql, ms=30000):
    """Runs a SELECT in a READ ONLY session with a statement timeout; returns a list of dicts (text values)."""
    return _query(layer_name, sql, f"-c statement_timeout={int(ms)} -c default_transaction_read_only=on", ms / 1000 + 15)


def _c(k, label, kind="text"):
    return {"k": k, "label": label, "kind": kind}


_LOAD_LOG = ("(SELECT 'oracle' AS track, uri, target_schema AS schema, target_table AS \"table\", size_bytes, loaded_rows AS rows, seconds::numeric AS seconds, "
             "rows_per_sec, worker_id, status, loaded_at, left(message,300) AS message FROM sweep_ctl.oracle_load_log WHERE status = 'SUCCESS' UNION ALL "
             "SELECT 'vsam', uri, target_schema, target_table, size_bytes, loaded_rows, seconds::numeric, rows_per_sec, worker_id, status, loaded_at, "
             "left(message,300) FROM sweep_ctl.vsam_load_log WHERE status = 'SUCCESS') x")      # loaded files only; every attempt is in load_history
_STATUS = ["SUCCESS", "FAILED"]
_FULL_NAME = '("schema" || \'.\' || "table")'                # the search also finds schema.table; the filter "name" is this alone (the search of a Viewer) and has no box on the page
DATASETS = {
    "load_log": {"title": "Load log (files)", "sql": _LOAD_LOG, "date": "loaded_at", "order": '"loaded_at" DESC',
                 "cols": [_c("track", "Track"), _c("schema", "Schema"), _c("table", "Table", "mono"), _c("uri", "File", "s3"), _c("size_bytes", "Size", "bytes"),
                          _c("rows", "Rows", "int"), _c("seconds", "Load time", "secs"), _c("rows_per_sec", "Rows/s", "int"), _c("worker_id", "Worker", "int"),
                          _c("status", "Status", "status"), _c("loaded_at", "Loaded at", "ts"), _c("message", "Message", "long")],
                 "search": ["uri", "schema", "table", "message"],
                 "filters": {"track": ("eq", ["oracle", "vsam"]), "name": ("name", None)}},
    "attempts": {"title": "All load attempts (history)", "date": "finished_at", "order": '"finished_at" DESC',
                 "sql": ("(SELECT id, run_id, track, layer, CASE WHEN source = 'promote' THEN split_part(uri, '/', 3) ELSE upper(source) END AS source, uri, target_schema AS schema, target_table AS \"table\", status, rows_read, rows_inserted, rows_updated, "
                         "rows_unchanged, rows_rejected, rows_duplicates, round(extract(epoch FROM (finished_at - started_at))::numeric, 1) AS seconds, started_at, "
                         "finished_at, left(message,300) AS message FROM sweep_ctl.load_history) x"),
                 "cols": [_c("id", "#", "int"), _c("track", "Track"), _c("source", "Source"), _c("schema", "Schema"), _c("table", "Table", "mono"), _c("uri", "File / Delta", "s3"),
                          _c("status", "Status", "status"), _c("rows_read", "Read", "int"), _c("rows_inserted", "Inserted", "int"), _c("rows_updated", "Updated", "int"),
                          _c("rows_rejected", "Rejected", "int"), _c("seconds", "Time", "secs"), _c("finished_at", "Finished", "ts"), _c("message", "Message", "long")],
                 "search": ["uri", "schema", "table", "message", "run_id"],
                 "filters": {"track": ("eq", ["oracle", "vsam"]), "status": ("eq", _STATUS)}},
    "deltas": {"title": "Delta registry", "date": "applied_at", "order": '"applied_at" DESC',
               "sql": ("(SELECT delta_id, seq, run_id, target_schema AS schema, target_table AS \"table\", origin_layer, rows_inserted, rows_updated, rows_total, full_copy, "
                       "delta_table, (purged_at IS NOT NULL) AS purged, status, created_at, applied_at, left(source_uris,20000) AS source_uris, left(message,300) AS message "
                       "FROM sweep_ctl.delta_registry) x"),
               "cols": [_c("seq", "Seq", "int"), _c("schema", "Schema"), _c("table", "Table", "mono"), _c("origin_layer", "Origin"), _c("rows_inserted", "Inserted", "int"),
                        _c("rows_updated", "Updated", "int"), _c("rows_total", "Total", "int"), _c("full_copy", "Full copy", "bool"), _c("purged", "Purged", "bool"),
                        _c("status", "Status", "status"), _c("run_id", "Run", "mono"), _c("applied_at", "Applied", "ts")],
               "search": ["schema", "table", "run_id", "source_uris", "message"],
               "filters": {"status": ("eq", _STATUS)}},
    "runs": {"title": "Pipeline runs", "date": "started_at", "order": '"id" DESC',
             "sql": "(SELECT id, track, run_id, step_name, status, total_files, total_rows, total_bytes, duration_sec, left(message,300) AS message, started_at, completed_at FROM sweep_ctl.load_audit) x",
             "cols": [_c("id", "#", "int"), _c("track", "Track"), _c("step_name", "Step"), _c("status", "Status", "status"), _c("total_files", "Files", "int"), _c("total_rows", "Rows", "int"),
                      _c("total_bytes", "Bytes", "bytes"), _c("duration_sec", "Duration", "secs"), _c("run_id", "Run", "mono"), _c("started_at", "Started", "ts"), _c("message", "Message", "long")],
             "search": ["step_name", "run_id", "message"], "filters": {"track": ("eq", ["oracle", "vsam"]), "status": ("eq", _STATUS)}},
    "rejects": {"title": "Rejected rows (no row values are shown)", "date": "rejected_at", "order": '"id" DESC',
                "sql": "(SELECT id, track, target_schema AS schema, target_table AS \"table\", uri, row_no, reason, left(detail,300) AS detail, file_status, rejected_at FROM sweep_ctl.load_rejects) x",
                "cols": [_c("id", "#", "int"), _c("track", "Track"), _c("schema", "Schema"), _c("table", "Table", "mono"), _c("uri", "File", "s3"), _c("row_no", "Row", "int"),
                         _c("reason", "Reason"), _c("detail", "Detail", "long"), _c("rejected_at", "When", "ts")],
                "search": ["uri", "schema", "table", "reason", "detail"], "filters": {"track": ("eq", ["oracle", "vsam"])}},
    "reject_summary": {"title": "Rejects by reason", "date": None, "order": '"rows" DESC',
                       "sql": "(SELECT track, target_schema AS schema, target_table AS \"table\", reason, count(*) AS rows FROM sweep_ctl.load_rejects GROUP BY 1, 2, 3, 4) x",
                       "cols": [_c("track", "Track"), _c("schema", "Schema"), _c("table", "Table", "mono"), _c("reason", "Reason"), _c("rows", "Rejected rows", "int")],
                       "search": ["schema", "table", "reason"], "filters": {"track": ("eq", ["oracle", "vsam"])}},
    "promote_log": {"title": "Promote log", "date": "started_at", "order": '"id" DESC',
                    "sql": "(SELECT id, run_id, source_layer, target_layer, target_schema AS schema, target_table AS \"table\", track, seq, mode, inserted, updated, unchanged, rejected, status, left(message,300) AS message, started_at, finished_at FROM sweep_ctl.promote_log) x",
                    "cols": [_c("id", "#", "int"), _c("source_layer", "From"), _c("target_layer", "To"), _c("schema", "Schema"), _c("table", "Table", "mono"), _c("seq", "Seq", "int"),
                             _c("mode", "Mode"), _c("inserted", "Inserted", "int"), _c("updated", "Updated", "int"), _c("status", "Status", "status"), _c("started_at", "Started", "ts"), _c("message", "Message", "long")],
                    "search": ["schema", "table", "run_id", "message"],
                    "filters": {"target_layer": ("eq", ["silver", "gold", "diamond"]), "status": ("eq", _STATUS)}},
    "ddl_history": {"title": "DDL history", "date": "action_time", "order": '"id" DESC',
                    "sql": "(SELECT id, username, client_ip::text AS client_ip, action_time, command_tag, object_type, object_identity, left(query_text,400) AS query_text FROM sweep_ctl.ddl_history) x",
                    "cols": [_c("id", "#", "int"), _c("action_time", "When", "ts"), _c("username", "User"), _c("client_ip", "Client"), _c("command_tag", "Command"), _c("object_type", "Type"),
                             _c("object_identity", "Object", "mono"), _c("query_text", "SQL", "long")],
                    "search": ["object_identity", "query_text", "username", "command_tag", "object_type"], "filters": {}},
    "fe_ddl_log": {"title": "FE files applied", "date": "applied_at", "order": '"order_no" DESC',
                    "sql": "(SELECT file_name, order_no, status, applied_by, applied_at, duration_sec, left(message,300) AS message FROM sweep_ctl.fe_ddl_log) x",
                    "cols": [_c("order_no", "#", "int"), _c("file_name", "File", "mono"), _c("status", "Status", "status"), _c("applied_by", "By"), _c("applied_at", "Applied", "ts"),
                             _c("duration_sec", "Duration", "secs"), _c("message", "Message", "long")],
                    "search": ["file_name", "message"], "filters": {"status": ("eq", ["APPLIED", "PARTLY", "FAILED", "RUNNING"])}},
    "fe_ddl_statements": {"title": "FE statements", "date": "applied_at", "order": '"applied_at" DESC, "file_name", "line_no"',
                    "sql": "(SELECT file_name, line_no, status, sqlstate, left(message,300) AS message, attempts, duration_ms, applied_by, applied_at, left(statement,300) AS statement FROM sweep_ctl.fe_ddl_statements) x",
                    "cols": [_c("file_name", "File", "mono"), _c("line_no", "Line", "int"), _c("status", "Status", "status"), _c("sqlstate", "SQLSTATE", "mono"), _c("message", "Message", "long"), _c("attempts", "Runs", "int"),
                             _c("duration_ms", "ms", "int"), _c("applied_by", "By"), _c("applied_at", "Last run", "ts"), _c("statement", "SQL", "long")],
                    "search": ["file_name", "message", "statement"], "filters": {"status": ("eq", ["PASSED", "SKIPPED", "FAILED"])}},
    "model_run_log": {"title": "Data-model runs", "date": "started_at", "order": '"id" DESC',
                      "sql": "(SELECT id, run_id, model, status, mode, started_at, ended_at, exit_code, left(message,300) AS message FROM sweep_ctl.model_run_log) x",
                      "cols": [_c("id", "#", "int"), _c("model", "Model", "mono"), _c("status", "Status", "status"), _c("mode", "Mode"), _c("started_at", "Started", "ts"),
                               _c("ended_at", "Ended", "ts"), _c("exit_code", "Exit", "int"), _c("run_id", "Run", "mono"), _c("message", "Message", "long")],
                      "search": ["model", "run_id", "message"], "filters": {"status": ("eq", ["SUCCESS", "FAILED", "SKIPPED"])}},
    "object_log": {"title": "Objects (views, functions ...)", "date": "applied_at", "order": '"id" DESC',
                   "sql": "(SELECT id, layer, object_type, schema_name, name, status, track, left(message,300) AS message, applied_at FROM sweep_ctl.object_log) x",
                   "cols": [_c("id", "#", "int"), _c("layer", "Layer"), _c("object_type", "Type"), _c("schema_name", "Schema"), _c("name", "Name", "mono"), _c("status", "Status", "status"),
                            _c("applied_at", "Applied", "ts"), _c("message", "Message", "long")],
                   "search": ["schema_name", "name", "message", "object_type"], "filters": {"status": ("eq", ["APPLIED", "FAILED"])}},
    "schema_version": {"title": "Control-schema migrations", "date": "applied_at", "order": '"version" DESC',
                       "sql": "(SELECT version, name, applied_at, applied_by FROM sweep_ctl.schema_version) x",
                       "cols": [_c("version", "Version", "int"), _c("name", "Name"), _c("applied_at", "Applied", "ts"), _c("applied_by", "By")], "search": ["name"], "filters": {}},
}
CTL_DATASETS = ["promote_log", "ddl_history", "fe_ddl_log", "fe_ddl_statements", "model_run_log", "object_log", "schema_version", "load_log", "attempts", "runs", "rejects", "deltas"]
LOADTIME_BY = {"file": ["track", "uri", "schema", "table"], "table": ["schema", "table"], "schema": ["schema"]}
_LABELS = {"track": "Track", "uri": "File", "schema": "Schema", "table": "Table"}


def datasets_meta():
    out = {}
    for key, ds in DATASETS.items():
        lab = {c["k"]: c["label"] for c in ds["cols"]}
        opts = {"target_layer": list(layer_names()[1:])}
        out[key] = {"title": ds["title"], "cols": ds["cols"], "date": ds["date"],
                    "filters": [{"k": k, "label": lab.get(k, k), "type": t, "options": opts.get(k, o)} for k, (t, o) in ds["filters"].items() if t != "name"]}
    out["load_log"]["ctl"] = False
    return {"datasets": out, "ctl": CTL_DATASETS}


def _clean(v, n=80):
    return str(v).replace("\x00", "").strip()[:n]


def _ist_days(col, p):
    """Conditions of the dates `from` and `to`: days in IST, as the pages show the times (the database has its own clock)."""
    day = lambda d, n: f"({_lit(d)}::date + {n} - interval '{IST - _db_offset()} seconds')"      # noqa: E731
    return [f"{col} {op} {day(p[k], n)}" for k, op, n in (("from", ">=", 0), ("to", "<", 1)) if _DATE.match(p.get(k, ""))]


def build_where(ds, p):
    """WHERE clause of a dataset from the request parameters (search, f_<filter>, from, to). Only whitelisted columns are ever named."""
    w = []
    s = _clean(p.get("q", ""))
    if s:
        cols = [f'"{c}"' for c in ds["search"]] + [_FULL_NAME] * ({"schema", "table"} <= set(ds["search"]))
        w.append("(" + " OR ".join(f'{c}::text ILIKE {_lit("%" + s + "%")}' for c in cols) + ")")
    for k, (kind, _opts) in ds["filters"].items():
        v = _clean(p.get("f_" + k, ""))
        if v:
            col = _FULL_NAME if kind == "name" else f'"{k}"'
            w.append(f'{col}::text = {_lit(v)}' if kind == "eq" else f'{col}::text ILIKE {_lit("%" + v + "%")}')
    if ds.get("date"):
        w += _ist_days(f'"{ds["date"]}"', p)
    return ("WHERE " + " AND ".join(w)) if w else ""


def _page(p, export=False):
    try:
        size = int(p.get("size", 50))
    except ValueError:
        size = 50
    size = EXPORT_MAX if export else (size if size in PAGE_SIZES else 50)
    try:
        page = max(0, min(int(p.get("page", 0)), 100000))
    except ValueError:
        page = 0
    return size, page


def _order(ds_cols, p, default):
    keys = {c["k"] for c in ds_cols}
    k = p.get("sort", "")
    if k in keys:
        return f'ORDER BY "{k}" {"ASC" if p.get("dir") == "asc" else "DESC"} NULLS LAST'
    return "ORDER BY " + default


def build_select(ds, p, export=False):
    size, page = _page(p, export)
    cols = ", ".join(f'"{c["k"]}"' for c in ds["cols"])
    return (f"SELECT {cols} FROM {ds['sql']} {build_where(ds, p)} {_order(ds['cols'], p, ds['order'])} LIMIT {size + 1} OFFSET {page * size}"), size, page


# What one layer got by itself: a copied layer also holds the history of the layer it was copied from (rows finished before copied_at)
_OWN = "finished_at > COALESCE((SELECT max(copied_at) FROM sweep_ctl.layer_identity), '-infinity')"
# The promotes of a layer with the columns of the load log; the pieces of one big full copy are one promote (same uri)
_PROMOTES = ("(SELECT track, uri, target_schema AS schema, target_table AS \"table\", NULL::bigint AS size_bytes, rows_inserted + rows_updated AS rows, "
             "round(extract(epoch FROM finished_at - started_at)::numeric, 1) AS seconds, finished_at AS loaded_at, left(message,300) AS message "
             f"FROM sweep_ctl.load_history WHERE source = 'promote' AND status = 'SUCCESS' AND {_OWN}) x")


def layer_copy(layer):
    """The day 1 copy of a layer: {from, at, seconds, tables, rows}, or None when the layer was not filled by a copy."""
    r = _ro(layer, "SELECT copied_from, copied_at::timestamp(0) AS at, copied_seconds, copied_tables, copied_rows FROM sweep_ctl.layer_identity WHERE copied_from IS NOT NULL LIMIT 1")
    return {"from": r[0]["copied_from"], "at": r[0]["at"], "seconds": _int(r[0]["copied_seconds"]) if r[0]["copied_seconds"] else None, "tables": _int(r[0]["copied_tables"]), "rows": _int(r[0]["copied_rows"])} if r else None


def data_page(p, export=False):
    ds = DATASETS.get(p.get("ds", ""))
    if not ds:
        return {"error": "unknown dataset"}
    layer = p.get("layer", "bronze")
    if layer not in layer_names():
        return {"error": "bad layer"}
    own = p.get("own") == "1" and p["ds"] == "attempts" and layer != "bronze"             # Load log: without the entries that came with the copy
    sql, size, page = build_select({**ds, "sql": ds["sql"].replace("FROM sweep_ctl.load_history)", f"FROM sweep_ctl.load_history WHERE {_OWN})")} if own else ds, p, export)
    rows, copied = _par(lambda: _ro(layer, sql), lambda: layer_copy(layer) if own and not export else None)
    return {"cols": ds["cols"], "rows": rows[:size], "has_more": len(rows) > size, "page": page, "size": size, **({"copy": copied} if own else {})}


def _loadtime_cols(keys, promotes):
    """Bronze: load times of files. The other layers: their promotes (no file sizes)."""
    return [_c(k, _LABELS[k], {"uri": "s3", "table": "mono"}.get(k, "text")) for k in keys] + [
        _c("files", "Promotes" if promotes else "Files", "int"), _c("rows", "Rows", "int"), *([] if promotes else [_c("size_bytes", "Size", "bytes")]),
        _c("seconds", "Promote time" if promotes else "Load time", "secs"), _c("rows_per_sec", "Avg rows/s", "int"),
        _c("max_seconds", "Slowest promote" if promotes else "Slowest file", "secs"), _c("last_load", "Last promote" if promotes else "Last load", "ts")]


def _loadtime_by(p, layer):
    by = p.get("by", "table")
    if by not in LOADTIME_BY or by == "file" and layer != "bronze":
        raise ValueError("by: file|table|schema" if layer == "bronze" else "by: table|schema (only bronze loads files)")
    return LOADTIME_BY[by]


def _loadtime_sql(p, export=False):
    layer = p.get("layer", "bronze")
    ds = DATASETS["load_log"] if layer == "bronze" else {**DATASETS["load_log"], "sql": _PROMOTES}
    keys, count = _loadtime_by(p, layer), "count(*)" if layer == "bronze" else "count(DISTINCT (uri, schema, \"table\"))"
    grp = ", ".join(f'"{k}"' for k in keys)
    cols = _loadtime_cols(keys, layer != "bronze")
    inner = (f"SELECT {grp}, {count} AS files, COALESCE(sum(rows),0) AS rows, COALESCE(sum(size_bytes),0) AS size_bytes, COALESCE(sum(seconds),0) AS seconds, "
             f"CASE WHEN sum(seconds) > 0 THEN round(sum(rows) / sum(seconds)) END AS rows_per_sec, max(seconds) AS max_seconds, "
             f"max(loaded_at) AS last_load FROM {ds['sql']} {build_where(ds, p)} GROUP BY {grp}")
    size, page = _page(p, export)
    order = _order(cols, p, '"seconds" DESC')
    totals = (f"SELECT {count} AS files, COALESCE(sum(rows),0) AS rows, COALESCE(sum(seconds),0) AS seconds, COALESCE(sum(size_bytes),0) AS size_bytes, "
              f"CASE WHEN sum(seconds) > 0 THEN round(sum(rows)/sum(seconds)) END AS rows_per_sec FROM {ds['sql']} {build_where(ds, p)}")
    return cols, inner, f"SELECT * FROM ({inner}) g {order} LIMIT {size + 1} OFFSET {page * size}", totals, size, page


def loadtime(p, export=False):
    layer = p.get("layer", "bronze")
    if layer not in layer_names():
        return {"error": "bad layer"}
    cols, inner, sql, totals, size, page = _loadtime_sql(p, export)
    keys = LOADTIME_BY[p.get("by", "table")]
    rows, chart, tot, copied = _par(lambda: _ro(layer, sql), lambda: _ro(layer, f"SELECT * FROM ({inner}) g ORDER BY \"seconds\" DESC LIMIT 10") if not export else [],
                                    lambda: _ro(layer, totals), lambda: layer_copy(layer) if layer != "bronze" and not export else None)
    return {"cols": cols, "copy": copied, "rows": rows[:size], "has_more": len(rows) > size, "page": page, "size": size, "totals": tot[0] if tot else {},
            "chart": [{"uri": r.get("uri") or "", "label": " . ".join(str(r[k]) for k in keys if k not in ("track", "uri")).replace("None", ""), "seconds": r["seconds"], "rows": r["rows"]} for r in chart]}


def export_csv(p):
    """(filename, csv text) of the current filter, up to EXPORT_MAX rows."""
    d = loadtime(p, export=True) if p.get("ds") == "loadtime" else objects_page(p, export=True) if p.get("ds") == "objects" else data_page(p, export=True)
    if d.get("error"):
        raise ValueError(d["error"])
    out = io.StringIO()
    w = csv.writer(out)
    w.writerow([c["label"] for c in d["cols"]])
    for r in d["rows"]:
        w.writerow([r.get(c["k"], "") for c in d["cols"]])
    return f"sweep_{p.get('ds', 'data')}_{datetime.now():%Y%m%d_%H%M}.csv", out.getvalue()


# ---------------------------------------------------------------- Objects Explorer and the Dashboard counts (read from the PostgreSQL catalogs)
# type -> (tab, one, many, [(row key, column title)]); "tables" = the table(s) the object belongs to, reads or is used by
OBJ_TYPES = {
    "pk": ("PK", "Primary keys (PK)", "primary keys", [("tables", "Table"), ("d1", "Columns")]),
    "fk": ("FK", "Foreign keys (FK)", "foreign keys", [("tables", "Table"), ("d1", "Columns"), ("d2", "References")]),
    "uk": ("UK / AK", "Unique / alternate keys (UK, AK)", "unique / alternate keys", [("tables", "Table"), ("d1", "Columns")]),
    "check": ("Checks", "Check constraints", "check constraints", [("tables", "Table"), ("d1", "Condition")]),
    "index": ("Indexes", "Indexes", "indexes", [("tables", "Table"), ("d1", "Definition"), ("d2", "Unique")]),
    "view": ("Views", "Views", "views", [("tables", "Reads")]),
    "matview": ("Mat. views", "Materialized views", "materialized views", [("tables", "Reads")]),
    "sequence": ("Sequences", "Sequences", "sequences", [("tables", "Table"), ("d1", "Column"), ("d2", "Type")]),
    "trigger": ("Triggers", "Triggers", "triggers", [("tables", "Table"), ("d1", "Fires"), ("d2", "Function")]),
    "trigfunc": ("Trigger func.", "Trigger functions", "trigger functions", [("tables", "Used by")]),
    "function": ("Functions", "Functions", "functions", [("d1", "Arguments"), ("d2", "Returns")]),
    "procedure": ("Procedures", "Procedures", "procedures", [("d1", "Arguments")]),
    "type": ("Types", "Types", "types", [("d1", "Kind"), ("d2", "Definition")])}
OBJ_LOGIC = {("check", "d1"), ("type", "d2"), ("index", "d1")}      # expressions: not for Viewers
_OBJ_IN_TABLE = {"pk", "fk", "uk", "check", "index", "sequence", "trigger"}        # the table is part of the identity
_OBJ_NO_TABLE = {"function", "procedure", "type"}
_OBJ_NS = "n.nspname !~ '^(pg_|sweep_)' AND n.nspname NOT IN ('public', 'information_schema')"
_NOT_EXT = "NOT EXISTS (SELECT 1 FROM pg_depend x WHERE x.classid = '{0}'::regclass AND x.objid = {1}.oid AND x.deptype = 'e')"
_OBJ_TAB = f"pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace WHERE {_OBJ_NS} AND {_NOT_EXT.format('pg_class', 'c')}"
_COLS_OF = "(SELECT string_agg(a.attname, ', ' ORDER BY k.i) FROM unnest(k0.{0}) WITH ORDINALITY k(n, i) JOIN pg_attribute a ON a.attrelid = k0.{1} AND a.attnum = k.n)"
# one row per object; partitions and their own copies of keys, indexes and triggers are left out. n: only for the rows '#table' / '#partition' (counts per schema); '#name' = one table
OBJ_SQL = f"""
WITH rel AS MATERIALIZED (SELECT c.oid, c.relkind, c.relispartition, n.nspname AS s, c.relname AS r, n.nspname || '.' || c.relname AS f FROM {_OBJ_TAB}),
     own AS MATERIALIZED (SELECT * FROM rel WHERE NOT relispartition AND relkind IN ('r', 'p', 'm', 'v')),
     fn AS MATERIALIZED (SELECT p.oid, p.prokind, p.proname, p.prorettype, n.nspname AS s FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace
            WHERE {_OBJ_NS} AND p.prokind IN ('f', 'p', 'w') AND {_NOT_EXT.format('pg_proc', 'p')})
SELECT CASE WHEN relispartition THEN '#partition' ELSE '#table' END AS type, s AS schema, '' AS name, '' AS tables, '' AS d1, '' AS d2, count(*) AS n
  FROM rel WHERE relkind IN ('r', 'p') GROUP BY 1, 2
UNION ALL
SELECT '#name', s, r, f, '', '', 0 FROM own WHERE relkind IN ('r', 'p')
UNION ALL
SELECT CASE k0.contype WHEN 'p' THEN 'pk' WHEN 'f' THEN 'fk' WHEN 'u' THEN 'uk' ELSE 'check' END, t.s, k0.conname, t.f,
       CASE WHEN k0.contype = 'c' THEN left(pg_get_constraintdef(k0.oid), 300) ELSE {_COLS_OF.format('conkey', 'conrelid')} END,
       CASE WHEN k0.contype = 'f' THEN (SELECT n.nspname || '.' || c.relname FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace WHERE c.oid = k0.confrelid)
                                       || ' (' || {_COLS_OF.format('confkey', 'confrelid')} || ')' ELSE '' END, 0
  FROM pg_constraint k0 JOIN own t ON t.oid = k0.conrelid WHERE k0.contype IN ('p', 'f', 'u', 'c') AND k0.conparentid = 0
UNION ALL
SELECT 'index', t.s, c.relname, t.f, left(substring(pg_get_indexdef(i.indexrelid) FROM ' USING (.*)$'), 300), CASE WHEN i.indisunique THEN 'yes' ELSE '' END, 0
  FROM pg_index i JOIN own t ON t.oid = i.indrelid JOIN pg_class c ON c.oid = i.indexrelid
 WHERE NOT EXISTS (SELECT 1 FROM pg_constraint k WHERE k.conindid = i.indexrelid AND k.contype IN ('p', 'u', 'x'))
UNION ALL
SELECT CASE t.relkind WHEN 'v' THEN 'view' ELSE 'matview' END, t.s, t.r,
       (SELECT string_agg(DISTINCT n.nspname || '.' || c.relname, ', ') FROM pg_rewrite w JOIN pg_depend d ON d.classid = 'pg_rewrite'::regclass AND d.objid = w.oid
               AND d.refclassid = 'pg_class'::regclass JOIN pg_class c ON c.oid = d.refobjid AND c.oid <> t.oid AND c.relkind IN ('r', 'p', 'v', 'm', 'f')
               JOIN pg_namespace n ON n.oid = c.relnamespace WHERE w.ev_class = t.oid), '', '', 0
  FROM own t WHERE t.relkind IN ('v', 'm')
UNION ALL
SELECT 'sequence', q.s, q.r, t.f, a.attname, format_type(e.seqtypid, NULL), 0
  FROM rel q JOIN pg_sequence e ON e.seqrelid = q.oid
  LEFT JOIN pg_depend d ON d.classid = 'pg_class'::regclass AND d.objid = q.oid AND d.refclassid = 'pg_class'::regclass AND d.deptype IN ('a', 'i') AND d.refobjsubid > 0
  LEFT JOIN rel t ON t.oid = d.refobjid LEFT JOIN pg_attribute a ON a.attrelid = d.refobjid AND a.attnum = d.refobjsubid
UNION ALL
SELECT 'trigger', t.s, g.tgname, t.f, CASE WHEN g.tgtype & 2 <> 0 THEN 'BEFORE ' WHEN g.tgtype & 64 <> 0 THEN 'INSTEAD OF ' ELSE 'AFTER ' END || concat_ws(' OR ', CASE WHEN g.tgtype & 4 <> 0 THEN 'INSERT' END,
            CASE WHEN g.tgtype & 16 <> 0 THEN 'UPDATE' END, CASE WHEN g.tgtype & 8 <> 0 THEN 'DELETE' END, CASE WHEN g.tgtype & 32 <> 0 THEN 'TRUNCATE' END) || CASE g.tgenabled WHEN 'D' THEN ' (disabled)' ELSE '' END,
       (SELECT n.nspname || '.' || p.proname FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace WHERE p.oid = g.tgfoid), 0
  FROM pg_trigger g JOIN own t ON t.oid = g.tgrelid WHERE NOT g.tgisinternal
UNION ALL
SELECT 'trigfunc', f.s, f.proname, (SELECT string_agg(DISTINCT t.f, ', ') FROM pg_trigger g JOIN own t ON t.oid = g.tgrelid WHERE g.tgfoid = f.oid AND NOT g.tgisinternal), '', '', 0
  FROM fn f WHERE f.prorettype = 'trigger'::regtype
UNION ALL
SELECT CASE f.prokind WHEN 'p' THEN 'procedure' ELSE 'function' END, f.s, f.proname, '', pg_get_function_identity_arguments(f.oid), COALESCE(pg_get_function_result(f.oid), ''), 0
  FROM fn f WHERE f.prorettype <> 'trigger'::regtype
UNION ALL
SELECT 'type', n.nspname, y.typname, '', CASE y.typtype WHEN 'e' THEN 'enum' WHEN 'd' THEN 'domain' WHEN 'r' THEN 'range' ELSE 'composite' END,
       left(CASE y.typtype WHEN 'e' THEN (SELECT string_agg(e.enumlabel, ', ' ORDER BY e.enumsortorder) FROM pg_enum e WHERE e.enumtypid = y.oid) WHEN 'd' THEN format_type(y.typbasetype, y.typtypmod)
            WHEN 'c' THEN (SELECT string_agg(a.attname || ' ' || format_type(a.atttypid, a.atttypmod), ', ' ORDER BY a.attnum) FROM pg_attribute a
                            WHERE a.attrelid = y.typrelid AND a.attnum > 0 AND NOT a.attisdropped) ELSE '' END, 300), 0
  FROM pg_type y JOIN pg_namespace n ON n.oid = y.typnamespace WHERE {_OBJ_NS} AND {_NOT_EXT.format('pg_type', 'y')}
   AND (y.typtype IN ('e', 'd', 'r') OR (y.typtype = 'c' AND EXISTS (SELECT 1 FROM pg_class c WHERE c.oid = y.typrelid AND c.relkind = 'c')))
"""
OBJ_CACHE = {}                       # "data": the merged list, "at": when it was read (kept OBJ_TTL seconds, one minute when a layer could not be read)
OBJ_LOCK = threading.Lock()
OBJ_TTL = 300


def _obj_tracks():
    """{'schema.table': {'Oracle', 'VSAM'}} from the layer manifests, then from the load history for tables that no manifest names."""
    out, name = {}, {"oracle": "Oracle", "vsam": "VSAM"}
    for ly in _layers():
        rows = _safe(manifest_rows, ly, include_disabled=True)
        for r in rows if isinstance(rows, list) else []:
            out.setdefault(f"{r['schema']}.{r['table']}", set()).add(name.get(r["track"], r["track"]))
    seen = _safe(_ro, "bronze", f"SELECT DISTINCT track, lower(target_schema || '.' || target_table) AS t FROM {CTL_SCHEMA}.load_history WHERE track IS NOT NULL")
    listed = set(out)
    for r in seen if isinstance(seen, list) else []:
        if r["t"] not in listed:
            out.setdefault(r["t"], set()).add(name.get(r["track"], r["track"]))
    return out


def _obj_left_out():
    """
    {layer: {'schema.table'}}: the tables that a table list has and the list of this layer does not enable. SWEEP does not bring them there, for example the VSAM tables that no data model
    reads, so they and what belongs to them are not missing. A layer without a list leaves nothing out.
    """
    lists = {ly.name: _safe(manifest_rows, ly, include_disabled=True) for ly in _layers()}
    on = {n: {f"{r['schema']}.{r['table']}" for r in rows if r.get("enabled", True)} for n, rows in lists.items() if isinstance(rows, list) and rows}
    every = {f"{r['schema']}.{r['table']}" for rows in lists.values() if isinstance(rows, list) for r in rows}
    return {n: every - names for n, names in on.items()}


def _obj_merge(by_layer, tracks, left=None):
    """One row per object with the layers that have it. by_layer: {layer: rows of OBJ_SQL, or None when the layer could not be read}; left: _obj_left_out()."""
    layers, objs, counts, per, tabs_in, parts = list(by_layer), {}, {}, {}, {}, {}
    for ly, rows in by_layer.items():
        if rows is None:
            continue
        per[ly] = {"tables": 0, "partitions": 0, "schemas": 0}
        for r in rows:
            t = r["type"]
            if t == "#name":
                tabs_in.setdefault(r["tables"], set()).add(ly)
                parts[r["tables"]] = (r["schema"], r["name"])          # a name can have a dot of its own
                continue
            if t[0] == "#":
                per[ly]["tables" if t == "#table" else "partitions"] += _int(r["n"])
                per[ly]["schemas"] += t == "#table"
                continue
            key = (t, r["schema"], r["name"], (r["tables"] or "") if t in _OBJ_IN_TABLE else "", r["d1"] if t in ("function", "procedure") else "")
            o = objs.get(key)
            if o is None:
                o = objs[key] = {"id": hashlib.sha1("\0".join(key).encode()).hexdigest()[:16], "type": t, "schema": r["schema"], "name": r["name"], "tables": r["tables"] or "",
                                 "d1": r["d1"] or "", "d2": r["d2"] or "", "has": set()}
            o["has"].add(ly)
            counts[(t, ly)] = counts.get((t, ly), 0) + 1
    views = {f"{o['schema']}.{o['name']}": o["tables"].split(", ") for o in objs.values() if o["type"] in ("view", "matview") and o["tables"]}

    def track_of(tab, seen):
        if tab in views and tab not in seen:                   # a view that reads a view: the tables behind it
            return set().union(*(track_of(x, seen | {tab}) for x in views[tab]))
        return tracks.get(tab.lower(), set())

    def tables_of(tab, seen=frozenset()):
        return set().union(*(tables_of(x, seen | {tab}) for x in views[tab] if x not in seen)) if tab in views else {tab}

    def left_out(tab, ly):
        return bool(left) and tab.lower() in left.get(ly, ()) and ly not in tabs_in.get(tab, ())

    def states(has, needs=(), some=any):                       # yes / missing (an earlier layer has it) / no / ? (the layer could not be read)
        out, up = {}, False
        for ly in layers:
            out[ly] = "?" if by_layer[ly] is None else "yes" if ly in has else "missing" if up and not (needs and some(left_out(x, ly) for x in needs)) else "no"
            up = up or out[ly] == "yes"
        return out
    memo = {}
    for o in objs.values():
        tabs = o["tables"].split(", ") if o["tables"] else []
        # no table at all: only the Oracle schema objects are created that way
        k = o["tables"]
        if k not in memo:
            memo[k] = ", ".join(sorted(set().union(*(track_of(x, frozenset()) for x in tabs)))) if tabs else "Oracle"
        o["track"], o["real"] = memo[k], ", ".join(x for x in tabs if x not in views)      # real: without the views that a view reads
        need = set().union(*(tables_of(x) for x in tabs)) | ({o["d2"].rpartition(" (")[0]} if o["type"] == "fk" else set())      # a view needs all of its tables, a foreign key both
        o.update(states(o.pop("has"), need, all if o["type"] == "trigfunc" else any))
    tabs_ = {f: states(has, [f]) for f, has in tabs_in.items()}
    return {"layers": layers, "rows": list(objs.values()), "counts": counts, "per": per, "tabs": tabs_, "parts": parts}


def objects_load(refresh=False):
    with OBJ_LOCK:                                             # one reader at a time; the others get its result
        age = time.time() - OBJ_CACHE.get("at", 0)
        d = OBJ_CACHE.get("data")
        if d and age < (60 if d["errors"] else OBJ_TTL) and not (refresh and age > 5):
            return d
        by, errors = {}, {}
        lay = _layers()
        tracks, left, *res = _par(_obj_tracks, _obj_left_out, *[lambda ly=ly: _safe(_ro, ly.name, OBJ_SQL, 60000) for ly in lay])
        for ly, r in zip(lay, res):
            by[ly.name] = r if isinstance(r, list) else None
            if isinstance(r, dict):
                errors[ly.name] = r["error"][:300]
        d = {**_obj_merge(by, tracks, left), "errors": errors}
        OBJ_CACHE.update(data=d, at=time.time())
        return d


def _obj_summary(d):
    n = lambda f: {ly: None if ly in d["errors"] else f(ly) for ly in d["layers"]}  # noqa: E731
    rows = [{"k": "", "label": lab, "n": n(lambda ly, k=k: d["per"][ly][k])} for k, lab in (("schemas", "Schemas"), ("tables", "Tables"), ("partitions", "Partitions"))]
    rows += [{"k": k, "label": t[1], "n": n(lambda ly, k=k: d["counts"].get((k, ly), 0))} for k, t in OBJ_TYPES.items()]
    return {"layers": d["layers"], "rows": rows, "errors": d["errors"]}


def objects_summary(p):
    return _obj_summary(objects_load(p.get("refresh") == "1"))


def objects_page(p, export=False, viewer=False):
    return _obj_page(objects_load(p.get("refresh") == "1"), p, export, viewer)


def _obj_board(d, typ):
    """Tiles (objects per type, how many are missing somewhere) and the schema x layer map of one type."""
    typ, layers = typ if typ in OBJ_TYPES else "pk", d["layers"]
    tiles = {k: {"k": k, "label": v[0], "long": v[1], "what": v[2], "n": 0, "missing": 0} for k, v in OBJ_TYPES.items()}
    heat = {}
    for o in d["rows"]:
        states = [o[ly] for ly in layers]
        x = tiles[o["type"]]
        x["n"] += 1
        x["missing"] += "missing" in states
        if o["type"] == typ:
            h = heat.setdefault(o["schema"], {"schema": o["schema"], "n": 0, "bad": 0, "yes": [0] * len(layers), "missing": [0] * len(layers)})
            h["n"] += 1
            h["bad"] += "missing" in states
            for i, s in enumerate(states):
                h["yes"][i] += s == "yes"
                h["missing"][i] += s == "missing"
    return {"type": typ, "layers": layers, "types": list(tiles.values()), "schemas": sorted(heat.values(), key=lambda h: h["schema"].lower()), "errors": d["errors"]}


def objects_board(p):
    return _obj_board(objects_load(p.get("refresh") == "1"), p.get("type"))


def _obj_missing(o, layers):
    return any(o[ly] == "missing" for ly in layers)


def _obj_out(o, layers, viewer=False):
    return {**{k: "" if viewer and (o["type"], k) in OBJ_LOGIC else o[k] for k in ("id", "type", "schema", "name", "tables", "real", "d1", "d2", "track")}, **{ly: o[ly] for ly in layers}}


def _obj_split(d):
    """'schema.table' -> (schema, table)"""
    return lambda f: d.get("parts", {}).get(f) or tuple(f.split(".", 1) if "." in f else ("", f))


def _obj_tree(d):
    """The schemas with their tables: how many objects belong to each and how many of them are missing in a later layer."""
    out, layers, split = {}, d["layers"], _obj_split(d)
    at = lambda s: out.setdefault(s, {"s": s, "n": 0, "miss": 0, "tables": {}})      # noqa: E731
    tab = lambda f: at(split(f)[0])["tables"].setdefault(split(f)[1], [0, 0])      # noqa: E731
    for f in d.get("tabs", {}):
        tab(f)
    views = {f"{o['schema']}.{o['name']}" for o in d["rows"] if o["type"] in ("view", "matview")}
    for o in d["rows"]:
        s, miss = at(o["schema"]), _obj_missing(o, layers)
        s["n"] += 1
        s["miss"] += miss
        for f in o["tables"].split(", ") if o["tables"] else []:
            if f not in views:                                 # a view can read a view: that is not a table
                x = tab(f)
                x[0] += 1
                x[1] += miss
    return {"layers": layers, "errors": d["errors"], "schemas": [{**s, "tables": [[n, *s["tables"][n]] for n in sorted(s["tables"], key=str.lower)]} for s in sorted(out.values(), key=lambda s: s["s"].lower())]}


def objects_tree(p):
    return _obj_tree(objects_load(p.get("refresh") == "1"))


def _obj_schema(d, schema, viewer=False):
    """One schema: how many objects of each type, its tables with what they have, and the objects that belong to none of its tables."""
    layers, want, split = d["layers"], schema.strip().lower(), _obj_split(d)
    rows = [o for o in d["rows"] if o["schema"].lower() == want]
    tabs = {split(f)[1]: {"c": {}, "miss": [0] * len(layers), "in": [st[ly] for ly in layers], "bad": False} for f, st in d.get("tabs", {}).items() if split(f)[0].lower() == want}
    if not rows and not tabs:
        return {"error": f"{schema}: this schema is not in the list any more. Refresh the page."}
    views, rest = {f"{o['schema']}.{o['name']}" for o in d["rows"] if o["type"] in ("view", "matview")}, {}
    for o in rows:
        own = [split(f)[1] for f in o["tables"].split(", ") if f and split(f)[0] == o["schema"] and f not in views]
        for n in own:
            x = tabs.setdefault(n, {"c": {}, "miss": [0] * len(layers), "in": [""] * len(layers), "bad": False})
            x["c"][o["type"]] = x["c"].get(o["type"], 0) + 1
            x["miss"] = [m + (o[ly] == "missing") for m, ly in zip(x["miss"], layers)]
            x["bad"] = x["bad"] or _obj_missing(o, layers)
        if not own:
            rest.setdefault(o["type"], []).append(_obj_out(o, layers, viewer))
    types = {k: {"k": k, "label": v[0], "n": 0, "missing": 0} for k, v in OBJ_TYPES.items()}
    for o in rows:
        types[o["type"]]["n"] += 1
        types[o["type"]]["missing"] += _obj_missing(o, layers)
    by = lambda o: o["name"].lower()      # noqa: E731
    return {"schema": rows[0]["schema"] if rows else schema, "layers": layers, "errors": d["errors"], "types": [x for x in types.values() if x["n"]],
            "tables": [{"t": n, **{k: tabs[n][k] for k in ("c", "miss", "in")}} for n in sorted(tabs, key=lambda n: (not tabs[n]["bad"], n.lower()))],
            "rest": [{"k": k, "rows": sorted(rest[k], key=by)} for k in OBJ_TYPES if k in rest]}


def objects_schema(p, viewer=False):
    return _obj_schema(objects_load(), str(p.get("schema") or ""), viewer)


_TABLE_GROUPS = ("pk", "fk", "uk", "check", "index", "trigger", "sequence", "view", "matview", "trigfunc")


def _obj_table(d, table, viewer=False):
    """One table: everything that belongs to it, by type, and the foreign keys of other tables that point to it."""
    want, layers = table.strip().lower(), d["layers"]
    near = [o for o in d["rows"] if o["tables"] and want in o["tables"].lower().split(", ")]
    kids = [o for o in d["rows"] if o["type"] == "fk" and o["d2"].rpartition(" (")[0].lower() == want and o["tables"].lower() != want]
    name = next((f for f in d.get("tabs", {}) if f.lower() == want), None) or next((f for o in near for f in o["tables"].split(", ") if f.lower() == want), None)
    if name is None:
        return {"error": f"{table}: this table is not in the list any more. Refresh the page."}
    st, by = d.get("tabs", {}).get(name), lambda o: (o["schema"].lower(), o["name"].lower())
    return {"table": name, "layers": layers, "errors": d["errors"], "absent": [ly for ly in layers if st and st[ly] == "missing"], "left": [ly for i, ly in enumerate(layers) if st and st[ly] == "no" and "yes" in [st[x] for x in layers[:i]]],
            "groups": [{"k": k, "rows": g} for k in _TABLE_GROUPS for g in [[_obj_out(o, layers, viewer) for o in sorted(near, key=by) if o["type"] == k]] if g],
            "kids": [_obj_out(o, layers, viewer) for o in sorted(kids, key=lambda o: o["tables"].lower())]}


def objects_table(p, viewer=False):
    return _obj_table(objects_load(), str(p.get("table") or ""), viewer)


_LOAD_STAGE = {"pk": "pk", "uk": "pk", "check": "alter", "index": "index", "fk": "fk", "trigger": "triggers", "trigfunc": "triggers"}      # stages of `oracle load-obj`


def _objects_listed(layer_name):
    """The object list of a layer; before the lists exist, what the Oracle dump has."""
    from engine.pipeline.sweep_layers import read_objects
    from engine.pipeline.sweep_objects import draft_oracle_objects
    ly = _find_layer(layer_name)
    return read_objects(ly, include_disabled=True) if ly.objects_path.exists() else draft_oracle_objects(write_files=False)[0]


def _safe_list(fn, *a):
    got = [] if STATE["demo"] else _safe(fn, *a)
    return got if isinstance(got, list) else []


def _obj_fix(o, layers, only_report=()):
    """How an object that a layer misses is normally created ('' when none is missing). only_report: the layers in which schema-obj creates nothing."""
    ly = next((x for x in layers if o[x] == "missing"), None)
    if ly is None:
        return ""
    if o["type"] not in _LOAD_STAGE and not (o["type"] == "sequence" and o["tables"]):
        if ly in only_report:
            return f"SWEEP only reports views, functions and other schema objects in {ly} and creates none there. The owner of {ly}" + (" (the Database team)" if ly == "diamond" else "") + " creates it."
        name = f"{o.get('schema', '')}.{o.get('name', '')}"
        row = next((r for r in _safe_list(_objects_listed, ly) if (r["schema"], r["name"]) == (o.get("schema", "").lower(), o.get("name", "").lower())), None)
        if row is None and not STATE["demo"]:
            return f"It is not in the Oracle dump: an FE file or a person created it. If an FE file did, the FE Files page brings it to {ly}."
        if row is not None and not row["enabled"]:
            return f"SWEEP does not create it: enabled=false in manifest/{ly}_objects.csv" + (f" ({row['note']})" if row["note"] else "") + "."
        s, n = _lit(o.get("schema", "").lower()), _lit(o.get("name", "").lower())
        gone = _safe_list(_ro, ly, f"SELECT action FROM {CTL_SCHEMA}.fe_ddl_changes WHERE kind IN ('view', 'sequence') AND lower(schema_name) = {s} AND lower(object_name) = {n} ORDER BY id DESC LIMIT 1")
        if gone and gone[0]["action"] == "dropped":
            return f"An FE file dropped it in {ly}, so it stays away. To have it back: Pipelines > LAYERS > schema-obj, layer {ly}, Objects {name}."
        return f"The next chain creates it in {ly}. To have it right away: Pipelines > LAYERS > schema-obj, layer {ly}, Objects {name}."
    if o["type"] == "sequence":
        return f"It belongs to a column of {o['tables']} and is created together with the table: Pipelines > apply-ddl, layer {ly}."
    if "Oracle" in o["track"]:
        return f"To create it: Pipelines > ORACLE > load-obj, layer {ly}, stage {_LOAD_STAGE[o['type']]}. If an FE file added it: the FE Files page."
    if "VSAM" in o["track"] and o["type"] == "pk":
        return f"To create it: Pipelines > VSAM > load-obj, layer {ly}. If an FE file added it: the FE Files page."
    return f"It was added by an FE file (the FE Files page brings it to {ly}) or by a data model (promote to {ly} brings it)."


_MAP_GROUPS = ("pk", "uk", "check", "sequence", "index", "trigger", "view", "matview", "trigfunc")


def _obj_map(d, table, viewer=False):
    """One table with everything that belongs to it: its keys, indexes, triggers ..., and the tables it is linked to by foreign keys."""
    want, layers = table.strip().lower(), d["layers"]
    near = [o for o in d["rows"] if o["tables"] and want in o["tables"].lower().split(", ")]
    keep = lambda o: {"id": o["id"], "type": o["type"], "name": o["name"] if o["schema"].lower() == want.split(".")[0] else f"{o['schema']}.{o['name']}",      # noqa: E731
                      "text": "" if viewer and (o["type"], "d1") in OBJ_LOGIC else o["d1"], "layers": {ly: o[ly] for ly in layers}}
    ref = lambda o: o["d2"].rpartition(" (")[0]                # "schema.table (columns)"  # noqa: E731
    kids = [o for o in d["rows"] if o["type"] == "fk" and ref(o).lower() == want]
    if not near and not kids:
        return {"error": f"{table}: no keys, indexes or other objects were found for this table."}
    name = next((x for o in near for x in o["tables"].split(", ") if x.lower() == want), None) or ref(kids[0])
    return {"table": name, "layers": layers, "errors": d["errors"], "groups": {g: [keep(o) for o in near if o["type"] == g] for g in _MAP_GROUPS},
            "parents": [{**keep(o), "table": ref(o), "text": o["d1"]} for o in near if o["type"] == "fk"], "children": [{**keep(o), "table": o["tables"], "text": o["d1"]} for o in kids]}


def _map_layer(m, p):
    """The layer whose columns are shown: the wanted one, else the first one that has the table."""
    have = [ly for ly in m["layers"] if any(o["layers"][ly] == "yes" for l in list(m["groups"].values()) + [m["parents"], m["children"]] for o in l)]
    return p.get("layer") if p.get("layer") in m["layers"] else (have or m["layers"])[0]


def objects_map(p, viewer=False):
    m = _obj_map(objects_load(), str(p.get("table") or ""), viewer)
    if "error" in m or viewer:
        return m
    s, _, t = m["table"].partition(".")
    m["layer"] = _map_layer(m, p)
    cols = _safe(_ro, m["layer"], "SELECT a.attname AS name, format_type(a.atttypid, a.atttypmod) AS type FROM pg_attribute a JOIN pg_class c ON c.oid = a.attrelid JOIN pg_namespace n ON n.oid = c.relnamespace "
                                  f"WHERE n.nspname = {_lit(s)} AND c.relname = {_lit(t)} AND a.attnum > 0 AND NOT a.attisdropped ORDER BY a.attnum")
    m["columns"] = cols if isinstance(cols, list) else []
    return m


def _obj_tables(d, text):
    text, names = text.strip().lower(), {x for o in d["rows"] for x in o["tables"].split(", ") if x} | set(d.get("tabs", {}))
    hit = sorted((x for x in names if text in x.lower()), key=lambda x: (not x.lower().rpartition(".")[2].startswith(text.rpartition(".")[2]), len(x), x.lower()))
    return {"tables": hit[:30], "more": max(0, len(hit) - 30)}


def objects_tables(p):
    return _obj_tables(objects_load(), str(p.get("q") or ""))


def _obj_page(d, p, export=False, viewer=False):
    typ = p.get("type") if p.get("type") in OBJ_TYPES else "pk"
    tab, _, many, extra = OBJ_TYPES[typ]
    cols = [("schema", "Schema"), ("name", "Name")] + [x for x in extra if not (viewer and (typ, x[0]) in OBJ_LOGIC)] + [("track", "Track")]
    s, t, tr, miss, qs = (str(p.get(k) or "").strip() for k in ("schema", "table", "track", "missing", "q"))
    s, t, qs = s.lower(), "" if typ in _OBJ_NO_TABLE else t.lower(), qs.lower()
    rows = [r for r in d["rows"] if r["type"] == typ]
    schemas = sorted({r["schema"] for r in rows})
    tables = sorted({x for r in rows if not s or r["schema"].lower() == s for x in r["tables"].split(", ") if x})
    exact = {x.lower() for x in tables}
    if s:
        rows = [r for r in rows if r["schema"].lower() == s]
    if t:                                                      # a full schema.table or table name = exactly that one, anything else = contains
        full, short = t in exact, any(x.rsplit(".", 1)[-1] == t for x in exact)
        rows = [r for r in rows if any(x == t if full else x.rsplit(".", 1)[-1] == t if short else t in x for x in r["tables"].lower().split(", "))]
    if tr:
        rows = [r for r in rows if (tr in r["track"].split(", ") if tr != "none" else not r["track"])]
    if miss in d["layers"]:
        rows = [r for r in rows if r[miss] == "missing"]
    elif miss == "any":
        rows = [r for r in rows if "missing" in (r[ly] for ly in d["layers"])]
    if qs:
        rows = [r for r in rows if qs in f"{r['schema']}.{r['name']}\n{r['tables']}".lower()]
    counts = {ly: None if ly in d["errors"] else sum(r[ly] == "yes" for r in rows) for ly in d["layers"]}
    sort = p.get("sort") if p.get("sort") in [c[0] for c in cols] + d["layers"] else "schema"
    rows.sort(key=lambda r: (r["schema"].lower(), r["name"].lower(), r["tables"].lower(), r["d1"]))
    if sort != "schema" or p.get("dir") == "desc":
        rows.sort(key=lambda r: r[sort].lower(), reverse=p.get("dir") == "desc")
    size = 100000 if export else {"25": 25, "50": 50, "100": 100, "200": 200, "500": 500}.get(p.get("size", "50"), 50)
    pages = max(1, -(-len(rows) // size))
    page = 1 if export else min(max(1, _qint(p.get("page")) or 1), pages)
    keep = ["id", "real"] + [c[0] for c in cols] + d["layers"]
    return {"type": typ, "tabs": [{"k": k, "label": v[0]} for k, v in OBJ_TYPES.items()], "what": many,
            "cols": [{"k": k, "label": lab} for k, lab in cols + ([(ly, ly) for ly in d["layers"]] if export else [])], "layers": d["layers"], "counts": counts,
            "rows": [{k: r[k] for k in keep} for r in rows[(page - 1) * size: page * size]], "total": len(rows), "page": page, "pages": pages, "size": size,
            "schemas": schemas, "tables": tables[:2000], "no_table": typ in _OBJ_NO_TABLE, "errors": d["errors"]}


def _obj_def_sql(o):
    """The SELECT that returns the CREATE statement of one object (names come from the catalogs, not from the browser)."""
    s, n, t = _lit(o["schema"]), _lit(o["name"]), o["type"]
    if t in _OBJ_IN_TABLE - {"sequence"}:
        ts, tn = o["schema"], o["tables"][len(o["schema"]) + 1:]
        rel = f"pg_class c JOIN pg_namespace m ON m.oid = c.relnamespace AND m.nspname = {_lit(ts)} AND c.relname = {_lit(tn)}"
    if t in ("pk", "fk", "uk", "check"):
        return (f"SELECT 'ALTER TABLE ' || k.conrelid::regclass || E'\\n  ADD CONSTRAINT ' || quote_ident(k.conname) || ' ' || pg_get_constraintdef(k.oid, true) || ';' AS d "
                f"FROM pg_constraint k JOIN {rel} ON c.oid = k.conrelid WHERE k.conname = {n}")
    if t == "index":
        return (f"SELECT pg_get_indexdef(i.indexrelid) || ';' AS d FROM {rel} JOIN pg_index i ON i.indrelid = c.oid JOIN pg_class x ON x.oid = i.indexrelid WHERE x.relname = {n}")
    if t == "trigger":
        return f"SELECT pg_get_triggerdef(g.oid, true) || ';' AS d FROM pg_trigger g JOIN {rel} ON c.oid = g.tgrelid WHERE g.tgname = {n} AND NOT g.tgisinternal"
    if t in ("view", "matview"):
        return (f"SELECT 'CREATE {'MATERIALIZED ' if t == 'matview' else ''}VIEW ' || c.oid::regclass || E' AS\\n' || pg_get_viewdef(c.oid, true) AS d FROM pg_class c JOIN pg_namespace m ON m.oid = c.relnamespace "
                f"WHERE m.nspname = {s} AND c.relname = {n}")
    if t == "sequence":
        return (f"SELECT 'CREATE SEQUENCE ' || c.oid::regclass || ' AS ' || format_type(q.seqtypid, NULL) || E'\\n  START ' || q.seqstart || ' INCREMENT ' || q.seqincrement || ' MINVALUE ' || q.seqmin "
                f"|| ' MAXVALUE ' || q.seqmax || ' CACHE ' || q.seqcache || CASE WHEN q.seqcycle THEN ' CYCLE' ELSE '' END || ';' AS d FROM pg_sequence q JOIN pg_class c ON c.oid = q.seqrelid "
                f"JOIN pg_namespace m ON m.oid = c.relnamespace WHERE m.nspname = {s} AND c.relname = {n}")
    if t == "type":
        return (f"SELECT CASE y.typtype WHEN 'e' THEN 'CREATE TYPE ' || y.oid::regtype || ' AS ENUM (' || (SELECT string_agg(quote_literal(e.enumlabel), ', ' ORDER BY e.enumsortorder) FROM pg_enum e WHERE e.enumtypid = y.oid) || ');' "
                f"WHEN 'd' THEN 'CREATE DOMAIN ' || y.oid::regtype || ' AS ' || format_type(y.typbasetype, y.typtypmod) || CASE WHEN y.typnotnull THEN ' NOT NULL' ELSE '' END "
                f"|| COALESCE((SELECT string_agg(E'\\n  CONSTRAINT ' || quote_ident(k.conname) || ' ' || pg_get_constraintdef(k.oid, true), '') FROM pg_constraint k WHERE k.contypid = y.oid AND k.contype = 'c'), '') || ';' "
                f"WHEN 'c' THEN 'CREATE TYPE ' || y.oid::regtype || E' AS (\\n  ' || (SELECT string_agg(quote_ident(a.attname) || ' ' || format_type(a.atttypid, a.atttypmod), E',\\n  ' ORDER BY a.attnum) "
                f"FROM pg_attribute a WHERE a.attrelid = y.typrelid AND a.attnum > 0 AND NOT a.attisdropped) || E'\\n);' ELSE 'range type' END AS d "
                f"FROM pg_type y JOIN pg_namespace m ON m.oid = y.typnamespace WHERE m.nspname = {s} AND y.typname = {n}")
    args = "" if t == "trigfunc" else f" AND pg_get_function_identity_arguments(p.oid) = {_lit(o['d1'])}"
    return f"SELECT pg_get_functiondef(p.oid) AS d FROM pg_proc p JOIN pg_namespace m ON m.oid = p.pronamespace WHERE m.nspname = {s} AND p.proname = {n}{args}"


def object_sql(p):
    """The SQL of one object in every layer that has it; layers with the same text are grouped."""
    d = objects_load()
    o = next((r for r in d["rows"] if r["id"] == p.get("id")), None)
    if o is None:
        return {"error": "This object is not in the list any more. Refresh the page."}
    out = []
    for ly in d["layers"]:
        if o[ly] != "yes":
            continue
        r = _safe(_ro, ly, _obj_def_sql(o))
        text = "⚠ " + r["error"] if isinstance(r, dict) else "\n\n".join(x["d"] for x in r) or "not found any more: refresh the page"
        same = next((x for x in out if x["sql"] == text), None)
        if same:
            same["layers"].append(ly)
        else:
            out.append({"layers": [ly], "sql": text})
    return {"object": _obj_out(o, d["layers"]), "layers": d["layers"], "parts": out, "fix": _obj_fix(o, d["layers"], [ly.name for ly in _layers() if ly.objects == "report"])}


def scripts():
    """Numbers of the two script cards of the Dashboard."""
    f, m = _par(lambda: _safe(fe), lambda: _safe(models))
    out = {"fe": f if "error" in f else {"total": len(f["files"]), "applied": {ly: None if any(x[ly] == "error" for x in f["files"]) else sum(x[ly] in ("APPLIED", "CHANGED") for x in f["files"]) for ly in f["layers"]}}}
    if "error" in m:
        out["models"] = m
    else:
        st = [str((x.get("last") or {}).get("status") or "").upper() for x in m["models"]]
        out["models"] = {"total": len(st), "ok": sum(x in ("SUCCESS", "OK", "DONE", "FINISHED") for x in st), "failed": sum(x in ("FAILED", "ERROR", "ERRORED") for x in st), "never": st.count(""),
                         "unknown": bool(m.get("runs_error")) and m["runs_error"] != NOT_SET_UP}
    return out


# ---------------------------------------------------------------- data overview (metadata only: counts, sizes, columns, keys)
_OV_SQL = ("SELECT n.nspname AS schema, c.relname AS \"table\", c.relkind AS kind, "
           "CASE WHEN c.relkind = 'p' THEN (SELECT NULLIF(sum(GREATEST(ch.reltuples, 0)), 0)::bigint FROM pg_inherits i JOIN pg_class ch ON ch.oid = i.inhrelid WHERE i.inhparent = c.oid) "
           "WHEN c.reltuples < 0 THEN NULL ELSE c.reltuples::bigint END AS est_rows, "
           "CASE WHEN c.relkind = 'p' THEN (SELECT sum(pg_total_relation_size(ch.oid)) FROM pg_inherits i JOIN pg_class ch ON ch.oid = i.inhrelid WHERE i.inhparent = c.oid) "
           "ELSE pg_total_relation_size(c.oid) END AS size_bytes "
           "FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace WHERE c.relkind IN ('r','p') AND NOT c.relispartition "
           "AND n.nspname !~ '^(pg_|information_schema$|sweep_)' ORDER BY 1, 2 LIMIT 20000")


def overview_tables(p=None):
    """Schema.table with estimated rows and size in every layer database, side by side. left_out: the layers whose table list leaves the table out, so it is not missing there."""
    tabs, errors, left = {}, {}, _obj_left_out()
    lay = _layers()
    for ly, res in zip(lay, _par(*[lambda ly=ly: _safe(_ro, ly.name, _OV_SQL, 60000) for ly in lay])):
        if isinstance(res, dict):
            errors[ly.name] = res["error"][:300]
            continue
        for r in res:
            t = tabs.setdefault((r["schema"], r["table"]), {"schema": r["schema"], "table": r["table"], "kind": r["kind"]})
            t[ly.name] = {"rows": None if r["est_rows"] == "" else _int(r["est_rows"]), "size": _int(r["size_bytes"])}
    for (s, n), t in tabs.items():
        t["left_out"] = [ly.name for ly in lay if ly.name not in t and f"{s}.{n}" in left.get(ly.name, ())]
    return {"layers": [ly.name for ly in lay], "tables": list(tabs.values()), "errors": errors,
            "note": "Row counts are estimates from the PostgreSQL statistics (updated by ANALYZE); use Exact count for one table."}


def table_count(p):
    layer, schema, table = p.get("layer", ""), p.get("schema", ""), p.get("table", "")
    if layer not in layer_names() or not (_IDENT.match(schema) and _IDENT.match(table)):
        return {"error": "bad name"}
    t0 = time.time()
    r = _ro(layer, f"SELECT count(*) AS n FROM \"{schema}\".\"{table}\"", 120000)
    return {"count": _int(r[0]["n"]), "seconds": round(time.time() - t0, 1)}


DELTA_BARS, DELTA_PAGE, DELTA_DAYS = 12, 25, 7
_BOARD_SQL = f"""
SELECT s, t, count(*) FILTER (WHERE status <> 'RESET') AS n, max(seq) AS last, min(seq) FILTER (WHERE seq >= z) AS first, max(seq) - min(seq) FILTER (WHERE seq >= z) + 1 - count(*) FILTER (WHERE seq >= z) AS missing,
       count(*) FILTER (WHERE purged_at IS NOT NULL) AS purged, count(*) FILTER (WHERE status NOT IN ('SUCCESS', 'RESET')) AS failed, max(applied_at)::timestamp(0) AS applied_at
  FROM (SELECT target_schema AS s, target_table AS t, seq, status, purged_at, applied_at, COALESCE(max(seq) FILTER (WHERE status = 'RESET') OVER (PARTITION BY target_schema, target_table), 0) AS z FROM {CTL_SCHEMA}.delta_registry) r
 GROUP BY 1, 2"""


def _delta_state(rows, regs, man, layers):
    """
    The tables with deltas and how far every layer is. rows: the tables of one layer (see _BOARD_SQL), regs: {layer: {(schema, table): last delta} or None when it could not be read},
    man: {layer: tables its manifest names}. A layer is behind when the layer it is filled from (bronze; gold for an extra layer) has newer deltas.
    """
    main, out = [ly for ly, extra in layers if not extra], []
    for x in rows:
        k, st = (x["s"], x["t"]), {}
        src = next((ly for ly in main if (regs[ly] or {}).get(k)), None)
        for ly, extra in layers:
            seq, base = regs[ly], (regs[main[2]] or {}).get(k, 0) if extra and len(main) > 2 else (regs[src] or {}).get(k, 0) if src else 0
            n = None if seq is None else seq.get(k, 0)
            later = extra or (src is not None and main.index(ly) > main.index(src))
            st[ly] = "?" if n is None else {"seq": n, "behind": max(0, base - n) if later else 0} if n or (later and k in man.get(ly, ())) else ""
        out.append({"schema": x["s"], "table": x["t"], **{c: _int(x[c]) for c in ("n", "last", "first", "missing", "purged", "failed")}, "applied_at": x["applied_at"], "layers": st,
                    "behind": any(isinstance(v, dict) and v["behind"] for v in st.values())})
    return out


def _is_behind(x, layer):
    return isinstance(x["layers"].get(layer), dict) and x["layers"][layer]["behind"] > 0


def _delta_kpi(out):
    return {"deltas": sum(x["n"] for x in out), "tables": len(out), "missing": sum(x["missing"] > 0 for x in out), "behind": sum(x["behind"] for x in out), "purged": sum(x["purged"] for x in out), "failed": sum(x["failed"] for x in out)}


def _delta_board(p, rows, regs, man, layers, bars):
    """One page of the tables with deltas, the ones with a problem first (see _delta_state). bars(tables): their last deltas."""
    out, q, f = _delta_state(rows, regs, man, layers), str(p.get("q") or "").strip().lower(), p.get("f") or ""
    kpi = _delta_kpi(out)
    hit = [x for x in out if q in f"{x['schema']}.{x['table']}".lower()]
    pick = {"missing": lambda x: x["missing"] > 0, "behind": lambda x: x["behind"], "failed": lambda x: x["failed"] > 0}
    if f.startswith("behind:"):                                # one layer, from the Delta overview card
        pick[f] = lambda x: _is_behind(x, f[7:])
    counts = {"": len(hit), **{n: sum(bool(fn(x)) for x in hit) for n, fn in pick.items()}}
    hit = sorted((x for x in hit if f not in pick or pick[f](x)), key=lambda x: (not (x["missing"] or x["failed"]), not x["behind"], x["schema"], x["table"]))
    pages = max(1, -(-len(hit) // DELTA_PAGE))
    page = min(max(1, _qint(p.get("page")) or 1), pages)
    show = hit[(page - 1) * DELTA_PAGE: page * DELTA_PAGE]
    b = bars(show) if show else {}
    for x in show:
        x["bars"] = b.get((x["schema"], x["table"]), [])
    return {"kpi": kpi, "counts": counts, "tables": show, "total": len(hit), "page": page, "pages": pages, "layers": [ly for ly, _ in layers], "bars": DELTA_BARS}


def _delta_read(layer):
    """What _delta_state needs: (rows of the layer, last delta per table of every layer, tables of the manifests, layers, {layer: error})."""
    lay = _layers()
    rows, *regs = _par(lambda: _ro(layer, _BOARD_SQL, 60000), *[lambda ly=ly: _safe(_ro, ly.name, _REG_SQL + " GROUP BY 1, 2", 60000) for ly in lay])
    return (rows, {ly.name: {(x["s"], x["t"]): _int(x["n"]) for x in g} if isinstance(g, list) else None for ly, g in zip(lay, regs)}, {ly.name: _manifest_tracks(ly) for ly in lay},
            [(ly.name, ly.extra) for ly in lay], {ly.name: g["error"] for ly, g in zip(lay, regs) if isinstance(g, dict)})


OVERVIEW_DAYS = 14


def _delta_overview(state, days, today, layers, errors):
    """The Delta overview card of the Dashboard. days: the latest days with deltas (IST), newest first; today: the last day of the chart."""
    k, by, end = _delta_kpi(state), {x["day"]: x for x in days}, datetime.strptime(today, "%Y-%m-%d")
    show = [(end - timedelta(days=i)).strftime("%Y-%m-%d") for i in reversed(range(OVERVIEW_DAYS))]
    out = []
    for ly, _ in layers:
        n = sum(isinstance(x["layers"][ly], dict) for x in state)
        b = sum(_is_behind(x, ly) for x in state)
        out.append({"name": ly, "ok": n - b, "behind": b, **({"error": errors[ly]} if ly in errors else {})})
    return {**{x: k[x] for x in ("deltas", "tables", "missing", "failed")}, "applied_at": days[0]["applied_at"] if days else "", "layers": out,
            "days": [{"day": d, "n": _int(by[d]["n"]) if d in by else 0, "rows": _int(by[d]["rows"]) if d in by else 0} for d in show]}


def deltas_overview(p):
    """Dashboard > Delta overview: the deltas of the last 14 days (IST) in bronze, and how many tables are up to date in every layer."""
    shift, first = f"interval '{IST - _db_offset()} seconds'", _layers()[0].name
    (rows, regs, man, layers, errors), days, now = _par(
        lambda: _delta_read(first),
        lambda: _ro(first, f"SELECT (applied_at + {shift})::date AS day, count(*) AS n, sum(rows_total) AS rows, max(applied_at)::timestamp(0) AS applied_at FROM {CTL_SCHEMA}.delta_registry "
                           f"WHERE status <> 'RESET' AND applied_at IS NOT NULL GROUP BY 1 ORDER BY 1 DESC LIMIT {OVERVIEW_DAYS}", 60000),
        lambda: _ro(first, f"SELECT (localtimestamp + {shift})::date AS day"))
    return _delta_overview(_delta_state(rows, regs, man, layers), days, now[0]["day"], layers, errors)


def deltas_board(p):
    """DELTA REGISTRY > By table: the last deltas of each table in one layer, missing numbers, and how far every layer is."""
    layer = p.get("layer") or "bronze"
    if layer not in layer_names():
        return {"error": "bad layer"}
    rows, regs, man, layers, _ = _delta_read(layer)

    def bars(show):
        v = ", ".join(f"({_lit(x['schema'])}, {_lit(x['table'])}, {x['last'] - DELTA_BARS})" for x in show)
        got = _ro(layer, "SELECT r.target_schema AS s, r.target_table AS t, r.seq, r.rows_total, r.full_copy, r.purged_at IS NOT NULL AS purged, r.status, r.applied_at::timestamp(0) AS applied_at "
                         f"FROM {CTL_SCHEMA}.delta_registry r JOIN (VALUES {v}) v(s, t, n) ON v.s = r.target_schema AND v.t = r.target_table AND r.seq > v.n ORDER BY 1, 2, 3")
        out = {}
        for x in got:
            out.setdefault((x["s"], x["t"]), []).append({"seq": _int(x["seq"]), "rows": _int(x["rows_total"]), "full": x["full_copy"] in ("t", "true"), "purged": x["purged"] in ("t", "true"), "status": x["status"], "applied_at": x["applied_at"]})
        return out
    return _delta_board(p, rows, regs, man, layers, bars)


def deltas_days(p):
    """DELTA REGISTRY > By day: the deltas of each day (IST), the biggest first."""
    layer, s = p.get("layer") or "bronze", _clean(p.get("q", ""))
    if layer not in layer_names():
        return {"error": "bad layer"}
    page = max(1, _qint(p.get("page")) or 1)
    base = (f"(SELECT (applied_at + interval '{IST - _db_offset()} seconds')::date AS day, applied_at::timestamp(0) AS applied_at, run_id, target_schema AS schema, target_table AS \"table\", seq, rows_total, full_copy, purged_at IS NOT NULL AS purged, status "
            f"FROM {CTL_SCHEMA}.delta_registry WHERE status <> 'RESET'" + (f" AND target_schema || '.' || target_table ILIKE {_lit('%' + s + '%')}" if s else "") + ") d")
    days = _ro(layer, "SELECT day, count(*) AS n, sum(rows_total) AS rows, count(DISTINCT run_id) AS runs, max(run_id) AS run_id, count(*) FILTER (WHERE status <> 'SUCCESS') AS failed "
                      f"FROM {base} GROUP BY 1 ORDER BY 1 DESC LIMIT {DELTA_DAYS + 1} OFFSET {(page - 1) * DELTA_DAYS}", 60000)
    show = days[:DELTA_DAYS]
    det = _ro(layer, f"SELECT * FROM (SELECT d.*, row_number() OVER (PARTITION BY day ORDER BY rows_total DESC, schema, \"table\", seq) AS rn FROM {base} WHERE day IN ({', '.join(_lit(x['day']) for x in show)})) x WHERE rn <= 8 ORDER BY day DESC, rn", 60000) if show else []
    by = {}
    for x in det:
        by.setdefault(x["day"], []).append({**{k: x[k] for k in ("schema", "table", "status", "applied_at")}, "seq": _int(x["seq"]), "rows": _int(x["rows_total"]), "full": x["full_copy"] in ("t", "true"), "purged": x["purged"] in ("t", "true")})
    return {"days": [{"day": x["day"], "n": _int(x["n"]), "rows": _int(x["rows"]), "runs": _int(x["runs"]), "run_id": x["run_id"], "failed": _int(x["failed"]), "top": by.get(x["day"], [])} for x in show],
            "page": page, "more": len(days) > DELTA_DAYS}


def delta_one(p):
    """One delta with its files and run, and the last delta of its table in every layer."""
    layer, schema, table, seq = p.get("layer") or "bronze", p.get("schema", ""), p.get("table", ""), str(p.get("seq", ""))
    if layer not in layer_names() or not (_IDENT.match(schema) and _IDENT.match(table)) or not re.fullmatch(r"\d{1,18}", seq):
        return {"error": "bad name"}
    rows, at = _par(lambda: _ro(layer, "SELECT seq, run_id, origin_layer, rows_inserted, rows_updated, rows_total, full_copy, purged_at IS NOT NULL AS purged, status, delta_table, created_at::timestamp(0) AS created_at, applied_at::timestamp(0) AS applied_at, "
                                       f"left(source_uris, 20000) AS source_uris, left(message, 600) AS message FROM {CTL_SCHEMA}.delta_registry WHERE target_schema = {_lit(schema)} AND target_table = {_lit(table)} AND seq = {seq}"),
                    lambda: delta_layers(p))
    if not rows:
        return {"error": f"delta {seq} of {schema}.{table} is not in the registry of {layer}"}
    x = rows[0]
    return {"schema": schema, "table": table, "layer": layer, **x, **{k: _int(x[k]) for k in ("seq", "rows_inserted", "rows_updated", "rows_total")}, "full_copy": x["full_copy"] in ("t", "true"), "purged": x["purged"] in ("t", "true"),
            "layers": [{"name": ly, "seq": _int(v.get("max_seq")) if "error" not in v else None, "applied_at": v.get("last_applied") or ""} for ly, v in at.items()]}


def delta_layers(p):
    schema, table = p.get("schema", ""), p.get("table", "")
    if not (_IDENT.match(schema) and _IDENT.match(table)):
        return {"error": "bad name"}
    out = {}
    for ly in _layers():
        r = _safe(_ro, ly.name, f"SELECT count(*) AS deltas, max(seq) AS max_seq, max(applied_at)::timestamp(0) AS last_applied FROM {CTL_SCHEMA}.delta_registry "
                                f"WHERE target_schema = {_lit(schema)} AND target_table = {_lit(table)}")
        out[ly.name] = r if isinstance(r, dict) else (r[0] if r else {})
    return out


# ---------------------------------------------------------------- pre-flight check as structured results
_CK_LINE = re.compile(r"^\[\+\] (.+?) -+ (.*)$")
_CK_LINE2 = re.compile(r"^\[\+\] (.+?)  (.*)$")
_CK_GROUPS = [("Python & modules", ("Framework Version", "Python Version", "Module ")), ("Database", ("pg_dump", "PSQL CLI", "Host & Port", "Username", "Target Database", "Connection", "PostgreSQL version")),
              ("AWS & S3", ("Region", "Oracle S3", "VSAM S3", "Boto3", "AWS CLI")), ("Environment", ("Settings file", "Insert-only tables")),
              ("Input files & folders", ("Workstation Dirs", "sweep_meta.sql", "track_oracle/inputs", "track_vsam/inputs"))]


def _ck_state(value):
    """(state, the status word(s) at the start of the value)."""
    v = value.strip()
    for words, st in ((("SUCCESS", "AVAILABLE", "OK", "PASSED"), "ok"), (("FAILED", "MISSING", "ERROR"), "err"), (("WARNING", "NOT CONFIGURED", "NOT FOUND"), "warn"), (("SKIPPED",), "skip")):
        for w in words:
            if v.upper().startswith(w):
                return st, w
    return "info", ""


def _ck_detail(rest):
    rest = rest.strip()
    return rest[1:-1].replace(") (", " · ") if rest.startswith("(") and rest.endswith(")") else rest


def parse_check(text):
    """Turns the text of `sweep.py check` into groups of {label, state: ok|warn|err|skip|info, detail} (the UI draws ticks and lights, not text)."""
    groups, cur, sub_of, section = {}, "Python & modules", None, None
    order = []
    for raw in text.splitlines():
        line = raw.rstrip()
        m = _CK_LINE.match(line) or _CK_LINE2.match(line)
        if m:
            label, value = m.group(1).strip(), m.group(2).strip()
            for g, prefixes in _CK_GROUPS:
                if label.startswith(prefixes):
                    cur = g
                    break
            else:
                if cur != "Environment":
                    cur = "Input files & folders"
            st, word = _ck_state(value) if cur != "Environment" or label in ("Settings file", "Shell overrides") or label.startswith("PGDATABASE_") else ("info", "")
            item = {"label": label, "state": st, "detail": _ck_detail(value[len(word):]) if word else value, "section": section if cur == "Environment" else None}
            if cur not in groups:
                groups[cur] = []
                order.append(cur)
            groups[cur].append(item)
            sub_of = item
        elif line.startswith("    - ") and sub_of is not None:
            t = line[6:]
            bad = " - MISSING" in t
            sub_of.setdefault("children", []).append({"label": t.split(" - MISSING")[0], "state": "err" if bad else "ok", "detail": t.split(" - MISSING", 1)[1].strip(" ()") if bad else ""})
        elif line.startswith("  ") and line.strip() and not line.startswith("    "):
            section = line.strip()
    out = [{"title": g, "items": groups[g]} for g in order]
    count = {"ok": 0, "warn": 0, "err": 0}
    for g in out:
        for it in g["items"]:
            if it["state"] in count:
                count[it["state"]] += 1
            for c in it.get("children", []):
                if c["state"] == "err":
                    count["err"] += 1
    return {"groups": out, "counts": count}


def run_check():
    try:
        r = subprocess.run(argv(["check"]), cwd=ROOT, capture_output=True, text=True, timeout=120)
    except subprocess.TimeoutExpired:
        return {"groups": [{"title": "Pre-flight", "items": [{"label": "Pre-flight check", "state": "err", "detail": "timed out after 120 s"}]}], "counts": {"ok": 0, "warn": 0, "err": 1}}
    rep = parse_check(r.stdout)
    if not rep["groups"]:
        rep = {"groups": [{"title": "Pre-flight", "items": [{"label": "Pre-flight check", "state": "err", "detail": ((r.stderr or r.stdout).strip().splitlines() or ["no output"])[-1][:300]}]}],
               "counts": {"ok": 0, "warn": 0, "err": 1}}
    return rep


_LC_HEAD = re.compile(r"^== (\S+) \((.*)\) ==$")
_LC_LINE = re.compile(r"^  \[(OK|WARN|FAIL) *\] (.+?): (.*)$")
LAYERS_CHECK_TIMEOUT = 300


def parse_layers_check(text):
    """Turns the text of `sweep.py layers check` into the same groups as parse_check, one group per layer."""
    groups, count, item = [], {"ok": 0, "warn": 0, "err": 0}, None
    for line in text.splitlines():
        h, m = _LC_HEAD.match(line), _LC_LINE.match(line)
        if h:
            groups.append({"title": f"{h.group(1)} · {h.group(2)}", "items": []})
            item = None
        elif m and groups:
            st = {"OK": "ok", "WARN": "warn", "FAIL": "err"}[m.group(1)]
            item = {"label": m.group(2), "state": st, "detail": m.group(3).split("; run: ")[0] if st == "ok" else m.group(3)}      # a passed check needs no "run: ..." hint
            groups[-1]["items"].append(item)
            count[st] += 1
        elif item and line.strip() and not line.startswith("All checks passed") and not re.match(r"^\d+ check\(s\) FAILED", line):
            item["detail"] += " " + line.strip()               # a message of several lines
    return {"groups": groups, "counts": count}


def run_layers_check():
    bad = lambda why: {"groups": [{"title": "Layers", "items": [{"label": "Layers check", "state": "err", "detail": why}]}], "counts": {"ok": 0, "warn": 0, "err": 1}}
    try:
        r = subprocess.run(argv(["layers", "check"]), cwd=ROOT, capture_output=True, text=True, timeout=LAYERS_CHECK_TIMEOUT)
    except subprocess.TimeoutExpired:
        return bad(f"timed out after {LAYERS_CHECK_TIMEOUT} s; run it in a terminal: python3 sweep.py layers check")
    rep = parse_layers_check(r.stdout)
    if not rep["groups"]:
        return bad(((r.stderr or r.stdout).strip().splitlines() or ["no output"])[-1][:300])
    if r.returncode and not rep["counts"]["err"]:               # it stopped half way: never show that as passed
        more = bad("stopped before the end: " + ((r.stderr or r.stdout).strip().splitlines() or ["no output"])[-1][:300])
        rep["groups"] += more["groups"]
        rep["counts"]["err"] = 1
    return rep


def demo_layers_check():
    txt, up = "", None
    for name, db in (("bronze", "demo_bronze"), ("silver", "demo_silver"), ("gold", "demo_gold"), ("diamond", "demo_diamond")):
        migrated = "FAIL" if name == "diamond" else "OK  "
        txt += (f"== {name} ({db}) ==\n  [OK  ] database reachable: {db}\n  [OK  ] PostgreSQL >= 16: server version 16\n"
                "  [OK  ] session_replication_role: can be set (triggers are switched off per transaction)\n"
                f"  [{migrated}] sweep_ctl migrated: schema version {11 if name == 'diamond' else 12} (current 12); run: python3 sweep.py migrate --layer {name}\n"
                f"  [OK  ] manifest: {_demo_layer_facts()[name][0]:,} enabled table(s) in {name}_tables.csv\n")
        if up:
            txt += f"  [{'WARN' if name == 'silver' else 'OK  '}] schema drift vs {up}: " + ("1 table(s) lack source columns (bcs.bank: region_cd); 0 table(s) missing\n" if name == "silver" else "none\n")
        txt += "  [OK  ] sequences: all sequences are at or beyond max(column)\n  [OK  ] staging leftovers: sweep_stage is empty\n"
        up = name
    for n, _, db, src in _demo_extra():
        txt += (f"== {n} ({db}) ==\n  [OK  ] database reachable: {db}\n  [OK  ] sweep_ctl migrated: schema version 12 (current 12)\n  [OK  ] schema drift vs gold: none\n" if src else
                f"== {n} ({db}) ==\n  [WARN] not filled yet: run python3 sweep.py layers copy --from diamond --to {n}\n")
    return parse_layers_check(txt + "1 check(s) FAILED.\n")


def demo_check():
    txt = """[+] Framework Version ------- SWEEP v8.67
[+] Python Version --------- 3.9.18 on linux
[+] Module openpyxl -------- AVAILABLE
[+] Module pandas ---------- AVAILABLE
[+] Module boto3 ----------- AVAILABLE
[+] Module dateutil -------- AVAILABLE
[+] Module sqlparse -------- MISSING (pip install sqlparse)
[+] PSQL CLI check --------- SUCCESS (/usr/bin/psql)
[+] Host & Port ------------ SUCCESS (aurora-demo.us-east-2.rds.amazonaws.com:5432)
[+] Username --------------- SUCCESS (sweep)
[+] Target Database -------- SUCCESS (demo_bronze) (SSL: prefer)
[+] Connection ------------- SUCCESS
[+] PostgreSQL version ----- SUCCESS (PostgreSQL 16.4; 16 or later required)
[+] pg_dump check ---------- SUCCESS (/usr/bin/pg_dump, version 16)
[+] Region ----------------- us-east-2
[+] Oracle S3 Bucket ------- SUCCESS (s3://your-migration-bucket/oracle-migration-qa/)
[+] VSAM S3 Bucket --------- NOT CONFIGURED (VSAM_S3_BUCKET not set in settings/sweep_settings.env)
[+] Boto3 SDK Check -------- SUCCESS
[+] AWS CLI Check ---------- WARNING (aws not found)
[+] Settings file ---------- /opt/sweep/settings/sweep_settings.env
[+] PGDATABASE_1 (bronze) -- SUCCESS (demo_bronze)
[+] PGDATABASE_2 (silver) -- SUCCESS (demo_silver)
[+] PGDATABASE_3 (gold) ---- SUCCESS (demo_gold)
[+] PGDATABASE_4 (diamond) ----- SUCCESS (demo_diamond)
  Workers & tools
[+] ORACLE_WORKERS --------- 4  (settings file)
[+] PSQL ------------------- psql  (default)
[+] Workstation Dirs ------- /opt/sweep
[+] sweep_meta.sql --------- AVAILABLE (/opt/sweep/sweep_meta.sql)
[+] track_oracle/inputs ---- AVAILABLE
    - oracle_master_ddl.sql
[+] track_vsam/inputs ------ MISSING
    - vsam_master_mapping.xlsx
    - copybooks (0) - MISSING (no copybook files found)
"""
    more = "".join(f"[+] PGDATABASE_{i} ({n}) -- SUCCESS ({db})\n" for n, i, db, _ in _demo_extra())
    return parse_check(txt.replace("  Workers & tools\n", more + "  Workers & tools\n"))


# ---------------------------------------------------------------- settings file editor (Settings > Environment)
ENV_SWITCHES = {"SWEEP_FAST_BULK", "SWEEP_PLAIN_INSERT"}
ENV_DROPPED = {"VSAM_CHUNK_ROWS", "VSAM_ENABLE_FINTEC"}          # were in the old sample files, never read by the code: a save removes them
ENV_CHOICES = {"SWEEP_TRIGGER_MODE": ["auto", "replica", "disable"], "SWEEP_STAGING": ["auto", "cluster", "temp"], "SWEEP_PROMOTE_TRANSPORT": ["auto", "stream", "program"],
               "SWEEP_AGILE_MODE": ["cpy", "infer"], "VSAM_TBL_COL": ["headers", "copybook"], "VSAM_COMMON_SCHEMA_CASE": ["lower", "upper"],
               "PGSSLMODE": ["disable", "allow", "prefer", "require", "verify-ca", "verify-full"]}
_ENV_CORE = [("", "PGHOST", "localhost", "Aurora / PostgreSQL host name"), ("", "PGPORT", "5432", "Database port"),
             ("", "PGUSER", "postgres", "Database user"), ("", "PGPASSWORD", "", "Database password (never shown; leave empty to keep it)"),
             ("", "PGSSLMODE", "prefer", "SSL mode of the connection"),
             ("", "PGDATABASE_1", "", "Database of bronze: the raw copy of the source files"), ("", "PGDATABASE_2", "", "Database of silver: FE changes and data models"),
             ("", "PGDATABASE_3", "", "Database of gold: the gate before diamond"), ("", "PGDATABASE_4", "", "Database of diamond: the live database of the application"),
             ("", "AWS_DEFAULT_REGION", "", "AWS region used by the AWS CLI"), ("", "AWS_REGION", "", "AWS region used by boto3"),
             ("", "ORACLE_S3_BUCKET", "", "S3 location of the Oracle files, e.g. s3://bucket/oracle/"), ("", "VSAM_S3_BUCKET", "", "S3 location of the VSAM files, e.g. s3://bucket/vsam/")]
_ENV_NOFILL = {r[1] for r in _ENV_CORE}          # connection, databases, region and buckets: never written with a guessed value
ENV_BACKUPS_KEEP = 30
ENV_LOCK = threading.Lock()


def _env_sections(lines):
    """ENV_SECTIONS plus the LAYER_<n> and PGDATABASE_<n> lines of the extra layers, in the section of the databases."""
    numbers = sorted({int(n.rsplit("_", 1)[1]) for n in env_parse(lines) if ENV_LAYER_VAR.match(n)} - set(range(len(LAYERS) + 1)))
    more = tuple(x for i in numbers for x in (f"LAYER_{i}", f"PGDATABASE_{i}"))
    return [(title, tuple(names) + (more if "PGDATABASE_1" in names else ())) for title, names in ENV_SECTIONS]


def env_catalog(lines=()):
    """The variables of the settings file in file order, with their section, default, description and kind."""
    known, cat = {r[1]: r for r in _ENV_CORE + list(ENV_REGISTRY)}, {}
    owner = {f"PGDATABASE_{i}": name for name, i in (layer_numbers or (lambda v: {}))({n: e["value"] for n, e in env_parse(lines).items()}).items()}
    for title, names in _env_sections(lines):
        for name in names:
            if name not in known:
                if name not in owner:            # LAYER_<n> belongs to Settings > Databases
                    continue
                known[name] = ("", name, "", f"Database of {owner[name]}: extra layer, a copy of gold or diamond (see Databases)")
            _, _, default, desc = known[name]
            kind = ("secret" if "PASSWORD" in name else "switch" if name in ENV_SWITCHES else "choice" if name in ENV_CHOICES else
                    "int" if re.fullmatch(r"\d+", default) else "float" if re.fullmatch(r"\d+\.\d+", default) else "text")
            cat[name] = {"name": name, "section": title, "default": default, "desc": desc, "kind": kind, "choices": ENV_CHOICES.get(name)}
            if name in owner:
                cat[name]["layer"] = owner[name]
    return cat


def _env_read():
    """(lines, mtime token, exists). A file that does not exist yet starts from its .sample."""
    sample = ROOT / "settings" / (SETTINGS_NAME + ".sample")
    if STATE["demo"]:
        if "demo_env" not in STATE:
            lines = sample.read_text(encoding="utf-8").splitlines() if sample.exists() else []
            for name, value in {"PGHOST": "aurora-demo.us-east-2.rds.amazonaws.com", **{f"PGDATABASE_{i}": f"demo_{n}" for i, n in enumerate(LAYERS, 1)}}.items():
                lines = [f"export {name}={value}" if ln.startswith(f"export {name}=") else ln for ln in lines]
            STATE["demo_env"] = {"lines": lines, "mtime": 1}
        return list(STATE["demo_env"]["lines"]), str(STATE["demo_env"]["mtime"]), True
    p = settings_file()
    if p.exists():
        return p.read_text(encoding="utf-8").splitlines(), str(p.stat().st_mtime_ns), True
    return (sample.read_text(encoding="utf-8").splitlines() if sample.exists() else []), "0", False


def env_parse(lines):
    """{name: {'value': str, 'line': str}} of the active lines; the loader keeps the FIRST line of a name."""
    out = {}
    for ln in lines:
        kv = parse_env_line(ln)
        if kv and kv[0] not in out:
            out[kv[0]] = {"value": kv[1], "line": ln.strip()}
    return out


def _env_fill():
    """{variable: default} for the variables the file does not have yet. Not for the connection, database, region and bucket variables: those are never guessed."""
    return {n: c["default"] for n, c in env_catalog().items() if n not in _ENV_NOFILL}


def env_render(lines, changes, fill):
    """The whole file again: the variables in their fixed order, no commented-out ones, then every other line that sets something. An unchanged line is kept as it is."""
    cur, out = env_parse(lines), ["# SWEEP settings, written by the SWEEP UI. What each variable does: Settings > Environment, or docs/flag_arguments.md"]
    sections = _env_sections(lines)
    for title, names in sections:
        out += ["", "# " + title]
        for n in names:
            if n in changes:
                value = changes[n] or fill.get(n, "")
                line = f"export {n}={_env_quote(value)}" if value else None
            elif n in cur and (cur[n]["value"] or n not in fill):
                line = cur[n]["line"]
            else:
                line = f"export {n}={_env_quote(fill[n])}" if n in fill else None
            if line:
                out.append(line)
    listed, rest, seen = {n for _, names in sections for n in names} | ENV_DROPPED, [], set()
    for ln in lines:
        s, kv = ln.strip(), parse_env_line(ln)
        if s and not s.startswith("#") and not (kv and (kv[0] in listed or kv[0] in seen)):
            rest.append(s)
            seen |= {kv[0]} if kv else set()
    return out + (["", "# Other variables (not shown in the UI)"] + rest if rest else [])


def _env_tidy(lines, fill):
    """True when a save without changes would not change anything but notes."""
    sets = lambda ls: [ln.strip() for ln in ls if ln.strip() and not ln.strip().startswith("#")]      # noqa: E731
    return not _env_commented(lines) and sets(env_render(lines, {}, fill)) == sets(lines)


def _env_commented(lines):
    return {m.group(1) for ln in lines for m in [re.match(r"^\s*#\s*(?:export\s+)?([A-Z][A-Z0-9_]*)\s*=", ln)] if m}


def env_view():
    with ENV_LOCK:
        lines, mtime, exists = _env_read()
        cat, fill = env_catalog(lines), _env_fill()
    cur, vars_ = env_parse(lines), []
    for n, c in cat.items():
        e, v = cur.get(n), dict(c)
        in_file = bool(e and (e["value"] or n not in fill))
        v["state"], v["set"] = "file" if in_file else "missing", bool(e and e["value"])
        v["value"] = "" if c["kind"] == "secret" else e["value"] if in_file else fill.get(n, "")
        if c["kind"] != "secret" and not STATE["demo"] and in_file and not n.startswith("PG") and os.environ.get(n) not in (None, e["value"]):
            v["in_force"] = os.environ.get(n)
        vars_.append(v)
    return {"file": "settings/" + SETTINGS_NAME if STATE["demo"] else settings_label(), "exists": exists, "mtime": mtime, "vars": vars_, "demo": STATE["demo"], "sections": [s for s, _ in ENV_SECTIONS],
            "others": [n for n in cur if n not in cat and n not in ENV_DROPPED and not ENV_LAYER_VAR.match(n)], "dropped": [n for n in cur if n in ENV_DROPPED], "commented": len(_env_commented(lines)),
            "missing": [v["name"] for v in vars_ if v["state"] == "missing" and v["name"] in fill], "tidy": _env_tidy(lines, fill),
            "backups": 0 if STATE["demo"] else len(list(settings_file().parent.glob(SETTINGS_NAME + ".bak.*")))}


def _env_quote(v):
    if re.fullmatch(r"[A-Za-z0-9_./:@%+=,~-]*", v):
        return v
    if not re.search(r'["$`\\]', v):
        return '"' + v + '"'
    if "'" not in v:
        return "'" + v + "'"
    raise ValueError("this value mixes quote characters that cannot be stored safely in the settings file")


DB_NAME_HINT = "a database name has letters, digits, _ $ - (at most 63)"


def env_validate(name, value, entry):
    if not isinstance(value, str) or len(value) > 1000 or re.search(r"[\x00-\x1f]", value):
        raise ValueError(f"{name}: invalid value")
    kind = entry["kind"] if entry else "text"
    if value == "":
        return
    if kind == "int" and not re.fullmatch(r"\d{1,12}", value):
        raise ValueError(f"{name} must be a whole number")
    if kind == "float" and not re.fullmatch(r"\d+(\.\d+)?", value):
        raise ValueError(f"{name} must be a number")
    if kind == "switch" and value not in ("0", "1"):
        raise ValueError(f"{name} must be on or off")
    if kind == "choice" and value not in entry["choices"]:
        raise ValueError(f"{name} must be one of {', '.join(entry['choices'])}")
    if name == "PGPORT" and not (value.isdigit() and 1 <= int(value) <= 65535):
        raise ValueError("PGPORT must be 1-65535")
    if name.startswith("PGDATABASE_") and not DB_NAME.match(value):
        raise ValueError(f"{name}: {DB_NAME_HINT}")
    if name in ("ORACLE_S3_BUCKET", "VSAM_S3_BUCKET") and not value.startswith("s3://"):
        raise ValueError(f"{name} must start with s3://")


def _env_databases(lines):
    """Raises ValueError when two layers have the same database."""
    seen = {}
    for n, e in env_parse(lines).items():
        if n.startswith("PGDATABASE_") and e["value"]:
            other = seen.setdefault(e["value"].lower(), n)
            if other != n:
                raise ValueError(f"every layer needs its own database: {other} and {n} have the same name")


def _env_write(new, mode_exists):
    """Replaces the settings file atomically (backup first) and takes the new values over in this process. Returns (backup, mtime token)."""
    if STATE["demo"]:
        st = STATE["demo_env"]
        st["lines"], st["mtime"] = new, st["mtime"] + 1
        return None, str(st["mtime"])
    p = settings_file()
    p.parent.mkdir(parents=True, exist_ok=True)
    mode = p.stat().st_mode & 0o777 if mode_exists else 0o600
    backup = _new_backup(p) if mode_exists else None
    tmp = p.with_name(f".{p.name}.tmp{os.getpid()}")
    with os.fdopen(os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, mode), "w", encoding="utf-8") as f:
        f.write("\n".join(new) + "\n")
    os.replace(tmp, p)
    return backup, str(p.stat().st_mtime_ns)


def env_save(mtime, changes, who):
    """Writes the changed values and brings the file into its fixed form (env_render). Without changes it only tidies the file up."""
    if not isinstance(changes, dict):
        raise ValueError("nothing to save")
    with ENV_LOCK:
        lines, cur_mtime, exists = _env_read()
        cat = env_catalog(lines)
        if str(mtime) != cur_mtime:
            raise PermissionError("the file changed since you opened it; reload and try again")
        for n, v in changes.items():
            if n not in cat:
                raise ValueError(f"{n}: not an editable variable")
            env_validate(n, v, cat[n])
            if v == "" and cat[n].get("layer") not in (None, *LAYERS):
                raise ValueError(f"{n}: remove the layer {cat[n]['layer']} under Databases instead of emptying its database name")
        fill = _env_fill()
        new = env_render(lines, changes, fill)
        _env_databases(new)
        if not changes and _env_tidy(lines, fill):
            raise ValueError("nothing to save")
        backup, token = _env_write(new, exists)
        if not STATE["demo"]:                 # jobs the UI starts inherit this process's environment
            now = env_parse(new)
            for n in changes:
                if n not in now:
                    os.environ.pop(n, None)
            with DB_LOCK:                     # a query that collects its connection settings must not see half of the change
                load_env_file()
    audit(who, "env_edit", file=SETTINGS_NAME, names=sorted(changes), backup=backup)       # names only, never values
    return {"saved": sorted(changes), "backup": backup, "mtime": token}


# ---------------------------------------------------------------- databases: Settings > Databases and Promote & Purge > Extra layers
_DB_STATE_SQL = ("SELECT to_regclass('sweep_ctl.layer_identity') IS NOT NULL AS stamped, to_regclass('sweep_ctl.promote_log') IS NOT NULL AS log, EXISTS (SELECT 1 FROM pg_class r "
                 "JOIN pg_namespace n ON n.oid = r.relnamespace WHERE n.nspname !~ '^pg_' AND n.nspname <> 'information_schema') AS filled")


def _db_state(ly):
    """What one layer's database is: ready | empty | unfinished | other | migrate | unreachable | unnamed, and where an extra layer was copied from."""
    if not ly.database:
        return {"state": "unnamed"}
    r = _safe(_ro, ly.name, _DB_STATE_SQL)
    if isinstance(r, dict):
        return {"state": "unreachable", "note": r["error"]}
    if r[0]["filled"] != "t":
        return {"state": "empty"}
    row = (_ro(ly.name, "SELECT * FROM sweep_ctl.layer_identity") if r[0]["stamped"] == "t" else []) or [{}]
    if not row[0]:
        return {"state": "unfinished", "note": "not a finished copy: copy again"} if ly.extra else {"state": "migrate", "note": f"run migrate for {ly.name}"}
    if row[0]["layer"] != ly.name:
        return {"state": "other", "note": f"this database was set up as layer {row[0]['layer']}"}
    out = {"state": "ready", "copied_from": row[0].get("copied_from"), "copied_at": (row[0].get("copied_at") or "")[:19], "copied_tables": _int(row[0].get("copied_tables")), "copied_rows": _int(row[0].get("copied_rows"))}
    if r[0]["log"] == "t":
        last = _ro(ly.name, f"SELECT status, finished_at::timestamp(0) AS at FROM {CTL_SCHEMA}.promote_log WHERE target_layer = {_lit(ly.name)} ORDER BY id DESC LIMIT 1")
        out["last_promote"] = last[0] if last else None
    return out


def databases():
    lay = _layers()
    rows = [{"number": ly.number, "name": ly.name, "database": ly.database, "extra": ly.extra, **(s if "error" not in s else {"state": "unreachable", "note": s["error"]})}
            for ly, s in zip(lay, _par(*[lambda ly=ly: _safe(_db_state, ly) for ly in lay]))]
    running = _copies_running() if any(r["extra"] for r in rows) else set()
    for r in rows:
        if r["name"] in running:
            r.update(state="copying", note="see Jobs & Logs")
    return {"file": settings_label(), "rows": rows, "problems": layer_line_problems()}


def _commands_running():
    """{job name: command} of the running jobs."""
    from engine.monitor.sweep_jobs import _load_jobs_registry
    reg = _load_jobs_registry()
    return {j["name"]: str((reg.get(j["name"]) or {}).get("command", "")) for j in jobs() if j.get("alive")}


def _copies_running():
    """The layers a running job copies into."""
    return {m.group(1) for cmd in _commands_running().values() if "layers copy" in cmd for m in [re.search(r"--to (\S+)", cmd)] if m}


def _layers_changed():
    """The list of layers or the content of one changed: what was read before is out of date."""
    with OBJ_LOCK:
        OBJ_CACHE.clear()


def _jobs_of(name):
    """Running jobs whose command names the layer."""
    return [n for n, cmd in _commands_running().items() if re.search(rf"(?<![\w-]){re.escape(name)}(?![\w-])", cmd)]


def database_add(body, who):
    """Adds an extra layer: LAYER_<n> and PGDATABASE_<n> in the settings file, after a test connection."""
    import engine.pipeline.sweep_copy as sc
    name, db = str(body.get("name") or "").strip().lower(), str(body.get("database") or "").strip()
    with ENV_LOCK:
        if STATE["demo"]:
            new, n = sc.add_lines(_env_read()[0], name, db, {ly["name"]: ly["database"] for ly in demo_settings()["layers"]})
            state, backup = "empty", _env_write(new, True)[0]
        else:
            n, state, backup = sc.add_layer(name, db)
    _layers_changed()
    audit(who, "layer_add", layer=name, number=n, backup=backup)
    return {"number": n, "name": name, "state": state, "backup": backup, "layers": list(layer_names())}


def database_remove(body, who):
    """Removes an extra layer from the settings file. The database itself is never touched."""
    import engine.pipeline.sweep_copy as sc
    name = str(body.get("name") or "").strip().lower()
    busy = [] if STATE["demo"] or name not in extra_names() else _jobs_of(name)
    if busy:
        raise PermissionError(f"a job works on {name} ({', '.join(busy[:3])}): wait until it has finished")
    with ENV_LOCK:
        number = layer_numbers({n: e["value"] for n, e in env_parse(_env_read()[0]).items()}).get(name)
        if STATE["demo"]:
            backup = _env_write(sc.remove_lines(_env_read()[0], name), True)[0]
            STATE.get("demo_copied", {}).pop(name, None)
        else:
            with LAYERS_LOCK:
                backup = sc.remove_layer(name)
            for k in (f"LAYER_{number}", f"PGDATABASE_{number}"):       # jobs the UI starts inherit this process's environment
                os.environ.pop(k, None)
    _layers_changed()
    audit(who, "layer_remove", layer=name, number=number, backup=backup)
    return {"name": name, "backup": backup, "layers": list(layer_names())}


def copy_check(body, who=None):
    """The check before a copy. Changes nothing."""
    frm, to = _copy_pair(body)
    if STATE["demo"]:
        return demo_copy_check(frm, to)
    import engine.pipeline.sweep_copy as sc
    src, tgt = _find_layer(frm), _find_layer(to)
    facts, notes, blockers = sc.check(src, tgt, replace=True)
    if to in _copies_running():
        blockers.append(f"a copy into {to} is running")
    return {"facts": facts, "notes": notes, "blockers": blockers, "filled": dict(facts).get("Target content") != "empty", "database": tgt.database}


# =====================================================================================================================
# Demo data (--demo): same shapes as the live data
# =====================================================================================================================


# ---- demo data for Loads & Monitor, Deltas & Rejects and Data Overview (same shapes as the live functions)
def _demo_extra():
    """[(name, number, database, layer it was copied from or None)] of the extra layers of the demo."""
    cur = env_parse(_env_read()[0])
    return [(n, i, cur.get(f"PGDATABASE_{i}", {}).get("value", ""), STATE.get("demo_copied", {}).get(n)) for n, i in layer_numbers({k: e["value"] for k, e in cur.items()}).items() if n not in LAYERS]


def demo_databases():
    rows = [{"number": i, "name": n, "database": f"demo_{n}", "extra": False, "state": "ready", "last_promote": {"status": "OK", "at": "2026-12-14 23:40:00"} if i > 1 else None} for i, n in enumerate(LAYERS, 1)]
    for n, i, db, src in _demo_extra():
        rows.append({"number": i, "name": n, "database": db, "extra": True, "state": "ready" if src else "empty",
                     **({"copied_from": src, "copied_at": "2026-12-15 08:05:00", "copied_tables": _demo_layer_facts()["diamond"][0], "copied_rows": _demo_layer_facts()["diamond"][2], "last_promote": {"status": "OK", "at": "2026-12-14 23:40:00"}} if src else {})})
    return {"file": "settings/" + SETTINGS_NAME, "rows": rows, "problems": []}


def demo_copy_check(frm, to):
    _, _, db, src = next(x for x in _demo_extra() if x[0] == to)
    facts = [("Source", f"{frm} (demo_{frm}), 2.4 TB in the database (tables, indexes and history)"), ("Target", f"{to} ({db})"), ("Tools", "pg_dump 16 for PostgreSQL 16 (/usr/bin/pg_dump)"),
             ("Target content", "9,812 object(s): everything in it would be replaced" if src else "empty")]
    return {"facts": facts, "notes": [f"rights of the database demo_{frm} that {db} lacks and a copy does not carry over (GRANT ... ON DATABASE): app_user: CONNECT"], "blockers": [], "filled": bool(src), "database": db}


DEMO_DAY1 = "2026-12-11"                                             # the demo layers were copied on the evening before this day; from here on they get promotes


def _demo_copy(layer):
    """The day 1 copy of a layer of the demo (as layer_copy)."""
    i = LAYERS.index(layer) if layer in LAYERS else 4
    src = LAYERS[i - 1] if layer in LAYERS else dict((n, x) for n, _, _, x in _demo_extra()).get(layer)
    n, _, r = _demo_layer_facts()["diamond" if layer not in LAYERS else layer]
    return {"from": src, "at": f"2026-12-10 {18 + i}:{(i * 17) % 60:02d}:40", "seconds": (0, 3260, 3010, 2740, 2690)[i], "tables": n, "rows": r} if i and src else None


def _demo_rows(ds, layer="bronze", own=False):
    if layer != "bronze" and ds in ("load_log", "attempts"):
        up = LAYERS[LAYERS.index(layer) - 1] if layer in LAYERS else "gold"
        rows = [r for r in _demo_rows(ds) if layer in _demo_has((r["schema"], r["table"])) or layer not in LAYERS]
        came = [r for r in rows if r["loaded_at"] < DEMO_DAY1]                    # as in a real layer: the log of bronze came along with the copy
        if ds == "load_log":
            return came
        return ([] if own else came) + [{**r, "source": up, "uri": f"promote://{up}/{r['schema']}.{r['table']}#{(r['id'] - 1) // len(_demo_tables()) + 1}"} for r in rows if r["loaded_at"] >= DEMO_DAY1]
    if ds not in _DEMO_MEMO:
        _DEMO_MEMO[ds] = _demo_make_rows(ds)
    return [dict(r) for r in _DEMO_MEMO[ds]]


def _demo_make_rows(ds):
    rnd, T, cat = random.Random(sum(map(ord, ds)) + 7), _demo_tables(), _demo_catalog()
    rows = []
    if ds in ("load_log", "attempts"):
        for i in range(6 * len(T)):
            k, part = T[i % len(T)], i // len(T) + 1
            n = max(120, int(_demo_size(k) * rnd.uniform(.05, .3)))
            sec, at = round(n / rnd.randint(60_000, 220_000) + rnd.uniform(.2, 3), 1), f"2026-12-{10 + i // 40:02d} {6 + i % 12:02d}:{(i * 7) % 60:02d}:00"
            bad = k in _DEMO_FAILED and part == 6
            r = {"track": cat[k], "schema": k[0], "table": k[1], "uri": _demo_uri(k, f"2026-12-{9 + part:02d}", part), "size_bytes": n * 90, "rows": n, "seconds": sec, "rows_per_sec": round(n / sec), "worker_id": 1 + i % 8,
                 "status": "FAILED" if bad else "SUCCESS", "loaded_at": at, "message": _DEMO_FAILED[k].format(n=n, m=n - 2) if bad else ""}
            if ds == "load_log" and bad:
                continue                                              # only loaded files are in the load log
            if ds == "attempts":
                r.update({"id": i + 1, "source": "S3", "rows_read": n, "rows_inserted": 0 if bad else n, "rows_updated": 0, "rows_unchanged": 0, "rows_rejected": 0 if bad else rnd.choice([0, 0, 0, 12, 310]), "rows_duplicates": 0, "finished_at": at,
                          "run_id": _demo_run(at[:10])})
            rows.append(r)
    elif ds == "deltas":
        for i in range(7 * len(T) + 10):
            k, seq = T[i % len(T)], i // len(T) + 1
            if k == ("bss01104", "investoraccount") and seq == 3:
                continue                                              # a gap on purpose
            n, day = _demo_size(k) if seq == 1 else max(20, int(_demo_size(k) * rnd.uniform(.01, .35))), f"2026-12-{7 + seq:02d}"
            up = 0 if seq == 1 else rnd.randint(0, n // 3)
            rows.append({"seq": seq, "schema": k[0], "table": k[1], "origin_layer": "bronze", "rows_inserted": n - up, "rows_updated": up, "rows_total": n, "full_copy": "true" if seq == 1 else "false",
                         "purged": "true" if seq == 1 and i % 2 else "false", "status": "SUCCESS", "run_id": _demo_run(day), "applied_at": f"{day} 06:{10 + i % 40}:00", "delta_id": i + 1, "delta_table": f"sweep_delta.{k[0]}__{k[1]}",
                         "source_uris": ",".join(_demo_uri(k, day, x) for x in ((1, 2) if seq == 1 and cat[k] == "oracle" else (0,))), "message": ""})
    elif ds == "runs":
        steps = {"oracle": ("oracle_02_inventory", "oracle_03_type_gate", "oracle_04_generate_ddl", "oracle_05_apply_ddl", "oracle_06_load_data", "oracle_08_validate"), "vsam": ("vsam_02_inventory", "vsam_03_type_gate", "vsam_04_generate_ddl", "vsam_05_apply_ddl", "vsam_07_load_data", "vsam_08_validate")}
        for i in range(24):
            tr, day = "oracle" if i % 2 else "vsam", f"2026-12-1{i % 6}"
            rows.append({"id": i + 1, "track": tr, "step_name": steps[tr][i % 6], "status": "FAILED" if i == 17 else "SUCCESS", "total_files": rnd.randint(1, 1400), "total_rows": rnd.randint(1000, 900_000_000), "total_bytes": rnd.randint(10**6, 10**11),
                         "duration_sec": rnd.randint(20, 9000), "run_id": _demo_run(day, f"0{i % 9}:10:00"), "started_at": f"{day} 0{i % 9}:10:00", "message": ""})
    elif ds == "rejects":
        M = [(k, *x) for k, v in _demo_reject_map().items() for x in v]
        for i in range(120):
            k, why, _, detail = M[i % len(M)]
            rows.append({"id": i + 1, "track": cat[k], "schema": k[0], "table": k[1], "uri": _demo_uri(k, "2026-12-15", 1 + i % 2), "row_no": rnd.randint(1, 10**6), "reason": why, "detail": detail, "file_status": "LOADED", "rejected_at": f"2026-12-15 0{i % 9}:31:00"})
    elif ds == "reject_summary":
        rows = [{"track": cat[k], "schema": k[0], "table": k[1], "reason": why, "rows": n} for k, v in _demo_reject_map().items() for why, n, _ in v]
    elif ds == "promote_log":
        for i in range(40):
            k = T[i % len(T)]
            rows.append({"id": i + 1, "source_layer": "bronze" if i % 3 else "silver", "target_layer": "silver" if i % 3 else "gold", "schema": k[0], "table": k[1], "seq": i // len(T) + 1, "mode": "upsert",
                         "inserted": rnd.randint(0, 90000), "updated": rnd.randint(0, 5000), "status": "FAILED" if i == 1 else "SUCCESS", "started_at": f"2026-12-1{i % 6} 07:{i % 60:02d}:00", "message": ""})
    elif ds == "ddl_history":
        for i in range(30):
            s, t = T[i % len(T)]
            tag = rnd.choice(["CREATE TABLE", "ALTER TABLE", "CREATE INDEX"])
            rows.append({"id": i + 1, "action_time": f"2026-12-1{i % 6} 05:{i % 60:02d}:00", "username": "sweep", "client_ip": "10.0.0.12", "command_tag": tag, "object_type": "index" if tag == "CREATE INDEX" else "table",
                         "object_identity": f"{s}.ix_{t}_status" if tag == "CREATE INDEX" else f"{s}.{t}", "query_text": {"CREATE TABLE": f"CREATE TABLE {s}.{t} (...)", "ALTER TABLE": f"ALTER TABLE {s}.{t} ADD COLUMN region varchar(8)"}.get(tag, f"CREATE INDEX ix_{t}_status ON {s}.{t} (status)")})
    elif ds == "fe_ddl_log":
        for i in range(8):
            rows.append({"order_no": i + 1, "file_name": f"FE{i + 1}_{_DEMO_FE[i + 1]}.sql", "status": "FAILED" if i == 7 else "APPLIED", "applied_by": "sweep", "applied_at": f"2026-12-1{i} 04:10:00", "duration_sec": rnd.randint(1, 90), "message": ""})
    elif ds == "model_run_log":
        names_ = [m[0].lower() for m in _demo_model_list()]
        for i in range(22):
            rows.append({"id": i + 1, "model": names_[i % 11], "status": "FAILED" if i == 14 else "SUCCESS", "mode": "delta", "started_at": f"2026-12-1{i % 6} 04:1{i % 9}:00", "ended_at": f"2026-12-1{i % 6} 04:2{i % 9}:00",
                         "exit_code": 1 if i == 14 else 0, "run_id": _demo_run(f"2026-12-1{i % 6}", "04:00:00"), "message": ""})
    elif ds == "object_log":
        for i in range(14):
            s, t = T[i % len(T)]
            rows.append({"id": i + 1, "layer": "silver", "object_type": "view" if i % 3 else "function", "schema_name": s, "name": f"v_{t}" if i % 3 else f"fn_{t}", "status": "APPLIED", "applied_at": "2026-12-14 08:00:00", "message": ""})
    elif ds == "schema_version":
        rows = [{"version": i, "name": n, "applied_at": "2026-12-01 09:00:00", "applied_by": "sweep"} for i, n in enumerate(
            ("log_tables_delta_registry_promote_log", "fwd_ddl_load_history_model_runs", "audit_trigger_function_ddl_capture", "object_log", "sweep_stage_schema", "object_log_all_objects_timestamp", "fe_ddl_tables_renamed", "layer_identity",
             "layer_identity_copy", "layer_app_is_diamond", "fe_ddl_statements", "layer_copy_seconds"), 1)]
    return rows


def _demo_match(ds_key, rows, p):
    meta = datasets_meta_demo()[ds_key]
    s = p.get("q", "").strip().lower()
    out = []
    for r in rows:
        full = f"{r.get('schema')}.{r.get('table')}".lower()
        if s and not (any(s in str(r.get(c, "")).lower() for c in meta["search"]) or {"schema", "table"} <= set(meta["search"]) and s in full):
            continue
        ok = p.get("f_name", "").strip().lower() in full
        for f in meta["filters"]:
            v = p.get("f_" + f["k"], "").strip().lower()
            if v and not ((v == str(r.get(f["k"], "")).lower()) if f["type"] == "eq" else (v in str(r.get(f["k"], "")).lower())):
                ok = False
        d = meta.get("date")
        if d and ok:
            day = str(r.get(d, ""))[:10]
            if p.get("from") and day < p["from"] or p.get("to") and day > p["to"]:
                ok = False
        if ok:
            out.append(r)
    return out


def datasets_meta_demo():
    return {k: dict(v, search=DATASETS[k]["search"]) for k, v in datasets_meta()["datasets"].items()}


def _sort_rows(rows, cols, p, default):
    keys = {c["k"] for c in cols}
    k = p.get("sort") or default[0]
    if k not in keys:
        return rows
    asc = (p.get("dir") == "asc") if p.get("sort") else default[1]

    def key(r):
        v = r.get(k)
        try:
            return (0, float(v))
        except (TypeError, ValueError):
            return (1, str(v))
    return sorted(rows, key=key, reverse=not asc)


def _demo_paginate(rows, p):
    size, page = _page(p, bool(p.get("_export")))
    return rows[page * size: page * size + size], len(rows) > page * size + size, page, size


def demo_data_page(p):
    ds = p.get("ds", "")
    if ds not in DATASETS:
        return {"error": "unknown dataset"}
    layer = p.get("layer") or "bronze"
    own = p.get("own") == "1" and ds == "attempts" and layer != "bronze"
    rows = _sort_rows(_demo_match(ds, _demo_rows(ds, layer, own), p), DATASETS[ds]["cols"], p, (DATASETS[ds]["order"].split('"')[1], False))
    page_rows, more, page, size = _demo_paginate(rows, p)
    return {"cols": DATASETS[ds]["cols"], "rows": page_rows, "has_more": more, "page": page, "size": size, **({"copy": _demo_copy(layer)} if own else {})}


def demo_loadtime(p):
    layer = p.get("layer") or "bronze"
    rows, keys = _demo_rows("load_log") if layer == "bronze" else [r for r in _demo_rows("attempts", layer, True) if r["status"] == "SUCCESS"], _loadtime_by(p, layer)
    rows = _demo_match("load_log", rows, p)
    agg = {}
    for r in rows:
        a = agg.setdefault(tuple(r[k] for k in keys), {k: r[k] for k in keys} | {"files": 0, "rows": 0, "size_bytes": 0, "seconds": 0.0, "max_seconds": 0.0, "last_load": ""})
        a["files"] += 1
        a["rows"] += r["rows"]
        a["size_bytes"] += r["size_bytes"]
        a["seconds"] = round(a["seconds"] + r["seconds"], 1)
        a["max_seconds"] = max(a["max_seconds"], r["seconds"])
        a["last_load"] = max(a["last_load"], r["loaded_at"])
    out = list(agg.values())
    for a in out:
        a["rows_per_sec"] = round(a["rows"] / a["seconds"]) if a["seconds"] else 0
    cols = _loadtime_cols(keys, layer != "bronze")
    out = _sort_rows(out, cols, p, ("seconds", False))
    top = sorted(out, key=lambda a: -a["seconds"])[:10]
    page_rows, more, page, size = _demo_paginate(out, p)
    tot_s = sum(r["seconds"] for r in rows)
    return {"cols": cols, "copy": _demo_copy(layer), "rows": page_rows, "has_more": more, "page": page, "size": size,
            "totals": {"files": len(rows), "rows": sum(r["rows"] for r in rows), "seconds": round(tot_s, 1), "size_bytes": sum(r["size_bytes"] for r in rows),
                       "rows_per_sec": round(sum(r["rows"] for r in rows) / tot_s) if tot_s else 0},
            "chart": [{"uri": a.get("uri") or "", "label": " . ".join(str(a[k]) for k in keys if k not in ("track", "uri")), "seconds": a["seconds"], "rows": a["rows"]} for a in top]}


def demo_overview_tables(p=None):
    tabs = []
    for k in _demo_catalog():
        n, has = _demo_size(k), _demo_has(k)
        row = {"schema": k[0], "table": k[1], "kind": "p" if k[1] in _DEMO_PARTS else "r"}
        for i, ly in enumerate(LAYERS):
            if ly in has:
                row[ly] = {"rows": None if k == ("bcs", "cusip") and i == 1 else int(n * (1 - 0.001 * i)), "size": n * 240}
        row.update({n: row["diamond"] for n, _, _, src in _demo_extra() if src and "diamond" in row})
        out = [ly for ly in LAYERS if ly not in has] if _demo_catalog()[k] != "oracle" else []
        row["left_out"] = out + [n for n, *_ in _demo_extra() if "diamond" in out]
        tabs.append(row)
    return {"layers": list(layer_names()), "tables": tabs, "errors": {n: NOT_FILLED for n, _, _, src in _demo_extra() if not src}, "note": "Demo data. Row counts are estimates; use Exact count for one table."}


def demo_table_count(p):
    return {"count": _demo_size((p.get("schema"), p.get("table"))) or random.Random(p.get("table", "x")).randint(1000, 10**6), "seconds": 3.4}


def _demo_deltas():
    """({(schema, table): deltas}, {layer: last delta}) of the demo; later layers are behind for some tables."""
    by = {}
    for x in _demo_rows("deltas"):
        by.setdefault((x["schema"], x["table"]), []).append(x)
    extra, regs = _demo_extra(), {ly: {} for ly in LAYERS}
    for i, k in enumerate(sorted(by)):
        n = max(x["seq"] for x in by[k])
        for ly, late in (("bronze", 0), ("silver", i % 9 == 2), ("gold", (i % 9 == 2) + (i % 4 == 1)), ("diamond", (i % 9 == 2) + (i % 4 == 1) + (i % 5 == 1))):
            if ly in _demo_has(k):
                regs[ly][k] = n - late
    for n, _, _, src in extra:
        regs[n] = dict(regs[src]) if src else None
    return by, regs, [(ly, False) for ly in LAYERS] + [(n, True) for n, *_ in extra]


def _demo_board_rows(by, reg):
    """({table: its deltas}, rows like _BOARD_SQL) of one demo layer."""
    seen = {k: [x for x in l if x["seq"] <= reg[k]] for k, l in by.items() if k in reg}
    return seen, [{"s": k[0], "t": k[1], "n": len(l), "last": l[-1]["seq"], "first": l[0]["seq"], "missing": l[-1]["seq"] - l[0]["seq"] + 1 - len(l), "purged": sum(x["purged"] == "true" for x in l), "failed": 0, "applied_at": l[-1]["applied_at"]}
            for k, l in seen.items()]


def demo_deltas_overview(p):
    by, regs, layers = _demo_deltas()
    _, rows = _demo_board_rows(by, regs["bronze"])
    days = {}
    for x in sorted(_demo_rows("deltas"), key=lambda x: x["applied_at"]):
        d = days.setdefault(x["applied_at"][:10], {"day": x["applied_at"][:10], "n": 0, "rows": 0})
        d.update(n=d["n"] + 1, rows=d["rows"] + x["rows_total"], applied_at=x["applied_at"])
    new = sorted(days.values(), key=lambda x: x["day"], reverse=True)
    return _delta_overview(_delta_state(rows, regs, {ly: r or {} for ly, r in regs.items()}, layers), new, new[0]["day"], layers, {ly: NOT_FILLED for ly in regs if regs[ly] is None})


def demo_deltas_board(p):
    by, regs, layers = _demo_deltas()
    layer = p.get("layer") or "bronze"
    if layer not in regs:
        return {"error": "bad layer"}
    if regs[layer] is None:
        return {"error": NOT_FILLED}
    seen, rows = _demo_board_rows(by, regs[layer])
    bars = lambda show: {k: [{"seq": x["seq"], "rows": x["rows_total"], "full": x["full_copy"] == "true", "purged": x["purged"] == "true", "status": "SUCCESS", "applied_at": x["applied_at"]} for x in seen[k][-DELTA_BARS:]]      # noqa: E731
                         for k in [(y["schema"], y["table"]) for y in show]}
    return _delta_board(p, rows, regs, {ly: r or {} for ly, r in regs.items()}, layers, bars)


def demo_deltas_days(p):
    s, days, page = str(p.get("q") or "").strip().lower(), {}, max(1, _qint(p.get("page")) or 1)
    for x in _demo_rows("deltas"):
        if s in f"{x['schema']}.{x['table']}":
            days.setdefault(x["applied_at"][:10], []).append(x)
    show = sorted(days, reverse=True)[(page - 1) * DELTA_DAYS: page * DELTA_DAYS]
    return {"page": page, "more": len(days) > page * DELTA_DAYS, "days": [
        {"day": d, "n": len(days[d]), "rows": sum(x["rows_total"] for x in days[d]), "runs": 1, "run_id": days[d][0]["run_id"], "failed": 0,
         "top": [{**{k: x[k] for k in ("schema", "table", "status", "applied_at", "seq")}, "rows": x["rows_total"], "full": x["full_copy"] == "true", "purged": x["purged"] == "true"} for x in sorted(days[d], key=lambda x: -x["rows_total"])[:8]]} for d in show]}


def demo_delta_one(p):
    by, regs, layers = _demo_deltas()
    k = (p.get("schema"), p.get("table"))
    x = next((x for x in by.get(k, []) if str(x["seq"]) == str(p.get("seq"))), None)
    if x is None:
        return {"error": "this delta is not in the registry"}
    return {**x, "layer": p.get("layer") or "bronze", "full_copy": x["full_copy"] == "true", "purged": x["purged"] == "true", "created_at": x["applied_at"], "rows_inserted": x["rows_total"] - x["rows_updated"],
            "layers": [{"name": ly, "seq": None if regs[ly] is None else regs[ly].get(k, 0), "applied_at": ""} for ly, _ in layers]}


_DEMO_NEVER = ("DUP_IN_FILE", "ALL_NULL", "PK_BLANK", "PK_SENTINEL")


def demo_rejects_board(p):
    m = _demo_reject_map() if (p.get("layer") or "bronze") == "bronze" else {}
    out = [{"schema": k[0], "table": k[1], "track": _demo_catalog()[k], "rows": sum(n for _, n, _ in v), "again": sum(n for w, n, _ in v if w not in _DEMO_NEVER), "reasons": [{"reason": w, "rows": n, "again": w not in _DEMO_NEVER} for w, n, _ in v]} for k, v in m.items()]
    return {"tables": sorted(out, key=lambda o: -o["rows"])}


def demo_reject_rows(p, who):
    k = (p.get("schema"), p.get("table"))
    total, detail = next(((n, d) for w, n, d in _demo_reject_map().get(k, ()) if w == p.get("reason")), (0, ""))
    if not total:
        return {"error": "there are no rejected rows of this reason"}
    audit(who, "rejects_view", layer="bronze", table=".".join(k), reason=p.get("reason"), page=max(1, _qint(p.get("page")) or 1))
    cols, why, rows = [c[:2] for c in _demo_columns(k)], p["reason"], []
    first, vsam = cols[0][0], _demo_catalog()[k] == "vsam"
    bad = {"BAD_VALUE": "amount" if vsam else "tradedate", "NOT_NULL": "branch" if vsam else "branchid", "FK_MISSING": "branchid", "ALT_KEY_CONFLICT": "accountno", "PK_BLANK": first, "DUP_IN_FILE": first}.get(why)
    detail = {"FK_MISSING": detail, "ALL_NULL": ""}.get(why, bad if why in ("BAD_VALUE", "NOT_NULL") else detail.replace("(id)", f"({first})").replace("column id", f"column {first}"))
    for i in range(total):
        n = 880000 + i * 37
        v = {"korg": f"K{n}", "record_type": "01", "account_number": f"{n * 3:011d}", "branch": f"{100 + n % 60:04d}", "eff_date": f"2611{10 + n % 18}"} if vsam else {
            first: n, "accountno": f"ACC-{n * 3}", "branchid": 100 + n % 60, "name": f"NAME {n % 900}", "status": "AC"[n % 2], "tradedate": f"2026-11-{10 + n % 18}", "createdby": "demo", "createddate": f"2026-12-1{n % 5} 08:{10 + n % 49}:00", "modifiedby": None, "modifieddate": None}
        v["amount"] = f"{n % 5000}.{n % 90 + 10}"
        if why == "ALL_NULL":
            v = dict.fromkeys(v)
        elif why == "BAD_VALUE":
            v[bad] = ("12A.50", "--", "N/A", "9,99,")[i % 4] if vsam else ("2026-13-45", "31/02/2026", "N/A", "0000-00-00")[i % 4]
        elif why in ("NOT_NULL", "PK_BLANK"):
            v[bad] = None
        rows.append({"row_no": 1200 + i * 131, "uri": _demo_uri(k, "2026-12-15", 1 + i % 2), "detail": detail, "rejected_at": f"2026-12-15 0{5 + i % 3}:31:00", "row_data": json.dumps(v)})
    s = str(p.get("q") or "").strip().lower()
    if p.get("uri"):                                           # a row that was clicked in the list of all rows
        rows = [{**rows[0], "row_no": p.get("row"), "uri": p["uri"]}]
    rows = [x for x in rows if not s or s.replace(",", "") == str(x["row_no"]) or s in x["uri"].lower() or any(s in str(v).lower() for v in json.loads(x["row_data"]).values() if v is not None)]
    page = min(max(1, _qint(p.get("page")) or 1), max(1, -(-len(rows) // REJECT_PAGE)))
    return _reject_table(rows[(page - 1) * REJECT_PAGE: page * REJECT_PAGE], [{"name": a, "type": b} for a, b in cols], {detail.split(" ")[0]: ["branchid"]} if why == "FK_MISSING" else {}, page, len(rows), 0)


def demo_datasets_meta():
    return datasets_meta()


def _demo_layer_facts():
    """{layer: (tables, schemas, rows)} of the main layers."""
    if "facts" not in _DEMO_MEMO:
        _DEMO_MEMO["facts"] = {ly: (len(ks), len({s for s, _ in ks}), sum(map(_demo_size, ks))) for ly in LAYERS for ks in [[k for k in _demo_catalog() if ly in _demo_has(k)]]}
    return _DEMO_MEMO["facts"]


def demo_layers():
    F = _demo_layer_facts()
    L = [("bronze", None, "OK", "07:12", "2026-12-15"), ("silver", "bronze", "RUNNING", "07:24", "2026-12-15"), ("gold", "silver", "OK", "Dec 14", "2026-12-14"), ("diamond", "gold", "OK", "Dec 14", "2026-12-14")]
    facts = lambda n: dict(zip(("tables", "schemas", "rows"), F[n]))      # noqa: E731
    return [{"name": n, "database": f"demo_{n}", "upstream": u, **facts(n), "last_promote": {"run_id": _demo_run(day, "07:12:00"), "status": s, "at": at}, "extra": False} for n, u, s, at, day in L] + [
        {"name": n, "database": d, "upstream": "gold", "extra": True, **({**facts("diamond"), "last_promote": {"run_id": _demo_run("2026-12-14", "07:12:00"), "status": "OK", "at": "Dec 14"}} if src else {"error": NOT_FILLED})} for n, _, d, src in _demo_extra()]


_DEMO_OBJ = {}


def _demo_objects():
    """The objects of the main layers; an extra layer holds what diamond holds."""
    d, extra = _demo_main_objects(), _demo_extra()
    if not extra:
        return d
    same, wait = [n for n, _, _, src in extra if src], [n for n, _, _, src in extra if not src]
    return {"layers": d["layers"] + [n for n, *_ in extra], "parts": d["parts"], "rows": [{**r, **{n: r["diamond"] for n in same}, **{n: "?" for n in wait}} for r in d["rows"]],
            "tabs": {f: {**st, **{n: st["diamond"] for n in same}, **{n: "?" for n in wait}} for f, st in d["tabs"].items()},
            "counts": {**d["counts"], **{(t, n): v for (t, ly), v in d["counts"].items() if ly == "diamond" for n in same}}, "per": {**d["per"], **{n: d["per"]["diamond"] for n in same}},
            "errors": {n: NOT_FILLED for n in wait}}


def _demo_main_objects():
    if _DEMO_OBJ:
        return _DEMO_OBJ
    rnd, layers = random.Random(9), LAYERS
    out, tracks, by = {ly: [] for ly in layers}, {}, {}
    for (s, t), track in _demo_catalog().items():
        by.setdefault(s, []).append(t)

    def add(typ, s, name, tables="", d1="", d2="", bronze=True, p=0.002, has=LAYERS):
        r = {"type": typ, "schema": s, "name": name[:63], "tables": tables, "d1": d1, "d2": d2, "n": "0"}
        gone = rnd.random() < p and rnd.choice((2, 3, 3))
        for i, ly in enumerate(layers):
            if (i or bronze) and ly in has and not (gone and i >= gone):
                out[ly].append(r)
    for si, (s, tabs) in enumerate(by.items()):
        own = [t for t in tabs if _demo_catalog()[(s, t)] != "vsam" and not s.endswith("_code")]
        refs = [t for t in ("bank", "broker", "cusip", "brokeraccount", "investoraccount", "product") if t in own]
        for ti, t in enumerate(tabs):
            f, track, has, key = f"{s}.{t}", _demo_catalog()[(s, t)], _demo_has((s, t)), _demo_columns((s, t))[0][0]
            tracks[f] = {{"oracle": "Oracle", "vsam": "VSAM"}.get(track, track)}
            for ly in has:
                out[ly].append({"type": "#name", "schema": s, "name": t, "tables": f})
            if track == "vsam":
                add("pk", s, f"pk_{t}", f, key, has=has)
                continue
            if t not in own:
                continue                                        # the _ext, _temp and error log tables of the code schemas have no keys
            if ti % 12 != 11:
                add("pk", s, f"pk_{t}", f, key, has=has)
            if ti % 5 < 3 and refs and t not in refs:
                ref = refs[ti % len(refs)]
                add("fk", s, f"fk_{t}_{ref}", f, f"{ref}id", f"{s}.{ref} ({ref}id)", has=has)
            if ti % 4 == 1:
                add("uk", s, f"ak_{t}", f, "accountno", has=has)
            if ti % 7 < 3:
                add("check", s, f"ck_{t}_status", f, "CHECK ((status = ANY (ARRAY['A'::bpchar, 'C'::bpchar])))", has=has)
            for c in ("tradedate", "status")[: 1 + ti % 2]:
                add("index", s, f"ix_{t}_{c}", f, f"btree ({c})", "yes" if ti % 40 == 3 else "", has=has)
            if ti % 15 == 2:
                add("sequence", s, f"seq_{t}", f, key, "bigint", has=has)
            if ti % 5 == 1:
                add("trigger", s, f"trg_{t}_audit", f, "BEFORE INSERT OR UPDATE", f"{s}.fn_audit_{ti % 3}", bronze=False, has=has)
        if not own:
            continue
        for a, b in zip(refs, refs[1:]):
            add("view", s, f"v_{a}_{b}", f"{s}.{a}, {s}.{b}", bronze=False, p=0.02)
        for i in range(3):
            add("trigfunc", s, f"fn_audit_{i}", ", ".join(f"{s}.{t}" for x, t in enumerate(tabs) if t in own and x % 5 == 1 and x % 3 == i)[:900], bronze=False)
        for i, n in enumerate(("fn_balance", "fn_rate_at", "fn_status_text", "fn_fiscal_year")):
            add("function", s, n, "", ("accountid bigint", "bankid bigint, day date", "code character", "day date")[i], ("numeric", "numeric", "text", "integer")[i], bronze=False)
        add("procedure", s, "sp_close_day", "", "IN day date", "", bronze=False)
        if si % 3 == 0:
            add("matview", s, "mv_daily_totals", f"{s}.{refs[0]}, {s}.{refs[1]}", bronze=False)
        if si % 4 == 0:
            add("type", s, "t_status", "", "enum", "open, closed, hold")
    for ly in layers:
        for s, tabs in by.items():
            here = [t for t in tabs if ly in _demo_has((s, t))]
            if here:
                out[ly] += [{"type": "#table", "schema": s, "n": str(len(here))}, {"type": "#partition", "schema": s, "n": str(12 * len(_DEMO_PARTS & set(here)))}]
    vsam = [k for k, track in _demo_catalog().items() if track == "vsam"]
    _DEMO_OBJ.update(_obj_merge(out, tracks, {ly: {".".join(k) for k in vsam if ly not in _demo_has(k)} for ly in layers}), errors={})
    return _DEMO_OBJ


def demo_objects_summary(p):
    return _obj_summary(_demo_objects())


def demo_objects_board(p):
    return _obj_board(_demo_objects(), p.get("type"))


def demo_objects_tree(p):
    return _obj_tree(_demo_objects())


def demo_objects_schema(p, viewer=False):
    return _obj_schema(_demo_objects(), str(p.get("schema") or ""), viewer)


def demo_objects_table(p, viewer=False):
    return _obj_table(_demo_objects(), str(p.get("table") or ""), viewer)


def demo_objects_tables(p):
    return _obj_tables(_demo_objects(), str(p.get("q") or ""))


def demo_objects_map(p, viewer=False):
    m = _obj_map(_demo_objects(), str(p.get("table") or ""), viewer)
    if "error" in m or viewer:
        return m
    m["layer"], seen = _map_layer(m, p), {}
    for o in m["groups"]["pk"] + m["groups"]["uk"] + m["parents"]:
        for c in o["text"].split(", "):
            seen.setdefault(c, "bigint" if c.endswith("id") else "character varying(20)")
    s, _, t = str(p.get("table") or "").partition(".")
    m["columns"] = [{"name": k, "type": v} for k, v in {**seen, **{c: ty for c, ty, _ in _demo_columns((s, t))}}.items()]
    return m


def demo_objects_page(p, export=False, viewer=False):
    return _obj_page(_demo_objects(), p, export, viewer)


def demo_object_sql(p):
    d = _demo_objects()
    o = next((r for r in d["rows"] if r["id"] == p.get("id")), None)
    if o is None:
        return {"error": "This object is not in the list any more. Refresh the page."}
    s, n, tab, d1, d2 = o["schema"], o["name"], o["tables"], o["d1"], o["d2"]
    key = {"pk": f"PRIMARY KEY ({d1})", "uk": f"UNIQUE ({d1})", "fk": f"FOREIGN KEY ({d1}) REFERENCES {d2}", "check": d1}
    sql = f"ALTER TABLE {tab}\n  ADD CONSTRAINT {n} {key[o['type']]};" if o["type"] in key else {
        "view": f"CREATE VIEW {s}.{n} AS\n SELECT a.*\n   FROM {tab.split(', ')[0]} a\n  WHERE a.status = 'A';", "matview": f"CREATE MATERIALIZED VIEW {s}.{n} AS\n SELECT a.status, count(*) AS n\n   FROM {tab.split(', ')[0]} a\n  GROUP BY a.status;",
        "index": f"CREATE {'UNIQUE ' if d2 else ''}INDEX {n} ON {tab} USING {d1};", "trigger": f"CREATE TRIGGER {n} {d1} ON {tab}\n  FOR EACH ROW EXECUTE FUNCTION {d2}();",
        "sequence": f"CREATE SEQUENCE {s}.{n} AS {d2};", "type": f"CREATE TYPE {s}.{n} AS ENUM ({', '.join(repr(x) for x in d2.split(', '))});",
        "procedure": f"CREATE PROCEDURE {s}.{n}({d1})\n LANGUAGE plpgsql AS $$ BEGIN /* demo */ END $$;"}.get(o["type"], f"CREATE FUNCTION {s}.{n}({d1}) RETURNS {d2 or 'trigger'}\n LANGUAGE plpgsql AS $$ BEGIN /* demo */ END $$;")
    return {"object": _obj_out(o, d["layers"]), "layers": d["layers"], "parts": [{"layers": [ly for ly in d["layers"] if o[ly] == "yes"], "sql": sql}], "fix": _obj_fix(o, d["layers"], [ly for ly in d["layers"] if ly not in LAYERS[:3]])}


def demo_scripts():
    M = [m[4] for m in _demo_model_list()]
    return {"fe": {"total": 17, "applied": {"silver": 15, "gold": 13, "diamond": 12, **{n: 12 if src else None for n, _, _, src in _demo_extra()}}}, "models": {"total": len(M), "ok": len(M) - 2, "failed": 1, "never": 1, "unknown": False}}


def demo_overview():
    tabs = [x for x in demo_tables()["tables"] if x["track"] != "model_output"]
    n = sum(x["rows"] or 0 for x in tabs if "bronze" in x["has"])
    return {"layers": demo_layers(), "kpi": {"ok_tables": sum(x["status"] == "SUCCESS" for x in tabs), "failed_tables": len(_DEMO_FAILED), "rows": n, "rejected": sum(x["rows"] for x in demo_rejects_board({})["tables"]), "bytes": n * 150, "manifest_tables": len(tabs)},
            "jobs": demo_jobs()[:5], "failed": [{"t": ".".join(k), "m": m.format(n=_demo_size(k), m=_demo_size(k) - 2)} for k, m in _DEMO_FAILED.items()]}


def demo_jobs():
    def job(kind, params, command, start, status, runtime, pid=0):
        name = _demo_job_name(kind, params, start)
        return {"name": name, "pid": pid, "alive": status == "RUNNING", "status": status, "runtime": runtime, "started_at": start, "log_file": name + ".log", "command": "python3 sweep.py " + command}

    def step(command, start, status, runtime, pid=0):
        w = command.split()
        track, st = ("layers", w[0]) if w[0] == "migrate" else (w[0], w[1])
        opt = w[1:] if w[0] == "migrate" else w[2:]
        return job("step", {"track": track, "step": st, "values": {opt[0]: opt[1]} if len(opt) > 1 else {}}, command, start, status, runtime, pid)
    out = [step("oracle load-data", "2026-12-15T05:28:00", "RUNNING", "2:14:08", 48211), step("vsam load-data", "2026-12-15T06:00:00", "RUNNING", "1:41:55", 48230),
           job("promote", {"from": "bronze", "to": "silver"}, "promote --from bronze --to silver", "2026-12-15T07:24:00", "RUNNING", "0:18:20", 51877), job("models", {"op": "run"}, "models run", "2026-12-15T07:30:00", "FINISHED", "0:06:02"),
           step("vsam load-data", "2026-12-14T21:00:00", "ERRORED", "0:41:10")]
    old = []
    runs = [("oracle extract", 1, 0), ("oracle inventory", 2, 0), ("oracle gate", 3, 1), ("oracle gen-ddl", 3, 0), ("oracle apply-ddl", 2, 1), ("oracle load-obj", 1, 1), ("oracle load-data", 4, 1), ("vsam extract", 1, 0), ("vsam inventory", 1, 0), ("vsam type-gate", 4, 2), ("vsam gen-ddl", 1, 0),
            ("vsam apply-ddl", 1, 0), ("migrate --layer bronze", 1, 0), ("migrate --layer silver", 1, 0), ("layers init-manifests", 1, 0), ("layers scan-models", 2, 0), ("layers schema-obj --layer silver", 2, 1), ("oracle load-data --dry-run", 2, 0)]
    for i, (cmd, n, bad) in enumerate(runs):                  # older runs: the last ones of a step are the good ones
        old += [step(cmd, f"2026-12-{8 + k:02d}T{8 + i // 2:02d}:{10 + 30 * (i % 2)}:00", "ERRORED" if k < bad else "FINISHED", f"0:{3 + i:02d}:{10 + k:02d}") for k in range(n)]
    new = []
    for x in STATE.get("demo_jobs", []):                       # what was started in this demo
        age = time.time() - x["start"]
        sec, stop = int(min(age, DEMO_JOB_S)), x["name"] in STATE.get("demo_stopped", ())
        new.append({"name": x["name"], "pid": 52000, "alive": age < DEMO_JOB_S and not stop, "status": "STOPPED" if stop else "RUNNING" if age < DEMO_JOB_S else "FINISHED", "runtime": f"0:00:{sec:02d}",
                    "started_at": (datetime(1970, 1, 1) + timedelta(seconds=int(x["start"]) + IST)).isoformat(), "log_file": x["name"] + ".log", "command": x["command"]})
    for j in out:
        if j["alive"] and j["name"] in STATE.get("demo_stopped", ()):
            j.update(alive=False, status="STOPPED")
    return new + out + sorted(old, key=lambda j: j["started_at"], reverse=True)


def _demo_workers():
    """The busy workers of the two loads that run in the demo; they move on while the page is open."""
    alive = {j["command"].split()[2] for j in demo_jobs() if j["alive"] and j["pid"] != 52000 and "load-data" in j["command"]}
    T, at, out = _demo_tables(), time.time() % 600, []
    for no, k, part, mb, done, total, sec in ((1, ("bss01001", "brokeraccountdetail"), 2, 6120, 22, 60, 8040), (2, T[1], 4, 2210, 6, 9, 3482), (3, T[4], 1, 1240, 2, 5, 1900), (5, T[18], 1, 240, None, None, 41), (1, T[3], 0, 131, None, None, 6), (2, T[13], 0, 95, None, None, 3)):
        track, stuck = _demo_catalog()[k], (no, done) == (3, 2)
        if track not in alive:
            continue
        uri = _demo_uri(k, "2026-12-15", part)
        done = done if done is None or stuck else min(total - 1, done + int(at // 60))
        read = min(97, 30 + (no * 17 + int(at)) % 70) if done is None else min(100, round(100 * (done + .4) / total))
        out.append({"track": track.upper(), "worker": no, "pid": 48211 if track == "oracle" else 48230, "file": uri.rsplit("/", 1)[1], "files": [uri], "table": ".".join(k), "mb": mb, "seconds": sec + int(at), "rows": (done or 0) * 5_000_000 if no == 2 and done else (done or 0) * 3_400_000,
                    "staging": "none" if (no, track) == (5, "oracle") else "cluster" if mb >= 256 else "temp", "staging_why": "fast bulk: direct COPY into a table without keys" if (no, track) == (5, "oracle") else f"cluster because {mb:,} MB >= 256 MB" if mb >= 256 else "temp",
                    "mode": "one" if total is None else "delta" if no == 2 else "insert" if total == 60 else "chunks", "done": done, "total": total, "exact": no == 2, "skipped": 7 if (no, total) == (1, 60) else 0, "read": read, "read_end": False, "pct": round(100 * done / total) if total else read, "idle": 1500 if stuck else 0})
    return sorted(out, key=lambda w: (w["track"], w["worker"]))


def demo_monitor():
    J, F = {j["command"].split()[2]: j for j in demo_jobs()[:12][::-1] if j["pid"] and j["pid"] != 52000}, _demo_layer_facts()
    big = sorted((k for k in _demo_catalog() if "bronze" in _demo_has(k) and k not in _DEMO_FAILED), key=_demo_size, reverse=True)[:10]

    def track(name, share, status_pct, total, speed, runtime, eta):
        rows = sum(_demo_size(k) for k, tr in _demo_catalog().items() if tr == name)
        gb = rows * 150 / 1e9
        return {"pct": status_pct, "done": round(total * share), "total": total, "status": "RUNNING", "rows_loaded": int(rows * share), "speed": speed, "runtime": runtime, "daemon": J[name]["name"] if name in J else "", "pid": 48211 if name == "oracle" else 48230, "alive": True,
                "gb_loaded": round(gb * share, 1), "gb_planned": round(gb, 1), "eta": eta}
    copy_t, copy_r, copy_gb = F["gold"][0], F["gold"][2], F["gold"][2] * 240 / 1e9
    return {"oracle": track("oracle", .78, 78, 1482, 128400, "2h 14m", "31m 20s"), "vsam": track("vsam", .91, 91, 600, 143900, "1h 41m", "9m 10s"),
            "copy": {"from": "gold", "to": next((n for n, _, _, src in _demo_extra() if not src), "diamond"), "step": 3, "text": "copying the rows", "pct": 64, "tables": round(copy_t * .64), "tables_total": copy_t, "rows": int(copy_r * .64),
                     "gb": round(copy_gb * .64, 1), "gb_total": round(copy_gb, 1), "speed": 212000, "runtime": "2h 21m", "eta": "1h 19m"},
            "now": _demo_now().isoformat(timespec="seconds"), "workers": _demo_workers(),
            "top": [{"track": _demo_catalog()[k].upper(), "table": ".".join(k), "uri": _demo_uri(k, "2026-12-15", 1), "rows": n, "dur": _dur(n / r), "rate": r} for i, k in enumerate(big) for n, r in [(_demo_size(k), 90_000 + 11_000 * i)]]}


def demo_promote_matrix():
    seqs, n = [str(x) for x in range(8, 2, -1)], len(_demo_tables())
    cell = lambda s, h: {"status": "ok", "at": f"2026-12-1{s} {h}", "tables": n if s != "8" else 10, "error": None}      # noqa: E731
    cells = {"silver": {s: cell(s, "07:03") for s in seqs[1:]}, "gold": {s: cell(s, "07:21") for s in seqs[2:] if s != "5"}, "diamond": {s: cell(s, "07:40") for s in seqs[2:] if s != "5"}}
    cells["silver"]["8"] = {"status": "running", "at": "07:24", "tables": 6, "error": None}
    cells["gold"]["5"] = {"status": "failed", "at": "2026-12-15 07:20", "tables": 3, "error": "canceling statement due to lock timeout on bss01104.dailyaccountentry"}
    cells.update({n: dict(cells["diamond"]) if src else {"error": NOT_FILLED} for n, _, _, src in _demo_extra()})
    return {"layers": list(layer_names()[1:]), "seqs": seqs, "cells": cells}


def demo_promote_flow():
    _, regs, _ = _demo_deltas()
    wait = {f"{a}>{b}": sum(max(0, n - regs[b].get(k, n)) for k, n in regs[a].items()) for a, b in zip(LAYERS, LAYERS[1:])}
    n, gold = len(regs["silver"]), len(regs["gold"])
    return {"layers": [x for x in demo_layers() if not x.get("extra")], "waiting": wait, "running": ["bronze>silver"], "models": {"total": 11, "ok": 9},
            "fe": {"waiting": 2, "total": 17}, "note": "All layers have data: SWEEP promotes only the deltas.", "new_tables": [".".join(k) for k in _DEMO_NEW],
            "last": {"title": "finished, 2 stages failed", "cls": "err", "running": False, "when": "chain until diamond · 2026-12-14 06:30 to 07:58",
                     "rows": [["ok", "Bronze load (Oracle)", "finished", ""], ["ok", "Bronze load (VSAM)", "finished", ""],
                              ["err", "Bronze to silver", f"{n - 1} table(s) applied, 1 failed: bss01104.dailyaccountentry", "The deltas stay open and the next run tries them again. All other tables moved on."],
                              ["warn", "FE files in silver", "17 file(s), 402 statement(s) ok or skipped, 3 failed in FE8, FE14", "See FE Files for the errors and the solutions. Everything else moves on."],
                              ["err", "Data models", "9 ok, 1 failed: DM04, 1 skipped: DM06", "The next run starts them again. The other models are not affected."], ["ok", "Silver to gold", f"{gold - 1} table(s) applied", ""],
                              ["warn", "Gold to diamond", f"{gold - 1} table(s) applied, extra rows in bcs.broker", "Added in the target, for example by an FE file. No row is missing."]]}}


def demo_purge_overview(refresh=False):
    by, regs, _ = _demo_deltas()
    out = []
    for i, n in enumerate(LAYERS[:3]):
        keep = [(k, x["seq"]) for k, l in by.items() for x in l if x["seq"] <= regs[n].get(k, 0) and x["purged"] != "true"]
        need = sum(any(k in regs[ly] and regs[ly][k] < s for ly in LAYERS[i + 1:]) for k, s in keep)
        new = sum(s >= 6 for _, s in keep) - need
        out.append({"name": n, "later": list(LAYERS[i + 1:]), "tables": len({k for k, _ in keep}), "saved": len(keep), "ready": len(keep) - need - new, "needed": need, "new": new})
    return {"days": 2, "behind": [], "unchecked": [], "layers": out}


def demo_tables(refresh=False):
    if "tables" not in _DEMO_MEMO:
        by, regs, _ = _demo_deltas()
        rej, out = _demo_reject_map(), []
        for k, track in _demo_catalog().items():
            st = "MODEL" if track == "model_output" else "FAILED" if k in _DEMO_FAILED else "" if k in _DEMO_NEVER_LOADED else "SUCCESS"
            n = regs["bronze"].get(k)
            out.append({"schema": k[0], "table": k[1], "track": track, "status": st, "at": "" if st in ("", "MODEL") else "2026-12-15 07:55:00" if st == "FAILED" else "2026-12-15 06:41:00" if k in _DEMO_NEW else by[k][-1]["applied_at"] if k in by else "2026-12-08 06:30:00", "rows": _demo_size(k),
                        "rejects": k in rej, "lag": bool(n) and any(k in regs[ly] and regs[ly][k] < n for ly in LAYERS[1:]), "has": list(_demo_has(k)), "fresh": k in _DEMO_NEW, "nokey": k[1].startswith(("err", "tmp_", "stg_blkfund"))})
        _DEMO_MEMO["tables"] = {"tables": out, "errors": {}}
    return _DEMO_MEMO["tables"]


def _demo_table(name, table=None):
    """One table of the Table Explorer, by schema and table or 'schema.table'."""
    k = (name, table) if table is not None else tuple(str(name).partition(".")[::2])
    if "by" not in _DEMO_MEMO:
        _DEMO_MEMO["by"] = {(x["schema"], x["table"]): x for x in demo_tables()["tables"]}
    return _DEMO_MEMO["by"].get(k)


def demo_rejects_of(p):
    k = (p.get("schema", ""), p.get("table", ""))
    x = _demo_reject_map().get(k, [])
    return {"track": _demo_catalog().get(k, ""), "total": sum(n for _, n, _ in x), "reasons": [{"reason": a, "rows": n, "detail": d, "again": a not in _DEMO_NEVER} for a, n, d in x]}


def demo_table_page(p):
    s, t, layer = p.get("schema", ""), p.get("table", ""), p.get("layer") or "bronze"
    x, k = _demo_table(s, t), (s, t)
    if not x:
        return {"error": "bad table name"}
    by, regs, _ = _demo_deltas()
    lay = [(n, False) for n in LAYERS] + [(n, True) for n, _, _, src in _demo_extra() if src]
    seq = {n: (regs[n] or {}).get(k, 0 if x["status"] in ("", "MODEL") or n not in x["has"] + ["bronze"] and not e else 1) for n, e in lay}
    layers = []
    for i, (n, e) in enumerate(lay):
        there = n in x["has"] or e and "diamond" in x["has"]
        layers.append({"name": n, "extra": e, "expected": there or x["fresh"], "there": there, "rows": x["rows"], "size": (x["rows"] or 0) * 240, "parts": 12 if t in _DEMO_PARTS else 0, "seq": seq[n] if there else 0,
                       "behind": None if not i or x["status"] in ("MODEL", "") or not (there or x["fresh"]) else max(0, seq["bronze"] - (seq[n] if there else 0))})

    def H(i, st, n, u, same, rj, at, sec, msg=""):
        up = LAYERS[max(0, LAYERS.index(layer) - 1)] if layer in LAYERS else "gold"
        return {"id": i, "track": x["track"], "source": "s3" if layer == "bronze" else "promote", "status": st, "message": msg, "at": at, "sec": sec, "uri": _demo_uri(k, at[:10], int(i == 1)) if layer == "bronze" else f"promote://{up}/{s}.{t}#{'full' if i == 1 else i}",
                "rows_read": n + u + same + rj, "rows_inserted": n, "rows_updated": u, "rows_unchanged": same, "rows_rejected": rj, "rows_duplicates": 0}
    hist, rj = [], sum(n for _, n, _ in _demo_reject_map().get(k, ())) if layer == "bronze" else 0
    if x["status"] == "FAILED" and layer == "bronze":
        hist.append(H(9, "FAILED", 0, 0, 0, 0, "2026-12-15 07:55:00", 141, _DEMO_FAILED[k].format(n=x["rows"], m=x["rows"] - 2)))
    mine = [d for d in by.get(k, []) if d["seq"] <= seq.get(layer, 0)]
    for j, d in enumerate(reversed(mine)):
        hist.append(H(d["seq"], "SUCCESS", d["rows_inserted"], d["rows_updated"], 0, rj if not j else 0, d["applied_at"], max(3, d["rows_total"] // 120_000)))
    if not mine and x["status"] == "SUCCESS" and (layer in x["has"] or layer not in LAYERS and "diamond" in x["has"]):
        hist.append(H(1, "SUCCESS", x["rows"], 0, 0, 0, x["at"], max(3, x["rows"] // 120_000)))
    for h in hist:
        h["total"] = len(hist)
    cols = _demo_columns(k)
    n = x["rows"] or 0
    year = round(n * .93)
    parts = [("p2024", "2024-01-01", "2025-01-01", year)] + [(f"p2025_{i:02d}", f"2025-{i:02d}-01", f"2025-{i + 1:02d}-01", (n - year) // 11) for i in range(1, 12)] if t in _DEMO_PARTS and layer in x["has"] else []
    src = {"bigint": "NUMBER(18)", "integer": "NUMBER(9)", "date": "DATE", "numeric(18,2)": "NUMBER(18,2)"}
    of = lambda c, ty: ("PIC X(" + re.sub(r"\D", "", ty) + ")") if x["track"] == "vsam" else "" if x["track"] == "model_output" or c in AUD else src.get(ty) or ty.replace("character varying", "VARCHAR2").replace("character(", "CHAR(")      # noqa: E731
    AUD = ("createdby", "createddate", "modifiedby", "modifieddate")
    return {"schema": s, "table": t, "layer": layer, "track": x["track"], "layers": layers, "history": hist, "rejects": {"total": rj}, "partitions": {"key": "RANGE (tradedate)" if parts else "", "rows": [{"name": a, "from": b, "to": c, "rows": n_, "size": n_ * 240 or 8192} for a, b, c, n_ in parts]},
            "columns": [{"name": n, "type": ty, "nullable": null, "default": {"status": "'A'", "createdby": "CURRENT_USER", "createddate": "now()"}.get(n, ""), "source": of(n, ty), "added": n in AUD and x["track"] == "oracle"} for n, ty, null in cols], "pk": [cols[0][0]], "insert_only": _insert_only(s, t, x["track"])}


def demo_reset_check(p):
    k = tuple(str(p.get("table", "")).partition(".")[::2])
    x = _demo_table(*k)
    if not x:
        return {"error": "bad table name"}
    s, t = k
    n, rj = max(1, max((r or {}).get(k, 0) for r in _demo_deltas()[1].values())), sum(n for _, n, _ in _demo_reject_map().get(k, ()))
    rem = {"bronze": {"load_history": n + 1, "load_rejects": rj, "delta_registry": n}, "silver": {"delta_registry": n, "promote_log": n}, "gold": {"delta_registry": n, "promote_log": n}, "diamond": {"delta_registry": n, "promote_log": n}}
    kids = {("bss01104", "investoraccount"): ["bss01104.investoraccountdetail"], ("bss01104", "dailyaccountentry"): ["bss01104.dailyaccountentry_a"]}
    return {"table": f"{s}.{t}", "layers": [{"name": n, "lock": n == "diamond", "there": n in x["has"], "filled": True, "rows": x["rows"] or 0, "removed": {a: v for a, v in rem[n].items() if v}, "linked": []} for n in LAYERS],
            "linked": kids.get(k, []), "problem": f"{s}.{t} is written by a data model, not by a load: run the model again (python3 sweep.py models run --full)" if x["status"] == "MODEL" else "",
            "insert_only": False, "files": n + 1, "bytes": (x["rows"] or 0) * 150, "busy": []}


def demo_table_detail(layer, schema, table):
    p = demo_table_page({"schema": schema, "table": table, "layer": layer})
    if "error" in p:
        return p
    return {"history": [{a: h[a] for a in ("id", "track", "source", "uri", "status", "rows_read", "rows_inserted", "rows_updated", "rows_rejected", "message")} | {"at": h["at"][11:16]} for h in p["history"][:20]], "rejects": [],
            "columns": [{"name": c["name"], "type": c["type"], "nullable": "YES" if c["nullable"] else "NO"} for c in p["columns"]]}


def demo_fe():
    T = _DEMO_FE
    counts = {1: 499, 2: 120, 3: 642, 5: 210, 6: 27, 7: 7, 8: 118, 9: 72, 12: 15, 14: 270}
    bad = {8: [["108 to 111", 'syntax error at or near "ALTER"', "A semicolon is missing before ALTER in line 109."], ["315 to 329", 'syntax error at or near "JOF"', "A quote is not closed. Check line 319: `in ('JOO','JOA)`"]],
           14: [["39 to 40", 'column "modifiedby" of relation "sweeprole" contains null values', "Rows without a value exist. Fill them first: `UPDATE bcs.sweeprole SET modifiedby = ... WHERE modifiedby IS NULL;` or add a default value."],
                ["135", 'column "createdby" of relation "sweeprolepage" contains null values', "Rows without a value exist. Fill them first: `UPDATE bcs.sweeprolepage SET createdby = ... WHERE createdby IS NULL;` or add a default value."]]}
    files, info, stat = [], {}, {}
    for no, t in T.items():
        n = f"FE{no}_{t}.sql"
        st = ("PARTLY",) * 3 if no in bad else ("CHANGED", "APPLIED", "APPLIED") if no == 12 else ("APPLIED", "APPLIED", "PENDING") if no in (10, 11) else ("APPLIED", "PENDING", "PENDING") if no in (13, 15) else ("PENDING",) * 3 if no > 15 else ("APPLIED",) * 3
        files.append({"file": n, **dict(zip(LAYERS[1:], st)), **{x: st[2] if src else "error" for x, _, _, src in _demo_extra()}})
        info[n] = {ly: {"at": f"2026-12-1{3 + i} 22:1{i}:00", "by": "sweep", "sec": 2, "message": ""} for i, (ly, x) in enumerate(zip(LAYERS[1:], st)) if x != "PENDING"}
        if st[0] != "PENDING":
            stat[n] = {ly: [counts.get(no, 9) - len(bad.get(no, [])), 3 if no == 6 else 0, len(bad.get(no, []))] for ly, x in zip(LAYERS[1:], st) if x != "PENDING"}
    name = lambda no: f"FE{no}_{T[no]}.sql"      # noqa: E731
    return {"layers": list(layer_names()[1:]), "files": files, "info": info, "errors": {x: NOT_FILLED for x, _, _, src in _demo_extra() if not src}, "data": [name(k) for k in (2, 5, 8, 9, 14, 17)], "only": {}, "notes": {},
            "stat": stat, "fresh": {name(12): {"silver": 1}}, "failed": {name(k): {ly: [list(b) for b in v] for ly in LAYERS[1:]} for k, v in bad.items()}}


def demo_fe_sql(name):
    if name.startswith("FE8_"):
        body = [f"update bss0{1104 + k % 2}.investoraccountdetail set status = 'J' where investoraccountdetailid = {4100 + k};" for k in range(340)]
        body[107:111] = ["comment on table bcs.reportoptiontype is 'Reports per broker'", "ALTER TABLE bcs.reportoptiontype", "    ADD CONSTRAINT uq_reportoptiontype_accountno_branchid", "        UNIQUE (accountno, branchid);"]
        body[314:329] = ["select h.accountno, h.status", "  from bss01105.investoraccount h", " where h.branchid = 8", "   and h.accountno is not null", "   and h.status in ('JOO','JOA)", *[f"   and h.accountno <> {k}" for k in range(9)], "   and h.status <> 'JOF';"]
        return {"file": name, "sql": "\n".join(body) + "\n", "cut": False}
    return {"file": name, "sql": "-- demo\nALTER TABLE bcs.broker\n  ADD COLUMN region varchar(8),\n  ALTER COLUMN name TYPE varchar(120);\n", "cut": False}


def demo_fe_changes(name):
    f = next((x for x in demo_fe()["files"] if x["file"] == name), {})
    has = [ly for ly in LAYERS[1:] if f.get(ly) in ("APPLIED", "PARTLY", "CHANGED")]
    rows = [("added", "column", "bcs.broker.region"), ("changed", "column", "bcs.broker.name"), ("added", "index", "bcs.broker.ix_broker_region")]
    return {"layers": list(LAYERS[1:]), "rows": [{"action": a, "kind": k, "object": o, "layers": has} for a, k, o in rows] if has else [], "cut": False}


def demo_models():
    rows = [{"file": n + ".py", "name": n.lower(), "inputs": i, "outputs": o, "depends_on": d.lower().split(), "source": "header", "warnings": [], "hints": [],
             "last": {"status": s, "mode": "" if s == "RUNNING" else "delta", "at": "" if s == "RUNNING" else f"2026-12-15 04:{10 + 6 * min(k, 3) if s != 'SKIPPED' else 29}:00",
                      "message": {"FAILED": "exit code 1: duplicate key value violates unique constraint on bcs.waterfall_program_bank", "SKIPPED": "dependency dm04_waterfall_program_bank failed"}.get(s, "")}} for k, (n, d, i, o, s) in enumerate(_demo_model_list())]
    return {"models": rows, "problem": "", "runs_error": None, "notes": ["3 FE files wait in silver: FE12, FE16, FE17. A model that needs their columns may fail.", "1 table waits for its delta from bronze: bss01104.stg_mxsopt_wrk_v"]}


def demo_settings():
    base = STATE.get("demo_layers") or [
        {"name": n, "database": f"demo_{n}", "lock_timeout": "30s", "statement_timeout": "0", "objects": "apply", "upstream": u} for n, u in zip(LAYERS, (None, *LAYERS))]
    main = next(ly for ly in base if ly["name"] == "diamond")
    base = [ly for ly in base if not ly.get("extra")] + [{**main, "name": n, "database": d, "upstream": "gold", **{k: v for k, v in next((x for x in base if x["name"] == n), {}).items() if k not in ("name", "database", "upstream")},
                                                          "extra": True} for n, _, d, _ in _demo_extra()]
    return {"layers": [dict(ly) for ly in base], "file": "settings/sweep_layers.json", "mtime": str(STATE.get("demo_layers_mtime", 1))}


def demo_validation():
    """Bronze is not complete yet, silver is, gold has one table that differs, diamond was never validated."""
    oracle, vsam = (sum(1 for k, t in _demo_catalog().items() if t == x and k not in _DEMO_NEVER_LOADED) for x in ("oracle", "vsam"))
    names = {r["name"]: r["id"] for r in _demo_file_rows()}

    def c(k, label, have, want, state="ok", o=None, v=None):
        t = {"oracle": {"have": have - (v or 0), "want": want - (v or 0), "open": want - have}, "vsam": {"have": v, "want": v, "open": 0}} if v else {}
        return {"k": k, "label": label, "have": have, "want": want, "open": want - have if want is not None else o or 0, "state": state, "tracks": t}

    def n(k, label, x, state="ok"):
        return {"k": k, "label": label, "have": None, "want": None, "open": x, "state": state, "tracks": {}}
    keys = [k for k, t in _demo_catalog().items() if t == "oracle" and k[1] in ("brokeraccountdetail", "cashflow")][:8]
    big, rep = ("bss01104", "dailyaccountentry"), lambda x: {"report": x, "file": names.get(x, "")}
    F = _demo_layer_facts()
    up = lambda ly, prev, bad=0: [c("rows", f"Tables with the rows of {prev}", F[ly][0] - bad, F[ly][0], "err" if bad else "ok"), c("columns", "Columns and types", F[ly][0] * 11, F[ly][0] * 11), c("partitions", "Partitions", 96, 96), n("ledger", "Tables that differ from the load history", 0),      # noqa: E731
                                  n("objects", "Views, sequences and functions that are missing", 0)]
    bronze = [c("files", "Files loaded", 1156 + 546, 1482 + 600, "warn", v=0), c("rows", "Tables with the right row count", oracle - 1, oracle, "err"), n("ledger", "Tables that differ from the load history", 0), c("schemas", "Schemas", 21, 21), c("tables", "Tables", oracle + vsam, oracle + vsam, v=vsam),
              c("columns", "Columns and types", oracle * 11 + vsam * 6, oracle * 11 + vsam * 6, v=vsam * 6), c("keys", "Keys and checks", 2453, 2461, "warn"), c("indexes", "Indexes", 1129, 1129), c("sequences", "Sequences", 58, 58), c("views", "Views", 47, 47), c("triggers", "Triggers", 160, 160),
              n("partitions", "Partitions that differ", 0), n("objects", "Views, sequences and functions that are missing", 0)]
    bronze[0]["tracks"] = {"oracle": {"have": 1156, "want": 1482, "open": 326}, "vsam": {"have": 546, "want": 600, "open": 54}}
    rows = [{"k": "rows", "table": ".".join(big), "name": big[1], "text": "expected 8,840,277 rows, found 8,840,275", "track": "oracle"}] + [{"k": "keys", "table": ".".join(k), "name": f"pk_{k[1]}", "text": "missing: PRIMARY KEY", "track": "oracle"} for k in keys]
    done = lambda ly, at, checks, rows_, x, **kw: {"layer": ly, "at": at, "exact": False, "checks": checks, "rows": rows_, "listed": len(rows_), "parts": {}, "open": sum(1 for y in checks if y["state"] != "ok"),      # noqa: E731
                                                   "state": max((y["state"] for y in checks), key=("ok", "warn", "err").index), **rep(x), **kw}
    layers = {"bronze": done("bronze", "2026-12-15 10:41:00", bronze, rows, "", parts={"oracle": {"at": "2026-12-15 10:41:00", "exact": False, **rep("demo_bronze_oracle_08_validate_report_20261215_104102.xlsx")}, "vsam": {"at": "2026-12-15 10:40:00", "exact": False, **rep("demo_bronze_vsam_08_validate_report_20261215_104011.xlsx")}}),
              "silver": done("silver", "2026-12-15 10:52:00", up("silver", "bronze"), [], "demo_silver_validate_silver_20261215_105200.xlsx"),
              "gold": done("gold", "2026-12-14 23:10:00", up("gold", "silver", 1), [{"k": "rows", "table": ".".join(big), "name": "", "text": "8,840,275 rows in silver, 8,839,102 in gold", "track": ""}], "demo_gold_validate_gold_20261214_231000.xlsx"), "diamond": None,
              **{x: None for x, _, _, _ in _demo_extra()}}
    bs, r = F["silver"][0] - len(_demo_outputs()), F["gold"]
    size = _demo_size(("bcs", "broker"))
    total = sum(_demo_size(k) for k in _demo_catalog() if {"bronze", "silver"} <= set(_demo_has(k)))
    pairs = [{"from": "bronze", "to": "silver", "result": {"from": "bronze", "to": "silver", "at": "2026-12-15 10:58:00", "exact": False, "tables": bs, "equal": bs - 1, "source": total, "target": total + 1, "bad": 0, "warn": 1, "state": "warn", "listed": 1, **rep("demo_silver_layers_reconcile_bronze_to_silver_20261215_105802.xlsx"),
                                                               "rows": [{"table": "bcs.broker", "source": size, "target": size + 1, "state": "warn", "text": "1 more row(s) in silver, e.g. added by an FE file; no sampled key of bronze is missing"}]}},
             {"from": "silver", "to": "gold", "result": {"from": "silver", "to": "gold", "at": "2026-12-15 11:02:00", "exact": False, "tables": r[0], "equal": r[0], "source": r[2], "target": r[2], "bad": 0, "warn": 0, "state": "ok", "listed": 0, "rows": [], **rep("demo_gold_layers_reconcile_silver_to_gold_20261215_110230.xlsx")}},
             {"from": "gold", "to": "diamond", "result": None}, *({"from": "gold", "to": x, "result": None} for x, _, _, _ in _demo_extra())]
    return {"layers": layers, "pairs": pairs}


def demo_step_run(track, step):
    if step not in FLAG_SPEC["steps"].get(track, ()):
        raise HttpError(400, "unknown step")
    key = f"{track} {step}"
    j = next((x for x in _newest_first(demo_jobs()) for dry, marks in [_job_marks(x, track, "bronze")] if not dry and step in marks), None)
    if j is None:
        return {}
    state = _job_state(j)
    rnd = random.Random(key)
    nums = [[v, f"{0 if v == 'Failed' and state != 'failed' else 8 if v == 'Failed' else rnd.randint(20, 9000):,}"] for v in _RUN_NUMBERS.get(key, {}).values()]
    if key == "oracle load-obj":
        nums = [["Created", "3,012"], ["Already there", "0"], ["Failed", "8"], ["Total", "3,020"]]
    why = {"oracle load-obj": "pk_brokeraccountdetail on bss01001.brokeraccountdetail: could not create unique index, the table has rows with the same key"}.get(key, "count mismatch: rows read and rows accounted for differ; rolled back")
    f = next(({k: r[k] for k in ("id", "name", "track", "kind", "size")} for r in _demo_file_rows() if f"{track}_0{FLAG_SPEC['steps'][track].index(step) + 1}_" in r["name"] and r["kind"] == "sheet"), None)
    return {"state": state, "job": j["name"], "started_at": j["started_at"], "ended_at": "", "runtime": j["runtime"], "numbers": [] if state == "running" or j["pid"] == 52000 else nums, "why": why if state == "failed" else "", "report": None if state == "running" else f}


# =====================================================================================================================
# HTTP server (standard library)
# =====================================================================================================================
STATE = {"demo": False, "auth": True, "port": 8000, "tls": False, "cert": None}
MAX_BODY = 64 * 1024
CSV_BODY = 64 << 20               # the changed rows of a table, or the text, of a file of at most EDIT_MAX bytes
UI_DIR = ROOT / "settings"                     # certificate, key, users and logs of the UI, and the settings file; not in git
CERT_FILE, KEY_FILE = UI_DIR / "sweep_certificate.pem", UI_DIR / "sweep_key.pem"
AUDIT = UI_DIR / "logs" / "ui_audit.jsonl"


class HttpError(Exception):
    def __init__(self, status, detail):
        super().__init__(detail)
        self.status, self.detail = status, detail


def audit(who, event, **kw):
    try:
        AUDIT.parent.mkdir(parents=True, exist_ok=True)
        with open(AUDIT, "a", encoding="utf-8") as f:
            f.write(json.dumps({"ts": datetime.now().isoformat(timespec="seconds"), "client": str(who), "user": getattr(who, "user", ""), "event": event, **kw}) + "\n")
    except OSError:
        pass


def _read(name, *a, **k):
    if STATE["demo"]:
        return globals()["demo_" + name](*a, **k)
    return _safe(globals()[name], *a, **k)


def _qlayer(q):
    layer = q.get("layer", "bronze")
    if layer not in layer_names():
        raise HttpError(400, "bad layer")
    return layer


def api_get(path, q, who):
    data = _api_get(path, q, who)
    if not isinstance(data, (dict, list)) or STATE["demo"] or path.startswith(("/api/explorer/", "/api/objects")) or path in ("/api/spec", "/api/me", "/api/users", "/api/https", "/api/env", "/api/names", "/api/logs", "/api/file", "/api/files", "/api/sheet", "/api/csv", "/api/text", "/api/lineage", "/api/columns"):
        return data
    return ist_times(data, _server_offset() if path in ("/api/jobs", "/api/monitor", "/api/steps", "/api/step_run", "/api/validation") else _db_offset())


def _api_get(path, q, who):
    one = lambda k, d="": q.get(k, d)  # noqa: E731
    if path == "/api/rejects/rows":
        return _read("reject_rows", q, who)
    if path == "/api/spec":
        return spec_view()
    if path == "/api/users":
        return users_view()
    if path == "/api/https":
        return _read("https_info")
    if path == "/api/me":
        return {**me(who), "confirm_phrase": CONFIRM_PHRASE}
    if path == "/api/explorer/tree":
        return explorer_tree()
    if path == "/api/explorer/list":
        return explorer_list(q)
    if path == "/api/explorer/trash":
        return {"items": _x_trash()}
    if path in ("/api/file", "/api/sheet", "/api/csv") and q.get("id", "").startswith("x-"):
        return _safe({"/api/file": file_view, "/api/sheet": sheet_view, "/api/csv": csv_view}[path], q)
    if path == "/api/text":
        return _safe(text_view, q)
    simple = {"/api/databases": "databases", "/api/overview": "overview", "/api/jobs": "jobs", "/api/monitor": "monitor", "/api/promote/matrix": "promote_matrix", "/api/promote/flow": "promote_flow",
              "/api/fe": "fe", "/api/models": "models", "/api/validation": "validation", "/api/settings": "settings"}
    if path in simple:
        return _read(simple[path])
    if path == "/api/purge":
        return _read("purge_overview", one("refresh") == "1")
    if path == "/api/steps":
        return _read("steps_status", one("track"), one("layer"))
    if path == "/api/step_run":
        return _read("step_run", one("track"), one("step"))
    if path == "/api/stop_info":
        return _safe(stop_info, q)
    if path == "/api/tables":
        return _read("tables", one("refresh") == "1")
    for route, fn in (("/api/tables/page", "table_page"), ("/api/rejects", "rejects_of"), ("/api/reset_check", "reset_check")):
        if path == route:
            return _read(fn, q)
    if path == "/api/tables/detail":
        return _read("table_detail", _qlayer(q), one("schema"), one("table"))
    if path == "/api/env":
        try:
            return env_view()
        except ValueError as e:
            raise HttpError(400, str(e))
    if path == "/api/logs":
        return _read("log_range", q)
    if path == "/api/files":
        return _read("files_list", q)
    if path == "/api/file":
        return _read("file_view", q)
    if path == "/api/sheet":
        return _read("sheet_view", q)
    if path == "/api/csv":
        return _read("csv_view", q)
    if path == "/api/lineage":
        return _read("lineage")
    if path == "/api/columns":
        return _read("columns_info", _qlayer(q), one("tables"))
    if path == "/api/names":
        return _read("names", one("refresh") == "1")
    if path == "/api/datasets":
        return _read("datasets_meta")
    for route, fn in (("/api/data", "data_page"), ("/api/loadtime", "loadtime"), ("/api/overview_tables", "overview_tables"), ("/api/count", "table_count"),
                      ("/api/deltas/board", "deltas_board"), ("/api/deltas/overview", "deltas_overview"), ("/api/deltas/days", "deltas_days"), ("/api/deltas/one", "delta_one"), ("/api/rejects/board", "rejects_board")):
        if path == route:
            return _read(fn, q)
    for route, fn in (("/api/objects", "objects_page"), ("/api/objects/summary", "objects_summary"), ("/api/objects/sql", "object_sql"), ("/api/objects/board", "objects_board"),
                      ("/api/objects/map", "objects_map"), ("/api/objects/tables", "objects_tables"), ("/api/objects/tree", "objects_tree"), ("/api/objects/schema", "objects_schema"),
                      ("/api/objects/table", "objects_table")):
        if path == route:
            return _read(fn, q)
    if path == "/api/scripts":
        return _read("scripts")
    if path == "/api/fe/sql":
        return _read("fe_sql", one("name"))
    if path == "/api/fe/changes":
        return _read("fe_changes", one("name"))
    return None


def api_post(path, body, who):
    if path == "/api/users":
        return users_change(body, who)
    run = {"/api/explorer/check": lambda b, w: explorer_check(b), "/api/explorer/zip": explorer_zip, "/api/explorer/delete": explorer_delete,
           "/api/explorer/restore": explorer_restore, "/api/explorer/purge": explorer_purge, "/api/explorer/csv": csv_save, "/api/explorer/sheet": sheet_save, "/api/explorer/model_check": lambda b, w: model_check(b)}.get(path)
    if run:
        return run(body, who)
    if path == "/api/counters/reset":
        return reset_counters(who)
    if path == "/api/preflight":
        audit(who, "preflight")
        return demo_check() if STATE["demo"] else run_check()
    if path == "/api/layers_check":
        audit(who, "layers check")
        return demo_layers_check() if STATE["demo"] else run_layers_check()
    if path in ("/api/env/save", "/api/layers/save"):
        try:
            return layers_save(body, who) if path == "/api/layers/save" else env_save(body.get("mtime", ""), body.get("changes"), who)
        except PermissionError as e:
            raise HttpError(409, str(e))
        except (ValueError, OSError) as e:
            raise HttpError(400, str(e))
    if path in ("/api/databases/add", "/api/databases/remove", "/api/copy_check"):
        try:
            return {"/api/databases/add": database_add, "/api/databases/remove": database_remove, "/api/copy_check": copy_check}[path](body, who)
        except PermissionError as e:
            raise HttpError(409, str(e))
        except (LayerError, RuntimeError, ValueError, OSError) as e:
            raise HttpError(400, str(e))
    if path == "/api/action":
        try:
            after, live, mutating, label = build(body.get("kind"), body.get("params"))
        except ActionError as e:
            raise HttpError(400, str(e))
        if live and mutating and body.get("confirm") != CONFIRM_PHRASE:
            into = after[after.index("--to") + 1] if "--to" in after else after[after.index("--layer") + 1] if after[0] == "fe-ddl" else "diamond"
            raise HttpError(412, f"type {CONFIRM_PHRASE!r} to confirm {'changing' if after[0] == 'fe-ddl' else 'promoting'} data {'in' if after[0] == 'fe-ddl' else 'into'} {into}")
        if after[:2] == ["layers", "reset-table"] and mutating:
            names_ = after[after.index("--tables") + 1]
            table = names_.split(",")[0]                          # the table that was chosen; the tables linked to it are listed in the window
            if str(body.get("confirm") or "").strip().lower() != table.lower():
                raise HttpError(412, f"type {table!r} to confirm emptying this table")
            busy = [] if STATE["demo"] else busy_jobs()
            if busy:
                raise HttpError(409, "a job that writes tables is running (" + ", ".join(busy[:3]) + "): wait until it has finished")
            if "," in names_ and not STATE["demo"]:
                import engine.pipeline.sweep_reset as rs
                extra = set(names_.split(",")[1:]) - {x for ly in after[after.index("--layers") + 1].split(",") for x in _reset_links(rs, ly, table)}
                if extra:
                    raise HttpError(400, f"{', '.join(sorted(extra))} is not linked to {table}: open the window again")
            TAB_CACHE.clear()
        if body.get("kind") == "copy":
            to = after[after.index("--to") + 1]
            if "--replace" in after:
                database = next(ly["database"] for ly in demo_settings()["layers"] if ly["name"] == to) if STATE["demo"] else _find_layer(to).database
                if str(body.get("confirm") or "").strip() != database:
                    raise HttpError(412, f"type {database!r} to confirm replacing everything in this database")
            _layers_changed()
            if STATE["demo"]:
                STATE.setdefault("demo_copied", {})[to] = after[after.index("--from") + 1]
        audit(who, "run", action=label, argv=after, app=live, dry=not mutating)
        shown = shlex.join(["python3", "sweep.py"] + after)
        job = job_name(body.get("kind"), body.get("params"), after)
        if STATE["demo"]:
            _demo_add_job(job, shown)
            return {"started": True, "demo": True, "job": job, "command": shown}
        from engine.monitor.sweep_jobs import start_background_job
        track = "vsam" if "vsam" in after[0] else ("oracle" if "oracle" in after[0] else None)
        start_background_job(job, argv(after), track=track)
        return {"started": True, "job": job, "command": shown}
    if path == "/api/stop":
        try:
            after = stop_args(body.get("name"), bool(body.get("kill_db")))
        except ActionError as e:
            raise HttpError(400, str(e))
        audit(who, "stop", argv=after)
        if STATE["demo"]:
            STATE.setdefault("demo_stopped", set()).update([body["name"]] if body.get("name") else [j["name"] for j in demo_jobs() if j["alive"]])
            return {"stopped": True, "demo": True}
        from engine.monitor.sweep_jobs import stop_jobs
        return {"stopped": stop_jobs(body.get("name") or None, bool(body.get("kill_db")))}
    return None


# =====================================================================================================================
# Users, login and groups. settings/ui_users.json (mode 600, ignored by git, not in the package) holds salted password hashes; sessions live in memory,
# so a restart logs everybody out. The file is read again whenever it changes, so --add-admin works while the UI runs.
# =====================================================================================================================
USERS_FILE = UI_DIR / "ui_users.json"
GROUPS = {"admin": "Admin", "viewer": "Viewer"}          # the role names people see; the user file and the API keep the field name "group"
HASH_ROUNDS = 600_000
IDLE_SECONDS, SESSION_SECONDS, SESSIONS_PER_USER = 30 * 60, 12 * 3600, 10
MAX_FAILS, MAX_FAILS_IP, LOCK_SECONDS = 5, 30, 15 * 60
MIN_PASSWORD = 12
_USER_NAME = re.compile(r"^[a-z0-9][a-z0-9._@-]{1,63}$")
SESSIONS, SESSION_LOCK = {}, threading.Lock()
FAILS, FAIL_LOCK = {}, threading.Lock()
USERS_LOCK, HASH_SLOTS = threading.RLock(), threading.BoundedSemaphore(4)
_USERS_CACHE = {"key": None, "users": {}}
_DEMO_USERS = {}


class Who(str):
    """The client address (what the audit log always had) plus the logged-in user."""
    user, role, must_change = "", "", False


def _who(ip, user="", role="", must_change=False):
    w = Who(ip)
    w.user, w.role, w.must_change = user, role, must_change
    return w


def me(who):
    return {"user": who.user, "role": who.role, "group": GROUPS.get(who.role, ""), "must_change": who.must_change, "demo": STATE["demo"], "auth": STATE["auth"], "layers": list(layer_names()),
            "min_password": MIN_PASSWORD, **({"cert_days": cert_days()} if who.role == "admin" else {})}


# ---------------------------------------------------------------- https certificate (Settings > SECURITY): dates, names, paths; the key itself is never read out
CERT_WARN_DAYS, CERT_RED_DAYS = 30, 7


def _cert_details(path):
    """Names and dates of the first certificate in a PEM file. The standard library has only this (undocumented) reader; openssl is the fallback for the end date."""
    try:
        d = ssl._ssl._test_decode_cert(str(path))
    except AttributeError:
        r = subprocess.run(["openssl", "x509", "-in", str(path), "-noout", "-enddate"], capture_output=True, text=True, timeout=10, stdin=subprocess.DEVNULL)
        if r.returncode:
            raise ValueError("not a readable certificate")
        return {"until": ssl.cert_time_to_seconds(r.stdout.strip().split("=", 1)[1]), "since": None, "subject": "", "issuer": "", "names": [], "self_signed": None}
    name = lambda parts: ", ".join(v for rdn in parts for k, v in rdn if k in ("commonName", "organizationName"))      # noqa: E731
    return {"until": ssl.cert_time_to_seconds(d["notAfter"]), "since": ssl.cert_time_to_seconds(d["notBefore"]), "subject": name(d.get("subject", ())), "issuer": name(d.get("issuer", ())),
            "names": [v for _, v in d.get("subjectAltName", ())], "self_signed": d.get("subject") == d.get("issuer")}


def _files_sum(*paths):
    return hashlib.sha256(b"".join(hashlib.sha256(Path(p).read_bytes()).digest() for p in paths)).hexdigest()


def _cert_loaded(cert, key):
    """What the running server uses; kept, because the files can be replaced while it runs."""
    try:
        details = _cert_details(cert)
    except (OSError, ValueError, KeyError, subprocess.SubprocessError) as e:         # https still works, only the page has no dates
        sys.stderr.write(f"certificate details not readable: {e!r}\n")
        details = None
    return {"cert": str(cert), "key": str(key or cert), "details": details, "sum": _files_sum(cert, key or cert)}


def cert_days():
    """Whole days until the certificate in use expires (negative = expired); None without https."""
    if STATE["demo"]:
        return demo_https_info()["days"]
    c = STATE["cert"]
    return math.floor((c["details"]["until"] - time.time()) / 86400) if c and c["details"] else None


def _key_match(cert, key):
    """'yes', 'no', or why it cannot be tested."""
    try:
        ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER).load_cert_chain(cert, key, password=lambda: "")
        return "yes"
    except ssl.SSLError as e:
        return "no" if "MISMATCH" in str(e).upper() else "not readable (damaged, or it has a passphrase)"
    except (OSError, ValueError):
        return "not readable"


def https_info():
    base = {"on": bool(STATE["cert"]), "port": STATE["port"], "warn": CERT_WARN_DAYS, "red": CERT_RED_DAYS, "days": cert_days()}
    c = STATE["cert"]
    if not c:
        return base
    out = {**base, **(c["details"] or {}), "cert": c["cert"], "key": c["key"], "changed": False, "problem": "", "new_until": None}
    try:
        out["mode"] = oct(os.stat(c["key"]).st_mode & 0o777)[2:]
        out["key_private"] = not os.stat(c["key"]).st_mode & 0o077
        out["match"] = _key_match(c["cert"], c["key"])
        out["changed"] = _files_sum(c["cert"], c["key"]) != c["sum"]
        if out["changed"]:
            out["new_until"] = _cert_details(c["cert"])["until"]
    except FileNotFoundError as e:
        out["problem"] = f"{e.filename} is missing: the UI keeps running, but it cannot start with https again"
    except (OSError, ValueError, KeyError, subprocess.SubprocessError):
        out["problem"] = "the certificate files cannot be read now: check them before you restart the UI"
    return out


def demo_https_info():
    now = time.time()
    return {"on": True, "port": STATE["port"], "warn": CERT_WARN_DAYS, "red": CERT_RED_DAYS, "days": 312, "until": now + 312.4 * 86400, "since": now - 52.6 * 86400, "subject": "sweep.example.com",
            "issuer": "Example Company CA", "names": ["sweep.example.com", "10.0.0.15"], "self_signed": False, "cert": "/opt/sweep/settings/sweep_certificate.pem", "key": "/opt/sweep/settings/sweep_key.pem", "changed": False,
            "problem": "", "new_until": None, "mode": "600", "key_private": True, "match": "yes"}


def _hash(password, salt, rounds):
    with HASH_SLOTS:                       # a flood of logins cannot take every CPU
        return hashlib.pbkdf2_hmac("sha256", password.encode("utf-8"), bytes.fromhex(salt), rounds).hex()


def _password_entry(password, must_change):
    salt = secrets.token_hex(16)
    return {"salt": salt, "rounds": HASH_ROUNDS, "hash": _hash(password, salt, HASH_ROUNDS), "must_change": bool(must_change), "epoch": secrets.token_hex(8)}


def _password_ok(u, password):
    """Same work for an unknown user, so the answer time does not tell which names exist."""
    e = u or {"salt": "00" * 16, "rounds": HASH_ROUNDS, "hash": "0" * 64}
    return hmac.compare_digest(_hash(password, e["salt"], e["rounds"]), e["hash"]) and u is not None


def _check_new_password(name, password):
    if not isinstance(password, str) or not MIN_PASSWORD <= len(password) <= 200:
        raise ValueError(f"the password needs {MIN_PASSWORD} to 200 characters")
    if name in password.lower() or len(set(password)) < 5:
        raise ValueError("choose a password that is harder to guess (not the username, not a repeated character)")


def _demo_users():
    if not _DEMO_USERS:
        now = time.time()
        for n, g, off, last in (("admin", "admin", False, 300), ("dba.lead", "admin", False, 7200), ("client.one", "viewer", False, 86000), ("client.two", "viewer", False, None), ("former.team", "viewer", True, 2600000)):
            _DEMO_USERS[n] = {"group": g, "disabled": off, "created": now - 3000000, "last_login": now - last if last else None, "must_change": last is None}
    return _DEMO_USERS


def _check_users(users):
    if not all(isinstance(u, dict) and u.get("group") in GROUPS and u.get("hash") and u.get("salt") and u.get("epoch") for u in users.values()):
        raise ValueError(f"{USERS_FILE} is damaged")


def load_users():
    """{name: entry}. No file = no users yet. A damaged file is an error (nobody gets in, nothing is overwritten)."""
    if not STATE["auth"]:
        return _demo_users()
    with USERS_LOCK:
        try:
            st = USERS_FILE.stat()
        except FileNotFoundError:
            _USERS_CACHE.update(key=None, users={})
            return {}
        key = (str(USERS_FILE), st.st_mtime_ns, st.st_size, st.st_ino)
        if key != _USERS_CACHE["key"]:
            users = json.loads(USERS_FILE.read_text(encoding="utf-8"))["users"]
            _check_users(users)
            _USERS_CACHE.update(key=key, users=users)
        return _USERS_CACHE["users"]


@contextlib.contextmanager
def edit_users():
    """Read, change and atomically write the users under a lock (also against another process, e.g. --add-admin)."""
    with USERS_LOCK:
        if not STATE["auth"]:
            yield _demo_users()
            return
        USERS_FILE.parent.mkdir(parents=True, exist_ok=True)
        with open(USERS_FILE.with_suffix(".lock"), "w", encoding="utf-8") as lock:
            try:
                import fcntl
                fcntl.flock(lock, fcntl.LOCK_EX)
            except ImportError:            # not on Windows (demo machines)
                pass
            users = json.loads(json.dumps(load_users()))
            yield users
            tmp = USERS_FILE.with_name(f"{USERS_FILE.name}.{os.getpid()}.tmp")
            fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
            try:
                with os.fdopen(fd, "w", encoding="utf-8") as f:
                    json.dump({"version": 1, "users": users}, f, indent=1)
                    f.flush()
                    os.fsync(f.fileno())
                os.replace(tmp, USERS_FILE)
            finally:
                tmp.unlink(missing_ok=True)


def users_view():
    try:
        users = load_users()
    except (OSError, ValueError, KeyError, TypeError, AttributeError):
        raise HttpError(500, "the user file cannot be read; see the UI output on the server")
    return {"users": [{"name": n, "group": u["group"], "disabled": bool(u.get("disabled")), "must_change": bool(u.get("must_change")), "created": u.get("created"),
                       "last_login": u.get("last_login")} for n, u in sorted(users.items())], "groups": GROUPS, "min_password": MIN_PASSWORD}


def users_change(body, who):
    """Admins only: add, group, reset (password), disable, enable, delete. The last active admin always stays."""
    op, name, group, password = body.get("op"), str(body.get("name") or "").strip().lower(), body.get("group"), body.get("password")
    if op not in ("add", "group", "reset", "disable", "enable", "delete"):
        raise HttpError(400, "unknown operation")
    if not _USER_NAME.match(name):
        raise HttpError(400, "username: 2 to 64 of a-z 0-9 . _ @ - (starts with a letter or digit)")
    if op in ("add", "group") and group not in GROUPS:
        raise HttpError(400, "role: admin or viewer")
    entry = {}
    if op in ("add", "reset"):
        try:
            _check_new_password(name, password)
        except ValueError as e:
            raise HttpError(400, str(e))
        entry = _password_entry(password, True) if STATE["auth"] else {"must_change": True}
    with edit_users() as users:
        if (name in users) == (op == "add"):
            raise HttpError(409 if op == "add" else 404, "this username already exists" if op == "add" else "no such user")
        if op == "add":
            users[name] = {"group": group, "disabled": False, "created": time.time(), "last_login": None, **entry}
        elif op == "delete":
            del users[name]
        elif op == "group":
            users[name]["group"] = group
        elif op == "reset":
            users[name].update(entry)
        else:
            users[name]["disabled"] = op == "disable"
        if not any(u["group"] == "admin" and not u.get("disabled") for u in users.values()):
            if not STATE["auth"]:
                _DEMO_USERS.clear()        # the demo list is changed in place: start again
            raise HttpError(409, "this is the last active admin: add another one first")
    if op in ("disable", "delete", "group", "reset"):
        drop_sessions(name)
    if op in ("reset", "enable"):
        with FAIL_LOCK:
            for k in [k for k in FAILS if k.startswith(f"user:{name}:")]:
                del FAILS[k]
    audit(who, "user " + op, target=name, **({"group": group} if op in ("add", "group") else {}))
    return {"ok": True}


def add_admin(name):
    """--add-admin NAME: the first admin, or a way back in (an existing user gets a new password, the admin group and is enabled)."""
    name = name.strip().lower()
    if not _USER_NAME.match(name):
        print("username: 2 to 64 of a-z 0-9 . _ @ - (starts with a letter or digit)")
        return 1
    p = getpass.getpass(f"Password for {name} (at least {MIN_PASSWORD} characters): ")
    if p != getpass.getpass("Repeat the password: "):
        print("The passwords are not the same. Nothing was changed.")
        return 1
    try:
        _check_new_password(name, p)
        with edit_users() as users:
            old = users.get(name, {})
            users[name] = {"created": time.time(), "last_login": None, **old, "group": "admin", "disabled": False, **_password_entry(p, False)}
    except (OSError, ValueError, KeyError, TypeError, AttributeError) as e:
        print(f"Nothing was changed: {e}")
        return 1
    audit(_who("terminal"), "user add-admin", target=name)
    print(f"{'Updated' if old else 'Created'} admin {name}. Users are stored in {USERS_FILE}")
    return 0


def _blocked(keys, now):
    """Seconds until the next try, 0 = free."""
    wait = 0
    for k, limit in keys:
        n, since = FAILS.get(k, (0, now))
        if n >= limit and now - since < LOCK_SECONDS:
            wait = max(wait, int(LOCK_SECONDS - (now - since)) + 1)
    return wait


def check_password(name, password, who):
    """The user entry when the password is right; counts the try BEFORE the slow hash, so parallel guesses do not get more tries."""
    users = load_users()
    u = users.get(name)
    # the key holds the password's epoch: a new password (also from --add-admin in a terminal) starts without a lock
    now, keys = time.time(), ((f"user:{name[:64]}:{u['epoch'] if u else ''}", MAX_FAILS), ("ip:" + str(who), MAX_FAILS_IP))
    with FAIL_LOCK:
        for k in [k for k, (_, since) in FAILS.items() if now - since >= LOCK_SECONDS]:
            del FAILS[k]
        wait = _blocked(keys, now)
        if not wait:
            for k, _ in keys:
                n = FAILS.get(k, (0, now))[0]
                FAILS[k] = (n + 1, now)
    known = name if u else "(unknown)"       # people type passwords into the name field: never log what is not a username
    if wait:
        audit(who, "login locked", target=known)
        raise HttpError(429, f"Too many wrong passwords. Try again in {max(1, round(wait / 60))} minute(s).")
    if not _password_ok(u, password) or u.get("disabled"):
        audit(who, "login failed", target=known)
        raise HttpError(401, "Wrong username or password.")
    with FAIL_LOCK:
        FAILS.pop(keys[0][0], None)
        n, since = FAILS.get(keys[1][0], (0, now))
        if n > 1:
            FAILS[keys[1][0]] = (n - 1, since)
        else:
            FAILS.pop(keys[1][0], None)
    return u


def new_session(name, u):
    token, now = secrets.token_urlsafe(32), time.time()
    with SESSION_LOCK:
        for k in [k for k, x in SESSIONS.items() if now - x["last"] > IDLE_SECONDS or now - x["start"] > SESSION_SECONDS]:
            del SESSIONS[k]
        mine = sorted((k for k, x in SESSIONS.items() if x["user"] == name), key=lambda k: SESSIONS[k]["last"])
        for k in mine[:max(0, len(mine) - SESSIONS_PER_USER + 1)]:
            del SESSIONS[k]
        SESSIONS[hashlib.sha256(token.encode()).hexdigest()] = {"user": name, "epoch": u["epoch"], "start": now, "last": now}
    return token


def drop_sessions(name):
    with SESSION_LOCK:
        for k in [k for k, x in SESSIONS.items() if x["user"] == name]:
            del SESSIONS[k]


def session_user(token, active):
    """(name, entry) of a valid session or None. Only a request marked `active` (the person used mouse or keyboard) restarts the idle time."""
    if not token:
        return None
    key, now = hashlib.sha256(token.encode()).hexdigest(), time.time()
    with SESSION_LOCK:
        x = SESSIONS.get(key)
        if not x:
            return None
        if now - x["last"] > IDLE_SECONDS or now - x["start"] > SESSION_SECONDS:
            del SESSIONS[key]
            return None
        name, epoch = x["user"], x["epoch"]
    u = load_users().get(name)
    if not u or u.get("disabled") or u["epoch"] != epoch:
        with SESSION_LOCK:
            SESSIONS.pop(key, None)
        return None
    if active:
        x["last"] = now
    return name, u


# ---------------------------------------------------------------- what Viewers may read: this list and nothing else (a new route stays closed until it is added here)
NA = "not available right now"


def _v_err(text):
    """What a Viewer reads instead of an error text (it can name hosts, files or values)."""
    return NOT_SET_UP if NOT_SET_UP in str(text) else NA
_VIEWER_REPORT = re.compile(r"^(?:.*_)?(?:(?:oracle|vsam)_08_validate_report|layers_reconcile_[a-z_]+|validate_(?:bronze|silver|gold|app|diamond))_[0-9_]+\.xlsx$", re.I)
_pick = lambda d, *keys: {k: d.get(k) for k in keys if k in d}      # noqa: E731


def _v_overview(q, who):
    d = api_get("/api/overview", {}, who)
    lay = [{**_pick(x, "name", "tables", "schemas", "rows", "extra", "empty", "unfinished", "copied_at"), "last_promote": _pick(x["last_promote"], "status", "at") if x.get("last_promote") else None, **({"error": _v_err(x["error"])} if x.get("error") else {})} for x in d["layers"]]
    k = d.get("kpi") or {}
    return {"layers": lay, "jobs": [_pick(j, "name", "started_at", "runtime", "status") for j in d["jobs"]], "failed": [{"t": f["t"], "m": ""} for f in d["failed"]],
            "kpi": {"error": _v_err(k["error"])} if k.get("error") else _pick(k, "ok_tables", "failed_tables", "manifest_tables", "rows", "rejected", "bytes")}


def _v_monitor(q, who):
    d = api_get("/api/monitor", {}, who)
    tr = lambda x: {"error": NA} if x.get("error") else _pick(x, "pct", "done", "total", "status", "rows_loaded", "speed", "runtime", "alive", "gb_loaded", "gb_planned", "eta")      # noqa: E731
    return {"oracle": tr(d["oracle"]), "vsam": tr(d["vsam"]), "top": [_pick(x, "track", "table", "rows", "dur", "rate") for x in d["top"]] if isinstance(d["top"], list) else [],
            "now": d["now"], "workers": [], "copy": d.get("copy")}


def _v_objects(q, who):
    p = _pick(q, "type", "schema", "table", "track", "missing", "q", "sort", "dir", "page", "size", "refresh")
    d = _read("objects_page", p, viewer=True)
    return {**d, "errors": {k: NA for k in d["errors"]}}


def _v_objects_board(q, who):
    d = _read("objects_board", _pick(q, "type", "refresh"))
    return {**d, "errors": {k: NA for k in d["errors"]}}


def _v_objects_of(name, *keys):
    def f(q, who):
        d = _read(name, _pick(q, *keys), viewer=True)
        return {**d, "errors": {k: NA for k in d["errors"]}} if "errors" in d else d
    return f


def _v_objects_tree(q, who):
    d = _read("objects_tree", _pick(q, "refresh"))
    return {**d, "errors": {k: NA for k in d["errors"]}}


def _v_objects_summary(q, who):
    d = _read("objects_summary", _pick(q, "refresh"))
    return {**d, "errors": {k: NA for k in d["errors"]}}


def _v_scripts(q, who):
    d = _read("scripts")
    return {k: {"error": NA} if "error" in d[k] else d[k] for k in ("fe", "models")}


def _v_overview_tables(q, who):
    d = api_get("/api/overview_tables", {}, who)
    return {"layers": d["layers"], "tables": d["tables"], "errors": {k: NA for k in d.get("errors") or {}}, "note": "Row counts are estimates from the database statistics."}


def _v_loadtime(q, who):
    p = _pick(q, "layer", "by", "f_track", "from", "to", "sort", "dir", "page", "size")
    if p.get("by", "table") not in ("table", "schema"):                 # by file would list the S3 paths
        raise HttpError(403, "not available for the Viewer role")
    if q.get("q"):                                                      # the normal search also looks into paths and messages
        p["f_name"] = q["q"]
    return api_get("/api/loadtime", p, who)


def _v_datasets(q, who):
    m = api_get("/api/datasets", {}, who)["datasets"]["load_log"]
    return {"datasets": {"load_log": {**_pick(m, "title", "date"), "cols": [], "filters": [f for f in m["filters"] if f["k"] == "track"]}}, "ctl": []}


def _v_models(q, who):
    d = api_get("/api/models", {}, who)
    return {"models": [{**_pick(m, "file", "name", "inputs", "outputs", "depends_on"), "last": _pick(m["last"], "status", "at", "mode") if m.get("last") else None} for m in d["models"]],
            "problem": "", "active": bool(d.get("active")), "runs_error": NA if d.get("runs_error") else None}


def _v_lineage(q, who):
    return {**_pick(api_get("/api/lineage", {}, who), "models", "missing"), "problems": []}


def viewer_report(fid):
    """Is this file id a validate / reconcile report? (type gate and load reports can contain values of the data files)"""
    if STATE["demo"]:
        return any(f["id"] == fid and f["group"] == "report" and _VIEWER_REPORT.match(f["name"]) for f in _demo_file_rows())
    p = file_path(fid) if str(fid).startswith("rep-") else None
    return p is not None and bool(_VIEWER_REPORT.match(p.name)) and bool(_VIEWER_REPORT.match(str(fid).replace("\\", "/").split(":", 1)[1].split("/")[-1]))


def _v_files(q, who):
    rows = [r for r in (_demo_file_rows() if STATE["demo"] else _scan_files()) if r["group"] == "report" and _VIEWER_REPORT.match(r["name"].split("/")[-1])]
    return _files_filter(rows, {**_pick(q, "track", "q", "page", "size"), "group": "report"})


def _v_sheet(q, who):
    if not viewer_report(q.get("id", "")):
        raise HttpError(403, "not available for the Viewer role")
    return api_get("/api/sheet", q, who)


VIEWER_GET = {"/api/me": lambda q, who: me(who), "/api/overview": _v_overview, "/api/objects": _v_objects, "/api/objects/summary": _v_objects_summary, "/api/objects/board": _v_objects_board, "/api/objects/map": _v_objects_of("objects_map", "table"),
              "/api/objects/tables": lambda q, who: _read("objects_tables", _pick(q, "q")), "/api/objects/tree": _v_objects_tree,
              "/api/objects/schema": _v_objects_of("objects_schema", "schema"), "/api/objects/table": _v_objects_of("objects_table", "table"), "/api/scripts": _v_scripts,
              "/api/monitor": _v_monitor, "/api/overview_tables": _v_overview_tables, "/api/loadtime": _v_loadtime,
              "/api/datasets": _v_datasets, "/api/models": _v_models, "/api/lineage": _v_lineage, "/api/files": _v_files, "/api/sheet": _v_sheet}


def viewer_get(path, q, who):
    fn = VIEWER_GET.get(path)
    if fn is None:
        raise HttpError(403, "not available for the Viewer role")
    try:
        d = fn(q, who)
    except (KeyError, TypeError) as e:     # the page could not be read (it returned an error instead of its data)
        sys.stderr.write(f"viewer {path}: {e!r}\n")
        return {"error": NA}
    return {**d, "error": _v_err(d["error"])} if d.get("error") else d                 # error texts can name hosts, files or values


# The Capgemini logo (login page, sidebar) and its spade alone (collapsed sidebar), as PNG with a transparent background: no image files to copy.
LOGO_PNG = base64.b64decode("""
iVBORw0KGgoAAAANSUhEUgAAAeAAAABwCAMAAADxG1NQAAAAwFBMVEUSr+EQqNoRq9wOsN4AlacUwvkAP78ASJEAf8gAf8QAzMwAAAAAca4AbqwRq9sAfLoAVaoAf38AAP8Aca4AbasAca4A//8Aa6wAcK4Aca0Aca4AcK4Af/8AbqwAbqsA
bqwAbqwAbqsAqqoStOYAZ5kBqv0AZswAXZsKk8gRq9sRq9sPqdQAv78Rq9sRqdgRq9oRq9sAP38GhLwAltEKvfcAVVUSr+AIjMQRruESruATsN8SsOEAAH8AWn8AeJ0OjcYAK4CnAAAAQHRSTlNVotImBv8EBw7/BQD++/4HAwIB0C6vARJv
L0+QAq5Ojc1vA/0HBAUI+a3PEgSUM09yBPoFCgP//Gex/zECBw0JXRs3WQAAHEhJREFUeNrtXedi47ayVpJ7bgNpFIqdkihZtreX7Kae9v5vddFnAIJq9k2ctfhjixpJfDPfVAwX5Hp808fiugR/waPasacBWHBG1cEZv67q8zk0GFQ8FmBO
B/xfyq4r+zwOSpZl91kCxB8BsNgpAaFt1zTNtulaql7cXRf3eeBbZFnRSEh2/EKAhYKybcoMjqLv9oRctfh54JvnEpJ+KSGuLgFYwkibwgCbm0Nj3OyvCP/Z5ncgnQQlA4j52QBXjDANb57loMEa5GL9ghEWXDwD9SVNZmExENdHaHWRUt+u
yDC2gHGWNS/VEA/K4/yTgwnOSF1iaNS/FK3yMwCm5jfyAFZ0bAh9ifgqq0Xro4R4MhtcGB11seYpWu0OXdYi6aLlmJf9Xwbt7UtkaSYjE3n75fJJEOaXkMFQReoL+qcui58GMMUykiOuz0FiWjK8OH4mW3v/rXgSHf5veiYZCGN9k5ZT8fSs
JV5E+G4DLLO+W9Katj1+dfXiAGakdQuwegIV/od0YYv+LDKQ6LVlEl6LVFnPmM7FIXwb/x1JUPDjy5dG0py4288lfz0OYTE8rNwynqooMjaq+4k3FPH0mvDqCMAYXyUUikYYF6Ia9uShgHdWL8yT5qQGXeke6WQysjG5hWzc81PPr+Oag4cE
p0/SNAJ4R9YY3wbns6XvBT+VvzA/WjO0u/nmcQCDsOTZaUkFpvkzy48hnCua3h0AeFAYAr5SUnmg3Rs4x/JlWeEBAFZM+Cj6olKLHNtvT5AVwcg/Z5yrqRIXy+kvLuCXaIF+Zk32oRxVLbzbvTQjTGGFa1I9DuDGA3xCSkGu87o4CV4jBFOE
F0DQG+Rfbcn95Fyjf797YUZ4p1DJ9QpuHinbGOCj5rxihPanwmsQXse/uYBIHn1uE+mv/kCJruyFafDAbGGtpMPjEtLc0X2uyEAcU9/ukO98EsIO4OF+RFxeMzEVPdDwl5fqqEhTmHLaYwsOyos2ZZzmiJrwZObqXIQtwHeeOeYCXRVD5daL
rslLPGi7J4/GV8bBtWGDIylfLs6wvpEdZhOARUWRB500/gjgF1lv2Pk/Hn90fXkskcXI5/58eA3CFBPsIjL9+gOplIgDWCej/8oteFw1EV7iCfMz7nrQrYqzfG8t7CFfzLVtXIBwwZCF1QALQnMAOB3Ka4BPsh3PPWtxfHkfLUNWftgMoTPK
6HDY/K4vUt8EBS8MeB1W4Cp1XXe6mHHcdjw5INRoDrusq5OxoDIn72zZ9H1HHxfNHpWhVp6kaS8sH4sB1wQuQXgLxmRhBGZMwx+cturKQtmOJ8CXK56krDpOpy7N4pKy6XBRN2/PVVgr+GJF9r25z+bMtdcXXCVTTTEZ70zt2PTT8Iv0v38M
vtqKigEBHKTijlrYWXxNl3y6k1Nh4IUKkGCHiUq1UUhdKNRR9h1Jqh36DR5fm7hfl/KrzqGpOC1NG6FKzbMUXRyjztlsZpDKcCcpaOorWiaqeff5c/kYeG09iCGAqZSY/IRqL9sJPuc54C75SXOaW3jhFqPtFIVJopw1U8ZlbXtcRSkSsqfO
SrtmY38u/AB1dXobuKNkTZ7ISVVV8ur10XbyDCmFlCfvG+QS86AkV9DZG5zjm2pfZo89UCFDASwEqgWuL4mBtBbRtuuabdfyhKbVXdOoZnz9VufvoJw3U3KdVYlbtwvl5g/pHohqmuyB9Si7kGCoKc1l2VjpLhnnRjjUWbzibaMMZ0q5xrkM
z2gdk8FdEHaP8mRq80GeppnJaQvGH4+vCYWEA5ijLKVKYpztfgyVcl38dcX5Hi6sTSrkSSvCet9trcwUSzMGsx0qeeQ80OhTywL/mqqnsFTiV4FZVXWw9lFzhkkcSSnZT1ZAEJYbSaEiVkgbzVjopXMRmc+pGC0NKy0rngxWngBfvFQLlMK4
sCVl57XILzPFnUtSj/7HICD9N2MFURGzSDoiNEjT5bZEHjmA0pFowuWM8jgOYHO7QcVTvRgIA6/qwvBFMck3V7aclKrwjeYNu26MrKILik2eSvrrm0naQnWNT3RYttMavDoWBB/2O7SC5rhXrxg4viVfAqU8WgBtpqYIU1Sbxlocru9u6m1q
hDn8TGcBLpWxr6OP9jgzxfjKZepWMa1ylSeYaWYpDMAFNbfaTlQpCjuALxOSrQk+e1IVVjaYj9gEnxcFMfIw7RYK74rDXa99dyJGeB87IjTsLZGUsNlum74M+Q6kPc+hBTQbGXJ4OvuJUUVcTSwNFEwJwzQWV8tcmCF/fLIAzn3RcA2x/MZi
pFcjn6uqS2OWPdKBRsv6L0vRTjzdPZ9lgsM2asOlJttFkQWzeTIpVdZCgdFMOSII31y7Tu63Ahd+h4UFOntxmRUDXPFqRB+OpJkH9nmMdMspVqrE5wBWxKEUeIpP+BVggynds4l8nAdqjjaSOXd5YYyCh/08C0wjn3GGS6vRItBvEBS4BYhH
VgrwVfurpPrV0/io9bj2LV2CNQZ4oD9mxDySaKm4w/Y5jz0j8FImCjCMAcBl0HTsNJWG9jyfsYY7zCIXwJv9+MurV69++dFqWalvYkEC6irPYugAX/V3Ua42/aqI4gmXKJMM5zv61sum8AsdsJhuS3PvyNCXmNR53S6D9Ri4j+06/cIym8gL
3FqJg30IrN0Hq8A+q7XZhffp2zBCwyngWmtVjKgnkq7F6C4AuJ4pyomARc7n5Fc3/vhFOwaaOhbYuTyzEohS4jpt0yztstDlLmaecP20Pj6AuCM/S+z2CPm9oWVuzG2JU+NdBlTHOK+hnLmOAdbOkXAMvbbNZznEhBP7HNIqCMcEYOdeq2+g
cKSha3+3IyVJgPtoradOwoXwquPH3HL0Isxjbc8AOKRSlbNQeqVythNBWAU74iROezbc+1a2gK1A3tQSCOa7INSrD37dq/3o2Zf6CDSSUvdb6iXvJ20ILKTzBQUb40QQDczBCtIEPI6fbImOCEjpr+V7wPlBEypQdKRMiA0uwPfm9xDgm1dW
ghbacFzS9av9EtxFbdOYLBncYUNNDWx70LnSLwElaxRCmv3r3O8c8VmYO6h/ORMnSJFFqgEAy8tz2rXk1TLqYvduSA6idRfYgyKtwdDlPCqGXvoLp3yg6fQMOFmRBtPLLbDEd3L8/koGq9aLHi/q2weXTzfkDszdwL6zIz1mAHbawQVF+TOX
pwa1Lh6GKmom8clo586g/iF4aQVF35V9SdKLvVr1Zu28ervGjsRyf+7xPuEXGScrBBh4gUJLxFIw0PooeHZh0kSDOSmyp8NXs7S62IVcWURP3cmJrB3q/5RR/t6zmdbAnvA0wDpRFDlf4LZKni0QszF3Kgedp1RryLAe7KYAO6VWUmBCNctR
I5hmIwk2H1XkQN4DYuglMs6hw996ipC3ZalwVHk81OJUsESiI9bgIGH8FPje3OgwcOGybWeWGiBw1A4GDexyHnrj2HvAVsBbf3feCvfmrtClONRdboA7IkdX7EwNqAY0qhTEB0mtqm2V3n5XmKELjj03Ms2XZHkc0XXe6lJvj/V3UVgWqD3z
AIcafDlD5zP43vyiLuRSgHFMjtrpnVKuwgopvnaoZnjgLeoSXxTK+Jo1SpQ44UCOIaw4L1Di2SqFN3fmEiT3CoFMc3GPGEb3e4Nu8xQD5WHFEkS3Q20x9jP3I4gvmyRuY4B3lyY58le/zyG80QAL4P7TnSzIjqj13E9eHnGYEbT0oUQvAz1U
dCW9lD71OW8CMXQFbIQTMcW5jRd4Lc3ymVVF16OlzayABJ/vPfQjT4d5cwCvSe3EZDQVJ88T4apynxWLvejiIoDzH+fgvblV4fwCG/dzAPbyNu5YHDBK1RBkBmB0Bp/Z03Ay8hPOA3WCRplgWBMfUaDkMDqJY0TwejaktlZW7R1DiSmFFzfc
qsTnAcgYG1u0ayesCINuq71cY3CRFAcJqQpXAHCFE8ZPYYAVwN/Jn43CpBMTHWBg8mCjUuVuMkN5/JCikRFDyJVSAfa4UwUVApCiW7V2yQKd++CRxwapysFb5d6rt8kodrgo4hOarfxnm8hTW6ZPJDFBt9fEm2C7IAxSMWMiaRKtNdQgziXo
AwB/bwFG1cLyNIDvgExHJNJIDHHfAEoEZcXnaZFG2Wxduke3OOKin5cPCyeiY8fkiA2a2MdSa7m2px8C+6K9NnN5akO2/Mq+iMw9QsoAyZK8uiY+lra3zsGy5CgxNgMwu8yJPkDQEuA3GuAgSj2t3s9Fncz5QOU3qB/g5BTO8vrwQ6nmOpz/
tMGOm6/UFlPJsAu+8/lur/uQvpAavEF1ea8tNu7X5VKT3HAqiS80SPV1M7y69vmxwou2T4/goIujM9CUU3PecXMKwFtUTTqp1oDdypCLm1QciUdcbAN58AD3a0gzTD7n1MSrAgpMrXnzNKtEg0dXqbArsLcORYFG5bopiCroF3gRfDbVh5hk
HbhxsZ+yxga9gCaExwJ8iKAlwK81wBwzUH5KJy+OgYMsDQVdw1SGUrlBlZsF/fbh7YFltwDgah2yioWNZL3XldWuLVJQLxibyqY5tAlFPlqvElD2Kpba4eri5rRw20cfAtwhzS6cG0cj04LFFSn9BOAn9bAUwO/JO22DcaH0lK2/HNnUgLIE
8Usa5jxxeoqnEggW4pX/PrSEUNzGYqIUj7k0nINOkOyLiWThSG7Thv0MosAAb4wJpqHft/TWvUPMEgCMOGLrZW4J6dT1NFmJNHXEpeWLnKzDCnxz+0kDjB30k+IkXoFKBYAJQlO/Ayog/3pIM3pu58QUcZ0ncOhcjyIqvCgTUTGC+ql4InOw
2jr7KJCzb+xgZaNgbXQPJ1Ww1x440erTaxsF309CDe87hGodhJKC0LNrSQc9LAXwBx0Hh6ms1XEN5shnCkwwyHrkJLWoxC7mq0wNIkMUjtBUk80IH9wPkPKErevgCPoSvNc/iAyVo1NjQCufQoGE54g7nQIL9pCD5bepMky8PrcGy4TSs2HR
OSgJPAVBSx/ri/zVRSSi+bG5AthaYNGMwqEyTFjBy4ECBB0u0hOBUpLXYC66oP2Fx6rDKrRmQCh3YZNsYAtBsgqyd/GVOSO8NbqQrI06rKppEUKJTjlprEX3531OgcxVHVZk+nN387+6OW6CJ33RKIM0u92vSDS9hEIYxPazg2WgdGRm8e0J
HbO45RAnvT1vIuNXqg7qfNIUjarVqIlm6Xzu3ifC9vrqfGoGsl9W1O3V5/l0+gFeuNL1z3bJ950bjToc475s7Os+hQLf3HxQUhXtbDjO0WH7+CqoqqF5YYh/cOEYm/g9+VfQMMCAeUERmMDbLtz3d+C/FF2B8N1NHHr8bceUgGJxX1k1K932
pTbUOp0hk5IQVzLiing71XCUy9p4g97NFN/F2bnKI/DKIOnO703C9F8fnKcaufNjkM/ogzkf/p17SOVCQCg9o9pTq52H6yNOJWd3U6C8EQ0UwdtfVNXaYQd9crWQ8FeFYtO0b4GrwEFfm6rf0khWP3GjBYrf/DXiKouAjCrkY/qZkCswWE9A
0Dc3b6vB7y7EBfmD6eghcPYCGywqmgeT1BiUFKap3J2ev+hp1j4KCLzh3ISzQYyEisQ88HwMx+9Bfzmvp7UZuDUUqyzN1QG1goet199Jbet0fvSURcV6ShJ9mOkq4gQSXqMxqi2vzwD4KEHLGOnO72wItZJWsypcMVaipETgRQemPOh8a3CY
M5gmN7T3SLW47CfWektqvUWpiPr1WKo8rkKsz2BbBE1pA2oWckGrxJXbU7obgWLxWAmQ2rqd+EtD1Es4LahPytbUeIzQTBq0xFfFuQT98zGCnu7w11qyn9+RXUZJJ18frYawKdD7ywJ2xrjeBjPhC2hNDNM4K1vqbadgYO2vmo9SRrMo8wVi
KQCkbaDIzmygVNbWojRCgnMNERg3gqQEax9H+INI5Z6WYZgQdYhENBxODDxHhQ1B3765uZ3D94t94E48o8O1nyTtr/DlXr/ujXO676OwxMVbu4BktQtCVWUQl37d+QQ2rUVX085t7eqDOFrtPmoL9AvBnFU+2H3AykkukeTiBmX37XEZUSuH
BLlKVNfGQrtUs85k8Lm4Rm2Mijphc+y7hnvTFMvtLtu5YlMct68/3N6m8f2320m9iLqMZ0Zamjv6Lyd/rQfTGcX7aF+cqtjziB1sLBKPCBphy1FQuvS7XOT6bqG+bx7aFUhITyC2U//qQZ82waj63bRHY5I7Vy5n7g2nveNaQDXDdLAgQchm
6+nofmrpRe7tf5s8vW2pOnHvmTPAP9+QFMK3MgL2RLKIecnkgxKzKgdXsVW3AVS6JPLSGbWty/K9MvCH7tEvmyWjcWUQDegN8r65f1xEiZqolGfblVm4JapTpF0JoR+i2ZawQyrII+N2vygLgvI7KNfUtxsnQXu0LaUmjO1V5VgbjdV8wzwu
ckmfwvF9Xo/TmOv03aM5REi3H8iH3yKIb2+//2inUQDAZECG0kQc1Q4JV6VGqzSZl2xG0RQK/Qn/LA+6BZndDyzY6KsUkIYjgqLAmwfX4XN6lc8+7EjdFOgtF0b7zWm0QZWu/wjcxyXaldaEmhd0irWR76RTEii3UqiTufRKi38pno+A9yS3
ZmaBFhdfk4yGgtJp+i2B7/j6FpJVhPz6/e3tzx7d2+8/vcVd+4tUeKtWjOvRVAMfmNmx0JWeM1UXNKSjs2a5hDc3wFx6J1GbxX0akf6iiT/JqpnOYcKUvWWDdgcihIumVU8P6Xpg3aKW1tiHJYF9jDZqR6pUowRb5nbpD6hLKWvWTeE6CHDA
Xca79ncgFqpU5mqWbTZtWDQbs44Gw2o/9WvQ2bd3d+Tt4rc3Clqpym+++/g2nLi4QFcSrGrRYX+/K+HxOktN1/HOXCuSFMWyfbuMtuAXpGojM7ONHY1NPJRhTR5wTwJob16EmzXzYJuwDslwo3WPC1x18Ny+oFly6j21xkPaRLhrVhDLOTkJ
6QAuTUo5ZJYid6fiR2bsKHy/BtHQ/76T3/v6w+Ljx48fvir+uAtIZOFlB7UOup3XTbdctu26L/Fd6WQUwgEeq2Rn2bbRLlx0rEjoKIbt7ZDQwXa4UyXbdTjQwcxvadE2iBw/5Any0jiyDqcOFOE+0ookNzIg/uYwsNXO/NHiyfC6TSfYhG6j
tdM1hE9Z5O5U4qcDU9BMzv79bZDP+FrdASXTu6hWtEhsyw23wUd/2T0InE5SRbkZoRdUB/IseMZlSWi0kXQyR0pw4sbw6KVXIr7nXXQiuzG8Liav23/YcTtoy+7I5iuV22gzYRm4cLUZpriL509o8cQNZ4k8fjy1w/A9pyNyd0Q4J0s7O3l6
i7fK2b+NM1bk61ANd5TepYbQLVK7Qb1SRPigcdMDSbj0Okjg1URStit/c2HnUXLETgV+cNH9Q0bf8kfXUWVIOVVMBR6pkdlGzlm0JW0b9rgFkf90x1Fwyyy5+UBb+Qo3U6XGPIY2RzGLGNCWF7U6IcKChWMxMEWVrfQb30de8+u3SmK/vkvP
3liQeYSnAoTy+WbiV3DpdgxtPAtM3gH0mS2x2SyTk/40tXb6ueNqVaWJrpsCU0mh4N2Z3h0Sj4DJ7ZPehrhFpg4rm7jRKta8wNxu/fcE24P58BOgONrKxlKTzR6KsOrN4jMUdRUPLmoKxGKZtQjqKZT/Jh/jwPf25ru/z1cPFvFYsfwQ/++D
jio7hMzav6KF8sLaSpxdbd9IuNKpHTuoRe8pTpc0fNJhTw282FPt1N69yhOambIGptnMAK3CtprJpJegFzbWvGqghTO0WPEr8c8eHD3JEgPoux4ux5MNMObHzIrYcprQTSXuFHyISzpk38TOlhrjV30hHxKpK+k9v//061ty7Mln6ZlIoBfr
YOim/PQelr7ofsKh5BKmFaoYEmQcpgmqEqGYr2qoGa5MlXN6bF2lZ6W0WuBABA8ztOrNsF+qGxTiiJMhX3A6kow76x49EbtCzyBrfrLi6Z5cOfc0KTdCzy6GdzXsSshTVInNuXokcWHXvuw7FXt/uZP6myww/Hz7t/dvk88LWcTk0BX4cbLI
eelpPDlUaVLXlyt5+pYE4OuJyWVZ6pnJ/wkbrkvpMqr5r0Wp3jjW/cUm8GbZfjJSVu0SV5ehrsOwejimuCK0KfvJeCjYHJ6aQMnJZ3n9ffd5OhONqXOVDYWZllKe9Yz+YbaJTX2gjO65UuMf5Yv75DoIUyuQoX27NCOGdl9kPPRprrhw+/EE
ijYX+5OVUcux1plNP0p8h12D4J4gvcxR7aY0QxmoSZ4d6e2Tkt9k8dNt68TXGD63mMzDFehP/PPUGrfkhPMK2HIiddE/3Ifm78e3UFQ88Utzcs5hADP/8vaLvKIPv93OwPvd23DmxDzA+nThFN+sKBVB7FIEIBhljKUeTzBQNpg3KqipqHKu
hmOgx/rrd+hJ8/O5QJ9KpbtBnS45rVpQljAGLtyde9SVvP7kkHl1y3wXzntm9MgNqe9Mxvhz/eLBHkfB+eD8ib+/TxcHJbwfyBy+U4ANxGLZNf1qZVivJuc9kWJqg7Jpr+XhQxgz7lyn3AvcE87iHzRxdn+BJ4wI8mHxKV37vb29ef0DsdNq
TgRYyVvMgY95XBDHu0TZiV/x0b55hHmXJbalPvbgR5j12RxD9fH2b6myoET3V6m6w+60MCm4+R2V5KtY77EPc8OdxScCPBhv3mfFCXEA5/snBFgNfmJ/iSfIVOTt4ntTT/DHjYyNFneT3POpAD+l/E03ex7znusCSgoyWq652xVfkJd5SOv9
7u+f3r9+80bi+ubN6/efPv7w1rg6R0zWHwAwSuatTnno4UD8tkDdUCu9Gl8yGJ9Sgf9KR/XO/H33w5d38NrdcYfkDwG4nQ6CPcCbaNunGo9DcQ9l+eIeiwmeVvXOpZur3buvtDrN2/xjAS5OUMAd8wVltRWJE7zVZPWXfqrek8AszuOwPwTg
dTSC4fCnN6i67Pqly3D24PV4XgD78vbxeeO4VOcfMw+TM5orwM8a4ONhLBdo/xlMBB39QDl+xezZUvQJiSi0aWzEu7xyPzifXTF7fgC36T3PyRCpnO7xh5kr+f/rU0OvAF8eB0MT4ZGHP9aJIcsukD51ytP1+GMBxnMP22MPvvbmei3QZm4X
Bq+uDP0sAa7RJMDdYYD7eJA7wTs6t1cn+hkCjMcoHUEInruAyxLw6vqqwc8QYInQmM08SibG1/d+NHgMU3243H89/mSA0dCjw9Ns0ZhgFPBSP0hpvEbBzxJgtI3gMER4tAJuflpdTfCzBhg9QmPcH/G38+k8bnj6zvLl1pKeNcDhc4eqE8Jg
TNEQJF0Z+rk6WWhY6MFAOJzza0F38w2vDP2cAe6y/JRyEAyWGt0jsO6hQb0W4grYswQY+UmrgwCjOQlrUqueP7/X5arAzxngSk2e03slxuqwICzR4EkNee/9s5pfFfi5Aiy5d9+f4glzGEea9Wq4QIHGXF6zWM8XYOU7q80STXe45M/Q02XD
wQebw1ns6/EnAxzvTptHGA//gB3QJbvq7/MGWO0jUIc4Jgd1avhHWVfXLPRzB/hULq+juRvKHO+vOY5vBWC199qO2XEMrTYnXfX3mwFYYdmioQxl83D1n78pgO2YnR7NZLji9G0BDGN2lELvrvmNbw5gPZRBz4bYXZ2rbxPg6/FEx/8BCRM6
AulUdyQAAAAASUVORK5CYII=
""")
ICON_PNG = base64.b64decode("""
iVBORw0KGgoAAAANSUhEUgAAAEAAAABACAYAAACqaXHeAAANnElEQVR42uWbaZBc1XXHf+fe91739GwtjRY0MjIikjASJeygSthsSaRw4iQ4bNM42I5ZgmSXSpaEndiFU2nNF5xKTIIgxAhswFAs1W0BNmDAIRlh
kyoSCzvBoMIYOwasxQhJzKKZ7nffvScferQhCUajkRjFp2q+zev3zv/8z3rPtYwHURW2XBDzp9Pg6aeV32op90Soym+HsgvLEQDXfncSK9ctY9nDnfuwwtBVsUf7E947pLvUUhVPuRzRd/rtxLkrSGsvgalQc/dx
a+lnDSAQVqvQjYLo8Q+AqrC6GtNdSllxZxHTfifGXEjmMuJchAbwfhtivo91X+NVfkq15FEVSlVDteSPXwAqFctTJxtuW+BYfv/ZxIVbED6ISwNGGvYGg4oQReCzfsQ8SOrW8s9dzyKilF9IWD3PIWPDhmMHQLmS
0F1KAVhZ/QwmWoOJ2nF1hxC9jSWgBARDlBO868fwAIFbufGSH48lG44+AOWyobtbAWXFw6cg4a+Aq0GV4D3WRqgeaE0RCKqgHtWIXEHwbhNe72Bz1k215CmroVt0mDnjDIBy2bBxo1CtNqy06sFPoXo9NjmRrO5B
wRiDjujbA6oZYnLYCHy2EZUvsubixxvZpCfi6cXZeAFAWLI2Yu2SDBHl84/MxqZfx8bn4VIBHGCRUb07EFRJchFZWiPKXU/f0E3cVuplydqY25Zmh8uGsQWgq2KZO1noXpyxqjIR4s+jfgU2KZLVPSIyJu8M2mBQ
oT3CDT2Dc8u4qev50YAgY6h8QnU4yK146EIkrCLf8hGG+hQlYMSMOddCyMgVYrzbjA+fY80l36VcjoBAd3c4NgA0AlHjZaseOR3S68B8HGPyZC5FxCKM1NdHU1d4jI0QGcBrmTUX/yNlbYC9+7uOCgDlsmHePKFU
8iz/Xg5bX441XwGKZKkiksHb0ttRK65oKJrkDS69h529S7nryjrViqH0zqlydAA0fM016F45C5P8PUbOJWQNWiJmlEHuCEHQQFNrTH3oXnYU/5LBf3HMnavv5A6H/5HlnojuxRlXPdxKm/8i8DdEsSGtNRQ38t71
F4oSQqC5LWJo4AGGkqthi2PaEn8odzgMiqpQRuiWjJXVBRj9Gia3EFcLZKnHWnvU/HzkIV0wxjLY7yi0fYLQX+fmpVfQNcGiKgcrn80I/T1Ch4PKqgevAXmMKLeQrOb2/I6OkzmGACKWoYEhCi2fYdW3b6Ja8ixa
bQ82Z5ARU37JvZNobrqdKPk4ac0guGMW5EYfGANxEpP5v+DGi+5h7YaYpQvcyAHYrfy1934ALdxBkjuLoYEMETNc1IxvUfWINYjZRJb+ETeXNqJqkL3xQN5V+ZUPfRgJ38Amc3C1DBHL8SRKRpzEhOw/eD07j7ld
2b4NlDmoF5XLw5b/zvngv42N55DVHWKOL+Ub2kSktYy46Rw6ZRXdEuiqmEMzYHeOX/5giYhvEkIL6PFn+f1RUMQo6vtx9iPcctELdFUM1ZLfnwELe6KG8uvOJJKbQVoQ3PGt/HAKVy/YpIj1KwFl7mR5OwMEVVi2
bgaJPE4Un0qW+hGnyvHPgoCIQfVN6u5P+PplG1i43pq9CCmsXm+J9Q6S/P8z5QHUoCEjaZpMYi8DUaZsMw0Fy+stIsrO7V8hyZ/XKGuPI+UV8CHg9SB/IeBVhws1wdUUMRdz7WNzqHS5iCVLYroXO659+EOofpbU
hWPeyIyK0dIYnmZBxUowhbzNTZ2YmXyi+1al6fY+m/XtMhqC13oqRNbRMmEm/W99GJGXha5KAkAn36TQ/ilq/XWUZNwr7wP44JNpE8lN7dC42Bod7ECtEemM+KGaG3zldet29DlyzTlc7S4G31zSeGRZdRFN+Udw
9TxgxjUDGsorQPOpMzU3ZQKqWILXd3IRE0eowOCvNrv6r99INOivGDSLDQvLEYm5kChpQfDjnv4+KKq0zJ8l+c5JRr03+EzfrUEKzqGpo3nm9CiZXAyk2kmTn2WYP/8EVC6l1q8o8TgPdkpQWk+fLbmONvxQbS8r
RsIcEULqpHn2DI1PmJgwmJ5piPUc4ng6jHfrC4RA6+mzJJ7UTqhniBlFolJFrJX89A6kkJtrcPw+3jdOYcez37tMc52TfDKpqOq8MNpmVIRQd8QT2jBthekGmA+Bcau+CKSZmtYChZmdNmReCOEIzRUEMeSmdswz
GM4mBB23DFAFa0Jh5rQgucTgAxzpKKLxvI9ycbsB8nvmaeNRnNeks4NkUtFomunwMfoRxxNN68a0FGS/6ch4FNOS18LJ060GHVsTqSKRtQZVO259f7CuhZM61RjL2A5dFaIYRfoMYrY2OMH4WU8zBupOczOmEE8q
RqpjTFJFJZcXEfOsQcNGGueWOm4s7z2mKae5GZ0qxihBxxwAbAzGft8QeH34wGD8BEGXhWRah0StTUaz7Mij/tsljj0udabe+wNDFJ7AxsKY82yUkgW1xdbQ9L4pQTM/9kZRzUxze6JZ9p2mTf0vGAb9s3i3AyNm
XMQBgcKsE63EsW0UPDK25LeRBO8GCO7OX3/h7CGDzt5E8I8S5w2QvZeKk3nNnzjFx8UW0SwDY2RMY5OIMx0nRDrY+8S0UHuK8gtJY2cP7iGtpxix7wkLRBrUb2sO+ROnWM08iCBiMqLEAOGI0VXNpKklFwb7X0rS
3i9tLJ2WwrZg6NGIH25/GgmPYBML6o+58iGABm2efaIxSSKoqsR5UeTnmqUvSaHFojp6dgbvpLkt1uA3R7vevOaNT/7eL1m7IaZ7cWa4/zbhuaWOTP6JzA1hYgPHsDoMqoKEwuwZ3rYU0GwYfyNB8k1FcbWr1Gf/
ZiZPjzHGHVZBFEJATGYmdyaqbAR36bbSac9Qqdjdh6SW5x4NdFUsd3W9ypmXGqLoDwhhzzTtqFtfrGnqnOSbTpoWEYZ3e0SE4L0pdrSrlzuy0H+rNbmTpKl5vmap4LN3Do7Dx+DSNsGItVZs9ED2m63X9F52yvOo
Wk47bQ/LG2XwxmpjlXXnzmcw8YeI86fgnUeMHBUQFMWI4IPYQm5Dy/xT3qdiwO+b8wMYK+Kd7714dqVj8oLH0hnTXiR150hLe6skOREbC6hgrGAikSgSSfIiuYLgvQg8SXB/veOJ6/+hft0V29iwIWb69OyAoWlD
yga6A19+dAJ19wA2+iiu7kDtmB2FiwghOBBLrskwMHBjx/lnPU2SPBR29Xp42yqdiEiUpFmQc/sumfEjgPZ7n58QFYof85pdQNBZoNMlBAPisTbToJuNtY85H/61f8eOH+/ZB6iopST+oFPjPVKpWEolz7X3TkKb
7sBEF5DV64A94vNBRUEdJsphxJG5G1jTdd2EB//3SckVzteBnWGYcfs9Jc0thtT9u39rxyV5e4L7zdwTUhbIniWHqXf/d7OXYlvBSO21T75/5wHv7dGIRfhDbZcfaNmuiqVa8nzh7maypq+SKyzH1SGEA7e6R6q4
akBQ4nwMbMENfZk1pbuL1V/MN/n8/+BSNHN6SIdubjchrVXMaz+8ZseKT/exdkOBOR2Bl7d7Np+xdwGqUrG82KUsWm9YvyiMfk+wq2KpXuZBhRXVK5HoS0TxHIKjMYIWbSC671HEcM2igIgSQmP3X8RgLSR5SOv3
UU//jltKP2X593ITF536GFG0WGu7hEMvkioiKk3NVl32VKjXr+/9xOyegwY+GX63HlaFcAgplw0b5wnVkmfZw53kuBLvr8KY9yNiMRaydO/YiuF+yhiwEWiA4EHpReRR4Hbaev+T7itrAMXKK39rWlq7dVdfeNdL
UqogEqTQahX61dWfsZm/Lwzu/IGfOmUgpNYMXNC5fTSXKN4luKlQqe7dtlxxZxHbfi6BP0f0dIJOBiJEEhSL4IEBYAgxz6PaQzb0JDdf/jOsUXwQZJEtVr7xOcnnbyBNI0KmI2v3GiBgIytJHjLniJOYoaHtWLN0
x0UnrTvUKtwRALAPEI0dwf19auW638VIgXo2kdgmoHXUvk5wm7i5tG03NWc9/vPklT+eU2+/8ydFO7nzq/j0s5o5yFw4zAyjBM2I48S0tKFiXjC9O65/s2vW/XvdUY7murwK5fWW9cCybfpue7h0dVmqVU+5bCae
dvmFJE3LpaW4KOx8I+BHMNtvxJndV2ggToy0FNGhgT7Qu9j66g07l374NdZqzFJxo+3BRttXC6vXW7a8LHAGTPul0HmysrlfASbMm9FpfT2fJfEfis11Ye0CEWkKA32piMR7lde9VtszmBMFtRgjiEHyhcZ/Dg1s
l3zTt0Jf/7feuvwDzwOwQeN90+LhyugXHRu+dmCDMrw+r+t+sSy0dFxto7gDY9GBXjRLU7GRQTXd53ciRAQxBtNIGsS5Rv70vkZaG6K267+Cje6TXW+t33HprNeGDWCoVuVIlD9Ktb4KiLJkbdzxsY92eR/+TOL4
g2JsB2I6JLJgoj3G19ouiCI0ywYR6ZPMbdcs2wT6I2PiDTH6k62XnvzqftmJ1YzVRcpjMgdsr7w00wb5HRWZhZEWFZm6dwQnmySENGjYaglbjePVNz89d8sBrLoAywI57DtB761UKpZyz+G7WY9G9PREVCr2aF+k
PjaTYFXD6vWGzlZhQl7YkgjTZjcseTLKc8/BnDOUbSgvoiMpYcdK/g8GGmPzlSwZ1gAAAABJRU5ErkJggg==
""")      # the browser tab: the spade on a square
MARK_PNG = base64.b64decode("""
iVBORw0KGgoAAAANSUhEUgAAAE4AAABICAMAAABvLTMyAAAAwFBMVEUAcK0AAAARq9sAbqsStOYAfLwAf38AVaoA//8Aca8AcbAAf/8AcK0Ml8sAca4RqtoAAP8AaqwBqasRq9sCqvsAca4RrNwSruAAcawRq9sRrNwRrd0AbaoAbqsAbasN
qdYAbqwFg7sIi8IAv78AbqsAbqsLm8oKvPkAaJUSruATsN8HlrwRr+ASruASsOIAAH8AP38AVVUAVX8AVY0Af9QEgLkAmZkQreMSruESsN8avesA1P8AAAAAAAAAAAAAAAAOAoUCAAAAQHRSTlP+AP78/gYCAwHQsAJO+HEsARIDTAaQz/ou
lHO0Lk2SEKv6+gRpyQwJCMX+Ca9v2AIEAwYJBs4FL19hJwYAAAAAVrADeAAAA7ZJREFUeNqtmGdj4jgQhmdsWZYLbtjGYBIS2EDKJluu7N7d//9fJ8lgbFywFOYDafjJO01oBnCSUQ9dt+DfWNHo+2ASzYswAwDXjxGT6LM4C59dAJMDncDi
wE/hIgvXjoSJFyfgCm19HH/Ur6QJngRStJkeLkrxOatpJ+AdT44OjofJdyQCWkA3RkpVcfyJuCWtAQx6IwijCZVR69CqnAiBCjj+vwu3R9pZoI8RnYijNj4HA9JqgdmPS4dh2E9nUFrTYes6jvfU2r0Cq4DOus2DfmnjfjYF3rV4XZyHoqdg
Aqzi+U0edKX9zKZJ69MHncItHFCxNg8uay2Y6meDt67rBdqOxi4oG+cVIuKXOBvvVKWd6sU6nlhnHKPqjta87Bi+Gse7L9Okicf86siHmvaHqwuTKmJ5/sGJppOEJu9BZrfCsSh29LVV5guexEW27X6WBk8ePeIsvIfPmsmbg0ocxS9wA3ti
Emfj+hY0k/dGAjxwsaONOJnEuQKX8GYwNWGwnQnbHk+0GIFGlq6yx5lR26w6SYHyrJpaoWrADOPVeBSlDBhrBp4T2rYFJwa9yHFa18AsAB24EY3zvkCh5Wsv7XV7z4Hqvpqz116e8QAa3Wo+GgP2FzwpqxsIHDcy08nDbAi3mKlHbthVkdsb
ZbUuvZu5qoMzx8SRHBQ/cswxbWQJD0o4czuKm6uV8airxsLYgK+ibjwPZIlgmTcqOa4u5MenSvCMK+JSwOneXnHV2HgUqP2k5OpiOK38QxFSfuU0p2d1kQ/RVuLGCPxWO+2Mqlwl5ZwM0HZY4QqFwBED56QDJNzT3fH2aU+68ZzagYQYfpAL
2NewoskblDWhWFyD1OWAyTtHVD8v+Nevc8T0PAhEtjV6W+R/uv93cS7WlOHmd3nMSbkK+RxHm2MKiwTPHJmDcVn7R0rc7/lDh0MYhulBPJ5ezGQUvw9NAdWUvjdIs/rZYXdCeDuvO4AyJvJh9sKcAnFFWt30N9JdmqQJo2xgeLflgN0iVtfA
APFb2O4F8jK/ujQSyyG3caWURLFxstg+J5d1lq/CzX+bscWHGFuKoHEDcjL/WZTRW9ltBFEnH3P0xhYftsi35QfBfZYFfiHiskkxfOlvq0WXdjlte83tIfvzjb/29FTVCfsurWe1wGxLmhygvXnZD3s5d8LEHVQahquc9Iat5LCEqWzIGEtL
0oGJ3+SirViiuL+L8O39RTxPjq1OyMLIl/+EIgaJ3rLy12qZy17P83K5mm+kgwdv8P3/AxAiMyzNlulfAAAAAElFTkSuQmCC
""")
ASSETS = {"/": (INDEX_HTML, "text/html; charset=utf-8"), "/index.html": (INDEX_HTML, "text/html; charset=utf-8"),
          "/static/style.css": (STYLE_CSS, "text/css; charset=utf-8"), "/static/app.js": (APP_JS, "application/javascript; charset=utf-8"),
          "/static/logo.png": (LOGO_PNG, "image/png"), "/static/mark.png": (MARK_PNG, "image/png"), "/static/icon.png": (ICON_PNG, "image/png")}


class Handler(BaseHTTPRequestHandler):
    server_version = "SweepUI"
    protocol_version = "HTTP/1.1"
    timeout = 300                          # a silent connection does not keep its thread for ever

    def log_message(self, fmt, *args):
        line = re.sub(r"(/api/rejects/rows)\?\S*", r"\1", fmt % args)      # the text searched for in the rejected rows can be a real value
        sys.stderr.write("%s - %s\n" % (self.address_string(), line))

    def _send(self, status, body=b"", ctype="application/json", extra=None):
        self.send_response(status)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.send_header("X-Content-Type-Options", "nosniff")
        self.send_header("X-Frame-Options", "DENY")
        self.send_header("Content-Security-Policy", "default-src 'self'; style-src 'self' 'unsafe-inline'; frame-ancestors 'none'")
        for k, v in (extra or {}).items():
            self.send_header(k, v)
        self.end_headers()
        if self.command != "HEAD":
            self.wfile.write(body)

    def _json(self, status, obj, extra=None):
        self._send(status, json.dumps(obj, default=str).encode("utf-8"), extra=extra)

    def _cookies(self):
        try:
            return {k: m.value for k, m in SimpleCookie(self.headers.get("Cookie") or "").items()}
        except CookieError:
            return {}

    def _set_cookie(self, token):
        """Not readable by scripts, never sent by another site; https only when the UI runs with a certificate."""
        return {"Set-Cookie": f"sweep_ui_{STATE['port']}={token}; Path=/; HttpOnly; SameSite=Strict" + ("; Secure" if STATE["tls"] else "") + ("" if token else "; Max-Age=0")}

    def _login_state(self):
        """Who is asking. No valid session: role '' (only /api/login and /api/me answer)."""
        ip, c = self.client_address[0], self._cookies()
        if not STATE["auth"]:              # --demo: no login; the Preview button chooses the group
            role = "viewer" if c.get("sweep_demo_role") == "viewer" else "admin"
            return _who(ip, "demo", role)
        s = session_user(c.get(f"sweep_ui_{STATE['port']}"), self.headers.get("X-Sweep-Active") == "1")
        return _who(ip, s[0], s[1]["group"], bool(s[1].get("must_change"))) if s else _who(ip)

    def _account_post(self, path, body, who):
        """login, logout and change password: the only POSTs that are not for admins. True = answered."""
        if path == "/api/login" and STATE["auth"]:
            name, password = str(body.get("user") or "").strip().lower(), body.get("password")
            if not name or not isinstance(password, str) or not password or len(password) > 200:
                raise HttpError(400, "Enter your username and password.")
            if not load_users():
                raise HttpError(403, f"There are no users yet. On the server run: {PY} sweep_ui.py --add-admin NAME")
            u = check_password(name, password, who)
            try:
                with edit_users() as users:
                    if name in users:
                        users[name]["last_login"] = time.time()
            except OSError as e:           # e.g. disk full: the login itself is fine
                sys.stderr.write(f"last login not saved: {e!r}\n")
            audit(_who(who, name), "login")
            self._json(200, {"ok": True}, self._set_cookie(new_session(name, u)))
            return True
        if path == "/api/logout" and STATE["auth"]:
            token = self._cookies().get(f"sweep_ui_{STATE['port']}") or ""
            with SESSION_LOCK:
                SESSIONS.pop(hashlib.sha256(token.encode()).hexdigest(), None)
            if who.user:
                audit(who, "logout")
            self._json(200, {"ok": True}, self._set_cookie(""))
            return True
        if path == "/api/password" and STATE["auth"] and who.role:
            old, new = body.get("old"), body.get("new")
            if not isinstance(old, str) or len(old) > 200:
                raise HttpError(400, "Enter your current password.")
            try:
                _check_new_password(who.user, new)
            except ValueError as e:
                raise HttpError(400, str(e))
            if new == old:
                raise HttpError(400, "the new password is the same as the old one")
            try:
                check_password(who.user, old, who)
            except HttpError as e:
                raise HttpError(400 if e.status == 401 else e.status, "The current password is wrong." if e.status == 401 else e.detail)
            entry = _password_entry(new, False)
            with edit_users() as users:
                if who.user not in users:
                    raise HttpError(401, "log in")
                users[who.user].update(entry)
                u = users[who.user]
            drop_sessions(who.user)        # every other browser of this user has to log in again
            audit(who, "password changed")
            self._json(200, {"ok": True}, self._set_cookie(new_session(who.user, u)))
            return True
        return False

    def _csrf(self):
        if self.headers.get("X-Requested-With") != "sweep-ui":
            raise HttpError(403, "missing X-Requested-With header")
        origin, host = self.headers.get("Origin"), self.headers.get("Host")
        if origin and host and origin.split("://", 1)[-1] != host:
            raise HttpError(403, "cross-origin request refused")

    def _upload(self, u, q):
        """POST with the file as the body. The login is checked before anything is read; a refused large body closes the connection."""
        try:
            n = int(self.headers.get("Content-Length") or -1)
        except ValueError:
            n = -1
        left = [max(n, 0)]

        def read(k):
            b = self.rfile.read(min(k, left[0]))
            left[0] -= len(b)
            return b
        try:
            self._csrf()
            who = self._login_state()
            if not who.role:
                raise HttpError(401, "log in")
            if who.role != "admin" or who.must_change:
                raise HttpError(403, "not available for the Viewer role" if who.role != "admin" else "choose a new password first")
            if n < 0 or self.headers.get("Transfer-Encoding"):
                self.close_connection = True
                raise HttpError(400, "bad request")
            if u.path == "/api/explorer/text":
                if n > CSV_BODY:
                    raise HttpError(413, "request too large")
                raw = b"".join(iter(lambda: read(1 << 20), b""))
                if len(raw) != n:
                    raise HttpError(400, "the text did not arrive completely; nothing was saved")
                return self._json(200, text_save(q, raw, who))
            return self._json(200, explorer_upload(q, n, read, who))
        finally:
            if 0 < left[0] <= 1 << 20:
                self.rfile.read(left[0])
            elif left[0]:
                self.close_connection = True

    def _zip_download(self, q, who):
        with X_LOCK:
            z = X_ZIPS.get(q.get("token", ""))
        if not z or z[0] < time.time() or z[1] != who.user:
            raise HttpError(404, "this download has expired; start it again")
        self.send_response(200)
        for k, v in {"Content-Type": "application/zip", "Transfer-Encoding": "chunked", "Cache-Control": "no-store", "X-Content-Type-Options": "nosniff", **_attachment(z[3])}.items():
            self.send_header(k, v)
        self.end_headers()
        try:
            x_write_zip(_Chunked(self.wfile), z[2])
            self.wfile.write(b"0\r\n\r\n")
        except Exception as e:      # noqa: BLE001 - the answer has started: cut the connection, so the browser reports a failed download
            sys.stderr.write(f"zip download stopped: {e!r}\n")
            self.close_connection = True

    def _download(self, path, q, who=None):
        if STATE["demo"] and not q.get("id", "").startswith("x-"):
            data = _demo_log(q.get("file") or "") if "logs" in path else _demo_text("ddl:x")
            return self._send(200, data, "text/plain; charset=utf-8", {"Content-Disposition": 'attachment; filename="demo.txt"'})
        p = log_path(q.get("file") or None) if "logs" in path else file_path(q.get("id", ""))
        if p is None:
            raise HttpError(404, "file not found")
        if q.get("id", "").startswith("x-"):
            audit(who, "files downloaded", target=q["id"], files=1)
        self.send_response(200)
        self.send_header("Content-Type", "application/octet-stream")
        self.send_header("Content-Length", str(p.stat().st_size))
        self.send_header("Content-Disposition", _attachment(p.name)["Content-Disposition"])
        self.send_header("X-Content-Type-Options", "nosniff")
        self.end_headers()
        if self.command != "HEAD":
            with open(p, "rb") as fh:
                shutil.copyfileobj(fh, self.wfile)

    def _export(self, q):
        if STATE["demo"]:
            q = dict(q, _export="1")
            d = demo_loadtime(q) if q.get("ds") == "loadtime" else demo_objects_page(q, export=True) if q.get("ds") == "objects" else demo_data_page(q)
            out = io.StringIO()
            w = csv.writer(out)
            w.writerow([c["label"] for c in d["cols"]])
            for r in d["rows"]:
                w.writerow([r.get(c["k"], "") for c in d["cols"]])
            name, text = f"sweep_{q.get('ds', 'data')}_demo.csv", out.getvalue()
        else:
            try:
                name, text = export_csv(q)
            except Exception as e:      # noqa: BLE001
                raise HttpError(400, str(e)[:300])
        self._send(200, text.encode("utf-8-sig"), "text/csv; charset=utf-8", {"Content-Disposition": f'attachment; filename="{name}"'})

    def _body(self, limit=MAX_BODY):
        """The JSON body. Read before any refusal, so the next request on this connection starts in the right place."""
        try:
            n = int(self.headers.get("Content-Length") or 0)
        except ValueError:
            n = -1
        if n < 0 or n > limit or self.headers.get("Transfer-Encoding"):
            self.close_connection = True
            raise HttpError(413 if n > limit else 400, "request too large" if n > limit else "bad request")
        raw = self.rfile.read(n) if n else b"{}"
        self._csrf()
        try:
            body = json.loads(raw or b"{}")
        except ValueError:
            raise HttpError(400, "invalid JSON")
        if not isinstance(body, dict):
            raise HttpError(400, "JSON object expected")
        return body

    def _handle(self, method):
        try:
            u = urlsplit(self.path)
            q = {k: v[0] for k, v in parse_qs(u.query).items()}
            if method == "GET" and u.path in ASSETS:
                data, ctype = ASSETS[u.path]
                return self._send(200, data if isinstance(data, bytes) else data.encode("utf-8"), ctype)
            if method == "POST" and u.path in ("/api/explorer/upload", "/api/explorer/text"):
                return self._upload(u, q)
            body = self._body(CSV_BODY if u.path in ("/api/explorer/csv", "/api/explorer/sheet") else 1 << 20 if u.path.startswith("/api/explorer/") else MAX_BODY) if method == "POST" else None
            if not u.path.startswith("/api/"):
                raise HttpError(404, "not found")
            who = self._login_state()
            if method == "POST" and self._account_post(u.path, body, who):
                return None
            if not who.role:
                raise HttpError(401, "log in")
            if who.must_change and not (method == "GET" and u.path == "/api/me"):
                raise HttpError(403, "choose a new password first")
            if who.role != "admin":        # Viewers: read-only, only VIEWER_GET
                if method == "GET" and u.path == "/api/files/download" and viewer_report(q.get("id", "")):
                    return self._download(u.path, q)
                if method != "GET":
                    raise HttpError(403, "not available for the Viewer role")
                return self._json(200, viewer_get(u.path, q, who))
            if method == "GET":
                if u.path == "/api/fe/report":
                    name, data = fe_report()
                    return self._send(200, data, "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet", {"Content-Disposition": f'attachment; filename="{name}"'})
                if u.path in ("/api/logs/download", "/api/files/download"):
                    return self._download(u.path, q, who)
                if u.path == "/api/explorer/download":
                    return self._zip_download(q, who)
                if u.path == "/api/export":
                    return self._export(q)
                r = api_get(u.path, q, who)
            else:
                r = api_post(u.path, body, who)
            if r is None:
                raise HttpError(404, "not found")
            self._json(200, r)
        except HttpError as e:
            self._json(e.status, {"detail": e.detail})
        except Exception as e:      # noqa: BLE001 - never leak a traceback to the browser
            sys.stderr.write(f"internal error: {e!r}\n")
            self._json(500, {"detail": "internal error"})

    def do_GET(self):
        self._handle("GET")

    def do_POST(self):
        self._handle("POST")


def make_server(host="0.0.0.0", port=8000, demo=False, auth=None, cert=None, key=None):
    """auth: None = a login unless demo. cert / key: PEM files for https."""
    srv = ThreadingHTTPServer((host, port), Handler)
    STATE.update(demo=bool(demo), auth=not demo if auth is None else bool(auth), port=srv.server_address[1], tls=bool(cert), cert=None)
    if cert:
        try:
            ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
            ctx.minimum_version = ssl.TLSVersion.TLSv1_2
            ctx.load_cert_chain(cert, key, password=lambda: "")
            STATE["cert"] = _cert_loaded(cert, key)
        except (OSError, ValueError):
            srv.server_close()
            raise
        srv.socket = ctx.wrap_socket(srv.socket, server_side=True, do_handshake_on_connect=False)      # the handshake runs in the thread of the connection
    srv.daemon_threads = True
    return srv


MAKE_CERT = ('mkdir -p settings && openssl req -x509 -newkey rsa:2048 -nodes -days 365 -subj "/CN=sweep" -addext "subjectAltName=IP:$(hostname -I | cut -d\' \' -f1)" '
             "-keyout settings/sweep_key.pem -out settings/sweep_certificate.pem && chmod 600 settings/sweep_key.pem")


def _rel(p):
    return p.relative_to(ROOT).as_posix() if ROOT in p.parents else str(p)


def cert_problem():
    """Why the UI cannot start with https (text), or None."""
    missing = [_rel(p) for p in (CERT_FILE, KEY_FILE) if not p.is_file()]
    if missing:
        return f"HTTPS certificate not found: {' and '.join(missing)} {'is' if len(missing) == 1 else 'are'} missing."
    for p in (CERT_FILE, KEY_FILE):
        try:
            text = p.read_bytes()
        except OSError as e:
            return f"HTTPS certificate not readable: {_rel(p)}: {e.strerror}."
        if (b"BEGIN CERTIFICATE" if p == CERT_FILE else b"PRIVATE KEY") not in text:
            return f"{_rel(p)} is damaged or not a PEM {'certificate' if p == CERT_FILE else 'private key'}."
    match = _key_match(CERT_FILE, KEY_FILE)
    if match == "no":
        return f"{_rel(KEY_FILE)} does not belong to {_rel(CERT_FILE)}."
    return None if match == "yes" else f"{_rel(CERT_FILE)} or {_rel(KEY_FILE)} is {match}."


def _cert_error(problem):
    return (f"ERROR: {problem}\nCreate both files (this replaces existing ones):\n    {MAKE_CERT}\n"
            f"or copy your own files to {_rel(CERT_FILE)} and {_rel(KEY_FILE)},\nor start without https: {PY} sweep_ui.py --http\nThe UI was not started.")


def _ui_dir():
    (UI_DIR / "logs").mkdir(parents=True, exist_ok=True)
    try:
        UI_DIR.chmod(0o700)
    except OSError:                        # the folder belongs to somebody else
        pass


def _pid_files():
    _ui_dir()
    return UI_DIR / "logs" / "sweep_ui.pid", UI_DIR / "logs" / "sweep_ui.out"


def _win_cmdline(pid):
    """Windows: the command line of a process, '' when there is none (os.kill(pid, 0) is not a test there: signal 0 is Ctrl+C)."""
    try:
        r = subprocess.run(["powershell", "-NoProfile", "-NonInteractive", "-Command", f"(Get-CimInstance Win32_Process -Filter 'ProcessId={int(pid)}').CommandLine"],
                           capture_output=True, text=True, errors="replace", timeout=30, stdin=subprocess.DEVNULL)
    except (OSError, subprocess.SubprocessError) as e:
        print(f"note: Windows did not say whether process {pid} is running: {e}", file=sys.stderr)
        return ""
    return r.stdout.strip()


def _detached():
    """Popen arguments of a UI that goes on when the terminal is closed. Windows: a console of its own without a window (the programs it starts use it too)."""
    if WINDOWS:
        return {"creationflags": getattr(subprocess, "CREATE_NEW_PROCESS_GROUP", 0x200) | getattr(subprocess, "CREATE_NO_WINDOW", 0x08000000)}
    return {"start_new_session": True}


def _stop_ui(pid):
    """Ends only the UI, not the jobs it started. Returns the error text, '' when it is gone."""
    if not WINDOWS:
        os.kill(pid, signal.SIGTERM)
        return ""
    r = subprocess.run(["taskkill", "/F", "/PID", str(pid)], capture_output=True, text=True, errors="replace", timeout=30, stdin=subprocess.DEVNULL)      # no /T: it would end the jobs too
    return "" if r.returncode == 0 else (r.stderr or r.stdout).strip() or f"taskkill: exit {r.returncode}"


def _ui_pid(pid_file):
    """PID of the running background UI, or None (a stale file or a re-used PID does not count)."""
    try:
        pid = int(pid_file.read_text().strip())
        if WINDOWS:
            return pid if "sweep_ui" in _win_cmdline(pid) else None
        os.kill(pid, 0)
    except (OSError, ValueError):
        return None
    try:
        cmd = Path(f"/proc/{pid}/cmdline").read_bytes()
        return pid if b"sweep_ui" in cmd else None
    except OSError:
        return pid


def _login_note(a):
    if a.demo:
        return "DEMO data, no login"
    try:
        n = len(load_users())
    except (OSError, ValueError, KeyError, TypeError, AttributeError) as e:
        return f"WARNING: nobody can log in, the user file cannot be read: {e}"
    return (f"no users yet, nobody can log in: run  {PY} sweep_ui.py --add-admin NAME" if not n else f"{n} user(s)") + (
        "; WARNING: http only, passwords are not encrypted on the network" if a.http else _expiry_note())


def _expiry_note():
    try:
        left = _cert_details(CERT_FILE)["until"] - time.time()
    except (OSError, ValueError, KeyError, subprocess.SubprocessError):
        return ""
    return "" if left > CERT_WARN_DAYS * 86400 else "; WARNING: the HTTPS certificate " + ("has expired" if left < 0 else f"expires in {int(left // 86400)} day(s)") + " (see Settings > SECURITY)"


def _ready(a):
    """Before a start: create the folder of the UI and check the certificate. Prints why the UI cannot start."""
    if a.demo:
        return True
    try:
        _ui_dir()
    except OSError as e:
        print(f"ERROR: {e}\nThe UI was not started.", file=sys.stderr)
        return False
    problem = None if a.http else cert_problem()
    if problem:
        print(_cert_error(problem), file=sys.stderr)
    else:
        from engine.core.sweep_common import warn_shell_overrides
        warn_shell_overrides()
    return not problem


def background(a):
    """--bg / --stop / --status."""
    pid_file, out = _pid_files()
    pid = _ui_pid(pid_file)
    if a.status:
        print(f"SWEEP UI is running in the background (pid {pid}); output: {out}" if pid else "SWEEP UI is not running in the background")
        return 0 if pid else 1
    if a.stop:
        if not pid:
            print("SWEEP UI is not running in the background")
            return 1
        problem = _stop_ui(pid)
        if problem:
            print(f"SWEEP UI (pid {pid}) was not stopped: {problem}")
            return 1
        pid_file.unlink(missing_ok=True)
        print(f"SWEEP UI stopped (pid {pid}); jobs it started keep running")
        return 0
    if pid:
        print(f"SWEEP UI is already running (pid {pid}); stop it first: {PY} sweep_ui.py --stop")
        return 1
    if not _ready(a):
        return 1
    cmd = [sys.executable, str(Path(__file__).resolve()), "--host", a.host, "--port", str(a.port)] + (["--demo"] if a.demo else []) + (["--http"] if a.http else [])
    with open(out, "ab") as f:
        proc = subprocess.Popen(cmd, stdin=subprocess.DEVNULL, stdout=f, stderr=subprocess.STDOUT, cwd=str(ROOT), **_detached())
    time.sleep(1.5)
    if proc.poll() is not None:
        print(f"SWEEP UI did not start (exit {proc.returncode}); last output:")
        print("\n".join(_log_text(out).splitlines()[-8:]))
        return 1
    pid_file.write_text(str(proc.pid))
    print(f"SWEEP UI started in the background (pid {proc.pid}) -> http{'' if a.http else 's'}://{'localhost' if WINDOWS else '<this-host-ip>'}:{a.port}")
    print(_login_note(a))
    print(f"output: {out}    stop: {PY} sweep_ui.py --stop    status: {PY} sweep_ui.py --status")
    return 0


def main(argv_=None):
    ap = argparse.ArgumentParser(description="SWEEP UI: one file, Python standard library only")
    ap.add_argument("--host", default="0.0.0.0", help="bind address (default 0.0.0.0 = reachable from other machines; 127.0.0.1 = this host only)")
    ap.add_argument("--port", type=int, default=8000)
    ap.add_argument("--demo", action="store_true", help="sample data, no database, nothing is run")
    ap.add_argument("--bg", action="store_true", help="run in the background (keeps running after you log out)")
    ap.add_argument("--stop", action="store_true", help="stop the background UI")
    ap.add_argument("--status", action="store_true", help="is the background UI running?")
    ap.add_argument("--add-admin", metavar="NAME", help="create an admin (or give an existing user a new password and the Admin role); asks for the password")
    ap.add_argument("--http", action="store_true", help="run without https (default: https with settings/sweep_certificate.pem and settings/sweep_key.pem)")
    a = ap.parse_args(argv_)
    a.http = a.http or a.demo              # sample data and no login: no certificate needed
    os.chdir(ROOT)
    if a.add_admin is not None:
        try:
            _ui_dir()
        except (OSError, ValueError) as e:
            sys.exit(f"ERROR: {e}")
        sys.exit(add_admin(a.add_admin))
    if a.bg or a.stop or a.status:
        sys.exit(background(a))
    if not _ready(a):
        sys.exit(1)
    srv = make_server(a.host, a.port, a.demo, **({} if a.http else {"cert": str(CERT_FILE), "key": str(KEY_FILE)}))
    print(f"SWEEP UI listening on {a.host}:{a.port}  ->  open http{'' if a.http else 's'}://<this-host-ip>:{a.port}   ({_login_note(a)})", flush=True)
    try:
        srv.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        srv.server_close()


if __name__ == "__main__":
    main()
