"""sweep_ui.py: login, sessions, the Admin / Viewer roles and the user file. Demo data, no database."""
import http.client
import json
import os
import re
import shutil
import ssl
import subprocess
import threading

import pytest

import sweep_ui as ui

ADMIN_PW, VIEW_PW = "Correct-Horse-9", "Battery-Staple-7"


class Client:
    """One browser: keeps its cookie."""
    def __init__(self, port, ctx=None):
        self.port, self.ctx, self.cookie, self.set_cookie = port, ctx, "", ""

    def __call__(self, path, data=None, headers=None, csrf=True):
        c = http.client.HTTPSConnection("127.0.0.1", self.port, context=self.ctx) if self.ctx else http.client.HTTPConnection("127.0.0.1", self.port)
        h = {"Cookie": self.cookie, **({"X-Requested-With": "sweep-ui"} if csrf else {}), **(headers or {})}
        c.request("GET" if data is None else "POST", path, None if data is None else json.dumps(data), h)
        r = c.getresponse()
        raw = r.read()
        if r.getheader("Set-Cookie"):
            self.set_cookie = r.getheader("Set-Cookie")
            self.cookie = self.set_cookie.split(";")[0]
        c.close()
        return r.status, (json.loads(raw) if raw[:1] in (b"{", b"[") else raw)

    def login(self, user, pw):
        return self("/api/login", {"user": user, "password": pw})


@pytest.fixture
def srv(tmp_path, monkeypatch):
    monkeypatch.setattr(ui, "USERS_FILE", tmp_path / "env" / "ui_users.json")
    monkeypatch.setattr(ui, "AUDIT", tmp_path / "audit.jsonl")
    monkeypatch.setattr(ui, "HASH_ROUNDS", 1000)
    ui.SESSIONS.clear()
    ui.FAILS.clear()
    s = ui.make_server("127.0.0.1", 0, demo=True, auth=True)
    with ui.edit_users() as u:
        for n, g, p in (("boss", "admin", ADMIN_PW), ("client", "viewer", VIEW_PW)):
            u[n] = {"group": g, "disabled": False, "created": 1, "last_login": None, **ui._password_entry(p, False)}
    threading.Thread(target=s.serve_forever, daemon=True).start()
    yield s.server_address[1]
    s.shutdown()
    s.server_close()
    ui.STATE.update(demo=False, auth=True, tls=False, cert=None)


@pytest.fixture
def boss(srv):
    c = Client(srv)
    assert c.login("boss", ADMIN_PW)[0] == 200
    return c


@pytest.fixture
def client(srv):
    c = Client(srv)
    assert c.login("client", VIEW_PW)[0] == 200
    return c


def routes():
    """Every /api path named in the server code."""
    return sorted(set(re.findall(r'"(/api/[a-z_/]+)"', open(ui.__file__, encoding="utf-8").read().split("INDEX_HTML = ")[1])))


def test_nothing_without_login(srv):
    c = Client(srv)
    assert len(routes()) > 35
    for p in routes() + ["/api/unknown"]:
        assert c(p)[0] == 401, p
        if p not in ("/api/login", "/api/logout"):
            assert c(p, {})[0] == 401, p
    assert c("/")[0] == 200 and c("/static/app.js")[0] == 200 and ui.ASSETS["/static/logo.png"][1] == "image/png"          # the login page itself


def test_login_cookie_and_logout(srv):
    c = Client(srv)
    assert c.login("boss", "wrong-password")[0] == 401 and not c.cookie
    a, b = c.login("nobody", "wrong-password"), c.login("client", "wrong-password")
    assert a == b                                                       # does not tell which names exist
    assert c.login(" BOSS ", ADMIN_PW)[0] == 200
    assert "HttpOnly" in c.set_cookie and "SameSite=Strict" in c.set_cookie
    me = c("/api/me")[1]
    assert (me["user"], me["role"]) == ("boss", "admin") and me["confirm_phrase"]
    old = c.cookie
    assert c("/api/logout", {})[0] == 200
    c.cookie = old
    assert c("/api/me")[0] == 401                                       # the old cookie is worthless
    assert c("/api/login", {"user": "boss", "password": ADMIN_PW}, csrf=False)[0] == 403


def test_viewer_reads_only_the_list(client):
    for p in routes():
        assert client(p)[0] == (200 if p in ui.VIEWER_GET and p != "/api/sheet" else 403), p
        if p not in ("/api/login", "/api/logout", "/api/password"):
            assert client(p, {"kind": "check", "op": "add", "name": "x9"})[0] == 403, p
    assert "confirm_phrase" not in client("/api/me")[1]


def test_viewer_gets_no_technical_details(client, boss):
    text = json.dumps([client("/api/overview"), client("/api/monitor")])
    for word in ("pid", "daemon", "database", "demo_bronze", "count mismatch", "log_file", "workers\": [{"):
        assert word not in text, word
    assert client("/api/overview")[1]["kpi"] == boss("/api/overview")[1]["kpi"]
    assert client("/api/loadtime?by=table")[0] == 200 and client("/api/loadtime?by=file")[0] == 403
    assert "s3://" not in json.dumps(client("/api/loadtime?by=table&q=account")[1])
    assert client("/api/loadtime?f_uri=zzz&by=table")[1]["totals"] == client("/api/loadtime?by=table")[1]["totals"]        # a hidden column cannot be probed
    assert client("/api/loadtime?q=s3&by=table")[1]["rows"] == []
    assert list(client("/api/datasets")[1]["datasets"]) == ["load_log"]


def test_viewer_errors_are_generic(client, monkeypatch):
    monkeypatch.setattr(ui, "demo_models", lambda: {"error": "connection to db-host-1 failed for user x"})
    monkeypatch.setattr(ui, "demo_loadtime", lambda p: {"error": "ERROR at s3://bucket/file"})
    assert client("/api/models")[1] == {"error": ui.NA} and client("/api/loadtime")[1] == {"error": ui.NA}


def test_viewer_reports_demo(client, boss):
    names = [r["name"] for r in client("/api/files")[1]["rows"]]
    assert len(names) == 4 and not any("gate" in n for n in names)
    assert client("/api/files?scope=ddl&group=pre")[1]["rows"] and all(r["group"] == "report" for r in client("/api/files?scope=ddl&group=pre")[1]["rows"])
    for r in boss("/api/files?size=200")[1]["rows"]:
        want = 200 if r["name"] in names else 403
        assert client("/api/sheet?id=" + r["id"])[0] == want and client("/api/files/download?id=" + r["id"])[0] == want, r["name"]


def test_viewer_report_ids_on_real_folders(tmp_path, monkeypatch):
    monkeypatch.setattr(ui, "BASE_DIR", tmp_path)
    monkeypatch.setitem(ui.STATE, "demo", False)
    rep, inp = tmp_path / "track_oracle" / "reports", tmp_path / "track_oracle" / "inputs"
    rep.mkdir(parents=True)
    inp.mkdir()
    ok = ["db_oracle_08_validate_report_20261214_181502.xlsx", "db2_validate_silver_20261214_181502.xlsx", "g_layers_reconcile_silver_to_gold_20261214_181502.xlsx"]
    bad = ["db_oracle_03_type_gate_report_20261214_181502.xlsx", "db_oracle_06_load_data_report_20261214_181502.xlsx", "g_promote_bronze_to_silver_20261214_181502.xlsx",
           "x_validate_silver_20261214_181502.xlsx.csv", "validate_silver_notes.xlsx"]
    for n in ok + bad:
        (rep / n).write_bytes(b"x")
    (inp / ok[0]).write_bytes(b"x")
    (rep / ok[0].replace("db_", "link_")).symlink_to(rep / bad[0])      # a harmless name that points to a type gate report
    assert all(ui.viewer_report("rep-oracle:" + n) for n in ok)
    assert not any(ui.viewer_report("rep-oracle:" + n) for n in bad + [ok[0].replace("db_", "link_"), "../inputs/" + ok[0], "", "nope.xlsx"])
    assert not ui.viewer_report("in-oracle:" + ok[0]) and not ui.viewer_report("") and not ui.viewer_report("x")


def test_lock_after_wrong_passwords(srv, monkeypatch):
    monkeypatch.setattr(ui.getpass, "getpass", lambda *_: "New-Secret-1234")
    c = Client(srv)
    for _ in range(ui.MAX_FAILS):
        assert c.login("client", "wrong-password")[0] == 401
    assert c.login("client", VIEW_PW)[0] == 429                         # even the right one has to wait
    assert c.login("boss", ADMIN_PW)[0] == 200                          # other accounts are not affected
    for k in [k for k in ui.FAILS if k.startswith("user:client")]:
        ui.FAILS[k] = (5, 0)                                            # 15 minutes later
    assert c.login("client", VIEW_PW)[0] == 200
    for _ in range(ui.MAX_FAILS):
        c.login("client", "wrong-password")
    assert c.login("client", VIEW_PW)[0] == 429 and ui.add_admin("client") == 0
    assert c.login("client", "New-Secret-1234")[0] == 200               # a new password from the terminal ends the lock


def test_idle_logout_counts_only_real_activity(client):
    key = next(iter(k for k, x in ui.SESSIONS.items() if x["user"] == "client"))
    ui.SESSIONS[key]["last"] -= ui.IDLE_SECONDS - 60
    before = ui.SESSIONS[key]["last"]
    assert client("/api/monitor")[0] == 200 and ui.SESSIONS[key]["last"] == before          # a page that refreshes itself
    assert client("/api/monitor", headers={"X-Sweep-Active": "1"})[0] == 200 and ui.SESSIONS[key]["last"] > before
    ui.SESSIONS[key]["last"] -= ui.IDLE_SECONDS + 1
    assert client("/api/monitor", headers={"X-Sweep-Active": "1"})[0] == 401
    assert key not in ui.SESSIONS


def test_admin_manages_users(srv, boss, client):
    op = lambda **k: boss("/api/users", k)      # noqa: E731
    assert op(op="add", name="Team.A", group="viewer", password="short")[0] == 400
    assert op(op="add", name="../x", group="viewer", password="Temp-Pass-12345")[0] == 400
    assert op(op="add", name="Team.A", group="root", password="Temp-Pass-12345")[0] == 400
    assert op(op="add", name="Team.A", group="viewer", password="Temp-Pass-12345")[0] == 200
    assert op(op="add", name="team.a", group="viewer", password="Temp-Pass-12345")[0] == 409
    t = Client(srv)
    assert t.login("team.a", "Temp-Pass-12345")[0] == 200 and t("/api/me")[1]["must_change"]
    assert t("/api/overview")[0] == 403                                 # first choose a password
    assert t("/api/password", {"old": "Temp-Pass-12345", "new": "Temp-Pass-12345"})[0] == 400
    assert t("/api/password", {"old": "nope", "new": "My-Own-Secret-1"})[0] == 400
    assert t("/api/password", {"old": "Temp-Pass-12345", "new": "My-Own-Secret-1"})[0] == 200 and t("/api/overview")[0] == 200
    assert op(op="group", name="client", group="admin")[0] == 200 and client("/api/me")[0] == 401
    assert client.login("client", VIEW_PW)[0] == 200 and client("/api/settings")[0] == 200
    assert op(op="disable", name="client")[0] == 200 and client("/api/me")[0] == 401 and client.login("client", VIEW_PW)[0] == 401
    assert op(op="enable", name="client")[0] == 200 and client.login("client", VIEW_PW)[0] == 200
    assert op(op="reset", name="client", password="Another-Temp-77")[0] == 200 and client("/api/me")[0] == 401 and client.login("client", VIEW_PW)[0] == 401
    assert op(op="delete", name="team.a")[0] == 200 and t("/api/me")[0] == 401
    assert "hash" not in json.dumps(boss("/api/users")) and "salt" not in json.dumps(boss("/api/users"))


def test_last_admin_stays(boss):
    for k in ({"op": "delete"}, {"op": "disable"}, {"op": "group", "group": "viewer"}):
        assert boss("/api/users", {"name": "boss", **k})[0] == 409
    assert boss("/api/users")[1]["users"][0]["group"] == "admin"


def test_user_file_and_audit(srv, boss):
    boss("/api/users", {"op": "add", "name": "x9", "group": "viewer", "password": "Temp-Pass-12345"})
    boss("/api/action", {"kind": "check"})
    Client(srv).login("Temp-Pass-typed-as-name", "whatever-12345")
    assert os.stat(ui.USERS_FILE).st_mode & 0o777 == 0o600
    for text in (ui.USERS_FILE.read_text(), ui.AUDIT.read_text()):
        assert "Temp-Pass" not in text and ADMIN_PW not in text and "temp-pass" not in text
    log = [json.loads(x) for x in ui.AUDIT.read_text().splitlines()]
    assert {"login", "user add", "run", "login failed"} <= {x["event"] for x in log}
    assert next(x for x in log if x["event"] == "run")["user"] == "boss"


def test_damaged_user_file_lets_nobody_in(srv, boss):
    ui.USERS_FILE.write_text("{broken")
    assert boss("/api/overview")[0] == 500 and Client(srv).login("boss", ADMIN_PW)[0] == 500
    assert ui.USERS_FILE.read_text() == "{broken"


def test_add_admin_from_the_terminal(srv, monkeypatch, capsys):
    c = Client(srv)
    c.login("client", VIEW_PW)
    ans = iter(["New-Secret-1234", "different", "New-Secret-1234", "New-Secret-1234"])
    monkeypatch.setattr(ui.getpass, "getpass", lambda *_: next(ans))
    assert ui.add_admin("client") == 1 and ui.add_admin("Client") == 0
    assert c("/api/me")[0] == 401                                       # works while the UI runs
    assert c.login("client", "New-Secret-1234")[0] == 200 and c("/api/me")[1]["role"] == "admin"
    ui.USERS_FILE.unlink()
    assert c("/api/me")[0] == 401
    st, d = c.login("client", "New-Secret-1234")
    assert st == 403 and "--add-admin" in d["detail"]


def test_a_refused_request_does_not_break_the_connection(srv):
    c = http.client.HTTPConnection("127.0.0.1", srv)
    for _ in range(3):
        c.request("POST", "/api/action", json.dumps({"kind": "check", "pad": "x" * 500}), {"X-Requested-With": "sweep-ui"})
        r = c.getresponse()
        assert r.status == 401 and r.read()
    c.close()


def test_demo_has_no_login_and_a_viewer_preview():
    s = ui.make_server("127.0.0.1", 0, demo=True)
    threading.Thread(target=s.serve_forever, daemon=True).start()
    try:
        c = Client(s.server_address[1])
        assert c("/api/me")[1]["role"] == "admin" and c("/api/settings")[0] == 200 and c("/api/users")[0] == 200
        c.cookie = "sweep_demo_role=viewer"
        assert c("/api/me")[1]["role"] == "viewer" and c("/api/settings")[0] == 403 and c("/api/overview")[0] == 200
    finally:
        s.shutdown()
        s.server_close()


def test_a_live_ui_always_has_a_login(srv):
    s = ui.make_server("127.0.0.1", 0)
    try:
        assert ui.STATE["auth"] and not ui.STATE["demo"]
    finally:
        s.server_close()
    ui.STATE["demo"] = True


@pytest.mark.skipif(not shutil.which("openssl"), reason="needs openssl")
def test_https(tmp_path, monkeypatch):
    monkeypatch.setattr(ui, "USERS_FILE", tmp_path / "u.json")
    monkeypatch.setattr(ui, "AUDIT", tmp_path / "a.jsonl")
    monkeypatch.setattr(ui, "HASH_ROUNDS", 1000)
    subprocess.run(["openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "2", "-subj", "/CN=localhost", "-addext", "subjectAltName=IP:127.0.0.1",
                    "-keyout", str(tmp_path / "k.pem"), "-out", str(tmp_path / "c.pem")], check=True, capture_output=True)
    s = ui.make_server("127.0.0.1", 0, demo=True, auth=True, cert=str(tmp_path / "c.pem"), key=str(tmp_path / "k.pem"))
    threading.Thread(target=s.serve_forever, daemon=True).start()
    try:
        with ui.edit_users() as u:
            u["boss"] = {"group": "admin", "disabled": False, **ui._password_entry(ADMIN_PW, False)}
        c = Client(s.server_address[1], ssl.create_default_context(cafile=str(tmp_path / "c.pem")))
        assert c.login("boss", ADMIN_PW)[0] == 200 and "Secure" in c.set_cookie and c("/api/overview")[0] == 200
    finally:
        s.shutdown()
        s.server_close()
        ui.STATE.update(demo=False, auth=True, tls=False, cert=None)


def make_cert(d, name, days):
    subprocess.run(["openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", str(days), "-subj", "/CN=sweep-test", "-addext", "subjectAltName=IP:127.0.0.1,DNS:sweep.test",
                    "-keyout", str(d / f"{name}.key"), "-out", str(d / f"{name}.pem")], check=True, capture_output=True)
    (d / f"{name}.key").chmod(0o600)
    return d / f"{name}.pem", d / f"{name}.key"


@pytest.mark.skipif(not shutil.which("openssl"), reason="needs openssl")
def test_certificate_page(tmp_path):
    c, k = make_cert(tmp_path, "a", 20)
    c2, k2 = make_cert(tmp_path, "b", 400)
    s = ui.make_server("127.0.0.1", 0, cert=str(c), key=str(k))
    try:
        i = ui.https_info()
        assert i["on"] and i["days"] == 19 and i["self_signed"] and i["subject"] == "sweep-test" and i["names"] == ["127.0.0.1", "sweep.test"]
        assert i["match"] == "yes" and i["key_private"] and i["mode"] == "600" and not i["changed"] and not i["problem"]
        assert ui.me(ui._who("x", "boss", "admin"))["cert_days"] == 19 and "cert_days" not in ui.me(ui._who("x", "client", "viewer"))
        assert "PRIVATE" not in json.dumps(i) and k.read_text().splitlines()[1] not in json.dumps(i)
        k.chmod(0o644)
        assert not ui.https_info()["key_private"]
        shutil.copyfile(c2, c)                                          # replaced while the UI runs: only the certificate, then also the key
        i = ui.https_info()
        assert i["changed"] and i["match"] == "no" and i["days"] == 19 and i["new_until"] > i["until"]
        shutil.copyfile(k2, k)
        assert ui.https_info()["match"] == "yes"
        c.write_text("broken")
        assert "cannot be read" in ui.https_info()["problem"]
        c.unlink()
        assert "missing" in ui.https_info()["problem"]
    finally:
        s.server_close()
        ui.STATE.update(demo=False, auth=True, tls=False, cert=None)
    assert ui.https_info()["on"] is False and ui.cert_days() is None


def test_only_admins_reset_the_counters(client, boss, monkeypatch):
    monkeypatch.setitem(ui._DEMO_COUNTERS, "since", "")
    assert client("/api/counters/reset", {})[0] == 403 and boss("/api/counters/reset", {}, csrf=False)[0] == 403


def test_purge_is_for_admins(client, boss):
    assert client("/api/purge")[0] == 403 and client("/api/action", {"kind": "purge", "params": {}})[0] == 403 and boss("/api/purge")[0] == 200


def test_certificate_page_is_for_admins(client, boss):
    assert client("/api/https")[0] == 403 and boss("/api/https")[1]["on"]


def test_roles_are_called_admin_and_viewer(client, boss):
    assert boss("/api/users")[1]["groups"] == {"admin": "Admin", "viewer": "Viewer"}
    assert client("/api/me")[1]["group"] == "Viewer" and boss("/api/me")[1]["group"] == "Admin"
    assert "Viewer role" in json.dumps(client("/api/settings")[1]) and "<th>Role</th>" in ui.APP_JS and "<th>Group</th>" not in ui.APP_JS


@pytest.fixture
def home(tmp_path, monkeypatch):
    """The folders of the UI in a temporary root."""
    for n, p in {"ROOT": "", "UI_DIR": "settings", "OLD_APP": "app", "USERS_FILE": "settings/ui_users.json", "CERT_FILE": "settings/sweep_certificate.pem", "KEY_FILE": "settings/sweep_key.pem",
                 "AUDIT": "settings/logs/ui_audit.jsonl", "OLD_UI": "ui", "OLD_USERS": "env/ui_users.json", "OLD_LOGS": "logs"}.items():
        monkeypatch.setattr(ui, n, tmp_path / p)
    monkeypatch.setitem(ui.STATE, "auth", True)
    monkeypatch.setitem(ui.STATE, "demo", False)
    (tmp_path / "env").mkdir()
    (tmp_path / "logs").mkdir()
    return tmp_path


USERS = {"version": 1, "users": {"boss": {"group": "admin", "hash": "h", "salt": "s", "epoch": "e", "last_login": 5}}}


def test_the_files_of_older_versions_are_moved_once(home, capsys):
    (home / "env/ui_users.json").write_text(json.dumps(USERS))
    (home / "logs/ui_audit.jsonl").write_text("old\n")
    (home / "logs/sweep_ui.out").write_text("out\n")
    (home / "logs/sweep_ui.pid").write_text("999999999")
    (home / "settings/logs").mkdir(parents=True)
    (home / "settings/logs/ui_audit.jsonl").write_text("new\n")
    ui.move_old_files()
    assert ui.load_users() == USERS["users"] and ui.USERS_FILE.stat().st_mode & 0o777 == 0o600 and (home / "settings").stat().st_mode & 0o777 == 0o700
    assert (home / "env/ui_users.json.old").exists() and not (home / "env/ui_users.json").exists() and not (home / "logs").exists()
    assert ui.AUDIT.read_text() == "old\nnew\n" and (home / "settings/logs/sweep_ui.out").read_text() == "out\n"
    capsys.readouterr()
    ui.move_old_files()                                                      # nothing left to do
    (home / "env/ui_users.json").write_text(json.dumps({"version": 1, "users": {}}))
    ui.move_old_files()
    assert capsys.readouterr().out == "" and ui.load_users() == USERS["users"]        # the users in settings/ are never overwritten


def test_the_folder_of_8_34_is_moved_once(home, capsys):
    (home / "ui/logs").mkdir(parents=True)
    (home / "ui/ui_users.json").write_text(json.dumps(USERS))
    (home / "env/ui_users.json").write_text(json.dumps({"version": 1, "users": {}}))           # the newer file wins
    (home / "ui/logs/ui_audit.jsonl").write_text("old\n")
    (home / "ui/sweep_certificate.pem").write_text("c")
    ui.move_old_files()
    assert not ui.CERT_FILE.exists() and (home / "ui/sweep_certificate.pem").exists()         # a certificate without its key stays
    (home / "ui/sweep_key.pem").write_text("k")
    (home / "ui/sweep_key.pem").chmod(0o600)
    ui.move_old_files()
    assert ui.CERT_FILE.read_text() == "c" and ui.KEY_FILE.read_text() == "k" and ui.KEY_FILE.stat().st_mode & 0o777 == 0o600
    assert ui.load_users() == USERS["users"] and ui.AUDIT.read_text() == "old\n" and [p.name for p in (home / "ui").iterdir()] == ["ui_users.json.old"]


def test_damaged_old_users_stop_the_start(home, capsys):
    (home / "logs/other.txt").write_text("mine")
    for bad in ("{", "[]", '{"users": {"boss": {"group": "admin"}}}'):
        (home / "env/ui_users.json").write_text(bad)
        with pytest.raises(ValueError, match="damaged"):
            ui.move_old_files()
        assert (home / "env/ui_users.json").read_text() == bad and not ui.USERS_FILE.exists()
    (home / "env/ui_users.json").unlink()
    ui.move_old_files()
    assert (home / "logs/other.txt").exists()                                # files that are not of the UI stay


@pytest.mark.skipif(not shutil.which("openssl"), reason="needs openssl")
def test_the_certificate_is_checked_before_the_start(home, capsys):
    (home / "settings").mkdir()
    a = type("A", (), {"demo": False, "http": False})()
    assert not ui._ready(a)
    text = capsys.readouterr().err
    assert "settings/sweep_certificate.pem and settings/sweep_key.pem are missing" in text and ui.MAKE_CERT in text and "--http" in text
    subprocess.run(["bash", "-c", ui.MAKE_CERT.replace("$(hostname -I | cut -d' ' -f1)", "127.0.0.1")], cwd=home, check=True, capture_output=True)      # the command we show works
    assert ui.cert_problem() is None and ui._ready(a) and ui.KEY_FILE.stat().st_mode & 0o777 == 0o600 and ui._expiry_note() == ""
    _, k = make_cert(home, "x", 5)
    good = ui.KEY_FILE.read_bytes()
    ui.KEY_FILE.write_bytes(k.read_bytes())
    assert "does not belong" in ui.cert_problem()
    subprocess.run(["openssl", "rsa", "-aes256", "-passout", "pass:abcd", "-in", str(k), "-out", str(ui.KEY_FILE)], check=True, capture_output=True)
    assert "passphrase" in ui.cert_problem()
    ui.KEY_FILE.write_text("junk")
    assert "settings/sweep_key.pem is damaged" in ui.cert_problem()
    ui.KEY_FILE.write_bytes(good)
    ui.CERT_FILE.write_bytes((home / "x.pem").read_bytes())
    assert "expires in 4 day" in ui._expiry_note()
    ui.CERT_FILE.unlink()
    assert "settings/sweep_certificate.pem is missing" in ui.cert_problem()
    a.http = True
    assert ui._ready(a)


def test_the_cert_flags_are_gone():
    with pytest.raises(SystemExit) as e:
        ui.main(["--cert", "x.pem"])
    assert e.value.code == 2
