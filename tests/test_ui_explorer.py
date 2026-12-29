"""sweep_ui.py: File Explorer. Real files in a temporary folder, real HTTP requests, no database."""
import http.client
import io
import json
import threading
import urllib.parse
import zipfile

import pytest

import sweep_ui as ui


@pytest.fixture
def repo(tmp_path, monkeypatch):
    for n, text in {"track_oracle/inputs/dump.sql": "create table a;", "track_vsam/inputs/copybooks/ACCT.cpy": "01 A.", "track_vsam/inputs/copybooks/BANK": "01 B.", "track_oracle/outputs/pre_load/silver/a.sql": "a",
                    "track_oracle/outputs/other/x.bin": "\0", "fe_ddl/FE1_a.sql": "select 1;", "fe_ddl/.hidden": "h", "data_models/DM01.py": "print(1)", "data_models/config/c.csv": "1", "env/sweep.env": "secret"}.items():
        p = tmp_path / n
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_text(text)
    monkeypatch.setattr(ui, "BASE_DIR", tmp_path)
    monkeypatch.setattr(ui, "AUDIT", tmp_path / "audit.jsonl")
    monkeypatch.setattr(ui, "jobs", lambda: [])
    return tmp_path


@pytest.fixture
def srv(repo):
    s = ui.make_server("127.0.0.1", 0, auth=False)
    threading.Thread(target=s.serve_forever, daemon=True).start()
    yield s
    s.shutdown()
    s.server_close()


def req(s, method, path, body=None, headers=None, raw=False):
    c = http.client.HTTPConnection("127.0.0.1", s.server_address[1], timeout=20)
    c.request(method, path, body if raw or body is None else json.dumps(body), {"X-Requested-With": "sweep-ui", **(headers or {})})
    r = c.getresponse()
    data = r.read()
    c.close()
    return r.status, json.loads(data) if "json" in r.headers["Content-Type"] else data


def up(s, d, path, data=b"x", replace=0, **k):
    return req(s, "POST", "/api/explorer/upload?" + urllib.parse.urlencode({"dir": d, "path": path, "replace": replace}), data, raw=True, **k)


def ls(s, d, q=""):
    r = req(s, "GET", "/api/explorer/list?" + urllib.parse.urlencode({"dir": d, "q": q}))[1]
    return sorted([x["name"] + "/" for x in r["dirs"]] + [x["name"] for x in r["files"]])


def post(s, what, *ids):
    return req(s, "POST", "/api/explorer/" + what, {"ids": list(ids)})


def trash(s):
    return req(s, "GET", "/api/explorer/trash")[1]["items"]


def test_tree_list_view(srv):
    t = req(srv, "GET", "/api/explorer/tree")[1]
    assert [g["title"] for g in t["groups"]] == ["ORACLE", "VSAM", "MANIFEST", "FE DDL", "DATA MODELS", "DOCS"] and t["groups"][1]["roots"][0]["files"] == 2
    assert ls(srv, "x-fe:") == ["FE1_a.sql"] and ls(srv, "x-vsam-in:") == ["copybooks/"] and ls(srv, "x-vsam-in:", "acct") == ["copybooks/ACCT.cpy"]
    assert req(srv, "GET", "/api/file?id=x-models:DM01.py")[1]["text"] == "print(1)" and req(srv, "GET", "/api/file?id=x-oracle-out:other/x.bin")[1]["error"]
    assert req(srv, "GET", "/api/files/download?id=x-fe:FE1_a.sql") == (200, b"select 1;")


def test_search_in_all_folders(srv, repo):
    r = req(srv, "GET", "/api/explorer/list?dir=*&q=.py")[1]
    assert [(x["root"], x["id"], x["readonly"]) for x in r["files"] if x["name"].endswith("DM01.py")] == [("data_models", "x-models:DM01.py", False)]
    assert req(srv, "GET", "/api/explorer/list?dir=*&q=")[1]["files"] == [] and len(req(srv, "GET", "/api/explorer/list?dir=*&q=a")[1]["files"]) > 2


HEAD = 'SWEEP_MODEL = {{"name": "{n}", "inputs": {i}, "outputs": {o}, "depends_on": {d}}}\n'


def test_a_new_model_script_is_checked_before_it_is_saved(srv, repo, monkeypatch):
    from engine.evolution import sweep_models as sm
    folder = repo / "data_models"
    monkeypatch.setenv("SWEEP_MODELS_DIR", str(folder))
    (folder / "DM01.py").unlink()
    (folder / "DM01_a.py").write_text(HEAD.format(n="dm01_a", i=["s.src"], o=["s.a"], d=[]))
    (folder / "DM02_b.py").write_text(HEAD.format(n="dm02_b", i=["s.a"], o=["s.b"], d=["dm01_a"]))
    monkeypatch.setattr(sm, "loaded_tables", lambda: {("s", "loaded")})

    def check(name="DM03_c.py", text=None, **h):
        code, r = req(srv, "POST", "/api/explorer/model_check", {"name": name, "text": HEAD.format(**{"n": "dm03_c", "i": ["s.b"], "o": ["s.c"], "d": ["dm02_b"], **h}) if text is None else text})
        assert code == 200, r
        return r["ok"], {c["state"] for c in r["checks"]}, " ".join(c["text"] for c in r["checks"])
    assert check()[:2] == (True, {"ok"})
    ok, st, text = check(d=[])
    assert ok and st == {"ok", "warn"} and "s.b from dm02_b, but does not wait for it" in text
    assert "does not wait" not in check(i=["s.a"])[2]                                    # dm02_b waits for dm01_a: waiting for one is enough
    for bad, word in (({"d": ["dm09_x"]}, "no model with this name"), ({"n": "dm02_b"}, "already used by DM02_b.py"), ({"o": ["s.loaded"]}, "which the loads fill"),
                      ({"text": "SWEEP_MODEL = {"}, "syntax error"), ({"text": "SWEEP_MODEL = make()"}, "literal dict"), ({"i": ["noschema"]}, "schema.table"), ({"d": ["dm03_c"]}, "cycle")):
        ok, st, text = check(**bad)
        assert not ok and "err" in st and word in text, (bad, text)
    ok, st, text = check(name="new.py", text="import sys\n")
    assert ok and "no SWEEP_MODEL header" in text and "no number" in text
    assert check(name="DM02_b.py", n="dm02_b", i=["s.a"], d=["dm01_a"])[0]               # the same file again: replaces itself
    assert not check(name="DM01_a.py", n="dm01_a", i=["s.b"], o=["s.a"], d=["dm02_b"])[0]           # it would close a circle
    for name in ("../x.py", "sub/x.py", "_x.py", "x.txt", ".x.py", ""):
        assert req(srv, "POST", "/api/explorer/model_check", {"name": name, "text": "x = 1"})[0] == 400, name
    assert sorted(p.name for p in folder.glob("*.py")) == ["DM01_a.py", "DM02_b.py"]     # nothing was saved
    monkeypatch.setattr(sm, "loaded_tables", lambda: (_ for _ in ()).throw(RuntimeError("no database")))
    assert "Writes s.c" in check()[2] and check()[1] == {"ok", "warn"}
    (folder / "DM05_bad.py").write_text("SWEEP_MODEL = {")
    assert "already have a problem" in check()[2]


def test_nothing_outside_the_folders(srv, repo):
    (repo / "fe_ddl" / "env_link").symlink_to(repo / "env")
    (repo / "fe_ddl" / "l.sql").symlink_to(repo / "env" / "sweep.env")
    assert ls(srv, "x-fe:") == ["FE1_a.sql"]
    for i in ("x-fe:../env/sweep.env", "x-fe:env_link/sweep.env", "x-fe:l.sql", "x-fe:.hidden", "x-fe:..", "x-nope:a", "env/sweep.env", "x-fe:a\\..\\b", "x-fe:a/../../env"):
        assert req(srv, "GET", "/api/files/download?" + urllib.parse.urlencode({"id": i}))[0] == 404, i
        assert post(srv, "zip", i)[0] == 400, i
        r = post(srv, "delete", i)
        assert r[0] == 200 and r[1]["done"] == 0 and r[1]["errors"], i
    for n in ("../a.sql", "/a.sql", "env_link/a.sql", "l.sql", ".a.sql", "a\\b.sql", "a/../b.sql", "", "a\n.sql", "x/.git/a.sql"):
        assert up(srv, "x-fe:", n)[0] == 400, n
    assert (repo / "env" / "sweep.env").read_text() == "secret" and len(list((repo / "env").iterdir())) == 1


def test_upload_rules(srv, repo, monkeypatch):
    assert up(srv, "x-fe:", "FE2_b.sql", b"abc")[1] == {"ok": True, "replaced": False} and (repo / "fe_ddl/FE2_b.sql").read_bytes() == b"abc"
    assert up(srv, "x-vsam-in:copybooks", "sub/NEW", b"1")[0] == 200 and (repo / "track_vsam/inputs/copybooks/sub/NEW").exists()
    assert up(srv, "x-fe:", "a.py")[0] == 400 and up(srv, "x-oracle-in:", "a.py")[0] == 400 and up(srv, "x-models:", "DM02.py")[0] == 200
    assert up(srv, "x-fe:", "FE1_a.sql", b"new")[0] == 409 and up(srv, "x-fe:", "FE1_a.sql/b.sql")[0] == 409
    assert up(srv, "x-fe:", "FE1_a.sql", b"new", 1)[1]["replaced"] and (repo / "fe_ddl/FE1_a.sql").read_bytes() == b"new"
    m = trash(srv)
    assert len(m) == 1 and m[0]["why"] == "replaced" and post(srv, "restore", m[0]["id"])[1] == {"done": 1, "errors": []}
    assert (repo / "fe_ddl/FE1_a.sql").read_text() == "select 1;" and len(trash(srv)) == 1        # the versions changed places
    assert up(srv, "x-fe:", "z.sql", headers={"X-Requested-With": "no"})[0] == 403
    r = req(srv, "POST", "/api/explorer/check", {"dir": "x-fe:", "files": [{"path": "FE1_a.sql", "size": 1}, {"path": "b.exe", "size": 1}, {"path": "c.sql", "size": 3 * 10 ** 9}]})[1]
    assert r["exists"] == ["FE1_a.sql"] and [x["path"] for x in r["refused"]] == ["b.exe", "c.sql"]
    assert req(srv, "POST", "/api/explorer/check", {"dir": "x-fe:", "files": [{"path": "a.sql", "size": 1}] * 501})[0] == 400
    monkeypatch.setattr(ui.shutil, "disk_usage", lambda p: type("U", (), {"free": 10 ** 6})())
    assert up(srv, "x-fe:", "z.sql")[0] == 507 and not (repo / "fe_ddl/z.sql").exists()


def test_cut_off_upload_leaves_nothing(srv, repo):
    with pytest.raises(ui.HttpError):
        ui.explorer_upload({"dir": "x-fe:", "path": "cut.sql"}, 100, io.BytesIO(b"only ten b").read, ui._who("t", "a", "admin"))
    assert sorted(p.name for p in (repo / "fe_ddl").iterdir()) == [".hidden", "FE1_a.sql"]


def test_delete_many_restore_purge(srv, repo):
    r = post(srv, "delete", "x-vsam-in:copybooks", "x-vsam-in:copybooks/BANK", "x-oracle-out:other", "x-fe:FE1_a.sql", "x-models:", "x-fe:gone.sql")[1]
    assert r["done"] == 3 and sorted(e["name"] for e in r["errors"]) == ["", "gone.sql"]
    assert (repo / "track_vsam/inputs/copybooks").is_dir() and ls(srv, "x-vsam-in:copybooks") == [] and not (repo / "track_oracle/outputs/other").exists()
    m = {x["name"]: x for x in trash(srv)}
    assert m["copybooks"]["files"] == 2
    (repo / "fe_ddl/FE1_a.sql").write_text("newer")
    r = post(srv, "restore", *[x["id"] for x in m.values()])[1]
    assert r["done"] == 2 and r["errors"][0]["name"] == "FE1_a.sql" and (repo / "fe_ddl/FE1_a.sql").read_text() == "newer"
    assert ls(srv, "x-vsam-in:copybooks") == ["ACCT.cpy", "BANK"] and (repo / "track_oracle/outputs/other/x.bin").exists()
    assert post(srv, "purge", "../fe_ddl")[1]["done"] == 0 and (repo / "fe_ddl").exists()
    assert post(srv, "purge", m["FE1_a.sql"]["id"])[1]["done"] == 1 and trash(srv) == []
    log = (repo / "audit.jsonl").read_text()
    assert all(w in log for w in ("file deleted", "file restored", "deleted for good"))


def test_restore_folder_merges(srv, repo):
    post(srv, "delete", "x-vsam-in:copybooks")
    (repo / "track_vsam/inputs/copybooks/BANK").write_text("newer")
    i = trash(srv)[0]["id"]
    assert "1 file(s) stay" in post(srv, "restore", i)[1]["errors"][0]["why"] and ls(srv, "x-vsam-in:copybooks") == ["ACCT.cpy", "BANK"]
    assert (repo / "track_vsam/inputs/copybooks/BANK").read_text() == "newer" and len(trash(srv)) == 1


def test_zip(srv, repo):
    (repo / "track_vsam/inputs/map.csv").write_text("m")
    r = post(srv, "zip", "x-vsam-in:copybooks", "x-vsam-in:map.csv")[1]
    code, data = req(srv, "GET", "/api/explorer/download?token=" + r["token"])
    z = zipfile.ZipFile(io.BytesIO(data))
    assert code == 200 and z.testzip() is None and sorted(z.namelist()) == ["copybooks/ACCT.cpy", "copybooks/BANK", "map.csv"] and z.read("map.csv") == b"m"
    assert req(srv, "GET", "/api/explorer/download?token=x")[0] == 404 and post(srv, "zip", "x-vsam-in:copybooks", "x-fe:FE1_a.sql")[0] == 400
    r = post(srv, "zip", "x-vsam-in:copybooks", "x-vsam-in:map.csv")[1]
    (repo / "track_vsam/inputs/map.csv").unlink()
    z = zipfile.ZipFile(io.BytesIO(req(srv, "GET", "/api/explorer/download?token=" + r["token"])[1]))
    assert "_NOT_INCLUDED.txt" in z.namelist()


def test_running_job_blocks_changes(srv, repo, monkeypatch):
    post(srv, "delete", "x-models:DM01.py")
    i = trash(srv)[0]["id"]
    monkeypatch.setattr(ui, "jobs", lambda: [{"name": "oracle_06", "alive": True}, {"name": "old", "alive": False}])
    assert up(srv, "x-fe:", "FE9_a.sql")[0] == 409 and post(srv, "delete", "x-fe:FE1_a.sql")[0] == 409 and post(srv, "restore", i)[0] == 409
    assert post(srv, "zip", "x-fe:FE1_a.sql")[0] == 200 and (repo / "fe_ddl/FE1_a.sql").exists() and req(srv, "GET", "/api/explorer/tree")[1]["busy"] == ["oracle_06"]


def test_viewer_is_refused(srv, repo):
    h = {"Cookie": "sweep_demo_role=viewer"}
    assert up(srv, "x-fe:", "FE9_a.sql", headers=h)[0] == 403 and not (repo / "fe_ddl/FE9_a.sql").exists()
    for p in ("tree", "list?dir=x-fe:", "list?dir=*&q=a", "trash", "download?token=x"):
        assert req(srv, "GET", "/api/explorer/" + p, headers=h)[0] == 403
    assert req(srv, "GET", "/api/files/download?id=x-fe:FE1_a.sql", headers=h)[0] == 403 and req(srv, "GET", "/api/sheet?id=x-fe:FE1_a.sql", headers=h)[0] == 403
    for p in ("check", "delete", "restore", "purge", "zip"):
        assert req(srv, "POST", "/api/explorer/" + p, {"ids": ["x-fe:FE1_a.sql"]}, h)[0] == 403


def test_demo_works_on_a_temporary_folder():
    s = ui.make_server("127.0.0.1", 0, demo=True)
    threading.Thread(target=s.serve_forever, daemon=True).start()
    try:
        assert "sweep_ui_demo_" in str(ui._x_base()) and ls(s, "x-fe:")
        assert req(s, "GET", "/api/sheet?id=x-vsam-in:vsam_master_mapping.xlsx")[1]["rows"][0] == [2, "ACCT.MASTER", "fintec", "account", "ACCTMAST"]
    finally:
        s.shutdown()
        s.server_close()
