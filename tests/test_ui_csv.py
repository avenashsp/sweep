"""sweep_ui.py: docs/ and manifest/ in the File Explorer, CSV files as a table with edit and save. Real files and HTTP requests, no database."""
import hashlib
import json
import random
import urllib.parse

import pytest

import engine.pipeline.sweep_layers as sl
import sweep_ui as ui
from test_ui_explorer import ls, post, repo, req, srv, trash, up  # noqa: F401 (fixtures)

LIST = "track,schema,table,promote_mode,conflict_policy,enabled,kind,parent\r\noracle,bcs,bank,upsert,source_wins,true,table,\r\noracle,bcs,acct,upsert,source_wins,true,table,\r\n"


def view(s, fid, **q):
    return req(s, "GET", "/api/csv?" + urllib.parse.urlencode({"id": fid, **q}))[1]


def save(s, fid, changed=(), deleted=(), added=(), sha=None):
    return req(s, "POST", "/api/explorer/csv", {"id": fid, "sha": sha or view(s, fid)["sha"], "changed": changed, "deleted": deleted, "added": added})


@pytest.fixture
def files(repo):  # noqa: F811
    for n, text in {"docs/web_ui.md": "# UI", "manifest/silver_tables.csv": LIST, "track_oracle/outputs/meta/c.csv": 'a,b,c\n"001",x,"say ""hi"""\n002,,"two\nlines"\n\n003,"","é"'}.items():
        p = repo / n
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_bytes(text.encode("utf-8"))
    return repo


C = "x-oracle-out:meta/c.csv"


def test_docs_are_read_only_and_layers_can_be_changed(srv, files):  # noqa: F811
    t = req(srv, "GET", "/api/explorer/tree")[1]
    assert {"MANIFEST", "DOCS"} <= {g["title"] for g in t["groups"]} and t["roots"]["x-docs"] == "docs" and ls(srv, "x-docs:") == ["web_ui.md"]
    assert req(srv, "GET", "/api/explorer/list?dir=x-docs%3A")[1]["readonly"] is True and req(srv, "GET", "/api/explorer/list?dir=x-layers%3A")[1]["readonly"] is False
    assert req(srv, "GET", "/api/file?id=x-docs:web_ui.md")[1]["text"] == "# UI"
    assert up(srv, "x-docs:", "new.md")[0] == 403 and up(srv, "x-docs:", "web_ui.md", replace=1)[0] == 403
    r = post(srv, "delete", "x-docs:web_ui.md")[1]
    assert r["done"] == 0 and "read-only" in r["errors"][0]["why"] and (files / "docs/web_ui.md").read_text() == "# UI"
    (files / "docs/t.csv").write_text("a\n1\n")
    assert view(srv, "x-docs:t.csv")["editable"] is False and save(srv, "x-docs:t.csv", changed=[[2, ["9"]]])[0] == 403
    assert up(srv, "x-layers:", "gold_tables.csv")[0] == 200 and up(srv, "x-layers:", "a.py")[0] == 400 and post(srv, "delete", "x-layers:gold_tables.csv")[1]["done"] == 1


def test_only_the_changed_rows_are_written_new(srv, files):  # noqa: F811
    p = files / "track_oracle/outputs/meta/c.csv"
    p.chmod(0o640)
    before = p.read_bytes()
    d = view(srv, C)
    assert d["header"] == ["a", "b", "c"] and d["rows"] == [[2, "001", "x", 'say "hi"'], [3, "002", "", "two\nlines"], [5, "003", "", "é"]] and d["editable"] and "overwrite" in d["note"]
    code, r = save(srv, C, changed=[[2, ["0012", "x", 'a,"b"']]], added=[["00004", "2026-01-02", " s "]])
    assert code == 200, r
    assert p.read_bytes().decode() == 'a,b,c\n"0012",x,"a,""b"""\n002,,"two\nlines"\n\n003,"","é"\n"00004",2026-01-02," s "'          # quotes as in the first row, no line end at the end
    assert p.stat().st_mode & 0o777 == 0o640
    old = trash(srv)[0]
    assert old["why"] == "replaced" and old["from"] == C
    assert '"file edited"' in ui.AUDIT.read_text() and '"changed": 1' in ui.AUDIT.read_text()
    assert post(srv, "restore", old["id"])[1]["done"] == 1 and p.read_bytes() == before
    assert save(srv, C, deleted=[2, 3])[0] == 200 and p.read_bytes().decode() == 'a,b,c\n\n003,"","é"'


def test_windows_files_other_delimiters_and_encodings_stay_as_they_are(srv, files):  # noqa: F811
    p = files / "track_oracle/outputs/meta/w.csv"
    for data, change, want in (
            (b"\xef\xbb\xbfa;b\r\n1;2,5\r\n3;4\r\n", [2, ["1", "3,5"]], b"\xef\xbb\xbfa;b\r\n1;3,5\r\n3;4\r\n"),
            (b"a|b\n1|\xe9\n", [2, ["1", "\u00fc"]], b"a|b\n1|\xfc\n"),
            (b"a,b,c\n1,2\n", [2, ["1", "2", "3"]], b"a,b,c\n1,2,3\n"),
            (b"a\n1\n2\n", [2, [""]], b'a\n""\n2\n'),
            (b"a,b\n1,2,3\n", [2, ["1", "2", "4"]], b"a,b\n1,2,4\n")):
        p.write_bytes(data)
        assert save(srv, "x-oracle-out:meta/w.csv", changed=[change])[0] == 200 and p.read_bytes() == want
    p.write_bytes(b"a|b\n1|\xe9\n")
    code, r = save(srv, "x-oracle-out:meta/w.csv", changed=[[2, ["1", "\u20ac"]]])
    assert code == 400 and "not UTF-8" in r["detail"] and p.read_bytes() == b"a|b\n1|\xe9\n"
    p.with_suffix(".tsv").write_bytes(b"a,x\tb\n1\t2\n")
    assert view(srv, "x-oracle-out:meta/w.tsv")["header"] == ["a,x", "b"]


def test_a_save_is_refused(srv, files, monkeypatch):  # noqa: F811
    p = files / "track_oracle/outputs/meta/c.csv"
    d, before = view(srv, C), p.read_bytes()
    for kw in ({}, {"changed": [[2, ["001", "x", 'say "hi"']]]}, {"changed": [[1, ["x", "y", "z"]]]}, {"changed": [[4, ["1", "2", "3"]]]}, {"changed": [[2, ["1"]]]}, {"changed": [[2, ["1", "2", "3", "4"]]]},
               {"changed": [[2, ["1", "2", 3]]]}, {"changed": [[2, ["1", "2", "\0"]]]}, {"added": [["1"]]}, {"deleted": [99]}, {"deleted": ["x"]}, {"deleted": [2], "changed": [[2, ["1", "2", "3"]]]}, {"changed": 5}):
        assert save(srv, C, **kw)[0] == 400, kw
    for fid, code in (("x-oracle-out:meta/none.csv", 404), ("x-oracle-out:pre_load", 404), ("x-oracle-in:dump.sql", 404), ("x-oracle-out:../../env/a.csv", 400), ("rep-oracle:a.csv", 400)):
        assert save(srv, fid, deleted=[2], sha="x")[0] == code, fid
    monkeypatch.setattr(ui, "jobs", lambda: [{"name": "LOAD_1", "alive": True}])
    code, r = save(srv, C, deleted=[2])
    assert code == 409 and "LOAD_1" in r["detail"]
    monkeypatch.setattr(ui, "jobs", lambda: [])
    assert p.read_bytes() == before and trash(srv) == []
    p.write_bytes(before + b"\n9,9,9\n")                                       # a step wrote the file meanwhile
    code, r = save(srv, C, deleted=[2], sha=d["sha"])
    assert code == 409 and "changed on the server" in r["detail"] and p.read_bytes() == before + b"\n9,9,9\n"
    p.write_bytes(b"a,b\n\0,1\n")
    assert "cannot be shown as a table" in view(srv, C)["error"]


def test_a_wrong_table_list_is_not_saved(srv, files):  # noqa: F811
    p, f = files / "manifest/silver_tables.csv", "x-layers:silver_tables.csv"
    row = lambda *a: ["oracle", "bcs", "bank", "upsert", "source_wins", "true", "table", "", *a][:8]  # noqa: E731
    bad = [row(), ["oracle", "bcs", "", "upsert", "source_wins", "true", "table", ""], ["orcl", "bcs", "x", "upsrt", "source_wins", "yess", "table", ""], ["oracle", "bcs", "p1", "upsert", "source_wins", "true", "partition", "bcs.p"]]
    code, r = save(srv, f, added=bad)
    assert code == 400 and p.read_bytes().decode() == LIST
    for text in ("New row 1: bcs.bank: duplicate row", "New row 2: schema and table must be filled in", "New row 3: bcs.x: unknown track 'orcl'", "New row 3: bcs.x: unknown promote_mode 'upsrt'", "New row 3: enabled must be", "New row 4: bcs.p1: parent bcs.p"):
        assert text in r["detail"]
    r = save(srv, f, deleted=[2], changed=[[3, ["oracle", "bcs", "acct", "x", "source_wins", "true", "table", ""]]])[1]
    assert r["detail"].startswith("Row 3: bcs.acct: unknown promote_mode")         # the number on the page, not the one after the delete
    good = ["oracle", "bcs", "p", "upsert", "source_wins", "true", "partitioned", ""]
    assert save(srv, f, changed=[[2, ["oracle", "bcs", "bank", "insert_only", "source_wins", "false", "table", ""]]], added=[good, bad[3]])[0] == 200
    assert p.read_bytes().decode() == LIST.replace("bank,upsert,source_wins,true", "bank,insert_only,source_wins,false") + ",".join(good) + "\r\n" + ",".join(bad[3]) + "\r\n"
    o = files / "manifest/silver_objects.csv"
    o.write_text("object_type,schema,name,reads,source,enabled,note\nview,bcs,v,bcs.bank,oracle_dump,true,\n")
    assert "unknown object_type 'vieww'" in save(srv, "x-layers:silver_objects.csv", changed=[[2, ["vieww", "bcs", "v", "", "fe", "true", ""]]])[1]["detail"]
    (files / "manifest/x.draft.csv").write_text("a\n1\n")
    assert save(srv, "x-layers:x.draft.csv", changed=[[2, ["2"]]])[0] == 200     # only the two lists have rules


def test_the_rules_are_the_ones_of_the_engine():
    rows = [dict(track="oracle", schema="a", table="t", promote_mode="upsert", conflict_policy="source_wins", kind="table")] * 2
    with pytest.raises(sl.LayerError, match="m: a.t: duplicate row"):
        sl.validate_manifest_rows(rows, "m")
    assert sl.manifest_row_problems(rows) == [(1, "a.t: duplicate row (track oracle)")] and sl.manifest_row_problems(rows[:1]) == []


def test_random_edits_read_back_and_leave_the_other_rows_alone(srv, files):  # noqa: F811
    rnd, p = random.Random(3), files / "track_oracle/outputs/meta/r.csv"
    word = lambda: "".join(rnd.choice('ab0 ,;"\n\r\té|') for _ in range(rnd.randint(0, 6)))  # noqa: E731
    for k in range(60):
        eol, delim = rnd.choice(["\n", "\r\n"]), rnd.choice(",;|")
        recs = [[word() for _ in range(3)] for _ in range(6)]
        raw = [ui._csv_line(r, [rnd.random() < .4 or i == 0 for i in range(3)], delim, eol) for r in recs]
        p.write_bytes((f"a{delim}b{delim}c{eol}" + "".join(raw)).encode("utf-8"))
        d = view(srv, "x-oracle-out:meta/r.csv")
        assert [r[1:] for r in d["rows"]] == recs, k
        i, new = rnd.randrange(6), [word() + "x" for _ in range(3)]
        gone = (i + 1) % 6
        code, r = save(srv, "x-oracle-out:meta/r.csv", changed=[[d["rows"][i][0], new]], deleted=[d["rows"][gone][0]], added=[new])
        assert code == 200, (k, r)
        got = p.read_bytes().decode("utf-8")
        assert all(raw[j] in got for j in range(6) if j not in (i, gone))
        assert [r[1:] for r in view(srv, "x-oracle-out:meta/r.csv")["rows"]] == [new if j == i else r for j, r in enumerate(recs) if j != gone] + [new]


def test_a_large_file_is_shown_in_parts(srv, files, monkeypatch):  # noqa: F811
    monkeypatch.setattr(ui, "CSV_EDIT_MAX", 5000)
    p, f = files / "track_oracle/outputs/meta/big.csv", "x-oracle-out:meta/big.csv"
    rows = [[str(i), f'n "{i}"\nx', "é" * (i % 5)] for i in range(1800)]
    p.write_bytes(("id,name,c\n" + "".join(ui._csv_line(r, [False] * 3, ",", "\n") for r in rows)).encode("utf-8"))
    got, at, n, pages = [], 0, 0, 0
    while True:
        d = view(srv, f, at=at, n=n)
        got += d["rows"]
        pages += 1
        assert d["big"] and d["header"] == ["id", "name", "c"] and not d["editable"]
        if not d["next"]:
            break
        at, n = d["next"]
    assert [r[1:] for r in got] == rows and [r[0] for r in got] == list(range(2, 1802)) and pages == 4
    assert [r[1] for r in view(srv, f, q='N "1799"')["rows"]] == ["1799"]
    assert save(srv, f, deleted=[2], sha=hashlib.sha256(p.read_bytes()).hexdigest())[0] == 413 and trash(srv) == [] and d["can"]


def test_reports_are_read_only_and_a_viewer_gets_no_file(srv, files, monkeypatch):  # noqa: F811
    (files / "track_oracle/reports").mkdir()
    (files / "track_oracle/reports/r.csv").write_text("a,when\n1,2026-01-02 10:00:00\n")
    d = view(srv, "rep-oracle:r.csv")
    assert d["rows"] == [[2, "1", "2026-01-02 10:00:00"]] and d["editable"] is False       # no change of the time zone in a file
    who = ui.argparse.Namespace(user="v", role="viewer", must_change=False)
    with pytest.raises(ui.HttpError):
        ui.viewer_get("/api/csv", {"id": "rep-oracle:r.csv"}, who)


def test_demo(monkeypatch):
    monkeypatch.setitem(ui.STATE, "demo", True)
    f = "x-layers:gold_tables.csv"
    d = ui.csv_view({"id": f})
    who = ui.argparse.Namespace(user="t", role="admin", ip="-")
    monkeypatch.setattr(ui, "audit", lambda *a, **k: None)
    assert d["editable"] and ui.csv_save({"id": f, "sha": d["sha"], "changed": [[2, [*d["rows"][0][1:4], "insert_only", *d["rows"][0][5:]]]]}, who)["ok"] is True
    assert ui.csv_view({"id": f})["rows"][0][4] == "insert_only" and ui.explorer_list({"dir": "x-docs:"})["files"]
    assert json.dumps(ui._api_get("/api/csv", {"id": "rep-oracle:a.csv"}, who))
