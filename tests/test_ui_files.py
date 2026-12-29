"""8.58: file windows of the web UI. Text and Excel files with edit and save, tables in parts. Real files and HTTP requests, no database."""
import datetime as dt
import hashlib
import io
import random
import re
import urllib.parse
import zipfile

import openpyxl
import pytest
from openpyxl.chart import BarChart, Reference
from openpyxl.styles import Font
from openpyxl.worksheet.datavalidation import DataValidation

import sweep_ui as ui
from test_ui_explorer import repo, req, srv, trash  # noqa: F401 (fixtures)

D = "x-oracle-out:m/"


@pytest.fixture
def box(repo):  # noqa: F811
    p = repo / "track_oracle/outputs/m"
    p.mkdir(parents=True)
    return p


def text(s, fid):
    return req(s, "GET", "/api/text?" + urllib.parse.urlencode({"id": fid}))[1]


def save(s, fid, new, sha=None, **q):
    return req(s, "POST", "/api/explorer/text?" + urllib.parse.urlencode({"id": fid, "sha": sha or text(s, fid).get("sha", "x"), **q}), new.encode("utf-8"), raw=True)


# ---------------------------------------------------------------- text
@pytest.mark.parametrize("data, old, new, want", [
    (b"a\nb\n", "b", "b2", b"a\nb2\n"), (b"\xef\xbb\xbfa\r\n\xc3\xa9\r\n", "a", "x", b"\xef\xbb\xbfx\r\n\xc3\xa9\r\n"), (b"caf\xe9\r\nb\nc", "b", "\u00fc", b"caf\xe9\r\n\xfc\nc"),
    (b"x\ry\n\n\n", "x", "z", b"z\ry\n\n\n"), (b"", "", "new", b"new")])
def test_a_text_keeps_its_encoding_and_line_ends(srv, box, data, old, new, want):  # noqa: F811
    p = box / "a.sql"
    p.write_bytes(data)
    p.chmod(0o640)
    d = text(srv, D + "a.sql")
    assert "\ufeff" not in d["text"] and "overwrite" in d["note"]
    code, r = save(srv, D + "a.sql", d["text"].replace(old, new, 1) if old else new, d["sha"])
    assert (code, r["size"]) == (200, len(want)) and p.read_bytes() == want and p.stat().st_mode & 0o777 == 0o640
    assert trash(srv)[0]["why"] == "replaced" and trash(srv)[0]["from"] == D + "a.sql"
    log = ui.AUDIT.read_text()
    assert '"file edited"' in log and D + "a.sql" in log and "text" not in log.split("file edited")[1]


def test_a_text_is_not_saved(srv, box, repo, monkeypatch):  # noqa: F811
    p, f = box / "a.txt", D + "a.txt"
    p.write_bytes(b"caf\xe9\n")
    d = text(srv, f)
    assert save(srv, f, "caf\u00e9\n", d["sha"]) == (400, {"detail": "nothing was changed"})
    assert "not UTF-8" in save(srv, f, "\u20ac\n", d["sha"])[1]["detail"] and save(srv, f, "a\0b", d["sha"])[0] == 400 and save(srv, f, "x", "0" * 64)[0] == 409
    assert req(srv, "POST", f"/api/explorer/text?id={f}&sha={d['sha']}", b"\xff\xfe", raw=True)[0] == 400
    assert req(srv, "POST", f"/api/explorer/text?id={f}&sha={d['sha']}", b"x", raw=True, headers={"X-Requested-With": ""})[0] == 403
    monkeypatch.setattr(ui, "jobs", lambda: [{"name": "LOAD_1", "alive": True}])
    assert "LOAD_1" in save(srv, f, "x", d["sha"])[1]["detail"]
    monkeypatch.setattr(ui, "jobs", lambda: [])
    monkeypatch.setattr(ui, "EDIT_MAX", 4)
    assert "too large" in text(srv, f)["error"] and save(srv, f, "x", d["sha"])[0] == 413
    monkeypatch.undo()
    monkeypatch.setattr(ui, "BASE_DIR", repo)
    monkeypatch.setattr(ui, "jobs", lambda: [])
    (repo / "docs").mkdir(exist_ok=True)
    (repo / "docs/a.md").write_text("# A")
    (repo / "track_oracle/reports").mkdir()
    (repo / "track_oracle/reports/r.txt").write_text("r")
    (box / "n.txt").write_bytes(b"a\0b")
    for fid, code in (("x-docs:a.md", 403), ("rep-oracle:r.txt", 400), ("x-oracle-out:../../env/sweep.env", 400), (D + "none.txt", 404), (D + "n.txt", 400), ("x-oracle-out:m", 404)):
        assert "error" in text(srv, fid) and save(srv, fid, "x", hashlib.sha256(b"a\0b").hexdigest())[0] == code, fid
    assert p.read_bytes() == b"caf\xe9\n" and trash(srv) == []


def test_a_python_file_with_an_error_is_only_saved_on_request(srv, repo):  # noqa: F811
    f, p = "x-models:DM01.py", repo / "data_models/DM01.py"
    code, r = save(srv, f, "import os\n\ndef f(:\n    pass\n")
    assert code == 422 and r["detail"].startswith("line 3: ") and p.read_text() == "print(1)"
    assert save(srv, f, "import os\n\ndef f(:\n    pass\n", force=1)[0] == 200 and "def f(:" in p.read_text()
    assert save(srv, f, "raise SystemExit('never run')\n")[0] == 200 and save(srv, f, "x = '\\d'\n")[0] == 200          # parsed only, a warning is no error


def test_the_text_of_a_table_list_has_the_same_rules(srv, repo):  # noqa: F811
    p, head = repo / "manifest/gold_tables.csv", "track,schema,table,promote_mode,conflict_policy,enabled,kind,parent\n"
    p.parent.mkdir(exist_ok=True)
    p.write_text(head + "oracle,bcs,bank,upsert,source_wins,true,table,\n")
    code, r = save(srv, "x-layers:gold_tables.csv", head + "oracle,bcs,bank,upsrt,source_wins,true,table,\n")
    assert code == 400 and r["detail"].startswith("Row 2: bcs.bank: unknown promote_mode") and "upsert" in p.read_text()
    assert save(srv, "x-layers:gold_tables.csv", head + "oracle,bcs,bank,insert_only,source_wins,true,table,\n")[0] == 200


def test_the_first_request_of_a_window_says_how_many_rows_and_if_it_can_be_edited(srv, box, repo):  # noqa: F811
    for data, n in ((b"", 0), (b"a", 1), (b"a\n", 1), (b"a\nb", 2)):
        (box / "a.txt").write_bytes(data)
        d = req(srv, "GET", f"/api/file?id={D}a.txt&start=0&end=10&exact=1&count=1")[1]
        assert (d["lines"], d["editable"], d["why"]) == (n, True, "")
    (repo / "docs").mkdir(exist_ok=True)
    (repo / "docs/a.md").write_text("# A")
    d = req(srv, "GET", "/api/file?id=x-docs:a.md&count=1")[1]
    assert d["editable"] is False and "Read-only" in d["why"] and "editable" not in req(srv, "GET", "/api/file?id=x-docs:a.md")[1]


# ---------------------------------------------------------------- tables in parts
def test_a_table_comes_in_parts(srv, box):  # noqa: F811
    (box / "c.csv").write_text("a,b\n" + "".join(f"{i},x\n" for i in range(5000)))
    get = lambda **q: req(srv, "GET", "/api/csv?" + urllib.parse.urlencode({"id": D + "c.csv", **q}))[1]      # noqa: E731
    a, b, c = get(limit=2000), get(offset=2000, limit=2000), get(offset=4000)
    assert (len(a["rows"]), a["total"], a["sha"]) == (2000, 5000, b["sha"]) and b["rows"][0] == [2002, "2000", "x"] and len(c["rows"]) == 1000 and len(get()["rows"]) == 5000


# ---------------------------------------------------------------- Excel
def book(p):
    w = openpyxl.Workbook()
    s = w.active
    s.title = "Data"
    s.append(["id", "name", "amount", "day", "at", "ok", "code", "double"])
    for i in range(1, 13):
        s.append([i, f"n & <{i}> \u00e9", i * 1.5, dt.date(2026, 1, 1) + dt.timedelta(days=i), dt.datetime(2026, 1, 1, 10, 30, 15), i % 2 == 0, f"{i:03d}", f"=A{i + 1}*2"])
    s["B3"].font, s["C3"].number_format = Font(bold=True), "0.00%"
    c = BarChart()
    c.add_data(Reference(s, min_col=3, min_row=1, max_row=9))
    w.create_sheet("Chart").add_chart(c, "B2")
    n = w.create_sheet("Plain")
    n.append(["a", "b", "n"])
    for i in range(1, 11):
        n.append([f"r{i}", "x\ny" if i == 3 else "t", i])
    n.auto_filter.ref = "A1:C11"
    v = DataValidation(type="list", formula1='"x,y"')
    v.add("B5:B11")
    n.add_data_validation(v)
    w.save(p)


def sheet(s, f, name, **q):
    return req(s, "GET", "/api/sheet?" + urllib.parse.urlencode({"id": D + f, "sheet": name, **q}))[1]


def put(s, f, name, changed=(), deleted=(), added=(), sha=None):
    return req(s, "POST", "/api/explorer/sheet", {"id": D + f, "sheet": name, "sha": sha or sheet(s, f, name)["sha"], "changed": changed, "deleted": deleted, "added": added})


def test_only_the_changed_cells_of_an_excel_file_are_written(srv, box):  # noqa: F811
    p = box / "a.xlsx"
    book(p)
    before = {i: zipfile.ZipFile(p).read(i) for i in zipfile.ZipFile(p).namelist()}
    d = sheet(srv, "a.xlsx", "Data", limit=5, edit=1)
    assert d["sheets"] == ["Data", "Chart", "Plain"] and d["header"][:3] == ["id", "name", "amount"] and (d["total"], len(d["rows"]), d["editable"]) == (12, 5, True)
    assert d["rows"][1] == [3, "2", "n & <2> \u00e9", "3", "2026-01-03", "2026-01-01 10:30:15", "TRUE", "002", "=A3*2"] and d["locked"]["3"] == [7] and d["nodelete"] == ui.NO_DELETE
    row = ["2", " new\nline & <b> _x0041_", "7.25", "2026-05-06", "2026-05-06 07:08", "FALSE", "007", "=A3*2"]
    code, r = put(srv, "a.xlsx", "Data", changed=[[3, row]], added=[["99", "added", "1.50", "2026-07-01", "", "TRUE", "042", ""]])
    assert code == 200, r
    w = openpyxl.load_workbook(p)
    s = w["Data"]
    assert [c.value for c in s[3]][2:] == [7.25, dt.datetime(2026, 5, 6), dt.datetime(2026, 5, 6, 7, 8), False, "007", "=A3*2"] and s["B3"].value.startswith(" new\nline & <b> ")
    assert s["B3"].font.b and s["C3"].number_format == "0.00%" and [c.value for c in s[14]] == [99, "added", 1.5, dt.datetime(2026, 7, 1), None, True, "042", None] and s["D14"].number_format == s["D13"].number_format
    assert s.dimensions == "A1:H14" and len(w["Chart"]._charts) == 1
    after = {i: zipfile.ZipFile(p).read(i) for i in zipfile.ZipFile(p).namelist()}
    assert [i for i in before if after[i] != before[i]] == ["xl/worksheets/sheet1.xml"] and list(after) == list(before)          # nothing else in the file changed
    old, new = before["xl/worksheets/sheet1.xml"], after["xl/worksheets/sheet1.xml"]
    assert re.findall(rb'<row r="(?:4|5|13)".*?</row>', old, re.S) == re.findall(rb'<row r="(?:4|5|13)".*?</row>', new, re.S)
    assert sheet(srv, "a.xlsx", "Data")["rows"][1][1:3] == ["2", row[1]] and trash(srv)[0]["why"] == "replaced"


def test_rows_of_a_plain_sheet_can_be_deleted_and_what_points_to_them_moves(srv, box):  # noqa: F811
    p = box / "a.xlsx"
    book(p)
    assert sheet(srv, "a.xlsx", "Plain", edit=1)["nodelete"] == "" and put(srv, "a.xlsx", "Plain", changed=[[5, ["r4", "", "44"]]], deleted=[2, 3, 8], added=[["z", "", "1"]])[0] == 200
    s = openpyxl.load_workbook(p)["Plain"]
    assert [[c.value for c in r] for r in s.iter_rows()] == [["a", "b", "n"], ["r3", "x\ny", 3], ["r4", None, 44], ["r5", "t", 5], ["r6", "t", 6], ["r8", "t", 8], ["r9", "t", 9], ["r10", "t", 10], ["z", None, 1]]
    assert (s.auto_filter.ref, str(s.data_validations.dataValidation[0].sqref), s.dimensions) == ("A1:C8", "B3:B8", "A1:C9")


def test_an_excel_file_is_not_saved(srv, box, repo, monkeypatch):  # noqa: F811
    p = box / "a.xlsx"
    book(p)
    before, d = p.read_bytes(), sheet(srv, "a.xlsx", "Data")
    row = d["rows"][0][1:]
    assert "formula" in put(srv, "a.xlsx", "Data", changed=[[2, row[:7] + ["5"]]])[1]["detail"] and put(srv, "a.xlsx", "Data", deleted=[2]) == (400, {"detail": ui.NO_DELETE})
    for kw in ({}, {"changed": [[2, row]]}, {"changed": [[1, row]]}, {"changed": [[2, ["1"]]]}, {"added": [["1"]]}, {"changed": [[2, ["1", "a\x01b", *row[2:]]]]}, {"changed": [[2, ["1", "x" * 32768, *row[2:]]]]}):
        assert put(srv, "a.xlsx", "Data", **kw)[0] == 400, kw
    assert put(srv, "a.xlsx", "None", added=[row], sha=d["sha"])[0] == 400 and put(srv, "a.xlsx", "Data", added=[row], sha="0")[0] == 409
    monkeypatch.setattr(ui, "jobs", lambda: [{"name": "LOAD_1", "alive": True}])
    assert put(srv, "a.xlsx", "Data", added=[row], sha=d["sha"])[0] == 409
    monkeypatch.setattr(ui, "jobs", lambda: [])
    (repo / "track_oracle/reports").mkdir()
    (repo / "track_oracle/reports/r.xlsx").write_bytes(before)
    r = req(srv, "GET", "/api/sheet?id=rep-oracle:r.xlsx")[1]
    assert r["editable"] is False and r["sha"] == "" and r["total"] == 12
    (box / "bad.xlsx").write_bytes(b"no zip")
    assert "not a valid Excel file" in sheet(srv, "bad.xlsx", "")["error"]
    assert p.read_bytes() == before and trash(srv) == [] and [x.name for x in box.iterdir() if x.name.startswith(".")] == []


def test_files_that_a_save_could_break_are_only_shown(box):
    def change(name, fn):
        out = io.BytesIO()
        with zipfile.ZipFile(box / "a.xlsx") as z, zipfile.ZipFile(out, "w") as o:
            for i in z.namelist():
                o.writestr(i, fn(z.read(i)) if i == "xl/worksheets/sheet3.xml" else z.read(i))
            if name == "signed":
                o.writestr("_xmlsignatures/sig1.xml", "<x/>")
        (box / f"{name}.xlsx").write_bytes(out.getvalue())
        return ui._Sheet(box / f"{name}.xlsx", "Plain")
    book(box / "a.xlsx")
    good = ui._Sheet(box / "a.xlsx", "Plain").rows
    assert "signed" in change("signed", lambda b: b).why and "protected" in change("lock", lambda b: b.replace(b"</sheetData>", b'</sheetData><sheetProtection sheet="1"/>')).why
    noref = change("noref", lambda b: re.sub(rb'(<(?:c|row)) r="[^"]*"', rb"\1", b))
    assert "cannot be edited" in noref.why and noref.rows == good
    merged = change("merged", lambda b: b.replace(b"</sheetData>", b'</sheetData><mergeCells count="1"><mergeCell ref="A3:B4"/></mergeCells>'))
    assert merged.locked == {3: [1], 4: [0, 1]} and merged.no_delete(box / "merged.xlsx") == ui.NO_DELETE
    x = change("prefix", lambda b: re.sub(rb"<(/?)(\w)", rb"<\1x:\2", b.replace(b"xmlns=", b"xmlns:x=")))
    assert "cannot be edited" in x.why and [r[0] for _, r in x.rows] == [r[0] for _, r in good]


def test_random_edits_of_an_excel_file_read_back(srv, box):  # noqa: F811
    rnd = random.Random(5)
    word = lambda: rnd.choice(["", "0", "-1.5", "007", "1e5", "TRUE", "2026-02-03", "12:30"]) if rnd.random() < .4 else "".join(rnd.choice("ab <&>\"'\n\t\u00e9\U0001f600_x0") for _ in range(rnd.randint(0, 6)))      # noqa: E731
    for k in range(60):
        w = openpyxl.Workbook()
        s = w.active
        s.append(["a", "b", "c"])
        for _ in range(8):
            s.append([rnd.choice([rnd.randint(0, 99), word() or None, None, 1.25, True, dt.date(2026, 3, 4)]) for _ in range(3)])
        w.save(box / "r.xlsx")
        d = sheet(srv, "r.xlsx", "")
        if len(d["rows"]) < 3:
            continue
        want = {r[0]: r[1:] for r in d["rows"]}
        n, gone = rnd.sample(sorted(want), 2)
        new, add = [word() + "z", word(), word()], [word(), word(), "end"]
        code, r = put(srv, "r.xlsx", d["sheet"], changed=[[n, new]], deleted=[gone], added=[add])
        assert code == 200, (k, r, new, add)
        got = [x[1:] for x in sheet(srv, "r.xlsx", "")["rows"]]
        exp = [ui._xl_trim(new if m == n else x) for m, x in sorted(want.items()) if m != gone] + [add]
        assert len(got) == len(exp) and all(len(a) == len(b) and all(x == y or ui._xl_same(x, y) for x, y in zip(a, b)) for a, b in zip(got, exp)), (k, got, exp)
        assert openpyxl.load_workbook(box / "r.xlsx").active.max_row >= len(exp)


def test_dates_and_numbers_are_shown_as_excel_shows_them(box):
    w = openpyxl.Workbook()
    s = w.active
    s.append(["x"])
    for v, f in ((0.1 + 0.2, "General"), (46000, "dd/mm/yyyy"), (46000.5, 'yyyy"y" mm hh:mm'), (0.75, "hh:mm"), (46000, '0" days"'), (1.5, "[h]:mm"), (46000, "mmm-yy"), (12, "#,##0.00")):
        s.append([v])
        s.cell(s.max_row, 1).number_format = f
    w.save(box / "f.xlsx")
    assert [r[0] for _, r in ui._Sheet(box / "f.xlsx", "").rows[1:]] == ["0.3", "2025-12-09", "2025-12-09 12:00", "18:00:00", "46000", "1.5", "2025-12-09", "12"]


# ---------------------------------------------------------------- the page
def test_the_windows_of_files():
    js, css = ui.APP_JS, ui.STYLE_CSS
    assert "LOAD = 2000" in js and "Load next" in js and "Show full file" in js and "↑ Earlier" not in js and "Whole file" not in js
    w = js.split("async function openFile(FS) {")[1].split("\n}\n")[0]
    assert w.index('id="fv-dl"') < w.index('id="fv-x"') and "fvGrid(body, f, G); else text();" in w
    assert "counter(" not in css and "content:attr(data-n)" in css                # Chrome loses CSS counters in blocks it has not drawn yet
    assert not {p for p in ui.VIEWER_GET if p in ("/api/text", "/api/csv", "/api/file")}


def test_viewers_cannot_open_or_change_files():
    who = ui.argparse.Namespace(user="v", role="viewer", must_change=False)
    for p in ("/api/text", "/api/file", "/api/csv"):
        with pytest.raises(ui.HttpError):
            ui.viewer_get(p, {"id": "x-models:DM01.py"}, who)


def test_one_thin_scrollbar_for_everything():
    css = ui.STYLE_CSS
    assert css.count("::-webkit-scrollbar{width:10px;height:10px}") == 1 and "border:4px solid transparent;border-radius:99px" in css and ":active{border-width:2px 3px 3px 2px;" in css      # 10 px to grab, a line of 2 px, 5 px under the mouse
    assert css.count("scrollbar-width") == 1 and "@supports not selector(::-webkit-scrollbar){*{scrollbar-width:thin" in css      # Firefox; in Chrome it would switch the line off
    assert not re.search(r"[\w\])]::-webkit-scrollbar", css.replace("selector(::-webkit-scrollbar)", ""))                   # no page has its own
    assert "html:has(.modal){overflow:hidden}" in css and "<style" not in ui.INDEX_HTML and "<iframe" not in ui.INDEX_HTML + ui.APP_JS


def test_a_table_in_a_scrolling_box_gets_no_second_box():
    wrap = ui.APP_JS.split("const wrapTables = root => ")[1].split("\n")[0]
    assert "/auto|scroll/.test(getComputedStyle(t.parentElement).overflowX)" in wrap      # else its header does not stay and the sideways bar is below the last row
    assert ".ctw{overflow:auto" in ui.STYLE_CSS and ".r5t{overflow:auto" in ui.STYLE_CSS
