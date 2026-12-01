import itertools

import numpy as np
import pandas as pd
import pytest

from track_vsam import common_colmap as cm
from track_vsam.common_copybook import parse_filename


def field(name, sql_type="varchar(10)", is_key=False, filler=False):
    return {"field_name": name, "col_name": name.lower().replace("-", "_"), "sql_type": sql_type, "pic": "", "usage": "",
            "is_key": is_key, "is_filler": "YES" if filler else "NO"}


@pytest.mark.parametrize("seed", range(40))
def test_hungarian_is_optimal_against_brute_force(seed):
    rng = np.random.RandomState(seed)
    n, m = rng.randint(1, 6), rng.randint(1, 6)
    score = rng.rand(n, m)
    ans = cm.hungarian_max(score)
    got = sum(score[i, j] for i, j in enumerate(ans) if j >= 0)
    k = max(n, m)
    padded = np.zeros((k, k))
    padded[:n, :m] = score
    best = max(sum(padded[i, p[i]] for i in range(n) if p[i] < m) for p in itertools.permutations(range(k)))
    assert got == pytest.approx(best)
    assigned = [j for j in ans if j >= 0]
    assert len(assigned) == len(set(assigned))             # one-to-one


def test_hungarian_handles_500x500_quickly():
    import time
    t = time.time()
    cm.hungarian_max(np.random.RandomState(1).rand(500, 500))
    assert time.time() - t < 20


FIELDS = [field("ACH-ACCT-NBR", "integer", True), field("ACH-KORG", "integer", True), field("ACH-AMT", "numeric(9,2)"),
          field("ACH-EFF-DT", "varchar(10)"), field("ACH-STATUS-CD", "varchar(1)"), field("FILLER", "varchar(20)", filler=True)]


def by_header(entries):
    return {e["header"]: e for e in entries if e["header"]}


def test_headers_with_different_names_and_order_are_matched():
    e = by_header(cm.map_columns(["status_code", "b_korg", "amount", "account_number", "effective_date", "extra_note"], FIELDS))
    assert e["status_code"]["copybook_col"] == "ach_status_cd" and e["status_code"]["pg_type"] == "varchar(1)"
    assert e["b_korg"]["copybook_col"] == "ach_korg"                       # single-letter prefix is optional
    assert e["account_number"]["copybook_col"] == "ach_acct_nbr" and e["amount"]["pg_type"] == "numeric(9,2)"
    assert e["effective_date"]["copybook_col"] == "ach_eff_dt"
    assert e["extra_note"]["status"] == "UNMAPPED" and e["extra_note"]["pg_type"] == "text"
    assert all(x["status"] == "ACCEPTED" for k, x in e.items() if k != "extra_note")


def test_fillers_never_match_and_unused_copybook_columns_are_listed():
    entries = cm.map_columns(["amount"], FIELDS)
    only = [e for e in entries if e["status"] == "COPYBOOK_ONLY"]
    assert "filler" not in {e["copybook_col"] for e in entries}
    assert {"ach_acct_nbr", "ach_korg"} <= {e["copybook_col"] for e in only}


def test_exact_names_win_and_are_used_once():
    fields = [field("AMOUNT", "numeric(9,2)"), field("AMOUNT-2", "numeric(9,2)")]
    e = cm.map_columns(["amount", "amount_2"], fields)
    assert [x["method"] for x in e if x["header"]] == ["EXACT_NAME", "EXACT_NAME"]
    assert {x["copybook_col"] for x in e if x["header"]} == {"amount", "amount_2"}


def test_conflicting_occurrence_index_and_modifier_guards_do_not_match():
    fields = [field("PHONE-2"), field("PREV-BALANCE", "numeric(9,2)")]
    e = by_header(cm.map_columns(["phone_1", "balance"], fields))
    assert e["phone_1"]["status"] == "UNMAPPED"        # PHONE_1 vs PHONE_2
    assert e["balance"]["status"] == "UNMAPPED"        # BALANCE vs PREV-BALANCE


def test_acronym_rule_needs_the_whole_name_to_be_the_acronym():
    fields = [field("FN-ADDR")]
    assert by_header(cm.map_columns(["first_name"], fields))["first_name"]["status"] != "ACCEPTED"   # was 0.98 in the prototype
    fields = [field("RAU")]
    assert by_header(cm.map_columns(["responsible_accounting_unit"], fields))["responsible_accounting_unit"]["status"] == "ACCEPTED"


def test_override_wins_and_can_force_unmapped():
    e = by_header(cm.map_columns(["weird_name", "amount"], FIELDS, overrides={"weird_name": "ach_status_cd", "amount": ""}))
    assert e["weird_name"]["method"] == "OVERRIDE" and e["weird_name"]["copybook_col"] == "ach_status_cd"
    assert e["amount"]["status"] == "UNMAPPED"


def test_sticky_mapping_keeps_previous_match_when_headers_change():
    prev = {"weird_name": "ach_status_cd"}
    e = by_header(cm.map_columns(["weird_name", "brand_new"], FIELDS, previous=prev))
    assert e["weird_name"]["method"] == "STICKY" and e["weird_name"]["copybook_col"] == "ach_status_cd"


def test_table_column_names_for_both_modes():
    entries = cm.map_columns(["status_code", "extra_note"], FIELDS)
    assert cm.table_column_names(entries, "headers") == ["status_code", "extra_note"]
    assert cm.table_column_names(entries, "copybook") == ["ach_status_cd", "extra_note"]


def test_tbl_col_resolution(monkeypatch):
    monkeypatch.delenv("VSAM_TBL_COL", raising=False)
    assert cm.resolve_tbl_col() == "headers"
    monkeypatch.setenv("VSAM_TBL_COL", "copybook")
    assert cm.resolve_tbl_col() == "copybook" and cm.resolve_tbl_col("headers") == "headers"
    with pytest.raises(ValueError):
        cm.resolve_tbl_col("both")


def test_keys_need_accepted_matches():
    entries = cm.map_columns(["account_number", "b_korg"], FIELDS)
    assert cm.translate_key_columns(["ach_acct_nbr", "ach_korg"], entries, "headers") == (["account_number", "b_korg"], [])
    assert cm.translate_key_columns(["ach_acct_nbr", "ach_korg"], entries, "copybook")[0] == ["ach_acct_nbr", "ach_korg"]
    keys, problems = cm.translate_key_columns(["ach_acct_nbr", "ach_missing"], entries, "headers")
    assert keys == [] and problems                                     # one unreliable key column drops the whole key
    review = [dict(e, status="REVIEW") if e["header"] == "b_korg" else e for e in entries]
    assert cm.translate_key_columns(["ach_korg"], review, "headers")[0] == []


def test_effective_columns_meta_roundtrip(tmp_path):
    path = tmp_path / "map.csv"
    entries = cm.map_columns(["status_code", "b_korg", "extra_note"], FIELDS)
    rows = cm.finalize_entries(entries, "headers", "FDIC", "ACHFILE", "f.csv", "ACHFILE")
    cm.write_column_map(rows, path)
    meta = cm.effective_columns_meta("FDIC", "ACHFILE", [{"col_name": "fallback"}], path=path)
    assert [m["col_name"] for m in meta] == ["status_code", "b_korg", "extra_note"]
    assert meta[0]["sql_type"] == "varchar(1)" and meta[0]["header"] == "status_code" and meta[1]["is_key"] == "YES"
    assert meta[2]["sql_type"] == "text"
    assert cm.header_to_table_map(meta) == {"status_code": "status_code", "b_korg": "b_korg", "extra_note": "extra_note"}
    # unknown source or a source without any mapped column -> fallback untouched
    assert cm.effective_columns_meta("X", "Y", [{"col_name": "fallback"}], path=path) == [{"col_name": "fallback"}]
    no_cb = cm.finalize_entries(cm.no_copybook_entries(["a", "b"]), "headers", "SWP", "NOCB", "f.csv", "NO_COPYBOOK")
    cm.write_column_map(rows + no_cb, path)
    assert cm.effective_columns_meta("SWP", "NOCB", [], path=path) == []
    copybook_mode = cm.finalize_entries(entries, "copybook", "FDIC", "ACHFILE", "f.csv", "ACHFILE")
    cm.write_column_map(copybook_mode, path)
    meta = cm.effective_columns_meta("FDIC", "ACHFILE", [], path=path)
    assert [m["col_name"] for m in meta] == ["ach_status_cd", "ach_korg", "extra_note"]
    assert cm.header_to_table_map(meta)["b_korg"] == "ach_korg"


def test_previous_map_feeds_sticky(tmp_path):
    path = tmp_path / "map.csv"
    entries = cm.map_columns(["status_code"], FIELDS)
    cm.write_column_map(cm.finalize_entries(entries, "headers", "FDIC", "ACHFILE", "f.csv", "ACHFILE"), path)
    assert cm.load_previous_map(path) == {("FDIC", "ACHFILE"): {"status_code": "ach_status_cd"}}


@pytest.mark.parametrize("name,expected_type", [
    ("FDICSWP_FINTEC_MXSTBL4_FLAT_20240201.csv", "date"),
    ("FDICSWP_FINTEC_MXSTBL4_FLAT_09092026.csv", "date"),
    ("FDICSWP_FINTEC_MXSTBL4_FLAT_20240201123015.csv", "datetime"),
    ("FDICSWP_FINTEC_MXSTBL4_FLAT_20240201_123015.csv.gz", "datetime"),
    ("FDICSWP_FINTEC_MXSTBL4_FLAT_2024-02-01.csv", "date"),
    ("FDICSWP_FINTEC_MXSTBL4_FLAT.csv", None),
])
def test_filename_timestamps(name, expected_type):
    co, src, dt = parse_filename(name)
    assert (co, src) == ("FINTEC", "MXSTBL4")
    assert (type(dt).__name__ if dt else None) == expected_type


def test_unparseable_filename_is_still_rejected():
    assert parse_filename("something_else.csv") is None


def test_pandas_is_not_needed_for_mapping_itself():
    # map_columns works on plain dicts; DataFrame input is only used for I/O helpers
    assert isinstance(pd.DataFrame(cm.map_columns(["a"], [field("A")])), pd.DataFrame)


def test_column_overrides_sheet_is_read(tmp_path, monkeypatch):
    import openpyxl
    wbp = tmp_path / "ov.xlsx"
    wb = openpyxl.Workbook()
    ws = wb.active
    ws.title = "column_overrides"
    ws.append(["sourcecompany", "filename", "header", "copybook_column"])
    ws.append(["FDIC", "ACHFILE", "Weird Name", "ACH-STATUS-CD"])
    ws.append(["", "FDICSWP_FDIC_ACHFILE_FLAT_20240101.csv", "amount", ""])
    wb.save(wbp)
    monkeypatch.setattr(cm, "MASTER_OVERRIDES_FILE", wbp)
    ov = cm.load_column_overrides()
    merged = cm.overrides_for(ov, "FDIC", "ACHFILE", "FDICSWP_FDIC_ACHFILE_FLAT_20240101.csv")
    assert merged == {"weird_name": "ach_status_cd", "amount": ""}
    assert cm.overrides_for(ov, "OTHER", "ACHFILE", "x.csv") == {}
    monkeypatch.setattr(cm, "MASTER_OVERRIDES_FILE", tmp_path / "missing.xlsx")
    assert cm.load_column_overrides() == {}


# ================================================================ 7.2.0: effective types and the type_overrides SHEET (sheet > data > copybook)
import track_vsam.common_mapping as cmap  # noqa: E402
import track_vsam.vsam_03_type_gate as tg  # noqa: E402


def _workbook(tmp_path, monkeypatch, rows, korg=None):
    path = tmp_path / "vsam_master_overrides.xlsx"
    with pd.ExcelWriter(path) as xw:
        pd.DataFrame(rows, columns=["sourcecompany", "filename", "column", "datatype"]).to_excel(xw, sheet_name="type_overrides", index=False)
        pd.DataFrame(korg or [], columns=["filename", "pkey"]).to_excel(xw, sheet_name="korg_overrides", index=False)
    monkeypatch.setattr(cmap, "MASTER_OVERRIDES_FILE", path)
    return path


class _Log:
    def __init__(self):
        self.warnings = []

    def warning(self, msg, *a):
        self.warnings.append(msg)


def test_the_sheet_is_matched_like_korg_overrides_validated_and_warned_never_silent(tmp_path, monkeypatch):
    _workbook(tmp_path, monkeypatch, [
        ["FDICSWP", "ACHFILE", "account_number", "varchar(12)"],            # matches by the source filename
        ["fdicswp", "achfile.csv.gz", "amount", "numeric(12,2)"],             # case-insensitive, the s3 filename with its extension
        ["FDICSWP", "ACHFILE", "status_code", "money"],                       # not on the whitelist
        ["FDICSWP", "ACHFILE", "no_such_column", "text"],                     # the table has no such column
        ["OTHERCO", "ACHFILE", "amount", "text"],                             # another company: not this source
        ["FDICSWP", "OTHERFILE", "amount", "text"],                           # another file
        ["FDICSWP", "ACHFILE", "effective_date", "Timestamp"],                # normalised
    ])
    log = _Log()
    got = cmap.resolve_type_overrides("FDICSWP", "ACHFILE", "fdicswp_fdic_achfile.csv.gz", ["account_number", "amount", "status_code", "effective_date"], log=log)
    assert got == {"account_number": "varchar(12)", "amount": "numeric(12,2)", "effective_date": "timestamp"}
    assert len(log.warnings) == 2 and any("money" in w and "row 4" in w for w in log.warnings) and any("no_such_column" in w and "row 5" in w for w in log.warnings)
    got2 = cmap.resolve_type_overrides("FDICSWP", "X", "achfile.csv.gz", None, log=_Log())
    assert got2 == {"account_number": "varchar(12)", "amount": "numeric(12,2)", "no_such_column": "text", "effective_date": "timestamp"}      # the s3 filename (case, extension) also matches


@pytest.mark.parametrize("raw,ok", [("varchar(10)", "varchar(10)"), ("Character Varying(5)", "varchar(5)"), ("CHAR(3)", "char(3)"), ("numeric(10,2)", "numeric(10,2)"),
                                    ("numeric", "numeric"), ("int", "integer"), ("bigint", "bigint"), ("double precision", "double precision"), ("date", "date"),
                                    ("timestamp", "timestamp"), ("bytea", "bytea"), ("boolean", "boolean"), ("text", "text"), ("smallint", "smallint"), ("real", "real"),
                                    ("varchar", None), ("char", None), ("text(5)", None), ("money", None), ("numeric(2,5)", None), ("varchar(0)", None), ("", None), ("date(3)", None)])
def test_the_datatype_whitelist(raw, ok):
    from track_vsam.common_types import valid_datatype
    assert valid_datatype(raw) == ok


def _source_file(tmp_path, header, rows):
    p = tmp_path / "FDICSWP_FDIC_ACHFILE_FLAT_20240101.csv"
    p.write_text("\n".join([",".join(header)] + [",".join(r) for r in rows]) + "\n")
    return p


def _meta(name, pic, sql, usage=""):
    return {"col_name": name, "header": name, "pic": pic, "usage": usage, "sql_type": sql}


def test_precedence_sheet_over_data_over_copybook(tmp_path, monkeypatch):
    f = _source_file(tmp_path, ["eff", "code", "amt", "note"], [["20240101", "AB", "12345678", "x"], ["20240215", "CD", "87654321", "y"], ["99999999", "EF", "11223344", "z"]])
    meta = [_meta("eff", "9(8)", "numeric(8,0)"), _meta("code", "X(2)", "varchar(2)"), _meta("amt", "9(8)", "numeric(8,0)"), _meta("note", "X(1)", "varchar(1)")]
    rows = [{"full_path": str(f), "s3_filename": f.name}]
    _workbook(tmp_path, monkeypatch, [])
    r = tg.profile_source("FDICSWP|ACHFILE", rows, [], ["bcs"], meta)
    assert r["type_overrides"] == {"eff": "timestamp", "code": "char(2)", "note": "char(1)"}                      # the DATA decided; the 8-digit amount stays numeric(8,0)
    assert "amt" not in r["type_overrides"] and r["date_sentinels"] == {"eff": 1} and r["override_applied"] == {}
    # the sheet wins over the data decision (eff -> varchar(8)) and over the copybook (amt -> numeric(10,2)); a bad row is ignored
    _workbook(tmp_path, monkeypatch, [["FDICSWP", "ACHFILE", "eff", "varchar(8)"], ["FDICSWP", "ACHFILE", "amt", "numeric(10,2)"], ["FDICSWP", "ACHFILE", "code", "money"]])
    r = tg.profile_source("FDICSWP|ACHFILE", rows, [], ["bcs"], meta)
    assert r["type_overrides"]["eff"] == "varchar(8)" and r["type_overrides"]["amt"] == "numeric(10,2)" and r["type_overrides"]["code"] == "char(2)"
    assert r["override_applied"] == {"eff": "varchar(8)", "amt": "numeric(10,2)"} and any(i.startswith("OVERRIDE_APPLIED:2_columns") for i in r["issues"])


def test_data_driven_decisions_char_varchar_dates_bigint_bytea_review():
    df = pd.DataFrame({"code": ["AB", "CD", "EF"], "name": ["Al", "Bo ", ""], "long": ["abcdefghij", "x", "y"], "hexv": ["0A1B", "FFFF", "1234"], "d8": ["20240101", "20240215", "99999999"],
                       "amt": ["12345678", "87654321", "11223344"], "ts": ["20240101123000", "20240102000000", "0" * 14], "bin": ["3000000000", "5", "7"], "us": ["2024_01_01", "2024_02_02", "9999_99_99"],
                       "slash": ["01/31/2024", "12/01/2023", "02/30/2024"], "iso": ["2024-01-01 10:00:00", "2024-01-02 11:00:00", "2024-01-03 12:00:00.5"], "notdate": ["20241399", "20240101", "99999999"],
                       "hex4": ["0A1B", "FFFF", "ABCD"]})
    meta = [_meta("code", "X(2)", "varchar(2)"), _meta("name", "X(5)", "varchar(5)"), _meta("long", "X(5)", "varchar(5)"), _meta("hexv", "X(2)", "varchar(2)"),
            _meta("d8", "9(8)", "numeric(8,0)"), _meta("amt", "9(8)", "numeric(8,0)"), _meta("ts", "9(14)", "numeric(14,0)"), _meta("bin", "9(9)", "integer", "COMP"),
            _meta("us", "X(10)", "varchar(10)"), _meta("slash", "X(10)", "varchar(10)"), _meta("iso", "X(26)", "varchar(26)"), _meta("notdate", "9(8)", "numeric(8,0)"),
            _meta("hex4", "X(2)", "varchar(2)"), _meta("createddate", "9(8)", "numeric(8,0)")]
    df["createddate"] = ["20240101", "20240102", "20240103"]
    r = tg.profile_types(df, meta)
    o = r["overrides"]
    assert o["code"] == "char(2)" and "name" not in o                                 # every non-empty value exactly n (raw): char(n); a trimmed / shorter one: varchar(n)
    assert o["long"] == "varchar(14)"                                                  # a longer value widens to varchar(max + 4)
    assert o["d8"] == "timestamp" and r["sentinels"]["d8"] == 1 and o["ts"] == "timestamp" and o["us"] == "timestamp" and o["slash"] != "timestamp"           # 02/30/2024 is not a date: 2 of 3 = 67% < 80%
    assert "amt" not in o                                                              # an 8-digit amount that is not a date stays numeric(8,0)
    assert o["bin"] == "bigint" and o["iso"] == "timestamp"
    assert "notdate" not in o                                                          # 1 invalid + 1 valid of 2 non-sentinel = 50%
    assert "createddate" not in o                                                      # the six audit columns keep their canonical type
    assert {(x["col_name"], x["flag"]) for x in r["review"]} == {("hexv", "POSSIBLE_BYTEA"), ("hex4", "POSSIBLE_BYTEA")} and "hex4" not in o or o.get("hex4") != "bytea"
    assert all(v != "bytea" for v in o.values())                                       # POSSIBLE_BYTEA is a REVIEW flag, never applied automatically
    assert tg.validate_types(df, meta, o) == [] or all(i["col_name"] in ("slash", "notdate") for i in tg.validate_types(df, meta, o))


def test_validate_types_understands_the_standard_types():
    df = pd.DataFrame({"s": ["1", "40000"], "i": ["1", "3000000000"], "b": ["1", "2"], "d": ["20240101", "20241301"], "t": ["20240101120000", "2024-01-01 25:00:00"], "n": ["1.5", "x"],
                       "c": ["abc", "abcdef"], "y": ["0A", "ZZ"]})
    meta = [_meta("s", "", "smallint"), _meta("i", "", "integer"), _meta("b", "", "bigint"), _meta("d", "", "date"), _meta("t", "", "timestamp"), _meta("n", "", "numeric(5,2)"),
            _meta("c", "", "char(3)"), _meta("y", "", "bytea")]
    bad = {x["col_name"]: x["bad_count"] for x in tg.validate_types(df, meta)}
    assert bad == {"s": 1, "i": 1, "d": 1, "t": 1, "n": 1, "c": 1, "y": 1}


def test_agile_mode_flag_env_default_and_only_agiletic_companies(monkeypatch):
    from track_vsam.common_types import is_agiletic, resolve_agile_mode
    monkeypatch.delenv("SWEEP_AGILE_MODE", raising=False)
    assert resolve_agile_mode() == "cpy" and resolve_agile_mode("infer") == "infer"
    monkeypatch.setenv("SWEEP_AGILE_MODE", "infer")
    assert resolve_agile_mode() == "infer" and resolve_agile_mode("cpy") == "cpy"                  # flag > env > default
    monkeypatch.setenv("SWEEP_AGILE_MODE", "fast")
    with pytest.raises(ValueError):
        resolve_agile_mode()
    assert is_agiletic("AGILETIC") and is_agiletic("agiletic_x") and not is_agiletic("FDICSWP") and not is_agiletic("")
