from pathlib import Path

import pytest

from track_vsam.common_cobol import clean_copybook_lines, parse_copybook_tree, split_statements, unwrap_pseudo_text
from track_vsam.common_copybook import parse_copybook
from track_vsam.vsam_01_extract_copybooks import parse_copybook_with_keys

DATA = Path(__file__).parent / "data" / "copybooks"


def fields(name, pkeys=None):
    """pkeys = the `pkey` cell of the copybook_mapping sheet (7.6.0); no pkey = no key field."""
    return parse_copybook_with_keys(DATA / name, pkeys=pkeys or [])


def test_fixed_format_with_sequence_numbers_and_change_tags():
    f = fields("MXSOPTO.txt", ["mxsopto_agile_bank", "mxsopto_broker_account"])
    names = [x["field_name"] for x in f]
    assert names == [
        "MXSOPTO-AGILE-BANK", "MXSOPTO-BROKER-ACCOUNT", "MXSOPTO-FROM-PRODUCT-CUSIP", "MXSOPTO-TO-PRODUCT-CUSIP",
        "MXSOPTO-OPT-OUT-IND", "MXSOPTO-ORIGINAL-BRK-CUSIP", "MXSOPTO-REPORT-BRK-CUSIP", "FILLER",
    ]
    assert [x["col_name"] for x in f if x["is_key"]] == ["mxsopto_agile_bank", "mxsopto_broker_account"]
    assert f[-1]["is_filler"] and not f[-1]["is_key"]
    types = {x["field_name"]: x["sql_type"] for x in f}
    assert types["MXSOPTO-AGILE-BANK"] == "varchar(4)" and types["MXSOPTO-BROKER-ACCOUNT"] == "varchar(12)"      # plain DISPLAY 9(n): varchar(n), leading zeros kept (7.4.0)


def test_pseudo_text_names_comp3_and_digit_leading_fields():
    f = fields("USA090.txt", ["usa090_korg", "usa090_kaaccount"])
    by = {x["field_name"]: x for x in f}
    assert list(by)[:3] == ["USA090-KORG", "USA090-KAACCOUNT", "USA090-KRPT"]
    assert [x["field_name"] for x in f if x["is_key"]] == ["USA090-KORG", "USA090-KAACCOUNT"]
    assert by["USA090-KORG"]["usage"] == "COMP-3"
    assert by["USA090-06BALCUR"]["sql_type"] == "numeric(15,2)"
    assert by["USA090-06DIVENP"]["sql_type"] == "numeric(13,5)"
    assert by["USA090-KAACCOUNT"]["sql_type"] == "varchar(18)"          # packed integer: varchar(n) (7.4.4)
    assert ":" not in "".join(by)


def test_multiline_value_clause_and_the_key_is_only_what_pkey_names():
    f = fields("NEXTMODEL.txt", ["next_model_type", "next_model_bank", "next_model_read_cusip"])
    by = {x["field_name"]: x for x in f}
    assert by["NEXT-MODEL-TYPE"]["is_key"] and by["NEXT-MODEL-BANK"]["is_key"] and by["NEXT-MODEL-READ-CUSIP"]["is_key"]
    assert not by["NEXT-MODEL-MAX-MODEL"]["is_key"]
    assert not any(x["is_key"] for x in fields("NEXTMODEL.txt"))        # a KEY group is no longer detected: no pkey, no key
    assert by["NEXT-MODEL-REST-OF-RECORD"]["sql_type"] == "varchar(2836)"
    assert sum(1 for x in f if x["is_filler"]) == 1


def test_redefines_is_skipped_and_numeric_sequence_columns_are_removed():
    f = fields("MXSDEBIT.txt", ["mxs_key"])
    names = [x["field_name"] for x in f]
    assert names[0] == "MXS-KEY" and "MXS-COUNTER-ARRAY-R_1" not in names       # REDEFINES not duplicated
    assert [n for n in names if n.startswith("MXS-DEBIT-CNT")] == [f"MXS-DEBIT-CNT{i}" for i in range(6)]
    assert [x["field_name"] for x in f if x["is_key"]] == ["MXS-KEY"]
    assert names[-1] == "FILLER"


@pytest.mark.parametrize("name", ["MXSOPTO.txt", "USA090.txt", "NEXTMODEL.txt", "MXSDEBIT.txt"])
def test_legacy_parser_agrees_with_step01_parser(name):
    assert [x["name"] for x in parse_copybook(DATA / name)] == [x["field_name"] for x in fields(name)]


def test_glued_sequence_number_after_period_does_not_merge_statements():
    text = "       01  REC.                                                         00010001\n" \
           "           05  A    PIC X(2)   VALUE SPACE.00020001\n" \
           "           05  B    PIC 9(3)   VALUE ZERO. 00030001\n"
    tree = parse_copybook_tree(text)
    assert [c["name"] for c in tree["children"][0]["children"]] == ["A", "B"]


def test_periods_inside_quoted_literals_do_not_split_statements():
    stmts = split_statements(["05 A PIC X(5) VALUE 'A. B'.", "05 B PIC X."])
    assert len(stmts) == 2 and "A. B" in stmts[0]


def test_comments_banners_and_inline_comments_are_dropped():
    lines = clean_copybook_lines("=====\n154130***********  LAYOUT TO FILE\n      * a comment\n"
                                 "       01  R.   *> inline\n")
    assert lines == ["01  R."]


def test_unwrap_pseudo_text():
    assert unwrap_pseudo_text(":NEXT-MODEL:-KEY") == "NEXT-MODEL-KEY"


# ================================================================ 7.4.0: the STANDARD copybook -> PostgreSQL types
from track_vsam.common_copybook import field_lengths, pic_digits, sql_type, usage_kind  # noqa: E402


@pytest.mark.parametrize("pic,usage,expected", [
    # PIC X / A -> varchar(n)
    ("X(10)", None, "varchar(10)"), ("A(3)", "", "varchar(3)"), ("X", "DISPLAY", "varchar(1)"), ("XX(2)", None, "varchar(3)"),
    # packed COMP-3: varchar(n) for a packed INTEGER (7.4.4: such fields hold codes and dates too), numeric(p+s, s) with a decimal part
    ("S9(7)V99", "COMP-3", "numeric(9,2)"), ("9(5)", "COMP-3", "varchar(5)"), ("S9(5)", "COMPUTATIONAL-3", "varchar(5)"), ("S9(07)", "COMP-3", "varchar(7)"),
    ("9(3)V9(4)", "PACKED-DECIMAL", "numeric(7,4)"), ("S9(18)", "COMP-3", "varchar(18)"),
    # zoned DISPLAY: plain digits (no decimal part) are varchar(n) (7.4.0); with a decimal part numeric(p+s, s)
    ("9(8)", None, "varchar(8)"), ("S9(9)", "DISPLAY", "varchar(9)"), ("S9(9)V99", None, "numeric(11,2)"), ("9(18)", None, "varchar(18)"),
    ("9", None, "varchar(1)"), ("9(3)V9(2)", None, "numeric(5,2)"),
    # binary COMP / COMP-4 / COMP-5 / BINARY without V: 1-4 smallint, 5-9 integer, 10-18 bigint, >18 numeric(p,0)
    ("9(4)", "COMP", "smallint"), ("S9(1)", "COMP-4", "smallint"), ("9(5)", "COMP", "integer"), ("S9(9)", "COMP-5", "integer"),
    ("9(10)", "BINARY", "bigint"), ("S9(18)", "COMPUTATIONAL", "bigint"), ("9(19)", "COMP", "numeric(19,0)"), ("9(31)", "COMP-5", "numeric(31,0)"),
    # binary with V (implied decimals): numeric(p+s, s)
    ("S9(5)V99", "COMP", "numeric(7,2)"), ("9(3)V9", "COMP-5", "numeric(4,1)"),
    # floating point
    ("", "COMP-1", "real"), ("", "COMP-2", "double precision"), ("9(5)", "COMPUTATIONAL-2", "double precision"),
    # anything else (edited pictures Z / $ / comma / point, unknown) -> text
    ("ZZ9.99", None, "text"), ("$9(5)", None, "text"), ("9(3),9(3)", None, "text"), ("", None, "text"), ("+9(3)", None, "text"), ("S", None, "text"),
])
def test_sql_type_follows_the_standard(pic, usage, expected):
    assert sql_type(pic, usage) == expected


def test_digit_counting_ignores_the_sign_and_the_implied_decimal_point():
    assert pic_digits("S9(7)V99") == (7, 2, True) and pic_digits("9(5)") == (5, 0, False) and pic_digits("9(3)V9(2)") == (3, 2, False)
    assert pic_digits("X(5)") is None and pic_digits("ZZ9") is None and pic_digits("") is None and pic_digits("S") is None
    assert [usage_kind(u) for u in ("COMP", "COMP-4", "COMP-5", "BINARY", "COMP-3", "PACKED-DECIMAL", "DISPLAY", None, "COMP-1", "COMP-2")] == [
        "binary", "binary", "binary", "binary", "packed", "packed", "zoned", "zoned", "comp1", "comp2"]


@pytest.mark.parametrize("pic,usage,lengths", [
    ("S9(7)V99", "COMP-3", (9, 5)), ("9(5)", "COMP-3", (5, 3)), ("S9(9)V99", None, (11, 11)), ("9(4)", "COMP", (4, 2)), ("9(9)", "COMP-5", (9, 4)),
    ("9(10)", "BINARY", (10, 8)), ("X(10)", None, (10, 10)), ("", "COMP-1", (4, 4)), ("", "COMP-2", (8, 8)),
])
def test_field_lengths_are_consistent_with_the_types(pic, usage, lengths):
    assert field_lengths(pic, usage) == lengths


def test_step_01_and_the_legacy_parser_give_the_same_standard_types():
    for name in ("MXSOPTO.txt", "USA090.txt", "NEXTMODEL.txt", "MXSDEBIT.txt"):
        a = {x["field_name"]: x["sql_type"] for x in fields(name)}
        b = {x["name"]: x["sql_type"] for x in parse_copybook(DATA / name)}
        assert a and a == b
