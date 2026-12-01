"""7.3.0: VSAM dates are timestamps - the whole-word name rule, the formats, the 80% rule, sentinels, ambiguity (no database needed)."""
import pytest

from track_vsam import common_types as ct


@pytest.mark.parametrize("name,ok", [("AUDIT_DT", True), ("ACCT_DATE_OPEN", True), ("TRANS_DATE", True), ("DT_OPEN", True), ("date", True), ("ACCT-DT-X", True),
                                     ("UPDATE_FLAG", False), ("VALIDATE_IND", False), ("ACCT_DTL", False), ("DATED", False), ("MDT", False), ("", False)])
def test_name_rule_matches_only_the_whole_words_date_and_dt(name, ok):
    assert bool(ct.date_name_match(name)) is ok


def _detect(values, name="X_DT"):
    return ct.detect_date_type(values, formats=ct.formats_for_column(name))


def test_each_format_is_found_and_returns_timestamp():
    cases = {"CYYMMDD": ["1240315", "0990101", "1000630"], "YYYYDDD": ["2024060", "2023365", "1999001"], "YYYYMMDD": ["20240315", "19990101"],
             "YYMMDD": ["240315", "991231"], "YYYY_MM_DD": ["2024_03_15"], "YYYY-MM-DD": ["2024-03-15"], "MM/DD/YYYY": ["03/15/2024"], "YYYY/MM/DD": ["2024/03/15"]}
    for fmt, vals in cases.items():
        d = _detect(vals)
        if fmt in ("CYYMMDD", "YYYYDDD", "YYMMDD"):
            d = ct.detect_date_type(vals, formats=[fmt])
        assert d["type"] == "timestamp" and d["format"] == fmt, (fmt, d)


def test_cyymmdd_century_digit_and_yymmdd_pivot():
    assert ct.date_iso("1240315", "timestamp", "CYYMMDD").startswith("2024-03-15")
    assert ct.date_iso("0990101", "timestamp", "CYYMMDD").startswith("1999-01-01")
    assert ct.date_iso("240315", "timestamp", "YYMMDD").startswith("2024-03-15")
    assert ct.date_iso("991231", "timestamp", "YYMMDD").startswith("1999-12-31")


def test_sentinels_are_ignored_and_the_80_percent_rule_applies():
    ok = ["20240315"] * 8
    assert _detect(ok + ["00000000", "99999999"])["format"] == "YYYYMMDD"                     # sentinels do not count
    assert _detect(ok + ["20241345", "20230229"])["type"] == "timestamp"                       # 8 of 10 = 80%
    assert _detect(ok + ["20241345", "20230229", "abc"])["type"] is None                       # 8 of 11 < 80%
    assert ct.is_sentinel_date("000000") and ct.is_sentinel_date("9999999") and ct.is_sentinel_date("0000-00-00") and not ct.is_sentinel_date("20240315")


def test_two_formats_reaching_80_percent_are_ambiguous_and_not_typed():
    d = ct.detect_date_type(["1991231", "1990101"] * 5, formats=["YYYYDDD", "CYYMMDD"])
    assert d["type"] is None and d["ambiguous"]


def test_a_non_date_name_never_gets_the_name_only_formats():
    assert not set(ct.formats_for_column("AMOUNT_TOTAL")) & ct.NAME_ONLY
    assert set(ct.formats_for_column("AUDIT_DT")) >= ct.NAME_ONLY
