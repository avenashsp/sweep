"""
track_vsam/common_types.py - the VSAM datatype STANDARD helpers (7.2.0): sentinel dates, calendar-valid date / timestamp detection, the char(n)
and bytea decisions, and the datatype whitelist of the `type_overrides` sheet. The same rules are written in SQL by Step 06
(track_vsam/vsam_06_pipeline.py); the two must agree, so the formats and sentinels live here and are mirrored there.

The type of a column always comes from the matched copybook field (common_copybook.sql_type); the DATA decides only where listed:
  char(n) / varchar(n), timestamp, bigint promotion, and the POSSIBLE_BYTEA review flag (never applied automatically).
7.3.0: there is no `date` type: every date column is `timestamp` without time zone. A column whose NAME has the word DATE or DT (AUDIT_DT, TRANS_DATE)
is parsed with the formats CYYMMDD, YYYYDDD, YYYYMMDD, YYMMDD, YYYY_MM_DD, YYYY-MM-DD (and YYYY/MM/DD, MM/DD/YYYY, the timestamp formats).
"""
import re

YEAR_MIN, YEAR_MAX = 1900, 2200          # a value is a date only when its year lies in this range
DATE_THRESHOLD = 0.8                     # share of non-sentinel, non-empty values that must be calendar-valid dates in ONE format
YY_PIVOT = 50                            # YYMMDD: 00-49 -> 2000-2049, 50-99 -> 1950-1999 (CYYMMDD: C=0 -> 19YY, C=1 -> 20YY)

# There is NO `date` type in VSAM tables (7.3.0): every date column is `timestamp` (without time zone).
DATE_TYPE = "timestamp"


def _ymd(g):
    return int(g[0]), int(g[1]), int(g[2]), 0, 0, 0


def _mdy(g):
    return int(g[2]), int(g[0]), int(g[1]), 0, 0, 0


def _ymd_hms(g):
    return int(g[0]), int(g[1]), int(g[2]), int(g[3]), int(g[4]), int(g[5])


def _cyymmdd(g):                          # C = 0 -> 19YY, C = 1 -> 20YY (any other century digit is not a date)
    c = int(g[0])
    return (1900 + 100 * c + int(g[1]), int(g[2]), int(g[3]), 0, 0, 0) if c in (0, 1) else None


def _yyyyddd(g):                          # Julian: year + day of the year (1-365, 366 in a leap year)
    from datetime import date, timedelta
    y, ddd = int(g[0]), int(g[1])
    if not (1 <= y <= 9999) or not (1 <= ddd <= (366 if (y % 4 == 0 and y % 100 != 0) or y % 400 == 0 else 365)):
        return None
    d = date(y, 1, 1) + timedelta(days=ddd - 1)
    return d.year, d.month, d.day, 0, 0, 0


def _yymmdd(g):
    yy = int(g[0])
    return (2000 if yy < YY_PIVOT else 1900) + yy, int(g[1]), int(g[2]), 0, 0, 0


# (name, regex, parser -> (y, m, d, hh, mi, ss) | None); the order is the order values are tried in
FORMATS = [
    ("YYYYMMDD", re.compile(r"(\d{4})(\d{2})(\d{2})"), _ymd),
    ("YYYY-MM-DD", re.compile(r"(\d{4})-(\d{2})-(\d{2})"), _ymd),
    ("YYYY_MM_DD", re.compile(r"(\d{4})_(\d{2})_(\d{2})"), _ymd),
    ("YYYY/MM/DD", re.compile(r"(\d{4})/(\d{2})/(\d{2})"), _ymd),
    ("MM/DD/YYYY", re.compile(r"(\d{2})/(\d{2})/(\d{4})"), _mdy),
    ("YYYYMMDDHHMMSS", re.compile(r"(\d{4})(\d{2})(\d{2})(\d{2})(\d{2})(\d{2})"), _ymd_hms),
    ("YYYY-MM-DD HH:MM:SS", re.compile(r"(\d{4})-(\d{2})-(\d{2}) (\d{2}):(\d{2}):(\d{2})(?:\.\d{1,6})?"), _ymd_hms),
    ("YYYY-MM-DDTHH:MM:SS", re.compile(r"(\d{4})-(\d{2})-(\d{2})T(\d{2}):(\d{2}):(\d{2})(?:\.\d{1,6})?"), _ymd_hms),
    ("CYYMMDD", re.compile(r"(\d)(\d{2})(\d{2})(\d{2})"), _cyymmdd),
    ("YYYYDDD", re.compile(r"(\d{4})(\d{3})"), _yyyyddd),
    ("YYMMDD", re.compile(r"(\d{2})(\d{2})(\d{2})"), _yymmdd),
]
_BY_NAME = {n: (rx, fn) for n, rx, fn in FORMATS}
# 6- and 7-digit formats are only tried for a column whose NAME says it is a date (they are ambiguous with amounts and codes)
NAME_ONLY = {"CYYMMDD", "YYYYDDD", "YYMMDD"}
COMPACT = {"YYYYMMDD", "YYYYMMDDHHMMSS"}                 # digits only: a column must be a date by its name or by its copybook picture
SEPARATED = {n for n, _, _ in FORMATS} - NAME_ONLY - COMPACT
ALL_FORMATS = {n for n, _, _ in FORMATS}
TIMESTAMP_SHAPED = {"YYYYMMDDHHMMSS", "YYYY-MM-DD HH:MM:SS", "YYYY-MM-DDTHH:MM:SS"}

# sentinel dates: all-0 or all-9 values of any length up to a timestamp (0, 000000, 999999, 0000000, 9999999, 00000000, 99999999, 00000000000000, ...) and the
# separated shapes, also with a time part; they are legal values, loaded as NULL
SENTINEL_RE = re.compile(
    r"^(?:(?:0{1,14}|9{1,14})"
    r"|(?:0{4}[-_/]0{2}[-_/]0{2}|9{4}[-_/]9{2}[-_/]9{2}|0{2}/0{2}/0{4}|9{2}/9{2}/9{4})(?:[ T](?:0{2}:0{2}:0{2}|9{2}:9{2}:9{2})(?:\.0+|\.9+)?)?)$")


def is_sentinel_date(value):
    return bool(SENTINEL_RE.match(str(value).strip()))


def date_name_match(name):
    """True when the column NAME contains one of the exact words DATE or DT (word boundaries: AUDIT_DT, ACCT_DATE_OPEN, TRANS_DATE, DT_OPEN, DATE_CLOSED;
    not UPDATE_FLAG, VALIDATE_IND or ACCT_DTL)."""
    return bool(re.search(r"(?:^|_)(?:date|dt)(?:_|$)", re.sub(r"[^a-z0-9]+", "_", str(name or "").strip().lower())))


def _calendar_ok(y, m, d, hh=0, mi=0, ss=0):
    import calendar
    if not (YEAR_MIN <= y <= YEAR_MAX and 1 <= m <= 12 and 1 <= d <= calendar.monthrange(y, m)[1]):
        return False
    return 0 <= hh <= 23 and 0 <= mi <= 59 and 0 <= ss <= 59


def all_matches(value, formats=None):
    """The names of EVERY allowed format `value` fits and is calendar-valid in (year 1900-2200). Sentinels are not dates. (A 7-digit value can fit
    CYYMMDD and YYYYDDD.)"""
    v = str(value).strip()
    out = []
    for name, rx, fn in FORMATS:
        if formats is not None and name not in formats:
            continue
        m = rx.fullmatch(v)
        if not m:
            continue
        parts = fn(m.groups())
        if parts and _calendar_ok(*parts):
            out.append(name)
    return out


def match_format(value, formats=None):
    """Name of the first allowed format `value` matches AND is calendar-valid in, else None."""
    found = all_matches(value, formats)
    return found[0] if found else None


def format_kind(name):
    """There is no `date` type in VSAM tables: every date / timestamp format loads into `timestamp` (without time zone)."""
    return DATE_TYPE


def formats_for_column(name=None, pic_candidate=None):
    """The formats a column may be tested against: a column whose NAME has the word DATE / DT may use every format (the 6- and 7-digit ones too); a column
    whose copybook PICTURE can hold a date (9(8), X(8), X(10), 9(14), X(14), X(19), X(26)) the compact and separated ones; any other column the separated ones."""
    if date_name_match(name):
        return set(ALL_FORMATS)
    if pic_candidate:
        return set(SEPARATED) | set(COMPACT)
    return set(SEPARATED)


def detect_date_type(values, formats=None, threshold=DATE_THRESHOLD, allow_digits_only=None):
    """
    values: the non-empty stripped values of a column (a list or a pandas Series; each DISTINCT value is validated once, weighted by its count).
    Returns {"type": "timestamp" | None, "format", "share", "valid", "non_sentinel", "sentinels", "ambiguous": [formats], "shares": {format: share}}.
    A column becomes a timestamp when >= `threshold` (80%) of its NON-SENTINEL values are calendar-valid dates in ONE format. When two formats both reach
    the threshold (a 7-digit column that is valid as CYYMMDD and as YYYYDDD) the column is AMBIGUOUS: no format is chosen (`ambiguous` lists them).
    `formats` limits the formats tried (see formats_for_column); the old flag allow_digits_only=False means "separated formats only".
    """
    from collections import Counter
    if formats is None:
        formats = set(ALL_FORMATS) if allow_digits_only is None else (set(SEPARATED) | set(COMPACT) if allow_digits_only else set(SEPARATED))
    vc = values.value_counts().to_dict() if hasattr(values, "value_counts") else dict(Counter(values))
    sentinels = sum(n for v, n in vc.items() if is_sentinel_date(v))
    rest = {v: n for v, n in vc.items() if not is_sentinel_date(v)}
    total = sum(rest.values())
    out = {"type": None, "format": None, "share": 0.0, "valid": 0, "non_sentinel": total, "sentinels": sentinels, "ambiguous": [], "shares": {}}
    if not total:
        return out
    counts = {}
    for v, n in rest.items():
        for f in all_matches(v, formats):
            counts[f] = counts.get(f, 0) + n
    out["shares"] = {f: c / total for f, c in counts.items()}
    if counts:
        best = max(counts, key=lambda k: counts[k])
        out.update(format=best, valid=counts[best], share=counts[best] / total)
        reach = [f for f, c in counts.items() if c / total >= threshold]
        if len(reach) > 1:
            out.update(format=None, valid=0, share=0.0, ambiguous=sorted(reach))
        elif out["share"] >= threshold:
            out["type"] = DATE_TYPE
        else:
            out["format"] = None if out["share"] < threshold else best
    return out


def date_iso(value, kind="timestamp", fmt=None):
    """The ISO text PostgreSQL gets for a date value (None for a sentinel or an empty value; the value itself when it is not a date): the format `fmt`
    when given (strict), otherwise the first generic format that fits - mirrors Step 06's SQL."""
    v = str(value).strip()
    if not v or is_sentinel_date(v):
        return None
    names = [fmt] if fmt else [n for n, _, _ in FORMATS if n not in NAME_ONLY]
    for name in names:
        rx, fn = _BY_NAME.get(name, (None, None))
        m = rx.fullmatch(v) if rx else None
        if not m:
            continue
        parts = fn(m.groups())
        if not parts:
            return v if fmt is None else "~invalid~" + v
        y, mo, d, hh, mi, ss = parts
        iso = f"{y:04d}-{mo:02d}-{d:02d}"
        if name in TIMESTAMP_SHAPED:
            frac = re.search(r"\.\d{1,6}$", v)
            return f"{iso} {hh:02d}:{mi:02d}:{ss:02d}" + (frac.group(0) if frac else "")
        return iso
    return v if fmt is None else "~invalid~" + v


def pg_date_valid(value, kind="timestamp", fmt=None):
    """Would PostgreSQL accept `value` after the Step 06 normalisation (sentinels and empties load as NULL)? With `fmt` only that format counts."""
    import calendar
    iso = date_iso(value, kind, fmt)
    if iso is None:
        return True
    m = re.fullmatch(r"(\d{4})-(\d{2})-(\d{2})(?: (\d{2}):(\d{2}):(\d{2})(?:\.\d{1,6})?)?", iso)
    if not m:
        return False
    y, mo, d = int(m.group(1)), int(m.group(2)), int(m.group(3))
    if not (1 <= y <= 9999 and 1 <= mo <= 12 and 1 <= d <= calendar.monthrange(y, mo)[1]):
        return False
    if m.group(4) is not None:
        return int(m.group(4)) <= 23 and int(m.group(5)) <= 59 and int(m.group(6)) <= 59
    return True


# -----------------------------------------------------------------------------
# char(n) / bytea decisions for PIC X(n) / A(n)
# -----------------------------------------------------------------------------
def char_length_decision(raw_values, n):
    """
    raw_values: the values AS READ (no trimming). char(n) when EVERY non-empty value has length exactly n, otherwise varchar(n); a value longer
    than n widens to varchar(max_len + 4). Returns (type or None, note): None = keep the copybook type (varchar(n)).
    """
    non_empty = [v for v in raw_values if str(v).strip() != ""]
    if not non_empty:
        return None, ""
    longest = max(len(v) for v in non_empty)
    if longest > n:
        return f"varchar({longest + 4})", f"WIDENED:{n}->{longest + 4}"
    if all(len(v) == n for v in non_empty):
        return f"char({n})", "ALL_VALUES_EXACTLY_N"
    return None, ""


def possible_bytea(raw_values, n):
    """PIC X(n) holding raw bytes exported as hex: every non-empty value is exactly 2n hex digits and at least one has a letter A-F (a REVIEW flag only)."""
    non_empty = [str(v).strip() for v in raw_values if str(v).strip() != ""]
    if not non_empty or n < 1:
        return False
    rx = re.compile(r"[0-9A-Fa-f]{%d}" % (2 * n))
    return all(rx.fullmatch(v) for v in non_empty) and any(re.search(r"[A-Fa-f]", v) for v in non_empty)


# -----------------------------------------------------------------------------
# type_overrides sheet: datatype whitelist
# -----------------------------------------------------------------------------
_ALIASES = {"int": "integer", "int4": "integer", "int2": "smallint", "int8": "bigint", "decimal": "numeric", "float4": "real", "float8": "double precision",
            "character varying": "varchar", "character": "char", "timestamp without time zone": "timestamp", "bool": "boolean"}
_BASE_WITH_ARGS = {"varchar": 2, "char": 1, "numeric": 2, "timestamp": 1}      # allowed (n[,m]) arguments
_BASE_PLAIN = {"text", "smallint", "integer", "bigint", "real", "double precision", "date", "bytea", "boolean"}


def valid_datatype(raw):
    """Normalised PostgreSQL type of a `type_overrides` row, or None when it is not on the whitelist (varchar / char / text / smallint / integer / bigint /
    numeric / real / double precision / date / timestamp / bytea / boolean, with an optional (n[,m]))."""
    t = re.sub(r"\s+", " ", str(raw or "").strip().lower())
    m = re.fullmatch(r"([a-z ]+?)\s*(?:\(\s*(\d+)\s*(?:,\s*(\d+)\s*)?\))?", t)
    if not m:
        return None
    base = _ALIASES.get(m.group(1).strip(), m.group(1).strip())
    n, s = m.group(2), m.group(3)
    if base in _BASE_PLAIN:
        return base if n is None else None
    if base in _BASE_WITH_ARGS:
        if base in ("varchar", "char") and (n is None or s is not None or int(n) < 1):
            return None
        if base == "numeric" and n is None:
            return "numeric" if s is None else None
        if base == "numeric" and (int(n) < 1 or (s is not None and int(s) > int(n))):
            return None
        if base == "timestamp" and s is not None:
            return None
        return base + (f"({n}" + (f",{s}" if s is not None else "") + ")" if n is not None else "")
    return None


# -----------------------------------------------------------------------------
# --agile-mode infer|cpy (the AGILETIC source company only)
# -----------------------------------------------------------------------------
AGILE_MODES = ("cpy", "infer")
DEFAULT_AGILE_MODE = "cpy"


def is_agiletic(company):
    """Only source companies matching AGILETIC are affected by --agile-mode; every other company is untouched."""
    return "AGILETIC" in str(company or "").upper()


def resolve_agile_mode(flag=None):
    """cpy (default: AGILETIC files are handled like every other company - copybook columns, keys and types) or infer (copybook ignored: columns = file headers,
    types inferred from the data, the key = korg_overrides row or the unique column combination found in the data). Flag > env SWEEP_AGILE_MODE > default."""
    import os
    mode = (flag or os.environ.get("SWEEP_AGILE_MODE") or DEFAULT_AGILE_MODE).strip().lower()
    if mode not in AGILE_MODES:
        raise ValueError(f"--agile-mode must be one of {', '.join(AGILE_MODES)}, not {mode!r}")
    return mode


def add_agile_arg(parser):
    parser.add_argument("--agile-mode", choices=list(AGILE_MODES), default=None,
                        help="AGILETIC source company only. cpy (default): handled like every other company (columns, key and types from the copybook; a file with no "
                             "copybook follows the normal no-copybook path). infer: the copybook is ignored - columns are the file headers, types are inferred from the data, "
                             "the key is the korg_overrides row or the unique column combination found in the data (applied as AUTO_DISCOVERED; review it before Step 04). "
                             "Env SWEEP_AGILE_MODE; Steps 02, 03 and 04 must use the same mode")
