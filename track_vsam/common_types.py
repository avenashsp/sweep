"""
track_vsam/common_types.py - the VSAM datatype STANDARD helpers (7.2.0): sentinel dates, calendar-valid date / timestamp detection, the char(n)
and bytea decisions, and the datatype whitelist of the `type_overrides` sheet. The same rules are written in SQL by Step 06
(track_vsam/vsam_06_pipeline.py); the two must agree, so the formats and sentinels live here and are mirrored there.

The type of a column always comes from the matched copybook field (common_copybook.sql_type); the DATA decides only where listed:
  char(n) / varchar(n), date / timestamp, bigint promotion, and the POSSIBLE_BYTEA review flag (never applied automatically).
"""
import re

YEAR_MIN, YEAR_MAX = 1900, 2200          # a value is a date only when its year lies in this range
DATE_THRESHOLD = 0.8                     # share of non-sentinel, non-empty values that must be calendar-valid dates in ONE format

# (name, regex, group order) - "ymd" / "mdy"; timestamps have the time groups after the date groups
_DATE_FORMATS = [
    ("YYYYMMDD", re.compile(r"(\d{4})(\d{2})(\d{2})"), "ymd"),
    ("YYYY-MM-DD", re.compile(r"(\d{4})-(\d{2})-(\d{2})"), "ymd"),
    ("YYYY_MM_DD", re.compile(r"(\d{4})_(\d{2})_(\d{2})"), "ymd"),
    ("MM/DD/YYYY", re.compile(r"(\d{2})/(\d{2})/(\d{4})"), "mdy"),
]
_TS_FORMATS = [
    ("YYYYMMDDHHMMSS", re.compile(r"(\d{4})(\d{2})(\d{2})(\d{2})(\d{2})(\d{2})"), "ymd"),
    ("YYYY-MM-DD HH:MM:SS", re.compile(r"(\d{4})-(\d{2})-(\d{2}) (\d{2}):(\d{2}):(\d{2})(\.\d{1,6})?"), "ymd"),
    ("YYYY-MM-DDTHH:MM:SS", re.compile(r"(\d{4})-(\d{2})-(\d{2})T(\d{2}):(\d{2}):(\d{2})(\.\d{1,6})?"), "ymd"),
]
# formats with a separator: the only ones a column that is NOT a date candidate by its copybook picture may match
SEPARATED = {"YYYY-MM-DD", "YYYY_MM_DD", "MM/DD/YYYY", "YYYY-MM-DD HH:MM:SS", "YYYY-MM-DDTHH:MM:SS"}

# sentinel dates: all-0 or all-9 date shapes (also with a time part); legal values, loaded as NULL
SENTINEL_RE = re.compile(
    r"^(?:(?:0{8}|9{8}|0{14}|9{14})"
    r"|(?:0{4}[-_]0{2}[-_]0{2}|9{4}[-_]9{2}[-_]9{2}|0{2}/0{2}/0{4}|9{2}/9{2}/9{4})(?:[ T](?:0{2}:0{2}:0{2}|9{2}:9{2}:9{2})(?:\.0+|\.9+)?)?)$")


def is_sentinel_date(value):
    return bool(SENTINEL_RE.match(str(value).strip()))


def _calendar_ok(y, m, d, hh=0, mi=0, ss=0):
    import calendar
    if not (YEAR_MIN <= y <= YEAR_MAX and 1 <= m <= 12 and 1 <= d <= calendar.monthrange(y, m)[1]):
        return False
    return 0 <= hh <= 23 and 0 <= mi <= 59 and 0 <= ss <= 59


def match_format(value, formats=None):
    """Name of the (date | timestamp) format `value` matches AND is calendar-valid in (year 1900-2200), else None. Sentinels are not dates."""
    v = str(value).strip()
    for name, rx, order in (_DATE_FORMATS + _TS_FORMATS):
        if formats is not None and name not in formats:
            continue
        m = rx.fullmatch(v)
        if not m:
            continue
        g = [int(x) for x in m.groups()[:6] if x is not None and not x.startswith(".")]
        y, mo, d = (g[0], g[1], g[2]) if order == "ymd" else (g[2], g[0], g[1])
        if _calendar_ok(y, mo, d, *(g[3:6] if len(g) >= 6 else (0, 0, 0))):
            return name
    return None


def format_kind(name):
    return "timestamp" if name in {f[0] for f in _TS_FORMATS} else "date"


def detect_date_type(values, allow_digits_only=True, threshold=DATE_THRESHOLD):
    """
    values: the non-empty stripped values of a column (a list or a pandas Series; each DISTINCT value is validated once, weighted by its count).
    Returns {"type": "date" | "timestamp" | None, "format", "share", "valid", "non_sentinel", "sentinels"}. A column becomes date / timestamp when
    >= `threshold` of its NON-SENTINEL values are calendar-valid dates in ONE format.
    allow_digits_only=False (a column that is not a date candidate by its picture): the compact YYYYMMDD / YYYYMMDDHHMMSS formats are ignored,
    so an 8-digit amount is never taken for a date.
    """
    from collections import Counter
    vc = values.value_counts().to_dict() if hasattr(values, "value_counts") else dict(Counter(values))
    sentinels = sum(n for v, n in vc.items() if is_sentinel_date(v))
    rest = {v: n for v, n in vc.items() if not is_sentinel_date(v)}
    total = sum(rest.values())
    out = {"type": None, "format": None, "share": 0.0, "valid": 0, "non_sentinel": total, "sentinels": sentinels}
    if not total:
        return out
    counts = {}
    for v, n in rest.items():
        f = match_format(v, None if allow_digits_only else SEPARATED)
        if f:
            counts[f] = counts.get(f, 0) + n
    if counts:
        best = max(counts, key=lambda k: counts[k])
        out.update(format=best, valid=counts[best], share=counts[best] / total)
        if out["share"] >= threshold:
            out["type"] = format_kind(best)
    return out


def date_iso(value, kind="date"):
    """The ISO text PostgreSQL gets for a date / timestamp value (None for a sentinel, "" when it is not a date at all) - mirrors Step 06's SQL."""
    v = str(value).strip()
    if not v or is_sentinel_date(v):
        return None
    for name, rx, order in (_DATE_FORMATS + _TS_FORMATS):
        m = rx.fullmatch(v)
        if m:
            g = m.groups()
            if order == "mdy":
                d = f"{g[2]}-{g[0]}-{g[1]}"
            else:
                d = f"{g[0]}-{g[1]}-{g[2]}"
            if name in {f[0] for f in _TS_FORMATS}:
                t = f"{g[3]}:{g[4]}:{g[5]}" + (g[6] if len(g) > 6 and g[6] else "")
                return f"{d} {t}" if kind == "timestamp" else d
            return d
    return v


def pg_date_valid(value, kind="date"):
    """Would PostgreSQL accept `value` as a date / timestamp after the Step 06 normalisation (sentinels and empties load as NULL)?"""
    import calendar
    iso = date_iso(value, kind)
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
