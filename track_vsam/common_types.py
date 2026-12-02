"""
track_vsam/common_types.py - the VSAM datatype helpers: the varchar widening, the bytea review flag, the datatype whitelist of the `type_overrides`
sheet and the AGILETIC mode flag.

7.4.0 - RAW BRONZE. The type of a column comes ONLY from the matched copybook field (common_copybook.sql_type): PIC X(n) / A(n) and plain PIC 9(n)
are varchar(n) (leading zeros kept), decimal / packed numbers are numeric(p+s, s), binary COMP is smallint / integer / bigint, COMP-1 / COMP-2 are
real / double precision. The data decides only: widening of a varchar(n) to the longest value seen + HEADROOM, the bigint promotion of a big COMP field
and the POSSIBLE_BYTEA review flag (never applied automatically). There is NO date / timestamp detection or conversion any more: dates are loaded as the
text the file holds (conversions are done in silver, by the data models).
"""
import re

HEADROOM = 2                             # a varchar(n) widened to the longest value gets this many extra characters


# -----------------------------------------------------------------------------
# varchar widening / bytea review flag
# -----------------------------------------------------------------------------
def widen_varchar(raw_values, n):
    """
    raw_values: the values AS READ. Returns (type or None, note): varchar(longest + HEADROOM) when a value (trailing spaces ignored, leading zeros and
    leading spaces kept) is longer than n, else None = keep the copybook type varchar(n).
    """
    lens = [len(str(v).rstrip()) for v in raw_values if str(v).strip() != ""]
    longest = max(lens) if lens else 0
    if longest > n:
        return f"varchar({longest + HEADROOM})", f"WIDENED:{n}->{longest + HEADROOM} (longest value {longest})"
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
