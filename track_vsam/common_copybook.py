#!/usr/bin/env python3
"""
track_vsam/common_copybook.py - COBOL copybook parsing, SQL type derivation and column-profile merging.
"""
import re
from datetime import datetime
import pandas as pd
from engine.core.sweep_common import norm_col
from track_vsam.common_cobol import read_copybook_tree
from track_vsam.common_config import FN
from track_vsam.common_types import date_name_match, detect_date_type, formats_for_column


def norm_usage(u):
    """COMPUTATIONAL-3 / PACKED-DECIMAL -> COMP-3, COMPUTATIONAL / BINARY -> COMP."""
    u = (u or "").upper().replace("COMPUTATIONAL", "COMP")
    return {"BINARY": "COMP", "PACKED-DECIMAL": "COMP-3"}.get(u, u)


def dedupe(names):
    seen, out = {}, []
    for n in names:
        if n in seen:
            seen[n] += 1
            out.append(f"{n}_{seen[n]}")
        else:
            seen[n] = 0
            out.append(n)
    return out


def parse_filename(name):
    """
    FDICSWP_<COMPANY>_<SOURCE>_FLAT[_<timestamp>].csv[.gz] -> (company_token, source, date | datetime | None)
    The timestamp is interpreted by `extract_version_key` (MMDDYYYY, YYYYMMDD, YYMMDD, YYYYMMDDHHMMSS ...).
    """
    m = FN.match(name)
    if not m:
        return None
    co, src, stamp = m.groups()
    from track_vsam.common_files import extract_version_key      # imported lazily: common_files imports this module
    digits = re.sub(r"\D", "", stamp or "")
    key = re.sub(r"\D", "", extract_version_key(digits)) if digits else ""
    dt = None
    try:
        if len(key) >= 14:
            dt = datetime.strptime(key[:14], "%Y%m%d%H%M%S")
        elif len(key) == 8:
            dt = datetime.strptime(key, "%Y%m%d").date()
        elif len(key) == 6:
            dt = datetime.strptime(key, "%y%m%d").date()
    except ValueError:
        dt = None
    return co.upper(), src.upper(), dt


def infer_columns_from_df(df: pd.DataFrame) -> list:
    """
    Infers column names and PostgreSQL datatypes directly from a DataFrame's header and data.
    Used for AGILETIC source company or when copybook is missing.
    """
    inferred_cols = []
    if df is None or df.empty:
        return inferred_cols

    for col_name in df.columns:
        c_norm = norm_col(col_name)
        val = df[col_name]
        col_series = val.iloc[:, 0] if isinstance(val, pd.DataFrame) else val
        s_clean = col_series.dropna().astype(str).str.strip()
        s_non_empty = s_clean[s_clean != ""]
        # dates -> `timestamp` (there is no date type): >= 80% of the non-sentinel values are calendar-valid dates in ONE format. A column whose NAME has the word
        # DATE or DT (AUDIT_DT, TRANS_DATE) may use every format (CYYMMDD, YYYYDDD, YYMMDD, ... too), any other column only the separated ones; sentinel dates
        # (0, 000000, 999999, 0000-00-00, ...) are legal values that Step 06 loads as NULL
        date_decision = detect_date_type(s_non_empty, formats=formats_for_column(c_norm if date_name_match(c_norm) or date_name_match(col_name) else None)) \
            if len(s_non_empty) else {"type": None}
        date_format = None
        if s_non_empty.empty:
            sql_type = "text"
        elif date_decision["type"]:
            sql_type = date_decision["type"]
            date_format = date_decision["format"]
        elif (s_non_empty.str.fullmatch(r"^-?\d+$").sum() / len(s_non_empty)) == 1.0:
            max_len = int(s_non_empty.str.len().max())
            sql_type = "integer" if max_len <= 9 else "bigint"
        elif (s_non_empty.str.fullmatch(r"^-?\d+(\.\d+)?$").sum() / len(s_non_empty)) >= 0.9:
            sql_type = "numeric"
        else:
            max_len = int(s_non_empty.str.len().max())
            sql_type = f"varchar({max(max_len + 4, 10)})" if max_len <= 255 else "text"

        inferred_cols.append({
            "col_name": c_norm,
            "sql_type": sql_type,
            "is_filler": "NO",
            "date_format": date_format,
        })
    return inferred_cols


# -----------------------------------------------------------------------------
# Copybook Parser
# -----------------------------------------------------------------------------
def usage_kind(usage):
    """The storage class of a field: 'comp1' / 'comp2' (floating), 'binary' (COMP, COMP-4, COMP-5, BINARY), 'packed' (COMP-3) or 'zoned' (DISPLAY / none)."""
    u = norm_usage(usage)
    if u == "COMP-1":
        return "comp1"
    if u == "COMP-2":
        return "comp2"
    if u in ("COMP", "COMP-4", "COMP-5"):
        return "binary"
    if u == "COMP-3":
        return "packed"
    return "zoned"


def _expand_pic(pic):
    return re.sub(r"([A-Za-z9])\((\d+)\)", lambda m: m.group(1) * int(m.group(2)), (pic or "").upper().replace(" ", ""))


def pic_digits(pic):
    """(p, s, signed) of a numeric picture S9(p)V9(s) / 9(p)V9(s): the DIGITS before and after the implied decimal point (the sign S and the V are not
    digits). None for a picture that is not purely numeric (alphanumeric, edited Z / $ / comma / . pictures, unknown)."""
    p = _expand_pic(pic)
    if not p or "9" not in p or not set(p) <= set("S9V"):
        return None
    ip, _, dp = p.replace("S", "").partition("V")
    return len(ip), len(dp), "S" in p


def sql_type(pic, usage):
    """
    The STANDARD copybook -> PostgreSQL type (7.2.0):
      PIC X(n) / A(n)                              varchar(n)   (the data may turn it into char(n), see Step 03)
      packed COMP-3 and zoned DISPLAY 9(p)V9(s)    numeric(p+s, s)  ALWAYS numeric, also when s = 0; never real / float
      binary COMP / COMP-4 / COMP-5 / BINARY       1-4 digits smallint | 5-9 integer | 10-18 bigint | >18 numeric(p,0); with V numeric(p+s, s)
      COMP-1 real, COMP-2 double precision
      anything else (edited pictures, unknown)     text
    """
    kind = usage_kind(usage)
    if kind == "comp1":
        return "real"
    if kind == "comp2":
        return "double precision"
    num = pic_digits(pic)
    if num:
        p, s, _signed = num
        tot = p + s
        if kind == "binary" and s == 0:
            return "smallint" if tot <= 4 else "integer" if tot <= 9 else "bigint" if tot <= 18 else f"numeric({tot},0)"
        return f"numeric({tot},{s})"
    x = _expand_pic(pic)
    if x and set(x) <= set("XA9") and ("X" in x or "A" in x):
        return f"varchar({len(x)})"
    return "text"


def field_lengths(pic, usage):
    """(display length, storage length in bytes) of a field - consistent with sql_type: p and s count digits only."""
    kind = usage_kind(usage)
    if kind == "comp1":
        return 4, 4
    if kind == "comp2":
        return 8, 8
    x = _expand_pic(pic)
    if "X" in x or "A" in x:
        return len(x), len(x)
    digits = x.count("9")
    if kind == "binary":
        return digits, 2 if digits <= 4 else 4 if digits <= 9 else 8
    if kind == "packed":
        return digits, digits // 2 + 1
    return digits, digits


def parse_copybook(path):
    root = read_copybook_tree(path)
    stack = [root]
    while stack:                      # normalise raw usage / defaults on every node
        node = stack.pop()
        stack.extend(node["children"])
        node["usage"] = norm_usage(node["usage_raw"]) if node.get("usage_raw") else None

    def flat(nodes, sfx=""):
        for n in nodes:
            if n["redef"]:
                continue
            for i in range(1, (n["occurs"] or 1) + 1):
                s2 = sfx + (f"_{i}" if n["occurs"] else "")
                if n["children"]:
                    yield from flat(n["children"], s2)
                elif n["pic"] or n["usage"] in ("COMP-1", "COMP-2"):
                    ld, ls = field_lengths(n["pic"], n["usage"])
                    yield {
                        "name": n["name"] + s2, "pic": n["pic"], "usage": n["usage"],
                        "filler": n["name"].upper() == "FILLER", "len_display": ld, "len_storage": ls,
                        "sql_type": sql_type(n["pic"], n["usage"])
                    }
    return list(flat(root["children"]))


def copybook_types(fields):
    names = dedupe([norm_col(f["name"]) for f in fields])
    return dict(zip(names, [f["sql_type"] for f in fields]))


# -----------------------------------------------------------------------------
# Target Profiles Merger for Multi-Company Shared Tables
# -----------------------------------------------------------------------------
def _num_info(t):
    t = t.lower()
    if t in ("smallint", "integer", "bigint"):
        return {"smallint": (5, 0), "integer": (10, 0), "bigint": (19, 0)}[t]
    m = re.fullmatch(r"numeric\((\d+),(\d+)\)", t)
    return (int(m.group(1)), int(m.group(2))) if m else ("any", 0) if t == "numeric" else None


def merge_type(a, b):
    if a == b:
        return a
    ta, tb = a.lower(), b.lower()
    va, vb = re.fullmatch(r"(?:var)?char\((\d+)\)", ta), re.fullmatch(r"(?:var)?char\((\d+)\)", tb)
    if va and vb:
        return f"varchar({max(int(va.group(1)), int(vb.group(1)))})"      # char(n) with char(n) is handled by a == b above; any other mix is varchar
    na, nb = _num_info(ta), _num_info(tb)
    if na and nb:
        if na[0] == "any" or nb[0] == "any":
            return "numeric"
        scale = max(na[1], nb[1])
        ints = max(na[0] - na[1], nb[0] - nb[1])
        if na[1] == 0 and nb[1] == 0:
            return "bigint" if max(na[0], nb[0]) > 10 else "integer"
        return f"numeric({ints + scale},{scale})"
    if {ta, tb} <= {"date", "timestamp"}:
        return "timestamp"
    return "text"


def merge_profiles(plist):
    import copy
    base = copy.deepcopy(plist[0])
    byname = {c["name"]: c for c in base["columns"]}
    for p in plist[1:]:
        for c in p["columns"]:
            if c["name"] in byname:
                byname[c["name"]]["sql_type"] = merge_type(byname[c["name"]]["sql_type"], c["sql_type"])
            else:
                nc = copy.deepcopy(c)
                base["columns"].append(nc)
                byname[nc["name"]] = nc
    keys = [list(p.get("key") or []) for p in plist]
    common = [k for k in keys[0] if all(k in kk for kk in keys)]
    if all(kk == keys[0] for kk in keys):
        base["key"] = keys[0]
    else:
        base["key"] = common
        base["key_source"] = "SHARED_COMMON_COLUMNS" if common else "NONE"
    base["shared_by"] = sorted({f"{p.get('company')}|{p.get('source_file')}" for p in plist})
    base["issues"] = list(base.get("issues", [])) + [
        f"SHARED_TABLE_MULTI_COMPANY:{len(base['shared_by'])} sources, key {base['key']} verified per company only"
    ]
    return base


def target_profiles(lm, prof):
    out = {}
    for (s, t), g in lm.groupby(["target_schema", "target_table"]):
        ps = []
        for co, src in dict.fromkeys(zip(g["source_company"], g["source_file"])):
            p = prof.get(f"{co}|{src}")
            if p and p.get("status") == "OK":
                ps.append(p)
        if ps:
            out[(s, t)] = ps[0] if len(ps) == 1 else merge_profiles(ps)
    return out
