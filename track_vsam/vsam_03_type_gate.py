#!/usr/bin/env python3
"""
=============================================================================
track_vsam/vsam_03_type_gate.py - Step 03: Type Gate, PK Verification & Schema Column Detection
=============================================================================
Reads the latest file version for each table from S3/local data and performs:
  1. PK Uniqueness Verification: confirms key columns (single or composite) are
     truly unique across all rows in the actual data.
  2. Schema Column Detection: for tables mapped to multiple schemas, finds the
     single column where the data values match the schema number (last 3 digits).
  3. Datatype Validation: checks that actual data matches the SQL types from
     Step 01 copybook extraction.
  4. Multi-Version Propagation: applies the analysis from the latest version
     across all historical versions of each table, generating a file-level
     report for every file in S3.

Generates:
  - outputs/vsam/vsam_03_type_gate.json        (full profile per source)
  - outputs/vsam/vsam_03_type_gate_status.csv  (file-level pass/fail)
  - reports/vsam/<db>_vsam_03_type_gate_report_<ts>.xlsx
=============================================================================
"""
import sys
import os
import re
import json
import time
import argparse
from pathlib import Path

import pandas as pd

from engine.core.sweep_common import (
    log_summary,
    VSAM_REPORTS_DIR,
    clip_error,
    AWS_REGION,
    get_logger,
    get_timestamp,
    get_db_name,
    generate_excel_report,
    AWS_ERRORS,
    FILE_READ_ERRORS,
    norm_col,
)
import engine.core.sweep_audit as sweep_audit
from engine.core.sweep_merge import merge_csv, merge_json
from engine.core.sweep_targeting import add_targeting_args, selector_or_exit, validate_or_exit
from track_vsam.common_colmap import effective_columns_meta
from track_vsam.common_copybook import _expand_pic, usage_kind
from track_vsam.common_mapping import resolve_type_overrides
from track_vsam.common_types import (DATE_TYPE, add_agile_arg, char_length_decision, date_name_match, detect_date_type, formats_for_column,
                                     is_agiletic as is_agiletic_company, pg_date_valid, possible_bytea, resolve_agile_mode)
from track_vsam.vsam_common import (
    _opener,
    check_schema_col_is_pk,
    delim_for,
    extract_version_key,
    filter_invalid_rows,
    filter_latest_versions,
    find_unique_key_columns_sequential,
    get_korg_override_pkey,
    get_last_3_digits,
    infer_columns_from_df,
    load_copybook_korg_mapping,
    load_csv_safe,
    OUT,
)

logger = get_logger("vsam_03_type_gate", "vsam_03_type_gate")

MAX_ROWS = None      # rows read per file: ALL by default (7.3.0); `--rows N` reads only the first N (the env variable VSAM_ANALYZE_MAX_ROWS is no longer used)


def parse_rows(value):
    """--rows value: a positive integer, or 'all' (None = every row). Raises ValueError otherwise."""
    text = str(value).strip().lower()
    if text == "all":
        return None
    try:
        n = int(text)
    except ValueError:
        raise ValueError(f"--rows must be a positive integer or 'all', got {value!r}")
    if n < 1:
        raise ValueError(f"--rows must be a positive integer or 'all', got {value!r}")
    return n


def make_columns_unique(cols):
    """
    Ensures every column name in cols is unique.
    If duplicate column names exist in file headers or copybooks,
    appends an incrementing numeric suffix: col, col_1, col_2.
    """
    seen = {}
    out = []
    for c in cols:
        norm_c = norm_col(str(c).strip())
        if norm_c not in seen:
            seen[norm_c] = 0
            out.append(norm_c)
        else:
            seen[norm_c] += 1
            out.append(f"{norm_c}_{seen[norm_c]}")
    return out


def read_file_data(path, has_hdr=True, columns_meta=None, nrows=None, mode="quality"):
    """
    Safely reads data from an S3 URI or local file into a pandas DataFrame.
    Every file has headers: column names are taken directly from the first line (header=0).
    In 'quality' mode, filters out invalid and sentinel rows (0s, 9s).
    In 'data' mode, preserves 100% of rows for raw truncate-and-load ingestion.
    """
    p_str = str(path)
    delim = delim_for(p_str)
    df = None

    if p_str.startswith("s3://"):
        try:
            import boto3
            bucket = p_str[5:].split("/")[0]
            key = p_str[5:].split("/", 1)[1] if "/" in p_str[5:] else ""
            s3 = boto3.client("s3", region_name=AWS_REGION)
            resp = s3.get_object(Bucket=bucket, Key=key)
            body = resp["Body"]

            if p_str.lower().endswith((".gz", ".gzip")):
                import gzip
                with gzip.GzipFile(fileobj=body, mode="rb") as gz:
                    df = pd.read_csv(
                        gz, sep=delim, nrows=nrows, dtype=str,
                        header=0, keep_default_na=False,
                        on_bad_lines="skip"
                    )
            else:
                df = pd.read_csv(
                    body, sep=delim, nrows=nrows, dtype=str,
                    header=0, keep_default_na=False,
                    on_bad_lines="skip"
                )
        except AWS_ERRORS as e:
            logger.warning(f"Boto3 read failed for {p_str} ({e}); falling back to standard opener...")
            try:
                with _opener(p_str) as f:
                    df = pd.read_csv(
                        f, sep=delim, nrows=nrows, dtype=str,
                        header=0, keep_default_na=False,
                        on_bad_lines="skip"
                    )
            except FILE_READ_ERRORS as e2:
                logger.error(f"Failed to read S3 file {p_str}: {e2}")
                raise
    else:
        lp = Path(p_str)
        if not lp.exists() or lp.stat().st_size == 0:
            return pd.DataFrame()
        try:
            if p_str.lower().endswith((".gz", ".gzip")):
                import gzip
                with gzip.open(lp, "rt", newline="", encoding="utf-8-sig", errors="replace") as f:
                    df = pd.read_csv(
                        f, sep=delim, nrows=nrows, dtype=str,
                        header=0, keep_default_na=False,
                        on_bad_lines="skip"
                    )
            else:
                with open(lp, "r", newline="", encoding="utf-8-sig", errors="replace") as f:
                    df = pd.read_csv(
                        f, sep=delim, nrows=nrows, dtype=str,
                        header=0, keep_default_na=False,
                        on_bad_lines="skip"
                    )
        except FILE_READ_ERRORS as e:
            logger.error(f"Failed to read local file {lp}: {e}")
            raise

    if df is None or df.empty:
        return df if df is not None else pd.DataFrame()

    # Exact column names taken from the first line of the file!
    df.columns = make_columns_unique(df.columns)
    df = filter_invalid_rows(df)
    return df


def resolve_df_key_cols(df_columns, key_cols):
    """
    Maps key_cols to actual column names present in df_columns,
    handling exact match, prefix/suffix alignment, and underscore differences.
    """
    col_map = {}
    df_col_set = set(df_columns)
    for k in key_cols:
        k_norm = norm_col(k)
        if k_norm in df_col_set:
            col_map[k] = k_norm
            continue
        found = False
        k_clean = k_norm.replace("_", "")
        for df_c in df_columns:
            if df_c == k_norm or df_c.replace("_", "") == k_clean:
                col_map[k] = df_c
                found = True
                break
            if len(df_c) >= 3 and len(k_norm) >= 3:
                if df_c.endswith("_" + k_norm) or k_norm.endswith("_" + df_c):
                    col_map[k] = df_c
                    found = True
                    break
        if not found:
            col_map[k] = k_norm
    return col_map


def verify_pk_uniqueness(df, resolved_key_cols):
    """
    Verifies that resolved_key_cols combination is unique across all rows in df,
    with zero null or blank values.
    Returns: (is_unique: bool, null_count: int, dup_count: int, checked_rows: int, message: str, detail: str)
    """
    valid_cols = [c for c in resolved_key_cols if c in df.columns]
    if not valid_cols or len(valid_cols) != len(resolved_key_cols):
        missing = [c for c in resolved_key_cols if c not in df.columns]
        return False, 0, 0, len(df), f"KEY_COLS_MISSING_IN_DATA:{','.join(missing)}", f"Columns missing: {missing}"

    if df.empty:
        return False, 0, 0, 0, "EMPTY_DATASET", "Dataset is empty"

    sub = df[valid_cols]
    # blank / placeholder keys are not loaded (Step 06 rejects them as PK_BLANK / PK_SENTINEL), so they do not make
    # the key "not unique"; only duplicates among the usable rows do
    bad = sub.isnull() | sub.astype(str).apply(lambda s: s.str.strip().str.lower().isin(["", "none", "nan", "null"])
                                                  | s.str.strip().str.fullmatch(r"9+|9{4}[-_]9{2}[-_]9{2}"))
    null_mask = bad.any(axis=1)
    null_count = int(null_mask.sum())
    usable = sub[~null_mask]
    dup_mask = usable.duplicated(keep=False)
    dup_count = int(usable.duplicated().sum())
    if dup_count > 0:
        dup_sub = usable[dup_mask]
        first_dup_vals = tuple(dup_sub.iloc[0])
        offending_rows = [i + 2 for i, row in usable.iterrows() if tuple(row) == first_dup_vals]
        key_repr = dict(zip(valid_cols, first_dup_vals))
        detail = f"Uniqueness compromised on rows {offending_rows[:4]} with duplicate key: {key_repr}"
        return False, null_count, dup_count, len(df), f"PK_NOT_UNIQUE:{dup_count}_duplicates", detail
    if null_count:
        return True, null_count, 0, len(df), f"PK_VALID_UNIQUE ({null_count} blank/placeholder key rows are rejected at load)", ""
    return True, 0, 0, len(df), "PK_VALID_UNIQUE", ""


def build_schema_candidates(schema_name):
    """
    Builds set of possible representations for a schema name:
      - schema name itself in lower/upper ('bss01105', 'BSS01105')
      - embedded digit sequences ('01105', '1105')
      - trailing 3 digits ('105', '001', '099')
      - 4-digit zero-padded ('0105', '0001')
      - stripped leading zeroes ('105', '1', '99')
    """
    cand = {schema_name.lower(), schema_name.upper()}
    nums = re.findall(r"\d+", schema_name)
    for n in nums:
        cand.add(n)
        cand.add(n.lstrip("0") or "0")
        if len(n) >= 3:
            cand.add(n[-3:])
            cand.add(n[-3:].lstrip("0") or "0")
            cand.add(n[-3:].zfill(4))
        cand.add(n.zfill(4))
    return cand


def detect_schema_col(df, target_schemas):
    """
    Dynamically finds the column whose values match/discriminate the target schemas.
    Runs for ALL files (single-schema as well as multi-schema mappings).
    Evaluates against schema candidates (e.g. trailing digits, stripped zeroes, full name).
    Returns (col_name, {target_schema: discriminator_val}) or (None, {}).
    """
    if not target_schemas or df is None or df.empty:
        return None, {}

    schema_cands = {s: build_schema_candidates(s) for s in target_schemas}
    all_cands = set().union(*schema_cands.values())

    best_col = None
    best_map = {}
    best_score = -1.0

    col_keywords = ("org", "korg", "schema", "comp", "company", "co")

    for col in df.columns:
        val = df[col]
        col_series = val.iloc[:, 0] if isinstance(val, pd.DataFrame) else val
        s_vals = col_series.dropna().astype(str).str.strip()
        if s_vals.empty:
            continue

        unique_vals = set(s_vals.unique())

        val_map = {}
        for s in target_schemas:
            cands = schema_cands[s]
            direct = unique_vals.intersection(cands)
            if direct:
                val_map[s] = next(iter(direct))
            else:
                for u in unique_vals:
                    if len(u) >= 3 and u[-3:] in cands:
                        val_map[s] = u[-3:]
                        break
                    elif (u.lstrip("0") or "0") in cands:
                        val_map[s] = (u.lstrip("0") or "0")
                        break

        if not val_map:
            continue

        if len(target_schemas) > 1 and len(set(val_map.values())) < len(val_map):
            continue

        matches = s_vals.apply(lambda v: v in all_cands or (len(v) >= 3 and v[-3:] in all_cands) or (v.lstrip("0") or "0") in all_cands)
        coverage = matches.sum() / len(s_vals)

        score = coverage * (len(val_map) / len(target_schemas))
        c_lower = str(col).lower()
        if any(kw in c_lower for kw in col_keywords):
            score += 0.5

        if len(val_map) >= min(1, len(target_schemas)) and score > best_score and coverage > 0.3:
            best_col = col
            best_map = val_map
            best_score = score

    return best_col, best_map


def _col_series(df, df_col):
    """The column AS READ (no trimming: the char(n) decision looks at raw lengths), NaN dropped."""
    val = df[df_col]
    return (val.iloc[:, 0] if isinstance(val, pd.DataFrame) else val).dropna().astype(str)


def _date_candidate(pic):
    """'date' / 'timestamp' when the COPYBOOK picture can hold one: PIC 9(8), X(8), X(10) (date) or 9(14), X(14), X(19), X(26) (timestamp); else None."""
    x = _expand_pic(pic)
    if not x:
        return None
    digits = set(x) == {"9"}
    alpha = set(x) <= set("XA")
    n = len(x)
    if (digits and n == 8) or (alpha and n in (8, 10)):
        return "date"
    if (digits and n == 14) or (alpha and n in (14, 19, 26)):
        return "timestamp"
    return None


def profile_types(df, columns_meta):
    """
    The STANDARD data-driven type decisions (7.2.0) - the type always comes from the matched copybook field, the data decides ONLY here
    (no column name is ever looked at):
      a) PIC X(n) / A(n): char(n) when EVERY non-empty value has length exactly n BEFORE trimming, else varchar(n); a longer value widens to varchar(max + 4)
      b) PIC X(n) holding hex (every non-empty value exactly 2n hex digits, at least one with A-F): only the REVIEW flag POSSIBLE_BYTEA, never applied
      c) dates -> `timestamp` (no `date` type, 7.3.0): >= 80% of the non-sentinel values are calendar-valid dates (year 1900-2200) in ONE format. A column
         whose NAME has the word DATE or DT is tested with every format (CYYMMDD, YYYYDDD, YYYYMMDD, YYMMDD, YYYY_MM_DD, YYYY-MM-DD, YYYY/MM/DD, MM/DD/YYYY and
         the timestamp formats); other columns only with the compact formats (a picture that can hold a date: 9(8), X(8), X(10) / 9(14), X(14), X(19), X(26),
         so an 8-digit amount stays numeric(8,0)) and the separated ones. A name-matched column that does not qualify keeps its standard type (review flag)
      d) a binary integer field (COMP, 5-9 digits) becomes bigint when an observed value is greater than 2147483647
      e) sentinel dates (00000000, 99999999, 0000-00-00, 9999-99-99, ...) are legal values loaded as NULL; they are counted per date column
    The six audit columns keep their canonical types. Returns {"overrides": {col: type}, "reasons": {col: text}, "review": [{col, flag, detail}],
    "sentinels": {col: n}, "formats": {col: format name}, "decided": {col, ...}} ("decided" = the columns the data retyped to timestamp / bigint).
    """
    out = {"overrides": {}, "reasons": {}, "review": [], "sentinels": {}, "decided": set(), "formats": {}}
    if df is None or df.empty or not columns_meta:
        return out
    for c in columns_meta:
        name = c["col_name"]
        df_col = c.get("header") or name
        orig = str(c.get("sql_type") or "text").lower()
        if df_col not in df.columns or name in sweep_audit.AUDIT_SET:
            continue
        raw = _col_series(df, df_col)
        stripped = raw.str.strip()
        non_empty = stripped[stripped != ""]
        if non_empty.empty:
            continue
        pic, usage = c.get("pic") or "", c.get("usage") or ""
        cand = _date_candidate(pic)

        # c) + e) dates -> TIMESTAMP (there is no `date` type). A column whose NAME has the word DATE or DT (AUDIT_DT, ACCT_DATE_OPEN, TRANS_DATE) is tested
        #    with every format (CYYMMDD, YYYYDDD, YYYYMMDD, YYMMDD, YYYY_MM_DD, YYYY-MM-DD, YYYY/MM/DD, MM/DD/YYYY, timestamps); a column whose copybook picture
        #    can hold a date with the compact and separated formats; any other column with the separated formats. >= 80% of the non-sentinel values must be
        #    calendar-valid in ONE format. A name-matched column that does not qualify keeps the standard copybook type (and is listed for review).
        by_name = date_name_match(name) or date_name_match(df_col)
        formats = formats_for_column(name if by_name else None, cand)
        loose = non_empty.str.fullmatch(r"[0-9][0-9\-_/: T.]{5,25}")
        dt = None
        if loose.mean() >= 0.5 or by_name:
            dt = detect_date_type(non_empty, formats=formats)
            if dt["type"]:
                out["overrides"][name] = DATE_TYPE
                out["decided"].add(name)
                out["sentinels"][name] = dt["sentinels"]
                out["formats"][name] = dt["format"]
                out["reasons"][name] = (f"TIMESTAMP{' (by name)' if by_name else ''}: {dt['valid']:,} of {dt['non_sentinel']:,} non-sentinel values are valid {dt['format']} "
                                        f"({dt['share']:.0%}); {dt['sentinels']:,} sentinel value(s) load as NULL")
                continue
        if by_name:
            if dt and dt["ambiguous"]:
                why = f"the values fit more than one format ({', '.join(dt['ambiguous'])}); add a type_overrides row to choose the type"
            elif dt and dt["shares"]:
                best = max(dt["shares"], key=lambda k: dt["shares"][k])
                why = f"only {dt['shares'][best]:.0%} of the non-sentinel values are valid {best} (< 80%)"
            else:
                why = "no value is a valid date in a supported format"
            out["review"].append({"col_name": name, "flag": "DATE_NAME_NOT_PARSED",
                                  "detail": f"the name says date, but {why}: the column keeps its standard copybook type ({orig})"})

        # a) / b) alphanumeric pictures
        alpha_pic = bool(re.fullmatch(r"[XA]+", _expand_pic(pic))) if pic else orig.startswith("varchar(")
        m = re.fullmatch(r"(?:var)?char\((\d+)\)", orig)
        if m and alpha_pic:
            n = int(m.group(1))
            if possible_bytea(raw.tolist() if len(raw) < 200000 else raw.sample(200000, random_state=1).tolist(), n):
                out["review"].append({"col_name": name, "flag": "POSSIBLE_BYTEA", "detail": f"PIC X({n}): every value is exactly {2 * n} hex digits "
                                                                                           f"(add a type_overrides row `bytea` to apply it)"})
            typ, why = char_length_decision(raw[stripped != ""].tolist() if len(raw) < 200000 else raw[stripped != ""].sample(200000, random_state=1).tolist(), n)
            if typ and typ != orig:
                out["overrides"][name] = typ
                out["reasons"][name] = why
            continue

        # d) binary integers
        if orig == "integer" and usage_kind(usage) == "binary":
            nums = pd.to_numeric(non_empty, errors="coerce").dropna()
            if not nums.empty and (nums.max() > 2147483647 or nums.min() < -2147483648):
                out["overrides"][name] = "bigint"
                out["decided"].add(name)
                out["reasons"][name] = f"BIGINT: a COMP field of 5-9 digits holds {int(nums.abs().max()):,} (> 2147483647)"
    return out


def detect_type_overrides(df, columns_meta):
    """{col_name: type} of the data-driven decisions of profile_types (kept for callers that only want the overrides)."""
    return profile_types(df, columns_meta)["overrides"]


def validate_types(df, columns_meta, type_overrides=None, date_formats=None):
    """
    Check actual data against expected SQL types, using type_overrides if present. Understands the standard types: smallint / integer / bigint ranges,
    numeric, real / double precision, char(n) / varchar(n) (length after trimming trailing spaces), date / timestamp (digit strings, underscores,
    MM/DD/YYYY; sentinel dates load as NULL), bytea (hex), boolean (not checked).
    Returns list of {col, type, bad_count, sample} dicts.
    """
    issues = []
    if df is None or df.empty or not columns_meta:
        return issues

    type_overrides = type_overrides or {}

    for c in columns_meta:
        name = c["col_name"]
        t = str(type_overrides.get(name, c["sql_type"]) or "text").lower()
        df_col = c.get("header") or name
        if df_col not in df.columns:
            continue
        raw = _col_series(df, df_col)
        s = raw.str.strip()
        s = s[s != ""]
        if s.empty:
            continue
        bad_mask = None
        if t in ("smallint", "integer", "bigint"):
            lim = {"smallint": 32767, "integer": 2147483647, "bigint": 9223372036854775807}[t]
            digits = s.str.fullmatch(r"-?\d+")
            nums = pd.to_numeric(s.where(digits), errors="coerce")
            bad_mask = ~digits | (nums.abs() > lim) | (nums.isna() & digits)
        elif t.startswith("numeric") or t.startswith("decimal"):
            bad_mask = ~s.str.fullmatch(r"-?(\d+(\.\d*)?|\.\d+)")
        elif t in ("real", "double precision"):
            bad_mask = ~s.str.fullmatch(r"-?(\d+(\.\d*)?|\.\d+)([eE][-+]?\d+)?")
        elif t.startswith("varchar") or t.startswith("char"):
            vlen = re.search(r"\((\d+)\)", t)
            if vlen:
                r_ = raw[raw.str.strip() != ""].str.rstrip()
                bad_mask = r_.str.len() > int(vlen.group(1))
                s = r_
        elif t == "date" or t.startswith("timestamp"):
            fmt = (date_formats or {}).get(name)            # the format Step 03 chose for the column (strict); none = any generic format
            ok = {v: pg_date_valid(v, "timestamp", fmt) for v in s.unique()}
            bad_mask = ~s.map(ok)
        elif t == "bytea":
            bad_mask = ~s.str.fullmatch(r"(0[xX])?([0-9A-Fa-f]{2})*")

        if bad_mask is not None and bad_mask.any():
            bad_count = int(bad_mask.sum())
            sample = s[bad_mask].head(3).tolist()
            issues.append({
                "col_name": name,
                "sql_type": t,
                "bad_count": bad_count,
                "sample_bad_values": str(sample)
            })
    return issues


def profile_source(source_key, rows, key_cols, target_schemas, columns_meta, mode="quality", korg_map=None, target_table=None, cb_key=None, agile_mode="cpy"):
    """
    Profile a single source file group (possibly multiple versions).
    Reads ONLY the latest file version for evaluation, then returns the result
    to be applied across all file versions in the group.
    """
    co, src = source_key.split("|", 1) if "|" in source_key else ("", source_key)
    is_agiletic = is_agiletic_company(co) and agile_mode == "infer"      # cpy (default): an AGILETIC source is handled like every other company

    # Sort files to find the latest version
    sorted_rows = sorted(
        rows,
        key=lambda r: extract_version_key(r.get("s3_filename", "") or r.get("full_path", "")),
        reverse=True
    )
    latest_row = sorted_rows[0]
    first_fn = latest_row.get("s3_filename", "") or Path(latest_row["full_path"]).name

    if is_agiletic:
        key_cols = []              # --agile-mode infer: the copybook key is ignored (the korg_overrides row, then the data, decide below)
    # Priority 2: If key_cols is empty, check korg_overrides in vsam_master_overrides.xlsx
    if not key_cols:
        override_pkeys = get_korg_override_pkey(co, src, first_fn)
        if override_pkeys:
            key_cols = override_pkeys
            logger.info(f"  [OVERRIDE] Using primary key from korg_overrides for {source_key}: {', '.join(key_cols)}")

    result = {
        "source_key": source_key,
        "mode": mode,
        "files": len(rows),
        "latest_filename": first_fn,
        "status": "OK",
        "issues": [],
        "pk_valid": False,
        "pk_cols": list(key_cols),
        "pk_type": "NONE",
        "schema_col": None,
        "schema_col_is_pk": "NO_SCHEMA_COL",
        "schema_disc_map": {},
        "type_issues": [],
        "type_overrides": {},
        "rows_total": 0,
        "agile_mode": agile_mode,
        "pk_source": "COPYBOOK" if key_cols else "NONE",
    }

    if key_cols:
        result["pk_type"] = "SINGLE" if len(key_cols) == 1 else f"COMPOSITE({len(key_cols)})"

    # Read data from latest version (every file has headers on line 1)
    # If the latest version has no data (or only blank rows), try previous version(s)
    df = pd.DataFrame()
    for cand_row in sorted_rows:
        cand_path = cand_row["full_path"]
        try:
            cand_df = read_file_data(cand_path, columns_meta=columns_meta, nrows=MAX_ROWS, mode=mode)
            if not cand_df.empty:
                df = cand_df
                latest_row = cand_row
                first_fn = cand_row.get("s3_filename", "") or Path(cand_row["full_path"]).name
                result["latest_filename"] = first_fn
                break
        except FILE_READ_ERRORS as e:
            logger.warning(f"Could not read {cand_path} ({e}); trying next version if available...")

    total_rows = len(df)
    result["rows_total"] = total_rows

    if df.empty:
        result["issues"].append("EMPTY_NO_DATA")
        result["status"] = "EMPTY_NO_DATA"
        result["pk_valid"] = False
        result["pk_cols"] = []
        result["pk_type"] = "NONE"
        result["schema_col"] = None
        result["schema_col_is_pk"] = "NO_SCHEMA_COL"
        return result

    hdr_of = {m["col_name"]: (m.get("header") or m["col_name"]) for m in (columns_meta or [])}
    key_cols_df = [hdr_of.get(k, k) for k in key_cols]   # key columns as named in the file

    if is_agiletic:
        # --agile-mode infer: the copybook is IGNORED. Columns = the file headers, types inferred from the data (infer_columns_from_df + the date /
        # sentinel handling of the standard); the key = a korg_overrides row (it wins) or else the unique column combination found in the data.
        inferred_cols = infer_columns_from_df(df)
        result["columns"] = inferred_cols
        result["type_overrides"] = {c["col_name"]: c["sql_type"] for c in inferred_cols}
        result["date_formats"] = {c["col_name"]: c["date_format"] for c in inferred_cols if c.get("date_format")}
        result["issues"].append(f"AGILETIC_INFERRED_COLUMNS:{len(inferred_cols)}_columns")
        logger.info(f"  [AGILETIC-INFER] Inferred {len(inferred_cols)} columns from the file headers and data for {source_key} (copybook ignored)")
        sheet = resolve_type_overrides(co, src, first_fn, [c["col_name"] for c in inferred_cols])
        result["override_applied"] = sheet
        if sheet:
            result["type_overrides"].update(sheet)
            result["issues"].append(f"OVERRIDE_APPLIED:{len(sheet)}_columns({', '.join(f'{c}->{t}' for c, t in list(sheet.items())[:5])})")
        key_cols = get_korg_override_pkey(co, src, first_fn)
        if key_cols:
            result["pk_source"] = "KORG_OVERRIDE"
            result["extracted_pk_cols"] = list(key_cols)
            col_map = resolve_df_key_cols(df.columns, key_cols)
            actual_key_cols = [col_map[k] for k in key_cols if k in col_map]
            if len(actual_key_cols) == len(key_cols):
                is_unique, null_cnt, dup_cnt, checked_rows, msg, detail = verify_pk_uniqueness(df, actual_key_cols)
                if is_unique:
                    result["pk_valid"] = True
                    result["pk_cols"] = list(key_cols)
                    result["pk_type"] = "SINGLE" if len(key_cols) == 1 else f"COMPOSITE({len(key_cols)})"
                    result["issues"].append(msg)
                else:
                    result["pk_valid"] = False
                    result["pk_cols"] = []
                    result["pk_type"] = "NO_PK"
                    comp_msg = f"PK_COMPROMISED: {detail}" if detail else msg
                    result["issues"].append(comp_msg)
                    result["pk_error"] = f"korg_overrides primary key ({', '.join(key_cols)}) cannot be applied: {comp_msg}"
                    result["status"] = "PK_ERROR"
                    logger.error(f"  [PK ERROR] {source_key}: {result['pk_error']}. Step 06 will not load this source.")
            else:
                missing = [k for k in key_cols if k not in col_map]
                result["pk_valid"] = False
                result["pk_cols"] = []
                result["pk_type"] = "NO_PK"
                result["issues"].append(f"KEY_COLS_MISSING_IN_DATA:{','.join(missing)}")
                result["pk_error"] = f"korg_overrides primary key column(s) not found in the file: {', '.join(missing)}"
                result["status"] = "PK_ERROR"
                logger.error(f"  [PK ERROR] {source_key}: {result['pk_error']}. Step 06 will not load this source.")
        else:
            discovered = find_unique_key_columns_sequential(df, max_cols=8)
            result["extracted_pk_cols"] = []
            result["pk_valid"] = False
            result["pk_cols"] = []
            result["pk_type"] = "NO_PK"
            if discovered:
                auto = [norm_col(c) for c in discovered]
                sampled = bool(MAX_ROWS)
                result["pk_source"] = "AUTO_DISCOVERED"
                result["auto_pk_cols"] = auto
                result["auto_pk_sample"] = sampled
                result["candidate_pk_cols"] = list(auto)
                result["extracted_pk_cols"] = list(auto)
                result["pk_valid"] = True
                result["pk_cols"] = list(auto)
                result["pk_type"] = "SINGLE" if len(auto) == 1 else f"COMPOSITE({len(auto)})"
                result["issues"].append(f"AUTO_DISCOVERED({len(auto)}): {', '.join(auto)}" + (f" [SAMPLE: first {MAX_ROWS:,} rows]" if sampled else ""))
                logger.warning(f"  [AUTO-DISCOVERED KEY] {source_key}: {', '.join(auto)} is APPLIED as the primary key by Step 04"
                               + (f" - found in a SAMPLE of the first {MAX_ROWS:,} rows only" if sampled else f" - unique over all {len(df):,} rows read")
                               + "; review it BEFORE Step 04 and override it with a korg_overrides row")
            else:
                result["pk_source"] = "NONE"
                result["issues"].append("NO_UNIQUE_DATA_UPTO_8_COLS")
                logger.info(f"  [AGILETIC-INFER] {source_key}: no unique column combination in the first 8 columns: the table is created without a primary key")
    else:
        # Other source companies: follow existing process
        has_copybook = bool(columns_meta)
        if has_copybook:
            result["extracted_pk_cols"] = list(key_cols) if key_cols else []
            if key_cols:
                col_map = resolve_df_key_cols(df.columns, key_cols_df)
                actual_key_cols = [col_map[k] for k in key_cols_df if k in col_map]
                if len(actual_key_cols) == len(key_cols_df):
                    is_unique, null_cnt, dup_cnt, checked_rows, msg, detail = verify_pk_uniqueness(df, actual_key_cols)
                    if is_unique:
                        result["pk_valid"] = True
                        result["pk_cols"] = list(key_cols)
                        result["pk_type"] = "SINGLE" if len(key_cols) == 1 else f"COMPOSITE({len(key_cols)})"
                        result["issues"].append(msg)
                    else:
                        result["pk_valid"] = False
                        result["pk_cols"] = []
                        result["pk_type"] = "NO_PK"
                        comp_msg = f"PK_COMPROMISED: {detail}" if detail else msg
                        result["issues"].append(comp_msg)
                        result["pk_error"] = f"Copybook primary key ({', '.join(key_cols)}) cannot be applied: {comp_msg}"
                        result["status"] = "PK_ERROR"
                        logger.error(f"  [PK ERROR] {source_key}: {result['pk_error']}. Step 06 will not load this source.")
                else:
                    missing = [k for k in key_cols_df if k not in col_map]
                    result["pk_valid"] = False
                    result["pk_cols"] = []
                    result["pk_type"] = "NO_PK"
                    result["issues"].append(f"KEY_COLS_MISSING_IN_DATA:{','.join(missing)}")
                    result["pk_error"] = f"Copybook primary key column(s) not found in the file: {', '.join(missing)}"
                    result["status"] = "PK_ERROR"
                    logger.error(f"  [PK ERROR] {source_key}: {result['pk_error']}. Step 06 will not load this source.")
            else:
                result["pk_valid"] = False
                result["pk_cols"] = []
                result["pk_type"] = "NO_PK"
                result["issues"].append("NO_PK_IN_COPYBOOK")
        else:
            # Copybook NOT present: sequential positional discovery is only a SUGGESTION. A guessed key can be
            # wrong or unstable, so it is reported as a candidate and never applied as a primary key.
            discovered = find_unique_key_columns_sequential(df, max_cols=8)
            result["extracted_pk_cols"] = []
            result["candidate_pk_cols"] = list(discovered) if discovered else []
            result["pk_valid"] = False
            result["pk_cols"] = []
            result["pk_type"] = "NO_PK"
            if discovered:
                result["issues"].append(f"KEY_CANDIDATE_NOT_APPLIED({len(discovered)}): {', '.join(discovered)}")
                logger.info(f"  [KEY-CANDIDATE] {source_key}: unique columns {', '.join(discovered)} (not applied; add to korg_overrides to approve)")
            else:
                result["issues"].append("NO_UNIQUE_DATA_UPTO_8_COLS")

        # Standard datatype decisions (7.2.0): the copybook type, retyped by the DATA only where the standard says so (profile_types), and by a
        # person last (the type_overrides sheet wins over both)
        if columns_meta:
            po = profile_types(df, columns_meta)
            type_overrides = po["overrides"]
            result["type_overrides"] = type_overrides
            result["type_reasons"] = po["reasons"]
            result["type_review"] = po["review"]
            result["date_sentinels"] = po["sentinels"]
            result["date_formats"] = po["formats"]
            if type_overrides:
                retyped_desc = [f"{c}->{t}" for c, t in type_overrides.items()]
                result["issues"].append(f"DYNAMIC_TYPES:{len(type_overrides)}_columns({', '.join(retyped_desc[:5])})")
                logger.info(f"  [DYNAMIC-TYPES] {source_key}: {len(type_overrides)} column type decision(s) from the data ({', '.join(retyped_desc[:5])})")
            for rv in po["review"]:
                result["issues"].append(f"{rv['flag']}:{rv['col_name']}")
                logger.warning(f"  [REVIEW] {source_key}: {rv['flag']} {rv['col_name']} - {rv['detail']}")
            sheet = resolve_type_overrides(co, src, first_fn, [c["col_name"] for c in columns_meta])
            result["override_applied"] = sheet
            if sheet:
                type_overrides.update(sheet)
                result["issues"].append(f"OVERRIDE_APPLIED:{len(sheet)}_columns({', '.join(f'{c}->{t}' for c, t in list(sheet.items())[:5])})")
                logger.info(f"  [OVERRIDE_APPLIED] {source_key}: {len(sheet)} type(s) fixed by the type_overrides sheet ({', '.join(f'{c}->{t}' for c, t in sheet.items())})")

            type_issues = validate_types(df, columns_meta, type_overrides, po["formats"])
            result["type_issues"].extend(type_issues)
            if type_issues:
                result["issues"].append(f"TYPE_MISMATCHES:{len(type_issues)}_columns")
                # A numeric type that the data violates would turn those values into NULL at load time (e.g. a header matched to the wrong
                # copybook column). Keep the data: fall back to text - except where the DATA decided the type (a date / timestamp column with
                # a few invalid values rejects those rows as BAD_VALUE) or a person did (the sheet).
                keep = set(po["decided"]) | set(sheet)
                fallback = [ti["col_name"] for ti in type_issues if not re.match(r"(var)?char", ti["sql_type"]) and ti["col_name"] not in keep]
                for cn in fallback:
                    type_overrides[cn] = "text"
                if fallback:
                    result["issues"].append(f"TYPE_FALLBACK_TEXT:{len(fallback)}_columns({', '.join(fallback[:5])})")
                    logger.warning(f"  [TYPE-FALLBACK] {source_key}: {len(fallback)} column(s) hold values that do not fit the copybook type; loading them as text")

            effective_cols = []
            for c in columns_meta:
                c_eff = dict(c)
                cn = c_eff.get("col_name", "")
                if cn in type_overrides:
                    c_eff["sql_type"] = type_overrides[cn]
                effective_cols.append(c_eff)
            result["columns"] = effective_cols
        else:
            # Copybook is missing: infer column metadata and types directly from file headers & data
            inferred_cols = infer_columns_from_df(df)
            result["columns"] = inferred_cols
            result["type_overrides"] = {c["col_name"]: c["sql_type"] for c in inferred_cols}
            result["date_formats"] = {c["col_name"]: c["date_format"] for c in inferred_cols if c.get("date_format")}
            result["issues"].append(f"HEADER_INFERRED_COLUMNS:{len(inferred_cols)}_columns")
            logger.info(f"  [MISSING-COPYBOOK] Inferred {len(inferred_cols)} columns from file headers for {source_key}")

    # Schema Column Extraction: extracted from "korg" column in copybook_mapping sheet
    korg_cand = None
    if korg_map:
        korg_cand = (
            korg_map.get(src.upper())
            or korg_map.get(Path(first_fn).stem.upper())
            or (korg_map.get(cb_key.upper()) if cb_key else None)
            or (korg_map.get(str(target_table).lower()) if target_table else None)
            or korg_map.get(src.lower())
            or korg_map.get(Path(first_fn).stem.lower())
        )
    if not korg_cand:
        for c in df.columns:
            c_norm = norm_col(c)
            if c_norm in ("b_korg", "korg") or c_norm.endswith("_korg"):
                korg_cand = c
                break

    schema_col_found = None
    is_pk_status = "NO_SCHEMA_COL"

    if korg_cand:
        k_norm = norm_col(korg_cand)
        for c in df.columns:
            if norm_col(c) == k_norm:
                schema_col_found = c
                break
        if schema_col_found:
            cand_pks = result.get("extracted_pk_cols") or result.get("pk_cols") or []
            pk_check = check_schema_col_is_pk(schema_col_found, cand_pks)
            is_pk_status = f"YES ({pk_check})" if pk_check != "NO" else "NO"
        else:
            schema_col_found = None
            is_pk_status = "NO_SCHEMA_COL"

    has_copybook = bool(columns_meta and cb_key and cb_key != "NO_COPYBOOK") and not is_agiletic       # --agile-mode infer: the copybook is ignored

    # RULE 1: If there is no copybook and no korg mapping, directly load it in the bcs schema.
    if not has_copybook and not schema_col_found:
        result["target_schemas"] = ["bcs"]
        result["schema_col"] = None
        result["schema_col_is_pk"] = "NO_SCHEMA_COL"
        result["schema_disc_map"] = {}
        result["issues"].append("DIRECT_BCS_LOAD:NO_COPYBOOK_NO_KORG")
        logger.info(f"  [DIRECT-BCS] No copybook and no korg for {source_key}: mapped directly to 'bcs' schema.")

    # RULE 2: If there is no copybook but korg column is present, segregate records and insert based on korg values.
    elif not has_copybook and schema_col_found:
        result["target_schemas"] = list(target_schemas) if target_schemas else ["bcs"]
        result["schema_col"] = schema_col_found
        result["schema_col_is_pk"] = is_pk_status
        schema_disc_map = {}
        for s in result["target_schemas"]:
            schema_disc_map[s] = get_last_3_digits(s)
        result["schema_disc_map"] = schema_disc_map
        result["issues"].append(f"SEGREGATED_BY_KORG:{schema_col_found}")
        logger.info(f"  [SEGREGATED-KORG] No copybook for {source_key}, but korg column '{schema_col_found}' present: segregating records by korg.")

    else:
        # Copybook is present
        if schema_col_found:
            result["target_schemas"] = list(target_schemas) if target_schemas else ["bcs"]
            result["schema_col"] = schema_col_found
            result["schema_col_is_pk"] = is_pk_status
            schema_disc_map = {}
            for s in result["target_schemas"]:
                schema_disc_map[s] = get_last_3_digits(s)
            result["schema_disc_map"] = schema_disc_map
        else:
            # Copybook present but NO korg: load directly to bcs (or single mapped schema)
            result["target_schemas"] = ["bcs"] if len(target_schemas) > 1 else list(target_schemas)
            result["schema_col"] = None
            result["schema_col_is_pk"] = "NO_SCHEMA_COL"
            result["schema_disc_map"] = {}
            result["issues"].append("DIRECT_BCS_LOAD:NO_KORG")

    return result


def main():
    parser = argparse.ArgumentParser(description="Step 03: Type Gate, PK verification and schema column detection.")
    parser.add_argument("--workers", type=int, default=int(os.getenv("VSAM_WORKERS", str(min(4, os.cpu_count() or 1)))))
    parser.add_argument("--rows", default=None, metavar="N|all",
                        help="Rows to read per file: a number, or 'all'. Default: ALL rows. With a number only the first N rows are checked, so a key "
                             "that is unique there may still have duplicates later and the date / type decisions are made on that sample.")
    parser.add_argument("--bg", action="store_true", help="Run in background")
    add_agile_arg(parser)
    add_targeting_args(parser, company=True, file=True)
    args = parser.parse_args()
    sel = selector_or_exit(args, logger)
    try:
        agile_mode = resolve_agile_mode(args.agile_mode)
    except ValueError as e:
        logger.error(f"Invalid selection: {e}")
        sys.exit(2)
    global MAX_ROWS
    if args.rows is not None:
        try:
            MAX_ROWS = parse_rows(args.rows)
        except ValueError as e:
            logger.error(f"Invalid selection: {e}")
            sys.exit(2)
    logger.info(f"AGILETIC mode: {agile_mode} ({'copybook columns, keys and types, like every other company' if agile_mode == 'cpy' else 'copybook ignored: columns, types and key come from the file'})")
    if os.getenv("VSAM_ANALYZE_MAX_ROWS"):
        logger.warning("VSAM_ANALYZE_MAX_ROWS is no longer used: Step 03 reads ALL rows by default; use --rows N to read fewer")
    logger.info(f"Rows read per file: {MAX_ROWS if MAX_ROWS else 'all'}"
                + (" (sampled: PK uniqueness, types and dates are only checked within these rows)" if MAX_ROWS else ""))

    logger.info("=" * 75)
    logger.info("SWEEP VSAM MIGRATION - STEP 03: TYPE GATE & PK VERIFICATION")
    logger.info("=" * 75)

    # Load inventory from Step 02
    lm_file = OUT / "vsam_02_load_matrix.csv" if (OUT / "vsam_02_load_matrix.csv").exists() else OUT / "load_matrix.csv"
    lm = load_csv_safe(lm_file)

    lm_all = lm
    if sel.filtered and not lm.empty:
        validate_or_exit(sel.validate_companies, lm["source_company"].astype(str).unique(), what="the load matrix", logger=logger)
        validate_or_exit(sel.validate_tables, list(zip(lm["target_schema"], lm["target_table"])), what="the load matrix", logger=logger)
        validate_or_exit(sel.validate_files, list(lm["s3_filename"]) + list(lm["full_path"]), what="the load matrix", logger=logger)
        hit = lm.apply(lambda r: sel.matches_company(r["source_company"]) and sel.matches(r["target_schema"], r["target_table"])
                       and (not sel.files or sel.matches_file(r["s3_filename"]) or sel.matches_file(r["full_path"])), axis=1)
        units = set(zip(lm.loc[hit, "source_company"], lm.loc[hit, "source_filename"]))
        lm = lm[[(c, f) in units for c, f in zip(lm["source_company"], lm["source_filename"])]]
    if sel.dry_run:
        for (c_, s_), g_ in lm.groupby(["source_company", "source_filename"]):
            logger.info(f"[dry-run] would profile {c_} | {s_} ({len(g_)} load row(s))")
        logger.info(f"[dry-run] {sel.describe()}: {lm.groupby(['source_company', 'source_filename']).ngroups} source(s); nothing written")
        return True

    if not lm.empty:      # always on: VSAM files are full snapshots
        orig_count = len(lm)
        lm = filter_latest_versions(lm, ["source_company", "source_filename"])
        logger.info(f"Filtered to latest file versions: {len(lm)} tasks (was {orig_count})")

    # Load copybook field metadata from Step 01
    cb_csv = OUT / "vsam_01_copybook_extracts.csv"
    cb_meta = {}  # copybook_name -> [field dict]
    if cb_csv.exists():
        cb_df = pd.read_csv(cb_csv, dtype=str).fillna("")
        for cb_name, grp in cb_df.groupby("copybook_file"):
            cb_key = cb_name.upper().split(".")[0]
            cb_meta[cb_key] = grp.to_dict(orient="records")

    # Load korg column mapping from copybook_mapping sheet in vsam_master_mapping.xlsx
    korg_map = load_copybook_korg_mapping()

    src_col = "source_filename" if "source_filename" in lm.columns else "source_file"
    all_results = {}
    type_gate_summary_rows = []
    gate_rows = []
    pk_rows = []
    schema_col_rows = []
    type_issue_rows = []
    type_decision_rows = []     # the data-driven type decisions of the standard (char / date / timestamp / bigint), with the reason
    type_review_rows = []       # REVIEW flags (POSSIBLE_BYTEA): never applied automatically
    override_rows = []          # the type_overrides sheet rows applied
    auto_key_rows = []          # --agile-mode infer: the keys found in the data and APPLIED by Step 04 - to review before Step 04

    total = len(lm.groupby(["source_company", src_col]))
    done = 0

    for (co, src), grp in lm.groupby(["source_company", src_col]):
        unique_files = grp.drop_duplicates("full_path")
        rows_meta = unique_files.to_dict(orient="records")

        # Key columns from load_matrix
        key_cols_raw = grp["key_columns"].iloc[0] if "key_columns" in grp.columns else ""
        key_cols = [norm_col(c.strip()) for c in re.split(r"[,;+]", key_cols_raw) if c.strip()] if key_cols_raw else []

        # Target table
        target_table = grp["target_table"].iloc[0] if "target_table" in grp.columns else ""

        # Copybook field metadata
        cb_name_raw = grp["copybook_map"].iloc[0] if "copybook_map" in grp.columns else ""
        cb_key = cb_name_raw.upper().split(".")[0] if cb_name_raw else ""
        # With a Step 02 column map: one column per S3 header, datatype from the mapped copybook column
        columns_meta = effective_columns_meta(co, src, cb_meta.get(cb_key, []))

        target_schemas = grp["target_schema"].dropna().unique().tolist()
        source_key_std = f"{co}|{src}"
        source_key_display = f"{co} | {src}"

        logger.info(f"[{done+1}/{total}] Profiling {source_key_display} ({len(rows_meta)} file version(s), pk={key_cols or 'none'}, schemas={target_schemas})")
        t0 = time.time()
        try:
            result = profile_source(
                source_key_std, rows_meta, key_cols, target_schemas, columns_meta,
                korg_map=korg_map, target_table=target_table, cb_key=cb_key, agile_mode=agile_mode
            )
        except Exception as e:  # noqa: BLE001 - worker boundary: record the failure for this item and continue
            logger.exception(f"Error profiling {source_key_std}: {e}")
            result = {
                "source_key": source_key_std, "status": "BLOCKED", "issues": [clip_error(e)],
                "pk_valid": False, "pk_cols": key_cols, "extracted_pk_cols": key_cols, "pk_type": "ERROR",
                "schema_col": None, "schema_disc_map": {}, "type_issues": [], "rows_total": 0, "files": len(rows_meta)
            }
        elapsed = round(time.time() - t0, 2)
        all_results[source_key_std] = result
        all_results[source_key_display] = result
        done += 1

        if result["pk_valid"] and result["pk_cols"]:
            new_pk_str = ", ".join(result["pk_cols"])
            if new_pk_str != key_cols_raw:
                lm.loc[(lm["source_company"] == co) & (lm[src_col] == src), "key_columns"] = new_pk_str
        elif not result.get("pk_error"):
            # Table has no PK: clear key_columns so downstream knows it has NO PK.
            # (A copybook key that failed verification is an ERROR and stays visible - see pk_error.)
            lm.loc[(lm["source_company"] == co) & (lm[src_col] == src), "key_columns"] = ""

        status = result["status"]
        logger.info(f"  -> [{status}] pk_valid={result['pk_valid']} rows={result['rows_total']} schema_col={result['schema_col']} ({result.get('schema_col_is_pk')}) map={result['schema_disc_map']} ({elapsed}s)")

        # APPLY IDENTIFIED RESULTS TO ALL VERSIONS OF THIS FILE
        sorted_files = sorted(
            rows_meta,
            key=lambda r: extract_version_key(r.get("s3_filename", "") or r.get("full_path", "")),
            reverse=True
        )
        latest_file_path = sorted_files[0]["full_path"] if sorted_files else ""

        for file_rec in sorted_files:
            is_latest = "YES" if file_rec["full_path"] == latest_file_path else "NO"
            s3_fn = file_rec.get("s3_filename", "") or Path(file_rec["full_path"]).name
            vdate = file_rec.get("version_date", "")

            # Exact requested columns
            extracted_pk = result.get("extracted_pk_cols") or result.get("pk_cols") or []
            has_pk_val = "YES" if extracted_pk else "NO"
            pk_cols_str = ", ".join(extracted_pk) if extracted_pk else "NONE"
            is_pk_valid_str = "VALID" if result.get("pk_valid") else "NOT_VALID"
            sc = result.get("schema_col")
            has_schema_col_str = "YES" if (sc and str(sc).strip().upper() not in ("", "NONE", "NO_SCHEMA_COL", "NO_KORG")) else "NO"
            schema_col_name = sc if has_schema_col_str == "YES" else "NO_KORG"
            copybook_display = cb_name_raw if (cb_name_raw and cb_name_raw.upper() != "NO_COPYBOOK") else "NO_COPYBOOK"
            effective_schemas = result.get("target_schemas", target_schemas)

            # 1. Primary Sheet with the exact 11 requested columns
            type_gate_summary_rows.append({
                "S3 file name": s3_fn,
                "source key": source_key_display,
                "schema": ", ".join(effective_schemas),
                "copybook": copybook_display,
                "table": target_table,
                "has PK?": has_pk_val,
                "PK Columns": pk_cols_str,
                "is PK valid": is_pk_valid_str,
                "has schema_col?": has_schema_col_str,
                "schema_col": schema_col_name,
                "Full S3 URI": file_rec["full_path"],
                "agile mode": result.get("agile_mode", "cpy") if is_agiletic_company(co) else "n/a",
                "key source": result.get("pk_source", "NONE"),
            })

            gate_rows.append({
                "source_key": source_key_display,
                "company": co,
                "source_file": src,
                "s3_filename": s3_fn,
                "version_date": vdate,
                "is_latest_version": is_latest,
                "rows_checked": result["rows_total"],
                "status": result["status"],
                "pk_type": result["pk_type"],
                "pk_cols": ", ".join(result["pk_cols"]),
                "pk_valid": "YES" if result["pk_valid"] else "NO",
                "pk_origin": ("CANDIDATE" if result.get("pk_source") == "AUTO_DISCOVERED" else "COPYBOOK" if result.get("extracted_pk_cols") else
                              ("CANDIDATE" if result.get("candidate_pk_cols") else "NONE")),
                "agile_mode": result.get("agile_mode", "cpy") if is_agiletic_company(co) else "n/a",
                "copybook": copybook_display,
                "schema_col": schema_col_name,
                "schema_col_is_pk": result.get("schema_col_is_pk", "NO_SCHEMA_COL"),
                "schema_map": json.dumps(result.get("schema_disc_map", {})),
                "type_issues_count": len(result["type_issues"]),
                "full_path": file_rec["full_path"],
                "issues": " | ".join(result["issues"])
            })

            pk_rows.append({
                "source_key": source_key_display,
                "s3_filename": s3_fn,
                "version_date": vdate,
                "is_latest": is_latest,
                "pk_cols": pk_cols_str,
                "pk_type": result["pk_type"],
                "pk_valid": "YES" if result["pk_valid"] else "NO",
                "rows_checked": result["rows_total"],
                "issues": " | ".join(i for i in result["issues"] if "PK" in i.upper() or "KEY" in i.upper()) or "OK"
            })

        schema_col_rows.append({
            "source_key": source_key_display,
            "company": co,
            "source_file": src,
            "target_schemas": ", ".join(effective_schemas),
            "copybook": copybook_display,
            "schema_col_detected": schema_col_name,
            "schema_col_is_pk": result.get("schema_col_is_pk", "NO_SCHEMA_COL"),
            "pk_type": result["pk_type"],
            "pk_cols": ", ".join(result["pk_cols"]),
            "discriminator_mapping": json.dumps(result.get("schema_disc_map", {})),
            "schemas_count": len(effective_schemas)
        })

        for ti in result["type_issues"]:
            type_issue_rows.append({"source_key": source_key_display, **ti})
        sheet_cols = result.get("override_applied") or {}
        for cn, tp in (result.get("type_overrides") or {}).items():
            if cn not in sheet_cols:
                type_decision_rows.append({"source_key": source_key_display, "column": cn, "type": tp,
                                           "reason": (result.get("type_reasons") or {}).get(cn, "")})
        for rv in result.get("type_review") or []:
            type_review_rows.append({"source_key": source_key_display, "column": rv["col_name"], "flag": rv["flag"], "detail": rv["detail"]})
        if result.get("pk_source") == "AUTO_DISCOVERED":
            auto_key_rows.append({"source_key": source_key_display, "table": target_table, "key_columns": ", ".join(result.get("auto_pk_cols") or []),
                                  "tag": f"AUTO_DISCOVERED({len(result.get('auto_pk_cols') or [])})",
                                  "basis": f"SAMPLE: first {MAX_ROWS:,} rows" if result.get("auto_pk_sample") else f"all {result.get('rows_total', 0):,} rows read",
                                  "applied_by_step_04": "YES", "override_with": "a korg_overrides row (company, filename, pkey)"})
        for cn, tp in sheet_cols.items():
            override_rows.append({"source_key": source_key_display, "column": cn, "type": tp, "flag": "OVERRIDE_APPLIED"})

    # Save outputs
    OUT.mkdir(parents=True, exist_ok=True)
    # a targeted run updates only the "company|source" entries / rows of its own sources (see sweep_merge)
    full = not sel.filtered
    for name in ("vsam_03_type_gate.json", "type_gate.json"):
        merge_json(OUT / name, all_results, full=full)
    run_units = {(str(c_), str(s_)) for c_, s_ in zip(lm["source_company"], lm[src_col])} if not lm.empty else set()
    in_units = lambda r: (r.get("source_company", ""), r.get(src_col, "")) in run_units
    lm_fields = list(lm_all.columns)
    for name in ("vsam_02_load_matrix.csv", "load_matrix.csv"):
        merge_csv(OUT / name, lm.to_dict(orient="records"), full=full, scope=None if full else in_units, fieldnames=lm_fields)

    status_df = pd.DataFrame(type_gate_summary_rows)
    run_keys = {f"{c_} | {s_}" for c_, s_ in run_units}
    merge_csv(OUT / "vsam_03_type_gate_status.csv", type_gate_summary_rows, full=full,
              scope=None if full else (lambda r: r.get("source key") in run_keys),
              fieldnames=list(status_df.columns) if len(status_df.columns) else None)

    ts = get_timestamp()
    report_file = VSAM_REPORTS_DIR / f"{get_db_name()}_vsam_03_type_gate_report_{ts}.xlsx"
    VSAM_REPORTS_DIR.mkdir(parents=True, exist_ok=True)
    generate_excel_report(report_file, {
        "TypeGateSummary": type_gate_summary_rows,
        "GateSummary": gate_rows,
        "PKVerification": pk_rows,
        "SchemaColumnDetect": schema_col_rows,
        "TypeIssues": type_issue_rows if type_issue_rows else [{"info": "No type issues found"}],
        "TypeDecisions": type_decision_rows or [{"info": "No data-driven type decision (every column keeps its copybook type)"}],
        "TypeReview": type_review_rows or [{"info": "Nothing to review (no POSSIBLE_BYTEA)"}],
        "OverridesApplied": override_rows or [{"info": "No type_overrides sheet row applied"}],
        "AutoDiscoveredKeys": auto_key_rows or [{"info": "No key was discovered from the data (--agile-mode infer only)"}],
    })

    logger.info(f"Type Gate Complete: {len(gate_rows)} total file version(s) evaluated across {total} source table(s).")
    logger.info(f"Output CSV   : {OUT / 'vsam_03_type_gate_status.csv'}")
    logger.info(f"Excel Report : {report_file}")

    # PK passed / failed count only the files that HAVE a copybook key (a file with no key, or only a data-discovered candidate that is never applied, is neither)
    copybook_files = [r for r in gate_rows if r.get("pk_origin") == "COPYBOOK"]
    candidate_files = [r for r in gate_rows if r.get("pk_origin") == "CANDIDATE"]
    with_korg = sum(1 for r in gate_rows if r["schema_col"] and r["schema_col"] not in ("NONE", "NO_KORG"))
    log_summary(logger, f"VSAM step 3 ({Path(__file__).name})", [
        ("files profiled", len(gate_rows)),
        ("files with PK", len(copybook_files) + len(candidate_files)),
        ("  candidate", len(candidate_files)),
        ("  copybook", len(copybook_files)),
        ("PK passed files", sum(1 for r in copybook_files if r["pk_valid"] == "YES")),
        ("PK failed files", sum(1 for r in copybook_files if r["pk_valid"] != "YES")),
        ("files with korg col", with_korg),
        ("columns with type issues", len(type_issue_rows)),
    ])

if __name__ == "__main__":
    sys.exit(0 if main() is not False else 1)
