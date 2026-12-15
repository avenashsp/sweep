#!/usr/bin/env python3
"""
sweep_csvfix.py - repairs the quotes inside an XML field of a CSV stream (8.04).

Oracle exports an XMLTYPE value as a quoted CSV field but does NOT double the quotes inside it:

    "<?xml version="1.0"?>
    <dataroot>...</dataroot>
    ","audit_1220.xml"

PostgreSQL's CSV reader treats every inner quote as a field boundary and silently drops it (`version=1.0`), so the value is no longer XML
(an `xml` column rejects it). This module doubles such an inner quote (`""`), so the field is read up to the comma that really ends it.

Only the XML fields of a file are touched (the loader passes their positions: a column named `xmlnode` or of type `xml`); every other field
of every record, and every file without such a column, is read exactly as before - the filter is not even started for it.

Rule inside an XML field: a `"` ends the field when it is followed by `,` (the field is not the last one) or by the end of the line (the
last field); a `""` pair stays an escaped quote; any other `"` is an inner quote and is doubled. The field may span several lines.
Limit: an XML value that itself contains `",` (quote, comma) is cut there, and a LAST-column XML value with a quote at the end of a line
is closed there - the real fix is for the exporter to double the inner quotes.

Command line (used by sweep_streaming): the child command's stdout is filtered, its exit code is returned:

    python3 sweep_csvfix.py --xml-cols 0 --ncols 2 -- bash sweep_stream.sh s3://bucket/key region
"""
import argparse
import re
import subprocess
import sys

MAX_RECORD = 256 * 1024 * 1024          # a record that never closes is passed on unchanged beyond this size (COPY reports it)
_UNQUOTED = re.compile(r"[^,\r\n]*")


def xml_field_positions(file_cols, table_cols, col_map=None):
    """
    0-based positions (in the file) of the fields that hold XML: the column is named `xmlnode`, or the table column it loads into has the
    type `xml`. `table_cols` is the `columns` dict of the table meta ({name: {"type": ...}}); `col_map` maps table column -> file column.
    """
    back = {f: t for t, f in (col_map or {}).items()}
    out = []
    for i, fc in enumerate(file_cols):
        target = back.get(fc, fc)
        info = (table_cols or {}).get(target) or (table_cols or {}).get(fc) or {}
        if str(fc).lower() == "xmlnode" or str(target).lower() == "xmlnode" or str(info.get("type", "")).lower() == "xml":
            out.append(i)
    return out


def repair_record(rec, xml, ncols):
    """
    Repairs one CSV record (`rec` = the text read so far, with its line ends). Returns the repaired text, or None when the record is not
    complete yet (a quoted field is still open: the caller adds the next line).
    """
    out, i, n, fi = [], 0, len(rec), 0
    while True:
        if i < n and rec[i] == '"':
            is_xml = fi in xml
            last = fi >= ncols - 1
            j, buf = i + 1, ['"']
            while True:
                k = rec.find('"', j)
                if k < 0:
                    return None
                buf.append(rec[j:k])
                nxt = rec[k + 1:k + 2]
                if is_xml:
                    if (nxt == "," and not last) or (last and (nxt == "" or nxt in "\r\n")):
                        buf.append('"')
                        j = k + 1
                        break
                    buf.append('""')                       # an escaped pair stays a pair; a lone inner quote is doubled
                    j = k + (2 if nxt == '"' else 1)
                    continue
                if nxt == '"':
                    buf.append('""')
                    j = k + 2
                    continue
                buf.append('"')
                j = k + 1
                break
            out.append("".join(buf))
            i = j
        else:
            m = _UNQUOTED.match(rec, i)
            out.append(m.group(0))
            i = m.end()
        if i < n and rec[i] == ",":
            out.append(",")
            i += 1
            fi += 1
            continue
        out.append(rec[i:])
        return "".join(out)


def filter_lines(lines, xml, ncols):
    """Yields the repaired text of an iterable of text lines (line ends kept). A record that never closes is yielded unchanged."""
    buf = ""
    for line in lines:
        buf += line
        fixed = repair_record(buf, xml, ncols)
        if fixed is None:
            if len(buf) > MAX_RECORD:
                yield buf
                buf = ""
            continue
        yield fixed
        buf = ""
    if buf:
        yield buf


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("--xml-cols", required=True, help="comma separated 0-based positions of the XML fields")
    ap.add_argument("--ncols", type=int, required=True, help="number of fields of a record")
    ap.add_argument("cmd", nargs=argparse.REMAINDER, help="-- command whose stdout is filtered")
    a = ap.parse_args(argv)
    cmd = a.cmd[1:] if a.cmd and a.cmd[0] == "--" else a.cmd
    if not cmd:
        ap.error("no command")
    xml = {int(x) for x in a.xml_cols.split(",") if x.strip()}
    proc = subprocess.Popen(cmd, stdout=subprocess.PIPE)
    out = sys.stdout.buffer
    try:
        lines = (b.decode("utf-8", errors="surrogateescape") for b in proc.stdout)
        for text in filter_lines(lines, xml, a.ncols):
            out.write(text.encode("utf-8", errors="surrogateescape"))
        out.flush()
    except BrokenPipeError:                      # the reader (psql / the feeder) stopped early: stop the stream too
        proc.kill()
        proc.wait()
        return 0
    return proc.wait()


if __name__ == "__main__":
    sys.exit(main())
