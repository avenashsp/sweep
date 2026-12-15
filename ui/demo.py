"""Demo data (SWEEP_UI_DEMO=1): lets the UI run and be reviewed without a database. Same shapes as ui/data.py."""
import math
import random


def _layers():
    L = [("bronze", "SWEEPB", True, None, 5120, 2_840_000_000, "OK", "07:12"), ("silver", "SWEEPS", True, "bronze", 4980, 2_790_000_000, "RUNNING", "07:24"),
         ("gold_backup", "SWEEPGB", False, "silver", 4975, 2_710_000_000, "OK", "Dec 14"), ("gold", "SWEEPG", False, "gold_backup", 4975, 2_710_000_000, "OK", "Dec 14")]
    return [{"name": n, "database": d, "allow_ddl": a, "upstream": u, "tables": t, "rows": r, "last_promote": {"run_id": "412", "status": s, "at": at}} for n, d, a, u, t, r, s, at in L]


def overview():
    return {"layers": _layers(), "kpi": {"ok_tables": 4812, "failed_tables": 14, "rows": 2_840_000_000, "rejected": 18402, "bytes": 3_100_000_000_000, "manifest_tables": 5120},
            "jobs": jobs(), "failed": [{"t": "bss01104.ledger_entry", "m": "count mismatch read=88402771 accounted=88402769"}]}


def jobs():
    return [{"name": "oracle_load_data", "pid": 48211, "alive": True, "status": "RUNNING", "runtime": "2:14:08", "started_at": "2026-12-15T05:28:00", "log_file": ""},
            {"name": "vsam_load_data", "pid": 48230, "alive": True, "status": "RUNNING", "runtime": "1:41:55", "started_at": "2026-12-15T06:00:00", "log_file": ""},
            {"name": "promote_bronze_silver", "pid": 51877, "alive": True, "status": "RUNNING", "runtime": "0:18:20", "started_at": "2026-12-15T07:24:00", "log_file": ""},
            {"name": "models_run", "pid": 0, "alive": False, "status": "FINISHED", "runtime": "0:06:02", "started_at": "2026-12-15T07:30:00", "log_file": ""},
            {"name": "vsam_load_data_prev", "pid": 0, "alive": False, "status": "ERRORED", "runtime": "0:41:10", "started_at": "2026-12-14T21:00:00", "log_file": ""}]


def monitor():
    random.seed(3)
    rate = [round(41000 + 9000 * math.sin(i / 3) + random.random() * 3000) for i in range(48)]
    return {"oracle": {"pct": 78, "done": 3112, "total": 3990}, "vsam": {"pct": 91, "done": 984, "total": 1080}, "rate": rate,
            "workers": [{"id": f"W{i}", "table": t, "unit": u, "rate": r, "pct": p} for i, (t, u, r, p) in enumerate(
                [("bss01001.account_hist", "part 2024_Q3", 6210, 71), ("bss01104.ledger_entry", "part 2025_Q1", 5880, 44), ("bss01112.txn", "file 7/9", 7030, 83),
                 ("bss01001.event", "part 2023_Q4", 4310, 29), ("bss00098.stg_genledger", "file 2/2", 8940, 96), ("bcs.customer_xref", "file 1/1", 3100, 12)], 1)],
            "top": [{"table": "bss01001.account", "rows": 412_800_000, "dur": "38m 12s", "rate": 180000}, {"table": "bss01112.txn", "rows": 301_200_000, "dur": "29m 40s", "rate": 169000},
                    {"table": "bss01104.ledger", "rows": 88_400_000, "dur": "7m 21s", "rate": 200000}]}


def promote_matrix():
    seqs = ["412", "411", "410", "409", "408", "407"]
    ok = lambda: {"status": "ok", "at": "2026-12-14 22:03", "tables": 812, "error": None}  # noqa: E731
    cells = {"silver": {s: ok() for s in seqs[1:]}, "gold_backup": {s: ok() for s in seqs[2:] if s != "409"}, "gold": {s: ok() for s in seqs[2:] if s != "409"}}
    cells["silver"]["412"] = {"status": "running", "at": "07:24", "tables": 500, "error": None}
    cells["gold_backup"]["409"] = {"status": "failed", "at": "2026-12-14 09:40", "tables": 3, "error": "statement_timeout 30min on bss01001.account_hist"}
    return {"layers": ["silver", "gold_backup", "gold"], "seqs": seqs, "cells": cells}


def tables():
    R = [("bss01001", "customer", "oracle", "SUCCESS", 12402118, 0), ("bss01001", "account", "oracle", "SUCCESS", 412803992, 1204), ("bss01104", "ledger_entry", "oracle", "FAILED", 88402771, 0),
         ("bss01112", "txn", "vsam", "SUCCESS", 301220004, 310), ("bcs", "bank", "vsam", "SUCCESS", 4812, 0), ("bss00098", "stg_genledger", "vsam", "SUCCESS", 9884201, 17011)]
    return [{"schema": s, "table": t, "track": tr, "status": st, "rows_read": r, "rows_inserted": r, "rows_rejected": rj, "message": "count mismatch" if st == "FAILED" else "", "at": "2026-12-15 06:58"} for s, t, tr, st, r, rj in R]


def table_detail(layer, schema, table):
    return {"history": [{"id": 3, "track": "oracle", "source": "s3", "uri": "ledger_p2.csv.gz", "status": "FAILED", "rows_read": 88402771, "rows_inserted": 0, "rows_updated": 0, "rows_rejected": 0, "message": "read != inserted+updated+unchanged+rejected+duplicates; rolled back", "at": "07:03"},
                       {"id": 2, "track": "oracle", "source": "s3", "uri": "ledger_p1.csv.gz", "status": "SUCCESS", "rows_read": 41000000, "rows_inserted": 41000000, "rows_updated": 0, "rows_rejected": 0, "message": "", "at": "06:30"}],
            "rejects": [], "columns": [{"name": "ledger_id", "type": "bigint", "nullable": "NO"}, {"name": "amount", "type": "numeric", "nullable": "YES"}]}


def fwd():
    names = ["FE1_create_program_bank_capacity.sql", "FE2_create_program_bank_rate.sql", "FE5_create_ledger_config_all_schemas.sql", "FE12_drop_legacy_code_from_product.sql",
             "FE14_alter_customer_all_schemas.sql", "FE15_alter_account_all_schemas.sql", "FE16_alter_brokeraccountdetail_partitioned.sql", "FE17_alter_schema_exclusive_tables.sql"]
    st = [("APPLIED",) * 3] * 4 + [("APPLIED", "APPLIED", "PENDING"), ("APPLIED", "PENDING", "PENDING"), ("FAILED", "PENDING", "PENDING"), ("PENDING",) * 3]
    return {"layers": ["silver", "gold_backup", "gold"], "files": [{"file": n, "silver": s[0], "gold_backup": s[1], "gold": s[2]} for n, s in zip(names, st)]}


def fwd_sql(name):
    return {"file": name, "sql": "-- demo\nALTER TABLE bcs.brokeraccountdetail\n  ADD COLUMN region varchar(8),\n  ALTER COLUMN name TYPE varchar(120);\n"}


def models():
    M = [("DM01_cusip", [], ["bcs.cusip"], "SUCCESS"), ("DM02_bank", ["bcs.bank_raw"], ["bcs.bank"], "SUCCESS"), ("DM03_waterfall", ["bcs.bank"], ["bcs.waterfall"], "SUCCESS"),
         ("DM04_waterfall_program_bank", ["bcs.waterfall"], ["bcs.waterfall_program_bank"], "FAILED"), ("DM05_waterfall_customer", ["bcs.waterfall"], ["bcs.waterfall_customer"], "SUCCESS"),
         ("DM11_ledger_config", ["bcs.ledger"], ["bcs.ledger_config"], "RUNNING")]
    return {"models": [{"file": n + ".py", "name": n, "inputs": i, "outputs": o, "depends_on": [], "last": {"status": s, "mode": "delta", "at": "04:12", "message": ""}} for n, i, o, s in M], "runs_error": None}


def settings():
    return {"layers": [{"name": n, "database": d, "allow_ddl": a, "lock_timeout": lt, "statement_timeout": st, "upstream": u} for n, d, a, lt, st, u in
                       [("bronze", "SWEEPB", True, "30s", "0", None), ("silver", "SWEEPS", True, "30s", "0", "bronze"), ("gold_backup", "SWEEPGB", False, "5s", "30min", "silver"), ("gold", "SWEEPG", False, "5s", "30min", "gold_backup")]],
            "env": {"PGHOST": "aurora-cluster.xyz.us-east-2.rds.amazonaws.com", "PGUSER": "qardsuser", "PGPASSWORD": "••••••••", "SWEEP_STAGING": "auto"}}


def reports():
    return [{"name": "validate_silver_20261215.xlsx", "size": 48211, "mtime": 1765782000}]


def log_tail(file=None, lines=200):
    return {"file": "demo.log", "lines": ["07:42:11 INFO  oracle_06 bss01001.account_hist part 2024_Q3 -> staging (cluster)", "07:42:29 WARN  bss01112.txn row 4102118 BAD_VALUE col=trade_dt",
                                          "07:42:55 ERROR bss01104.ledger_entry count mismatch read=88402771 accounted=88402769", "07:43:20 OK    DM03 model finished in 6m02s"]}
