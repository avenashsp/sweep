#!/usr/bin/env python3
"""
sweep_jobs.py - Background job registry, detached supervision, status, log tailing and stop.
"""
import contextlib
import os
import sys
import json
import re
import time
import uuid
import subprocess
from pathlib import Path
from datetime import datetime
from engine.core.sweep_common import (
    PSQL_APP_NAME,
    SWEEP_SESSIONS,
    ENV_WARNED,
    BASE_DIR,
    get_db_name,
    get_timestamp,
    lit,
    LOGS_DIR,
    ORACLE_LOGS_DIR,
    query_db_rows,
    run_psql,
    VSAM_LOGS_DIR,
    PARSE_ERRORS,
)
from engine.monitor.sweep_format import format_runtime_display
from engine.core.sweep_platform import (
    atomic_write_json, detached_popen_kwargs, file_lock, make_symlink, pid_alive, pid_matches, read_json_or,
    terminate_tree,
)


JOBS_METADATA_FILE = BASE_DIR / ".sweep_bg_jobs.json"
RUNNER_SCRIPT = BASE_DIR / "engine" / "monitor" / "sweep_bg.py"
# Substring that must appear in a PID's command line before we are willing to signal it.
RUNNER_MARKER = "sweep_bg.py"
DATA_JOB = re.compile(r"load|promote|chain|run.?all|models|reset|copy|purge|fe_apply|applyddl|migrate", re.I)      # job names that may write tables


def _load_jobs_registry():
    """Reads the job registry ({} when missing or corrupt)."""
    return read_json_or(JOBS_METADATA_FILE, {})


def _save_jobs_registry(registry):
    """Atomically replaces the job registry file."""
    atomic_write_json(JOBS_METADATA_FILE, registry)


@contextlib.contextmanager
def registry_transaction():
    """
    Locked read-modify-write of the job registry shared by the CLI, the monitor and every
    background supervisor process:  `with registry_transaction() as reg: reg[name]["x"] = 1`
    """
    with file_lock(JOBS_METADATA_FILE):
        registry = _load_jobs_registry()
        yield registry
        _save_jobs_registry(registry)


is_pid_alive = pid_alive


_END_JOB = re.compile(r"^=== \[END JOB: .*\] Status: (FINISHED|ERRORED) ", re.M)


def _detect_job_outcome(log_path, started_iso):
    """
    (status, end) of a job whose supervisor is gone without a final status in the registry. The supervisor ends every log with an END JOB line: a log without it was cut off, for example
    by a restart of the server or an out-of-memory kill, and the job is INTERRUPTED. (Before 8.71 such a job was shown as FINISHED when no error was in its log.)
    """
    status, ended_time = "INTERRUPTED", None
    try:
        p = Path(log_path)
        ended_time = datetime.fromtimestamp(p.stat().st_mtime)
        with open(p, "rb") as f:
            f.seek(max(0, p.stat().st_size - 4096))
            found = _END_JOB.findall(f.read().decode("utf-8", "replace"))
        status = found[-1] if found else status
    except (OSError, TypeError):
        pass
    if not ended_time:
        try:
            ended_time = datetime.fromisoformat(started_iso)
        except PARSE_ERRORS:
            ended_time = datetime.now()
    return status, ended_time


def _runner_main(job_name, cmd_args_json, log_file_str):
    """Internal supervisor executed inside the detached background daemon process."""
    cmd_args = json.loads(cmd_args_json)
    log_path = Path(log_file_str)
    pid = os.getpid()
    st = datetime.now()

    # Register start
    with registry_transaction() as registry:
        if job_name in registry:
            registry[job_name]["pid"] = pid
            registry[job_name]["status"] = "RUNNING"
            registry[job_name]["started_at"] = st.isoformat()
            registry[job_name]["log_file"] = str(log_path)
            registry[job_name].pop("ended_at", None)
            registry[job_name].pop("runtime", None)
            registry[job_name].pop("exit_code", None)

    # Execute target migration command with log output redirection
    code = 1
    ended = datetime.now()
    delta_str = "0:00:00"

    # Pass daemon environment to child process so get_logger suppresses duplicate StreamHandler
    env = os.environ.copy()
    env["PYTHONUNBUFFERED"] = "1"
    env["SWEEP_DAEMON"] = "1"
    env["SWEEP_LOG_FILE"] = str(log_path)
    env["SWEEP_JOB_NAME"] = str(job_name)

    try:
        with open(log_path, "a", encoding="utf-8") as f_out:
            f_out.write(f"=== [START JOB: {job_name}] PID: {pid} at {st.strftime('%Y-%m-%d %H:%M:%S')} ===\n")
            f_out.flush()
            res = subprocess.run(cmd_args, stdout=f_out, stderr=subprocess.STDOUT, env=env)
            code = res.returncode
            ended = datetime.now()
            delta_str = str(ended - st).split(".")[0]
            status = "FINISHED" if code == 0 else "ERRORED"
            f_out.write(f"\n=== [END JOB: {job_name}] Status: {status} (Code: {code}) Duration: {delta_str} at {ended.strftime('%Y-%m-%d %H:%M:%S')} ===\n")
            f_out.flush()
    except (OSError, ValueError) as e:
        status = "ERRORED"
        code = 2
        ended = datetime.now()
        delta_str = str(ended - st).split(".")[0]
        try:
            with open(log_path, "a", encoding="utf-8") as f_out:
                f_out.write(f"\n[FATAL] Job supervisor exception: {e}\n")
                f_out.flush()
        except OSError:
            pass  # log file itself is unwritable; the exit code (2) still records the failure

    # Save final outcome
    with registry_transaction() as registry:
        if job_name in registry:
            curr = registry[job_name].get("status")
            if curr != "STOPPED":
                registry[job_name]["status"] = status
            registry[job_name]["ended_at"] = ended.isoformat()
            registry[job_name]["runtime"] = delta_str
            registry[job_name]["exit_code"] = code

    sys.exit(code)


def start_background_job(job_name, cmd_args, custom_log_name=None, track=None):
    """
    Spawns a command as a fully detached background process supervised by _runner.
    Tracks PID, start time, command, and log file in registry with track segregation.
    """
    ts = get_timestamp()
    db = get_db_name()
    db_prefix = f"{db}_" if db else ""
    if custom_log_name:
        log_name = custom_log_name if custom_log_name.lower().startswith(db_prefix) else f"{db_prefix}{custom_log_name}"
    else:
        if db_prefix and job_name.lower().startswith(db_prefix):
            log_name = f"{job_name}_{ts}.log"
        else:
            log_name = f"{db_prefix}{job_name}_{ts}.log"

    determined_track = track
    if not determined_track:
        if job_name.startswith("oracle_") or "oracle" in job_name.lower():
            determined_track = "oracle"
        elif job_name.startswith("vsam_") or "vsam" in job_name.lower():
            determined_track = "vsam"
        else:
            cmd_str = " ".join(str(a).lower() for a in cmd_args)
            if "oracle" in cmd_str:
                determined_track = "oracle"
            elif "vsam" in cmd_str:
                determined_track = "vsam"

    if determined_track == "oracle":
        target_log_dir = ORACLE_LOGS_DIR
    elif determined_track == "vsam":
        target_log_dir = VSAM_LOGS_DIR
    else:
        target_log_dir = ORACLE_LOGS_DIR

    target_log_dir.mkdir(parents=True, exist_ok=True)
    log_path = target_log_dir / log_name

    env = os.environ.copy()
    env["PYTHONUNBUFFERED"] = "1"
    env["SWEEP_DAEMON"] = "1"
    env["SWEEP_LOG_FILE"] = str(log_path)
    env["SWEEP_JOB_NAME"] = str(job_name)
    # Every database session of this job (psql, its child steps and models) carries this label, so `stop --kill-db` can end exactly these sessions
    db_label = f"{PSQL_APP_NAME}/{uuid.uuid4().hex[:8]}"
    env["PGAPPNAME"] = db_label
    env.pop(ENV_WARNED, None)                  # the job shows the shell override warning in its own log

    # Wrap target command with internal runner to monitor exit status and freeze runtime
    runner_cmd = [
        sys.executable, str(RUNNER_SCRIPT),
        "_runner", job_name, json.dumps(cmd_args), str(log_path)
    ]

    # The supervisor leads its own session/process group, so `stop` can terminate it together with
    # every child (psql, aws, gzip) it spawned.
    proc = subprocess.Popen(
        runner_cmd,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
        stdin=subprocess.DEVNULL,
        cwd=str(BASE_DIR),
        env=env,
        **detached_popen_kwargs()
    )

    pid = proc.pid
    with registry_transaction() as registry:
        registry[job_name] = {
            "pid": pid,
            "name": job_name,
            "command": " ".join(cmd_args),
            "status": "RUNNING",
            "started_at": datetime.now().isoformat(),
            "log_file": str(log_path),
            "db_label": db_label
        }

    # Maintain latest log pointer
    make_symlink(BASE_DIR / "sweep_latest.log", log_path)

    print(f"\n[+] Background job '{job_name}' started successfully.")
    print(f"    PID      : {pid}")
    print(f"    Log File : {log_path}")
    print("    To view  : python3 sweep.py status")
    print("    To tail  : python3 sweep.py logs -f")
    print(f"    To stop  : python3 sweep.py stop --name {job_name}\n")
    return pid


def list_jobs():
    """Lists all registered background jobs with frozen runtimes and explicit statuses."""
    registry = _load_jobs_registry()
    results = []
    dirty = False

    for name, info in list(registry.items()):
        pid = info.get("pid", 0)
        # A registered PID only counts as 'alive' if it is still our supervisor (guards against PID re-use)
        alive = pid_matches(pid, RUNNER_MARKER, unknown_ok=True)
        started = info.get("started_at", datetime.now().isoformat())

        try:
            st = datetime.fromisoformat(started)
        except PARSE_ERRORS:
            st = datetime.now()

        if alive:
            status = "RUNNING"
            delta = datetime.now() - st
            runtime = str(delta).split(".")[0]
        else:
            status = info.get("status")
            if status in ("RUNNING", "FINISHED/STOPPED", None):
                # Process died or finished without runner update; auto-detect
                detected_status, ended_dt = _detect_job_outcome(info.get("log_file"), started)
                status = detected_status
                info["status"] = status
                info["ended_at"] = ended_dt.isoformat()
                info["runtime"] = str(ended_dt - st).split(".")[0]
                dirty = True

            # Use frozen runtime
            runtime = info.get("runtime")
            if not runtime:
                ended_iso = info.get("ended_at")
                if ended_iso:
                    try:
                        et = datetime.fromisoformat(ended_iso)
                        runtime = str(et - st).split(".")[0]
                    except PARSE_ERRORS:
                        runtime = "N/A"
                else:
                    runtime = "N/A"

        results.append({
            "name": name,
            "pid": pid,
            "alive": alive,
            "status": status,
            "runtime": runtime,
            "started_at": started,
            "ended_at": info.get("ended_at", ""),
            "log_file": info.get("log_file", ""),
            "exit_code": info.get("exit_code"),
            "command": info.get("command", "")
        })

    if dirty:
        # Merge only the fields we derived into the live registry (it may have changed meanwhile).
        with registry_transaction() as live:
            for name, info in registry.items():
                if name in live and live[name].get("status") in ("RUNNING", "FINISHED/STOPPED", None):
                    live[name].update({k: info[k] for k in ("status", "ended_at", "runtime") if k in info})

    return results


def print_status():
    """Prints a formatted CLI table showing background job status matching user layout."""
    jobs = list_jobs()
    print("=" * 80)
    print(f"{'DATE':<9}{'PID':<11}{'JOB NAME':<25}{'RUNTIME':<15}{'STATUS'}")
    print("-" * 80)
    if not jobs:
        print("No background jobs found in registry.")
        print("=" * 80)
        return

    # Sort jobs chronologically by started_at
    jobs = sorted(jobs, key=lambda x: x.get("started_at", ""))
    for j in jobs:
        started = j.get("started_at")
        date_str = "- "
        if started:
            try:
                st_dt = datetime.fromisoformat(started)
                date_str = st_dt.strftime("%b-%d")
            except PARSE_ERRORS:
                try:
                    from dateutil import parser as dt_parser
                    st_dt = dt_parser.parse(str(started))
                    date_str = st_dt.strftime("%b-%d")
                except (ImportError, ValueError, OverflowError, TypeError):
                    date_str = str(started)[:6]

        pid_str = str(j.get("pid", ""))
        name_str = j.get("name", "")
        runtime_str = format_runtime_display(j.get("runtime"))
        st = str(j.get("status", "")).upper()
        if st == "RUNNING":
            status_display = "\033[93mRUNNING\033[0m"  # yellow
        elif st == "STOPPED":
            status_display = "\033[94mSTOPPED\033[0m"  # blue
        elif st == "ERRORED":
            status_display = "\033[91mERRORED\033[0m"  # red
        elif st == "INTERRUPTED":
            status_display = "\033[91mINTERRUPTED\033[0m"  # red: no end in its log
        elif st == "FINISHED":
            status_display = "\033[92mFINISHED\033[0m"  # green
        else:
            status_display = j.get("status", "")

        print(f"{date_str:<9}{pid_str:<11}{name_str:<25}{runtime_str:<15}{status_display}")
    print("=" * 80)


def tail_logs(lines=40, follow=False, log_file=None, track=None):
    """
    Displays the tail of the latest active log file and streams new lines.
    Prioritizes actively RUNNING background jobs over idle or empty log files.
    """
    target_log = None
    if log_file:
        target_log = Path(log_file)
        if not target_log.is_absolute() and not target_log.exists():
            for d in [ORACLE_LOGS_DIR, VSAM_LOGS_DIR]:
                candidate = d / log_file
                if candidate.exists():
                    target_log = candidate
                    break
    else:
        search_dirs = [ORACLE_LOGS_DIR, VSAM_LOGS_DIR]
        if track == "oracle":
            search_dirs = [ORACLE_LOGS_DIR]
        elif track == "vsam":
            search_dirs = [VSAM_LOGS_DIR]
        else:
            search_dirs = [ORACLE_LOGS_DIR, VSAM_LOGS_DIR]

        # 1. First priority: currently RUNNING background job from registry
        registry = _load_jobs_registry()
        for j_name, info in registry.items():
            if track and track not in j_name.lower():
                continue
            pid = info.get("pid", 0)
            if is_pid_alive(pid) and info.get("log_file"):
                p = Path(info["log_file"])
                if p.exists():
                    target_log = p
                    break

        # 2. Second priority: most recent non-empty job log from registry
        if not target_log and registry:
            sorted_jobs = sorted(
                registry.values(),
                key=lambda x: x.get("started_at", ""),
                reverse=True
            )
            for j in sorted_jobs:
                if track and track not in str(j.get("log_file", "")).lower() and track not in j.get("name", "").lower():
                    continue
                p = Path(j.get("log_file", ""))
                if p.exists() and p.stat().st_size > 0:
                    target_log = p
                    break

        # 3. Third priority: newest non-empty step log file in search dirs
        if not target_log:
            candidate_logs = []
            for s_dir in search_dirs:
                if s_dir.exists():
                    candidate_logs.extend([
                        f for f in s_dir.rglob("*.log")
                        if f.is_file() and f.stat().st_size > 0 and not f.name.startswith("sweep_latest") and f.name != "latest.log"
                    ])
            if candidate_logs:
                target_log = max(candidate_logs, key=lambda f: f.stat().st_mtime)

    if not target_log or not target_log.exists():
        loc_str = f"{track} logs directory" if track else f"{LOGS_DIR}"
        print(f"No active or non-empty log files found in {loc_str}")
        return

    print(f"\n--- Tailing: {target_log.name} (last {lines} lines) ---")
    sys.stdout.flush()

    try:
        with open(target_log, "r", encoding="utf-8", errors="replace") as f:
            all_lines = f.readlines()
            for l in all_lines[-lines:]:
                sys.stdout.write(l)
            sys.stdout.flush()

            if follow:
                print(f"\n--- Following live log: {target_log.name} (Ctrl+C to exit) ---\n")
                sys.stdout.flush()
                while True:
                    line = f.readline()
                    if line:
                        sys.stdout.write(line)
                        sys.stdout.flush()
                    else:
                        time.sleep(0.5)
    except KeyboardInterrupt:
        print("\nLog tail stopped.")


_DB_LABEL = re.compile(rf"^{PSQL_APP_NAME}/[0-9a-f]{{8}}$")
ALL_SESSIONS_PHRASE = "END ALL SESSIONS"


def _count_sessions(condition):
    return int(run_psql(f"SELECT count(*) FROM pg_stat_activity WHERE {condition} AND pid <> pg_backend_pid();", tuples_only=True, unaligned=True).strip() or 0)


def _end_sessions(condition):
    """Ends the sessions that match `condition`; returns how many."""
    out = run_psql(f"SELECT count(pg_terminate_backend(pid)) FROM pg_stat_activity WHERE {condition} AND pid <> pg_backend_pid();", tuples_only=True, unaligned=True)
    return int(out.strip() or 0)


def confirm_all_sessions():
    """Lists every SWEEP session of the database server and asks for the typed confirmation. False: nothing may be ended."""
    try:
        rows = query_db_rows("SELECT pid || ' | ' || application_name || ' | ' || coalesce(datname, '-') || ' | ' || coalesce(client_addr::text, 'local') || ' | ' || "
                             "coalesce(state, '-') || ' | since ' || date_trunc('second', backend_start)::text "
                             f"FROM pg_stat_activity WHERE {SWEEP_SESSIONS} AND pid <> pg_backend_pid() ORDER BY backend_start")
    except RuntimeError as e:
        print(f"Cannot list the database sessions, nothing was stopped: {e}")
        return False
    print(f"{len(rows)} SWEEP session(s) on this database server, also those of terminals, other servers and other users of SWEEP:")
    print("  pid | label | database | client | state | since")
    for r in rows:
        print(f"  {r}")
    try:
        answer = input(f"Type {ALL_SESSIONS_PHRASE} to end all of them: ")
    except EOFError:
        answer = ""
    if answer.strip() != ALL_SESSIONS_PHRASE:
        print("\nNot confirmed, nothing was stopped.")
        return False
    return True


def stop_jobs(job_name=None, kill_pg_backends=False, all_sessions=False):
    """
    Stops one or all running background migration jobs and freezes their runtime.

    * Only PIDs whose command line still identifies the SWEEP supervisor are signalled, so a stale
      registry entry whose PID was re-used by an unrelated process is never killed.
    * The whole process group is terminated (supervisor + psql/aws/gzip children).
    * `kill_pg_backends` ends only the database sessions of these jobs (their label 'sweep/<id>' from the registry).
    * `all_sessions` ends every SWEEP session of the database server instead (the caller asks first: confirm_all_sessions).
    """
    stopped = 0
    labels, unlabeled = set(), []
    now_iso = datetime.now().isoformat()

    with registry_transaction() as registry:
        for name, info in list(registry.items()):
            if job_name and name.lower() != job_name.lower():
                continue
            if _DB_LABEL.match(str(info.get("db_label") or "")):
                labels.add(info["db_label"])
            elif info.get("status") in (None, "RUNNING"):
                unlabeled.append(name)
            pid = info.get("pid", 0)
            try:
                st = datetime.fromisoformat(info.get("started_at"))
                delta = str(datetime.now() - st).split(".")[0]
            except (TypeError, ValueError):
                delta = "N/A"

            if pid_matches(pid, RUNNER_MARKER):
                print(f"Stopping job '{name}' (PID {pid}) and its child processes...")
                if terminate_tree(pid):
                    stopped += 1
                    print(f"Job '{name}' stopped.")
                else:
                    print(f"Failed to stop PID {pid}; it is still running.")
                    continue
            elif pid_alive(pid):
                print(f"Job '{name}': PID {pid} is running but is not a SWEEP supervisor "
                      f"(stale registry entry / re-used PID). Not signalling it.")
            else:
                print(f"Job '{name}' (PID {pid}) is already terminated.")

            if info.get("status") in (None, "RUNNING", "STOPPED"):
                info["status"] = "STOPPED"
                info["ended_at"] = now_iso
                info["runtime"] = delta

    if all_sessions:
        print("\nEnding every SWEEP database session...")
        try:
            print(f"Ended {_end_sessions(SWEEP_SESSIONS)} SWEEP database session(s).")
        except RuntimeError as e:
            print(f"Error ending the database sessions: {e}")
    elif kill_pg_backends:
        print("\nEnding the database sessions of the stopped job(s)...")
        try:
            n = _end_sessions(f"application_name IN ({', '.join(lit(x) for x in sorted(labels))})") if labels else 0
            print(f"Ended {n} database session(s).")
            for name in unlabeled:
                print(f"Job '{name}' was started by a version before 8.34: its database sessions carry no label and were not ended.")
            left = _count_sessions(SWEEP_SESSIONS)
            if left:
                print(f"{left} other SWEEP session(s) on this server were left alone. To see them and end them too: python3 sweep.py stop --all-sessions")
        except RuntimeError as e:
            print(f"Error ending the database sessions: {e}")

    return stopped
