#!/usr/bin/env python3
"""
sweep_schedule.py - schedules: one or several SWEEP commands that start at a set time (8.71).

  settings/schedules.json            the schedules, the maintenance times and the pause switch
  settings/logs/schedule_runs.json   the runs (the newest 500) and up to which time every schedule was looked at
  settings/logs/schedule_beat.json   when the scheduler looked last: from the web UI and from cron

No process waits for a start time. tick() reads the files and does what is due now: it creates a run, starts its next step, tries again, or skips. The web UI calls it every 10 seconds,
cron every minute (`python3 sweep.py schedule tick`); a lock lets one work at a time. What runs is a normal background job (sweep_jobs), so a restart of the UI changes nothing, and
after a restart of the server the next tick sees the interrupted job and starts its step again.

Times are stored as seconds since 1970 (UTC). A schedule keeps its clock time and time zone, so 01:30 US time stays 01:30 when daylight saving begins.
"""
import calendar
import contextlib
import json
import os
import re
import shlex
import shutil
import sys
import time
import uuid
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

from engine.core.sweep_common import BASE_DIR, PSQL_BIN
from engine.core.sweep_platform import IS_WINDOWS, atomic_write_json, file_lock
from engine.monitor import sweep_jobs

STORE = BASE_DIR / "settings" / "schedules.json"
RUNS = BASE_DIR / "settings" / "logs" / "schedule_runs.json"
BEAT = BASE_DIR / "settings" / "logs" / "schedule_beat.json"

IST = "Asia/Kolkata"
ZONES = {IST: "India (IST)", "America/New_York": "US Eastern", "America/Chicago": "US Central", "America/Denver": "US Mountain", "America/Los_Angeles": "US Pacific",
         "Europe/London": "London", "UTC": "UTC"}
DAYS = ("Mon", "Tue", "Wed", "Thu", "Fri", "Sat", "Sun")
KEEP_RUNS, MAX_STEPS, MAX_INTERRUPTIONS = 500, 20, 5
ACTIVE = ("waiting", "running", "approval")                    # approval: the next step writes into diamond and waits for the OK of a person
GUESS = 1800                                                   # seconds a run is expected to take before it ever ran
UNKNOWN = 12 * 3600                                            # ... when a person chose "start after the maintenance" for a schedule that never ran
COMMANDS = ("run-all", "chain", "promote", "fe-ddl", "validate", "models", "layers", "oracle", "vsam")


class ScheduleError(ValueError):
    """Something the user has to change; the text is shown as it is."""


def forbidden(argv):
    """Why a command cannot run in a schedule ('' = it can)."""
    argv = [str(a) for a in argv or []]
    if not argv or argv[0] not in COMMANDS:
        return "this command cannot be scheduled"
    if argv[:2] == ["layers", "reset-table"]:
        return "Reset table cannot be scheduled"
    if "--force-truncate" in argv:
        return "--force-truncate cannot be scheduled: it empties tables"
    if "--replace" in argv:
        return "replacing a database cannot be scheduled"
    if argv[0] == "layers" and argv[1:2] in (["add"], ["remove"]):
        return "adding or removing a layer cannot be scheduled"
    return ""


# ---------------------------------------------------------------- files
class Book:
    """The two files as they were read: .st = schedules, maintenance, paused; .rn = runs, seen. save() writes them now (nothing to do for a Book that is only read)."""

    save = staticmethod(lambda: None)

    def __init__(self, st=None, rn=None):
        self.st = {"schedules": [], "maintenance": [], "paused": None, **(st or {})}
        self.rn = {"runs": [], "seen": {}, **(rn or {})}

    schedules = property(lambda self: self.st["schedules"])
    runs = property(lambda self: self.rn["runs"])
    maintenance = property(lambda self: self.st["maintenance"])

    def schedule(self, sid):
        for s in self.schedules:
            if s["id"] == sid:
                return s
        raise ScheduleError("this schedule does not exist any more")

    def run(self, rid):
        for r in self.runs:
            if r["id"] == rid:
                return r
        raise ScheduleError("this run does not exist any more")

    def active(self, sid):
        return next((r for r in self.runs if r["sid"] == sid and r["state"] in ACTIVE), None)


def _read(path):
    """{} when the file does not exist. A damaged file is an error: writing over it would lose the schedules."""
    try:
        data = json.loads(Path(path).read_text(encoding="utf-8"))
        if not isinstance(data, dict):
            raise ValueError("not an object")
        return data
    except FileNotFoundError:
        return {}
    except (OSError, ValueError) as e:
        raise RuntimeError(f"{path} cannot be read ({e}). Repair it, or move it away to begin with an empty list") from None


def read_book():
    return Book(_read(STORE), _read(RUNS))


@contextlib.contextmanager
def opened(timeout=20.0):
    """Locked read - change - write. Only what was changed is written."""
    with file_lock(STORE, timeout):
        b = read_book()
        written = {STORE: json.dumps(b.st, sort_keys=True), RUNS: json.dumps(b.rn, sort_keys=True)}

        def save():
            for path, data in ((RUNS, b.rn), (STORE, b.st)):
                text = json.dumps(data, sort_keys=True)
                if text != written[path]:
                    atomic_write_json(path, data)
                    written[path] = text
        b.save = save
        yield b
        _prune(b)
        save()


def _prune(b):
    live = [r for r in b.runs if r["state"] in ACTIVE]
    old = sorted((r for r in b.runs if r["state"] not in ACTIVE), key=lambda r: r["due"])[-KEEP_RUNS:]
    b.rn["runs"] = sorted(old + live, key=lambda r: r["due"])
    known = {s["id"] for s in b.schedules}
    b.rn["seen"] = {k: v for k, v in b.rn["seen"].items() if k in known}
    b.st["maintenance"] = sorted((m for m in b.maintenance if m["to"] > time.time() - 60 * 86400), key=lambda m: m["from"])


# ---------------------------------------------------------------- clock times
def _zone(name):
    if name == "UTC":
        return timezone.utc
    if name not in ZONES:
        raise ScheduleError(f"unknown time zone {name!r}")
    if name == IST:                                            # no daylight saving: works on a computer without a time zone list, too
        return timezone(timedelta(hours=5, minutes=30))
    from zoneinfo import ZoneInfo, ZoneInfoNotFoundError
    try:
        return ZoneInfo(name)
    except ZoneInfoNotFoundError:
        raise ScheduleError(f"this computer has no list of time zones for {ZONES[name]}: pip install tzdata") from None


def _epoch(day, clock, zone):
    """A clock time that does not exist (daylight saving begins) is the time one hour later; of two equal ones the first counts."""
    h, m = clock.split(":")
    return int(datetime(day.year, day.month, day.day, int(h), int(m), tzinfo=zone).timestamp())


def occurrences(when, start, end, limit=1000):
    """The start times of a schedule in [start, end), oldest first."""
    out, kind = [], when["type"]
    if kind == "after":
        return out
    zone = _zone(when.get("tz") or IST)
    if kind == "once":
        t = _epoch(date.fromisoformat(when["date"]), when["time"], zone)
        return [t] if start <= t < end else []
    day = datetime.fromtimestamp(start, zone).date() - timedelta(days=1)
    last = datetime.fromtimestamp(end, zone).date() + timedelta(days=1)
    while day <= last and len(out) < limit:
        fits = day.weekday() in when["days"] if kind == "weekly" else day.day == min(when["day"], calendar.monthrange(day.year, day.month)[1])
        if fits:
            t = _epoch(day, when["time"], zone)
            if start <= t < end:
                out.append(t)
        day += timedelta(days=1)
    return out


def next_start(when, now):
    return next(iter(occurrences(when, now + 1, now + 800 * 86400, limit=1)), None)


def clock(t, day=True):
    """A time in IST as the pages show it: Fri 1 Jan, 01:30."""
    d = datetime.fromtimestamp(t, _zone(IST))
    return (f"{DAYS[d.weekday()]} {d.day} {d:%b}, " if day else "") + f"{d:%H:%M}"


def say_days(days):
    d = sorted(set(days))
    if len(d) == 7:
        return "every day"
    if len(d) > 2 and d == list(range(d[0], d[-1] + 1)):
        return f"{DAYS[d[0]]} to {DAYS[d[-1]]}"
    return ", ".join(DAYS[x] for x in d)


def describe(when, names=None):
    """The start time in words: Mon to Sat, 01:30."""
    kind = when["type"]
    if kind == "after":
        return f"after “{(names or {}).get(when['after'], 'a deleted schedule')}”"
    tz = when.get("tz") or IST
    tail = f"{when['time']}" + ("" if tz == IST else f" {ZONES.get(tz, tz)}")
    if kind == "once":
        d = date.fromisoformat(when["date"])
        return f"once, {DAYS[d.weekday()]} {d.day} {d:%b %Y}, {tail}"
    if kind == "weekly":
        return f"{say_days(when['days'])}, {tail}"
    return f"{'last day' if when['day'] == 31 else 'day ' + str(when['day'])} of the month, {tail}"


def say_time(sec):
    m = max(0, int(sec)) // 60
    return f"{m // 60} h {m % 60} min" if m >= 60 else f"{m} min" if m else "less than a minute"


# ---------------------------------------------------------------- changes a person makes
def _id(letter):
    return letter + uuid.uuid4().hex[:10]


def _number(v, low, high, what):
    try:
        n = int(v)
    except (TypeError, ValueError):
        n = None
    if n is None or isinstance(v, bool) or not low <= n <= high:
        raise ScheduleError(f"{what}: a number from {low} to {high}")
    return n


def clean_when(w, b, sid, now):
    """The checked start time of a schedule."""
    w = w if isinstance(w, dict) else {}
    kind = w.get("type")
    if kind == "after":
        parent = next((s for s in b.schedules if s["id"] == w.get("after")), None)
        if parent is None:
            raise ScheduleError("choose the schedule after which it starts")
        seen, at = {sid}, parent
        while at is not None:                                  # A after B after A would never start
            if at["id"] in seen:
                raise ScheduleError(f"“{parent['name']}” already waits for this schedule: they would wait for each other")
            seen.add(at["id"])
            at = next((s for s in b.schedules if at["when"]["type"] == "after" and s["id"] == at["when"]["after"]), None)
        return {"type": "after", "after": parent["id"]}
    if kind not in ("once", "weekly", "monthly"):
        raise ScheduleError("choose when it starts")
    if not re.fullmatch(r"([01]\d|2[0-3]):[0-5]\d", str(w.get("time") or "")):
        raise ScheduleError("enter the start time as HH:MM")
    out = {"type": kind, "time": w["time"], "tz": w.get("tz") or IST}
    _zone(out["tz"])
    if kind == "once":
        try:
            out["date"] = date.fromisoformat(str(w.get("date") or "")).isoformat()
        except ValueError:
            raise ScheduleError("enter the day of the start") from None
        if not occurrences(out, now + 1, now + 1100 * 86400):
            raise ScheduleError("this start time is over" if occurrences(out, 0, now + 1) else "the day is too far away")
    elif kind == "weekly":
        days = w.get("days")
        if not isinstance(days, list) or not days or not all(isinstance(x, int) and not isinstance(x, bool) and 0 <= x <= 6 for x in days):
            raise ScheduleError("choose at least one day")
        out["days"] = sorted(set(days))
    else:
        out["day"] = _number(w.get("day"), 1, 31, "day of the month")
    return out


def save_schedule(b, draft, who, now):
    """
    Adds a schedule, or changes the one with draft["id"]. The steps are complete commands already: {kind, params, title, argv, job, refresh, if_fails, ok}; `argv` is what follows sweep.py,
    `refresh` the command that renews the file list first, `ok` = a person has to approve it. Returns the schedule.
    """
    sid = draft.get("id") or None
    old = b.schedule(sid) if sid else None
    name = " ".join(str(draft.get("name") or "").split())
    if not 1 <= len(name) <= 60:
        raise ScheduleError("enter a name of at most 60 characters")
    if any(s["name"].lower() == name.lower() and s["id"] != sid for s in b.schedules):
        raise ScheduleError(f"there is a schedule “{name}” already")
    if old is None and len(b.schedules) >= 200:
        raise ScheduleError("there are 200 schedules already: delete old ones first")
    steps = draft.get("steps")
    if not isinstance(steps, list) or not 1 <= len(steps) <= MAX_STEPS:
        raise ScheduleError(f"a schedule needs 1 to {MAX_STEPS} steps")
    for i, s in enumerate(steps, 1):
        why = forbidden(s.get("argv")) or s.get("refresh") and forbidden(s["refresh"])
        if why:
            raise ScheduleError(f"step {i}: {why}")
    sid = sid or _id("s")
    when = clean_when(draft.get("when"), b, sid, now)
    new = {"id": sid, "name": name, "on": True, "when": when,
           "steps": [{"kind": s.get("kind"), "params": s.get("params") or {}, "title": str(s.get("title") or "")[:200], "argv": [str(a) for a in s["argv"]], "job": s["job"],
                      "refresh": s.get("refresh") or None, "if_fails": "go on" if s.get("if_fails") == "go on" else "stop", "ok": bool(s.get("ok"))} for s in steps],
           "retries": _number(draft.get("retries", 2), 0, 10, "tries after a failure"), "wait": _number(draft.get("wait", 15), 1, 720, "minutes between two tries"),
           "late": _number(draft.get("late", 4), 1, 72, "hours it may start late"), "fe": "all" if draft.get("fe") == "all" else "released",
           "by": old["by"] if old else who, "at": old["at"] if old else now, "changed_by": who, "changed_at": now, "since": now}
    if old is None:
        b.schedules.append(new)
        return new
    new["on"] = old["on"] or bool(old.get("done"))              # a schedule that ran once and gets a new day is on again
    if old["when"] == when:
        new["since"] = old["since"]
    b.schedules[b.schedules.index(old)] = new
    r = b.active(sid)
    if r and r["state"] == "waiting" and not r["started"]:      # it has not begun: it takes the new steps
        r.update(name=name, steps=_run_steps(new), retries=new["retries"], wait=new["wait"], late=new["late"])
    return new


def switch(b, sid, on, who, now):
    s = b.schedule(sid)
    if on and s["when"]["type"] == "once" and not next_start(s["when"], now):
        raise ScheduleError("its start time is over: edit the schedule and choose a new day")
    s["on"] = bool(on)
    if on:
        s["since"] = now                                       # starts that passed while it was off are not made up for
        s.pop("done", None)
    else:
        _drop_waiting(b, sid, f"switched off by {who}", now)
    return s


def _drop_waiting(b, sid, why, now):
    r = b.active(sid)
    if r and r["state"] == "waiting" and not r["started"]:
        _close(r, "skipped", why, now)


def delete_schedule(b, sid, who, now):
    s = b.schedule(sid)
    kids = [x["name"] for x in b.schedules if x["when"]["type"] == "after" and x["when"]["after"] == sid]
    if kids:
        raise ScheduleError(f"“{kids[0]}” starts after this schedule: change or delete it first")
    _drop_waiting(b, sid, f"the schedule was deleted by {who}", now)
    b.schedules.remove(s)
    for m in b.maintenance:
        m["choice"].pop(sid, None)
    return s


def pause(b, on, who, now):
    b.st["paused"] = {"by": who, "at": now} if on else None


def run_now(b, sid, who, now):
    s = b.schedule(sid)
    if b.st["paused"]:
        raise ScheduleError("all schedules are paused: switch them on again first")
    r = b.active(sid)
    if r and r["state"] != "approval":
        raise ScheduleError("this schedule is running already" if r["started"] else "this schedule is waiting for its start already")
    return _new_run(b, s, now, now, who)


def set_maintenance(b, item, who, now):
    """Adds a maintenance time, or changes the one with item["id"]: {from, to (seconds), note, choice: {schedule: after | skip | plan}}."""
    a, z = _number(item.get("from"), 0, 1 << 40, "from"), _number(item.get("to"), 0, 1 << 40, "to")
    if z <= a:
        raise ScheduleError("the end must be after the beginning")
    if z <= now:
        raise ScheduleError("this time is over")
    if z - a > 7 * 86400:
        raise ScheduleError("at most 7 days: use Pause for a longer time")
    choice = {k: v for k, v in (item.get("choice") or {}).items() if v in ("after", "skip", "plan") and any(s["id"] == k for s in b.schedules)}
    new = {"id": item.get("id") or _id("m"), "from": a, "to": z, "note": " ".join(str(item.get("note") or "").split())[:200], "by": who, "choice": choice}
    if item.get("id"):
        if not any(m["id"] == item["id"] for m in b.maintenance):
            raise ScheduleError("this maintenance time does not exist any more")
        b.st["maintenance"] = [new if m["id"] == item["id"] else m for m in b.maintenance]
    else:
        b.maintenance.append(new)
    b.maintenance.sort(key=lambda m: m["from"])
    return new


def drop_maintenance(b, mid):
    if not any(m["id"] == mid for m in b.maintenance):
        raise ScheduleError("this maintenance time does not exist any more")
    b.st["maintenance"] = [m for m in b.maintenance if m["id"] != mid]


def approve(b, rid, who, now):
    r = b.run(rid)
    if r["state"] != "approval":
        raise ScheduleError("this run does not wait for an approval any more")
    s = _step(r)
    s.update(ok_by=who, ok_at=now)
    r.update(state="waiting", why="", blocked=now)             # the time it waited for a person does not count as late
    _say(r, now, "ok", f"{s['title']}: approved by {who}")
    return r


def decline(b, rid, who, now):
    r = b.run(rid)
    if r["state"] != "approval":
        raise ScheduleError("this run does not wait for an approval any more")
    _close(r, "stopped", f"{_step(r)['title']}: not approved by {who}", now)
    return r


def cancel(b, rid, who, now, alive=None):
    """Ends a run that waits. A job that runs is stopped with `sweep.py stop`, which knows how to end its work in the database."""
    r = b.run(rid)
    if r["state"] == "approval":
        return decline(b, rid, who, now)
    if r["state"] not in ("waiting", "running"):
        raise ScheduleError("this run is over already")
    s = _step(r)
    if s and s["state"] == "running" and (alive or _is_alive)(s["tries"][-1]["job"]):
        raise ScheduleError("a job of this run is running: stop the job")
    _close(r, "stopped" if r["started"] else "skipped", f"cancelled by {who}", now)
    return r


def _is_alive(job):
    return any(j["name"] == job and j["alive"] for j in sweep_jobs.list_jobs())


# ---------------------------------------------------------------- runs
def _run_steps(s):
    return [{**{k: x[k] for k in ("title", "argv", "job", "refresh", "if_fails", "ok")}, "state": "", "tries": [], "failed": 0, "cut": 0} for x in s["steps"]]


def _new_run(b, s, due, now, by="schedule", after=None):
    r = {"id": _id("r"), "sid": s["id"], "name": s["name"], "due": due, "by": by, "late": s["late"], "retries": s["retries"], "wait": s["wait"], "steps": _run_steps(s),
         "state": "waiting", "why": "", "log": [], "started": None, "ended": None, "blocked": due, "next_try": None, "seen": False}
    if after:
        r["after"] = after
    b.runs.append(r)
    old = next((x for x in b.runs if x["sid"] == s["id"] and x["state"] in ACTIVE and x is not r), None)
    if old and old["state"] == "approval":                     # e.g. gold to diamond of yesterday, never approved: the new run brings everything
        _close(old, "skipped", f"{_step(old)['title']}: not approved before the next run", now)
    elif old:
        _close(r, "skipped", "the run before was still going" if old["started"] else f"the start of {clock(old['due'])} was still waiting", now)
    return r


def _say(r, now, kind, text):
    r["log"] = (r["log"] + [{"t": now, "k": kind, "m": text[:600]}])[-300:]


def _step(r):
    return next((s for s in r["steps"] if s["state"] not in ("done", "failed")), None)


def _close(r, state, why, now):
    r.update(state=state, why=why, ended=now, next_try=None)
    _say(r, now, {"finished": "ok", "skipped": "wait", "stopped": "wait"}.get(state, "err"), {"finished": "finished", "skipped": "skipped: " + why, "stopped": "stopped: " + why}.get(state, why))


def busy_time(r):
    """The seconds a run really worked, without the time it waited for a person."""
    return sum((t.get("ended") or t["started"]) - t["started"] for s in r["steps"] for t in s["tries"])


def typical(b, sid):
    """The seconds a run of this schedule takes: the average of its last 5 good runs. None = it never ran."""
    d = [busy_time(r) for r in b.runs if r["sid"] == sid and r["state"] == "finished"][-5:]
    return int(sum(d) / len(d)) if d else None


def _length(m, sid, est):
    """The seconds to count with for a run that starts before a maintenance time; est None = it never ran."""
    return est or (UNKNOWN if m["choice"].get(sid) == "after" else GUESS)


def _maintenance_for(b, sid, now, est):
    """(maintenance that is on now or would hit the run, is it on now)."""
    for m in b.maintenance:
        if m["choice"].get(sid) != "plan" and m["from"] < now + _length(m, sid, est) and now < m["to"]:
            return m, m["from"] <= now
    return None, False


def _only_checks(argv):
    """validate and reconcile: when they find differences a second look finds them again."""
    return argv[0] == "validate" or argv[:2] == ["layers", "reconcile"] or argv[0] in ("oracle", "vsam") and argv[1:2] in (["validate"], ["verify"])


class _Now:
    """What tick() knows about the jobs of this installation."""

    def __init__(self, now, jobs, launch, end_sessions):
        self.now, self.launch, self.end_sessions = now, launch, end_sessions
        self.jobs = {j["name"]: j for j in jobs}

    def foreign(self, b):
        """A job that writes tables and was not started by a schedule."""
        ours = {t["job"] for r in b.runs for s in r["steps"] for t in s["tries"]}
        return next((n for n, j in self.jobs.items() if j["alive"] and n not in ours and writes(n, j.get("command"))), None)


def writes(name, command=""):
    """True when a job may write tables."""
    return bool(sweep_jobs.DATA_JOB.search(str(name))) and "--dry-run" not in str(command or "").split()


def _hold(b, r, x):
    """Why the next step of a run cannot start now ('' = it can)."""
    now, begun = x.now, bool(r["started"])
    if b.st["paused"]:
        return "all schedules are paused"
    m, on = _maintenance_for(b, r["sid"], now, 1 if begun else typical(b, r["sid"]))
    if m:
        r["blocked"] = max(now, m["to"])                       # the server may be off all the time: being late counts from the end of the maintenance
        return f"server maintenance until {clock(m['to'])}" if on else f"starts after the server maintenance of {clock(m['from'])}: it would still run then"
    other = next((o for o in b.runs if o["state"] == "running" and o is not r), None)
    if other:
        r["blocked"] = now
        return f"waits until “{other['name']}” has finished"
    job = x.foreign(b)
    if job:
        r["blocked"] = now
        return f"waits for the job {job}: it writes tables"
    return ""


_STAMP = re.compile(r"^(?:\[[^\]]*\]\s*){1,3}")


def _reason(log_file, code):
    """The first error of a job log, for people."""
    try:
        with open(log_file, "rb") as fh:
            fh.seek(0, os.SEEK_END)
            fh.seek(max(0, fh.tell() - 400_000))
            lines = fh.read().decode("utf-8", "replace").splitlines()
    except (OSError, TypeError):
        lines = []
    hit = next((x for x in lines if "[ERROR]" in x), None) or next((x for x in reversed(lines) if re.match(r"\s*(?:\w+\.)*\w*(?:Error|Exception)\b|.*\berror:", x, re.I)), "")
    return _STAMP.sub("", hit).strip()[:300] or f"it ended with code {code}"


def _launch(b, r, s, x):
    part = "refresh" if s["refresh"] and not s.get("refreshed") else "main"
    argv = s["refresh"] if part == "refresh" else s["argv"]
    why = forbidden(argv)
    if why:
        s["state"], s["note"] = "failed", why
        return _close(r, "failed", f"{s['title']}: {why}", x.now)
    base = re.sub(r"[^A-Za-z0-9_]", "", (argv[0].upper() + "_Inventory") if part == "refresh" else str(s["job"])) or "JOB"
    n = x.now
    while f"{base}_{n}"[:80] in x.jobs:
        n += 1
    name = f"{base}_{n}"[:80]
    s["tries"].append({"job": name, "part": part, "started": x.now, "ended": None, "state": "running"})
    s["state"] = "running"
    r.update(state="running", why="", next_try=None, started=r["started"] or x.now)
    again = sum(1 for t in s["tries"] if t["part"] == part) > 1
    _say(r, x.now, "run", f"{s['title']}: " + ("renews the file list" if part == "refresh" else "started") + (" again" if again else ""))
    b.save()                                                   # on disk before the job starts: whatever breaks from here on, the next tick knows the job and does not start it twice
    x.launch(name, [sys.executable, "sweep.py"] + argv, track="vsam" if "vsam" in argv[:3] else "oracle" if "oracle" in argv[:3] else None)
    x.jobs[name] = {"name": name, "alive": True, "command": " ".join(argv)}


def _ended(j, now):
    try:
        return min(now, int(datetime.fromisoformat(j.get("ended_at")).timestamp()))
    except (TypeError, ValueError):
        return now


def _job_over(b, r, s, t, j, x):
    """The job of a step has ended: what comes next."""
    now, status = x.now, str((j or {}).get("status") or "INTERRUPTED").upper()
    t["ended"] = max(t["started"], _ended(j or {}, now))
    code = (j or {}).get("exit_code")
    if status == "STOPPED":
        t["state"], s["state"] = "stopped", "failed"
        return _close(r, "stopped", f"{s['title']}: the job was stopped by hand", now)
    if status == "INTERRUPTED":
        t["state"], s["cut"] = "interrupted", s["cut"] + 1
        with contextlib.suppress(RuntimeError):                # what it left behind in the database, only its own sessions
            x.end_sessions(t["job"])
        if s["cut"] <= MAX_INTERRUPTIONS:
            s["state"] = ""
            return _say(r, now, "err", f"{s['title']}: interrupted, for example by a restart of the server. It starts again")
        why = f"interrupted {s['cut']} times"
    elif status == "FINISHED" and code in (None, 0):
        t["state"] = "ok"
        if t["part"] == "refresh":
            s["refreshed"], s["state"] = True, "next"
        else:
            s["state"] = "done"
            _say(r, now, "ok", f"{s['title']}: finished in {say_time(t['ended'] - t['started'])}")
        return None
    else:
        t["state"], s["failed"], why = "failed", s["failed"] + 1, _reason((j or {}).get("log_file"), code)
        look = t["part"] == "main" and _only_checks(s["argv"])
        if look and why.startswith("it ended with code"):
            why = "differences were found, see the report in Validate & Reconcile"
        if s["failed"] <= r["retries"] and not look:
            s["state"], s["refreshed"], r["next_try"] = "retry", False, now + r["wait"] * 60
            r["why"] = f"{s['title']} failed: try {s['failed'] + 1} of {r['retries'] + 1} starts at {clock(r['next_try'], False)}"
            return _say(r, now, "err", f"{s['title']}: {why}. The next try starts at {clock(r['next_try'], False)}")
    s["state"], s["note"] = "failed", why
    more = next((o for o in r["steps"] if o["state"] == ""), None)
    if s["if_fails"] == "go on" and more:
        return _say(r, now, "err", f"{s['title']}: {why}. The run goes on with the next step")
    return _over(b, r, now)


def _over(b, r, now):
    """Every step is over, or a failed step ends the run. Schedules that start after this one follow."""
    bad, n = [s for s in r["steps"] if s["state"] == "failed"], len(r["steps"])
    if bad:
        _close(r, "failed", f"{bad[0]['title']}: {bad[0].get('note') or 'failed'}" + (f" ({len(bad)} of {n} steps failed)" if len(bad) > 1 else ""), now)
    else:
        _close(r, "finished", "", now)
    for s in b.schedules:
        if s["on"] and s["when"]["type"] == "after" and s["when"]["after"] == r["sid"]:
            kid = _new_run(b, s, now, now, after=r["id"])
            if bad and kid["state"] == "waiting":
                _close(kid, "skipped", f"“{r['name']}” did not finish well", now)
    return None


def _advance(b, r, x):
    """Moves one run as far as it can go now."""
    for _ in range(4 * MAX_STEPS):
        if r["state"] not in ("waiting", "running"):
            return
        s = _step(r)
        if s is None:
            _over(b, r, x.now)
            return
        if s["state"] == "running":
            t = s["tries"][-1]
            j = x.jobs.get(t["job"])
            if j and (j["alive"] or str(j.get("status")).upper() == "INTERRUPTED" and x.now - t["started"] < 5):      # it is only just starting
                return
            _job_over(b, r, s, t, j, x)
            continue
        if s["state"] == "retry" and x.now < r["next_try"]:
            return
        if not r["started"] and x.now - max(r["due"], r["blocked"]) > r["late"] * 3600:
            _close(r, "skipped", ("all schedules were paused" if b.st["paused"] else "SWEEP or the server was off") + f": more than {r['late']} h late", x.now)
            return
        if s["ok"] and not s.get("ok_by"):
            r.update(state="approval", why=f"{s['title']} waits for your approval", asked=x.now)
            _say(r, x.now, "wait", f"{s['title']}: waits for an approval. Nothing is written before that")
            return
        why = _hold(b, r, x)
        if why:
            if why.split(":")[0] != r["why"].split(":")[0]:
                _say(r, x.now, "wait", why)
            r["why"] = why
            return
        _launch(b, r, s, x)


def _create_due(b, now):
    for s in b.schedules:
        if not s["on"] or s["when"]["type"] == "after":
            continue
        times = occurrences(s["when"], max(s["since"], b.rn["seen"].get(s["id"], 0)) + 1, now + 1)
        if not times:
            continue
        b.rn["seen"][s["id"]] = times[-1]
        if s["when"]["type"] == "once":
            s.update(on=False, done=True)
        due = times[-1]
        if len(times) > 1:
            r = _new_run(b, {**s, "id": "-"}, times[-2], now)
            r["sid"] = s["id"]
            n = len(times) - 1
            _close(r, "skipped", f"SWEEP or the server was off: {n} start{'s were' if n > 1 else ' was'} missed", now)
        r = _new_run(b, s, due, now)
        r["blocked"] = shifted(b, s["id"], due, typical(b, s["id"]))[0]           # the end of a maintenance the start falls into
        skip = next((m for m in b.maintenance if m["choice"].get(s["id"]) == "skip" and m["from"] < due + _length(m, s["id"], typical(b, s["id"])) and due < m["to"]), None)
        if skip and r["state"] == "waiting":
            _close(r, "skipped", f"skipped for the server maintenance of {clock(skip['from'])}", now)


def _end_sessions_of(job):
    """Ends the database sessions a killed job may have left behind; they carry the label of the job."""
    label = str((sweep_jobs._load_jobs_registry().get(job) or {}).get("db_label") or "")
    if sweep_jobs._DB_LABEL.match(label):
        sweep_jobs._end_sessions(f"application_name = '{label}'")


def _quiet_launch(name, cmd, track=None):
    with open(os.devnull, "w", encoding="utf-8") as null, contextlib.redirect_stdout(null):
        sweep_jobs.start_background_job(name, cmd, track=track)


def work(b, now, jobs, launch, end_sessions=None):
    """Everything that is due now, in a Book. jobs() = the jobs as list_jobs() gives them."""
    _create_due(b, now)
    if not any(r["state"] in ACTIVE for r in b.runs):
        return
    x, done = _Now(now, jobs(), launch, end_sessions or _end_sessions_of), set()
    while True:                                                # runs in the order of their start time, the one that runs first; one that ends can start another ("after")
        todo = [r for r in sorted(b.runs, key=lambda r: (r["state"] != "running", r["due"])) if r["state"] in ("waiting", "running") and r["id"] not in done]
        if not todo:
            return
        done.add(todo[0]["id"])
        try:
            _advance(b, todo[0], x)
        except Exception as e:      # noqa: BLE001 - one run that cannot be handled ends and says why; the others go on
            _close(todo[0], "failed", f"SWEEP could not go on with this run: {e!r}"[:300], now)


def tick(source="cron", now=None, jobs=None, launch=None, end_sessions=None):
    """Does what is due now. Returns what happened as lines of text ([] = nothing). jobs / launch / end_sessions are replaced in tests."""
    now, said = int(now or time.time()), []
    try:
        with opened(timeout=1.0) as b:
            before = {r["id"]: len(r["log"]) for r in b.runs}
            work(b, now, jobs or sweep_jobs.list_jobs, launch or _quiet_launch, end_sessions)
            for r in b.runs:
                said += [f"{r['name']}: {e['m']}" for e in r["log"][before.get(r["id"], 0):]]
            _beat(source, now)
    except TimeoutError:                                       # another tick, or a page that saves
        return []
    return said


def _beat(source, now):
    with contextlib.suppress(OSError):
        try:
            d = _read(BEAT)
        except RuntimeError:
            d = {}
        atomic_write_json(BEAT, {**d, source: now})


def beats():
    try:
        return _read(BEAT)
    except RuntimeError:
        return {}


# ---------------------------------------------------------------- what the pages and the command line show
def run_view(r, full=False):
    """One run for people; full = with every step, try and line of its history."""
    s = _step(r) or r["steps"][-1]
    last = max([t.get("ended") or 0 for x in r["steps"] for t in x["tries"]] + [0])
    out = {k: r.get(k) for k in ("id", "sid", "name", "due", "by", "state", "why", "started", "ended", "next_try", "asked", "seen")}
    out.update(step=s["title"], took=busy_time(r) if r["started"] else 0, last=last or None, jobs=[t["job"] for x in r["steps"] for t in x["tries"]],
               job=next((x["tries"][-1]["job"] for x in r["steps"] if x["state"] == "running"), ""),
               steps=[{"title": x["title"], "state": x["state"] or "", "took": sum((t.get("ended") or t["started"]) - t["started"] for t in x["tries"]), "tries": x["failed"] + (x["state"] in ("done", "running", "next")) if x["tries"] else 0,
                       "ok": x["ok"], "ok_by": x.get("ok_by"), "note": x.get("note", "")} for x in r["steps"]])
    if full:
        out["log"] = r["log"]
        for a, x in zip(out["steps"], r["steps"]):
            a.update(command="python3 sweep.py " + " ".join(shlex.quote(p) for p in x["argv"]), tries_=x["tries"])
    return out


def schedule_view(b, s, now, names=None):
    names = names or {x["id"]: x["name"] for x in b.schedules}
    last = next((r for r in reversed(b.runs) if r["sid"] == s["id"] and r["state"] != "waiting"), None)
    live = b.active(s["id"])
    nxt = next_start(s["when"], now) if s["on"] else None
    return {**{k: s.get(k) for k in ("id", "name", "on", "when", "retries", "wait", "late", "fe", "by", "at", "changed_by", "changed_at")}, "done": bool(s.get("done")),
            "text": describe(s["when"], names), "next": nxt, "est": typical(b, s["id"]), "live": run_view(live) if live else None, "last": run_view(last) if last else None,
            "ok": any(x["ok"] for x in s["steps"]),
            "steps": [{**x, "command": "python3 sweep.py " + " ".join(shlex.quote(p) for p in x["argv"])} for x in s["steps"]]}


def shifted(b, sid, due, est):
    """(when it really starts, why) for a planned start: maintenance moves it. est None = it never ran."""
    for m in b.maintenance:
        how = m["choice"].get(sid, "after")
        if m["from"] < due + _length(m, sid, est) and due < m["to"] and how != "plan":
            return (due, "skipped for the server maintenance") if how == "skip" else (m["to"], f"planned for {clock(due, False)}, after the server maintenance")
    return due, ""


def planned(b, start, end, now):
    """[{sid, name, due, start, end, note}] of the starts that are still to come in [start, end), those of "after" schedules at their expected time."""
    out, kids = [], {}
    for s in b.schedules:
        if s["on"] and s["when"]["type"] == "after":
            kids.setdefault(s["when"]["after"], []).append(s)

    def add(s, due, note="", depth=0):
        est = typical(b, s["id"])
        at, why = shifted(b, s["id"], due, est)
        z = at + (est or GUESS)
        if at < end and z > start:
            out.append({"sid": s["id"], "name": s["name"], "due": due, "start": at, "end": z, "est": est, "note": why or note, "skip": why.startswith("skipped"), "ok": any(x["ok"] for x in s["steps"]),
                        "steps": [x["title"] for x in s["steps"]]})
        if depth < 5 and not why.startswith("skipped"):
            for k in kids.get(s["id"], ()):
                add(k, z, f"after “{s['name']}”", depth + 1)
    for s in b.schedules:
        if s["on"]:
            for due in occurrences(s["when"], max(now + 1, start - 7 * 86400), end):
                add(s, due)
    for r in b.runs:                                           # what runs or waits now is followed by its "after" schedules, too
        if r["state"] in ACTIVE:
            for k in kids.get(r["sid"], ()):
                if not b.active(k["id"]):
                    add(k, max(now, (r["started"] or now) + (typical(b, r["sid"]) or GUESS)), f"after “{r['name']}”", 1)
    return sorted(out, key=lambda p: (p["start"], p["name"]))


def overlaps(b, sid, times, est):
    """Texts for the editor: other schedules that may still run, or start, around these start times."""
    out, est = [], est or GUESS
    for t in times:
        for s in b.schedules:
            if s["id"] == sid or not s["on"] or s["when"]["type"] == "after":
                continue
            e = typical(b, s["id"]) or GUESS
            for o in occurrences(s["when"], t - e, t + est):
                first = f"“{s['name']}” starts on {clock(o)}. "
                out.append({"at": t, "text": first + ("If it still runs, this schedule waits for it." if o <= t else f"This schedule may still run then: “{s['name']}” waits for it.")})
    return out[:3]


def affected(b, a, z, now):
    """
    The planned starts that a maintenance time [a, z) hits: [{sid, name, due, est, hit, inside, unknown}]; hit = it would start in it or still run then, unknown = it starts in the
    12 hours before and never ran, so nobody knows how long it takes: a person decides.
    """
    out, bare = [], Book({**b.st, "maintenance": []}, b.rn)
    for p in planned(bare, a - 86400, z + 6 * 3600, now):
        if p["due"] >= now - 60 and p["note"][:5] != "after":
            out.append({"sid": p["sid"], "name": p["name"], "due": p["due"], "est": p["est"], "hit": p["start"] < z and (p["end"] > a or p["est"] is None and p["due"] > a - UNKNOWN),
                        "inside": a <= p["start"] < z, "unknown": p["est"] is None and p["end"] <= a})
    return [p for p in out if p["hit"]] + [p for p in out if not p["hit"] and p["due"] >= a][:2]


def attention(b):
    """The number at Schedules in the menu: runs that failed or were skipped and nobody looked at yet, and runs that wait for an approval."""
    by_hand = re.compile(r"^(cancelled|switched off|the schedule was deleted|skipped for the server maintenance)")
    return sum(1 for r in b.runs if r["state"] == "approval" or r["state"] in ("failed", "skipped") and not r.get("seen") and not by_hand.match(r["why"]))


def mark_seen(b, rid=None):
    for r in b.runs:
        if r["state"] not in ACTIVE and (rid is None or r["id"] == rid):
            r["seen"] = True


# ---------------------------------------------------------------- set up on the server
def _path():
    """The PATH for cron, which knows only /usr/bin and /bin: the folders of the programs SWEEP starts (a line of cron must stay short)."""
    found = [os.path.dirname(p) for p in map(shutil.which, (PSQL_BIN, "aws", "gzip", "openssl")) if p]
    return ":".join(dict.fromkeys(found + ["/usr/local/bin", "/usr/bin", "/bin"]))


def setup_lines(ui_args=()):
    """The lines a person adds once on the server: (what it is, the line)."""
    keep = [("PATH", _path())] + [(k, os.environ[k]) for k in ("AWS_PROFILE", "AWS_CONFIG_FILE", "AWS_SHARED_CREDENTIALS_FILE", "AWS_DEFAULT_REGION", "AWS_REGION", "SWEEP_SETTINGS_FILE")
                                  if os.environ.get(k)]
    env = " ".join(f"{k}={shlex.quote(v)}" for k, v in keep)
    if IS_WINDOWS:
        go = f'cmd /c cd /d "{BASE_DIR}" && "{sys.executable}"'.replace('"', '\\"')
        return [("Starts the schedules, also when the UI is off", f'schtasks /Create /F /TN SWEEP_schedule /SC MINUTE /TR "{go} sweep.py schedule tick"'),
                ("Starts the UI after a restart of the server", f'schtasks /Create /F /TN SWEEP_ui /SC ONSTART /TR "{go} sweep_ui.py {" ".join(["--bg", *ui_args])}"')]
    root, py = shlex.quote(str(BASE_DIR)), shlex.quote(sys.executable)
    pct = lambda t: t.replace("%", "\\%")      # noqa: E731 - % is a line break for cron
    return [("Starts the schedules, also when the UI is off", pct(f"* * * * * cd {root} && {env} {py} sweep.py schedule tick >> settings/logs/schedule.log 2>&1")),
            ("Starts the UI after a restart of the server", pct(f"@reboot cd {root} && {env} {py} sweep_ui.py {' '.join(['--bg', *map(shlex.quote, ui_args)])} >> settings/logs/schedule.log 2>&1"))]


# ---------------------------------------------------------------- python3 sweep.py schedule ...
def _find(b, name):
    hit = [s for s in b.schedules if name in (s["id"], s["name"]) or s["name"].lower() == str(name or "").lower()]
    if not hit:
        raise ScheduleError(f"there is no schedule {name!r}: python3 sweep.py schedule list")
    return hit[0]


def _took(r):
    return f", {say_time(busy_time(r))}" if r["started"] else ""


def print_list(b, now):
    if b.st["paused"]:
        print(f"PAUSED by {b.st['paused']['by']} since {clock(b.st['paused']['at'])}: nothing new starts (python3 sweep.py schedule resume)")
    for m in b.maintenance:
        if m["to"] > now:
            print(f"Server maintenance: {clock(m['from'])} to {clock(m['to'])}" + (f" ({m['note']})" if m["note"] else ""))
    if not b.schedules:
        print("There are no schedules. They are made in the web UI: Schedules > New schedule")
    names = {s["id"]: s["name"] for s in b.schedules}
    for s in b.schedules:
        v = schedule_view(b, s, now, names)
        state = "done" if v["done"] else "on" if s["on"] else "off"
        print(f"\n[{state}] {s['name']}   {v['text']}" + (f"   next: {clock(v['next'])}" if v["next"] else ""))
        for i, x in enumerate(v["steps"], 1):
            print(f"      {i}. {x['title']}: {x['command']}" + ("   (needs an approval)" if x["ok"] else ""))
        r = b.active(s["id"]) or next((r for r in reversed(b.runs) if r["sid"] == s["id"]), None)
        if r:
            print(f"      last run: {clock(r['due'])}, {r['state']}{_took(r)}" + (f": {r['why']}" if r["why"] else ""))


def command(args):
    """python3 sweep.py schedule <what>. Returns the exit code."""
    now, what, who = int(time.time()), args.schedule_cmd or "list", f"{os.environ.get('USER') or os.environ.get('USERNAME') or 'terminal'} (terminal)"
    try:
        if what == "tick":
            for line in tick("cron"):
                print(f"[{clock(now)} IST] {line}")
            return 0
        if what == "setup":
            for text, line in setup_lines():
                print(f"# {text}\n{line}\n")
            print("Linux: run `crontab -e` as the user who runs SWEEP and add both lines." if not IS_WINDOWS else "Run both lines once in a command prompt as administrator.")
            return 0
        if what == "list":
            print_list(read_book(), now)
            return 0
        if what == "history":
            for r in read_book().runs[-args.limit:]:
                print(f"{clock(r['due'])}  {r['state']:<9} {r['name']}{_took(r)}" + (f": {r['why']}" if r["why"] else ""))
            return 0
        if what == "approve":                                   # asked before the files are locked
            b = read_book()
            r = b.active(_find(b, args.name)["id"])
            if r and r["state"] == "approval" and input(f"{r['why']}\nType CONFIRM PROMOTE to approve: ").strip() != "CONFIRM PROMOTE":
                raise ScheduleError("not confirmed, nothing was started")
        with opened() as b:
            if what in ("pause", "resume"):
                pause(b, what == "pause", who, now)
                print("All schedules are paused. Running jobs go on." if what == "pause" else "The schedules are on again.")
            elif what in ("on", "off"):
                print(f"{switch(b, _find(b, args.name)['id'], what == 'on', who, now)['name']}: {what}")
            elif what == "run":
                print(f"{run_now(b, _find(b, args.name)['id'], who, now)['name']}: starts now")
            elif what in ("approve", "decline"):
                s = _find(b, args.name)
                r = b.active(s["id"])
                if not r or r["state"] != "approval":
                    raise ScheduleError(f"“{s['name']}” does not wait for an approval")
                (approve if what == "approve" else decline)(b, r["id"], who, now)
                print("approved" if what == "approve" else "not approved: the run is over")
        if what in ("run", "approve", "resume"):
            for line in tick("cli"):
                print(line)
        return 0
    except (ScheduleError, RuntimeError, TimeoutError, EOFError) as e:
        print(f"ERROR: {e}", file=sys.stderr)
        return 2
