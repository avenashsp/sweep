"""8.71: schedules - start times, the runs step by step with a simulated clock, restarts, maintenance, approvals."""
import json
import subprocess
import sys
from datetime import datetime, timedelta, timezone

import pytest

import engine.monitor.sweep_jobs as sj
import engine.monitor.sweep_schedule as sc
from engine.core.sweep_common import BASE_DIR

H = 3600


def at(text, zone=timezone(timedelta(hours=5, minutes=30))):
    """Seconds of 'YYYY-MM-DD HH:MM' in IST."""
    return int(datetime.strptime(text, "%Y-%m-%d %H:%M").replace(tzinfo=zone).timestamp())


BASE = (datetime.now(timezone.utc) + timedelta(days=30)).strftime("%Y-%m-")      # next month: maintenance times are kept while they are new


class World:
    """The jobs of a server that exists only here, and its clock."""

    def __init__(self, tmp_path, monkeypatch):
        monkeypatch.setattr(sc, "STORE", tmp_path / "schedules.json")
        monkeypatch.setattr(sc, "RUNS", tmp_path / "logs" / "runs.json")
        monkeypatch.setattr(sc, "BEAT", tmp_path / "logs" / "beat.json")
        self.jobs, self.started, self.ended_sessions, self.now = {}, [], [], at(BASE + "10 12:00")

    def launch(self, name, cmd, track=None):
        self.started.append(" ".join(cmd[2:]))
        self.jobs[name] = {"name": name, "alive": True, "status": "RUNNING", "command": " ".join(cmd), "ended_at": "", "exit_code": None, "log_file": None}
        self.last = name

    def end(self, status="FINISHED", code=0, log=None, name=None):
        self.jobs[name or self.last].update(alive=False, status=status, exit_code=code, ended_at=datetime.fromtimestamp(self.now).isoformat(), log_file=log)

    def tick(self, when=None, minutes=0):
        self.now = at(when) if isinstance(when, str) else self.now + minutes * 60
        return sc.tick("test", self.now, lambda: list(self.jobs.values()), self.launch, self.ended_sessions.append)

    def add(self, name="Daily", when=None, steps=None, **kw):
        with sc.opened() as b:
            s = sc.save_schedule(b, {"name": name, "when": when or {"type": "weekly", "days": list(range(7)), "time": "01:30"}, "steps": steps or [step("Load")], **kw}, "ann", self.now)
            return s["id"]

    def runs(self, name=None):
        return [r for r in sc.read_book().runs if name in (None, r["name"])]

    @property
    def run(self):
        return self.runs()[-1]


def step(title, argv=("oracle", "load-data"), **kw):
    return {"title": title, "argv": list(argv), "job": "ORACLE_06_Loaddata_Bronze", **kw}


@pytest.fixture()
def w(tmp_path, monkeypatch):
    return World(tmp_path, monkeypatch)


# ---------------------------------------------------------------- start times
def _times(when, start, days=8):
    return [sc.clock(t) for t in sc.occurrences(when, at(start), at(start) + days * 86400)]


def test_start_times_once_weekly_and_monthly():
    assert _times({"type": "once", "date": "2027-01-04", "time": "22:00"}, "2027-01-01 00:00") == ["Mon 4 Jan, 22:00"]
    assert _times({"type": "weekly", "days": [0, 5], "time": "01:30"}, "2027-01-01 00:00", 12) == ["Sat 2 Jan, 01:30", "Mon 4 Jan, 01:30", "Sat 9 Jan, 01:30", "Mon 11 Jan, 01:30"]
    assert _times({"type": "monthly", "day": 31, "time": "05:00"}, "2027-01-01 00:00", 100) == ["Sun 31 Jan, 05:00", "Sun 28 Feb, 05:00", "Wed 31 Mar, 05:00"]      # the last day of a short month
    w = {"type": "weekly", "days": [0], "time": "00:00"}
    t = at("2027-01-04 00:00")
    assert sc.occurrences(w, t, t + 1) == [t] and sc.occurrences(w, t + 1, t + 7 * 86400) == [] and sc.next_start(w, t) == t + 7 * 86400


def test_a_us_time_keeps_its_clock_time_when_daylight_saving_begins_and_ends():
    w = {"type": "weekly", "days": list(range(7)), "time": "01:30", "tz": "America/New_York"}
    assert _times(w, "2027-03-13 00:00", 3) == ["Sat 13 Mar, 12:00", "Sun 14 Mar, 12:00", "Mon 15 Mar, 11:00"]          # 14 March: begins at 02:00
    gone = {"type": "once", "date": "2027-03-14", "time": "02:30", "tz": "America/New_York"}                              # this time does not exist: one hour later, not never
    assert _times(gone, "2027-03-13 00:00", 5) == ["Sun 14 Mar, 13:00"]
    twice = {"type": "weekly", "days": [6], "time": "01:30", "tz": "America/New_York"}                                    # 7 November: 01:30 comes twice, it starts once
    assert len(sc.occurrences(twice, at("2027-11-06 00:00"), at("2027-11-10 00:00"))) == 1


def test_the_start_time_in_words():
    d = sc.describe
    assert d({"type": "weekly", "days": [0, 1, 2, 3, 4, 5], "time": "01:30"}) == "Mon to Sat, 01:30" and d({"type": "weekly", "days": list(range(7)), "time": "13:00"}) == "every day, 13:00"
    assert d({"type": "weekly", "days": [0, 2, 4], "time": "01:30", "tz": "America/Chicago"}) == "Mon, Wed, Fri, 01:30 US Central"
    assert d({"type": "monthly", "day": 31, "time": "05:00"}) == "last day of the month, 05:00" and d({"type": "once", "date": "2027-01-04", "time": "22:00"}) == "once, Mon 4 Jan 2027, 22:00"
    assert d({"type": "after", "after": "x"}, {"x": "Daily load"}) == "after “Daily load”"


# ---------------------------------------------------------------- what cannot be saved
@pytest.mark.parametrize("change,text", [
    ({"name": " "}, "enter a name"), ({"name": "daily"}, "already"), ({"steps": []}, "1 to 20 steps"), ({"when": {"type": "weekly", "days": [], "time": "01:30"}}, "at least one day"),
    ({"when": {"type": "weekly", "days": [7], "time": "01:30"}}, "at least one day"), ({"when": {"type": "weekly", "days": [1], "time": "24:00"}}, "HH:MM"), ({"when": {"type": "once", "date": "2020-01-01", "time": "01:30"}}, "is over"),
    ({"when": {"type": "once", "date": "2027-02-30", "time": "01:30"}}, "enter the day"), ({"when": {"type": "monthly", "day": 0, "time": "01:30"}}, "1 to 31"), ({"when": {"type": "after", "after": "nobody"}}, "choose the schedule"),
    ({"when": {"type": "weekly", "days": [1], "time": "01:30", "tz": "Mars/Base"}}, "unknown time zone"), ({"when": None}, "choose when"), ({"retries": 11}, "0 to 10"), ({"late": "x"}, "1 to 72"),
    ({"steps": [step("R", ("layers", "reset-table", "--tables", "a.b"))]}, "Reset table"), ({"steps": [step("R", ("vsam", "load-data", "--force-truncate"))]}, "empties tables"),
    ({"steps": [step("R", ("layers", "copy", "--replace"))]}, "replacing a database"), ({"steps": [step("R", ("stop", "--all-sessions"))]}, "cannot be scheduled"), ({"steps": [step("R", ())]}, "cannot be scheduled"),
])
def test_a_wrong_schedule_is_refused_and_nothing_is_saved(w, change, text):
    w.add("Daily")
    with pytest.raises(sc.ScheduleError) as e, sc.opened() as b:
        sc.save_schedule(b, {"name": "New", "when": {"type": "weekly", "days": [1], "time": "01:30"}, "steps": [step("Load")], **change}, "ann", w.now)
    assert text in str(e.value) and [s["name"] for s in sc.read_book().schedules] == ["Daily"]


def test_schedules_cannot_wait_for_each_other_and_a_parent_cannot_be_deleted(w):
    a = w.add("A")
    b_ = w.add("B", {"type": "after", "after": a})
    with sc.opened() as b:
        with pytest.raises(sc.ScheduleError, match="wait for each other"):
            sc.save_schedule(b, {"id": a, "name": "A", "when": {"type": "after", "after": b_}, "steps": [step("Load")]}, "ann", w.now)
        with pytest.raises(sc.ScheduleError, match="“B” starts after"):
            sc.delete_schedule(b, a, "ann", w.now)


def test_a_damaged_file_is_never_written_over(w):
    w.add("A")
    sc.STORE.write_text('{"schedules": [')
    with pytest.raises(RuntimeError, match="cannot be read"), sc.opened() as b:
        b.schedules.clear()
    with pytest.raises(RuntimeError, match="cannot be read"):
        w.tick(minutes=1)
    assert sc.STORE.read_text() == '{"schedules": ['


# ---------------------------------------------------------------- runs
def test_two_files_one_after_the_other(w):
    """File 2 starts only when file 1 is loaded; the file list is renewed before each load; once is once."""
    ren = ["oracle", "inventory"]
    w.add("Load 2 files", {"type": "once", "date": BASE + "10", "time": "22:00"}, [step("File 1", ("oracle", "load-data", "--filename", "f1.gz"), refresh=ren),
                                                                                  step("File 2", ("oracle", "load-data", "--filename", "f2.gz"), refresh=ren)])
    assert w.tick(BASE + "10 21:59") == [] and w.started == []
    w.tick(BASE + "10 22:00")
    assert w.started == ["oracle inventory"] and w.run["state"] == "running"
    w.tick(minutes=1)
    assert len(w.started) == 1                                                                 # still running
    w.end()
    w.tick(minutes=1)
    assert w.started[1:] == ["oracle load-data --filename f1.gz"]
    w.tick(minutes=90)
    assert len(w.started) == 2
    w.end()
    w.tick(minutes=1)
    w.end()
    w.tick(minutes=1)
    assert w.started[2:] == ["oracle inventory", "oracle load-data --filename f2.gz"]
    w.end()
    w.tick(minutes=1)
    assert w.run["state"] == "finished" and [s["state"] for s in w.run["steps"]] == ["done", "done"]
    s = sc.read_book().schedules[0]
    assert (s["on"], s["done"]) == (False, True)
    w.tick(minutes=60 * 24 * 40)
    assert len(w.runs()) == 1 and len(w.started) == 4


def test_a_failed_step_is_tried_again_and_then_stops_or_goes_on(w, tmp_path):
    log = tmp_path / "x.log"
    log.write_text("[2026-12-31 02:23:40 IST] [INFO] [oracle_06_load_data] fine\n[2026-12-31 02:23:41 IST] [ERROR] [oracle_06_load_data] file f1.gz is not in the file map\n")
    w.add("Daily", steps=[step("One"), step("Two")], retries=1, wait=15)
    w.tick(BASE + "11 01:30")
    w.end("ERRORED", 1, str(log))
    said = w.tick(minutes=5)
    assert said == ["Daily: One: file f1.gz is not in the file map. The next try starts at 01:50"] and w.run["state"] == "running" and "try 2 of 2" in w.run["why"]
    w.tick(minutes=14)
    assert len(w.started) == 1
    w.tick(minutes=1)
    assert len(w.started) == 2
    w.end("ERRORED", 1, str(log))
    w.tick(minutes=1)
    assert w.run["state"] == "failed" and w.run["why"] == "One: file f1.gz is not in the file map" and w.run["steps"][1]["state"] == ""      # step 2 did not run
    w.add("Second", {"type": "weekly", "days": list(range(7)), "time": "05:00"}, [step("One", if_fails="go on"), step("Two")], retries=0)
    w.tick(BASE + "11 05:00")
    w.end("ERRORED", 3)
    w.tick(minutes=1)
    assert [s["state"] for s in w.run["steps"]] == ["failed", "running"]
    w.end()
    w.tick(minutes=1)
    assert w.run["state"] == "failed" and w.run["why"] == "One: it ended with code 3"


def test_a_restart_in_the_middle_of_a_load_starts_the_step_again_and_is_no_failure(w):
    w.add("Daily", steps=[step("One"), step("Two")], retries=0)
    w.tick(BASE + "11 01:30")
    first = w.last
    w.end("INTERRUPTED", None)
    said = w.tick(minutes=12)
    assert w.ended_sessions == [first] and len(w.started) == 2 and "interrupted, for example by a restart" in said[0] and w.run["state"] == "running"
    w.jobs.clear()                                                                              # the job list was lost, too
    w.tick(minutes=1)
    assert len(w.started) == 3
    w.end()
    w.tick(minutes=1)
    w.end()
    w.tick(minutes=1)
    assert w.run["state"] == "finished"
    w.add("Never ends", {"type": "weekly", "days": list(range(7)), "time": "05:00"})
    w.tick(BASE + "11 05:00")
    for _ in range(sc.MAX_INTERRUPTIONS + 1):                                                   # e.g. killed every time because the memory is too small
        w.end("INTERRUPTED", None)
        w.tick(minutes=1)
    assert w.run["state"] == "failed" and "interrupted 6 times" in w.run["why"]


def test_a_job_that_is_only_just_starting_is_not_taken_for_interrupted(w):
    w.add("Daily")
    w.tick(BASE + "11 01:30")
    w.jobs[w.last].update(alive=False, status="INTERRUPTED")                                    # looked at between the start of the process and its first sign of life
    sc.tick("test", w.now + 2, lambda: list(w.jobs.values()), w.launch, w.ended_sessions.append)
    assert len(w.started) == 1


def test_a_crash_right_after_the_start_never_starts_a_load_twice(w):
    """The run is on disk before its job starts."""
    w.add("Daily")
    good = w.launch

    def dies(name, cmd, track=None):
        good(name, cmd, track)
        raise KeyboardInterrupt                                                                 # the process of the tick is killed
    w.launch = dies
    with pytest.raises(KeyboardInterrupt):
        w.tick(BASE + "11 01:30")
    w.launch = good
    for _ in range(5):
        w.tick(minutes=1)
    assert len(w.started) == 1 and w.run["state"] == "running" and sc.read_book().rn["seen"]
    w.end()
    w.tick(minutes=1)
    assert w.run["state"] == "finished"


def test_one_run_that_cannot_be_handled_does_not_stop_the_others(w):
    w.add("Bad")
    w.add("Good", {"type": "weekly", "days": list(range(7)), "time": "01:31"})
    good = w.launch

    def no_process(name, cmd, track=None):
        raise OSError("cannot allocate memory")
    w.launch = no_process
    w.tick(BASE + "11 01:30")
    assert w.run["state"] == "failed" and "cannot allocate memory" in w.run["why"]
    w.launch = good
    w.tick(minutes=1)
    assert w.runs("Good")[0]["state"] == "running" and len(w.runs("Bad")) == 1
    with sc.opened() as b:
        b.runs[-1]["steps"][0]["tries"][0].pop("started")                                       # damaged by hand
    w.end()
    w.tick(minutes=1)
    assert w.runs("Good")[0]["state"] == "failed" and len(w.started) == 1


def test_a_job_stopped_by_hand_ends_the_run(w):
    w.add("Daily", steps=[step("One"), step("Two")])
    w.tick(BASE + "11 01:30")
    w.end("STOPPED", None)
    w.tick(minutes=1)
    assert w.run["state"] == "stopped" and len(w.started) == 1


def test_missed_starts_run_late_or_are_skipped_and_only_the_newest_counts(w):
    w.add("Daily", late=4)
    w.tick(BASE + "11 05:00")                                                                   # the server was off at 01:30: 3 h 30 min late
    assert w.run["state"] == "running" and w.run["due"] == at(BASE + "11 01:30")
    w.end()
    w.tick(minutes=1)
    w.tick(BASE + "15 09:00")                                                                   # off for four days
    a, b = w.runs()[-2:]
    assert (a["state"], a["why"]) == ("skipped", "SWEEP or the server was off: 3 starts were missed")
    assert (b["state"], b["due"]) == ("skipped", at(BASE + "15 01:30")) and "more than 4 h late" in b["why"] and len(w.started) == 1


def test_a_run_waits_while_another_job_writes_tables(w):
    w.jobs["VSAM_07_Loaddata_Bronze_1"] = {"name": "VSAM_07_Loaddata_Bronze_1", "alive": True, "status": "RUNNING", "command": "sweep.py vsam load-data"}
    w.jobs["CHAIN_Gold_1"] = {"name": "CHAIN_Gold_1", "alive": False, "status": "FINISHED", "command": ""}
    w.jobs["CHAIN_Gold_2"] = {"name": "CHAIN_Gold_2", "alive": True, "status": "RUNNING", "command": "python3 sweep.py chain --dry-run"}      # writes nothing
    w.jobs["VALIDATE_Gold_1"] = {"name": "VALIDATE_Gold_1", "alive": True, "status": "RUNNING", "command": "python3 sweep.py validate"}
    w.add("Daily", late=1)
    w.tick(BASE + "11 01:30")
    assert w.started == [] and w.run["why"] == "waits for the job VSAM_07_Loaddata_Bronze_1: it writes tables"
    for _ in range(9):                                                                          # 9 hours: waiting for a job is not being late
        w.tick(minutes=60)
    assert w.run["state"] == "waiting" and len(w.run["log"]) == 1
    w.jobs["VSAM_07_Loaddata_Bronze_1"]["alive"] = False
    w.tick(minutes=1)
    assert w.run["state"] == "running"


def test_two_schedules_never_run_at_the_same_time_and_start_in_the_order_of_their_time(w):
    w.add("B", {"type": "weekly", "days": list(range(7)), "time": "01:31"})
    w.add("A")
    w.add("C", {"type": "weekly", "days": list(range(7)), "time": "01:32"}, retries=1, wait=30)
    w.tick(BASE + "11 01:32")
    st = lambda: {r["name"]: r["state"] for r in w.runs()}      # noqa: E731
    assert st() == {"A": "running", "B": "waiting", "C": "waiting"} and len(w.started) == 1 and w.runs("B")[0]["why"] == "waits until “A” has finished"
    w.end()
    w.tick(minutes=1)
    assert st() == {"A": "finished", "B": "running", "C": "waiting"}                             # A ends and B begins in the same tick
    w.end("ERRORED", 1)
    w.tick(minutes=1)
    assert st()["C"] == "waiting"                                                                # B waits for its next try: nobody jumps in between


def test_the_same_schedule_does_not_start_twice(w):
    w.add("Hourly?", {"type": "weekly", "days": list(range(7)), "time": "01:30"})
    w.tick(BASE + "11 01:30")
    w.tick(BASE + "12 01:30")                                                                   # it runs for more than a day
    assert [(r["state"], r["why"]) for r in w.runs()] == [("running", ""), ("skipped", "the run before was still going")] and len(w.started) == 1


# ---------------------------------------------------------------- pause, switch off, change
def test_pause_and_switching_off(w):
    sid = w.add("Daily", steps=[step("One"), step("Two")], late=2)
    w.tick(BASE + "11 01:30")
    with sc.opened() as b:
        sc.pause(b, True, "ann", w.now)
        with pytest.raises(sc.ScheduleError, match="paused"):
            sc.run_now(b, sid, "ann", w.now)
    w.end()
    w.tick(minutes=30)
    assert len(w.started) == 1 and w.run["state"] == "running" and w.run["why"] == "all schedules are paused"      # the running job went on, the next step waits
    with sc.opened() as b:
        sc.pause(b, False, "ann", w.now)
    w.tick(minutes=600)
    assert len(w.started) == 2                                                                  # a run that has begun is never too late
    w.end()
    w.tick(minutes=1)
    with sc.opened() as b:
        sc.pause(b, True, "ann", w.now)
    w.tick(BASE + "12 01:30")
    w.tick(minutes=121)
    assert (w.run["state"], w.run["why"]) == ("skipped", "all schedules were paused: more than 2 h late")
    with sc.opened() as b:
        sc.pause(b, False, "ann", w.now)
        sc.switch(b, sid, False, "ann", w.now)
    w.tick(BASE + "14 02:00")
    n = len(w.runs())
    with sc.opened() as b:
        sc.switch(b, sid, True, "ann", w.now)                                                    # what passed while it was off is not made up for
    w.tick(minutes=1)
    assert len(w.runs()) == n


def test_changing_a_schedule_whose_run_waits_gives_the_run_the_new_steps(w):
    sid = w.add("Daily")
    w.jobs["CHAIN_Gold_1"] = {"name": "CHAIN_Gold_1", "alive": True, "status": "RUNNING", "command": ""}
    w.tick(BASE + "11 01:30")
    with sc.opened() as b:
        sc.save_schedule(b, {"id": sid, "name": "Daily new", "when": {"type": "weekly", "days": list(range(7)), "time": "01:30"}, "steps": [step("X", ("vsam", "load-data"))]}, "bob", w.now)
    w.jobs.clear()
    w.tick(minutes=1)
    s = sc.read_book().schedules[0]
    assert w.started == ["vsam load-data"] and w.run["name"] == "Daily new" and (s["by"], s["changed_by"]) == ("ann", "bob") and len(w.runs()) == 1


def test_a_schedule_that_ran_once_is_on_again_with_a_new_day(w):
    sid = w.add("Once", {"type": "once", "date": BASE + "10", "time": "13:00"})
    w.tick(BASE + "10 13:00")
    w.end()
    w.tick(minutes=1)
    with sc.opened() as b:
        with pytest.raises(sc.ScheduleError, match="is over"):
            sc.switch(b, sid, True, "ann", w.now)
        s = sc.save_schedule(b, {"id": sid, "name": "Once", "when": {"type": "once", "date": BASE + "12", "time": "13:00"}, "steps": [step("Load")]}, "ann", w.now)
        assert s["on"] and not s.get("done")
    w.tick(BASE + "12 13:00")
    assert len(w.started) == 2


def test_run_now_and_cancel(w):
    sid = w.add("Daily")
    with sc.opened() as b:
        r = sc.run_now(b, sid, "ann", w.now)
        with pytest.raises(sc.ScheduleError, match="waiting for its start already"):
            sc.run_now(b, sid, "ann", w.now)
    w.tick()
    assert w.run["by"] == "ann" and w.run["state"] == "running"
    with sc.opened() as b:
        with pytest.raises(sc.ScheduleError, match="stop the job"):
            sc.cancel(b, r["id"], "ann", w.now, alive=lambda j: True)
    w.end("ERRORED", 1)
    w.tick(minutes=1)                                                                           # it waits for its next try
    with sc.opened() as b:
        assert sc.cancel(b, r["id"], "ann", w.now, alive=lambda j: False)["state"] == "stopped"
    w.tick(minutes=60)
    assert len(w.started) == 1 and sc.attention(sc.read_book()) == 0


# ---------------------------------------------------------------- maintenance
def _maintain(w, a, z, **choice):
    with sc.opened() as b:
        sc.set_maintenance(b, {"from": at(a), "to": at(z), "note": "announced", "choice": choice}, "ann", w.now)


def test_maintenance_moves_what_would_still_run_and_what_starts_in_it(w):
    sid = w.add("Daily", steps=[step("One"), step("Two")])
    w.add("Short", {"type": "weekly", "days": list(range(7)), "time": "03:00"})
    w.tick(BASE + "11 01:30")                                                                   # one good run of 3 hours: SWEEP knows how long it takes
    for m in (90, 90):
        w.tick(minutes=m - 1)
        w.end()
        w.tick(minutes=1)
    w.end()
    w.tick(minutes=1)
    assert sc.typical(sc.read_book(), sid) == pytest.approx(3 * H, abs=200)
    _maintain(w, BASE + "12 02:00", BASE + "12 05:00")
    hit = {p["name"]: p["hit"] for p in sc.affected(sc.read_book(), at(BASE + "12 02:00"), at(BASE + "12 05:00"), w.now)}
    assert hit["Daily"] and hit["Short"]
    plan = {p["name"]: (sc.clock(p["start"], False), p["note"]) for p in sc.planned(sc.read_book(), at(BASE + "12 00:00"), at(BASE + "13 00:00"), w.now)}
    assert plan["Daily"] == ("05:00", "planned for 01:30, after the server maintenance")
    n = len(w.started)
    w.tick(BASE + "12 01:30")
    assert len(w.started) == n and "starts after the server maintenance of" in w.run["why"]
    w.tick(BASE + "12 03:00")
    assert len(w.started) == n and w.runs("Short")[-1]["why"].startswith("server maintenance until")
    w.tick(BASE + "12 05:00")
    assert len(w.started) == n + 1 and w.runs("Daily")[-1]["state"] == "running" and w.runs("Short")[-1]["state"] == "waiting"      # the older start first


def test_a_schedule_that_never_ran_is_left_to_the_person(w):
    """Nobody knows how long it takes. It starts as planned, unless a person says: after the maintenance."""
    a = w.add("New", {"type": "weekly", "days": list(range(7)), "time": "20:00"})
    hit = sc.affected(sc.read_book(), at(BASE + "11 02:00"), at(BASE + "11 05:00"), w.now)[0]
    assert (hit["name"], hit["hit"], hit["unknown"]) == ("New", True, True)
    _maintain(w, BASE + "11 02:00", BASE + "11 05:00", **{a: "after"})
    w.tick(BASE + "10 20:00")
    assert w.started == [] and "starts after the server maintenance" in w.run["why"]
    w.tick(BASE + "11 05:00")
    assert len(w.started) == 1


def test_the_server_is_off_during_the_whole_maintenance(w):
    w.add("Daily", late=1)
    _maintain(w, BASE + "11 01:00", BASE + "11 05:00")
    w.tick(BASE + "11 01:30")                                                                   # seen once, then the server is switched off
    w.tick(BASE + "11 05:50")
    assert w.run["state"] == "running"
    w.end()
    w.tick(minutes=1)
    _maintain(w, BASE + "12 01:00", BASE + "12 05:00")
    w.tick(BASE + "12 05:50")                                                                   # switched off before the start time: the same
    assert w.run["state"] == "running" and w.run["due"] == at(BASE + "12 01:30") and len(w.started) == 2


def test_a_validation_with_differences_is_not_repeated(w, tmp_path):
    w.add("Check", steps=[step("Validate gold", ("validate", "--layer", "gold")), step("Oracle", ("oracle", "validate"), if_fails="go on")], retries=3)
    w.tick(BASE + "11 01:30")
    w.end("ERRORED", 1)
    w.tick(minutes=1)
    assert w.run["state"] == "failed" and w.run["why"] == "Validate gold: differences were found, see the report in Validate & Reconcile" and len(w.started) == 1


def test_maintenance_skip_and_as_planned_and_a_run_that_is_going(w):
    a = w.add("Skip")
    b_ = w.add("Plan", {"type": "weekly", "days": list(range(7)), "time": "01:40"})
    w.add("Long", {"type": "weekly", "days": list(range(7)), "time": "00:10"}, [step("One"), step("Two")])
    w.tick(BASE + "11 00:10")
    _maintain(w, BASE + "11 01:00", BASE + "11 02:00", **{a: "skip", b_: "plan"})
    plan = {p["name"]: (sc.clock(p["start"], False), p["skip"]) for p in sc.planned(sc.read_book(), at(BASE + "11 01:00"), at(BASE + "11 03:00"), w.now)}
    assert plan == {"Skip": ("01:30", True), "Plan": ("01:40", False)}
    w.tick(BASE + "11 01:05")
    w.end()
    w.tick(minutes=1)
    assert len(w.started) == 1 and "server maintenance until" in w.run["why"]                    # step 2 does not start in the maintenance time
    w.tick(BASE + "11 01:30")
    assert w.runs("Skip")[-1]["state"] == "skipped" and "skipped for the server maintenance" in w.runs("Skip")[-1]["why"] and sc.attention(sc.read_book()) == 0
    w.tick(BASE + "11 02:00")
    assert len(w.started) == 2 and w.runs("Plan")[-1]["state"] == "waiting"


@pytest.mark.parametrize("a,z,text", [("11 05:00", "11 02:00", "after the beginning"), ("01 01:00", "01 02:00", "over"), ("11 01:00", "20 01:00", "7 days")])
def test_a_wrong_maintenance_time_is_refused(w, a, z, text):
    with pytest.raises(sc.ScheduleError, match=text):
        _maintain(w, BASE + a, BASE + z)


# ---------------------------------------------------------------- approval and "after another schedule"
DIA = ("chain", "--from", "gold", "--until", "diamond")


def test_the_step_into_diamond_waits_for_an_approval_and_blocks_nobody(w):
    w.add("Daily", steps=[step("Gold"), step("Diamond", DIA, ok=True)], late=1)
    w.add("Other", {"type": "weekly", "days": list(range(7)), "time": "03:00"})
    w.tick(BASE + "11 01:30")
    w.end()
    w.tick(minutes=60)
    r = w.runs("Daily")[0]
    assert r["state"] == "approval" and len(w.started) == 1 and sc.attention(sc.read_book()) == 1
    w.tick(BASE + "11 03:00")
    assert w.runs("Other")[0]["state"] == "running"
    with sc.opened() as b:
        sc.approve(b, r["id"], "ann", w.now)
    w.tick(minutes=1)
    assert w.runs("Daily")[0]["why"] == "waits until “Other” has finished"
    w.end()
    w.tick(minutes=1)
    assert w.started[-1] == " ".join(DIA) and w.runs("Daily")[0]["steps"][1]["ok_by"] == "ann"
    w.end()
    w.tick(minutes=1)
    assert w.runs("Daily")[0]["state"] == "finished"


def test_a_schedule_that_begins_with_an_approval_is_not_late_because_the_person_was(w):
    w.add("Diamond", steps=[step("Diamond", DIA, ok=True)], late=1)
    w.tick(BASE + "11 01:30")
    assert w.run["state"] == "approval" and w.started == []
    w.tick(BASE + "11 09:00")
    with sc.opened() as b:
        sc.approve(b, w.run["id"], "ann", w.now)
        with pytest.raises(sc.ScheduleError, match="any more"):
            sc.approve(b, w.run["id"], "ann", w.now)
    w.tick(minutes=1)
    assert w.run["state"] == "running"


def test_a_run_nobody_approved_ends_with_the_next_run_and_can_be_declined(w):
    w.add("Daily", steps=[step("Gold"), step("Diamond", DIA, ok=True)])
    w.tick(BASE + "11 01:30")
    w.end()
    w.tick(minutes=60)
    w.tick(BASE + "12 01:30")
    a, b_ = w.runs()
    assert (a["state"], a["why"]) == ("skipped", "Diamond: not approved before the next run") and b_["state"] == "running"
    w.end()
    w.tick(minutes=60)
    with sc.opened() as b:
        sc.decline(b, b_["id"], "ann", w.now)
    w.tick(minutes=1)
    assert w.run["why"] == "Diamond: not approved by ann" and not any("diamond" in x for x in w.started)


def test_a_schedule_after_another_one_starts_only_when_that_finished_well(w):
    a = w.add("Load", retries=0)
    w.add("Validate", {"type": "after", "after": a}, [step("Validate", ("validate", "--layer", "gold"))])
    w.tick(BASE + "11 01:30")
    w.end()
    w.tick(minutes=1)
    assert w.started[-1] == "validate --layer gold" and w.run["after"] == w.runs("Load")[0]["id"]
    w.end()
    w.tick(minutes=1)
    w.tick(BASE + "12 01:30")
    w.end("ERRORED", 1)
    w.tick(minutes=1)
    assert (w.run["name"], w.run["state"], w.run["why"]) == ("Validate", "skipped", "“Load” did not finish well") and len(w.started) == 3
    plan = [(p["name"], p["note"]) for p in sc.planned(sc.read_book(), at(BASE + "13 00:00"), at(BASE + "14 00:00"), w.now)]
    assert plan == [("Load", ""), ("Validate", "after “Load”")]


# ---------------------------------------------------------------- what the pages show
def test_warning_of_overlapping_schedules(w):
    w.add("Night", {"type": "once", "date": BASE + "14", "time": "22:00"})
    b = sc.read_book()
    assert sc.overlaps(b, None, [at(BASE + "14 22:10")], 600)[0]["text"].endswith("22:00. If it still runs, this schedule waits for it.")
    assert "“Night” waits for it" in sc.overlaps(b, None, [at(BASE + "14 21:00")], 2 * H)[0]["text"] and sc.overlaps(b, None, [at(BASE + "15 01:00")], 600) == []


def test_the_number_in_the_menu_counts_what_nobody_has_looked_at(w):
    w.add("Daily", retries=0)
    w.tick(BASE + "11 01:30")
    w.end("ERRORED", 1)
    w.tick(minutes=1)
    assert sc.attention(sc.read_book()) == 1
    with sc.opened() as b:
        sc.mark_seen(b)
    assert sc.attention(sc.read_book()) == 0


def test_old_runs_are_dropped_and_active_ones_stay(w, monkeypatch):
    monkeypatch.setattr(sc, "KEEP_RUNS", 3)
    w.add("Daily", retries=0)
    for d in range(11, 17):
        w.tick(BASE + f"{d} 01:30")
        w.end()
        w.tick(minutes=1)
    w.tick(BASE + "17 01:30")
    assert [r["state"] for r in w.runs()] == ["finished"] * 3 + ["running"]


# ---------------------------------------------------------------- jobs and the command line
def _job(tmp_path, monkeypatch, log, **info):
    monkeypatch.setattr(sj, "JOBS_METADATA_FILE", tmp_path / "jobs.json")
    f = tmp_path / "job.log"
    f.write_text(log)
    (tmp_path / "jobs.json").write_text(json.dumps({"J": {"pid": 0, "status": "RUNNING", "started_at": "2026-12-30T01:30:00", "log_file": str(f), "command": "python3 sweep.py chain", **info}}))
    return sj.list_jobs()[0]


def test_a_killed_job_is_interrupted_and_not_finished(tmp_path, monkeypatch):
    log = "=== [START JOB: J] PID: 1 at 2026-12-30 01:30:00 ===\n[INFO] batch 3 of about 60 loaded\n"
    j = _job(tmp_path, monkeypatch, log)
    assert (j["alive"], j["status"], j["exit_code"], j["command"]) == (False, "INTERRUPTED", None, "python3 sweep.py chain")
    assert sj.list_jobs()[0]["status"] == "INTERRUPTED"                                          # and it stays so
    assert _job(tmp_path, monkeypatch, log + "\n=== [END JOB: J] Status: FINISHED (Code: 0) Duration: 0:01:00 at 2026-12-30 01:31:00 ===\n")["status"] == "FINISHED"
    assert _job(tmp_path, monkeypatch, log + "\n=== [END JOB: J] Status: ERRORED (Code: 1) Duration: 0:01:00 at 2026-12-30 01:31:00 ===\n")["status"] == "ERRORED"
    assert _job(tmp_path, monkeypatch, log, log_file="/nowhere/x.log")["status"] == "INTERRUPTED"


def test_the_lines_for_cron_hold_all_that_cron_does_not_know(monkeypatch):
    monkeypatch.setenv("AWS_PROFILE", "sweep%prod")
    monkeypatch.setattr(sc, "IS_WINDOWS", False)
    tick, ui = [line for _t, line in sc.setup_lines(["--port", "9090"])]
    assert tick.startswith(f"* * * * * cd {BASE_DIR} && PATH=") and "sweep.py schedule tick" in tick and "AWS_PROFILE='sweep\\%prod'" in tick.replace("AWS_PROFILE=sweep\\%prod", "AWS_PROFILE='sweep\\%prod'")
    assert ui.startswith("@reboot cd ") and "sweep_ui.py --bg --port 9090" in ui and len(tick) < 900


def test_the_schedule_command_lists_switches_and_approves(w, capsys, monkeypatch):
    import argparse
    go = lambda what, **kw: sc.command(argparse.Namespace(schedule_cmd=what, **{"name": None, "limit": 30, **kw}))      # noqa: E731
    w.add("Daily", steps=[step("Diamond", DIA, ok=True)])
    assert go(None) == 0 and "[on] Daily   every day, 01:30   next: " in capsys.readouterr().out
    assert go("off", name="daily") == 0 and not sc.read_book().schedules[0]["on"]
    assert go("run", name="nobody") == 2 and "there is no schedule" in capsys.readouterr().err
    monkeypatch.setattr(sc.sweep_jobs, "list_jobs", lambda: [])
    monkeypatch.setattr(sc, "_quiet_launch", w.launch)
    assert go("run", name="Daily") == 0 and w.run["state"] == "approval"
    monkeypatch.setattr("builtins.input", lambda _t: "yes")
    assert go("approve", name="Daily") == 2 and w.run["state"] == "approval"
    monkeypatch.setattr("builtins.input", lambda _t: "CONFIRM PROMOTE")
    assert go("approve", name="Daily") == 0 and w.started == [" ".join(DIA)]
    assert go("pause") == 0 and go("list") == 0 and "PAUSED by" in capsys.readouterr().out
    assert go("resume") == 0 and go("history") == 0 and "Daily" in capsys.readouterr().out


def test_sweep_py_knows_the_command():
    r = subprocess.run([sys.executable, "sweep.py", "schedule", "--help"], cwd=BASE_DIR, capture_output=True, text=True)
    assert r.returncode == 0 and "tick" in r.stdout and "approve" in r.stdout
