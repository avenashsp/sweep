"""
sweep_upgrade.py - takes over the local files of older versions (8.40): the folder app/ is now settings/, the layer app is now diamond.

sweep_common runs it once at import, before the settings file is read, so the first command after an update does it. Nothing is ever overwritten: when the
new name exists too, both files stay and `python3 sweep.py check` names them. The databases are changed by `python3 sweep.py migrate --all-layers`.
"""
import os
import shutil
from pathlib import Path

from engine.core.sweep_platform import file_lock, pid_alive

OLD_DIR, NEW_DIR = "app", "settings"
OLD_LAYER, NEW_LAYER = "app", "diamond"
IN_GIT = ("README.md", "sweep_settings.env.sample")                  # these come with the code, an old copy is not a file of the user
OUTPUTS = ("track_oracle/outputs/pre_load", "track_oracle/outputs/post_load", "track_oracle/outputs/ddl_fragments",
           "track_vsam/outputs/gen_ddl", "track_vsam/outputs/ddl_fragments")
MERGED = ("logs/ui_audit.jsonl", "logs/sweep_ui.out")                # the UI joins the old and the new file when it starts


def _old_files(base):
    """[(old, new)] of the files in app/."""
    old = base / OLD_DIR
    if not old.is_dir():
        return []
    files = sorted(Path(d) / n for d, _dirs, names in os.walk(old) for n in names)
    given = os.environ.get("SWEEP_SETTINGS_FILE")                    # a path the user chose stays valid
    return [(p, base / NEW_DIR / p.relative_to(old)) for p in files
            if p.relative_to(old).as_posix() not in IN_GIT and not (given and os.path.abspath(given) == str(p))]


def _old_layer_names(base):
    """[(old, new)] of the table lists and the generated DDL folders of the layer app. A file such as app_1_tables.additions.csv belongs to an extra layer."""
    out = [(p, p.with_name(NEW_LAYER + p.name[len(OLD_LAYER):])) for kind in ("tables", "objects") for p in sorted((base / "layers").glob(f"{OLD_LAYER}_{kind}.*"))]
    return out + [(base / d / OLD_LAYER, base / d / NEW_LAYER) for d in OUTPUTS if (base / d / OLD_LAYER).is_dir()]


def running_ui(base):
    """PID of a web UI of the old version that still works with app/, or None."""
    try:
        pid = int((Path(base) / OLD_DIR / "logs" / "sweep_ui.pid").read_text().strip())
        if not pid_alive(pid):
            return None
    except (OSError, ValueError):
        return None
    try:
        return pid if b"sweep_ui" in Path(f"/proc/{pid}/cmdline").read_bytes() else None
    except OSError:
        return pid


def _move(pairs, rel):
    moved, left = [], []
    for old, new in pairs:
        try:
            if os.path.lexists(new):
                left.append(f"{rel(old)} was not moved: {rel(new)} exists too; compare them and delete the one you do not need")
                continue
            new.parent.mkdir(parents=True, exist_ok=True)
            shutil.move(str(old), str(new))
            moved.append((rel(old), rel(new)))
        except FileNotFoundError:                                    # another process was faster
            continue
        except OSError as e:
            left.append(f"{rel(old)} could not be moved to {rel(new)}: {e.strerror or e}")
    return moved, left


def take_over(base):
    """Moves the old files. Returns ([(old, new)], [text about a file that stays]); both are empty when there is nothing to do."""
    base = Path(base)
    if not _old_files(base) and not _old_layer_names(base):
        return [], []

    def rel(p):
        return p.relative_to(base).as_posix()
    pid = running_ui(base)
    try:
        with file_lock(base / NEW_DIR / "move", timeout=60):         # several steps can start at the same time
            files = [(o, n) for o, n in _old_files(base) if not (rel(o)[len(OLD_DIR) + 1:] in MERGED and n.exists())]
            if pid:
                moved, left = [], ([f"{OLD_DIR}/ was not moved to {NEW_DIR}/: the web UI of the previous version is still running (pid {pid}); stop it first: "
                                    "python3 sweep_ui.py --stop"] if files else [])
            else:
                if any(n.parent == base / NEW_DIR for _, n in files):       # the folder was private: keep it so
                    (base / NEW_DIR).chmod((base / OLD_DIR).stat().st_mode & 0o777)
                moved, left = _move([f for f in files if f[0].name != "sweep_ui.pid"], rel)
                _tidy(base / OLD_DIR)
            more = _move(_old_layer_names(base), rel)
    except (OSError, TimeoutError) as e:
        return [], [f"the files of the previous version could not be moved: {e}"]
    try:
        (base / NEW_DIR / "move.lock").unlink()
    except OSError:
        pass
    return moved + more[0], left + more[1]


def _tidy(old):
    """Removes what is empty now, and the PID file of a UI that does not run any more."""
    (old / "logs" / "sweep_ui.pid").unlink(missing_ok=True)
    for d in (old / "logs", old):
        try:
            d.rmdir()
        except OSError:                                              # not there or not empty
            pass


def report(moved):
    """The lines to print after files were moved."""
    folder = [m for m in moved if m[0].startswith(OLD_DIR + "/")]
    out = [f"Moved {len(folder)} file(s) from {OLD_DIR}/ to {NEW_DIR}/"] if folder else []
    return out + [f"Renamed {o} to {n}" for o, n in moved if (o, n) not in folder]
