#!/usr/bin/python3
"""The one program pastore's key may run on a second host (R37): start, status, stop, fetch or clean one run of a CPU job, kept there as a transient user service in pastorejobs.slice. A stop or a clean ends a run id for good: a start that comes after it starts nothing.

Depends on: the Python 3.12 standard library, `systemd-run` and `systemctl` of the user's own systemd, and `uv` when the code sent has a `uv.lock`. It reads its one command from SSH_ORIGINAL_COMMAND and hands no word of it to a shell. Install steps: deploy/SECOND_HOST_JOBS.md.
"""

import fcntl
import json
import os
import re
import shlex
import shutil
import signal
import subprocess
import sys
import tarfile
import time
from collections.abc import Iterator
from contextlib import contextmanager, suppress
from dataclasses import dataclass
from pathlib import Path
from typing import BinaryIO, TextIO

VERBS = ("start", "status", "stop", "fetch", "clean")
RUN_ID = re.compile(r"[0-9]{8}T[0-9]{6}-[0-9]{1,3}")
ENV_NAME = re.compile(r"[A-Z_][A-Z0-9_]*")
SLICE = "pastorejobs.slice"
JOB_MEMBER = ".pastore-job.json"
MARGIN_S = 120
STOP_WAIT_S = 10
# How long the mark of an ended run id is kept: longer than a start of that id can still be on its way.
ENDED_KEEP_S = 7 * 24 * 3600
REFUSED, NOT_WHOLE, NO_RUN, NOT_STARTED, NO_LIMITS, NOT_STOPPED = 64, 65, 66, 69, 70, 75
CGROUP = Path("/sys/fs/cgroup")
MEMINFO = Path("/proc/meminfo")
RUNNING = ("active", "activating", "deactivating", "reloading")
# Runs first, inside the job's limits: go to the job's folder, take its environment from its file, drop the way to
# the user's systemd (as on the workstation, R36), install the locked dependencies out of uv's cache, then become
# the job. Folder and environment are the job's alone: what systemd runs at the end has neither.
PRELUDE = (
    'src=$1; cd "$2" || exit 1; . "$3"; shift 3; unset XDG_RUNTIME_DIR DBUS_SESSION_BUS_ADDRESS; '
    'if [ -f "$src/uv.lock" ]; then (cd "$src" && uv sync --frozen) >&2 || exit 125; fi; '
    'exec "$@"'
)
# What systemd runs as the service ends, `$1` being the run's folder. ExecStop: a stop that finds the job's own process
# still there notes why (`success` unless a limit asked for it). ExecStopPost: how the service ended, written once
# nothing of it is left running.
ON_STOP = '[ -z "$MAINPID" ] || echo "$SERVICE_RESULT" > "$1/cut"'
ON_END = (
    'echo "$SERVICE_RESULT $EXIT_CODE $EXIT_STATUS" > "$1/end.part" && mv "$1/end.part" "$1/end"'
)


class Refused(Exception):
    """The command is not one of the five verbs with a run id."""


def parse(command: str) -> tuple[str, str]:
    """The verb and the run id of one command; `status` alone asks about every run. Anything else is refused."""
    words = command.split(" ")
    if words == ["status"]:
        return "status", ""
    if len(words) == 2 and words[0] in VERBS and RUN_ID.fullmatch(words[1]):
        return words[0], words[1]
    raise Refused(command)


def _base() -> Path:
    return Path.home() / ".local" / "share" / "pastore-jobs"


def _folder(run_id: str) -> Path:
    return _base() / "runs" / run_id


def _unit(run_id: str) -> str:
    return f"pastore-job-{run_id}.service"


def _systemctl(*words: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        ["systemctl", "--user", *words], capture_output=True, text=True, check=False
    )


@contextmanager
def _locked() -> Iterator[None]:
    """One at a time: a start, from its look at the run id until systemd-run has returned, and a stop or a clean marking the id ended. Never held while a stream is read, so a stop does not wait for a sender."""
    _base().mkdir(parents=True, exist_ok=True)
    with (_base() / "lock").open("w") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        yield


def _ended(run_id: str) -> Path:
    """The mark a stop or a clean leaves for a run id, folder or none: a start that comes after it starts nothing."""
    return _base() / "ended" / run_id


def _end(run_id: str) -> None:
    """Mark the run id ended, under the lock, so that a start is either done before or starts nothing after."""
    with _locked():
        _ended(run_id).parent.mkdir(exist_ok=True)
        _ended(run_id).touch()
        if _folder(run_id).is_dir():
            (_folder(run_id) / "stopped").touch()


def _halt(run_id: str) -> None:
    """Mark the run id ended, then stop its service, which a mark that could not be written (a full disk) does not prevent."""
    try:
        _end(run_id)
    finally:
        _systemctl("stop", _unit(run_id))


def _forget_old_marks() -> None:
    """Delete the marks older than ENDED_KEEP_S, so that they do not pile up."""
    for mark in (_base() / "ended").glob("*"):
        try:
            if time.time() - mark.stat().st_mtime > ENDED_KEEP_S:
                mark.unlink()
        except OSError:
            continue  # another clean deleted it first


def _own(path: Path) -> None:
    """Let this user read a file, or read and change a folder, that a job's own modes forbid; a link is left alone."""
    with suppress(OSError):
        mode, need = path.lstat().st_mode, 0o700 if path.is_dir() else 0o400
        if not path.is_symlink() and mode & need != need:
            path.chmod(mode & 0o7777 | need)


def _open_up(folder: Path) -> None:
    """Undo, in all of a folder, what a job's own modes forbid this user; top down, as a closed folder cannot be listed."""
    _own(folder)
    for top, folders, files in os.walk(folder):
        for name in folders + files:
            _own(Path(top, name))


def _delete(folder: Path) -> None:
    """Delete a folder a job may have left read-only parts in; what cannot be deleted stays."""
    _open_up(folder)
    shutil.rmtree(folder, ignore_errors=True)


def limits_hold() -> bool:
    """Whether the user's systemd here can limit CPU and memory at all: without the controller it drops the limit and says nothing."""
    uid = os.getuid()
    manager = CGROUP / "user.slice" / f"user-{uid}.slice" / f"user@{uid}.service"
    try:
        have = (manager / "cgroup.controllers").read_text().split()
    except OSError:
        return False
    return {"cpu", "memory"} <= set(have)


def _shown(unit: str, properties: str) -> dict[str, str]:
    """What systemd shows of a unit; nothing when it cannot be asked."""
    shown = _systemctl("show", unit, "-p", properties)
    if shown.returncode != 0:
        return {}
    return dict(line.split("=", 1) for line in shown.stdout.splitlines() if "=" in line)


def slice_holds() -> bool:
    """Whether the slice of all jobs is the installed one, loaded from its file with a CPU and a memory limit: for a slice it has no file for, systemd makes one with no limit and says nothing."""
    seen = _shown(SLICE, "LoadState,FragmentPath,MemoryMax,CPUQuotaPerSecUSec")
    loaded = seen.get("LoadState") == "loaded" and bool(seen.get("FragmentPath"))
    capped = seen.get("CPUQuotaPerSecUSec", "") not in ("", "infinity")
    return loaded and capped and seen.get("MemoryMax", "").isdecimal()


def _state(run_id: str) -> str:
    """systemd's ActiveState for the run's service; empty when it cannot be asked."""
    return _shown(_unit(run_id), "ActiveState").get("ActiveState", "")


def _going(state: str) -> bool:
    """Whether the run's service may still be going: systemd says so, or could not be asked."""
    return not state or state in RUNNING


def _how_it_ended(folder: Path) -> str:
    """The run's line from what systemd wrote as its service ended; empty while there is nothing. A service something else stopped (a shutdown of this host) did not end by itself, whatever code the job gave: it is lost."""
    try:
        result, how, status = (folder / "end").read_text().split()
        cut = (folder / "cut").read_text().strip() if (folder / "cut").exists() else None
    except (OSError, ValueError):
        return ""
    if cut is not None and cut not in ("timeout", "oom-kill"):  # an empty one is from a full disk
        return "state=lost"
    if how != "exited":  # a signal, by its name
        return f"state=exited code={128 + getattr(signal, f'SIG{status}', 0)} result={result}"
    if result == "timeout" and cut is None:
        result = "success"  # the job had ended: only what it left running had to be killed
    return f"state=exited code={status} result={result}"


def describe(run_id: str) -> str:
    """One line on a run: none, starting, running, stopped (and its service ended), exited with its code and systemd's result, lost (its service is gone and wrote no end, or something else stopped it, as a reboot does) or unknown."""
    folder = _folder(run_id)
    if not folder.is_dir():
        return "state=none"
    stopped = (folder / "stopped").exists()
    if not (folder / "started").exists():
        return "state=stopped" if stopped else "state=starting"
    state = _state(run_id)  # read first: a service seen ended has written how
    if stopped and not _going(state):
        return "state=stopped"
    if ended := _how_it_ended(folder):
        return ended
    if state in RUNNING:
        return "state=running"
    return "state=lost" if state in ("inactive", "failed") else "state=unknown"


@dataclass(frozen=True)
class Job:
    """What pastore sends with the code: the command, its environment, its folder inside the code, its limits."""

    argv: list[str]
    env: dict[str, str]
    cwd: str
    cpus: int
    mem_bytes: int
    timeout_s: int


def _strings(items: object) -> bool:
    return isinstance(items, list) and all(isinstance(item, str) for item in items)


def _checked(raw: object, src: Path) -> Job:
    """The job description, or ValueError: an argv, an env, a folder inside the code, and whole positive limits."""
    if not isinstance(raw, dict) or set(raw) != set(Job.__annotations__):
        raise ValueError("the job description is not what pastore sends")
    env = raw["env"]
    named = isinstance(env, dict) and _strings([*env, *env.values()])
    limits = [raw["cpus"], raw["mem_bytes"], raw["timeout_s"]]
    if not (
        _strings(raw["argv"])
        and raw["argv"]
        and named
        and all(ENV_NAME.fullmatch(name) for name in env)
        and isinstance(raw["cwd"], str)
        and all(type(limit) is int and limit > 0 for limit in limits)
    ):
        raise ValueError("the job description is not what pastore sends")
    job = Job(**raw)
    inside = (src / job.cwd).resolve()
    if not inside.is_relative_to(src.resolve()) or not inside.is_dir():
        raise ValueError(f"the job's folder {job.cwd!r} is not in the code sent")
    return job


def _unpack(source: BinaryIO, into: Path) -> Job:
    """Unpack the code, nothing of it outside `into`, and take the job description: the last member of the stream and a regular file, so a stream cut short has none and the code sent cannot bring its own."""
    last = None
    with tarfile.open(fileobj=source, mode="r|") as bundle:
        for member in bundle:
            if last is not None and last.name == JOB_MEMBER:
                raise ValueError("the job description is not the last thing sent")
            bundle.extract(member, into, filter="data")
            last = member
    if last is None or last.name != JOB_MEMBER or not last.isreg():
        raise ValueError("the stream does not end with the job description")
    described = into / JOB_MEMBER
    raw = json.loads(described.read_text(encoding="utf-8"))
    described.unlink()
    return _checked(raw, into)


def _hook(script: str, folder: Path) -> str:
    """A command line for a service property: sh runs `script` with the run's folder as `$1`. The `:` has systemd leave each `$` to sh; a `$$` would not do, as systemd doubles it again in the unit file it reads at a `daemon-reload`."""
    quoted = [
        '"' + word.replace("\\", "\\\\").replace('"', '\\"') + '"' for word in (script, str(folder))
    ]
    return f":/bin/sh -c {quoted[0]} sh {quoted[1]}"


def write_env(folder: Path, job: Job) -> None:
    """Leave the job's environment in a file only this user can read: as words of the command, its values would be in the journal and in the list of processes."""
    env = {**job.env, "PASTORE_RUN_DIR": str(folder / "out"), "CUDA_VISIBLE_DEVICES": ""}
    lines = "".join(f"export {name}={shlex.quote(value)}\n" for name, value in env.items())
    with open(
        os.open(folder / "env", os.O_WRONLY | os.O_CREAT, 0o600), "w", encoding="utf-8"
    ) as kept:
        kept.write(lines)


def unit_argv(run_id: str, folder: Path, job: Job) -> list[str]:
    """The transient user service of one run: in the slice, under its own CPU and memory limits with no swap, at the lowest CPU priority, ended by systemd past its time limit. Once the job's own process ends, systemd kills what it left running and then writes how it ended into the run's folder. The job's words reach it as they were sent, `$` included."""
    src = folder / "src"
    properties = [
        f"CPUQuota={job.cpus * 100}%",
        f"MemoryMax={job.mem_bytes}",
        "MemorySwapMax=0",
        "Nice=19",
        "CPUSchedulingPolicy=idle",
        "OOMPolicy=stop",
        f"RuntimeMaxSec={job.timeout_s + MARGIN_S}",
        f"TimeoutStopSec={STOP_WAIT_S}",
        f"StandardOutput=file:{folder / 'stdout.log'}",
        f"StandardError=file:{folder / 'stderr.log'}",
        f"ExecStop={_hook(ON_STOP, folder)}",
        f"ExecStopPost={_hook(ON_END, folder)}",
    ]
    return [
        "systemd-run",
        "--user",
        "--quiet",
        f"--unit={_unit(run_id)}",
        f"--description=pastore job {run_id}",
        f"--slice={SLICE}",
        "--expand-environment=no",
        f"--working-directory={folder}",
        *(word for item in properties for word in ("-p", item)),
        f"--setenv=PATH={Path.home()}/.local/bin:/usr/local/bin:/usr/bin:/bin",
        "--",
        "/bin/sh",
        "-c",
        PRELUDE,
        "sh",
        str(src),
        str(src / job.cwd),
        str(folder / "env"),
        *job.argv,
    ]


def start(run_id: str, source: BinaryIO, out: TextIO) -> int:
    """Start the run once: a start with an id that was started, stopped or cleaned before does nothing and reports the run there is."""
    folder = _folder(run_id)
    if (folder / "started").exists() or _ended(run_id).exists():
        print(describe(run_id), file=out)
        return 0
    if not limits_hold():
        print("refused: the user's systemd here cannot limit CPU and memory", file=sys.stderr)
        return NO_LIMITS
    incoming = _base() / "incoming" / f"{run_id}.{os.getpid()}"
    shutil.rmtree(incoming, ignore_errors=True)
    incoming.mkdir(parents=True)
    try:
        job = _unpack(source, incoming)
    except (tarfile.TarError, ValueError) as exc:
        shutil.rmtree(incoming, ignore_errors=True)
        print(f"refused: the code did not arrive whole: {exc}", file=sys.stderr)
        return NOT_WHOLE
    except OSError as exc:  # a full disk here, say: not about what was sent
        shutil.rmtree(incoming, ignore_errors=True)
        print(f"refused: the code could not be written here: {exc}", file=sys.stderr)
        return NOT_STARTED
    with _locked():
        if (folder / "started").exists() or _ended(run_id).exists():
            shutil.rmtree(incoming, ignore_errors=True)
        elif not slice_holds():
            shutil.rmtree(incoming, ignore_errors=True)
            print(
                f"refused: {SLICE} is not installed here with a CPU and a memory limit",
                file=sys.stderr,
            )
            return NO_LIMITS
        else:
            _delete(folder)  # what a start that died half way left
            (folder / "out").mkdir(parents=True)
            incoming.rename(folder / "src")
            write_env(folder, job)
            (folder / "started").touch()
            ran = subprocess.run(
                unit_argv(run_id, folder, job), capture_output=True, text=True, check=False
            )
            if ran.returncode != 0:
                # The service may have started all the same: the folder goes only once it is known not to run.
                _systemctl("stop", _unit(run_id))
                if not _going(_state(run_id)):
                    _systemctl("reset-failed", _unit(run_id))
                    _delete(folder)
                print(f"refused: systemd-run: {ran.stderr.strip()}", file=sys.stderr)
                return NOT_STARTED
    print(describe(run_id), file=out)
    return 0


def _answer(run_id: str, out: TextIO) -> int:
    """The run's line after a stop or a clean; NOT_STOPPED while its service is still going."""
    print(describe(run_id), file=out)
    if _going(_state(run_id)):
        print("not stopped: the run's service is still active", file=sys.stderr)
        return NOT_STOPPED
    return 0


def stop(run_id: str, out: TextIO) -> int:
    """Mark the run stopped and its id ended, and stop its service (SIGTERM, then SIGKILL after STOP_WAIT_S); non-zero while the service is still going."""
    _halt(run_id)
    return _answer(run_id, out)


def fetch(run_id: str, sink: BinaryIO) -> int:
    """Write the run's `out` folder and its two logs as one tar stream."""
    folder = _folder(run_id)
    if not (folder / "out").is_dir():
        print("refused: no such run", file=sys.stderr)
        return NO_RUN
    _open_up(folder / "out")
    with tarfile.open(fileobj=sink, mode="w|") as bundle:
        bundle.add(folder / "out", arcname="out")
        for name in ("stdout.log", "stderr.log"):
            if (folder / name).is_file():
                bundle.add(folder / name, arcname=f"job-{name}")
    return 0


def clean(run_id: str, out: TextIO) -> int:
    """Mark the run id ended, stop its service if it still runs, drop what systemd keeps of it and delete its folder; a run whose service cannot be stopped keeps its folder, so it stays in the listing."""
    folder = _folder(run_id)
    _halt(run_id)
    if _going(_state(run_id)):
        # Nothing was deleted, whatever a second look at the service says.
        return _answer(run_id, out) or NOT_STOPPED
    _systemctl("reset-failed", _unit(run_id))
    _delete(folder)
    for stale in (_base() / "incoming").glob(f"{run_id}.*"):
        shutil.rmtree(stale, ignore_errors=True)
    _forget_old_marks()
    print(describe(run_id), file=out)
    return 1 if folder.exists() else 0


def listing(out: TextIO) -> int:
    """The memory available here in bytes (0 when it cannot be read), then one line per run there is, a start still being received included (`state=none` until it has its folder), so that a clean of it marks its id ended."""
    try:
        fields = dict(line.split(":", 1) for line in MEMINFO.read_text().splitlines())
        available = int(fields["MemAvailable"].split()[0]) * 1024
    except (OSError, KeyError, ValueError, IndexError):
        available = 0
    print(f"mem_available={available}", file=out)
    names = {p.name for p in (_base() / "runs").glob("*")}
    names |= {p.name.partition(".")[0] for p in (_base() / "incoming").glob("*")}
    for name in sorted(name for name in names if RUN_ID.fullmatch(name)):
        print(name, describe(name), file=out)
    return 0


def main() -> int:
    """Carry out the one command the calling key asked for, or refuse it and touch nothing."""
    os.environ.setdefault("XDG_RUNTIME_DIR", f"/run/user/{os.getuid()}")
    try:
        verb, run_id = parse(os.environ.get("SSH_ORIGINAL_COMMAND", ""))
    except Refused:
        print("refused: start, status, stop, fetch or clean, then one run id", file=sys.stderr)
        return REFUSED
    if verb == "start":
        return start(run_id, sys.stdin.buffer, sys.stdout)
    if verb == "fetch":
        return fetch(run_id, sys.stdout.buffer)
    if verb == "stop":
        return stop(run_id, sys.stdout)
    if verb == "clean":
        return clean(run_id, sys.stdout)
    if run_id:
        print(describe(run_id), file=sys.stdout)
        return 0
    return listing(sys.stdout)


if __name__ == "__main__":
    sys.exit(main())
