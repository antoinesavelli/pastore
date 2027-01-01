"""The local stand-in for one CPU job on a second host (R37): it sends one commit's files, starts the run there, asks until it ended, brings the result back and deletes the copy; stopped, it stops the run there.

Depends on: pastore.remote (the calls), pastore.runner (RunDir, RunHandle, scope_argv), pastore.spec; `git archive` for the files. The dispatcher starts it with `start_carrier`, as `python -m pastore.carrier <run folder>` in the run's own scope.
"""

import io
import json
import os
import signal
import subprocess
import sys
import tarfile
import time
from collections.abc import Callable, Mapping, Sequence
from pathlib import Path
from types import FrameType
from typing import BinaryIO

from pastore.remote import LINK_DOWN, TRANSFER_TIMEOUT_S, Call, link, state_of
from pastore.runner import PopenLike, RunDir, RunHandle, scope_argv
from pastore.spec import BASE_ENV_KEYS, Needs, TaskSpec

JOB_FILE = "job.json"
END_FILE = "remote-end"
JOB_MEMBER = ".pastore-job.json"
FETCHED = ("job-stdout.log", "job-stderr.log")
# The words in END_FILE that say the host, not the job, ended the run: it could not be reached (or a stop did not
# stop the run there, or this machine could not pack the code or keep the result), the run was gone, or the host could
# not start it. After one of them the run may still be there.
HOST_LOST = ("unreachable", "lost", "host-refused")
# The one answer to a start that is about what was sent, not about the host: the code or the job description.
NOT_WHOLE = 65
START_TRIES = 6
RETRY_S = 10.0
POLL_S = 10.0
# The longest a carrier can take from its own start to a start that got through: the packing, then every try.
START_WINDOW_S = TRANSFER_TIMEOUT_S + START_TRIES * (TRANSFER_TIMEOUT_S + RETRY_S)
Pack = Callable[[Mapping[str, object], BinaryIO], None]


class Stopped(Exception):
    """The carrier was told to stop (SIGTERM from its scope)."""


def start_carrier(
    spec: TaskSpec,
    run_dir: RunDir,
    run_id: str,
    alias: str,
    commit: str,
    base_env: Mapping[str, str],
    *,
    popen: Callable[..., PopenLike] = subprocess.Popen,
    wrap: Callable[[str, Sequence[str], int, Needs | None], list[str]] = scope_argv,
) -> RunHandle:
    """Write the run's job file and start its carrier in the run's scope, logs beside out/; the job's own limits are set where it runs."""
    if spec.needs is None:
        raise ValueError(f"{spec.ref} is not a CPU job")
    job = {
        "argv": list(spec.argv),
        "env": dict(spec.env),
        "cwd": os.path.relpath(spec.cwd, spec.root),
        "cpus": spec.needs.cpus,
        "mem_bytes": spec.needs.mem_bytes,
        "timeout_s": spec.timeout_s,
    }
    sent = {"alias": alias, "run_id": run_id, "root": str(spec.root), "commit": commit, "job": job}
    (run_dir.root / JOB_FILE).write_text(json.dumps(sent), encoding="utf-8")
    argv = [sys.executable, "-m", "pastore.carrier", str(run_dir.root)]
    with run_dir.stdout.open("wb") as out_log, run_dir.stderr.open("wb") as err_log:
        proc = popen(
            wrap(run_id, argv, spec.timeout_s, None),
            cwd=Path(__file__).resolve().parent.parent,
            env={key: base_env[key] for key in BASE_ENV_KEYS if key in base_env},
            stdout=out_log,
            stderr=err_log,
            stdin=subprocess.DEVNULL,
            start_new_session=True,
        )
    return RunHandle(proc, run_id)


def end_word(run_root: Path) -> str:
    """What the carrier wrote of how the run ended on the other host (systemd's result, `stopped`, `refused`, or a HOST_LOST word); empty when it wrote nothing."""
    try:
        return (run_root / END_FILE).read_text(encoding="utf-8").strip()
    except OSError:
        return ""


def pack_commit(sent: Mapping[str, object], tar: BinaryIO) -> None:
    """Fill `tar` with the committed files of the one commit and, last, the job description: never the working folder, so uncommitted and ignored files stay behind. A commit that holds the description's name is not sent (ValueError): a stream cut after it would start the job as the commit describes it."""
    argv = ["git", "-C", str(sent["root"]), "archive", "--format=tar", str(sent["commit"])]
    subprocess.run(argv, stdout=tar, check=True, timeout=TRANSFER_TIMEOUT_S)
    body = json.dumps(sent["job"]).encode("utf-8")
    member = tarfile.TarInfo(JOB_MEMBER)
    member.size = len(body)
    tar.seek(0)
    with tarfile.open(fileobj=tar, mode="r:") as committed:
        if any(name.split("/")[0] == JOB_MEMBER for name in committed.getnames()):
            raise ValueError(f"the commit holds {JOB_MEMBER}, the name of the job description")
    tar.seek(0)
    with tarfile.open(fileobj=tar, mode="a") as bundle:
        bundle.addfile(member, io.BytesIO(body))
    tar.flush()


def _start(
    folder: Path,
    sent: Mapping[str, object],
    call: Call,
    sleep: Callable[[float], None],
    pack: Pack,
) -> tuple[int, str] | None:
    """Send the code and start the run, again after a call that did not get through (a second start with the same id starts nothing); None when none of START_TRIES did."""
    code = folder / "code.tar"
    try:
        with code.open("w+b") as tar:
            pack(sent, tar)
            for attempt in range(START_TRIES):
                if attempt:
                    sleep(RETRY_S)
                tar.seek(0)
                answer = call(["start", str(sent["run_id"])], tar, None)
                if answer[0] not in LINK_DOWN:
                    return answer
    finally:
        code.unlink(missing_ok=True)
    return None


def _is_result(member: tarfile.TarInfo) -> bool:
    """Whether a fetched member may be written: a folder or a regular file in `out/`, with no step up in its path, or one of the job's two logs."""
    top, *rest = member.name.split("/")
    inside = (
        top == "out" and ".." not in rest and (member.isdir() or (bool(rest) and member.isreg()))
    )
    return inside or (member.isreg() and member.name in FETCHED)


def _fetch(folder: Path, run_id: str, call: Call, sleep: Callable[[float], None]) -> None:
    """Bring `out/` and the job's two logs into the run folder, asking again until a call got through; only a stream that arrived whole is unpacked, and of it only folders and regular files, so neither a link sent first nor a path that climbs out of `out/` reaches another file of the run folder."""
    bundle_path = folder / "result.tar"
    try:
        while True:
            with bundle_path.open("w+b") as tar:
                code, _ = call(["fetch", run_id], None, tar)
                if code == 0:
                    tar.seek(0)
                    with tarfile.open(fileobj=tar) as bundle:
                        wanted = [m for m in bundle.getmembers() if _is_result(m)]
                        bundle.extractall(folder, members=wanted, filter="data")
                    return
            if code not in LINK_DOWN:
                raise RuntimeError(f"the result could not be fetched: exit {code}")
            sleep(RETRY_S)
    finally:
        bundle_path.unlink(missing_ok=True)


def _run(
    folder: Path,
    sent: Mapping[str, object],
    call: Call,
    sleep: Callable[[float], None],
    pack: Pack,
) -> tuple[str, int]:
    """One run from the sending of its code to the deleting of its copy: the word for END_FILE and the exit code."""
    run_id = str(sent["run_id"])
    answer = _start(folder, sent, call, sleep, pack)
    if answer is None:
        return "unreachable", 1
    if answer[0] != 0:
        print(f"pastore: the other host refused the start (exit {answer[0]})", file=sys.stderr)
        # Any other refusal is the host's: no limits or no slice there, a systemd that would not start, a script that broke.
        return ("refused", 127) if answer[0] == NOT_WHOLE else ("host-refused", 1)
    seen = state_of(answer[1])
    while seen.get("state") in ("running", "starting", "unknown"):
        sleep(POLL_S)
        code, text = call(["status", run_id], None, None)
        seen = state_of(text) if code == 0 else seen
    if seen.get("state") != "exited" or not seen.get("code", "").isdecimal():
        print(f"pastore: the run is gone from the other host: {seen}", file=sys.stderr)
        call(["clean", run_id], None, None)
        return "lost", 1
    try:
        _fetch(folder, run_id, call, sleep)
    except (RuntimeError, tarfile.TarError) as exc:
        # The job ended, but its result did not come back: that is the host's, and the job runs again.
        print(f"pastore: {exc}", file=sys.stderr)
        call(["clean", run_id], None, None)
        return "host-refused", 1
    call(["clean", run_id], None, None)
    result, code = seen.get("result", ""), int(seen["code"])
    # An exit 0 that systemd does not call a success (the time limit, a signal, a memory kill) is not one.
    return result, code if code or result == "success" else 1


def carry(
    folder: Path,
    call: Call | None = None,
    sleep: Callable[[float], None] = time.sleep,
    pack: Pack = pack_commit,
) -> int:
    """Carry the run whose job file is in `folder` and leave how it ended in END_FILE; the job's exit code, or 143 when stopped, having stopped the run there."""
    sent = json.loads((folder / JOB_FILE).read_text(encoding="utf-8"))
    call = call or link(sent["alias"])
    try:
        word, code = _run(folder, sent, call, sleep, pack)
    except Stopped:
        # A stop that does not get through, or that the host answers with "still active", leaves the run to its
        # own time limit there, and to the dispatcher's next look.
        stopped = call(["stop", sent["run_id"]], None, None)[0] == 0
        if stopped:
            call(["clean", sent["run_id"]], None, None)
        word, code = "stopped" if stopped else "unreachable", 143
    except (OSError, subprocess.SubprocessError) as exc:
        # A failure of this machine (a full disk, say) while the code was packed or the result written is not the
        # job's. Nothing is cleaned: the run may be there, which the dispatcher's next look settles.
        print(f"pastore: {exc}", file=sys.stderr)
        word, code = "unreachable", 1
    (folder / END_FILE).write_text(word, encoding="utf-8")
    return code


def main(argv: Sequence[str]) -> int:
    """`python -m pastore.carrier <run folder>`; a SIGTERM becomes Stopped, and a second one is ignored so that the stop there can finish."""

    def on_term(_signum: int, _frame: FrameType | None) -> None:
        signal.signal(signal.SIGTERM, signal.SIG_IGN)
        raise Stopped

    signal.signal(signal.SIGTERM, on_term)
    return carry(Path(argv[0]))


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
