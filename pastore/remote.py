"""The way to a second host's job runner (R37): the one ssh command pastore builds, the five words it may carry, and what the dispatcher asks through it in a tick.

Depends on: pastore.runner (Runner), pastore.spec (GIB, SSH_ALIAS); the dispatcher's calls go through its injected runner, the carrier's through `link`.
"""

import re
import subprocess
from collections.abc import Callable, Collection, Sequence
from typing import BinaryIO

from pastore.runner import Runner
from pastore.spec import GIB, SSH_ALIAS

VERBS = ("start", "status", "stop", "fetch", "clean")
RUN_ID = re.compile(r"[0-9]{8}T[0-9]{6}-[0-9]{1,3}")
# Batch mode never asks; no shared or forwarded connection, so the call rides nothing but pastore's own key,
# which the other end ties to the job runner (deploy/SECOND_HOST_JOBS.md).
SSH_OPTIONS = (
    "-T",
    "-o",
    "BatchMode=yes",
    "-o",
    "IdentitiesOnly=yes",
    "-o",
    "StrictHostKeyChecking=yes",
    "-o",
    "ControlMaster=no",
    "-o",
    "ControlPath=none",
    "-o",
    "ClearAllForwardings=yes",
    "-o",
    "ConnectTimeout=5",
    "-o",
    "ServerAliveInterval=5",
    "-o",
    "ServerAliveCountMax=2",
)
LINK_DOWN = (
    255,
    124,
)  # ssh's own exit code for a call that did not get through, and a call out of time
CALL_TIMEOUT_S = 30.0
# How long past a job's time limit the job runner lets its service live (its `MARGIN_S`; both ends agree).
MARGIN_S = 120
TRANSFER_TIMEOUT_S = 900.0
# What must stay available on a second host once the memory of the jobs there is set aside (R37).
MIN_AVAILABLE_BYTES = 4 * GIB
_ALIAS = re.compile(SSH_ALIAS)
_MEMORY = re.compile(r"mem_available=([0-9]{1,18})")
Call = Callable[[Sequence[str], BinaryIO | None, BinaryIO | None], tuple[int, str]]


def ssh_argv(alias: str, words: Sequence[str]) -> list[str]:
    """The one ssh command pastore builds: a batch call to `alias` carrying a verb and at most a run id, never a shell string."""
    verb, *rest = words or [""]
    if not _ALIAS.fullmatch(alias) or verb not in VERBS or len(rest) > 1:
        raise ValueError(f"not a call to a job runner: {alias!r} {list(words)}")
    if not all(RUN_ID.fullmatch(word) for word in rest) or (not rest and verb != "status"):
        raise ValueError(f"not a call to a job runner: {alias!r} {list(words)}")
    return ["ssh", *SSH_OPTIONS, alias, *words]


def link(alias: str) -> Call:
    """The carrier's calls to one job runner: the words, a file sent as the call's input, a file its output is written to; the exit code and the printed answer."""

    def call(words: Sequence[str], send: BinaryIO | None, keep: BinaryIO | None) -> tuple[int, str]:
        limit = CALL_TIMEOUT_S if send is None and keep is None else TRANSFER_TIMEOUT_S
        try:
            done = subprocess.run(
                ssh_argv(alias, words),
                stdin=subprocess.DEVNULL if send is None else send,
                stdout=subprocess.PIPE if keep is None else keep,
                timeout=limit,
                check=False,
            )
        except subprocess.TimeoutExpired:
            return 124, ""
        # An ssh killed by a signal (a negative code) is a call that did not get through.
        code = done.returncode if done.returncode >= 0 else LINK_DOWN[0]
        return code, (done.stdout or b"").decode("utf-8", "replace")

    return call


def state_of(answer: str) -> dict[str, str]:
    """A job runner's one-line answer about a run, `state=... code=... result=...`, as a mapping."""
    line = answer.strip().splitlines()[-1] if answer.strip() else ""
    return dict(word.split("=", 1) for word in line.split() if "=" in word)


def ready(run: Runner, alias: str, keep: Collection[str]) -> int | None:
    """The bytes of memory available on a second host, once every run there that is not in `keep` is stopped and deleted; None when its job runner cannot be asked, answers anything else, or a leftover stays."""
    answer = run(ssh_argv(alias, ["status"]))
    lines = answer.stdout.splitlines()
    memory = _MEMORY.fullmatch(lines[0]) if answer.returncode == 0 and lines else None
    there = [line.split(" ", 1)[0] for line in lines[1:]]
    if memory is None or not all(RUN_ID.fullmatch(run_id) for run_id in there):
        return None
    # Every leftover is asked, so one that cannot be cleaned does not keep the others running.
    left = [
        run_id
        for run_id in there
        if run_id not in keep and run(ssh_argv(alias, ["clean", run_id])).returncode != 0
    ]
    return None if left else int(memory[1])
