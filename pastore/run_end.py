"""A running job (`Active`), its poll, the reads that explain how its run ended (a memory kill of its scope, R34, R36; an outage of the gateway or the executor, D-050 (4), D-052 (1); what the carrier of a job on another host wrote, and whether the run may still be there, R37) and the attempt charges (D-012, D-052 (1)).

Depends on: carrier (HOST_LOST, JOB_FILE, START_WINDOW_S, end_word), contract (Started), hosts (HttpJson, PROBE_TIMEOUT_S, executor_reason), policy (Policy), remote (MARGIN_S), runner (RunDir, Runner, SCOPE_MARGIN_S, scope_oom_killed, scope_result), spec (TaskSpec, WORKSTATION, idle_reason), state (JobRow).
"""

import json
import urllib.error
from dataclasses import dataclass, replace
from datetime import datetime, timedelta
from pathlib import Path

from pastore.carrier import HOST_LOST, JOB_FILE, START_WINDOW_S, end_word
from pastore.contract import Started
from pastore.hosts import PROBE_TIMEOUT_S, HttpJson, executor_reason
from pastore.policy import Policy
from pastore.remote import MARGIN_S
from pastore.runner import SCOPE_MARGIN_S, RunDir, Runner, scope_oom_killed, scope_result
from pastore.spec import WORKSTATION, TaskSpec, idle_reason
from pastore.state import JobRow

MAX_ATTEMPTS = 3
LINK_UNIT = "pastore-executor-link.service"
# R37, in a run's end detail: nothing says the run ended on the other host (its stop was not confirmed, or its carrier left no word).
UNCONFIRMED = "unconfirmed"
# R37: systemd's results for a service whose main process ended by itself, with code 0 or with another.
ENDED_ITSELF = ("success", "exit-code")


@dataclass(frozen=True)
class Active:
    """One running job and the host it was placed on."""

    spec: TaskSpec
    model: str
    host: str
    run_id: str
    run_dir: RunDir
    started_at: datetime
    handle: Started


class NoHandle:
    """Stands in for a run whose process never started."""

    def poll(self) -> int | None:
        return 127

    def stop(self, run: object, wait_s: float = 30.0) -> int:
        return 127


def overdue(active: Active, now: datetime) -> bool:
    """True once the run is past its task's time limit."""
    return now - active.started_at > timedelta(seconds=active.spec.timeout_s)


def poll_run(active: Active, now: datetime, run: Runner) -> tuple[int, bool] | None:
    """The exit code and whether the run timed out (its scope is stopped then), or None while it goes on."""
    code = active.handle.poll()
    timed_out = code is None and overdue(active, now)
    if timed_out:
        code = active.handle.stop(run)
    return None if code is None else (code, timed_out)


def away(active: Active) -> bool:
    """True for a CPU job that ran on another host: its scope here holds only its carrier (R37)."""
    return active.spec.needs is not None and active.host != WORKSTATION


def host_lost(active: Active, stopped: bool = False) -> str | None:
    """R37: `executor-down` when the host, not the job, ended the run: its carrier wrote so (a HOST_LOST word), or pastore stopped the carrier (`stopped`) and it left no word that the run was stopped there; else None."""
    word = end_word(active.run_dir.root)
    return idle_reason("executor-down") if word in HOST_LOST or (stopped and not word) else None


def settled(active: Active) -> bool:
    """R37: whether the carrier of a run on another host saw it end, stopped it there or was refused its start: it left a word, and not one of HOST_LOST. A run that is not settled may still be on that host."""
    return isinstance(active.handle, NoHandle) or end_word(active.run_dir.root) not in (
        "",
        *HOST_LOST,
    )


def ended_itself(active: Active) -> bool:
    """R37: whether an exit code is the job's own: always on the workstation; for a run on another host only when its carrier wrote that the service ended by itself (`success`, or `exit-code` for a code that is not 0), so a carrier that broke, or a code it made up for a bad end, is never read as an ok exit."""
    return not away(active) or end_word(active.run_dir.root) in ENDED_ITSELF


def in_doubt(host: str, status: str, detail: str) -> bool:
    """R37: whether the row of a CPU job's run says it may still be on another host: it ended there `executor-down` or `unconfirmed`, or a crash of pastore cut it."""
    words = detail.split()
    return host != WORKSTATION and (
        status == "crashed" or idle_reason("executor-down") in words or UNCONFIRMED in words
    )


def sent_time_limit(folder: Path) -> int | None:
    """R37: the time limit, in seconds, that the run of this folder was sent to another host with, from its job file; None when the file does not say."""
    try:
        limit = json.loads((folder / JOB_FILE).read_text(encoding="utf-8"))["job"]["timeout_s"]
    except (OSError, ValueError, KeyError, TypeError):
        return None
    return limit if type(limit) is int and limit > 0 else None


def gone_by(started: datetime, timeout_s: int) -> datetime:
    """R37: when a run on another host has ended there even if no stop reached it: its time limit and the job runner's margin after the last moment a start of it could have got through, which is the end of its carrier's start window or of the carrier itself."""
    late = min(timeout_s + SCOPE_MARGIN_S, START_WINDOW_S)
    return started + timedelta(seconds=late + timeout_s + MARGIN_S)


def oom_killed(run: Runner, active: Active) -> bool:
    """True when this boot's kernel log holds an OOM kill whose victim sat in the run's own scope, or systemd recorded one for a CPU job's scope (R36), here or, by its carrier's word, on another host (R37)."""
    if isinstance(active.handle, NoHandle):
        return False
    if away(active):
        return end_word(active.run_dir.root) == "oom-kill"
    if active.spec.needs is not None and scope_result(run, active.run_id) == "oom-kill":
        return True
    return scope_oom_killed(run, active.run_id, active.started_at)


def gateway_outage(get: HttpJson, status_url: str, since: datetime) -> bool:
    """True when `status_url` refuses connections or answers a `started_at` after `since`; an answer that is no gateway is no outage."""
    try:
        answer = get(status_url, None, PROBE_TIMEOUT_S)
    except urllib.error.HTTPError:
        return False
    except OSError:
        return True
    except ValueError:
        return False
    started = answer.get("started_at") if isinstance(answer, dict) else None
    if not isinstance(started, str):
        return False
    try:
        restarted = datetime.fromisoformat(started)
    except ValueError:
        return False
    return restarted.tzinfo is not None and restarted > since


def link_restarted(run: Runner, since: datetime) -> bool:
    """True when the executor link's unit last started after `since`: the link dropped, even if it is back by now."""
    result = run(
        [
            "systemctl",
            "--user",
            "show",
            LINK_UNIT,
            "--property=ExecMainStartTimestamp",
            "--timestamp=unix",
        ]
    )
    started = result.stdout.strip().partition("=@")[2]
    return result.returncode == 0 and started.isdecimal() and int(started) > since.timestamp()


def outage_reason(
    active: Active, policy: Policy, get: HttpJson, ollama_url: str, run: Runner
) -> str | None:
    """Check 9 and D-050 (4): the idle reason of the outage that cut a non-ok end short (`executor-down` for a non-workstation host that is lost, or whose link restarted since the run began, else `ollama-down` for a gateway that is down or restarted since the run began), or None."""
    host = policy.hosts.get(active.host)
    if host is not None and host.name != WORKSTATION:
        if executor_reason(host, get) is not None or link_restarted(run, active.started_at):
            return idle_reason("executor-down")
    down = gateway_outage(get, ollama_url + "/pastore/status", active.started_at)
    return idle_reason("ollama-down") if down else None


def _counted(job: JobRow, attempts: int, streak: int) -> JobRow:
    """The job with these counters, `failed` once attempts reach MAX_ATTEMPTS and `pending` otherwise."""
    status = "failed" if attempts >= MAX_ATTEMPTS else "pending"
    return replace(job, crash_streak=streak, attempts=attempts, status=status)


def charge_failure(job: JobRow) -> JobRow:
    """A failed or timed-out end: one attempt, and the crash streak ends."""
    return _counted(job, job.attempts + 1, 0)


def charge_crash(job: JobRow) -> JobRow:
    """D-012, D-052 (1): a crash or an outage end extends the streak; an attempt is charged from the second in a row."""
    streak = job.crash_streak + 1
    return _counted(job, job.attempts + (1 if streak >= 2 else 0), streak)
