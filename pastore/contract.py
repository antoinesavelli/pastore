"""Contract harness: a model job must fail loud, leaving no result, when Ollama is 503, refused or hung; a CPU job when it is stopped or killed for memory mid-run (R36).

Depends on: pastore.spec, pastore.runner, pastore.checks (run_argv), pastore.fake_ollama; records nothing in state.
"""

from collections.abc import Callable, Mapping
from contextlib import ExitStack
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Literal, Protocol

from pastore.checks import run_argv
from pastore.fake_ollama import FakeOllama, Mode, refused_url
from pastore.runner import (
    Runner,
    forget_scope,
    fresh_run_dir,
    has_result,
    kill_scope,
    scope_active,
    scope_oom_killed,
    scope_result,
    squeeze_scope,
    start_run,
)
from pastore.spec import TaskSpec


class Started(Protocol):
    """What the harness needs from a started run (RunHandle satisfies it)."""

    def poll(self) -> int | None: ...
    def stop(self, run: Runner, wait_s: float = 30.0) -> int: ...


SCENARIOS = ("503", "refused", "hang")
CPU_SCENARIOS = ("stop", "oom")
STOP_AFTER_S = 2.0
OOM_BYTES = 8 * 1024 * 1024
CONTRACT_TIMEOUT_CAP_S = 300
STOP_WAIT_S = 2.0
_FAKE_MODES: dict[str, Mode] = {"503": "503", "hang": "hang"}
Verdict = Literal["pass", "fail", "no-result"]  # "no-result" passes when the run left no result


@dataclass(frozen=True)
class ScenarioResult:
    """One scenario's outcome; `passed` means the job reached the fake, failed loud and left no result.

    For a CPU job's scenario (R36), `contacted` says it was still running when it was cut.
    """

    name: str
    run_id: str
    exit_code: int | None
    timed_out: bool
    result_left: bool
    contacted: bool
    passed: bool


@dataclass(frozen=True)
class ContractResult:
    """The scenarios for one task fingerprint: a model job's three, a CPU job's two."""

    ref: str
    fingerprint: str
    scenarios: tuple[ScenarioResult, ...]

    @property
    def passed(self) -> bool:
        """True when every scenario passed."""
        return all(s.passed for s in self.scenarios)


def _ended(
    handle: Started,
    limit_s: float,
    clock: Callable[[], datetime],
    sleep: Callable[[float], None],
    poll_s: float,
) -> int | None:
    """The job's exit code, or None when it was still running after `limit_s`."""
    began = clock()
    exit_code = handle.poll()
    while exit_code is None and (clock() - began).total_seconds() < limit_s:
        sleep(poll_s)
        exit_code = handle.poll()
    return exit_code


def _wait(
    handle: Started,
    limit_s: float,
    clock: Callable[[], datetime],
    sleep: Callable[[float], None],
    run: Runner,
    poll_s: float,
) -> tuple[int | None, bool]:
    """The job's exit code, or None and True when it was still running after `limit_s` and was stopped."""
    exit_code = _ended(handle, limit_s, clock, sleep, poll_s)
    if exit_code is None:
        handle.stop(run, STOP_WAIT_S)
    return exit_code, exit_code is None


def _memory_killed(run: Runner, run_id: str, began: datetime) -> bool | None:
    """Whether a memory kill of the run's scope is on record, systemd's or the kernel log's; None when neither shows one and systemd's cannot be read."""
    result = scope_result(run, run_id)
    if result == "oom-kill" or scope_oom_killed(run, run_id, began):
        return True
    return None if result is None else False


def _after_squeeze(
    spec: TaskSpec,
    run_id: str,
    began: datetime,
    handle: Started,
    clock: Callable[[], datetime],
    sleep: Callable[[float], None],
    run: Runner,
    poll_s: float,
) -> tuple[int | None, bool, Verdict]:
    """Wait for the squeezed job's end, up to what is left of the contract's time cap since its start, and judge it by whether a memory kill is on record."""
    spent_s = (clock() - began).total_seconds()
    limit_s = max(0.0, min(spec.timeout_s, CONTRACT_TIMEOUT_CAP_S) - spent_s)
    exit_code, timed_out = _wait(handle, limit_s, clock, sleep, run, poll_s)
    if timed_out:
        return None, True, "no-result"
    sleep(poll_s)  # systemd's record and the kernel's log line of a kill may trail the job's end
    killed = _memory_killed(run, run_id, began)
    if exit_code in spec.ok_exit:
        return exit_code, True, "pass" if killed is False else "fail"
    return exit_code, True, "no-result" if killed else "fail"


def _cpu_cut(
    name: str,
    spec: TaskSpec,
    run_id: str,
    began: datetime,
    handle: Started,
    clock: Callable[[], datetime],
    sleep: Callable[[float], None],
    run: Runner,
    poll_s: float,
) -> tuple[int | None, bool, Verdict]:
    """Let the job run STOP_AFTER_S, then cut it: its exit code (None when it was stopped), whether it was still running at the cut, and the verdict."""
    exit_code = _ended(handle, STOP_AFTER_S, clock, sleep, poll_s)
    if exit_code is not None:
        # A scope outlives its last process by some ms, and the record of a kill may trail the end.
        sleep(poll_s)
        clean = exit_code in spec.ok_exit and not scope_active(run, run_id)
        clean = clean and _memory_killed(run, run_id, began) is False
        return exit_code, False, "pass" if clean else "fail"
    if name == "stop" or not squeeze_scope(run, run_id, OOM_BYTES):
        handle.stop(run, STOP_WAIT_S)
        return None, True, "no-result" if name == "stop" else "fail"
    return _after_squeeze(spec, run_id, began, handle, clock, sleep, run, poll_s)


def _cpu_scenario(
    name: str,
    spec: TaskSpec,
    runs_dir: Path,
    base_env: Mapping[str, str],
    clock: Callable[[], datetime],
    sleep: Callable[[float], None],
    start: Callable[..., Started],
    run: Runner,
    poll_s: float,
) -> ScenarioResult:
    """R36. The job runs under its own limits for STOP_AFTER_S and is then cut: `stop` stops its scope; `oom` lowers the scope's memory limit to OOM_BYTES, so the kernel kills every process in it at once, and waits for the job's end.

    A stopped job must leave no result. A squeezed one must end badly, with the memory kill on record (systemd's
    or the kernel log's) and no result; an ok end passes only when the record can be read and shows no kill. A job
    that ended ok by itself before the cut passes, as there was nothing to cut, unless its scope is still active
    a moment later or holds a memory kill; one that ended any other way by itself fails, as it did not run. Whatever is left in the scope
    is killed and its failed state dropped, also when the harness is interrupted from the keyboard.
    """
    run_id, run_dir = fresh_run_dir(runs_dir, clock(), f"-contract-{name}")
    began = clock()
    handle = start(spec, run_dir, run_id, "", "", base_env)
    try:
        exit_code, cut, verdict = _cpu_cut(
            name, spec, run_id, began, handle, clock, sleep, run, poll_s
        )
    except BaseException:
        # Interrupted: the job may be running, maybe before its scope exists.
        handle.stop(run, STOP_WAIT_S)
        raise
    finally:
        kill_scope(run, run_id)
        forget_scope(run, run_id)
    left = has_result(run_dir.out)
    passed = verdict == "pass" or (verdict == "no-result" and not left)
    return ScenarioResult(name, run_id, exit_code, cut and exit_code is None, left, cut, passed)


def _scenario(
    name: str,
    spec: TaskSpec,
    runs_dir: Path,
    base_env: Mapping[str, str],
    clock: Callable[[], datetime],
    sleep: Callable[[float], None],
    start: Callable[..., Started],
    run: Runner,
    fake: Callable[[Mode], FakeOllama],
    refused: Callable[[], str],
    poll_s: float,
) -> ScenarioResult:
    run_id, run_dir = fresh_run_dir(runs_dir, clock(), f"-contract-{name}")
    limit_s = min(spec.timeout_s, CONTRACT_TIMEOUT_CAP_S)
    with ExitStack() as stack:
        server = None if name == "refused" else stack.enter_context(fake(_FAKE_MODES[name]))
        url = refused() if server is None else server.url
        handle = start(spec, run_dir, run_id, url, spec.models[0], base_env)
        exit_code, timed_out = _wait(handle, limit_s, clock, sleep, run, poll_s)
        contacted = server is None or bool(server.requests)
    result_left = has_result(run_dir.out)
    failed_loud = timed_out or exit_code not in spec.ok_exit
    passed = failed_loud and not result_left and contacted
    return ScenarioResult(name, run_id, exit_code, timed_out, result_left, contacted, passed)


def run_contract(
    spec: TaskSpec,
    runs_dir: Path,
    base_env: Mapping[str, str],
    *,
    clock: Callable[[], datetime],
    sleep: Callable[[float], None],
    start: Callable[..., Started] = start_run,
    run: Runner = run_argv,
    fake: Callable[[Mode], FakeOllama] = FakeOllama,
    refused: Callable[[], str] = refused_url,
    poll_s: float = 0.5,
) -> ContractResult:
    """Run the task's scenarios (a model job's three, a CPU job's two) and report each; records nothing."""
    if spec.needs is None:
        results = tuple(
            _scenario(
                name, spec, runs_dir, base_env, clock, sleep, start, run, fake, refused, poll_s
            )
            for name in SCENARIOS
        )
    else:
        results = tuple(
            _cpu_scenario(name, spec, runs_dir, base_env, clock, sleep, start, run, poll_s)
            for name in CPU_SCENARIOS
        )
    return ContractResult(spec.ref, spec.fingerprint, results)
