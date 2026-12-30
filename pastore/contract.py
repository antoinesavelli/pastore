"""Contract harness: a model job must fail loud, leaving no result, when Ollama is 503, refused or hung; a CPU job when it is stopped or killed for memory mid-run (R36).

Depends on: pastore.spec, pastore.runner, pastore.checks (run_argv), pastore.fake_ollama; records nothing in state.
"""

from collections.abc import Callable, Mapping
from contextlib import ExitStack
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Protocol

from pastore.checks import run_argv
from pastore.fake_ollama import FakeOllama, Mode, refused_url
from pastore.runner import (
    Runner,
    forget_scope,
    fresh_run_dir,
    has_result,
    scope_oom_killed,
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
    """R36. The job runs under its own limits for STOP_AFTER_S and is then cut: `stop` stops it; `oom` lowers its memory limit to OOM_BYTES, so the kernel kills it for memory, and waits for its end up to the contract's time cap.

    A job cut while running must leave no result, and must not end ok after a memory kill. One that ended ok by itself
    before the cut passes, as there was nothing to cut; one that ended any other way by itself fails, as it did not run.
    """
    run_id, run_dir = fresh_run_dir(runs_dir, clock(), f"-contract-{name}")
    began = clock()
    handle = start(spec, run_dir, run_id, "", "", base_env)
    exit_code = _ended(handle, STOP_AFTER_S, clock, sleep, poll_s)
    if exit_code is not None:
        left, ran = has_result(run_dir.out), exit_code in spec.ok_exit
        return ScenarioResult(name, run_id, exit_code, False, left, False, ran)
    if name == "stop" or not squeeze_scope(run, run_id, OOM_BYTES):
        handle.stop(run, STOP_WAIT_S)
        left = has_result(run_dir.out)
        return ScenarioResult(name, run_id, None, True, left, True, name == "stop" and not left)
    limit_s = min(spec.timeout_s, CONTRACT_TIMEOUT_CAP_S)
    exit_code, timed_out = _wait(handle, limit_s, clock, sleep, run, poll_s)
    forget_scope(run, run_id)
    result_left = has_result(run_dir.out)
    if timed_out or exit_code not in spec.ok_exit:
        passed = not result_left
    else:
        sleep(poll_s)  # the kernel's log line of a kill may trail the job's end
        passed = not scope_oom_killed(run, run_id, began)
    return ScenarioResult(name, run_id, exit_code, timed_out, result_left, True, passed)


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
