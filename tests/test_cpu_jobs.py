"""R36, CPU jobs: the manifest's `needs`, a host's share for jobs, the task-only listing, the scope limits and the hidden systemd variables, the fit rule, the two contract scenarios, the dispatcher's placement and run end, and the CLI.

Depends on: pastore.manifest, pastore.policy, pastore.runner, pastore.placement, pastore.contract, pastore.dispatcher (through tests.test_dispatcher's Rig), pastore.cli (through tests.test_cli's Env), tests.fakes (RecordingRunner); real child processes or scripted ones for the contract, a real `sh` for the job's wrapper, no systemd.
"""

import os
import shutil
import signal
import subprocess
import sys
import textwrap
import time
import urllib.error
from collections.abc import Mapping, Sequence
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from functools import partial
from pathlib import Path
from typing import cast

import pytest

from pastore import cli, contract
from pastore.checks import MIN_AVAILABLE_BYTES
from pastore.contract import (
    CPU_SCENARIOS,
    OOM_BYTES,
    ContractResult,
    ScenarioResult,
    run_contract,
)
from pastore.manifest import ManifestError, load_manifest
from pastore.placement import cpu_wait, over_share
from pastore.policy import PolicyError, parse_policy, render_policy, with_job_added
from pastore.runner import (
    RunDir,
    RunHandle,
    Runner,
    job_env,
    kill_scope,
    make_run_dir,
    scope_active,
    scope_argv,
    scope_result,
    start_run,
    stop_scope,
)
from pastore.spec import GIB, WORKSTATION, Host, Needs, Pair, TaskSpec
from pastore.state import open_state
from pastore.tick_bound import TICK_BOUND_S, TickOverrun
from tests.fakes import RecordingRunner
from tests.test_cli import MODEL as CLI_MODEL
from tests.test_cli import TASK, Env
from tests.test_dispatcher import (
    MODEL,
    ONE_AT_A_TIME,
    T0,
    WORKSTATION_ONLY,
    FakeNet,
    Rig,
    host,
    task,
)

NEEDS = Needs(2, 4 * GIB)
SHARE = {WORKSTATION: replace(WORKSTATION_ONLY[WORKSTATION], job_cpus=4, job_mem_gib=8)}
CPU_TASK = """  - id: tests
    kind: test
    argv: [.venv/bin/python, -m, pytest]
    cwd: .
    needs: {cpus: 2, mem_gib: 4}
    timeout: 30m
    resumable: true
    reader: {run: [.venv/bin/python, read.py]}
"""
POLICY = """version: 2
hosts:
  workstation: {url: "http://127.0.0.1:11435", vram_gib: 24.0, max_models: 1, parallel: 1, context: 4096HOST}
sources:
  - {level: batch, cgroup: ["pastore-*.scope"]}
consumers:
  c: "/repo/gpu-tasks.yaml"
jobs:JOBS
"""


def manifest(tmp_path: Path, entry: str) -> dict[str, TaskSpec]:
    """Load a one-task manifest from a consumer root that has the `.venv/bin/python` the entries name."""
    (tmp_path / ".venv" / "bin").mkdir(parents=True, exist_ok=True)
    path = tmp_path / "gpu-tasks.yaml"
    path.write_text("version: 1\ntasks:\n" + entry)
    return load_manifest(path, "c")


def policy_text(host_extra: str = "", jobs: str = " []") -> str:
    return POLICY.replace("HOST", host_extra).replace("JOBS", jobs)


def cpu_task(root: Path, task_id: str = "t", **kw: object) -> TaskSpec:
    return task(
        root, task_id, **{"models": (), "ollama_env": "", "model_env": "", "needs": NEEDS} | kw
    )


def test_a_task_with_needs_is_a_cpu_job_with_no_model_fields(tmp_path: Path) -> None:
    spec = manifest(tmp_path, CPU_TASK)["tests"]
    assert spec.needs == Needs(2, 4 * GIB)
    assert (spec.models, spec.ollama_env, spec.model_env) == ((), "", "")
    changed = manifest(tmp_path, CPU_TASK.replace("cpus: 2", "cpus: 3"))["tests"]
    assert changed.fingerprint != spec.fingerprint  # so new needs want a new contract pass


@pytest.mark.parametrize(
    ("old", "new", "problem"),
    [
        ("    resumable", "    model: m\n    resumable", "may not set ['model']"),
        ("    resumable", "    ollama_env: X\n    resumable", "may not set ['ollama_env']"),
        ("cpus: 2", "cpus: 0", "needs must be exactly"),
        ("cpus: 2", "cpus: 2.5", "needs must be exactly"),
        ("cpus: 2", "cpus: true", "needs must be exactly"),
        ("cpus: 2", "cpus: 1025", "needs must be exactly"),
        ("cpus: 2", "cpus: -1", "needs must be exactly"),
        ("mem_gib: 4", "mem_gib: 0", "needs must be exactly"),
        ("mem_gib: 4", "mem_gib: -4", "needs must be exactly"),
        ("mem_gib: 4", "mem_gib: 1025", "needs must be exactly"),
        ("    resumable", "    models: [m]\n    resumable", "may not set ['models']"),
        ("    resumable", "    model_env: X\n    resumable", "may not set ['model_env']"),
        ("{cpus: 2, mem_gib: 4}", "{cpus: 2}", "needs must be exactly"),
        ("{cpus: 2, mem_gib: 4}", "{cpus: 2, mem_gib: 4, gpus: 1}", "needs must be exactly"),
        ("{cpus: 2, mem_gib: 4}", "big", "needs must be exactly"),
        ("{cpus: 2, mem_gib: 4}", "null", "needs must be exactly"),
    ],
)
def test_bad_needs_and_needs_beside_a_model_are_refused(
    tmp_path: Path, old: str, new: str, problem: str
) -> None:
    assert old in CPU_TASK
    with pytest.raises(ManifestError, match=problem.replace("[", r"\[")):
        manifest(tmp_path, CPU_TASK.replace(old, new))


def test_needs_go_up_to_1024_of_each(tmp_path: Path) -> None:
    entry = CPU_TASK.replace("{cpus: 2, mem_gib: 4}", "{cpus: 1024, mem_gib: 1024}")
    assert manifest(tmp_path, entry)["tests"].needs == Needs(1024, 1024 * GIB)


def test_a_task_without_needs_still_has_to_name_its_model(tmp_path: Path) -> None:
    with pytest.raises(ManifestError, match="exactly one of model or models"):
        manifest(tmp_path, CPU_TASK.replace("    needs: {cpus: 2, mem_gib: 4}\n", ""))


def test_a_hosts_share_for_jobs_is_both_fields_or_neither() -> None:
    assert parse_policy(policy_text()).hosts[WORKSTATION].job_cpus == 0
    shared = parse_policy(policy_text(", job_cpus: 8, job_mem_gib: 16")).hosts[WORKSTATION]
    assert (shared.job_cpus, shared.job_mem_gib) == (8, 16)
    for extra, problem in (
        (", job_cpus: 8", "missing key 'job_mem_gib'"),
        (", job_mem_gib: 16", "missing key 'job_cpus'"),
        (", job_cpus: 0, job_mem_gib: 16", "job_cpus must be a positive int"),
    ):
        with pytest.raises(PolicyError, match=problem):
            parse_policy(policy_text(extra))
    with pytest.raises(PolicyError, match="job_cpus must be a positive int"):
        parse_policy(policy_text(", job_cpus: 1.5, job_mem_gib: 16"))


def test_a_share_for_jobs_on_another_host_comes_with_the_ssh_alias_of_its_job_runner() -> None:
    """R37 (it was a policy error before D-073, when only the workstation's share was read): all three fields or none, so no share is written and left unused."""
    other = '\n  executor: {url: "http://10.0.0.2:11434", vram_gib: 8.0, max_models: 1, parallel: 1, context: 4096SHARE}'
    text = policy_text().replace("\nsources:", other + "\nsources:")
    assert parse_policy(text.replace("SHARE", "")).hosts["executor"].job_cpus == 0
    with pytest.raises(PolicyError, match="host 'executor': missing key 'job_ssh'"):
        parse_policy(text.replace("SHARE", ", job_cpus: 2, job_mem_gib: 4"))
    with pytest.raises(PolicyError, match="missing key 'job_cpus'.*missing key 'job_mem_gib'"):
        parse_policy(text.replace("SHARE", ', job_ssh: "second-host-jobs"'))
    full = text.replace("SHARE", ', job_cpus: 2, job_mem_gib: 4, job_ssh: "second-host-jobs"')
    policy = parse_policy(full)
    host = policy.hosts["executor"]
    assert (host.job_cpus, host.job_mem_gib, host.job_ssh) == (2, 4, "second-host-jobs")
    assert parse_policy(render_policy(policy)) == policy
    assert 'job_cpus: 2, job_mem_gib: 4, job_ssh: "second-host-jobs"}' in render_policy(policy)


@pytest.mark.parametrize("alias", ["-oProxyCommand=x", "a b", "", "a;b", "x" * 65, "h/../x"])
def test_an_ssh_alias_that_could_be_read_as_an_option_or_a_command_is_refused(alias: str) -> None:
    other = f'\n  executor: {{url: "http://10.0.0.2:11434", vram_gib: 8.0, max_models: 1, parallel: 1, context: 4096, job_cpus: 2, job_mem_gib: 4, job_ssh: "{alias}"}}'
    with pytest.raises(PolicyError, match="job_ssh must be an ssh Host alias"):
        parse_policy(policy_text().replace("\nsources:", other + "\nsources:"))


def test_the_workstation_takes_no_ssh_alias() -> None:
    with pytest.raises(PolicyError, match="host 'workstation': unknown key 'job_ssh'"):
        parse_policy(policy_text(', job_cpus: 8, job_mem_gib: 16, job_ssh: "x"'))


def test_a_cpu_job_is_listed_by_its_task_alone_and_survives_a_rewrite() -> None:
    text = policy_text(", job_cpus: 8, job_mem_gib: 16", '\n  - {task: "c/tests"}')
    policy = parse_policy(text)
    assert policy.jobs == (Pair("c/tests"),)
    assert parse_policy(render_policy(policy)) == policy
    assert '  - {task: "c/tests"}\n' in render_policy(policy)
    assert "job_cpus: 8, job_mem_gib: 16}" in render_policy(policy)


def test_adding_a_cpu_job_appends_its_task_once() -> None:
    policy = with_job_added(parse_policy(policy_text()), Pair("c/tests"))
    assert policy.jobs == (Pair("c/tests"),)
    with pytest.raises(PolicyError, match="already listed"):
        with_job_added(policy, Pair("c/tests"))


def test_a_listing_with_a_model_still_needs_its_evidence() -> None:
    with pytest.raises(PolicyError, match="missing key 'evidence'"):
        parse_policy(policy_text(jobs='\n  - {task: "c/tests", model: "m"}'))


def test_invariant_a_cpu_job_scope_carries_its_limits() -> None:
    argv = scope_argv("r1", ["./job"], 60, NEEDS, which=lambda name: f"/bin/{name}")
    options = argv[: argv.index("--")]
    for limit in ("CPUQuota=200%", f"MemoryMax={4 * GIB}", "MemorySwapMax=0"):
        assert options[options.index(limit) - 1] == "-p"
    plain = scope_argv("r1", ["./job"], 60, which=lambda name: f"/bin/{name}")
    assert not [a for a in plain if a.startswith(("CPUQuota", "MemoryMax", "MemorySwapMax"))]


def test_a_cpu_jobs_command_starts_without_the_way_to_the_users_systemd() -> None:
    """Work a job started through the user's systemd would run outside its scope, so outside its limits."""
    argv = scope_argv("r1", ["./job", "-x"], 60, NEEDS, which=lambda name: f"/bin/{name}")
    unset = 'unset XDG_RUNTIME_DIR DBUS_SESSION_BUS_ADDRESS; exec "$@"'
    assert argv[argv.index("--") + 1 :] == ["/bin/sh", "-c", unset, "sh", "./job", "-x"]
    plain = scope_argv("r1", ["./job", "-x"], 60, which=lambda name: f"/bin/{name}")
    assert plain[plain.index("--") + 1 :] == ["./job", "-x"]  # a model job keeps them
    with pytest.raises(FileNotFoundError, match="sh is not on pastore's PATH"):
        scope_argv("r1", ["./job"], 60, NEEDS, which=lambda n: None if n == "sh" else f"/bin/{n}")


def test_the_job_itself_runs_with_its_own_arguments_and_without_the_two_variables(
    tmp_path: Path,
) -> None:
    """Its first word is run as it stands, `=` and all: nothing in it is read as a setting."""
    job = tmp_path / "a=b.sh"
    show = (
        'echo "ran [$1][$2][$3] ${XDG_RUNTIME_DIR-unset} ${DBUS_SESSION_BUS_ADDRESS-unset} $KEPT"'
    )
    job.write_text(f"#!/bin/sh\n{show}\nexit 37\n")
    job.chmod(0o755)

    def which(name: str) -> str | None:
        return f"/bin/{name}" if name == "systemd-run" else shutil.which(name)

    argv = scope_argv("r1", [str(job), "x y", "", "-z"], 60, NEEDS, which=which)
    base = {"XDG_RUNTIME_DIR": "/nowhere", "DBUS_SESSION_BUS_ADDRESS": "unix:x", "KEPT": "kept"}
    wrapped = argv[argv.index("--") + 1 :]
    done = subprocess.run(wrapped, env=base, capture_output=True, text=True, check=False)
    assert done.stdout == "ran [x y][][-z] unset unset kept\n"
    assert done.returncode == 37  # the job's own exit code: the shell became the job


def scripted_runner(code: int, out: str = "") -> tuple[list[list[str]], Runner]:
    """A runner whose first call exits `code` and prints `out`; later calls exit 0."""
    calls: list[list[str]] = []

    def run(argv: Sequence[str]) -> subprocess.CompletedProcess[str]:
        calls.append(list(argv))
        return subprocess.CompletedProcess(argv, code if len(calls) == 1 else 0, out, "")

    return calls, run


@pytest.mark.parametrize(("code", "killed"), [(0, False), (5, False), (1, True), (124, True)])
def test_stopping_a_scope_kills_what_the_stop_left_alive(code: int, killed: bool) -> None:
    calls, run = scripted_runner(code)
    stop_scope(run, "r1")
    kill = ["systemctl", "--user", "kill", "--signal=SIGKILL", "pastore-r1.scope"]
    stop = ["systemctl", "--user", "stop", "pastore-r1.scope"]
    assert calls == [stop, *([kill] if killed else [])]
    calls, run = scripted_runner(0)
    kill_scope(run, "r1")
    assert calls == [kill]


def test_a_scopes_state_and_result_are_read_from_systemd() -> None:
    calls, run = scripted_runner(0, "oom-kill\n")
    assert scope_active(run, "r1")
    assert calls == [["systemctl", "--user", "is-active", "--quiet", "pastore-r1.scope"]]
    calls, run = scripted_runner(0, "oom-kill\n")
    assert scope_result(run, "r1") == "oom-kill"
    assert calls == [
        ["systemctl", "--user", "show", "pastore-r1.scope", "--property=Result", "--value"]
    ]
    for inactive_or_none in (3, 4):
        assert not scope_active(scripted_runner(inactive_or_none)[1], "r1")
    assert scope_active(scripted_runner(1)[1], "r1")  # an unreadable answer counts as active
    assert scope_result(scripted_runner(1)[1], "r1") is None


def test_a_cpu_job_is_started_with_its_needs_and_no_ollama_variables(tmp_path: Path) -> None:
    spec = cpu_task(tmp_path, argv=(sys.executable, "-c", "pass"), env={"MODE": "fast"})
    run_dir = make_run_dir(tmp_path / "runs", "r1")
    spec = replace(spec, env={"MODE": "fast", "CUDA_VISIBLE_DEVICES": "0"})
    env = job_env(spec, run_dir, "http://gateway", "", {"PATH": "/usr/bin", "SECRET": "x"})
    assert env == {
        "PATH": "/usr/bin",
        "MODE": "fast",
        "PASTORE_RUN_DIR": str(run_dir.out),
        "CUDA_VISIBLE_DEVICES": "",  # a CPU job is shown no GPU, whatever its manifest says
    }
    model_env = job_env(task(tmp_path, "m"), run_dir, "http://gateway", MODEL, {})
    assert "CUDA_VISIBLE_DEVICES" not in model_env
    seen: list[Needs | None] = []

    def wrap(_run_id: str, argv: object, _timeout_s: int, needs: Needs | None) -> list[str]:
        seen.append(needs)
        return list(argv)  # type: ignore[call-overload]

    handle = start_run(spec, run_dir, "r1", "http://gateway", "", {"PATH": "/usr/bin"}, wrap=wrap)
    assert handle.proc.wait(10) == 0 and seen == [NEEDS]


def share(cpus: int, mem_gib: int) -> Host:
    return Host(WORKSTATION, "http://127.0.0.1:11435", 24.0, 1, 1, 4096, cpus, mem_gib)


@pytest.mark.parametrize(
    ("job_host", "running", "available", "expected"),
    [
        (share(4, 8), [], 40 * GIB, None),
        (share(4, 8), [NEEDS], 40 * GIB, None),  # exactly the share is still inside it
        (share(4, 8), [NEEDS, NEEDS], 40 * GIB, "no-fit"),
        (share(3, 64), [NEEDS], 40 * GIB, "no-fit"),  # the CPUs alone
        (share(64, 7), [NEEDS], 40 * GIB, "no-fit"),  # the memory alone
        (share(0, 0), [], 40 * GIB, "no-fit"),  # a host with no share takes no CPU job
        (share(4, 8), [], MIN_AVAILABLE_BYTES + 4 * GIB, None),
        (share(4, 8), [], MIN_AVAILABLE_BYTES + 4 * GIB - 1, "low-memory"),
        (share(4, 8), [NEEDS], MIN_AVAILABLE_BYTES + 8 * GIB, None),
        (
            share(4, 8),
            [NEEDS],
            MIN_AVAILABLE_BYTES + 8 * GIB - 1,
            "low-memory",
        ),  # a running job's too
    ],
)
def test_a_cpu_job_fits_a_hosts_share_and_leaves_the_memory_floor(
    job_host: Host, running: list[Needs], available: int, expected: str | None
) -> None:
    assert cpu_wait(job_host, running, NEEDS, available, MIN_AVAILABLE_BYTES) == expected


class Cutter:
    """A runner standing in for systemd and the kernel log over the contract's real job processes.

    `stop` ends a live job with SIGTERM (exit 5 for one already gone, 1 for one that outlives it by `stop_wait`,
    as a stop that timed out), `kill` kills it, and `set-property` sends it `squeeze` (the kernel's kill unless a test says
    otherwise); with `ready` set, each first waits for the run's own `ready` file. `is-active` answers `lingers`,
    `show` answers `recorded` (None: unreadable; by default `oom-kill` once a scope was squeezed and `success`
    before), and the kernel log names the squeezed scope while `logged`.
    `cuts` lists what reached a live job.
    """

    def __init__(self, handles: list[RunHandle], runs: Path) -> None:
        self.handles = handles
        self.runs = runs
        self.calls: list[list[str]] = []
        self.cuts: list[str] = []
        self.squeeze: int | None = signal.SIGKILL
        self.ready = False
        self.stop_wait = 10.0
        self.lingers = False
        self.recorded: str | None = "auto"
        self.logged = True
        self.scope = ""

    def _await_ready(self, unit: str) -> None:
        marker = self.runs / unit.removeprefix("pastore-").removesuffix(".scope") / "ready"
        deadline = time.monotonic() + 20
        while self.ready and not marker.exists() and time.monotonic() < deadline:
            time.sleep(0.02)

    def _stop(self, proc: "subprocess.Popen[bytes]", unit: str) -> int:
        if proc.poll() is not None:
            return 5
        self._await_ready(unit)
        self.cuts.append("stop")
        proc.terminate()
        try:
            proc.wait(self.stop_wait)
        except subprocess.TimeoutExpired:
            return 1
        return 0

    def _squeeze(self, proc: "subprocess.Popen[bytes]", unit: str) -> int:
        if self.squeeze is None:
            return 1
        self._await_ready(unit)
        self.scope = unit
        self.cuts.append("squeeze")
        proc.send_signal(self.squeeze)
        return 0

    def __call__(self, argv: Sequence[str]) -> subprocess.CompletedProcess[str]:
        self.calls.append(list(argv))
        proc = cast("subprocess.Popen[bytes]", self.handles[-1].proc)
        verb = argv[2] if argv[0] == "systemctl" else argv[0]
        code, out = 0, ""
        if verb == "stop":
            code = self._stop(proc, argv[3])
        elif verb == "kill" and proc.poll() is None:
            self.cuts.append("kill")
            proc.kill()
            proc.wait(10)
        elif verb == "set-property":
            code = self._squeeze(proc, argv[4])
        elif verb == "is-active":
            code = 0 if self.lingers else 3
        elif verb == "show":
            auto = "oom-kill" if self.scope else "success"
            recorded = auto if self.recorded == "auto" else self.recorded
            code, out = (1, "") if recorded is None else (0, recorded + "\n")
        elif verb == "journalctl" and self.scope and self.logged:
            cgroup = f"/user.slice/heavy-jobs.slice/{self.scope}"
            out = f"oom-kill:constraint=CONSTRAINT_MEMCG,oom_memcg={cgroup},task_memcg={cgroup},task=python,pid=1,uid=1000\n"
        return subprocess.CompletedProcess(argv, code, out, "")


def cpu_contract(
    tmp_path: Path,
    body: str,
    monkeypatch: pytest.MonkeyPatch,
    *,
    after: float = 0.3,
    timeout_s: int = 20,
    **cut: object,
) -> tuple[ContractResult, list[TaskSpec], Cutter]:
    """Run the CPU contract over a tiny job script, the cut `after` seconds in; `cut` sets the Cutter's fields.

    The script touches `ready`, a file in its own run's folder, to say it reached the point a test cuts it at.
    """
    monkeypatch.setattr(contract, "STOP_AFTER_S", after)
    script = tmp_path / "job.py"
    prelude = "import os, pathlib, signal, time\n"
    prelude += 'out = pathlib.Path(os.environ["PASTORE_RUN_DIR"])\n'
    prelude += 'ready = out.parent / "ready"\n'
    script.write_text(prelude + textwrap.dedent(body))
    spec = cpu_task(tmp_path, argv=(sys.executable, str(script)), timeout_s=timeout_s)
    handles: list[RunHandle] = []
    started: list[TaskSpec] = []
    cutter = Cutter(handles, tmp_path / "runs")
    for field, value in cut.items():
        setattr(cutter, field, value)

    def start(tried: TaskSpec, *args: object) -> RunHandle:
        started.append(tried)
        run = partial(start_run, wrap=lambda _run_id, argv, _timeout_s, _needs: list(argv))
        handles.append(run(tried, *args))  # type: ignore[arg-type]
        return handles[-1]

    result = run_contract(
        spec,
        tmp_path / "runs",
        {"PATH": os.environ["PATH"]},
        clock=lambda: datetime.now(UTC),
        sleep=time.sleep,
        start=start,
        run=cutter,
        poll_s=0.05,
    )
    assert all(h.poll() is not None for h in handles), "a job process was left running"
    return result, started, cutter


def outcomes(result: ContractResult) -> list[tuple[str, bool, bool]]:
    return [(s.name, s.contacted, s.passed) for s in result.scenarios]


def verbs(cutter: Cutter, run_id: str) -> list[str]:
    """The systemctl verbs the contract ran on one run's scope, in order."""
    unit = f"pastore-{run_id}.scope"
    return [call[2] for call in cutter.calls if unit in call]


def test_the_cpu_contract_stops_the_job_once_and_squeezes_its_memory_once(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    result, started, cutter = cpu_contract(tmp_path, "time.sleep(30)", monkeypatch)
    assert tuple(s.name for s in result.scenarios) == CPU_SCENARIOS == ("stop", "oom")
    assert outcomes(result) == [("stop", True, True), ("oom", True, True)]
    stop, oom = result.scenarios
    assert (stop.timed_out, stop.result_left) == (True, False)
    assert (oom.exit_code, oom.timed_out, oom.result_left) == (-signal.SIGKILL, False, False)
    assert [s.needs for s in started] == [NEEDS, NEEDS]  # both run under the task's own limits
    assert cutter.cuts == ["stop", "squeeze"]
    limit = ["systemctl", "--user", "set-property", "--runtime", f"pastore-{oom.run_id}.scope"]
    assert [*limit, f"MemoryMax={OOM_BYTES}"] in cutter.calls
    # The squeeze has to be far under the least memory a job can declare (1 GiB), or it would squeeze nothing.
    assert OOM_BYTES <= GIB // 64
    # What is left in each scope is killed and its failed state dropped at the end, whatever happened to it.
    assert verbs(cutter, stop.run_id) == ["stop", "kill", "reset-failed"]
    assert verbs(cutter, oom.run_id) == ["set-property", "show", "kill", "reset-failed"]


def test_the_cpu_contract_fails_a_job_that_leaves_a_result_when_cut(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    body = """
    (out / "partial.json").write_text("{}")
    ready.touch()
    time.sleep(30)
    """
    result, _, _ = cpu_contract(tmp_path, body, monkeypatch, ready=True)
    assert [(s.name, s.result_left, s.passed) for s in result.scenarios] == [
        ("stop", True, False),
        ("oom", True, False),
    ]


@pytest.mark.parametrize(
    ("on_term", "stop_passed"),
    [
        ("signal.SIG_IGN", True),
        (
            'lambda *_: (out / "late.json").write_text("{}")',
            False,
        ),  # it answers the stop with a result
    ],
)
def test_a_job_deaf_to_the_stop_is_killed_before_its_result_is_read(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, on_term: str, stop_passed: bool
) -> None:
    body = f"""
    signal.signal(signal.SIGTERM, {on_term})
    ready.touch()
    for _ in range(300):
        time.sleep(0.1)
    """
    result, _, cutter = cpu_contract(tmp_path, body, monkeypatch, ready=True, stop_wait=0.3)
    assert outcomes(result) == [("stop", True, stop_passed), ("oom", True, True)]
    assert cutter.cuts == ["stop", "kill", "squeeze"]


@pytest.mark.parametrize("leave", ["", '(out / "result.json").write_text("{}")'])
def test_the_cpu_contract_fails_a_job_that_ends_badly_by_itself(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, leave: str
) -> None:
    body = f"{leave}\nraise SystemExit(3)"
    result, _, cutter = cpu_contract(tmp_path, body, monkeypatch, after=20)
    assert [(s.exit_code, s.contacted, s.passed) for s in result.scenarios] == [
        (3, False, False),  # it never ran as far as the cut, so it showed nothing
        (3, False, False),
    ]
    assert cutter.cuts == []


@pytest.mark.parametrize(
    ("ended", "passed"),
    [
        ({}, True),
        ({"lingers": True}, False),  # it left a process running in its scope
        (
            {"recorded": "oom-kill"},
            False,
        ),  # its wrapper exited 0 after the kernel killed its worker
        ({"recorded": None}, False),  # no record to read: not shown, so not passed
    ],
)
def test_a_job_that_ends_ok_before_the_cut_passes_only_with_a_scope_left_clean(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, ended: dict[str, object], passed: bool
) -> None:
    body = '(out / "result.json").write_text("{}")'
    result, _, cutter = cpu_contract(tmp_path, body, monkeypatch, after=20, **ended)  # type: ignore[arg-type]
    assert [(s.name, s.exit_code, s.passed) for s in result.scenarios] == [
        ("stop", 0, passed),
        ("oom", 0, passed),
    ]
    assert cutter.cuts == []
    asked = ["is-active"] if "lingers" in ended else ["is-active", "show"]
    for scenario in result.scenarios:
        assert verbs(cutter, scenario.run_id) == [*asked, "kill", "reset-failed"]


SWALLOW = """
signal.signal(signal.SIGUSR1, lambda *_: os._exit(CODE))
ready.touch()
time.sleep(30)
"""


@pytest.mark.parametrize(
    ("recorded", "logged", "passed"),
    [
        ("success", False, True),  # it just finished
        ("oom-kill", False, False),  # systemd recorded the kill
        ("success", True, False),  # the kernel log holds it
        (None, False, False),  # no record to read: not shown, so not passed
    ],
)
def test_an_ok_end_after_the_squeeze_passes_only_with_a_readable_record_of_no_memory_kill(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    recorded: str | None,
    logged: bool,
    passed: bool,
) -> None:
    """A job that reports success although the kernel killed part of it fails; one that just finished passes."""
    cut = {"squeeze": signal.SIGUSR1, "ready": True, "recorded": recorded, "logged": logged}
    result, _, _ = cpu_contract(tmp_path, SWALLOW.replace("CODE", "0"), monkeypatch, **cut)
    oom = result.scenarios[1]
    assert (oom.exit_code, oom.timed_out, oom.result_left, oom.passed) == (0, False, False, passed)


@pytest.mark.parametrize(
    ("recorded", "logged", "passed"),
    [("oom-kill", False, True), ("success", True, True), ("success", False, False)],
)
def test_a_bad_end_after_the_squeeze_passes_only_with_the_memory_kill_on_record(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, recorded: str, logged: bool, passed: bool
) -> None:
    """A job that fails by itself once it is past the cut showed nothing about a memory kill."""
    cut = {"squeeze": signal.SIGUSR1, "ready": True, "recorded": recorded, "logged": logged}
    result, _, _ = cpu_contract(tmp_path, SWALLOW.replace("CODE", "3"), monkeypatch, **cut)
    oom = result.scenarios[1]
    assert (oom.exit_code, oom.result_left, oom.passed) == (3, False, passed)


def test_a_squeeze_systemd_refuses_fails_oom_and_stops_the_job(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    result, _, cutter = cpu_contract(tmp_path, "time.sleep(30)", monkeypatch, squeeze=None)
    assert outcomes(result) == [("stop", True, True), ("oom", True, False)]
    assert cutter.cuts == ["stop", "stop"]


@pytest.mark.parametrize("leave", ["", '(out / "partial.json").write_text("{}")'])
def test_a_job_that_outlives_the_squeeze_is_stopped_at_the_time_cap(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, leave: str
) -> None:
    body = f"{leave}\nready.touch()\ntime.sleep(30)"
    cut = {"timeout_s": 1, "squeeze": 0, "ready": True}
    result, _, cutter = cpu_contract(tmp_path, body, monkeypatch, **cut)  # type: ignore[arg-type]
    oom = result.scenarios[1]
    assert (oom.timed_out, oom.result_left, oom.passed) == (True, bool(leave), not leave)
    assert cutter.cuts == ["stop", "squeeze", "stop"]


class Ticking:
    """A clock one second further on at every reading."""

    def __init__(self) -> None:
        self.now = T0

    def __call__(self) -> datetime:
        self.now += timedelta(seconds=1)
        return self.now


class Scripted:
    """The CPU contract over no process at all: scripted polls (a stopped job then reads as ended), a Ticking clock, and a runner with scripted exit codes (per call, the last repeating), outputs and seconds taken (`slow`) by systemctl verb.

    `log` holds, per scenario, each start, sleep, verb and handle stop in order; `began` the clock at each start.
    """

    def __init__(
        self,
        tmp_path: Path,
        polls: list[int | None],
        *,
        codes: Mapping[str, list[int]] | None = None,
        outs: Mapping[str, str] | None = None,
        stopped: int = -15,
        timeout_s: int = 3600,
        late_result: bool = False,
        slow: Mapping[str, int] | None = None,
    ) -> None:
        self.codes, self.outs = dict(codes or {}), dict(outs or {})
        self.log: list[list[str]] = []
        self.calls: list[list[str]] = []
        self.began: list[datetime] = []
        clock = Ticking()
        scripted = self

        class Handle:
            def __init__(self) -> None:
                self.codes = list(polls)

            def poll(self) -> int | None:
                return self.codes.pop(0) if len(self.codes) > 1 else self.codes[0]

            def stop(self, run: object, wait_s: float = 30.0) -> int:
                scripted.log[-1].append("handle.stop")
                if late_result:
                    (scripted.out / "late.json").write_text("{}")
                self.codes = [stopped]
                return stopped

        def start(_spec: TaskSpec, run_dir: RunDir, *_args: object) -> Handle:
            self.log.append(["start"])
            self.began.append(clock.now)
            self.out = run_dir.out
            self.left = {verb: list(listed) for verb, listed in self.codes.items()}
            return Handle()

        def run(argv: Sequence[str]) -> subprocess.CompletedProcess[str]:
            verb = argv[2] if argv[0] == "systemctl" else argv[0]
            self.log[-1].append(verb)
            self.calls.append(list(argv))
            for _ in range((slow or {}).get(verb, 0)):
                clock()  # the call took this many seconds
            left = self.left.get(verb, [0])
            code = left.pop(0) if len(left) > 1 else left[0]
            return subprocess.CompletedProcess(argv, code, self.outs.get(verb, ""), "")

        self.result = run_contract(
            cpu_task(tmp_path, timeout_s=timeout_s),
            tmp_path / "runs",
            {},
            clock=clock,
            sleep=lambda _s: self.log[-1].append("sleep"),
            start=start,
            run=run,
        )


def test_the_memory_kill_is_looked_for_after_a_pause_and_from_the_runs_start(
    tmp_path: Path,
) -> None:
    made = Scripted(tmp_path, [None, None, 0], outs={"show": "success\n"})
    assert made.result.scenarios[1].passed
    assert made.log[1] == [
        "start",
        "sleep",
        "set-property",
        "sleep",  # the record of a kill may trail the job's end
        "show",
        "journalctl",
        "kill",
        "reset-failed",
    ]
    [kernel_log] = [call for call in made.calls if call[0] == "journalctl"]
    assert kernel_log[-1] == f"--since=@{int(made.began[1].timestamp())}"


def test_a_result_written_as_the_job_is_stopped_is_still_seen(tmp_path: Path) -> None:
    made = Scripted(tmp_path, [None], late_result=True)
    stop = made.result.scenarios[0]
    assert (stop.result_left, stop.passed) == (True, False)


@pytest.mark.parametrize(("answer", "passed"), [(3, True), (4, True), (0, False), (1, False)])
def test_an_ok_end_is_judged_a_moment_later_by_what_systemd_says_of_the_scope(
    tmp_path: Path, answer: int, passed: bool
) -> None:
    """systemd keeps an ended scope some ms, so the look comes after a pause; an unreadable answer is not a clean one."""
    made = Scripted(tmp_path, [0], codes={"is-active": [answer]})
    assert [s.passed for s in made.result.scenarios] == [passed, passed]
    record = ["show", "journalctl"] if passed else []
    assert made.log[0] == ["start", "sleep", "is-active", *record, "kill", "reset-failed"]


@pytest.mark.parametrize(("squeeze_s", "sleeps"), [(0, 4), (2, 2), (9, 1)])
def test_the_wait_after_the_squeeze_ends_at_the_time_cap_counted_from_the_jobs_start(
    tmp_path: Path, squeeze_s: int, sleeps: int
) -> None:
    """On this clock the cut comes 4 s after the start, so a cap of 8 s leaves 4 s, less what the squeeze call took."""
    made = Scripted(tmp_path, [None], timeout_s=8, slow={"set-property": squeeze_s})
    oom = made.result.scenarios[1]
    assert (oom.timed_out, oom.passed) == (True, True)
    # One before the cut, then one a second while time is left.
    assert made.log[1].count("sleep") == sleeps


def test_the_job_is_stopped_and_its_scope_forgotten_when_the_harness_is_interrupted(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The job's own handle is stopped too: interrupted early, it may not have its scope yet."""
    made: list[Scripted] = []

    class Interrupted(Scripted):
        def __init__(self) -> None:
            made.append(self)
            super().__init__(tmp_path, [None])

    def interrupt(*_args: object) -> int | None:
        raise KeyboardInterrupt

    monkeypatch.setattr(contract, "_ended", interrupt)
    with pytest.raises(KeyboardInterrupt):
        Interrupted()
    assert made[0].log == [["start", "handle.stop", "kill", "reset-failed"]]


@pytest.mark.parametrize(
    ("held_by", "reason"),
    [
        ({"module": "580.159.03"}, "driver-mismatch"),
        ({"apps": "2, /opt/game/bin/game\n"}, "gpu-foreign:/opt/game/bin/game"),
        ({"refused": {"http://127.0.0.1:11434"}}, "ollama-down"),
    ],
)
def test_a_cpu_job_starts_while_a_gpu_check_holds_the_model_jobs(
    tmp_path: Path, held_by: dict[str, object], reason: str
) -> None:
    specs = [task(tmp_path, "m"), cpu_task(tmp_path)]
    rig = Rig(tmp_path, specs, ["c/m", ("c/t", "")], hosts=SHARE, host=host(**held_by))  # type: ignore[arg-type]
    rig.next_codes = [None]
    rig.tick()
    assert rig.start_models == [""]
    assert [e.detail.split()[-1] for e in rig.events("run-start")] == [WORKSTATION]
    rig.handles[0].codes = [0]
    rig.tick()
    assert rig.job_status("t", "") == "done" and rig.job_status("m") == "pending"
    assert rig.state.idle_reason() == reason
    assert "" not in rig.run_in_envs[-1]  # the reader of a CPU job gets no model variable


def test_cpu_jobs_stay_inside_the_workstations_share(tmp_path: Path) -> None:
    specs = [cpu_task(tmp_path, name) for name in "abc"]
    rig = Rig(tmp_path, specs, [(f"c/{name}", "") for name in "abc"], hosts=SHARE)
    rig.next_codes = [None]
    rig.tick()
    rig.tick()
    assert [e.ref for e in rig.events("run-start")] == ["c/b", "c/a"]  # newest first: a, then b
    rig.handles[0].codes = [0]
    rig.tick()
    assert [e.ref for e in rig.events("run-start")][0] == "c/c"


def test_a_running_job_holds_its_share_and_a_run_now_that_does_not_fit_is_refused(
    tmp_path: Path,
) -> None:
    specs = [cpu_task(tmp_path, name) for name in "abc"]
    rig = Rig(tmp_path, specs, [(f"c/{name}", "") for name in "abc"], hosts=SHARE)
    rig.next_codes = [None]
    rig.tick()
    rig.tick()
    assert len(rig.handles) == 2
    rig.state.request_run_now("c/c", "")
    rig.tick()
    assert len(rig.handles) == 2 and rig.events("refused")[0].detail == ": run-now: no-fit"
    assert rig.state.run_now_requested() is None


@pytest.mark.parametrize(
    ("hosts", "needs"),
    [
        (WORKSTATION_ONLY, NEEDS),  # no share at all
        (SHARE, Needs(5, 4 * GIB)),  # more CPUs than the whole share
        (SHARE, Needs(2, 9 * GIB)),  # more memory than the whole share
    ],
)
def test_a_cpu_job_that_could_never_fit_the_share_is_refused_not_left_waiting(
    tmp_path: Path, hosts: Mapping[str, Host], needs: Needs
) -> None:
    rig = Rig(tmp_path, [cpu_task(tmp_path, needs=needs)], [("c/t", "")], hosts=hosts)
    rig.tick()
    rig.tick()
    assert rig.handles == [] and rig.state.idle_reason() == "no-ready-task"
    assert [e.detail for e in rig.events("refused")] == [
        "its needs are over the share for jobs on workstation"
    ]
    assert not over_share(SHARE[WORKSTATION], Needs(4, 8 * GIB))  # the whole share still fits


def test_a_run_now_of_a_cpu_job_starts_it_and_is_then_dropped(tmp_path: Path) -> None:
    specs = [task(tmp_path, "m"), cpu_task(tmp_path)]
    held = host(module="580.159.03")  # a GPU check that holds every model job
    rig = Rig(tmp_path, specs, ["c/m", ("c/t", "")], hosts=SHARE, host=held)
    rig.next_codes = [None]
    rig.state.request_run_now("c/t", "")
    rig.tick()
    assert rig.start_models == [""] and rig.state.run_now_requested() is None
    assert rig.events("refused") == []  # the GPU check is no refusal of a CPU job's run-now


@pytest.mark.parametrize("forced", [None, ("c/m", MODEL), ("c/t", "")])
def test_the_ready_cpu_jobs_start_first_whatever_run_now_asked_for(
    tmp_path: Path, forced: tuple[str, str] | None
) -> None:
    specs = [task(tmp_path, "m"), cpu_task(tmp_path)]
    rig = Rig(tmp_path, specs, ["c/m", ("c/t", "")], hosts=SHARE)
    rig.next_codes = [None]
    if forced is not None:
        rig.state.request_run_now(*forced)
    rig.tick()
    assert rig.start_models == ["", MODEL]
    assert rig.state.run_now_requested() is None


def test_a_cpu_job_starts_though_the_host_reads_for_a_model_run_now_overrun_the_tick(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """R36: a CPU job waits on nothing of the GPU side, a model job's pending `run-now` included."""
    specs = [task(tmp_path, "m"), cpu_task(tmp_path)]
    rig = Rig(tmp_path, specs, ["c/m", ("c/t", "")], hosts=SHARE)
    rig.next_codes = [None]
    rig.state.request_run_now("c/m", MODEL)
    monkeypatch.setattr(rig.d, "_read_hosts", lambda *_args: rig.d.overrun(TICK_BOUND_S))
    with pytest.raises(TickOverrun):
        rig.tick()
    assert rig.start_models == [""]
    assert rig.state.run_now_requested() == ("c/m", MODEL)  # still asked for at the next tick


def test_a_cpu_job_that_could_not_start_holds_no_share(tmp_path: Path) -> None:
    def start(spec: TaskSpec, *args: object) -> object:
        if spec.id == "a":
            raise FileNotFoundError("./job")
        return rig.start(spec, *args)  # type: ignore[arg-type]

    tight = {WORKSTATION: replace(WORKSTATION_ONLY[WORKSTATION], job_cpus=2, job_mem_gib=4)}
    specs = [cpu_task(tmp_path, name) for name in "ab"]
    rig = Rig(tmp_path, specs, [("c/a", ""), ("c/b", "")], hosts=tight, start=start)
    rig.next_codes = [None]
    rig.tick()
    assert [e.ref for e in rig.events("run-start")] == ["c/b", "c/a"]  # b started in a's place
    assert len(rig.handles) == 1


@pytest.mark.parametrize("cpu", [True, False])
def test_a_start_that_failed_counts_as_a_start_attempted(tmp_path: Path, cpu: bool) -> None:
    """For a CPU job as for a model job: the tick that tried a start shows no idle reason (D-072 lists it as left)."""

    def start(*_args: object) -> object:
        raise FileNotFoundError("./job")

    spec = cpu_task(tmp_path) if cpu else task(tmp_path, "t")
    rig = Rig(tmp_path, [spec], [("c/t", "" if cpu else MODEL)], hosts=SHARE, start=start)
    rig.state.set_idle_reason(T0, "no-ready-task")
    rig.tick()
    assert rig.handles == [] and rig.state.idle_reason() is None
    assert "could not start" in rig.events("refused")[0].detail


def scope_calls(rig: Rig, run_id: str) -> list[str]:
    """The systemctl verbs the dispatcher ran on one run's scope, in order."""
    runner = cast("RecordingRunner", rig.deps.host.run)
    return [call[2] for call in runner.calls if f"pastore-{run_id}.scope" in call]


def end_cpu_run(tmp_path: Path, code: int, **said: str) -> tuple[Rig, str]:
    """Run one CPU job to an end with `code`, systemd and the kernel log answering what `said` scripts; the rig and the run id."""
    rig = Rig(tmp_path, [cpu_task(tmp_path)], [("c/t", "")], hosts=SHARE)
    rig.next_codes = [None]
    rig.tick()
    run_id = rig.events("run-start")[0].detail.split()[0]
    runner = cast("RecordingRunner", rig.deps.host.run)
    for name, out in said.items():
        runner.results[name] = RecordingRunner.ok(out.replace("RUN", run_id))
    rig.handles[0].codes = [code]
    rig.tick()
    return rig, run_id


KERNEL_KILL = (
    "oom-kill:constraint=CONSTRAINT_MEMCG,task_memcg=/user.slice/pastore-RUN.scope,task=python\n"
)


@pytest.mark.parametrize(
    "said", [{"systemctl": "oom-kill\n"}, {"journalctl": KERNEL_KILL}], ids=["systemd", "kernel"]
)
def test_a_cpu_job_that_exits_ok_after_a_memory_kill_is_a_failed_run(
    tmp_path: Path, said: dict[str, str]
) -> None:
    """A wrapper can outlive the worker the kernel killed and still exit 0; its result is not read."""
    rig, run_id = end_cpu_run(tmp_path, 0, **said)
    assert rig.events("run-end")[0].detail == f"{run_id} failed 0 oom"
    assert rig.run_in_calls == []  # the reader never ran
    job = rig.state.get_job("c/t", "")
    assert job is not None and job.attempts == 1


def test_a_cpu_jobs_end_stops_what_it_left_in_its_scope_before_the_result_is_read(
    tmp_path: Path,
) -> None:
    order: list[str] = []

    def run_in(
        argv: Sequence[str], cwd: Path, env: Mapping[str, str]
    ) -> subprocess.CompletedProcess[str]:
        order.extend([*scope_calls(rig, rig.events("run-start")[0].detail.split()[0]), "reader"])
        return rig.run_in(argv, cwd, env)

    rig = Rig(tmp_path, [cpu_task(tmp_path)], [("c/t", "")], hosts=SHARE, run_in=run_in)
    rig.tick()
    rig.tick()
    run_id = rig.events("run-start")[0].detail.split()[0]
    assert rig.job_status("t", "") == "done"
    assert order == ["show", "kill", "reader"]
    assert scope_calls(rig, run_id) == ["show", "kill", "reset-failed"]


@pytest.mark.parametrize(
    ("recorded", "end", "read"), [("oom-kill", "failed 0 oom", 0), ("success", "done 0", 1)]
)
def test_a_stop_now_ends_an_ended_cpu_run_as_any_other_tick_would(
    tmp_path: Path, recorded: str, end: str, read: int
) -> None:
    """The wrapper had exited 0 when `stop --now` came: after a memory kill still a failed run, its result unread."""
    rig = Rig(tmp_path, [cpu_task(tmp_path)], [("c/t", "")], hosts=SHARE)
    rig.next_codes = [None]
    rig.tick()
    run_id = rig.events("run-start")[0].detail.split()[0]
    cast("RecordingRunner", rig.deps.host.run).results["systemctl"] = RecordingRunner.ok(recorded)
    rig.handles[0].codes = [0]
    rig.state.request_stop("now")
    assert rig.tick() is False
    assert rig.events("run-end")[0].detail == f"{run_id} {end}"
    assert len(rig.run_in_calls) == read
    assert scope_calls(rig, run_id) == ["show", "kill", "reset-failed"]


@pytest.mark.parametrize("code", [None, 1])
def test_a_stop_now_leaves_nothing_of_a_cpu_run_in_its_scope(
    tmp_path: Path, code: int | None
) -> None:
    """Still running, or ended badly a moment before: the run is `stopped`, and what is in its scope is killed."""
    rig = Rig(
        tmp_path, [cpu_task(tmp_path), task(tmp_path, "m")], [("c/t", ""), "c/m"], hosts=SHARE
    )
    rig.next_codes = [None]
    rig.tick()
    cpu_id, model_id = (e.detail.split()[0] for e in reversed(rig.events("run-start")))
    rig.handles[0].codes = [code]
    rig.state.request_stop("now")
    assert rig.tick() is False
    assert {e.detail.split()[1] for e in rig.events("run-end")} == {"stopped"}
    job = rig.state.get_job("c/t", "")
    assert job is not None and (job.status, job.attempts) == ("pending", 0)
    assert rig.handles[0].stopped is (code is None)
    assert scope_calls(rig, cpu_id) == ["kill", "reset-failed"]
    assert scope_calls(rig, model_id) == []  # a model job's scope is left to its handle's stop


def test_a_model_jobs_end_leaves_its_scope_alone(tmp_path: Path) -> None:
    rig = Rig(tmp_path, [task(tmp_path, "m")], ["c/m"])
    rig.tick()
    rig.tick()
    run_id = rig.events("run-start")[0].detail.split()[0]
    assert rig.job_status("m") == "done" and scope_calls(rig, run_id) == []


@pytest.mark.parametrize(
    "meminfo", [f"MemAvailable: {18 * 1024 * 1024} kB\n", "MemFree: 99999999 kB\n", None]
)
def test_a_cpu_job_waits_when_memory_is_low_or_unreadable(
    tmp_path: Path, meminfo: str | None
) -> None:
    def read_text(_path: Path) -> str:
        if meminfo is None:
            raise OSError("no meminfo")
        return meminfo

    low = replace(host(), read_text=read_text)
    rig = Rig(tmp_path, [cpu_task(tmp_path)], [("c/t", "")], hosts=SHARE, host=low)
    rig.tick()
    assert rig.handles == [] and rig.state.idle_reason() == "low-memory"


def test_a_running_cpu_jobs_memory_stays_reserved_on_later_ticks(tmp_path: Path) -> None:
    """20 GiB available: one 4 GiB job leaves the 15 GiB floor, a second would not, on any tick."""
    roomy = replace(host(), read_text=lambda _path: f"MemAvailable: {20 * 1024 * 1024} kB\n")
    specs = [cpu_task(tmp_path, name) for name in "ab"]
    rig = Rig(tmp_path, specs, [("c/a", ""), ("c/b", "")], hosts=SHARE, host=roomy)
    rig.next_codes = [None]
    for _ in range(3):
        rig.tick()
    assert len(rig.events("run-start")) == 1


def test_a_cpu_job_without_a_contract_pass_is_refused(tmp_path: Path) -> None:
    rig = Rig(tmp_path, [cpu_task(tmp_path)], [("c/t", "")], hosts=SHARE)
    rig.specs["t"] = cpu_task(tmp_path, fingerprint="fp-edited")
    rig.tick()
    assert rig.handles == []
    assert "no contract pass" in rig.events("refused")[0].detail


def test_a_running_cpu_job_takes_no_model_slot(tmp_path: Path) -> None:
    hosts = {WORKSTATION: replace(ONE_AT_A_TIME[WORKSTATION], job_cpus=4, job_mem_gib=8)}
    rig = Rig(
        tmp_path, [task(tmp_path, "m"), cpu_task(tmp_path)], [("c/t", ""), "c/m"], hosts=hosts
    )
    rig.next_codes = [None]
    rig.tick()
    rig.tick()
    assert rig.start_models == ["", MODEL]


def test_the_stop_file_holds_a_cpu_job(tmp_path: Path) -> None:
    rig = Rig(tmp_path, [cpu_task(tmp_path)], [("c/t", "")], hosts=SHARE)
    rig.paths.stop_file.write_text("")
    rig.tick()
    assert rig.handles == [] and rig.state.idle_reason() == "stopped"


def test_a_failed_cpu_job_is_charged_even_with_the_gateway_down(tmp_path: Path) -> None:
    net = FakeNet()

    def gateway_down(url: str, body: Mapping[str, object] | None, timeout_s: float) -> object:
        if url.endswith("/pastore/status"):
            raise urllib.error.URLError("refused")
        return net(url, body, timeout_s)

    specs = [task(tmp_path, "m"), cpu_task(tmp_path)]
    rig = Rig(tmp_path, specs, ["c/m", ("c/t", "")], hosts=SHARE, net=net, http_json=gateway_down)
    rig.next_codes = [1]
    rig.tick()
    rig.tick()
    ended = {e.ref: e.detail.split()[1] for e in rig.events("run-end")}
    assert ended == {"c/t": "failed", "c/m": "stopped"}  # the model job's end is the outage's
    job = rig.state.get_job("c/t", "")
    assert job is not None and job.attempts >= 1


def test_a_listing_that_does_not_match_the_task_kind_is_refused(tmp_path: Path) -> None:
    specs = [task(tmp_path, "m"), cpu_task(tmp_path)]
    rig = Rig(tmp_path, specs, [("c/m", ""), ("c/t", MODEL)], hosts=SHARE)
    rig.tick()
    assert rig.handles == []
    assert {e.ref: e.detail for e in rig.events("refused")} == {
        "c/m": "model '' is not in the manifest's models",
        "c/t": "a task with needs is listed without a model",
    }


@pytest.fixture
def env(tmp_path: Path) -> Env:
    made = Env(tmp_path)
    made.manifest.write_text("version: 1\ntasks:\n" + TASK + CPU_TASK)
    give_share(made, 4, 8)
    return made


def give_share(env: Env, cpus: int, mem_gib: int) -> None:
    text = env.policy.read_text()
    assert "context: 32768}" in text
    share = f"context: 32768, job_cpus: {cpus}, job_mem_gib: {mem_gib}}}"
    env.policy.write_text(text.replace("context: 32768}", share))


def pass_cpu_contract(env: Env) -> None:
    state = open_state(env.paths)
    state.record_contract_pass(
        "torra/tests", load_manifest(env.manifest, "torra")["tests"].fingerprint, T0
    )
    state.close()


def test_add_lists_a_cpu_job_by_its_task_after_its_contract(
    env: Env, capsys: pytest.CaptureFixture[str]
) -> None:
    assert env.run("add", "torra/tests", "--yes")[0] == 1
    assert "no passing contract test" in capsys.readouterr().err
    pass_cpu_contract(env)
    code, out = env.run("add", "torra/tests", "--yes")
    assert code == 0 and '+  - {task: "torra/tests"}' in out
    assert env.jobs() == (Pair("torra/tests"),)
    assert "torra/tests: unseen attempts=0 last_run=none\n" in env.run("status")[1]
    assert env.run("run-now", "torra/tests")[0] == 1
    assert "dispatcher-down" in capsys.readouterr().err  # it passed the listing and contract gates
    assert env.run("remove", "torra/tests", "--yes")[0] == 0 and env.jobs() == ()


def test_run_now_of_a_listed_cpu_job_needs_its_contract_pass(
    env: Env, capsys: pytest.CaptureFixture[str]
) -> None:
    env.policy.write_text(
        env.policy.read_text().replace("jobs: []", 'jobs:\n  - {task: "torra/tests"}')
    )
    assert env.jobs() == (Pair("torra/tests"),)
    assert env.run("run-now", "torra/tests")[0] == 1
    assert "no contract pass" in capsys.readouterr().err


@pytest.mark.parametrize("share", [None, (1, 8), (4, 3)])
def test_add_refuses_a_cpu_job_whose_needs_are_over_the_share(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], share: tuple[int, int] | None
) -> None:
    made = Env(tmp_path)
    made.manifest.write_text("version: 1\ntasks:\n" + TASK + CPU_TASK)
    if share is not None:
        give_share(made, *share)
    pass_cpu_contract(made)
    assert made.run("add", "torra/tests", "--yes")[0] == 1
    assert "over the share for jobs on workstation" in capsys.readouterr().err
    assert made.jobs() == ()


def test_run_now_refuses_a_cpu_job_that_is_not_listed(
    env: Env, capsys: pytest.CaptureFixture[str]
) -> None:
    pass_cpu_contract(env)
    assert env.run("run-now", "torra/tests")[0] == 1
    assert "torra/tests: not listed in policy.yaml" in capsys.readouterr().err


def test_the_contract_report_of_a_cpu_job_says_cut_while_running(
    env: Env, monkeypatch: pytest.MonkeyPatch
) -> None:
    def fake(spec: TaskSpec, *_args: object, **_kw: object) -> ContractResult:
        cut = ScenarioResult("stop", "r1", None, True, False, True, True)
        return ContractResult(spec.ref, spec.fingerprint, (cut,))

    monkeypatch.setattr(cli, "run_contract", fake)
    code, out = env.run("check", "--contract", "torra/tests")
    assert code == 0 and "cut_while_running=True" in out and "contacted" not in out
    code, out = env.run("check", "--contract", "torra/bench")
    assert code == 0 and "contacted=True" in out and "cut_while_running" not in out


@pytest.mark.parametrize("extra", [["--model", CLI_MODEL], ["--evidence", "EVIDENCE"]])
def test_add_refuses_a_model_or_evidence_for_a_cpu_job(
    env: Env, capsys: pytest.CaptureFixture[str], extra: list[str]
) -> None:
    pass_cpu_contract(env)
    args = [str(env.evidence) if a == "EVIDENCE" else a for a in extra]
    assert env.run("add", "torra/tests", *args, "--yes")[0] == 1
    assert "takes no --model and no --evidence" in capsys.readouterr().err
    assert env.jobs() == ()
