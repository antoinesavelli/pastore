"""R36, CPU jobs: the manifest's `needs`, a host's share for jobs, the task-only listing, the scope limits, the fit rule, the two contract scenarios, the dispatcher's placement, and the CLI.

Depends on: pastore.manifest, pastore.policy, pastore.runner, pastore.placement, pastore.contract, pastore.dispatcher (through tests.test_dispatcher's Rig), pastore.cli (through tests.test_cli's Env); real child processes for the contract, no systemd.
"""

import os
import signal
import subprocess
import sys
import textwrap
import time
import urllib.error
from collections.abc import Mapping, Sequence
from dataclasses import replace
from datetime import UTC, datetime
from functools import partial
from pathlib import Path
from typing import cast

import pytest

from pastore import contract
from pastore.checks import MIN_AVAILABLE_BYTES
from pastore.contract import CPU_SCENARIOS, OOM_BYTES, ContractResult, run_contract
from pastore.manifest import ManifestError, load_manifest
from pastore.placement import cpu_wait
from pastore.policy import PolicyError, parse_policy, render_policy, with_job_added
from pastore.runner import RunHandle, job_env, make_run_dir, scope_argv, start_run
from pastore.spec import GIB, WORKSTATION, Host, Needs, Pair, TaskSpec
from pastore.state import open_state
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
    return task(root, task_id, models=(), ollama_env="", model_env="", needs=NEEDS, **kw)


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


def test_a_cpu_job_is_started_with_its_needs_and_no_ollama_variables(tmp_path: Path) -> None:
    spec = cpu_task(tmp_path, argv=(sys.executable, "-c", "pass"), env={"MODE": "fast"})
    run_dir = make_run_dir(tmp_path / "runs", "r1")
    env = job_env(spec, run_dir, "http://gateway", "", {"PATH": "/usr/bin", "SECRET": "x"})
    assert env == {"PATH": "/usr/bin", "MODE": "fast", "PASTORE_RUN_DIR": str(run_dir.out)}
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
    """A runner standing in for systemd and the kernel log: `stop` ends the job; `set-property` sends it `squeeze` (the kernel's kill unless a test says otherwise) once `ready` exists, if one is named; the kernel log then names the squeezed scope while `logged`."""

    def __init__(self, handles: list[RunHandle]) -> None:
        self.handles = handles
        self.calls: list[list[str]] = []
        self.squeeze: int | None = signal.SIGKILL
        self.ready: Path | None = None
        self.logged = True
        self.scope = ""

    def __call__(self, argv: Sequence[str]) -> subprocess.CompletedProcess[str]:
        self.calls.append(list(argv))
        proc = cast("subprocess.Popen[bytes]", self.handles[-1].proc)
        out = ""
        if argv[:3] == ["systemctl", "--user", "stop"]:
            proc.terminate()
        elif "set-property" in argv:
            if self.squeeze is None:
                return subprocess.CompletedProcess(argv, 1, "", "refused")
            deadline = time.monotonic() + 10
            while (
                self.ready is not None and not self.ready.exists() and time.monotonic() < deadline
            ):
                time.sleep(0.02)
            self.scope = argv[4]
            proc.send_signal(self.squeeze)
        elif argv[0] == "journalctl" and self.scope and self.logged:
            cgroup = f"/user.slice/heavy-jobs.slice/{self.scope}"
            out = f"oom-kill:constraint=CONSTRAINT_MEMCG,oom_memcg={cgroup},task_memcg={cgroup},task=python,pid=1,uid=1000\n"
        return subprocess.CompletedProcess(argv, 0, out, "")


def cpu_contract(
    tmp_path: Path,
    body: str,
    monkeypatch: pytest.MonkeyPatch,
    **cut: object,
) -> tuple[ContractResult, list[TaskSpec], Cutter]:
    """Run the CPU contract over a tiny job script, the cut after 0.3 s and the time cap at the task's 1 s; `cut` sets the Cutter's fields."""
    monkeypatch.setattr(contract, "STOP_AFTER_S", 0.3)
    script = tmp_path / "job.py"
    prelude = "import os, pathlib, signal, time\n"
    prelude += 'out = pathlib.Path(os.environ["PASTORE_RUN_DIR"])\n'
    prelude += f"ready = pathlib.Path({str(tmp_path / 'ready')!r})\n"
    script.write_text(prelude + textwrap.dedent(body))
    spec = cpu_task(tmp_path, argv=(sys.executable, str(script)), timeout_s=1)
    handles: list[RunHandle] = []
    started: list[TaskSpec] = []
    cutter = Cutter(handles)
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
    scope, limit = f"pastore-{oom.run_id}.scope", f"MemoryMax={OOM_BYTES}"
    assert cutter.calls == [
        ["systemctl", "--user", "stop", f"pastore-{stop.run_id}.scope"],
        ["systemctl", "--user", "set-property", "--runtime", scope, limit],
        ["systemctl", "--user", "reset-failed", scope],
    ]


def test_the_cpu_contract_fails_a_job_that_leaves_a_result_when_cut(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    body = """
    (out / "partial.json").write_text("{}")
    ready.touch()
    time.sleep(30)
    """
    result, _, _ = cpu_contract(tmp_path, body, monkeypatch, ready=tmp_path / "ready")
    assert [(s.name, s.result_left, s.passed) for s in result.scenarios] == [
        ("stop", True, False),
        ("oom", True, False),
    ]


@pytest.mark.parametrize("leave", ["", '(out / "result.json").write_text("{}")'])
def test_the_cpu_contract_fails_a_job_that_ends_badly_by_itself(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, leave: str
) -> None:
    result, _, cutter = cpu_contract(tmp_path, f"{leave}\nraise SystemExit(3)", monkeypatch)
    assert [(s.exit_code, s.contacted, s.passed) for s in result.scenarios] == [
        (3, False, False),  # it never ran as far as the cut, so it showed nothing
        (3, False, False),
    ]
    assert cutter.calls == []


def test_a_job_that_ends_ok_before_the_cut_passes_both(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    result, _, cutter = cpu_contract(
        tmp_path, '(out / "result.json").write_text("{}")', monkeypatch
    )
    assert [(s.name, s.exit_code, s.passed) for s in result.scenarios] == [
        ("stop", 0, True),
        ("oom", 0, True),
    ]
    assert cutter.calls == []


SWALLOW = """
signal.signal(signal.SIGUSR1, lambda *_: os._exit(0))
ready.touch()
time.sleep(30)
"""


@pytest.mark.parametrize(("logged", "passed"), [(True, False), (False, True)])
def test_an_ok_end_after_the_squeeze_passes_only_without_a_memory_kill(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, logged: bool, passed: bool
) -> None:
    """A job that reports success although the kernel killed part of it fails; one that just finished passes."""
    cut = {"squeeze": signal.SIGUSR1, "ready": tmp_path / "ready", "logged": logged}
    result, _, cutter = cpu_contract(tmp_path, SWALLOW, monkeypatch, **cut)
    oom = result.scenarios[1]
    assert (oom.exit_code, oom.timed_out, oom.result_left, oom.passed) == (0, False, False, passed)
    assert cutter.calls[-1][0] == "journalctl"


def test_a_squeeze_systemd_refuses_fails_oom_and_stops_the_job(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    result, _, cutter = cpu_contract(tmp_path, "time.sleep(30)", monkeypatch, squeeze=None)
    assert outcomes(result) == [("stop", True, True), ("oom", True, False)]
    assert cutter.calls[-1][:3] == ["systemctl", "--user", "stop"]


def test_a_job_that_outlives_the_squeeze_is_stopped_at_the_time_cap(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    result, _, _ = cpu_contract(tmp_path, "time.sleep(30)", monkeypatch, squeeze=0)
    oom = result.scenarios[1]
    assert (oom.timed_out, oom.result_left, oom.passed) == (True, False, True)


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


def test_no_share_means_no_cpu_job_and_the_reason_is_no_fit(tmp_path: Path) -> None:
    rig = Rig(tmp_path, [cpu_task(tmp_path)], [("c/t", "")])
    rig.state.request_run_now("c/t", "")
    rig.tick()
    assert rig.handles == [] and rig.state.idle_reason() == "no-fit"
    assert rig.events("refused")[0].detail == ": run-now: no-fit"
    assert rig.state.run_now_requested() is None


@pytest.mark.parametrize("meminfo", [f"MemAvailable: {18 * 1024 * 1024} kB\n", None])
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
    return made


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


@pytest.mark.parametrize("extra", [["--model", CLI_MODEL], ["--evidence", "EVIDENCE"]])
def test_add_refuses_a_model_or_evidence_for_a_cpu_job(
    env: Env, capsys: pytest.CaptureFixture[str], extra: list[str]
) -> None:
    pass_cpu_contract(env)
    args = [str(env.evidence) if a == "EVIDENCE" else a for a in extra]
    assert env.run("add", "torra/tests", *args, "--yes")[0] == 1
    assert "takes no --model and no --evidence" in capsys.readouterr().err
    assert env.jobs() == ()
