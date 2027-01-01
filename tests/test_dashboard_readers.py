"""Reader tests: dashboard.yaml, each source's reading over fakes and tmp_path trees, the coding sessions' line, the last good reading, the 15 s limit per model server, and the database left untouched.

Depends on: pastore.dashboard.readers and .settings, pastore.dashboard.snapshot, pastore.policy, pastore.state; no real /proc, /sys, HTTP, nvidia-smi or state folder.
"""

import errno
import json
import re
import subprocess
import time
import urllib.error
from collections.abc import Callable, Mapping, Sequence
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from email.message import Message
from functools import partial
from pathlib import Path
from typing import Any

import pytest

from pastore.dashboard import readers
from pastore.dashboard.readers import (
    COMMAND_TIMEOUT_S,
    MEMINFO,
    OWN_CGROUP,
    STAT,
    VRAM_QUERY,
    Collector,
    Seams,
    live_collector,
)
from pastore.dashboard.settings import SettingsError, load_settings
from pastore.dashboard.shapes import (
    GIB,
    SESSIONS,
    CallQueue,
    GroupRule,
    GroupUsage,
    HostCaps,
    Inputs,
    Job,
    Limits,
    Reading,
    Settings,
)
from pastore.dashboard.snapshot import build_snapshot
from pastore.policy import PolicyError, load_policy
from pastore.spec import WORKSTATION, Level, SourceRule
from pastore.state import JobRow, RunRow, State, default_paths, open_state

NOW = datetime(2026, 1, 15, 12, 0, tzinfo=UTC)
EX = "executor"
WS_URL, EX_URL, FRONT = "http://ws.test:11435", "http://ex.test:11436", "http://127.0.0.1:11434"
STATUS_URL = FRONT + "/pastore/status"
JOBS = Path("user.slice/user-1000.slice/user@1000.service/heavy.slice/heavy-jobs.slice")
MIB = 1024**2
QUEUED = {"reins": 0, "webui": 0, "coding": 2, "corsu": 0, "routine": 1, "batch": 0}
SHAPE = {
    "model_info": {
        "general.architecture": "llama",
        "llama.block_count": 10,
        "llama.attention.head_count_kv": 8,
        "llama.attention.key_length": 64,
    }
}
KV = 2 * 10 * 8 * 64 * 1000 * 2  # one slot at the hosts' context of 1000 tokens
POLICY = """
version: 2
hosts:
  workstation: {{url: "{ws}", vram_gib: 23.5, max_models: 1, parallel: 1, context: 1000, job_cpus: 4, job_mem_gib: 8}}
  executor: {{url: "{ex}", vram_gib: 7.5, max_models: 2, parallel: 2, context: 1000}}
sources:
  - {{level: batch, cgroup: ["pastore-*.scope"]}}
consumers: {{demo: "{manifest}"}}
jobs:
  - {{task: demo/bench, model: alpha, evidence: /e.json, sha256: "{sha}"}}
  - {{task: demo/bench, model: "beta:8b", evidence: /e.json, sha256: "{sha}"}}
  - {{task: demo/tests}}
"""
MANIFEST = """
version: 1
tasks:
  - id: tests
    kind: tests
    resumable: true
    argv: [./run.sh]
    cwd: .
    timeout: 5m
    reader: {run: [./read.sh]}
    needs: {cpus: 2, mem_gib: 3}
"""


def at(seconds: float) -> datetime:
    return NOW + timedelta(seconds=seconds)


def http_error(code: int) -> urllib.error.HTTPError:
    return urllib.error.HTTPError("http://x", code, "no", Message(), None)


class World:
    """One pretend machine: files under tmp_path, scripted HTTP answers and a scripted nvidia-smi."""

    def __init__(self, tmp_path: Path) -> None:
        self.root = tmp_path / "cgroup"
        self.root.mkdir()
        self.paths = default_paths(tmp_path / "home")
        self.manifest = tmp_path / "gpu-tasks.yaml"
        self.manifest.write_text(MANIFEST)
        self.policy = tmp_path / "policy.yaml"
        self.policy.write_text(
            POLICY.format(ws=WS_URL, ex=EX_URL, manifest=self.manifest, sha="0" * 64)
        )
        self.files: dict[Path, str | OSError] = {
            OWN_CGROUP: "0::/user.slice/user-1000.slice/user@1000.service/app.slice/dash.service\n",
            MEMINFO: "MemTotal:       1000 kB\nMemFree:         1 kB\nMemAvailable:    400 kB\n",
            STAT: self.stat(busy=0, idle=0),
        }
        self.answers: dict[str, object] = {STATUS_URL: self.status()}
        for url in (WS_URL, EX_URL):
            self.answers[url + "/api/version"] = {"version": "1"}
            self.answers[url + "/api/tags"] = {
                "models": [{"name": "alpha:latest", "size": 1000}, {"name": "beta:8b", "size": 500}]
            }
            self.answers[url + "/api/ps"] = {"models": []}
            self.answers[url + "/api/show"] = SHAPE
        self.asked: list[tuple[str, object, float]] = []
        self.gpu: subprocess.CompletedProcess[str] | Exception = subprocess.CompletedProcess(
            [], 0, "20070, 24576\n", ""
        )
        self.commands: list[tuple[list[str], float]] = []
        self.sessions: set[str] = set()
        self.session_rules: Sequence[SourceRule] = ()

    @staticmethod
    def stat(busy: int, idle: int) -> str:
        """Four CPUs; the busy ticks are split over user and system, the idle ones over idle and I/O wait."""
        whole = f"cpu  {busy // 2} 0 {busy - busy // 2} {idle // 2} {idle - idle // 2} 0 0 0 7 7\n"
        return whole + "".join(f"cpu{n} 1 0 1 1 1 0 0 0 0 0\n" for n in range(4)) + "intr 5\n"

    @staticmethod
    def status(**changes: object) -> dict[str, object]:
        entry = {"slots": 1, "in_flight": 1, "queued": QUEUED, "oldest_wait_s": 12.5, **changes}
        return {"hosts": {WORKSTATION: entry}, "started_at": NOW.isoformat()}

    def http(self, url: str, body: Mapping[str, object] | None, timeout_s: float) -> object:
        self.asked.append((url, body, timeout_s))
        answer = self.answers[url]
        if isinstance(answer, Exception):
            raise answer
        return answer

    def run(self, argv: Sequence[str], timeout_s: float) -> subprocess.CompletedProcess[str]:
        self.commands.append((list(argv), timeout_s))
        if isinstance(self.gpu, Exception):
            raise self.gpu
        return self.gpu

    def coding_cgroups(self, rules: Sequence[SourceRule]) -> set[str]:
        self.session_rules = rules
        return self.sessions

    def know_sessions(self) -> None:
        """Give the policy the rule that says what a coding session is."""
        text = self.policy.read_text()
        rule = "  - {level: coding, ancestor: [claude]}\nconsumers:"
        self.policy.write_text(text.replace("consumers:", rule))

    def read_text(self, path: Path) -> str:
        if path in self.files:
            text = self.files[path]
            if isinstance(text, OSError):
                raise text
            return text
        assert path.is_relative_to(self.root), f"a read outside the pretend machine: {path}"
        return path.read_text()

    def cgroup(self, name: str | Path, usec: int, mem: int | None) -> Path:
        path = self.root / name
        path.mkdir(parents=True, exist_ok=True)
        (path / "cpu.stat").write_text(f"usage_usec {usec}\nuser_usec 1\nsystem_usec 2\n")
        if mem is not None:
            (path / "memory.current").write_text(f"{mem}\n")
        return path

    def write_state(self, *runs: RunRow, jobs: Sequence[JobRow] = ()) -> None:
        state = open_state(self.paths)
        for job in jobs:
            state.upsert_job(job)
        for run in runs:
            state.insert_run(run)
        state.close()

    def collector(self, **settings: Any) -> Collector:
        seams = Seams(
            policy=lambda: load_policy(self.policy),
            open_state=partial(open_state, self.paths, readonly=True),
            http_json=self.http,
            run=self.run,
            read_text=self.read_text,
            glob_dirs=readers._glob_dirs,
            coding_cgroups=self.coding_cgroups,
            cgroup_root=self.root,
        )
        return Collector(seams, Settings(**settings))

    def asked_at(self, url: str) -> int:
        """How many requests reached one model server."""
        return sum(asked.startswith(url) for asked, _, _ in self.asked)


@pytest.fixture
def world(tmp_path: Path) -> World:
    return World(tmp_path)


def run_row(run_id: str, ref: str = "demo/tests", model: str = "", **changes: Any) -> RunRow:
    row = RunRow(run_id, ref, model, WORKSTATION, "f", "running", at(-600).isoformat())
    return replace(row, **changes)


def value[T](reading: Reading[T]) -> T:
    assert reading.value is not None, reading.reason
    return reading.value


def group(inputs: Inputs, index: int = 0) -> GroupUsage:
    return value(inputs.groups[index].usage)


# dashboard.yaml


def test_no_path_a_missing_file_and_a_file_of_comments_give_the_defaults(tmp_path: Path) -> None:
    comments = tmp_path / "comments.yaml"
    comments.write_text("# gateway_url: http://127.0.0.1:1\n")
    assert load_settings(None) == Settings()
    assert load_settings(tmp_path / "absent.yaml") == Settings()
    assert load_settings(comments) == Settings()


def test_every_setting_is_read(tmp_path: Path) -> None:
    path = tmp_path / "dashboard.yaml"
    path.write_text(
        "gateway_url: http://127.0.0.1:9999/\nnames: [Dash.example.ts.net]\ngroups:\n"
        "  - name: coding sessions\n"
        "    cgroups: ['system.slice/watched-*.service', 'user.slice/a\\x2db@1.service']\n"
        "executor_ssh: second-host\nlimits: {waiting_minutes: 90, over_ask_percent: 0}\n"
    )
    assert load_settings(path) == Settings(
        gateway_url="http://127.0.0.1:9999",
        names=("dash.example.ts.net",),
        groups=(
            GroupRule(
                "coding sessions",
                ("system.slice/watched-*.service", "user.slice/a\\x2db@1.service"),
            ),
        ),
        executor_ssh="second-host",
        limits=Limits(waiting_minutes=90, over_ask_percent=0),
    )


def test_without_an_alias_the_second_machine_is_not_read_and_each_limit_has_a_default(
    tmp_path: Path,
) -> None:
    assert Settings().executor_ssh == "" and Settings().limits == Limits(360, 10)
    path = tmp_path / "dashboard.yaml"
    path.write_text("limits: {waiting_minutes: 5}\n")
    assert load_settings(path) == Settings(limits=Limits(waiting_minutes=5))


@pytest.mark.parametrize(
    "alias",
    [
        "-v",
        "-oProxyCommand=x",
        "",
        "a b",
        "user@host",
        "a/b",
        "a;b",
        "$(x)",
        "host:22",
        "a\nb",
        "h" * 65,
        5,
    ],
)
def test_an_alias_that_is_not_a_plain_name_is_refused(tmp_path: Path, alias: object) -> None:
    path = tmp_path / "dashboard.yaml"
    path.write_text(f"executor_ssh: {json.dumps(alias)}\n")
    with pytest.raises(SettingsError, match="executor_ssh must be an ssh alias"):
        load_settings(path)


def test_a_group_may_not_take_the_name_of_the_pages_own_sessions_line(tmp_path: Path) -> None:
    path = tmp_path / "dashboard.yaml"
    path.write_text(f"groups:\n  - {{name: {SESSIONS}, cgroups: [a.slice]}}\n")
    with pytest.raises(SettingsError, match="the page's own line"):
        load_settings(path)


def test_an_invalid_file_names_every_problem_at_once(tmp_path: Path) -> None:
    path = tmp_path / "dashboard.yaml"
    path.write_text(
        "gateway: x\ngateway_url: https://example.com\nnames: ['a b']\ngroups:\n"
        "  - {name: g, cgroups: [/abs], extra: 1}\n  - {name: h}\n"
    )
    with pytest.raises(SettingsError) as raised:
        load_settings(path)
    for part in ("'gateway'", "gateway_url", "'a b'", "'/abs'", "'extra'", "groups[1]", "cgroups"):
        assert part in str(raised.value)


@pytest.mark.parametrize(
    "pattern",
    [
        "/abs",
        "../up",
        "a/../b",
        "a/./b",
        "a//b",
        "a/",
        "",
        "**",
        "a/**/b",
        "a?b",
        "a[bc]",
        "a b",
        5,
    ],
)
def test_a_cgroup_path_that_could_leave_the_root_or_walk_it_is_refused(
    tmp_path: Path, pattern: object
) -> None:
    path = tmp_path / "dashboard.yaml"
    path.write_text(f"groups: [{{name: g, cgroups: [{pattern!r}]}}]\n")
    with pytest.raises(SettingsError, match="cgroup root"):
        load_settings(path)


@pytest.mark.parametrize(
    "text",
    [
        "[a, b]",
        "groups: {name: g}",
        "groups: [{name: g, cgroups: []}]",
        "groups: [{name: '<b>', cgroups: [a]}]",
        "groups: [{name: g, cgroups: [a]}, {name: g, cgroups: [b]}]",
        "gateway_url: http://127.0.0.1:99999",
        "gateway_url: http://user:pw@127.0.0.1:1",
        "names: dash",
        "names: [&n a, *n]",
        "names: [",
        "limits: 5",
        "limits: {waiting_minutes: 0}",
        "limits: {waiting_minutes: 1.5}",
        "limits: {over_ask_percent: -1}",
        "limits: {over_ask_percent: true}",
        "limits: {waiting: 5}",
    ],
)
def test_a_malformed_file_is_refused(tmp_path: Path, text: str) -> None:
    path = tmp_path / "dashboard.yaml"
    path.write_text(text)
    with pytest.raises(SettingsError):
        load_settings(path)


def test_an_unreadable_file_is_an_error_and_not_the_defaults(tmp_path: Path) -> None:
    with pytest.raises(SettingsError, match="cannot read"):
        load_settings(tmp_path)


# hosts and state


def test_hosts_come_from_the_policy(world: World) -> None:
    assert world.collector().collect(NOW).hosts == (
        HostCaps(WORKSTATION, int(23.5 * GIB), 1, 4, 8 * GIB),
        HostCaps(EX, int(7.5 * GIB), 2, 0, 0),
    )


def test_every_listed_pair_is_a_job_with_its_row_or_unseen_without_one(world: World) -> None:
    ready = at(-60).isoformat()
    world.write_state(
        jobs=[
            JobRow("demo/bench", "alpha", "f", "blocked"),
            JobRow("demo/tests", "", "f", "pending", ready_since=ready),
            JobRow("demo/gone", "unlisted", "f", "pending"),
        ]
    )
    reading = world.collector().collect(NOW).state
    assert reading.read_at == NOW
    assert value(reading).jobs == (
        Job("demo/bench", "alpha:latest", "blocked"),
        Job("demo/bench", "beta:8b", "unseen"),
        Job("demo/tests", "", "pending", at(-60), cpus=2, mem_bytes=3 * GIB),
    )


def test_a_broken_manifest_leaves_the_cpu_ask_unknown_and_the_rest_read(world: World) -> None:
    world.write_state()
    world.manifest.write_text("version: 7\n")
    job = value(world.collector().collect(NOW).state).jobs[2]
    assert (job.ref, job.cpus, job.mem_bytes) == ("demo/tests", None, None)


def test_running_runs_are_listed_and_recent_holds_the_latest_ended_runs(world: World) -> None:
    """A pair's earlier failures stay listed while its next run is going."""

    def ended(seconds: float) -> dict[str, str]:
        return {"status": "ok", "ended_at": at(seconds).isoformat()}

    world.write_state(
        run_row("a1", "demo/bench", "alpha", started_at=at(-900).isoformat(), **ended(-800)),
        run_row("a2", "demo/bench", "alpha", started_at=at(-700).isoformat(), **ended(-100)),
        run_row("b1", "demo/bench", "beta:8b", started_at=at(-600).isoformat(), **ended(-50)),
        run_row("t1", started_at=at(-500).isoformat(), **ended(-400)),
        run_row("t2", started_at=at(-300).isoformat()),
    )
    view = value(world.collector().collect(NOW).state)
    assert [(r.run_id, r.model, r.started_at) for r in view.running] == [("t2", "", at(-300))]
    assert [(r.run_id, r.model, r.ended_at) for r in view.recent] == [
        ("b1", "beta:8b", at(-50)),
        ("a2", "alpha:latest", at(-100)),
        ("t1", "", at(-400)),
        ("a1", "alpha:latest", at(-800)),
    ]


def test_the_dispatchers_last_heartbeat_and_idle_reason_are_read(world: World) -> None:
    world.write_state()
    assert value(world.collector().collect(NOW).state).beat is None
    state = open_state(world.paths)
    state.heartbeat(at(-7))
    state.set_idle_reason(at(-7), "no-fit")
    state.close()
    view = value(world.collector().collect(NOW).state)
    assert (view.beat, view.idle) == (at(-7), "no-fit")


def test_at_most_ten_recent_runs_are_kept(world: World) -> None:
    text = world.policy.read_text()
    row = f'  - {{task: demo/bench, model: "m:%d", evidence: /e.json, sha256: "{"0" * 64}"}}\n'
    world.policy.write_text(text + "".join(row % n for n in range(12)))
    world.write_state(
        *(
            run_row(f"r{n}", "demo/bench", f"m:{n}", status="ok", ended_at=at(-n).isoformat())
            for n in range(12)
        )
    )
    recent = value(world.collector().collect(NOW).state).recent
    assert [run.run_id for run in recent] == [f"r{n}" for n in range(10)]


def test_a_missing_database_is_unread_with_a_reason_and_is_not_created(world: World) -> None:
    reading = world.collector().collect(NOW).state
    assert reading.value is None and "missing" in reading.reason
    assert not world.paths.state_dir.exists()


def test_a_policy_that_cannot_be_read_leaves_the_other_sources_read(world: World) -> None:
    world.policy.write_text("version: 7")
    inputs = world.collector().collect(NOW)
    assert inputs.hosts == () and inputs.state == Reading(reason="policy not readable")
    assert inputs.calls.value and inputs.usage[WORKSTATION].value


def test_invariant_a_hundred_collections_leave_the_database_file_untouched(world: World) -> None:
    world.write_state(run_row("r1"), jobs=[JobRow("demo/tests", "", "f", "running")])
    before = (world.paths.db.read_bytes(), world.paths.db.stat().st_mtime_ns)
    collector = world.collector()
    for second in range(100):
        assert collector.collect(at(second)).state.read_at == at(second)
    assert (world.paths.db.read_bytes(), world.paths.db.stat().st_mtime_ns) == before
    names = {path.name for path in world.paths.state_dir.iterdir()}
    assert names <= {"state.db", "state.db-wal", "state.db-shm"}


def test_the_database_is_closed_after_a_failed_read_too(
    world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    world.write_state(run_row("r1", started_at="2026-01-15T12:00:00"))
    closed: list[bool] = []
    real = State.close

    def close(self: State) -> None:
        closed.append(True)
        real(self)

    monkeypatch.setattr(State, "close", close)
    assert world.collector().collect(NOW).state == Reading(reason="unexpected content")
    assert closed == [True]


# the front door's counts


def test_the_front_doors_counts_are_read_per_host(world: World) -> None:
    reading = world.collector().collect(NOW).calls
    assert reading == Reading({WORKSTATION: CallQueue(1, 1, QUEUED, 12.5)}, NOW)
    assert [call for call in world.asked if call[0] == STATUS_URL] == [
        (STATUS_URL, None, readers.PROBE_TIMEOUT_S)
    ]


@pytest.mark.parametrize(
    "answer",
    [
        [],
        {},
        {"hosts": []},
        {"hosts": {WORKSTATION: 3}},
        World.status(slots="1"),
        World.status(in_flight=True),
        World.status(in_flight=-1),
        World.status(queued=[1]),
        World.status(queued={"coding": 1.5}),
        World.status(oldest_wait_s="12"),
        World.status(oldest_wait_s=float("nan")),
        World.status(oldest_wait_s=float("inf")),
        {"hosts": {WORKSTATION: {"slots": 1, "in_flight": 0, "queued": {}}}},
    ],
)
def test_a_status_page_of_another_shape_is_unread(world: World, answer: object) -> None:
    world.answers[STATUS_URL] = answer
    assert world.collector().collect(NOW).calls == Reading(reason="unexpected answer")


@pytest.mark.parametrize(
    ("failure", "reason"),
    [
        (urllib.error.URLError(ConnectionRefusedError(111, "/home/x")), "connection refused"),
        (TimeoutError("http://secret"), "timed out"),
        (http_error(403), "answered HTTP 403"),
        (ValueError("token=abc"), "unexpected content"),
        (RuntimeError("/home/x"), "RuntimeError"),
    ],
)
def test_a_failure_becomes_a_short_reason_without_its_own_text(
    world: World, failure: Exception, reason: str
) -> None:
    world.answers[STATUS_URL] = failure
    assert world.collector().collect(NOW).calls == Reading(reason=reason)


# model servers


def test_asks_are_the_dispatchers_need_and_loaded_is_graphics_memory(world: World) -> None:
    world.answers[EX_URL + "/api/ps"] = {
        "models": [
            {"name": "alpha", "size": 9000, "size_vram": 8000, "context_length": 1000},
            {"name": "other:1b", "size": 70, "size_vram": 60, "context_length": 1000},
        ]
    }
    inputs = world.collector().collect(NOW)
    here, there = value(inputs.models[WORKSTATION]), value(inputs.models[EX])
    assert here.loaded == {}
    assert here.asks == {"alpha:latest": 1200 + GIB + KV, "beta:8b": 600 + GIB + KV}
    assert there.loaded == {"alpha:latest": 8000, "other:1b": 60}
    assert there.asks == {"alpha:latest": 9000, "beta:8b": 600 + GIB + 2 * KV, "other:1b": 70}


def test_a_loaded_model_asks_its_loaded_size_at_any_context_as_the_dispatcher_does(
    world: World,
) -> None:
    """Only a size seen at the host's own context is remembered once the model is unloaded."""
    collector = world.collector()

    def ask(seconds: float, *loaded: dict[str, object]) -> int | None:
        world.answers[WS_URL + "/api/ps"] = {"models": list(loaded)}
        return value(collector.collect(at(seconds)).models[WORKSTATION]).asks["alpha:latest"]

    alpha = {"name": "alpha", "size": 9000, "size_vram": 8000}
    estimate = 1200 + GIB + KV
    assert ask(0, {**alpha, "context_length": 5}) == 9000
    assert ask(15) == estimate
    assert ask(30, {**alpha, "context_length": 1000}) == 9000
    assert ask(45) == 9000


def test_an_ask_is_unknown_without_the_model_or_its_kv_shape(world: World) -> None:
    world.answers[WS_URL + "/api/tags"] = {"models": [{"name": "alpha", "size": 1000}]}
    world.answers[WS_URL + "/api/show"] = {"model_info": {}}
    asks = value(world.collector().collect(NOW).models[WORKSTATION]).asks
    assert asks == {"alpha:latest": None, "beta:8b": None}


def test_the_ask_of_a_model_that_was_deleted_becomes_unknown(world: World) -> None:
    """Also for one seen loaded before: the dispatcher has no facts for a model the host no longer has."""
    world.answers[WS_URL + "/api/ps"] = {
        "models": [{"name": "beta:8b", "size": 900, "size_vram": 800, "context_length": 1000}]
    }
    collector = world.collector()
    assert value(collector.collect(NOW).models[WORKSTATION]).asks["beta:8b"] == 900
    world.answers[WS_URL + "/api/ps"] = {"models": []}
    world.answers[WS_URL + "/api/tags"] = {"models": [{"name": "alpha", "size": 1000}]}
    models = value(collector.collect(at(15)).models[WORKSTATION])
    assert models.asks["beta:8b"] is None and models.estimates["beta:8b"] is None


def test_the_estimate_is_kept_beside_the_measured_need_of_a_loaded_model(world: World) -> None:
    world.answers[WS_URL + "/api/ps"] = {
        "models": [{"name": "alpha", "size": 9000, "size_vram": 4000, "context_length": 1000}]
    }
    models = value(world.collector().collect(NOW).models[WORKSTATION])
    assert (models.loaded["alpha:latest"], models.asks["alpha:latest"]) == (4000, 9000)
    assert models.estimates == {"alpha:latest": 1200 + GIB + KV, "beta:8b": 600 + GIB + KV}


def test_a_model_pulled_again_at_another_size_has_its_shape_asked_again(world: World) -> None:
    collector = world.collector()
    collector.collect(NOW)
    world.answers[WS_URL + "/api/tags"] = {
        "models": [{"name": "alpha:latest", "size": 2000}, {"name": "beta:8b", "size": 500}]
    }
    world.answers[WS_URL + "/api/show"] = {
        "model_info": {**SHAPE["model_info"], "llama.block_count": 20}
    }
    models = value(collector.collect(at(15)).models[WORKSTATION])
    assert models.estimates == {"alpha:latest": 2400 + GIB + 2 * KV, "beta:8b": 600 + GIB + KV}


def test_a_policy_that_does_not_load_stops_the_live_collector(tmp_path: Path) -> None:
    with pytest.raises(PolicyError):
        live_collector(tmp_path / "absent.yaml", Settings(), tmp_path / "home")


def test_invariant_a_model_server_is_asked_at_most_once_in_15_seconds(world: World) -> None:
    collector = world.collector()
    first = collector.collect(NOW).models
    once = {url: world.asked_at(url) for url in (WS_URL, EX_URL)}
    for second in (1, 5, 14.9):
        assert collector.collect(at(second)).models == first
    assert {url: world.asked_at(url) for url in (WS_URL, EX_URL)} == once
    again = collector.collect(at(15)).models
    assert {reading.read_at for reading in again.values()} == {at(15)}
    collector.collect(at(16))
    # the second round: tags and ps, and the version probe of the executor; no /api/show again
    assert world.asked_at(WS_URL) == once[WS_URL] + 2
    assert world.asked_at(EX_URL) == once[EX_URL] + 3


def test_callers_at_the_same_moment_share_one_ask(
    world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    real = world.http

    def slow(url: str, body: Mapping[str, object] | None, timeout_s: float) -> object:
        time.sleep(0.01)
        return real(url, body, timeout_s)

    monkeypatch.setattr(world, "http", slow)
    collector = world.collector()
    with ThreadPoolExecutor(4) as pool:
        list(pool.map(collector.collect, [NOW] * 4))
    assert world.asked_at(WS_URL + "/api/tags") == 1


def test_a_failing_model_server_is_not_asked_more_often(world: World) -> None:
    world.answers[WS_URL + "/api/tags"] = TimeoutError()
    collector = world.collector()
    for second in range(15):
        assert collector.collect(at(second)).models[WORKSTATION] == Reading(reason="timed out")
    assert world.asked_at(WS_URL) == 1


def test_each_kv_shape_is_asked_once_for_the_life_of_the_collector(world: World) -> None:
    collector = world.collector()
    for second in range(0, 90, 15):
        collector.collect(at(second))
    shows = [(url, body) for url, body, _ in world.asked if url.endswith("/api/show")]
    assert shows == [
        (url + "/api/show", {"model": name})
        for url in (WS_URL, EX_URL)
        for name in ("alpha:latest", "beta:8b")
    ]


def test_a_model_whose_shape_is_refused_stays_unknown_until_a_later_round(world: World) -> None:
    world.answers[WS_URL + "/api/show"] = http_error(500)
    collector = world.collector()
    reading = collector.collect(NOW).models[WORKSTATION]
    assert value(reading).asks == {"alpha:latest": None, "beta:8b": None}
    assert world.asked_at(WS_URL + "/api/show") == 2
    world.answers[WS_URL + "/api/show"] = SHAPE
    assert None not in value(collector.collect(at(15)).models[WORKSTATION]).asks.values()


def test_a_host_lost_while_its_shapes_are_asked_is_not_waited_for_per_model(world: World) -> None:
    world.answers[WS_URL + "/api/show"] = TimeoutError()
    assert world.collector().collect(NOW).models[WORKSTATION].value is not None
    assert world.asked_at(WS_URL + "/api/show") == 1


def test_an_unreachable_executor_is_unread_and_only_probed(world: World) -> None:
    world.answers[EX_URL + "/api/version"] = ConnectionRefusedError()
    inputs = world.collector().collect(NOW)
    assert inputs.models[EX] == Reading(reason="executor-down")
    assert world.asked_at(EX_URL) == 1
    assert inputs.models[WORKSTATION].value is not None


# this machine's use


def test_this_machines_use_needs_a_second_reading_for_its_cpus(world: World) -> None:
    collector = world.collector()
    first = value(collector.collect(NOW).usage[WORKSTATION])
    assert first.cpus is None and first.cpu_count == 4
    assert (first.mem_used_bytes, first.mem_total_bytes) == (600 * 1024, 1000 * 1024)
    assert (first.vram_used_bytes, first.vram_total_bytes) == (20070 * MIB, 24576 * MIB)
    world.files[STAT] = world.stat(busy=300, idle=100)
    assert value(collector.collect(at(3)).usage[WORKSTATION]).cpus == 3.0
    world.files[STAT] = world.stat(busy=400, idle=400)
    assert value(collector.collect(at(6)).usage[WORKSTATION]).cpus == 1.0
    world.files[STAT] = world.stat(busy=900, idle=900)
    assert value(collector.collect(at(67)).usage[WORKSTATION]).cpus is None
    world.files[STAT] = world.stat(busy=1000, idle=1200)
    assert value(collector.collect(at(127)).usage[WORKSTATION]).cpus == 1.0
    assert world.commands == [(list(VRAM_QUERY), COMMAND_TIMEOUT_S)] * 5


@pytest.mark.parametrize(
    "gpu",
    [
        subprocess.CompletedProcess([], 9, "1, 2\n", "driver mismatch"),
        subprocess.CompletedProcess([], 0, "", ""),
        subprocess.CompletedProcess([], 0, "[N/A], 24576\n", ""),
        subprocess.CompletedProcess([], 0, "5\n", ""),
        subprocess.TimeoutExpired("nvidia-smi", 5),
        FileNotFoundError(),
    ],
)
def test_a_failing_nvidia_smi_leaves_only_the_graphics_memory_unknown(
    world: World, gpu: subprocess.CompletedProcess[str] | Exception
) -> None:
    world.gpu = gpu
    use = value(world.collector().collect(NOW).usage[WORKSTATION])
    assert (use.vram_used_bytes, use.vram_total_bytes) == (None, None)
    assert use.mem_total_bytes == 1000 * 1024


@pytest.mark.parametrize("path", [MEMINFO, STAT])
def test_a_proc_file_without_its_figures_is_unread(world: World, path: Path) -> None:
    world.files[path] = "cpu 1 2\nMemTotal: 5 kB\n"
    reading = world.collector().collect(NOW).usage[WORKSTATION]
    assert reading.value is None and reading.reason.endswith("figures not readable")


def test_the_executors_use_is_absent(world: World) -> None:
    assert world.collector().collect(NOW).usage.keys() == {WORKSTATION}


# the jobs' own scopes


def test_a_runs_own_scope_gives_its_use_and_its_cpus_from_the_second_reading(world: World) -> None:
    world.write_state(run_row("r1"), run_row("r2"), run_row("far", host=EX))
    world.cgroup(JOBS / "pastore-r1.scope", 1_000_000, 500)
    world.cgroup(JOBS / "pastore-far.scope", 1, 1)
    collector = world.collector()
    assert collector.collect(NOW).job_usage == {"r1": Reading(GroupUsage(None, 500), NOW)}
    world.cgroup(JOBS / "pastore-r1.scope", 7_000_000, 600)
    assert collector.collect(at(4)).job_usage == {"r1": Reading(GroupUsage(1.5, 600), at(4))}
    world.cgroup(JOBS / "pastore-r1.scope", 99_000_000, 600)
    assert collector.collect(at(65)).job_usage == {"r1": Reading(GroupUsage(None, 600), at(65))}


def test_a_scope_that_ends_or_cannot_be_read_is_absent_not_last_good(world: World) -> None:
    world.write_state(run_row("r1"))
    path = world.cgroup(JOBS / "pastore-r1.scope", 1, 500)
    collector = world.collector()
    assert "r1" in collector.collect(NOW).job_usage
    world.files[path / "memory.current"] = OSError(errno.ENODEV, "gone")
    assert collector.collect(at(1)).job_usage == {}
    world.files[path / "cpu.stat"] = PermissionError()
    assert collector.collect(at(2)).job_usage == {}


@pytest.mark.parametrize("own", ["0::/system.slice/dash.service\n", FileNotFoundError()])
def test_without_a_user_manager_no_job_is_measured(world: World, own: str | OSError) -> None:
    world.write_state(run_row("r1"))
    world.cgroup(JOBS / "pastore-r1.scope", 1, 500)
    world.files[OWN_CGROUP] = own
    assert world.collector().collect(NOW).job_usage == {}


# the groups outside pastore


def test_a_group_sums_every_cgroup_it_matches(world: World) -> None:
    rule = GroupRule("watched", ("system.slice/watched-*.service", "system.slice/one.service"))
    world.cgroup("system.slice/watched-a.service", 0, 100)
    world.cgroup("system.slice/watched-b.service", 5_000_000, 20)
    world.cgroup("system.slice/one.service", 0, 3)
    world.cgroup("system.slice/other.service", 0, 4000)
    collector = world.collector(groups=(rule,))
    first = collector.collect(NOW)
    assert (first.groups[0].name, first.groups[0].host) == ("watched", WORKSTATION)
    assert group(first) == GroupUsage(None, 123)
    world.cgroup("system.slice/watched-a.service", 2_000_000, 100)
    world.cgroup("system.slice/watched-b.service", 9_000_000, 20)
    assert group(collector.collect(at(2))) == GroupUsage(3.0, 123)


def test_a_group_counts_a_cgroup_and_the_ones_under_it_once(world: World) -> None:
    world.cgroup("a.slice", 0, 100)
    world.cgroup("a.slice/x.service", 0, 60)
    collector = world.collector(groups=(GroupRule("a", ("a.slice/*", "a.slice", "a.slic*")),))
    assert group(collector.collect(NOW)).mem_bytes == 100


def test_a_cgroup_that_comes_goes_or_restarts_never_bends_the_groups_cpus(world: World) -> None:
    gone = world.cgroup("s/a", 900_000_000, 1)
    world.cgroup("s/b", 50_000_000, 1)
    collector = world.collector(groups=(GroupRule("s", ("s/*",)),))
    collector.collect(NOW)
    for name in ("cpu.stat", "memory.current"):
        (gone / name).unlink()
    gone.rmdir()
    world.cgroup("s/b", 1_000_000, 1)  # restarted: its counter began again
    world.cgroup("s/c", 3_000_000, 1)  # started since the last reading
    assert group(collector.collect(at(2))).cpus == 2.0


def test_a_group_that_matches_nothing_is_not_active(world: World) -> None:
    path = world.cgroup("s/a", 1_000_000, 1)
    collector = world.collector(groups=(GroupRule("s", ("s/*",)), GroupRule("none", ("t/*",))))
    assert group(collector.collect(NOW), 1) == GroupUsage(None, None, active=False)
    world.files[path / "cpu.stat"] = FileNotFoundError(errno.ENOENT, "gone")
    assert group(collector.collect(at(1))) == GroupUsage(None, None, active=False)
    del world.files[path / "cpu.stat"]
    assert group(collector.collect(at(2))) == GroupUsage(None, 1)


def test_a_group_with_memory_not_counted_somewhere_has_no_memory_sum(world: World) -> None:
    world.cgroup("s/a", 0, 100)
    world.cgroup("s/b", 0, None)
    collector = world.collector(groups=(GroupRule("s", ("s/*",)),))
    assert group(collector.collect(NOW)) == GroupUsage(None, None, active=True)


# the coding sessions' line


def test_the_coding_sessions_are_one_more_group_found_by_the_policys_rules(world: World) -> None:
    world.know_sessions()
    world.sessions = {"user.slice/tab-1.scope", "user.slice/tab-2.scope", "user.slice/gone.scope"}
    world.cgroup("user.slice/tab-1.scope", 5_000_000, 100)
    world.cgroup("user.slice/tab-2.scope", 0, 20)
    world.cgroup("user.slice/other.scope", 0, 4000)
    world.cgroup("s/a", 0, 1)
    collector = world.collector(groups=(GroupRule(SESSIONS, ("s/*",)),))
    first = collector.collect(NOW)
    assert [(g.name, g.host) for g in first.groups] == [(SESSIONS, WORKSTATION)] * 2
    assert (group(first, 0), group(first, 1)) == (GroupUsage(None, 1), GroupUsage(None, 120))
    assert [rule.level for rule in world.session_rules] == [Level.BATCH, Level.CODING]
    world.cgroup("user.slice/tab-1.scope", 9_000_000, 100)
    world.cgroup("s/a", 1_000_000, 1)
    second = collector.collect(at(2))
    assert (group(second, 0).cpus, group(second, 1).cpus) == (0.5, 2.0), "a namesake stays apart"


def test_what_a_terminal_used_before_a_session_began_in_it_is_not_the_sessions(
    world: World,
) -> None:
    world.know_sessions()
    world.sessions = {"tab-1.scope"}
    world.cgroup("tab-1.scope", 0, 1)
    world.cgroup("tab-2.scope", 3_600_000_000, 1)
    collector = world.collector()
    collector.collect(NOW)
    world.sessions = {"tab-1.scope", "tab-2.scope"}
    world.cgroup("tab-1.scope", 2_000_000, 1)
    assert group(collector.collect(at(2))) == GroupUsage(1.0, 2)
    world.cgroup("tab-2.scope", 3_604_000_000, 1)
    assert group(collector.collect(at(4))) == GroupUsage(2.0, 2)


def test_no_session_running_is_not_active_and_no_rule_for_one_is_no_line(world: World) -> None:
    assert world.collector().collect(NOW).groups == ()
    world.know_sessions()
    assert group(world.collector().collect(NOW)) == GroupUsage(None, None, active=False)


def test_a_failing_search_for_sessions_keeps_the_last_good_line(
    world: World, monkeypatch: pytest.MonkeyPatch
) -> None:
    world.know_sessions()
    world.sessions = {"tab-1.scope"}
    world.cgroup("tab-1.scope", 0, 7)

    def broken(rules: Sequence[SourceRule]) -> set[str]:
        raise PermissionError("/proc")

    good = world.collector()
    before = good.collect(NOW).groups
    monkeypatch.setattr(world, "coding_cgroups", broken)
    assert world.collector().collect(NOW).groups[0].usage == Reading(reason="permission denied")
    good._seams = replace(good._seams, coding_cgroups=broken)
    assert good.collect(at(40)).groups == before


# the last good reading


def break_state(world: World) -> None:
    world.paths.db.rename(world.paths.db.with_name("moved"))


def break_calls(world: World) -> None:
    world.answers[STATUS_URL] = TimeoutError()


def break_models(world: World) -> None:
    world.answers[EX_URL + "/api/version"] = ConnectionRefusedError()


def break_usage(world: World) -> None:
    world.files[STAT] = PermissionError()


def break_groups(world: World) -> None:
    world.files[world.root / "s/a/cpu.stat"] = PermissionError()


SOURCES: dict[str, tuple[Callable[[World], None], Callable[[Inputs], Reading[Any]]]] = {
    "state": (break_state, lambda inputs: inputs.state),
    "calls": (break_calls, lambda inputs: inputs.calls),
    "models": (break_models, lambda inputs: inputs.models[EX]),
    "usage": (break_usage, lambda inputs: inputs.usage[WORKSTATION]),
    "groups": (break_groups, lambda inputs: inputs.groups[0].usage),
}


@pytest.mark.parametrize("source", SOURCES)
def test_a_source_that_fails_keeps_its_last_good_reading_and_stops_no_other(
    world: World, source: str
) -> None:
    world.write_state()
    world.cgroup("s/a", 0, 100)
    collector = world.collector(groups=(GroupRule("s", ("s/*",)),))
    good = SOURCES[source][1](collector.collect(NOW))
    assert good.value is not None and good.read_at == NOW
    SOURCES[source][0](world)
    later = collector.collect(at(60))
    assert SOURCES[source][1](later) == good
    for name, (_, pick) in SOURCES.items():
        if name != source:
            assert pick(later).read_at == at(60), name


def test_with_every_source_failing_collect_still_answers_and_builds_a_snapshot(
    world: World,
) -> None:
    for broken in (break_calls, break_models, break_usage):
        broken(world)
    world.answers[WS_URL + "/api/tags"] = OSError("/home/x")
    inputs = world.collector().collect(NOW)
    readings = [inputs.state, inputs.calls, *inputs.models.values(), *inputs.usage.values()]
    assert all(r.value is None and re.fullmatch(r"[\w -]+", r.reason) for r in readings)
    assert inputs.sample is False
    assert build_snapshot(inputs, NOW)["hosts"] == [WORKSTATION, EX]


def test_the_live_collector_binds_the_given_policy_home_and_the_real_seams(
    world: World, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    seams: list[Seams] = []

    class Spy(Collector):
        def __init__(self, given: Seams, settings: Settings) -> None:
            seams.append(given)
            super().__init__(given, settings)

    monkeypatch.setattr(readers, "Collector", Spy)
    world.write_state(run_row("r1"))
    live_collector(world.policy, Settings(), tmp_path / "home")
    [bound] = seams
    assert bound.policy() == load_policy(world.policy)
    state = bound.open_state()
    assert [run.run_id for run in state.runs_with_status("running")] == ["r1"]
    with pytest.raises(Exception, match="readonly"):
        state.insert_run(run_row("r2"))
    state.close()
    assert bound.coding_cgroups is readers.coding_cgroups
    assert bound.http_json is readers.http_json and bound.cgroup_root == Path("/sys/fs/cgroup")
    assert bound.run(["/bin/echo", "$HOME"], 5).stdout == "$HOME\n"
    with pytest.raises(subprocess.TimeoutExpired):
        bound.run(["/bin/sleep", "5"], 0.05)
    assert set(bound.glob_dirs(tmp_path, "*")) == {tmp_path / "cgroup", tmp_path / "home"}
