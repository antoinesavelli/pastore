"""The dashboard's three parts joined: a pretend machine read by the real readers, built by the real snapshot function, served by the real app.

Depends on: pastore.dashboard readers, remote, snapshot, rules, server and __main__; tests.test_dashboard_readers (the pretend machine), tests.test_dashboard_server (the clock), tests.gateway_fakes.serve.
"""

import asyncio
import json
from pathlib import Path
from typing import Any

import aiohttp
import pytest

from pastore.dashboard import __main__ as entry
from pastore.dashboard.remote import Link, LinkSeams, with_executor
from pastore.dashboard.server import make_app
from pastore.dashboard.shapes import GIB, NEEDS_SECOND, SESSIONS, Limits
from pastore.dashboard.snapshot import build_snapshot
from pastore.spec import WORKSTATION
from tests.gateway_fakes import serve
from tests.test_dashboard_readers import JOBS, World, run_row
from tests.test_dashboard_remote import FakeChild, line
from tests.test_dashboard_server import Clock

SCOPE = JOBS / "pastore-r1.scope"
EXECUTOR = "executor"  # the second machine in this file's pretend policy


def _host(snapshot: dict[str, Any], band: str, name: str = WORKSTATION) -> dict[str, Any]:
    hosts = next(b["hosts"] for b in snapshot["bands"] if b["id"] == band)
    found: dict[str, Any] = next(h for h in hosts if h["host"] == name)
    return found


def test_a_running_job_reaches_the_served_snapshot_and_the_database_is_untouched(
    tmp_path: Path,
) -> None:
    """Checks 18 and 20 across the units: the page data holds the job, its ask, its own use and the front door's counts; no method but GET, no byte written."""
    world = World(tmp_path)
    world.write_state(run_row("r1"))
    world.cgroup(SCOPE, 1_000_000, 2 * GIB)
    before = (world.paths.db.read_bytes(), world.paths.db.stat().st_mtime_ns)
    clock, log = Clock(), list[str]()
    app = make_app(world.collector().collect, build_snapshot, clock, (), log.append)

    async def scenario() -> None:
        runner, url = await serve(app)
        try:
            async with aiohttp.ClientSession() as session:
                async with session.get(url + "/snapshot.json") as reply:
                    first = json.loads(await reply.text())
                    assert reply.status == 200
                clock.move(10)
                world.cgroup(SCOPE, 6_000_000, 3 * GIB)
                async with session.get(url + "/snapshot.json") as reply:
                    second = json.loads(await reply.text())
                async with session.post(url + "/snapshot.json") as reply:
                    assert reply.status == 405
        finally:
            await runner.cleanup()
        assert (first["v"], first["sample"], first["hosts"]) == (
            1,
            False,
            [WORKSTATION, "executor"],
        )
        assert {s["name"]: s["state"] for s in first["sources"]}["state"] == "current"
        calls = _host(first, "gpu")["calls"]
        assert (calls["slots"], calls["in_flight"], calls["free"]) == (1, 1, 0)
        assert (calls["queued"]["coding"], calls["oldest_wait_s"]) == (2, 12.5)
        cpu = _host(first, "cpu")
        assert cpu["capacity"] == {"cpus": 4, "mem_gib": 8.0}
        job = cpu["running"][0]
        assert (job["run_id"], job["ref"], job["ask"]) == (
            "r1",
            "demo/tests",
            {"cpus": 2, "mem_gib": 3.0},
        )
        assert (job["real"]["cpus"], job["real"]["cpus_note"], job["real"]["mem_gib"]) == (
            None,
            NEEDS_SECOND,
            2.0,
        )
        again = _host(second, "cpu")["running"][0]["real"]
        assert (again["cpus"], again["cpus_note"], again["mem_gib"]) == (0.5, "", 3.0)

    asyncio.run(asyncio.wait_for(scenario(), 30))
    assert (world.paths.db.read_bytes(), world.paths.db.stat().st_mtime_ns) == before
    assert log == []


def test_the_second_machine_the_sessions_and_a_warning_reach_the_served_snapshot(
    tmp_path: Path,
) -> None:
    """Checks 24, 26 and 27 across the units: a fake connection fills the executor's bars, the sessions have their line, a job over its ask is warned of and logged once in three polls."""
    world = World(tmp_path)
    world.know_sessions()
    world.sessions = {"tab-1.scope"}
    world.cgroup("tab-1.scope", 0, GIB)
    world.write_state(run_row("r1"))
    world.cgroup(SCOPE, 0, 4 * GIB)
    clock, log, threads = Clock(), list[str](), list[Any]()

    class Told(FakeChild):
        """One line, then the clock moves until nobody has asked for long enough."""

        def __init__(self) -> None:
            self.stopped, self._left = 0, [line()]

        def read(self, timeout_s: float) -> bytes:
            if self._left:
                return self._left.pop()
            clock.move(121)
            raise TimeoutError

    seams = LinkSeams(clock, lambda argv, script: Told(), lambda s: None, threads.append)
    link = Link("second-host", seams)
    collect = with_executor(world.collector().collect, link.read)
    app = make_app(
        collect, entry.warned(build_snapshot, Limits(), log.append), clock, (), log.append
    )

    async def scenario() -> list[dict[str, Any]]:
        runner, url = await serve(app)
        polls = []
        try:
            async with aiohttp.ClientSession() as session:
                for _ in range(3):
                    async with session.get(url + "/snapshot.json") as reply:
                        polls.append(json.loads(await reply.text()))
                    if len(polls) == 1:
                        link._lines(Told())  # what the thread would do
                        clock.move(-121)
                    clock.move(5)
        finally:
            await runner.cleanup()
        return polls

    first, second, _ = asyncio.run(asyncio.wait_for(scenario(), 30))
    assert len(threads) == 1
    assert _host(first, "cpu", EXECUTOR)["machine"]["reason"] == "connecting"
    machine = _host(second, "cpu", EXECUTOR)["machine"]
    assert (machine["state"], machine["mem_used_gib"]) == ("current", 8.0)
    [sessions] = _host(second, "outside")["groups"]
    assert (sessions["name"], sessions["cpus"], sessions["mem_gib"]) == (SESSIONS, 0.0, 1.0)
    over = {"kind": "job-over-ask", "name": "demo/tests", "host": WORKSTATION, "run_id": "r1"}
    figures = {"value": 4.0, "limit": 3.0, "unit": "GiB"}
    [warning] = [row for row in first["warnings"] if row["kind"] == "job-over-ask"]
    assert warning == {**over, **figures, "model": "", "new": True}
    assert [row["new"] for row in second["warnings"]] == [False] * len(first["warnings"])
    assert [entry_line for entry_line in log if "job-over-ask" in entry_line] == [
        f"warning {json.dumps({**over, **figures})}"
    ]


def test_a_bad_settings_file_stops_the_start_with_exit_2_before_anything_is_read(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """The real `load_settings` under the real entry point: every problem named on stderr, and the app never built."""
    world = World(tmp_path)
    settings = tmp_path / "dashboard.yaml"
    settings.write_text("gateway: x\nnames: ['a b']\n")
    monkeypatch.setattr(entry, "make_app", lambda *args: pytest.fail("the app was built"))
    assert entry.main(["--policy", str(world.policy), "--settings", str(settings)]) == 2
    err = capsys.readouterr().err
    assert "'gateway'" in err and "'a b'" in err and "Traceback" not in err


def test_a_policy_that_does_not_load_stops_the_start_with_exit_2(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """The real readers under the real entry point: a page with no machine on it is never served."""
    bad = tmp_path / "policy.yaml"
    bad.write_text("version: 7\n")
    monkeypatch.setattr(entry, "make_app", lambda *args: pytest.fail("the app was built"))
    for policy in (bad, tmp_path / "absent.yaml"):
        assert entry.main(["--policy", str(policy)]) == 2
    assert "Traceback" not in capsys.readouterr().err
