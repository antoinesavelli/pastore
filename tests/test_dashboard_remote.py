"""The second machine's reader (R45): one connection only while asked, its lines, a cut link that goes stale and recovers, the growing wait, malformed lines, and the script itself under a real `sh` with stub commands.

Depends on: pastore.dashboard.remote, usage, shapes and snapshot; a fake child process and a fake clock, never ssh and never a real wait.
"""

import json
import os
import subprocess
from collections.abc import Callable, Iterator, Sequence
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest

from pastore.dashboard import remote
from pastore.dashboard.remote import (
    IDLE_AFTER,
    MAX_LINE,
    SCRIPT,
    SILENT_AFTER,
    Link,
    LinkSeams,
    parse_line,
    ssh_argv,
    with_executor,
)
from pastore.dashboard.shapes import (
    CONNECTING,
    CURRENT,
    GIB,
    STALE,
    UNREAD,
    HostCaps,
    HostUsage,
    Inputs,
    Reading,
)
from pastore.dashboard.snapshot import build_snapshot
from pastore.dashboard.usage import MIB, RATE_SPAN

NOW = datetime(2026, 1, 15, 12, 0, tzinfo=UTC)
ALIAS = "second-host"
EXECUTOR = "executor"  # what this file's pretend policy calls the second machine
LINE: dict[str, object] = {
    "load": 0.52,
    "mem_total_kb": 32 * 1024**2,
    "mem_available_kb": 24 * 1024**2,
    "cpus": 4,
    "ticks": [0, 0, 0, 0, 0, 0, 0, 0],
    "cards": ["1600, 8192"],
}
Lines = Iterator[bytes | None]


def line(busy: int = 0, idle: int = 0, **changes: object) -> bytes:
    """One line of the script, its busy ticks split over user and system, its idle ones over idle and I/O wait."""
    ticks = [busy // 2, 0, busy - busy // 2, idle // 2, idle - idle // 2, 0, 0, 0]
    return json.dumps({**LINE, "ticks": ticks, **changes}).encode() + b"\n"


class FakeChild:
    """Hands out what its generator yields: bytes, or None for a read that times out; it ends when the generator does."""

    def __init__(self, world: "World", lines: Lines) -> None:
        self._world, self._lines = world, lines
        self.stopped = 0

    def read(self, timeout_s: float) -> bytes:
        got = next(self._lines, b"")
        if got is None:
            self._world.move(timeout_s)
            raise TimeoutError
        return got

    def stop(self) -> None:
        self.stopped += 1


class World:
    """A pretend ssh: each connection plays the next scripted one and is refused after the last, waits move the fake clock, the thread runs only when told."""

    def __init__(self, *connections: Callable[["World"], Lines] | OSError) -> None:
        self.now = NOW
        self.connections = list(connections)
        self.spawned: list[tuple[list[str], str]] = []
        self.children: list[FakeChild] = []
        self.waits: list[float] = []
        self.threads: list[Callable[[], None]] = []
        self.asks_until = NOW
        self.link = Link(ALIAS, LinkSeams(lambda: self.now, self.spawn, self.wait, self.start))

    def move(self, seconds: float) -> None:
        """Time passes; the browser keeps asking until `asks_until`."""
        self.now += timedelta(seconds=seconds)
        if self.now <= self.asks_until:
            self.link.read(self.now)

    def spawn(self, argv: Sequence[str], script: str) -> FakeChild:
        self.spawned.append((list(argv), script))
        scripted = self.connections.pop(0) if self.connections else OSError("no more")
        if isinstance(scripted, OSError):
            raise scripted
        self.children.append(FakeChild(self, scripted(self)))
        return self.children[-1]

    def wait(self, seconds: float) -> None:
        self.waits.append(seconds)
        self.move(seconds)

    def start(self, run: Callable[[], None]) -> None:
        self.threads.append(run)

    def ask(self) -> Reading[HostUsage]:
        return self.link.read(self.now)

    def run(self) -> None:
        """Run the one started thread to its end."""
        [thread] = self.threads
        self.threads.clear()
        thread()

    def machine(self) -> dict[str, Any]:
        """The executor's whole-machine figures as the snapshot shows them now."""
        caps = (HostCaps(EXECUTOR, 8 * GIB, 2),)
        base = Inputs(caps, Reading(reason="x"), Reading(reason="x"))
        collect = with_executor(lambda now: base, self.link.read)
        snapshot: Any = build_snapshot(collect(self.now), self.now)
        machine: dict[str, Any] = snapshot["bands"][1]["hosts"][0]["machine"]
        return machine


def quiet(world: World) -> Lines:
    while True:
        yield None


def test_nothing_is_started_until_a_reading_is_asked_for_and_then_once() -> None:
    world = World(quiet)
    assert world.threads == [] and world.spawned == []
    assert [world.ask() for _ in range(3)] == [Reading(reason=CONNECTING)] * 3
    assert len(world.threads) == 1 and world.spawned == []
    world.run()
    options = [
        "-oBatchMode=yes",
        "-oControlMaster=no",
        "-oControlPath=none",
        "-oClearAllForwardings=yes",
        "-oForwardAgent=no",
        "-oForwardX11=no",
    ]
    assert world.spawned[0] == (["ssh", *options, ALIAS, "sh", "-s"], SCRIPT)
    assert ssh_argv(ALIAS) == world.spawned[0][0]


def test_the_executors_bars_fill_and_its_cpus_need_a_second_line() -> None:
    seen: list[dict[str, Any]] = []

    def connection(world: World) -> Lines:
        seen.append(world.machine())
        yield line(busy=0, idle=0)[:40]  # a line may come in parts
        yield line(busy=0, idle=0)[40:]
        yield None
        seen.append(world.machine())
        world.move(4)
        yield line(busy=100, idle=300)
        seen.append(world.machine())

    world = World(connection)
    world.ask()
    world.asks_until = NOW + timedelta(seconds=5)
    world.run()
    before, first, second = seen
    assert (before["state"], before["reason"]) == (UNREAD, CONNECTING)
    assert (first["state"], first["cpus"], first["cpu_count"]) == (CURRENT, None, 4)
    assert (first["mem_used_gib"], first["mem_total_gib"]) == (8.0, 32.0)
    assert (first["vram_used_gib"], first["vram_total_gib"]) == (1.56, 8.0)
    assert (second["cpus"], second["cpus_note"]) == (1.0, "")


def test_two_lines_too_far_apart_give_no_cpu_figure() -> None:
    def connection(world: World) -> Lines:
        yield line()
        world.now += RATE_SPAN + timedelta(seconds=1)
        world.ask()
        yield line(busy=100, idle=300)

    world = World(connection)
    world.ask()
    world.run()
    use = world.link._reading.value
    assert use is not None and use.cpus is None and use.cpu_count == 4


def test_the_connection_ends_120_s_after_the_last_request_and_the_next_one_starts_afresh() -> None:
    def talking(world: World) -> Lines:
        while True:
            yield line()
            for _ in range(5):
                yield None

    world = World(talking, quiet)
    world.ask()
    world.asks_until = NOW + timedelta(seconds=600)
    world.run()
    assert IDLE_AFTER == timedelta(seconds=120)
    assert world.now - world.asks_until == IDLE_AFTER
    assert len(world.spawned) == 1 and world.children[0].stopped == 1 and world.waits == []
    world.now += timedelta(hours=1)
    assert world.ask() == Reading(reason=CONNECTING), "an hour-old figure is not shown as stale"
    assert len(world.threads) == 1


def test_a_cut_link_shows_the_last_reading_then_stale_then_recovers() -> None:
    seen: list[tuple[float, str, float | None]] = []

    def note(world: World) -> None:
        machine = world.machine()
        seen.append(((world.now - NOW).total_seconds(), machine["state"], machine["mem_used_gib"]))

    def cut(world: World) -> Lines:
        yield line()
        yield None
        note(world)
        while True:
            yield None

    def back(world: World) -> Lines:
        world.move(15)
        note(world)
        yield line(mem_available_kb=16 * 1024**2)
        yield None
        note(world)

    world = World(cut, back)
    world.ask()
    world.asks_until = NOW + timedelta(seconds=40)
    world.run()
    assert SILENT_AFTER == timedelta(seconds=20)
    assert seen == [(1, CURRENT, 8.0), (36, STALE, 8.0), (37, CURRENT, 16.0)]
    assert [child.stopped for child in world.children] == [1, 1]


def test_the_wait_doubles_to_60_s_and_only_a_connection_that_lasted_starts_it_over() -> None:
    """One that prints a good line and ends at once, as a wrongly restricted key would, is not made again every second."""

    def one_line(world: World) -> Lines:
        yield line()

    def nothing(world: World) -> Lines:
        yield from ()

    def lasting(world: World) -> Lines:
        for _ in range(13):
            yield line()
            world.move(5)

    refused = FileNotFoundError(2, "/usr/bin/ssh")
    world = World(*[refused] * 4, *[nothing] * 3, one_line, one_line, lasting)
    world.ask()
    world.asks_until = NOW + timedelta(seconds=400)
    world.run()
    assert world.waits[:12] == [1, 2, 4, 8, 16, 32, 60, 60, 60, 1, 2, 4]
    assert max(world.waits) == 60


@pytest.mark.parametrize(
    ("connection", "reason"),
    [
        (PermissionError(13, "/home/x"), "could not start ssh"),
        (lambda world: iter(()), "connection ended"),
        (lambda world: iter([None] * 21), "no answer"),
        (lambda world: iter([b"x" * (MAX_LINE + 1)]), "unexpected answer"),
    ],
)
def test_a_failure_is_unread_with_a_short_fixed_reason(connection: Any, reason: str) -> None:
    """Never what the machine or the system said."""
    readings: list[Reading[HostUsage]] = []

    def later(world: World) -> Lines:
        readings.append(world.ask())
        return quiet(world)

    world = World(connection, later)
    world.ask()
    world.asks_until = NOW + timedelta(seconds=25)
    world.run()
    assert readings == [Reading(reason=reason)]


MALFORMED = (
    b"",
    b"Welcome to token=abc",
    b"[1]",
    b"[" * 4000,
    b"\xff",
    line(load="1"),
    line(load=float("nan")),
    line(load=-1),
    line(load=True),
    line(mem_total_kb=1.5),
    line(mem_total_kb=True),
    line(mem_total_kb=0, mem_available_kb=0),
    line(mem_total_kb=1),
    line(mem_total_kb=10**400),
    line(cpus=0),
    line(cpus=None),
    line(ticks=[1] * 7),
    line(ticks=[1, 1, 1, 1, 1, 1, 1, "1"]),
    line(ticks=[-1] * 8),
    line(cards="1, 2"),
    line(cards=[1]),
    b'{"load":0.1,"mem_total_kb":,"mem_available_kb":1,"cpus":1,"ticks":[,,,,,,,],"cards":[]}',
)


@pytest.mark.parametrize("bad", MALFORMED, ids=[str(n) for n in range(len(MALFORMED))])
def test_a_malformed_line_is_dropped_and_the_last_good_reading_stays(bad: bytes) -> None:
    with pytest.raises(ValueError):
        parse_line(bad.strip(), NOW)
    readings: list[Reading[HostUsage]] = []

    def connection(world: World) -> Lines:
        yield bad.strip() + b"\n"
        readings.append(world.ask())
        yield line()
        yield None
        readings.append(world.ask())
        yield bad.strip() + b"\n"
        readings.append(world.ask())
        yield line(busy=1, idle=1)
        readings.append(world.ask())

    world = World(connection, quiet)
    world.ask()
    world.run()
    none, first, second, third = readings
    assert none == Reading(reason="unexpected answer")
    assert first.value is not None and second == first
    assert third.value is not None and third.read_at == NOW + timedelta(seconds=1)
    assert world.waits[0] == 1, "a connection with a good line is made again at once"


@pytest.mark.parametrize("cards", [[], ["NVIDIA-SMI has failed"], ["[N/A], 8192"], ["-1, 2"]])
def test_a_failing_nvidia_smi_there_leaves_only_the_graphics_memory_unknown(
    cards: list[str],
) -> None:
    _, use = parse_line(line(cards=cards), NOW)
    assert (use.vram_used_bytes, use.vram_total_bytes) == (None, None)
    assert use.mem_total_bytes == 32 * GIB
    _, both = parse_line(line(cards=["1, 2", "10, 20"]), NOW)
    assert (both.vram_used_bytes, both.vram_total_bytes) == (11 * MIB, 22 * MIB)


def test_a_clock_set_back_ends_the_thread_instead_of_keeping_it_for_the_difference() -> None:
    def connection(world: World) -> Lines:
        world.now -= timedelta(hours=1)
        yield None
        raise AssertionError("still reading after the clock was set back")

    world = World(connection)
    world.ask()
    world.asks_until = NOW - timedelta(hours=2)
    world.run()
    assert world.children[0].stopped == 1 and len(world.spawned) == 1


def test_a_thread_that_dies_is_started_again_by_the_next_request() -> None:
    def broken(world: World) -> Lines:
        raise RuntimeError("a bug")
        yield b""

    world = World(broken, quiet)
    world.ask()
    with pytest.raises(RuntimeError):
        world.run()
    assert world.children[0].stopped == 1
    world.ask()
    assert len(world.threads) == 1


def test_the_use_goes_under_the_policys_own_name_for_the_second_machine() -> None:
    """Whatever the policy calls it; with no second machine, or two, nothing is read and no connection made."""
    use = Reading(HostUsage(1.0, 4, 1, 2), NOW)
    asked: list[datetime] = []

    def read(now: datetime) -> Reading[HostUsage]:
        asked.append(now)
        return Reading(reason=CONNECTING)

    def joined(*names: str) -> Inputs:
        caps = tuple(HostCaps(name, 8 * GIB, 2) for name in names)
        base = Inputs(caps, Reading(reason="x"), Reading(reason="y"), usage={"workstation": use})
        got = with_executor(lambda now: base, read)(NOW)
        assert replace(got, usage=base.usage) == base
        return got

    assert joined("workstation", "second").usage == {
        "workstation": use,
        "second": Reading(reason=CONNECTING),
    }
    assert asked == [NOW]
    for names in ((), ("workstation",), ("workstation", "second", "third")):
        assert joined(*names).usage == {"workstation": use}
    assert asked == [NOW]


def test_a_thread_that_cannot_start_is_said_and_tried_again_by_the_next_request() -> None:
    world = World(quiet)
    starts: list[Callable[[], None]] = []

    def refuse(run: Callable[[], None]) -> None:
        starts.append(run)
        raise RuntimeError("can't start new thread")

    link = Link(ALIAS, LinkSeams(lambda: NOW, world.spawn, world.wait, refuse))
    assert link.read(NOW) == Reading(reason="could not start ssh")
    assert link.read(NOW) == Reading(reason="could not start ssh")
    assert len(starts) == 2


def test_a_read_that_fails_is_a_connection_that_ended() -> None:
    def broken(world: World) -> Lines:
        yield line()
        raise OSError(9, "bad file descriptor")

    world = World(broken, quiet)
    world.ask()
    world.asks_until = NOW + timedelta(seconds=10)
    world.run()
    assert world.children[0].stopped == 1 and len(world.spawned) >= 2, "made again"
    assert world.link._reading.value is not None, "the last good reading stays"


def test_a_reading_is_dated_when_its_line_came_not_when_it_was_asked_for() -> None:
    seen: list[tuple[datetime | None, str]] = []

    def connection(world: World) -> Lines:
        yield line()
        world.now += timedelta(seconds=40)
        seen.append((world.ask().read_at, world.machine()["state"]))

    world = World(connection)
    world.ask()
    world.run()
    assert seen == [(NOW, STALE)]


# the real process and the script, on this machine and without ssh


def test_the_real_process_reads_what_is_there_times_out_and_is_gone_after_stop() -> None:
    child = remote._Process(["sh", "-s"], "echo one\nexec tail -f /dev/null")
    try:
        assert child.read(10) == b"one\n"
        with pytest.raises(TimeoutError):
            child.read(0.01)
    finally:
        child.stop()
    assert child._child.returncode is not None
    ended = remote._Process(["true"], SCRIPT)  # it never reads the script
    assert ended.read(10) == b""
    ended.stop()


def test_a_process_that_ignores_the_request_to_end_is_killed(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(remote, "STOP_WAIT_S", 0.2)
    child = remote._Process(["sh", "-s"], "trap '' TERM\necho ready\nwhile :; do sleep 1; done")
    assert child.read(10) == b"ready\n"
    child.stop()
    assert child._child.returncode == -9


def test_the_live_link_binds_a_real_process_and_the_given_clock() -> None:
    seams = remote.live_link(ALIAS, lambda: NOW)._seams
    assert seams.clock() == NOW and seams.spawn is remote._Process
    ran: list[str] = []
    seams.start(lambda: ran.append("yes"))
    for thread in remote.threading.enumerate():
        if thread.name == "executor-link":
            assert thread.daemon
            thread.join(10)
    assert ran == ["yes"]


def test_the_script_prints_lines_this_module_reads_and_runs_no_other_command(
    tmp_path: Path,
) -> None:
    """Run by a real `sh` whose PATH holds four stubs and nothing else; the stub of `sleep` ends the loop at its second turn."""
    log = tmp_path / "log"
    stubs = {
        "renice": f'echo "renice $*" >>{log}',
        "timeout": f'echo "timeout $1 $2 $3" >>{log}\nshift 3\nexec "$@"',
        "nvidia-smi": f'echo "nvidia-smi $*" >>{log}\necho "1600, 8192"\necho "[N/A], 1"',
        "sleep": f'echo "sleep $*" >>{log}\n[ -e {log}.2 ] && kill $PPID\n: >{log}.2',
    }
    folder = tmp_path / "bin"
    folder.mkdir()
    for name, body in stubs.items():
        (folder / name).write_text(f"#!/bin/sh\n{body}\n")
        (folder / name).chmod(0o755)
    done = subprocess.run(
        ["/bin/sh", "-s"],
        input=SCRIPT,
        env={"PATH": str(folder)},
        cwd=folder,
        capture_output=True,
        text=True,
        timeout=30,
        check=False,
    )
    assert done.stderr == ""
    lines = done.stdout.splitlines()
    assert len(lines) == 2 and sorted(p.name for p in folder.iterdir()) == sorted(stubs)
    ticks, use = parse_line(lines[0].encode(), NOW)
    assert ticks.cpus == use.cpu_count >= len(os.sched_getaffinity(0))
    assert 0 < use.mem_used_bytes < use.mem_total_bytes
    assert json.loads(lines[0])["cards"] == ["1600, 8192", "[N/A], 1"]
    assert use.vram_used_bytes is None
    query = "nvidia-smi --query-gpu=memory.used,memory.total --format=csv,noheader,nounits"
    called = log.read_text().splitlines()
    assert called[0].startswith("renice -n 19 -p ")
    assert called[1:] == ["timeout -k 1 5", query, "sleep 5"] * 2
