"""R35 wiring and check 15 end to end: the tick records foreign-workload overlaps, `pastore status` shows them, `pastore ack-workload` clears them.

Depends on: pastore.dispatcher, pastore.cli, pastore.policy and pastore.state over the fleet Rig of tests/test_dispatcher.py; a scripted journalctl on the host run seam (no real journalctl, systemd, ssh or Ollama).
"""

import io
import json
import sqlite3
import subprocess
from collections.abc import Callable, Mapping, Sequence
from contextlib import closing
from dataclasses import dataclass, replace
from datetime import UTC, datetime, timedelta, timezone
from pathlib import Path

import pytest

from pastore.cli import main
from pastore.dispatcher import Dispatcher, _guarded_tick
from pastore.policy import PolicyCache, load_policy
from pastore.runner import Runner
from pastore.spec import WORKSTATION
from pastore.state import RunRow, StateError, default_paths, open_state
from tests.fakes import RecordingRunner
from tests.test_dispatcher import (
    EXECUTOR,
    FLEET,
    GIB,
    MODEL,
    T0,
    WORKSTATION_ONLY,
    Rig,
    fleet_rig,
    host,
    net_of,
)
from tests.test_workload_watch import CONFIG, HEALTH_UNIT, WORKLOAD_UNIT

UNITS = CONFIG.units
WATCH = f"""watch:
  status: health
  signals:
    - {{name: health, unit: "{HEALTH_UNIT}", good: '^ok\\b', bad: '^down\\b'}}
    - {{name: link, unit: "{WORKLOAD_UNIT}", good: 'link restored', bad: 'link lost', first_bad: true}}
    - {{name: lag, unit: "{WORKLOAD_UNIT}", value: 'lag (\\d+)s', limit: 900}}
"""

RETIRED = "legacy"
UP = "ok 12ms"
DOWN = "down since 11:58, connection refused"
LOST = "link lost for 312s"
EVIL = "\x1b[31mEVIL\x1b]0;pwned\x07"
RUN_A = "20261024T020000-1"
KEY = f"{RUN_A} health 2026-10-24T02:03:00Z"
DETAIL = (
    f"run={RUN_A} c/a run=2026-10-24T02:00:00Z..running "
    "signal=health disruption=2026-10-24T02:03:00Z..ongoing"
)
WARNING = f"<4>pastore: workload-overlap {DETAIL}\n"
HELD = ", other hosts held until 2026-10-24T02:18:00Z"  # R37: 15 min after the health signal turned bad at 02:03
HOLD = f"<4>pastore: workload-hold until 2026-10-24T02:18:00Z stopped={RUN_A}\n"


def at(minutes: float) -> datetime:
    """T0 plus minutes."""
    return T0 + timedelta(minutes=minutes)


class Journal:
    """The host's run seam: answers `journalctl -u <unit>` from recorded lines up to the clock, anything else from `base`."""

    def __init__(self, base: Runner, now: Callable[[], datetime]) -> None:
        self.base = base
        self.now = now
        self.lines: dict[str, list[tuple[datetime, str]]] = {unit: [] for unit in UNITS}
        self.rc = 0
        self.raw: str | None = None
        self.on_read: Callable[[], None] | None = None
        self.reads: list[list[str]] = []

    def add(self, unit: str, minutes: float, message: str) -> None:
        """Record a line of this unit at T0 + minutes."""
        self.lines[unit].append((at(minutes), message))

    def __call__(self, argv: Sequence[str]) -> subprocess.CompletedProcess[str]:
        if list(argv[:2]) != ["journalctl", "-u"]:
            return self.base(argv)
        self.reads.append(list(argv))
        if self.on_read is not None:
            self.on_read()
        since = int(next(a for a in argv if a.startswith("--since=@")).removeprefix("--since=@"))
        now = self.now()
        body = "".join(
            json.dumps(
                {"__REALTIME_TIMESTAMP": str(int(when.timestamp()) * 1_000_000), "MESSAGE": m}
            )
            + "\n"
            for when, m in self.lines[argv[2]]
            if since <= when.timestamp() <= now.timestamp()
        )
        out = body if self.raw is None else self.raw
        return subprocess.CompletedProcess(list(argv), self.rc, out, "")


class Wired:
    """A fleet Rig whose host answers journalctl from recorded lines; c/a runs on the executor and keeps running."""

    def __init__(self, tmp_path: Path, *, fleet: bool = True, watch: bool = True) -> None:
        base = host()
        assert isinstance(base.run, RecordingRunner)
        self.recorder = base.run
        self.journal = Journal(base.run, lambda: self.rig.clock())
        self.rig: Rig = fleet_rig(
            tmp_path,
            net_of({MODEL: GIB}, {MODEL: GIB} if fleet else None),
            ["c/a"],
            ids=("a", "b"),
            hosts=FLEET if fleet else WORKSTATION_ONLY,
            watch=WATCH if watch else "",
            host=replace(base, run=self.journal),
        )
        self.rig.next_codes = [None]
        self.home = tmp_path / "home"

    def tick_at(self, minutes: float) -> bool:
        """Set the clock to T0 + minutes and run one tick."""
        self.rig.clock.now_value = at(minutes)
        return self.rig.tick()

    def overlap_events(self) -> list[str]:
        """The detail of every `workload-overlap` event, oldest first."""
        return [e.detail for e in reversed(self.rig.events("workload-overlap"))]

    def cli(self, *argv: str) -> tuple[int, str]:
        """Run the pastore CLI over this rig's state; the gateway is a refused connection."""
        out = io.StringIO()
        code = main(
            [*argv],
            home=self.home,
            policy_path=self.rig.policy,
            clock=self.rig.clock,
            out=out,
            stdin_isatty=lambda: False,
            http_json=refuse_gateway,
        )
        return code, out.getvalue()

    def workload_status(self) -> list[str]:
        """The `pastore status` lines about the workload watch."""
        _, out = self.cli("status")
        return [x for x in out.splitlines() if x.startswith(("workload", "run pastore"))]


def refuse_gateway(url: str, body: Mapping[str, object] | None, timeout_s: float) -> object:
    """An injected HttpJson for the CLI: nothing answers."""
    raise ConnectionRefusedError(111, "Connection refused")


def overlap_scenario(tmp_path: Path, *, down: bool) -> Wired:
    """c/a on the executor, c/b joining on the workstation mid-way; the health signal goes down at +3 min when `down`."""
    w = Wired(tmp_path)
    w.journal.add(HEALTH_UNIT, 1, UP)
    w.journal.add(HEALTH_UNIT, 3, DOWN if down else UP)
    w.tick_at(0)
    w.tick_at(2)
    w.rig.list_jobs(["c/a", "c/b"])
    for minutes in (4, 5, 6):
        w.tick_at(minutes)
    for handle in w.rig.handles:
        handle.codes = [0]
    w.tick_at(7)
    w.tick_at(8)
    return w


def test_check_15_an_overlap_records_one_event_over_many_ticks_and_warns_on_stderr(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    w = Wired(tmp_path)
    w.journal.add(HEALTH_UNIT, 1, UP)
    w.journal.add(HEALTH_UNIT, 3, DOWN)
    w.tick_at(0)
    w.tick_at(2)
    assert w.rig.events("workload-overlap") == [] and capsys.readouterr().err == ""
    w.tick_at(4)
    [event] = w.rig.events("workload-overlap")
    assert (event.ref, event.at, event.detail) == ("c/a", at(4).isoformat(), f"{KEY} {DETAIL}")
    assert (
        capsys.readouterr().err == WARNING + HOLD
    )  # R37: the trouble also stops the run, said once
    for minutes in (5, 6, 7):
        w.tick_at(minutes)
    assert len(w.rig.events("workload-overlap")) == 1 and capsys.readouterr().err == ""


def test_check_15_the_dedupe_survives_a_dispatcher_restart_and_the_run_ending(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    w = overlap_scenario(tmp_path, down=True)
    capsys.readouterr()
    assert w.overlap_events() == [f"{KEY} {DETAIL}"]
    w.rig.d = Dispatcher(w.rig.deps, w.rig.state, PolicyCache(w.rig.policy, lambda _m: None))
    w.tick_at(9)
    assert w.overlap_events() == [f"{KEY} {DETAIL}"]
    # R37: a new dispatcher says once more that the other hosts are held, never the overlap again.
    assert capsys.readouterr().err == HOLD.replace(RUN_A, "none")


@dataclass(frozen=True)
class Outcome:
    """Everything an overlap must leave unchanged: the non-watch events, finished runs, starts and stops."""

    events: list[tuple[str, str | None, str]]
    done: list[tuple[str, str, str, int | None]]
    start_models: list[str]
    stopped: list[bool]
    idle: str | None


def outcome_of(w: Wired) -> Outcome:
    """Collect what the overlap must not change from a finished scenario."""
    rig = w.rig
    return Outcome(
        [
            (e.kind, e.ref, e.detail)
            for e in reversed(rig.state.recent_events(1000))
            if not e.kind.startswith("workload-")
        ],
        [(r.ref, r.host, r.status, r.exit_code) for r in rig.state.runs_with_status("done")],
        rig.start_models,
        [h.stopped for h in rig.handles],
        rig.state.idle_reason(),
    )


def test_r37_trouble_stops_the_run_on_the_executor_uncharged_and_an_overlap_alone_changes_nothing(
    tmp_path: Path,
) -> None:
    """R37 reverses check 15's "an overlap never stops a run" (D-075): the run on the executor is stopped and its job runs again on the workstation, with no attempt counted. With no trouble, work is as before."""
    hit = overlap_scenario(tmp_path / "hit", down=True)
    clean = overlap_scenario(tmp_path / "clean", down=False)
    assert (
        len(hit.rig.events("workload-overlap")) == 1 and clean.rig.events("workload-overlap") == []
    )
    untouched = outcome_of(clean)
    assert untouched.stopped == [False, False] and untouched.start_models == [MODEL, MODEL]
    assert {(ref, host_name) for ref, host_name, _, _ in untouched.done} == {
        ("c/a", EXECUTOR),
        ("c/b", WORKSTATION),
    }
    got = outcome_of(hit)
    assert [event for event in got.events if event[0] in ("run-start", "run-end")] == [
        ("run-start", "c/a", f"{RUN_A} m executor"),
        ("run-end", "c/a", f"{RUN_A} stopped -15 workload-hold"),
        ("run-start", "c/a", "20261024T020400-1 m workstation"),
        ("run-end", "c/a", "20261024T020400-1 done 0"),
        ("run-start", "c/b", "20261024T020700-1 m workstation"),  # nothing new on the held host
    ]
    assert got.stopped == [True, False, False]
    assert not any(kind == "failed" for kind, _, _ in got.events)
    job = hit.rig.state.get_job("c/a", MODEL)
    assert job is not None and (job.status, job.attempts, job.crash_streak) == ("done", 0, 0)


def test_check_15_no_overlap_records_nothing_and_the_watch_is_armed(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    w = overlap_scenario(tmp_path, down=False)
    assert w.rig.events("workload-overlap") == [] and w.rig.events("workload-ack") == []
    assert w.rig.state.workload_watch() == "armed" and capsys.readouterr().err == ""


def test_check_15_down_the_whole_window_reads_down_with_no_overlap(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    w = Wired(tmp_path)
    for minutes in (-20, -10, 1, 3):
        w.journal.add(HEALTH_UNIT, minutes, DOWN)
    w.tick_at(0)
    w.tick_at(4)
    assert w.rig.state.runs_with_status("running")[0].host == EXECUTOR
    assert w.rig.state.workload_watch() == "down"
    assert w.rig.events("workload-overlap") == [] and capsys.readouterr().err == ""


def test_check_15_with_no_journal_lines_the_watch_reads_no_signal(tmp_path: Path) -> None:
    w = Wired(tmp_path)
    w.tick_at(0)
    assert w.rig.state.workload_watch() == "no-signal" and w.rig.events("workload-overlap") == []


@pytest.mark.parametrize(
    ("rc", "raw", "status"),
    [
        (1, None, "unreadable: journalctl exit 1"),
        (124, None, "unreadable: journalctl exit 124"),
        (127, None, "unreadable: journalctl exit 127"),
        (0, "not json\n", "unreadable: journalctl output is not JSON"),
    ],
)
def test_check_15_an_unreadable_journal_is_stored_as_unreadable_and_work_goes_on(
    tmp_path: Path, rc: int, raw: str | None, status: str
) -> None:
    w = Wired(tmp_path)
    w.journal.rc, w.journal.raw = rc, raw
    w.tick_at(0)
    rig = w.rig
    assert _guarded_tick(rig.d, rig.state, rig.clock) is True
    assert rig.state.workload_watch() == status
    assert rig.events("tick-error") == [] and rig.events("workload-overlap") == []
    assert len(rig.handles) == 1 and [e.kind for e in rig.events("run-start")] == ["run-start"]
    w.journal.rc, w.journal.raw = 0, None
    w.journal.add(HEALTH_UNIT, 0.5, UP)
    w.tick_at(1)
    assert rig.state.workload_watch() == "armed"


def test_check_15_a_run_on_the_workstation_is_never_a_span(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    w = Wired(tmp_path, fleet=False)
    w.journal.add(HEALTH_UNIT, 1, UP)
    w.journal.add(HEALTH_UNIT, 3, DOWN)
    w.tick_at(0)
    w.tick_at(20)
    [run] = w.rig.state.runs_with_status("running")
    assert run.host == WORKSTATION
    assert w.rig.events("workload-overlap") == [] and capsys.readouterr().err == ""
    assert w.rig.state.workload_watch() == "down"
    # a span would reach back to 15 min before the run (T0 - 15); with none it is now - 30 min (T0 - 10)
    since = int(at(-10).timestamp())
    assert all(f"--since=@{since}" in read for read in w.journal.reads[-2:])


def test_check_15_the_watch_runs_before_placement_and_on_draining_ticks_only_while_work_remains(
    tmp_path: Path,
) -> None:
    """R37: the signals are read first, so that what a tick places already obeys them (it was after placement before D-075)."""
    w = Wired(tmp_path)
    started_at_read: list[int] = []
    w.journal.on_read = lambda: started_at_read.append(len(w.rig.handles))
    w.tick_at(0)
    assert started_at_read == [0, 0]
    assert [read[2] for read in w.journal.reads] == [HEALTH_UNIT, WORKLOAD_UNIT]
    w.rig.state.request_stop("graceful")
    assert w.tick_at(1) is True
    assert len(w.journal.reads) == 4
    w.rig.handles[0].codes = [0]
    assert w.tick_at(2) is False
    assert (
        len(w.journal.reads) == 6
    )  # read first, while the tick still holds the run it then sees ended
    assert all(read[0] == "journalctl" and "--user" not in read for read in w.journal.reads)
    assert all(call[0] not in ("ssh", "sudo") for call in w.recorder.calls)


@pytest.mark.parametrize(
    ("down_at", "seen_at", "recorded"),
    [(12, 20, 1), (14.9, 20, 1), (16, 20, 0), (12, 25, 1), (12, 40, 0)],
)
def test_check_15_a_finished_run_counts_for_ten_minutes_and_is_checked_for_thirty(
    tmp_path: Path, down_at: float, seen_at: float, recorded: int
) -> None:
    w = Wired(tmp_path)
    w.journal.add(HEALTH_UNIT, 1, UP)
    w.tick_at(0)
    w.rig.handles[0].codes = [0]
    w.tick_at(5)
    assert [r.run_id for r in w.rig.state.runs_with_status("done")] == [RUN_A]
    w.journal.add(HEALTH_UNIT, down_at, DOWN)
    w.tick_at(seen_at)
    assert len(w.rig.events("workload-overlap")) == recorded
    if recorded:
        start = at(down_at).strftime("%Y-%m-%dT%H:%M:%SZ")
        assert w.overlap_events()[0].endswith(
            f"run=2026-10-24T02:00:00Z..2026-10-24T02:05:00Z signal=health disruption={start}..ongoing"
        )


def test_check_15_a_link_alarm_from_the_second_unit_is_an_overlap_too(tmp_path: Path) -> None:
    w = Wired(tmp_path)
    w.journal.add(WORKLOAD_UNIT, 2, LOST)
    w.tick_at(0)
    w.tick_at(3)
    [detail] = w.overlap_events()
    assert detail.startswith(f"{RUN_A} link 2026-10-24T02:02:00Z run={RUN_A} c/a ")
    assert "signal=link disruption=2026-10-24T02:02:00Z..ongoing" in detail
    assert "312s" not in detail


def test_check_15_executor_runs_are_the_running_and_recently_ended_runs_off_the_workstation(
    tmp_path: Path,
) -> None:
    state = open_state(default_paths(tmp_path / "home"))

    def put(run_id: str, host_name: str, status: str, start: float, end: float | None) -> None:
        stamp = None if end is None else at(end).astimezone(UTC).isoformat()
        state.insert_run(
            RunRow(run_id, "c/a", MODEL, host_name, "fp", status, at(start).isoformat(), stamp)
        )

    put("old", EXECUTOR, "ok", 0, 10)
    put("edge", EXECUTOR, "ok", 1, 20)
    put("recent", EXECUTOR, "failed", 2, 40)
    put("live", EXECUTOR, "running", 3, None)
    put("ws-live", WORKSTATION, "running", 4, None)
    put("ws-recent", WORKSTATION, "ok", 5, 45)
    ids = [r.run_id for r in state.executor_runs(at(20))]
    assert ids == ["edge", "recent", "live"]
    assert [r.run_id for r in state.executor_runs(at(20) + timedelta(microseconds=1))] == [
        "recent",
        "live",
    ]
    assert [r.run_id for r in state.executor_runs(at(20) - timedelta(microseconds=1))] == ids
    other_zone = at(20).astimezone(timezone(timedelta(hours=3)))
    assert [r.run_id for r in state.executor_runs(other_zone)] == ids
    state.close()


def test_check_15_has_event_matches_the_whole_detail_or_a_prefix_ending_at_a_space(
    tmp_path: Path,
) -> None:
    state = open_state(default_paths(tmp_path / "home"))
    state.record_event(T0, "workload-overlap", "c/a", "r1 link t1 more words")
    state.record_event(T0, "workload-ack", None, "r2 link t2")
    assert state.has_event("workload-overlap", "r1 link t1")
    assert state.has_event("workload-overlap", "r1 link t1 more words")
    assert not state.has_event("workload-overlap", "r1 link t")
    assert not state.has_event("workload-overlap", "r1 link t1 more words and more")
    assert not state.has_event("workload-overlap", "r2 link t2")
    assert state.has_event("workload-ack", "r2 link t2")
    state.close()


def test_check_15_ack_workload_clears_what_was_recorded_and_logs_each_ack(tmp_path: Path) -> None:
    state = open_state(default_paths(tmp_path / "home"))
    assert state.workload_watch() is None and state.unacked_workload_overlaps() == []
    state.set_workload_watch("armed")
    assert state.workload_watch() == "armed"
    state.record_event(T0, "workload-overlap", "c/a", "k1 d1")
    state.record_event(T0, "idle", None, "no-ready-task")
    state.record_event(T0, "workload-overlap", "c/b", "k2 d2")
    assert [e.detail for e in state.unacked_workload_overlaps()] == ["k1 d1", "k2 d2"]
    assert state.ack_workload(at(1)) == 2 and state.unacked_workload_overlaps() == []
    state.record_event(T0, "workload-overlap", "c/a", "k3 d3")
    assert [e.detail for e in state.unacked_workload_overlaps()] == ["k3 d3"]
    assert state.ack_workload(at(2)) == 1
    assert state.ack_workload(at(3)) == 0
    assert state.unacked_workload_overlaps() == []
    state.record_event(T0, "workload-overlap", "c/a", "k4 d4")
    assert [e.detail for e in state.unacked_workload_overlaps()] == ["k4 d4"]
    acks = [(e.at, e.detail) for e in reversed(state.recent_events(50)) if e.kind == "workload-ack"]
    assert acks == [
        (at(1).isoformat(), "cleared 2"),
        (at(2).isoformat(), "cleared 1"),
        (at(3).isoformat(), "cleared 0"),
    ]
    state.close()


def test_check_15_ack_workload_refuses_a_corrupt_ack_mark(tmp_path: Path) -> None:
    state = open_state(default_paths(tmp_path / "home"))
    state.record_event(T0, "workload-overlap", "c/a", "k1 d1")
    state._set_meta("workload_acked_id", "soon")
    with pytest.raises(StateError, match="workload_acked_id"):
        state.unacked_workload_overlaps()
    with pytest.raises(StateError, match="workload_acked_id"):
        state.ack_workload(at(1))
    state.close()


def test_check_15_status_shows_the_watch_and_the_overlap_until_ack_workload(
    tmp_path: Path,
) -> None:
    w = overlap_scenario(tmp_path, down=True)
    [event] = w.rig.events("workload-overlap")
    assert w.workload_status() == [
        "workload watch: down" + HELD,
        f"workload-overlap: {event.at} {DETAIL}",
        "run pastore ack-workload once reviewed",
    ]
    assert w.cli("ack-workload") == (0, "acked 1 workload-overlap event(s)\n")
    assert w.workload_status() == ["workload watch: down" + HELD]
    assert w.cli("ack-workload") == (0, "acked 0 workload-overlap event(s)\n")
    assert w.rig.state.unacked_workload_overlaps() == []
    assert w.workload_status() == ["workload watch: down" + HELD]
    assert [e.detail for e in w.rig.events("workload-ack")] == ["cleared 0", "cleared 1"]


def test_check_15_the_overlap_shows_until_acked_whatever_the_watch_status(tmp_path: Path) -> None:
    w = Wired(tmp_path)
    w.journal.add(HEALTH_UNIT, 1, UP)
    w.journal.add(HEALTH_UNIT, 3, DOWN)
    w.tick_at(0)
    w.tick_at(4)
    [event] = w.rig.events("workload-overlap")
    w.journal.add(HEALTH_UNIT, 5, UP)
    w.tick_at(6)
    assert w.rig.state.workload_watch() == "armed" + HELD
    assert len(w.rig.events("workload-overlap")) == 1
    assert w.workload_status() == [
        "workload watch: armed" + HELD,
        f"workload-overlap: {event.at} {DETAIL}",
        "run pastore ack-workload once reviewed",
    ]
    assert w.cli("ack-workload") == (0, "acked 1 workload-overlap event(s)\n")
    assert w.workload_status() == ["workload watch: armed" + HELD]


def test_check_15_status_prints_an_overlap_line_as_one_escape_free_line(tmp_path: Path) -> None:
    w = Wired(tmp_path)
    detail = f"r1 link 2026-10-24T02:00:00Z run=r1 c/a {EVIL}\nforged: line"
    w.rig.state.record_event(T0, "workload-overlap", "c/a", detail)
    _, out = w.cli("status")
    [line] = [x for x in out.splitlines() if "forged" in x]
    assert line.startswith("workload-overlap: ") and "run=r1 c/a" in line
    assert "\x1b" not in out and "\x07" not in out


def test_check_15_an_overlap_after_an_ack_shows_alone(tmp_path: Path) -> None:
    w = Wired(tmp_path)
    w.journal.add(HEALTH_UNIT, 1, UP)
    w.journal.add(HEALTH_UNIT, 3, DOWN)
    w.tick_at(0)
    w.tick_at(4)
    assert w.cli("ack-workload")[1] == "acked 1 workload-overlap event(s)\n"
    assert w.cli("ack-workload")[1] == "acked 0 workload-overlap event(s)\n"
    w.journal.add(HEALTH_UNIT, 5, UP)
    w.journal.add(HEALTH_UNIT, 7, DOWN)
    w.tick_at(8)
    shown = w.workload_status()
    assert len(shown) == 3 and shown[0] == "workload watch: down" + HELD.replace("02:18", "02:22")
    assert "disruption=2026-10-24T02:07:00Z..ongoing" in shown[1] and "02:03:00Z" not in shown[1]
    assert w.cli("ack-workload")[1] == "acked 1 workload-overlap event(s)\n"


def test_check_15_status_before_any_tick_says_the_watch_has_not_run(tmp_path: Path) -> None:
    w = Wired(tmp_path)
    assert w.workload_status() == ["workload watch: not run yet"]


def test_check_15_ack_workload_with_no_state_refuses_and_creates_none(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    code = main(
        ["ack-workload"],
        home=tmp_path / "home",
        policy_path=tmp_path / "policy.yaml",
        clock=lambda: T0,
        out=io.StringIO(),
        stdin_isatty=lambda: False,
        http_json=refuse_gateway,
    )
    assert code == 1 and "no state yet" in capsys.readouterr().err
    assert not (tmp_path / "home").exists()


def test_check_15_no_journal_text_reaches_status_stderr_events_or_the_stored_watch(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    w = Wired(tmp_path)
    w.journal.add(HEALTH_UNIT, 1, UP)
    w.journal.add(HEALTH_UNIT, 3, f"down {EVIL} since=x :: {EVIL}")
    w.journal.add(WORKLOAD_UNIT, 3, f"link lost {EVIL}")
    w.tick_at(0)
    w.tick_at(4)
    texts = [e.detail for e in w.rig.events("workload-overlap")]
    assert len(texts) == 2
    texts += [w.cli("status")[1], capsys.readouterr().err, w.rig.state.workload_watch() or ""]
    w.journal.raw = json.dumps({"__REALTIME_TIMESTAMP": "x" + EVIL, "MESSAGE": EVIL}) + "\n"
    w.tick_at(5)
    texts += [w.cli("status")[1], w.rig.state.workload_watch() or ""]
    assert w.rig.state.workload_watch() == "unreadable: journalctl line has no usable timestamp"
    for text in texts:
        assert "EVIL" not in text and "\x1b" not in text and "\x07" not in text


def test_check_15_status_prints_stored_watch_text_as_one_safe_line(tmp_path: Path) -> None:
    w = Wired(tmp_path)
    w.rig.state.set_workload_watch(f"unreadable: {EVIL}\nforged: line")
    [line] = w.workload_status()
    assert line.startswith("workload watch: unreadable: ")
    assert "\x1b" not in line and "\x07" not in line and "\n" not in line


def test_check_15_the_wired_policy_carries_the_watch_under_test(tmp_path: Path) -> None:
    assert load_policy(Wired(tmp_path).rig.policy).watch == CONFIG


def test_check_15_with_no_watch_section_the_status_is_off_and_no_journal_is_read(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    w = Wired(tmp_path, watch=False)
    w.journal.add(HEALTH_UNIT, 1, UP)
    w.journal.add(HEALTH_UNIT, 3, DOWN)
    w.tick_at(0)
    w.tick_at(4)
    assert load_policy(w.rig.policy).watch is None
    assert w.rig.state.runs_with_status("running")[0].host == EXECUTOR
    assert w.rig.state.workload_watch() == "off" and w.journal.reads == []
    assert w.rig.events("workload-overlap") == [] and capsys.readouterr().err == ""
    assert w.workload_status() == ["workload watch: off"]


def test_check_15_the_watch_follows_the_policy_file_on_and_off(tmp_path: Path) -> None:
    w = Wired(tmp_path, watch=False)
    w.journal.add(HEALTH_UNIT, 1, UP)
    w.tick_at(0)
    assert w.rig.state.workload_watch() == "off" and w.journal.reads == []
    w.rig.watch = WATCH
    w.rig.list_jobs(["c/a"])
    w.tick_at(2)
    # A watch just added knows nothing of the workload before now, which holds the other hosts for 15 min (R37).
    assert w.rig.state.workload_watch() == "armed, other hosts held until 2026-10-24T02:17:00Z"
    assert len(w.journal.reads) == 2 and w.rig.state.workload_trouble() == (at(2), frozenset())
    w.rig.watch = ""
    w.rig.list_jobs(["c/a"])
    w.tick_at(3)
    assert w.rig.state.workload_watch() == "off" and len(w.journal.reads) == 2
    assert w.rig.state.workload_trouble() is None


def test_check_15_a_state_with_the_retired_rows_still_opens_and_the_watch_works(
    tmp_path: Path,
) -> None:
    w = Wired(tmp_path)
    old_event = "r0 link 2026-10-23T01:00:00Z run=r0 c/a run=a..b signal=link disruption=a..ongoing"
    with closing(sqlite3.connect(w.rig.paths.db)) as conn, conn:
        conn.execute(
            "INSERT INTO events(at, ref, kind, detail) VALUES(?, 'c/a', ?, ?)",
            (T0.isoformat(), f"{RETIRED}-overlap", old_event),
        )
        conn.execute(
            "INSERT INTO events(at, ref, kind, detail) VALUES(?, NULL, ?, 'cleared 1')",
            (T0.isoformat(), f"{RETIRED}-ack"),
        )
        conn.execute("INSERT INTO meta(key, value) VALUES(?, 'armed')", (f"{RETIRED}_watch",))
        conn.execute("INSERT INTO meta(key, value) VALUES(?, '0')", (f"{RETIRED}_acked_id",))
    assert w.workload_status() == ["workload watch: not run yet"]
    assert w.cli("ack-workload") == (0, "acked 0 workload-overlap event(s)\n")
    w.journal.add(HEALTH_UNIT, 1, UP)
    w.journal.add(HEALTH_UNIT, 3, DOWN)
    w.tick_at(0)
    w.tick_at(4)
    [event] = w.rig.events("workload-overlap")
    assert w.workload_status() == [
        "workload watch: down" + HELD,
        f"workload-overlap: {event.at} {DETAIL}",
        "run pastore ack-workload once reviewed",
    ]
    with closing(sqlite3.connect(w.rig.paths.db)) as conn:
        kept = conn.execute("SELECT COUNT(*) FROM events WHERE kind=?", (f"{RETIRED}-overlap",))
        assert kept.fetchone() == (1,)
        meta = conn.execute("SELECT value FROM meta WHERE key=?", (f"{RETIRED}_watch",))
        assert meta.fetchone() == ("armed",)
