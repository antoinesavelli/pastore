"""R37, CPU jobs on the executor: the placement order and its fallback to the workstation, a task's `hosts`, the look at what the executor holds (bounded, and on every tick of a trouble), the stop and the 15 minute hold when the watched workload is in trouble (kept across a restart), how a run there ends, and the job that starts nowhere while its last run may still be there.

Depends on: pastore.dispatcher (through tests.test_dispatcher's Rig), pastore.placement, pastore.manifest, pastore.workload_watch, pastore.remote, pastore.carrier (END_FILE, START_WINDOW_S); a scripted `ssh`, `git` and journalctl on the host run seam (tests.test_workload_wiring's Journal). No real ssh, git, systemd or journal.
"""

import signal
import subprocess
import time
from collections.abc import Iterator, Sequence
from contextlib import contextmanager
from dataclasses import replace
from datetime import datetime
from pathlib import Path

import pytest

from pastore import dispatcher as dispatcher_module
from pastore import remote, run_end
from pastore import workload_watch as ww
from pastore.carrier import END_FILE, JOB_FILE, START_WINDOW_S
from pastore.dispatcher import HOST_OUT, Dispatcher, _guarded_tick, _listing_problem
from pastore.manifest import ManifestError
from pastore.placement import job_hosts, nowhere
from pastore.policy import PolicyCache, load_policy
from pastore.runner import SCOPE_MARGIN_S, Runner
from pastore.spec import GIB, WORKSTATION, Needs, idle_reason
from pastore.workload_watch import Line
from tests.test_cpu_jobs import CPU_TASK, cpu_task, manifest
from tests.test_dispatcher import EXECUTOR, FLEET, MODEL, T0, HostSpec, Rig, host, task
from tests.test_workload_watch import CONFIG, HEALTH_UNIT, WORKLOAD_UNIT
from tests.test_workload_wiring import WATCH, Journal, at

ALIAS = "second-host-jobs"
COMMIT = "c" * 40
NEEDS = Needs(2, 4 * GIB)
UP = "ok 12ms"
DOWN = "down since 11:58"
LOST = "link lost for 3s"
BACK = "link restored"


def shares(
    executor: tuple[int, int] = (4, 8), workstation: tuple[int, int] = (4, 8)
) -> dict[str, HostSpec]:
    """The two hosts, each with a share for jobs as (cpus, GiB); the executor's comes with the alias of its job runner."""
    return {
        WORKSTATION: replace(
            FLEET[WORKSTATION], job_cpus=workstation[0], job_mem_gib=workstation[1]
        ),
        EXECUTOR: replace(
            FLEET[EXECUTOR], job_cpus=executor[0], job_mem_gib=executor[1], job_ssh=ALIAS
        ),
    }


class Link:
    """The host's run seam with the executor's job runner behind `ssh` and the consumer's repository behind `git`."""

    def __init__(self, base: Runner) -> None:
        self.base = base
        self.up = True
        self.memory = 20 * GIB
        self.there: list[str] = []
        self.commit = COMMIT
        self.asked: list[list[str]] = []
        self.git: list[list[str]] = []
        self.delay = 0.0

    def __call__(self, argv: Sequence[str]) -> subprocess.CompletedProcess[str]:
        if argv[0] == "ssh":
            words = list(argv[argv.index(ALIAS) + 1 :])
            assert list(argv) == remote.ssh_argv(ALIAS, words)
            self.asked.append(words)
            time.sleep(self.delay)  # a job runner that answers, slowly
            if not self.up:
                return subprocess.CompletedProcess(argv, 255, "", "")
            if words == ["status"]:
                listed = "".join(f"{run} state=running\n" for run in self.there)
                return subprocess.CompletedProcess(
                    argv, 0, f"mem_available={self.memory}\n{listed}", ""
                )
            self.there.remove(words[1])
            return subprocess.CompletedProcess(argv, 0, "state=none\n", "")
        if argv[0] == "git":
            self.git.append(list(argv))
            return subprocess.CompletedProcess(argv, 0 if self.commit else 128, self.commit, "")
        return self.base(argv)


class Away:
    """A Rig of CPU jobs over the two hosts; its host answers ssh, git and, with `watch`, journalctl from recorded lines."""

    def __init__(
        self,
        tmp_path: Path,
        ids: Sequence[str] = ("t",),
        *,
        hosts: dict[str, HostSpec] | None = None,
        watch: bool = False,
        only: tuple[str, ...] = (),
        **task_kw: object,
    ) -> None:
        base = host()
        self.link = Link(base.run)
        self.journal = Journal(self.link, lambda: self.rig.clock())
        kw = {"needs": NEEDS, "hosts": only, "timeout_s": 10**6} | task_kw
        specs = [cpu_task(tmp_path, i, **kw) for i in ids]
        self.rig: Rig = Rig(
            tmp_path,
            specs,
            [(f"c/{i}", "") for i in ids],
            hosts=shares() if hosts is None else hosts,
            watch=WATCH if watch else "",
            host=replace(base, run=self.journal if watch else self.link),
        )
        self.rig.next_codes = [None]

    def tick_at(self, minutes: float) -> bool:
        self.rig.clock.now_value = at(minutes)
        return self.rig.tick()

    def where(self) -> list[tuple[str, str]]:
        """The task and the host of every run started, oldest first."""
        starts = reversed(self.rig.events("run-start"))
        return [(event.ref, event.detail.split()[-1]) for event in starts]

    def end(self, word: str, code: int) -> None:
        """End the one running job as its carrier would: the word in END_FILE, then the exit code."""
        (active,) = self.rig.d.active.values()
        (active.run_dir.root / END_FILE).write_text(word)
        self.rig.handles[-1].codes = [code]

    def job(self, task_id: str = "t") -> tuple[str, int]:
        job = self.rig.state.get_job(f"c/{task_id}", "")
        assert job is not None
        return job.status, job.attempts

    def restart(self, minutes: float) -> None:
        """A new dispatcher over the same state that recovers what the last one left, as after pastore was restarted."""
        self.rig.d = Dispatcher(
            self.rig.deps, self.rig.state, PolicyCache(self.rig.policy, lambda _m: None)
        )
        self.rig.d.recover(at(minutes))

    def on_executor(self) -> int:
        return [host_name for _, host_name in self.where()].count(EXECUTOR)

    @contextmanager
    def alarmed(self) -> Iterator[None]:
        """The SIGALRM handler `serve` installs, so that a bound cuts what runs past it."""
        before = signal.signal(signal.SIGALRM, lambda _s, _f: self.rig.d.overrun(30.0))
        try:
            yield
        finally:
            signal.setitimer(signal.ITIMER_REAL, 0)
            signal.signal(signal.SIGALRM, before)


def test_invariant_a_cpu_job_goes_to_the_executor_first(tmp_path: Path) -> None:
    """R37: with a share there and its job runner answering, the job starts on the executor, with HEAD of its consumer's folder as the commit to send."""
    a = Away(tmp_path)
    a.rig.tick()
    assert a.rig.sent == [("c/t", ALIAS, COMMIT)] and a.rig.start_models == []
    assert a.where() == [("c/t", EXECUTOR)]
    assert a.rig.state.runs_with_status("running")[0].host == EXECUTOR
    assert a.link.asked == [["status"]]
    assert a.link.git == [
        ["git", "-C", str(tmp_path), "rev-parse", "--verify", "--quiet", "HEAD^{commit}"]
    ]


def test_invariant_with_the_executor_unreachable_a_cpu_job_runs_on_the_workstation_as_before(
    tmp_path: Path,
) -> None:
    a = Away(tmp_path)
    a.link.up = False
    a.rig.tick()
    assert a.rig.sent == [] and a.rig.start_models == [""]
    assert a.where() == [("c/t", WORKSTATION)]
    assert a.rig.events("run-end") == [] and a.job() == ("running", 0)


@pytest.mark.parametrize(
    "hosts",
    [
        {WORKSTATION: shares()[WORKSTATION]},
        {WORKSTATION: shares()[WORKSTATION], EXECUTOR: FLEET[EXECUTOR]},
    ],
)
def test_invariant_with_no_share_on_the_executor_nothing_is_asked_of_it(
    tmp_path: Path, hosts: dict[str, HostSpec]
) -> None:
    """Exactly the behaviour before R37: no ssh call, no look at the repository, the job on the workstation."""
    a = Away(tmp_path, hosts=hosts)
    a.rig.tick()
    assert a.where() == [("c/t", WORKSTATION)] and a.rig.sent == []
    assert a.link.asked == [] and a.link.git == []


def test_a_job_the_executors_share_cannot_take_now_goes_to_the_workstation_and_the_next_waits(
    tmp_path: Path,
) -> None:
    a = Away(tmp_path, "abcde", hosts=shares((4, 8), (2, 4)))
    a.rig.tick()
    assert [host_name for _, host_name in a.where()] == [EXECUTOR, EXECUTOR, WORKSTATION]
    assert len(a.rig.sent) == 2 and a.rig.start_models == [""]
    assert a.link.asked == [["status"]]  # one look at the executor in a tick, however many jobs
    a.rig.tick()
    assert len(a.where()) == 3  # the two left wait for room: `no-fit`
    a.rig.handles[0].codes = [0]
    a.rig.tick()
    assert [host_name for _, host_name in a.where()][3:] == [EXECUTOR]


@pytest.mark.parametrize(("short", "where"), [(0, EXECUTOR), (1, WORKSTATION)])
def test_the_executor_keeps_its_memory_floor(tmp_path: Path, short: int, where: str) -> None:
    """A job goes there only if its memory leaves remote.MIN_AVAILABLE_BYTES of what the host says is available."""
    a = Away(tmp_path)
    a.link.memory = NEEDS.mem_bytes + remote.MIN_AVAILABLE_BYTES - short
    a.rig.tick()
    assert a.where() == [("c/t", where)]


def test_a_task_kept_to_the_workstation_never_leaves_it(tmp_path: Path) -> None:
    """`hosts: [workstation]`: nothing is asked of the executor for it."""
    a = Away(tmp_path, only=(WORKSTATION,))
    a.rig.tick()
    assert a.where() == [("c/t", WORKSTATION)] and a.link.asked == [] and a.link.git == []


def test_a_task_kept_to_the_executor_waits_for_it_and_never_runs_on_the_workstation(
    tmp_path: Path,
) -> None:
    a = Away(tmp_path, only=(EXECUTOR,))
    a.link.up = False
    a.rig.tick()
    assert a.where() == [] and a.rig.state.idle_reason() == idle_reason("executor-down")
    a.link.up = True
    a.rig.tick()
    assert a.where() == [("c/t", EXECUTOR)]


@pytest.mark.parametrize(
    ("task_kw", "commit"),
    [
        (
            {"argv": ("pytest", "-q")},
            COMMIT,
        ),  # a program of the workstation, not a file of the commit
        ({"argv": ("/usr/bin/pytest", "-q")}, COMMIT),  # a path, but not one of the commit
        ({"argv": ("../tool/run.sh",)}, COMMIT),  # a path that leaves the consumer's folder
        ({"argv": ("sub/../../run.sh",)}, COMMIT),
        ({}, ""),  # the consumer's folder is not a git work tree
        ({}, "not a commit"),
    ],
)
def test_a_job_that_cannot_be_sent_as_a_commit_stays_on_the_workstation(
    tmp_path: Path, task_kw: dict[str, object], commit: str
) -> None:
    a = Away(tmp_path, **task_kw)
    a.link.commit = commit
    a.rig.tick()
    assert a.where() == [("c/t", WORKSTATION)] and a.rig.sent == []


def test_a_program_named_from_a_subfolder_of_the_consumer_is_sent_if_it_stays_inside(
    tmp_path: Path,
) -> None:
    a = Away(tmp_path / "in", cwd=tmp_path / "in" / "sub", argv=("../tools/run.sh",))
    a.rig.tick()
    assert a.where() == [("c/t", EXECUTOR)]
    b = Away(tmp_path / "out", cwd=tmp_path / "out" / "sub", argv=("../../x",))
    b.rig.tick()
    assert b.where() == [("c/t", WORKSTATION)]


def test_a_run_the_executor_still_holds_that_pastore_no_longer_has_is_deleted_before_a_start(
    tmp_path: Path,
) -> None:
    """What a carrier that died or a restart of pastore left there would use the share now counted free."""
    a = Away(tmp_path, "abcd", hosts=shares((4, 8), (2, 4)))
    a.link.there = ["20261024T010000-1"]
    a.rig.tick()
    assert a.link.asked == [["status"], ["clean", "20261024T010000-1"]] and a.link.there == []
    assert len(a.rig.sent) == 2 and len(a.where()) == 3
    kept = [run_id for run_id, active in a.rig.d.active.items() if active.host == EXECUTOR]
    a.link.there = list(kept)
    a.rig.tick()  # the job left waiting could go there, so the executor is asked again
    assert a.link.asked[2:] == [["status"]] and a.link.there == kept


def test_the_manifest_takes_hosts_on_a_cpu_job_only(tmp_path: Path) -> None:
    entry = CPU_TASK.replace("    timeout", "    hosts: [workstation]\n    timeout")
    spec = manifest(tmp_path, entry)["tests"]
    assert spec.hosts == (WORKSTATION,) and manifest(tmp_path, CPU_TASK)["tests"].hosts == ()
    assert spec.fingerprint != manifest(tmp_path, CPU_TASK)["tests"].fingerprint
    for bad in ("[]", "workstation", "[workstation, workstation]", "[1]", '["a b"]', "null"):
        with pytest.raises(ManifestError, match="hosts must be a non-empty list of host names"):
            manifest(tmp_path, entry.replace("[workstation]", bad))
    model_task = CPU_TASK.replace("needs: {cpus: 2, mem_gib: 4}", "model: m\n    hosts: [executor]")
    with pytest.raises(ManifestError, match="hosts is for a task with needs only"):
        manifest(tmp_path, model_task)


def test_the_hosts_of_a_cpu_job_are_the_others_with_a_share_then_the_workstation(
    tmp_path: Path,
) -> None:
    a = Away(tmp_path)
    hosts = load_policy(a.rig.policy).hosts
    assert list(hosts) == [WORKSTATION, EXECUTOR]  # the order is the rule's, not the file's
    assert [h.name for h in job_hosts(hosts)] == [EXECUTOR, WORKSTATION]
    assert [h.name for h in job_hosts(hosts, (WORKSTATION,))] == [WORKSTATION]
    assert job_hosts(hosts, ("elsewhere",)) == []
    big = Needs(6, 4 * GIB)
    assert nowhere(hosts, NEEDS) is None and nowhere(hosts, big) == "executor or workstation"
    assert nowhere(hosts, big, (EXECUTOR,)) == EXECUTOR
    assert nowhere(hosts, NEEDS, ("elsewhere",)) == "a host it names"
    plain = load_policy(Away(tmp_path / "plain", hosts=FLEET).rig.policy).hosts
    assert [h.name for h in job_hosts(plain)] == [WORKSTATION]


def test_a_listed_cpu_job_no_host_it_may_use_could_ever_take_is_refused(tmp_path: Path) -> None:
    a = Away(tmp_path, hosts=shares((2, 4), (8, 16)))
    policy = load_policy(a.rig.policy)
    big = cpu_task(tmp_path, "big", needs=Needs(4, 8 * GIB))
    assert _listing_problem(policy, big, "") is None  # the workstation's share takes it
    kept = replace(big, hosts=(EXECUTOR,))
    assert _listing_problem(policy, kept, "") == "its needs are over the share for jobs on executor"


def health(a: Away, *minutes: float, up: bool = True) -> None:
    for minute in minutes:
        a.journal.add(HEALTH_UNIT, minute, UP if up else DOWN)


def test_invariant_trouble_on_the_watched_workload_stops_the_job_on_the_executor_uncharged(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """R37: the run is stopped, its job is pending again with no attempt counted, and it starts on the workstation, not on the held host."""
    a = Away(tmp_path, watch=True)
    health(a, -5, 1)
    a.tick_at(0)
    assert a.where() == [("c/t", EXECUTOR)] and not a.rig.handles[0].stopped
    run_id = a.rig.state.runs_with_status("running")[0].run_id
    a.journal.add(WORKLOAD_UNIT, 3, LOST)
    a.tick_at(3.5)
    assert a.rig.handles[0].stopped
    assert a.rig.events("run-end")[0].detail == f"{run_id} stopped -15 workload-hold"
    assert a.rig.events("failed") == [] and a.job() == ("running", 0)
    assert a.where() == [("c/t", EXECUTOR), ("c/t", WORKSTATION)]
    assert a.rig.state.workload_watch() == "armed, other hosts held until 2026-10-24T02:18:30Z"
    assert capsys.readouterr().err == (
        f"<4>pastore: workload-overlap run={run_id} c/t run=2026-10-24T02:00:00Z..running "
        "signal=link disruption=2026-10-24T02:03:00Z..ongoing\n"
        f"<4>pastore: workload-hold until 2026-10-24T02:18:30Z stopped={run_id}\n"
    )
    # A look at what the executor holds on every tick of the trouble: a start sent before the stop can get
    # through after it. The warning is said once.
    assert a.link.asked == [["status"], ["status"]]
    a.tick_at(4)
    assert a.link.asked == [["status"]] * 3 and capsys.readouterr().err == ""


def test_invariant_nothing_starts_on_the_executor_until_15_minutes_without_trouble(
    tmp_path: Path,
) -> None:
    a = Away(tmp_path, "ab", hosts=shares((2, 4), (2, 4)), watch=True)
    health(a, -5, 1, 10, 19, 25)
    a.tick_at(0)
    assert [host_name for _, host_name in a.where()] == [EXECUTOR, WORKSTATION]
    waiting = a.where()[0][0]
    a.journal.add(WORKLOAD_UNIT, 3, LOST)
    a.journal.add(WORKLOAD_UNIT, 5, BACK)
    for minutes in (3.5, 4, 5.5, 12, 19.99):
        a.tick_at(minutes)
        assert len(a.where()) == 2 and a.job(waiting.removeprefix("c/")) == ("pending", 0)
    assert a.rig.state.workload_watch() == "armed, other hosts held until 2026-10-24T02:20:00Z"
    asked = len(a.link.asked)
    a.tick_at(20)
    assert a.where()[2] == (waiting, EXECUTOR) and a.rig.state.workload_watch() == "armed"
    assert len(a.link.asked) == asked + 1


def test_a_signal_left_bad_holds_the_executor_however_old_its_last_line(tmp_path: Path) -> None:
    """A line logged once when the trouble began falls out of what the watch reads; the signal is still bad until a line says otherwise, as long as the workload is seen running."""
    a = Away(tmp_path, "ab", hosts=shares((2, 4), (2, 4)), watch=True)
    health(a, *range(-5, 200, 5))
    a.journal.add(WORKLOAD_UNIT, 1, LOST)
    a.journal.add(WORKLOAD_UNIT, 150, BACK)
    for minutes in (2, 30, 60, 90, 120, 149):
        a.tick_at(minutes)
        assert [host_name for _, host_name in a.where()] == [WORKSTATION]
        assert "other hosts held until" in a.rig.state.workload_watch()
    a.tick_at(164.9)
    assert len(a.where()) == 1
    a.tick_at(165)
    assert [host_name for _, host_name in a.where()] == [WORKSTATION, EXECUTOR]


def test_unreadable_signals_start_nothing_on_the_executor_and_stop_nothing_there(
    tmp_path: Path,
) -> None:
    a = Away(tmp_path, "ab", hosts=shares((2, 4), (2, 4)), watch=True)
    health(a, -5, 1)
    a.journal.rc = 1
    a.tick_at(0)
    assert [host_name for _, host_name in a.where()] == [WORKSTATION] and a.link.asked == []
    assert a.rig.state.workload_watch() == "unreadable: journalctl exit 1"
    a.journal.rc = 0
    a.tick_at(1)
    assert [host_name for _, host_name in a.where()] == [WORKSTATION, EXECUTOR]
    a.journal.rc = 1
    a.tick_at(2)
    assert [handle.stopped for handle in a.rig.handles] == [False, False]
    assert a.rig.events("run-end") == []


def test_a_watched_workload_that_is_not_running_holds_nothing(tmp_path: Path) -> None:
    """Its status signal bad for as far back as the watch reads says it is not running: jobs may run on the executor."""
    a = Away(tmp_path, watch=True)
    health(a, -25, -15, -5, 1, up=False)
    a.tick_at(2)
    assert a.where() == [("c/t", EXECUTOR)] and a.rig.state.workload_watch() == "down"


@pytest.mark.parametrize("word", ["unreachable", ""])
def test_a_stop_that_did_not_get_through_is_made_good_when_the_executor_answers(
    tmp_path: Path, word: str
) -> None:
    """While the trouble lasts pastore asks the executor on every tick to delete what it holds. Until it has answered, the job whose stop is not confirmed (its carrier said so, or was killed before it said anything) starts nowhere: its run may be going on."""
    a = Away(tmp_path, watch=True)
    health(a, -5, 1, 5)
    a.tick_at(0)
    (run_id,) = a.rig.d.active
    a.link.there, a.link.up = [run_id], False  # the link is down as the trouble starts
    a.rig.handles[0].word = word  # type: ignore[attr-defined]
    a.journal.add(WORKLOAD_UNIT, 3, LOST)
    for minutes in (3.5, 4, 4.5):
        a.tick_at(minutes)
    assert a.rig.events("run-end")[0].detail == f"{run_id} stopped -15 workload-hold unconfirmed"
    assert a.link.asked == [["status"]] * 4 and a.link.there == [run_id]
    assert a.where() == [("c/t", EXECUTOR)] and a.job() == ("pending", 0)
    assert a.rig.state.idle_reason() == idle_reason("executor-down")
    a.link.up = True
    a.tick_at(5)
    assert a.link.asked[4:] == [["status"], ["clean", run_id]] and a.link.there == []
    assert a.where() == [("c/t", EXECUTOR), ("c/t", WORKSTATION)] and a.job() == ("running", 0)
    a.tick_at(5.5)
    assert a.link.asked[6:] == [["status"]]  # and asked again while the trouble lasts


def test_a_run_whose_carrier_had_ended_when_the_trouble_came_ends_as_it_ended(
    tmp_path: Path,
) -> None:
    """Only a run still going is stopped: one that had finished is read and ended `done`, not thrown away as `stopped`."""
    a = Away(tmp_path, watch=True)
    health(a, -5, 1)
    a.tick_at(0)
    run_id = a.rig.state.runs_with_status("running")[0].run_id
    a.journal.add(WORKLOAD_UNIT, 3, LOST)
    a.end("success", 0)
    a.tick_at(3.5)
    assert not a.rig.handles[0].stopped
    assert [event.detail for event in a.rig.events("run-end")] == [f"{run_id} done 0"]


def test_invariant_a_restart_does_not_forget_a_signal_left_bad_or_the_15_minutes_after_it(
    tmp_path: Path,
) -> None:
    """What the watch keeps between reads is in state.db: a new dispatcher still holds the executor for a signal whose one bad line is an hour old, and for the whole 15 min after its return to good."""
    a = Away(tmp_path, "ab", hosts=shares((2, 4), (2, 4)), watch=True)
    health(a, *range(-5, 200, 5))
    a.journal.add(WORKLOAD_UNIT, 1, LOST)
    for minutes in (2, 30, 60):
        a.tick_at(minutes)
    a.restart(60.5)
    a.tick_at(61)
    assert a.on_executor() == 0
    assert a.rig.state.workload_watch() == "armed, other hosts held until 2026-10-24T03:16:00Z"
    a.journal.add(WORKLOAD_UNIT, 62, BACK)
    a.tick_at(63)
    a.restart(63.5)  # right after the return to good
    for minutes in (64, 76.9):
        a.tick_at(minutes)
        assert a.on_executor() == 0
        assert a.rig.state.workload_watch() == "armed, other hosts held until 2026-10-24T03:17:00Z"
    a.tick_at(77)
    assert a.on_executor() == 1 and a.rig.state.workload_watch() == "armed"


def test_the_hold_lasts_15_minutes_after_a_long_trouble_on_every_tick_of_them(
    tmp_path: Path,
) -> None:
    """When the signal returns to good its bad line is long out of what the watch reads: the moment of the return is kept, so the hold does not end with the first tick after it."""
    a = Away(tmp_path, "ab", hosts=shares((2, 4), (2, 4)), watch=True)
    health(a, *range(-5, 200, 5))
    a.journal.add(WORKLOAD_UNIT, 1, LOST)
    a.journal.add(WORKLOAD_UNIT, 100, BACK)
    for minutes in (2, 40, 99, 100.5, 101, 110, 114.9):
        a.tick_at(minutes)
        assert [host_name for _, host_name in a.where()] == [WORKSTATION]
        assert "other hosts held until" in (a.rig.state.workload_watch() or "")
    a.tick_at(115)
    assert [host_name for _, host_name in a.where()] == [WORKSTATION, EXECUTOR]


def test_one_bad_status_sample_does_not_forget_a_signal_left_bad(tmp_path: Path) -> None:
    """A single `down` line of the status signal, then `ok` again, is not a workload that stopped running: the signal left bad still holds the executor."""
    a = Away(tmp_path, "ab", hosts=shares((2, 4), (2, 4)), watch=True)
    health(a, *range(-5, 60, 5), *range(65, 200, 5))
    a.journal.add(WORKLOAD_UNIT, 1, LOST)
    a.journal.add(HEALTH_UNIT, 60, DOWN)
    a.journal.add(HEALTH_UNIT, 61, UP)
    for minutes in (2, 30, 58, 60.5, 62, 76, 120):
        a.tick_at(minutes)
        assert [host_name for _, host_name in a.where()] == [WORKSTATION]
    assert a.rig.state.workload_watch() == "armed, other hosts held until 2026-10-24T04:15:00Z"


def test_a_first_start_with_a_watch_holds_the_executor_for_15_minutes(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """Nothing is kept of the workload (a first start, a state that was reset, a watch just added): what it went through before is not known, which is taken as a trouble seen now."""
    a = Away(tmp_path, "ab", hosts=shares((2, 4), (2, 4)), watch=True)
    a.rig.state.clear_workload_trouble()
    health(a, -5, 1, 10)
    a.tick_at(0)
    assert [host_name for _, host_name in a.where()] == [WORKSTATION]
    assert a.rig.state.workload_watch() == "armed, other hosts held until 2026-10-24T02:15:00Z"
    assert capsys.readouterr().err == (
        "<4>pastore: workload-hold until 2026-10-24T02:15:00Z stopped=none\n"
    )
    a.tick_at(14.9)
    assert len(a.where()) == 1
    a.tick_at(15)
    assert [host_name for _, host_name in a.where()] == [WORKSTATION, EXECUTOR]
    assert a.rig.state.workload_watch() == "armed" and capsys.readouterr().err == ""


def test_a_read_that_failed_changes_nothing_of_what_is_kept(tmp_path: Path) -> None:
    """Signals that cannot be read say nothing: the signal left bad before is still bad after."""
    a = Away(tmp_path, "ab", hosts=shares((2, 4), (2, 4)), watch=True)
    health(a, *range(-5, 100, 5))
    a.journal.add(WORKLOAD_UNIT, 1, LOST)
    for minutes in (2, 40):
        a.tick_at(minutes)
    kept = a.rig.state.workload_trouble()
    assert kept == (at(40), {"link"})
    a.journal.rc = 1
    a.tick_at(41)
    assert a.rig.state.workload_watch() == "unreadable: journalctl exit 1"
    assert a.rig.state.workload_trouble() == kept
    a.journal.rc = 0
    a.tick_at(42)
    assert a.rig.state.workload_watch() == "armed, other hosts held until 2026-10-24T02:57:00Z"
    assert [host_name for _, host_name in a.where()] == [WORKSTATION]


def test_signals_that_take_too_long_to_read_start_nothing_on_the_executor(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The read is cut at its own bound and counts as unreadable, with the same effect as a journal that cannot be read."""
    monkeypatch.setattr(dispatcher_module, "WATCH_BOUND_S", 0.2)
    a = Away(tmp_path, "ab", hosts=shares((2, 4), (2, 4)), watch=True)
    health(a, -5, 1)
    a.journal.on_read = lambda: time.sleep(2)
    with a.alarmed():
        a.tick_at(0)
    assert a.rig.state.workload_watch() == "unreadable: over 0.2 s"
    assert [host_name for _, host_name in a.where()] == [WORKSTATION] and a.link.asked == []
    assert a.rig.state.workload_trouble() == (None, frozenset())


def test_invariant_a_slow_answer_from_the_executor_costs_its_own_bound_not_the_tick(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The sweep of a trouble comes before the runs are polled. A job runner that answers too slowly is cut at WATCH_BOUND_S and counts as not answering: the run known there was stopped in that same tick, the tick goes on to end the run that finished on the workstation, and nothing starts on the executor."""
    monkeypatch.setattr(dispatcher_module, "WATCH_BOUND_S", 0.3)
    a = Away(tmp_path, "ab", hosts=shares((2, 4), (2, 4)), watch=True)
    health(a, -5, 1, 5)
    a.tick_at(0)
    assert [host_name for _, host_name in a.where()] == [EXECUTOR, WORKSTATION]
    away_run, local_run = a.rig.d.active
    a.journal.add(WORKLOAD_UNIT, 3, LOST)
    a.link.delay = 5.0
    a.rig.handles[1].codes = [0]  # the job on the workstation has ended by itself
    a.rig.clock.now_value = at(3.5)
    began = time.monotonic()
    with a.alarmed():
        assert _guarded_tick(a.rig.d, a.rig.state, a.rig.clock, 30.0) is True
    assert time.monotonic() - began < 3.0
    assert a.rig.handles[0].stopped and a.rig.events("tick-error") == []
    assert sorted(event.detail for event in a.rig.events("run-end")) == [
        f"{away_run} stopped -15 workload-hold",
        f"{local_run} done 0",
    ]
    assert a.link.asked == [["status"], ["status"]]
    assert [host_name for _, host_name in a.where()][2:] == [WORKSTATION]


def test_a_job_runner_too_slow_to_answer_gets_no_job(tmp_path: Path) -> None:
    a = Away(tmp_path)
    a.link.delay = 5.0
    began = time.monotonic()
    with a.alarmed(), pytest.MonkeyPatch.context() as patch:
        patch.setattr(dispatcher_module, "WATCH_BOUND_S", 0.3)
        a.rig.tick()
    assert time.monotonic() - began < 3.0
    assert a.where() == [("c/t", WORKSTATION)] and a.link.asked == [["status"]]


def lines(*found: tuple[float, str, str]) -> list[Line]:
    return [Line(at(minutes), unit, message) for minutes, unit, message in found]


@pytest.mark.parametrize(
    ("found", "bad", "trouble", "left"),
    [
        ((), (), None, set()),
        (((3, WORKLOAD_UNIT, LOST),), (), 10, {"link"}),
        (((3, WORKLOAD_UNIT, LOST), (5, WORKLOAD_UNIT, BACK)), (), 5, set()),
        (((5, WORKLOAD_UNIT, BACK),), (), None, set()),
        (((2, WORKLOAD_UNIT, "lag 901s"),), (), 10, {"lag"}),  # bad from its first sample
        (((2, WORKLOAD_UNIT, "lag 901s"), (6, WORKLOAD_UNIT, "lag 900s")), (), 6, set()),
        (((1, HEALTH_UNIT, UP), (3, HEALTH_UNIT, DOWN), (8, HEALTH_UNIT, DOWN)), (), 3, set()),
        (((1, HEALTH_UNIT, DOWN), (3, HEALTH_UNIT, DOWN)), (), None, set()),
        (((3, HEALTH_UNIT, DOWN), (4, WORKLOAD_UNIT, LOST), (6, WORKLOAD_UNIT, BACK)), (), 6, set()),
        ((), ("link",), 10, {"link"}),
        (((5, WORKLOAD_UNIT, BACK),), ("link",), 5, set()),
        ((), ("health", "gone"), None, set()),  # the status signal and a signal no longer watched
    ],
)  # fmt: skip
def test_the_last_trouble_is_now_while_a_signal_is_bad_else_its_latest_return_to_good(
    found: Sequence[tuple[float, str, str]],
    bad: Sequence[str],
    trouble: float | None,
    left: set[str],
) -> None:
    """The status signal counts only when it turns bad: its staying bad says the workload is not running."""
    now = at(10)
    expected: datetime | None = None if trouble is None else at(trouble)
    assert ww.last_trouble(CONFIG, lines(*found), now, bad) == (expected, frozenset(left))


def test_the_hold_lasts_15_minutes_after_the_last_trouble() -> None:
    held = ww.Watch("armed", (), at(5))
    assert ww.CLEAN_FOR.total_seconds() == 900
    assert held.held_until(at(5)) == at(20) and held.held_until(at(19.99)) == at(20)
    assert held.held_until(at(20)) is None and ww.Watch("armed", ()).held_until(T0) is None
    assert ww.Watch("unreadable: journalctl exit 1", ()).unreadable and not held.unreadable


def test_a_signal_left_bad_is_forgotten_only_when_the_workload_is_not_running_in_all_that_is_read() -> (
    None
):
    """One bad status sample, or none at all, does not say the workload stopped: only a read whose every status sample is bad drops the signals left bad. The trouble remembered is never moved back."""

    def read(found: Sequence[Line]) -> ww.JournalReader:
        return lambda unit, since: [line for line in found if line.unit == unit]

    armed = lines((8, HEALTH_UNIT, UP))
    blip = lines((1, HEALTH_UNIT, UP), (8, HEALTH_UNIT, DOWN))
    for found in (armed, blip, []):
        seen = ww.watch(CONFIG, at(10), [], read(found), ("link",))
        assert (seen.trouble, seen.bad) == (at(10), {"link"})
    stopped = lines((1, HEALTH_UNIT, DOWN), (8, HEALTH_UNIT, DOWN))
    seen = ww.watch(CONFIG, at(10), [], read(stopped), ("link",))
    assert (seen.trouble, seen.bad) == (None, frozenset())
    assert ww.watch(CONFIG, at(10), [], read(stopped), ("link",), at(3)).trouble == at(3)
    assert ww.watch(CONFIG, at(10), [], read(armed), (), at(3)).trouble == at(3)
    back = lines((8, HEALTH_UNIT, UP), (5, WORKLOAD_UNIT, BACK))
    assert ww.watch(CONFIG, at(10), [], read(back), ("link",), at(3)).trouble == at(5)


@pytest.mark.parametrize("word", ["unreachable", "lost", "host-refused"])
def test_invariant_a_run_the_executor_lost_is_released_uncharged_and_starts_nowhere_until_it_answers(
    tmp_path: Path, word: str
) -> None:
    """The host, not the job, ended it as far as pastore knows: the run ends `stopped executor-down` and the job is pending with no attempt counted (a second such end in a row counts, D-052 (1)). The run may still be going there, so the job starts nowhere, `run-now` included, until the executor has answered a sweep, which deletes it; then it starts on the workstation."""
    a = Away(tmp_path)
    a.rig.tick()
    run_id = a.rig.state.runs_with_status("running")[0].run_id
    a.end(word, 1)
    a.link.there, a.link.up = [run_id], False
    for minutes in (1, 2, 10):
        a.tick_at(minutes)
        assert a.where() == [("c/t", EXECUTOR)] and a.job() == ("pending", 0)
        assert a.rig.state.idle_reason() == idle_reason("executor-down")
    assert a.rig.events("run-end")[0].detail == f"{run_id} stopped 1 executor-down"
    a.rig.state.request_run_now("c/t", "")
    a.tick_at(10.5)
    assert a.rig.events("refused")[0].detail == ": run-now: executor-down"
    assert a.where() == [("c/t", EXECUTOR)] and a.rig.state.run_now_requested() is None
    a.link.up = True
    a.tick_at(11)
    assert a.link.asked[-2:] == [["status"], ["clean", run_id]] and a.link.there == []
    assert a.where()[1:] == [("c/t", WORKSTATION)] and a.job() == ("running", 0)


def test_a_lost_run_is_given_up_once_its_time_on_the_executor_is_certainly_over(
    tmp_path: Path,
) -> None:
    """With the executor silent, the job starts again only when the lost run cannot be going any more: its time limit and the job runner's margin, counted from the last moment a start of it could have got through (the end of its carrier's start window, or of the carrier itself)."""
    assert START_WINDOW_S == 900 + 6 * (900 + 10) and remote.MARGIN_S == 120
    a = Away(tmp_path, timeout_s=600)
    a.rig.tick()
    a.end("unreachable", 1)
    a.link.up = False
    over = (600 + SCOPE_MARGIN_S) + 600 + remote.MARGIN_S
    for seconds in (60, 600 + remote.MARGIN_S, over - 1):
        a.tick_at(seconds / 60)
        assert a.where() == [("c/t", EXECUTOR)]
    a.tick_at(over / 60)
    assert a.where()[1:] == [("c/t", WORKSTATION)]


@pytest.mark.parametrize(("sent", "now_says", "held"), [(10**6, 60, True), (600, 10**6, False)])
def test_the_time_limit_that_frees_a_lost_run_is_the_one_it_was_sent_with(
    tmp_path: Path, sent: int, now_says: int, held: bool
) -> None:
    """The manifest may say another time limit since: the run on the executor has the one of its job file."""
    a = Away(tmp_path, timeout_s=sent)
    a.rig.tick()
    a.end("lost", 1)
    a.link.up = False
    a.rig.specs["t"] = replace(a.rig.specs["t"], timeout_s=now_says, fingerprint="fp-edited")
    a.rig.state.record_contract_pass("c/t", "fp-edited", T0)
    a.tick_at(1)
    assert a.where() == [("c/t", EXECUTOR)]
    a.tick_at(((600 + SCOPE_MARGIN_S) + 600 + remote.MARGIN_S) / 60)
    assert (a.where() == [("c/t", EXECUTOR)]) is held


@pytest.mark.parametrize("text", [None, "", "{}", '{"job": {"timeout_s": "600"}}', "[1]"])
def test_a_lost_run_whose_job_file_does_not_say_its_time_limit_waits_for_the_executor(
    tmp_path: Path, text: str | None
) -> None:
    a = Away(tmp_path, timeout_s=60)
    a.rig.tick()
    (active,) = a.rig.d.active.values()
    job_file = active.run_dir.root / JOB_FILE
    job_file.unlink() if text is None else job_file.write_text(text)
    assert run_end.sent_time_limit(active.run_dir.root) is None
    a.end("lost", 1)
    a.link.up = False
    for minutes in (1, 600):
        a.tick_at(minutes)
        assert a.where() == [("c/t", EXECUTOR)]
    a.link.up = True
    a.tick_at(601)
    assert len(a.where()) == 2


def test_invariant_after_a_restart_a_job_that_was_on_the_executor_waits_for_its_answer(
    tmp_path: Path,
) -> None:
    """pastore went down while the link was down: its carrier is gone and the run may be going on. To the new dispatcher the executor has not answered yet, so the job starts nowhere until it does, and that answer deletes the run there."""
    a = Away(tmp_path)
    a.rig.tick()
    (run_id,) = a.rig.d.active
    a.link.there, a.link.up = [run_id], False
    a.restart(1)
    for minutes in (1, 2):
        a.tick_at(minutes)
        assert a.where() == [("c/t", EXECUTOR)] and a.job() == ("pending", 0)
        assert a.rig.state.idle_reason() == idle_reason("executor-down")
    a.link.up = True
    a.tick_at(3)
    assert a.link.asked[-2:] == [["status"], ["clean", run_id]] and a.link.there == []
    assert len(a.where()) == 2 and a.job() == ("running", 0)


def test_a_run_that_ended_in_doubt_before_a_restart_still_holds_its_job_after_it(
    tmp_path: Path,
) -> None:
    """The doubt is read from the run's row, so a restart between the lost end and the executor's answer changes nothing."""
    a = Away(tmp_path)
    a.rig.tick()
    a.end("unreachable", 1)
    a.link.up = False
    a.tick_at(1)
    a.restart(1.5)
    a.tick_at(2)
    assert a.where() == [("c/t", EXECUTOR)] and a.job() == ("pending", 0)


@pytest.mark.parametrize(
    ("word", "end", "attempts"),
    [
        ("stopped", "timeout -15", 1),  # stopped there: the job ran out of its time, and is charged
        ("unreachable", "stopped -15 executor-down", 0),
        ("", "stopped -15 executor-down", 0),  # the carrier was killed before it could say
    ],
)
def test_a_run_on_the_executor_past_its_time_limit_is_charged_when_its_stop_got_through(
    tmp_path: Path, word: str, end: str, attempts: int
) -> None:
    """A stop that did not get through is the host's doing (`executor-down`, D-052 (1)), and the run may still be there."""
    a = Away(tmp_path, only=(EXECUTOR,), timeout_s=60)
    a.rig.stop_word = word
    a.rig.tick()
    run_id = a.rig.state.runs_with_status("running")[0].run_id
    a.link.up = False
    a.tick_at(2)
    assert a.rig.handles[0].stopped
    assert a.rig.events("run-end")[0].detail == f"{run_id} {end}"
    assert a.job() == ("pending", attempts)


def test_the_executor_gets_no_new_job_for_15_minutes_after_a_run_there_ended_executor_down(
    tmp_path: Path,
) -> None:
    """A host that answers `status` and then cannot start a job would be chosen again at once, and the job charged from its second such end: it is left out for HOST_OUT instead."""
    a = Away(tmp_path, only=(EXECUTOR,))
    a.rig.tick()
    a.end("host-refused", 1)
    a.tick_at(1)
    assert a.job() == ("pending", 0) and a.rig.state.idle_reason() == idle_reason("executor-down")
    asked = len(a.link.asked)
    assert HOST_OUT.total_seconds() == 900
    for minutes in (5, 15.9):
        a.tick_at(minutes)
        assert len(a.where()) == 1
    assert len(a.link.asked) == asked  # nor is it asked: no job could go there
    a.tick_at(16.5)
    assert a.where()[1:] == [("c/t", EXECUTOR)]


def test_invariant_a_start_the_executor_could_not_make_is_not_charged_and_the_job_runs_on_the_workstation(
    tmp_path: Path,
) -> None:
    """R37: no limits or no slice there, or a job runner that broke, is the host's fault: `executor-down`, no attempt counted, and the job falls back to the workstation at once, the executor having answered."""
    a = Away(tmp_path)
    a.rig.tick()
    run_id = a.rig.state.runs_with_status("running")[0].run_id
    a.end("host-refused", 1)
    a.tick_at(1)
    assert a.rig.events("run-end")[0].detail == f"{run_id} stopped 1 executor-down"
    assert a.where() == [("c/t", EXECUTOR), ("c/t", WORKSTATION)] and a.job() == ("running", 0)
    assert a.rig.events("failed") == [] and a.link.asked == [["status"], ["status"]]


@pytest.mark.parametrize(
    ("word", "code", "status", "detail", "attempts"),
    [
        ("oom-kill", 137, "failed", " oom", 1),
        ("oom-kill", 0, "failed", " oom", 1),  # read after an ok exit too, as on the workstation
        ("exit-code", 3, "failed", "", 1),
        ("refused", 127, "failed", "", 1),
        (
            "timeout",
            1,
            "failed",
            "",
            1,
        ),  # an exit 0 systemd did not call a success: the carrier's 1
        ("", 1, "failed", " unconfirmed", 1),  # the carrier itself died: its run may still be there
        ("success", 0, "done", "", 0),
    ],
)
def test_a_run_on_the_executor_ends_by_its_carriers_exit_code_and_word(
    tmp_path: Path, word: str, code: int, status: str, detail: str, attempts: int
) -> None:
    a = Away(tmp_path, only=(EXECUTOR,))
    a.rig.tick()
    run_id = a.rig.state.runs_with_status("running")[0].run_id
    a.end(word, code)
    a.link.up = False  # so the job does not start again in the same tick
    a.rig.tick()
    assert a.rig.events("run-end")[0].detail == f"{run_id} {status} {code}{detail}"
    job = a.rig.state.get_job("c/t", "")
    assert job is not None and job.attempts == attempts
    # The reader checks the fetched result on the workstation, in the usual run folder.
    assert len(a.rig.run_in_calls) == (1 if status == "done" else 0)


@pytest.mark.parametrize("word", ["", "timeout", "signal", "oom-kill", "core-dump", "resources"])
def test_invariant_a_carriers_own_exit_code_is_never_read_as_the_jobs_ok_exit(
    tmp_path: Path, word: str
) -> None:
    """A task may count exit 1 as ok. The carrier's own 1 is not the job's: it broke and left no word, or systemd ended the service and the job's 0 was made a 1. The result is not read, the end is a counted failure, and a carrier with no word leaves its run in doubt."""
    a = Away(tmp_path, only=(EXECUTOR,), ok_exit=frozenset({0, 1}))
    a.rig.tick()
    a.end(word, 1)
    a.link.up = False  # so the job does not start again in the same tick
    a.rig.tick()
    detail = a.rig.events("run-end")[0].detail.split()
    assert detail[1:3] == ["failed", "1"] and (run_end.UNCONFIRMED in detail) == (word == "")
    assert a.job() == ("pending", 1) and a.rig.run_in_calls == []


def test_a_jobs_own_exit_code_that_its_task_counts_as_ok_is_done_on_the_executor(
    tmp_path: Path,
) -> None:
    a = Away(tmp_path, only=(EXECUTOR,), ok_exit=frozenset({0, 1}))
    a.rig.tick()
    a.end("exit-code", 1)
    a.link.up = False
    a.rig.tick()
    assert a.rig.events("run-end")[0].detail.split()[1:3] == ["done", "1"]
    assert a.job() == ("done", 0) and len(a.rig.run_in_calls) == 1


def test_a_model_job_is_never_sent_as_a_carrier(tmp_path: Path) -> None:
    """Only a CPU job is run on another host; a model job's process stays on the workstation whichever host serves its model (R25)."""
    rig = Rig(tmp_path, [task(tmp_path, "m")], ["c/m"], hosts=shares())
    rig.tick()
    assert rig.sent == [] and rig.start_models == [MODEL]
