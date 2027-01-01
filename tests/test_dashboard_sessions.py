"""Where the coding sessions run (R46), over a pretend /proc: the gateway's own rules decide, a job's scope is never one, and a process that ends midway is skipped.

Depends on: pastore.dashboard.sessions, pastore.gateway.attribution, pastore.policy (the tracked policy.example.yaml), pastore.spec.
"""

import os
from pathlib import Path

import pytest

from pastore.dashboard.sessions import coding_cgroups
from pastore.policy import load_policy
from pastore.spec import Level, SourceRule

RULES = load_policy(Path(__file__).resolve().parent.parent / "policy.example.yaml").sources
TAB, SCOPE = "user.slice/tab-1.scope", "user.slice/run-9.scope"


class Proc:
    """A pretend /proc; every process belongs to this test's user, since its files do."""

    def __init__(self, root: Path) -> None:
        self.root = root

    def add(self, pid: int, comm: str, ppid: int, cgroup: str) -> Path:
        folder = self.root / str(pid)
        folder.mkdir()
        (folder / "comm").write_text(f"{comm}\n")
        (folder / "status").write_text(f"Name:\t{comm}\nPPid:\t{ppid}\n")
        (folder / "cgroup").write_text(f"0::/{cgroup}\n")
        return folder


@pytest.fixture
def proc(tmp_path: Path) -> Proc:
    made = Proc(tmp_path)
    (tmp_path / "self").mkdir()
    made.add(1, "systemd", 0, "init.scope")
    made.add(10, "bash", 1, TAB)
    made.add(11, "claude", 10, TAB)
    made.add(12, "bash", 11, TAB)
    made.add(20, "firefox", 1, "user.slice/browser.scope")
    return made


def test_a_session_and_what_it_started_are_found_wherever_they_run(proc: Proc) -> None:
    assert coding_cgroups(RULES, proc.root) == {TAB}
    proc.add(13, "pytest", 12, SCOPE)  # a memory-capped run in a scope of its own
    assert coding_cgroups(RULES, proc.root) == {TAB, SCOPE}


def test_the_first_matching_rule_decides_so_a_jobs_scope_is_never_a_session(proc: Proc) -> None:
    proc.add(14, "python", 11, "heavy.slice/pastore-r1.scope")
    assert coding_cgroups(RULES, proc.root) == {TAB}


def test_the_policys_own_rules_say_what_a_session_is(proc: Proc) -> None:
    assert coding_cgroups([], proc.root) == set()
    assert coding_cgroups([SourceRule(Level.CODING, "ancestor", ("firefox",))], proc.root) == {
        "user.slice/browser.scope"
    }
    assert coding_cgroups([SourceRule(Level.CORSU, "ancestor", ("claude",))], proc.root) == set()


def test_a_process_that_ended_or_sits_in_the_root_group_is_skipped(proc: Proc) -> None:
    (proc.add(30, "claude", 1, "user.slice/gone.scope") / "cgroup").unlink()
    proc.add(31, "claude", 1, "")
    assert coding_cgroups(RULES, proc.root) == {TAB}


def test_another_users_session_is_not_counted(proc: Proc, monkeypatch: pytest.MonkeyPatch) -> None:
    uid = os.getuid()
    monkeypatch.setattr(os, "getuid", lambda: uid + 1)
    assert coding_cgroups(RULES, proc.root) == set()


def test_a_process_gone_before_it_is_looked_at_is_skipped(
    proc: Proc, monkeypatch: pytest.MonkeyPatch
) -> None:
    real = os.stat

    def stat(path: os.PathLike[str] | str, *args: object, **how: object) -> os.stat_result:
        if Path(path) == proc.root / "11":
            raise FileNotFoundError(2, "gone")
        return real(path, *args, **how)  # type: ignore[arg-type]

    monkeypatch.setattr(os, "stat", stat)
    assert coding_cgroups(RULES, proc.root) == {TAB}, "found by the shell it started"
