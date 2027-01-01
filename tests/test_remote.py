"""R37, the way to a second host's job runner: the one ssh command and what it refuses to carry, the call the carrier makes through it, and the dispatcher's look at what the host still holds.

Depends on: pastore.remote; tests.fakes (RecordingRunner) and tests.job_host_fakes (a scripted `ssh` on PATH that reaches the job runner on this machine); no real ssh.
"""

import subprocess
import sys
from collections.abc import Sequence
from pathlib import Path

import pytest

from pastore import remote
from pastore.spec import GIB
from tests.job_host_fakes import MEM_AVAILABLE_KB, OTHER, RUN, JobHost, bundle

ALIAS = "second-host-jobs"
LISTING = f"mem_available={20 * GIB}\n"


def test_invariant_the_one_ssh_command_is_a_batch_call_with_a_verb_and_a_run_id() -> None:
    """Never a shell string, never an option after the alias; the key is the only way in, and nothing is forwarded or shared."""
    assert remote.ssh_argv(ALIAS, ["start", RUN]) == [
        "ssh",
        "-T",
        "-o", "BatchMode=yes",
        "-o", "IdentitiesOnly=yes",
        "-o", "StrictHostKeyChecking=yes",
        "-o", "ControlMaster=no",
        "-o", "ControlPath=none",
        "-o", "ClearAllForwardings=yes",
        "-o", "ConnectTimeout=5",
        "-o", "ServerAliveInterval=5",
        "-o", "ServerAliveCountMax=2",
        ALIAS,
        "start",
        RUN,
    ]  # fmt: skip
    assert remote.ssh_argv(ALIAS, ["status"])[-2:] == [ALIAS, "status"]
    for verb in remote.VERBS:
        assert remote.ssh_argv(ALIAS, [verb, RUN])[-3:] == [ALIAS, verb, RUN]


@pytest.mark.parametrize(
    ("alias", "words"),
    [
        ("-oProxyCommand=touch pwned", ["status"]),
        ("a b", ["status"]),
        ("", ["status"]),
        ("host;id", ["status"]),
        (ALIAS, []),
        (ALIAS, ["bash"]),
        (ALIAS, ["start"]),
        (ALIAS, ["clean"]),
        (ALIAS, ["status", "--help"]),
        (ALIAS, ["start", "-oProxyCommand=x"]),
        (ALIAS, ["start", f"{RUN}; touch pwned"]),
        (ALIAS, ["start", f"{RUN}\n"]),
        (ALIAS, ["start", RUN, "extra"]),
        (ALIAS, ["status", RUN, RUN]),
        (ALIAS, [f"start {RUN}"]),
    ],
)
def test_invariant_nothing_else_can_be_put_in_the_ssh_command(alias: str, words: list[str]) -> None:
    with pytest.raises(ValueError, match="not a call to a job runner"):
        remote.ssh_argv(alias, words)


def test_a_runners_answer_is_read_from_its_last_line() -> None:
    assert remote.state_of("state=exited code=3 result=exit-code\n") == {
        "state": "exited",
        "code": "3",
        "result": "exit-code",
    }
    assert remote.state_of("noise\nstate=running\n") == {"state": "running"}
    assert remote.state_of("") == {} and remote.state_of("refused") == {}


class Runner:
    """The dispatcher's run seam as a second host: `status` lists `there`, `clean` removes a run from it."""

    def __init__(self, there: Sequence[str] = (), listing: str = LISTING, rc: int = 0) -> None:
        self.there = list(there)
        self.listing = listing
        self.rc = rc
        self.clean_rc = 0
        self.calls: list[list[str]] = []

    def __call__(self, argv: Sequence[str]) -> subprocess.CompletedProcess[str]:
        assert list(argv[: -len(argv) + argv.index(ALIAS)]) == ["ssh", *remote.SSH_OPTIONS]
        words = list(argv[argv.index(ALIAS) + 1 :])
        self.calls.append(words)
        if words == ["status"]:
            out = self.listing + "".join(f"{run} state=running\n" for run in self.there)
            return subprocess.CompletedProcess(argv, self.rc, out, "")
        if self.clean_rc == 0:
            self.there.remove(words[1])
        return subprocess.CompletedProcess(argv, self.clean_rc, "state=none\n", "")


def test_ready_reports_the_memory_available_and_deletes_what_pastore_no_longer_has() -> None:
    """A run left there by a carrier that died, or by a stop that never got through, is stopped and deleted before anything new goes there."""
    run = Runner([RUN, OTHER])
    assert remote.ready(run, ALIAS, {RUN}) == 20 * GIB
    assert run.calls == [["status"], ["clean", OTHER]] and run.there == [RUN]
    assert remote.ready(run, ALIAS, ()) == 20 * GIB and run.there == []
    assert remote.ready(Runner(), ALIAS, ()) == 20 * GIB


@pytest.mark.parametrize(
    "run",
    [
        Runner(rc=255),  # whatever was printed before the call failed is not an answer
        Runner(rc=124),
        Runner(rc=64),
        Runner([RUN], rc=1),
        Runner(listing=""),
        Runner(listing="Welcome to the second host\n"),
        Runner(listing="mem_available=-1\n"),
        Runner(listing=f"mem_available={GIB} \n"),
        Runner(["not-a-run"]),
    ],
)
def test_a_host_that_cannot_be_asked_or_answers_anything_else_is_not_ready(run: Runner) -> None:
    assert remote.ready(run, ALIAS, ()) is None
    assert [call[0] for call in run.calls] == ["status"]  # and nothing is cleaned on a guess


def test_a_host_that_keeps_a_leftover_run_is_not_ready() -> None:
    run = Runner([RUN])
    run.clean_rc = 1
    assert remote.ready(run, ALIAS, ()) is None


def test_invariant_a_leftover_that_cannot_be_cleaned_does_not_keep_the_others_running() -> None:
    """Every leftover is asked to stop, also after one refused: a run still going there is not left alone because an older one could not be deleted. The host still does not count as swept."""
    run = Runner([RUN, OTHER])

    def stuck(argv: Sequence[str]) -> subprocess.CompletedProcess[str]:
        if list(argv[-2:]) == ["clean", RUN]:
            run.calls.append(["clean", RUN])
            return subprocess.CompletedProcess(argv, 75, "state=running\n", "")
        return run(argv)

    assert remote.ready(stuck, ALIAS, ()) is None
    assert run.calls == [["status"], ["clean", RUN], ["clean", OTHER]] and run.there == [RUN]


def test_a_host_whose_job_runner_could_not_stop_a_leftover_run_is_not_ready(
    tmp_path: Path,
) -> None:
    """The real job runner behind a scripted ssh: its clean answers "still active" (exit 75) and keeps the folder, so the host does not count as swept, and the run is there for the next look."""
    there = JobHost(tmp_path)
    assert there.call(f"start {RUN}", bundle(), FAKE_SYSTEMD_MODE="hold").returncode == 0
    env = there.via_ssh()

    def run(argv: Sequence[str]) -> subprocess.CompletedProcess[str]:
        return subprocess.run(argv, env=env, capture_output=True, text=True, check=False)

    env["FAKE_STOP_FAILS"] = "1"
    assert remote.ready(run, ALIAS, ()) is None
    assert there.ssh_calls() == [f"{ALIAS} status", f"{ALIAS} clean {RUN}"]
    assert (there.runs / RUN).is_dir()
    del env["FAKE_STOP_FAILS"]
    assert remote.ready(run, ALIAS, ()) == MEM_AVAILABLE_KB * 1024
    assert not (there.runs / RUN).exists()


def test_the_carriers_call_sends_a_file_and_keeps_an_answer_through_ssh(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """`link` runs the command `ssh_argv` builds; here `ssh` is a script that hands the words to the job runner."""
    there = JobHost(tmp_path)
    for name, value in there.via_ssh().items():
        monkeypatch.setenv(name, value)
    call = remote.link(ALIAS)
    assert call(["status"], None, None) == (0, f"mem_available={MEM_AVAILABLE_KB * 1024}\n")
    code = tmp_path / "code.tar"
    code.write_bytes(bundle())
    with code.open("rb") as send:
        assert call(["start", RUN], send, None) == (0, "state=exited code=0 result=success\n")
    with (tmp_path / "result.tar").open("w+b") as keep:
        assert call(["fetch", RUN], None, keep) == (0, "")
        assert keep.tell() > 512
    assert there.ssh_calls() == [f"{ALIAS} status", f"{ALIAS} start {RUN}", f"{ALIAS} fetch {RUN}"]
    (there.systemd / "link-down").touch()
    assert call(["status", RUN], None, None) == (255, "")
    with pytest.raises(ValueError, match="not a call to a job runner"):
        call(["status", "x"], None, None)


def test_a_call_out_of_time_is_a_link_that_is_down(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    slow = tmp_path / "ssh"
    slow.write_text(f"#!{sys.executable}\nimport time\ntime.sleep(30)\n")
    slow.chmod(0o755)
    monkeypatch.setenv("PATH", str(tmp_path))
    monkeypatch.setattr(remote, "CALL_TIMEOUT_S", 0.2)
    assert remote.link(ALIAS)(["status"], None, None) == (124, "")
    assert 124 in remote.LINK_DOWN and 255 in remote.LINK_DOWN


def test_an_ssh_killed_by_a_signal_is_a_link_that_is_down(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Otherwise one killed ssh during a fetch would be read as the host's refusal, and the finished result deleted."""
    killed = tmp_path / "ssh"
    killed.write_text("#!/bin/sh\nkill -9 $$\n")
    killed.chmod(0o755)
    monkeypatch.setenv("PATH", str(tmp_path))
    assert remote.link(ALIAS)(["status"], None, None) == (255, "")
