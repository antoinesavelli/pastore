"""R37, the carrier of one CPU job on a second host: only committed files are sent, a start is sent again after a dropped link, the result is fetched (regular files and folders only) and then the copy deleted, a stop here stops the run there, and a refusal that is the host's is told from one that is the job's.

Depends on: pastore.carrier with a scripted `Call` (no ssh), a real `git` in a temporary repository for what is sent, and, end to end, the carrier as a child process over tests.job_host_fakes (a scripted ssh that reaches the real job runner on this machine).
"""

import io
import json
import os
import signal
import subprocess
import sys
import tarfile
import tempfile
import time
from collections.abc import Mapping, Sequence
from functools import partial
from pathlib import Path
from typing import BinaryIO

import pytest

from pastore import carrier
from pastore.carrier import END_FILE, JOB_FILE, JOB_MEMBER, POLL_S, RETRY_S, START_TRIES, Stopped
from pastore.runner import SCOPE_MARGIN_S, make_run_dir, scope_argv
from pastore.spec import GIB, Needs
from tests.job_host_fakes import JOB, JOB_SH, RUN, JobHost
from tests.test_dispatcher import task

ALIAS = "second-host-jobs"
PACKAGE_PARENT = Path(carrier.__file__).resolve().parent.parent
RUNNING = (0, "state=running\n")
ENDED = (0, "state=exited code=0 result=success\n")
DOWN = (255, "")
GIT_ENV = {
    "GIT_CONFIG_GLOBAL": "/dev/null",
    "GIT_CONFIG_SYSTEM": "/dev/null",
    "GIT_AUTHOR_NAME": "t",
    "GIT_AUTHOR_EMAIL": "t@example.invalid",
    "GIT_COMMITTER_NAME": "t",
    "GIT_COMMITTER_EMAIL": "t@example.invalid",
    "PATH": "/usr/bin:/bin",
}


def result_tar(members: Mapping[str, str]) -> bytes:
    """A fetch answer holding these files."""
    raw = io.BytesIO()
    with tarfile.open(fileobj=raw, mode="w") as tar:
        for name, text in members.items():
            member = tarfile.TarInfo(name)
            member.size = len(text)
            tar.addfile(member, io.BytesIO(text.encode()))
    return raw.getvalue()


RESULT = result_tar({"out/result.txt": "done", "job-stdout.log": "said", "job-stderr.log": ""})


class Calls:
    """A scripted job runner: per verb, the answers in order (the last one repeats); it keeps the words of every call and what each start sent."""

    def __init__(self, result: bytes = RESULT, **answers: Sequence[tuple[int, str]]) -> None:
        self.answers = {verb: list(given) for verb, given in answers.items()}
        self.result = result
        self.seen: list[list[str]] = []
        self.sent: list[bytes] = []

    def __call__(
        self, words: Sequence[str], send: BinaryIO | None, keep: BinaryIO | None
    ) -> tuple[int, str]:
        self.seen.append(list(words))
        queue = self.answers.get(words[0], [(0, "state=none\n")])
        code, text = queue.pop(0) if len(queue) > 1 else queue[0]
        if send is not None:
            self.sent.append(send.read())
        if keep is not None:  # a call that dropped half way leaves half an answer
            keep.write(self.result if code == 0 else self.result[:700])
        return code, text

    def verbs(self) -> list[str]:
        return [words[0] for words in self.seen]


class Carried:
    """One run folder with its job file, and the carrier run over a scripted runner with no real sleep."""

    def __init__(self, tmp_path: Path) -> None:
        self.folder = tmp_path / "run"
        (self.folder / "out").mkdir(parents=True)
        sent = {"alias": ALIAS, "run_id": RUN, "root": "/nowhere", "commit": "c" * 40, "job": JOB}
        (self.folder / JOB_FILE).write_text(json.dumps(sent))
        self.slept: list[float] = []

    def carry(self, call: Calls) -> int:
        return carrier.carry(
            self.folder, call, self.slept.append, lambda _sent, tar: tar.write(b"the code") and None
        )

    def end(self) -> str:
        return carrier.end_word(self.folder)

    def files(self) -> set[str]:
        return {str(p.relative_to(self.folder)) for p in self.folder.rglob("*")}


def test_the_result_is_fetched_into_the_run_folder_and_then_the_copy_is_deleted(
    tmp_path: Path,
) -> None:
    run = Carried(tmp_path)
    call = Calls(start=[RUNNING], status=[RUNNING, RUNNING, ENDED])
    assert run.carry(call) == 0
    assert call.seen == [
        ["start", RUN],
        ["status", RUN],
        ["status", RUN],
        ["status", RUN],
        ["fetch", RUN],
        ["clean", RUN],
    ]
    assert call.sent == [b"the code"] and run.slept == [POLL_S] * 3
    assert (run.folder / "out" / "result.txt").read_text() == "done"
    assert (run.folder / "job-stdout.log").read_text() == "said"
    assert run.end() == "success"
    # Neither the code sent nor the fetched stream stays in the run folder.
    assert run.files() == {
        END_FILE,
        JOB_FILE,
        "job-stderr.log",
        "job-stdout.log",
        "out",
        "out/result.txt",
    }


@pytest.mark.parametrize(
    ("answer", "code", "word"),
    [
        ("state=exited code=3 result=exit-code", 3, "exit-code"),
        ("state=exited code=137 result=oom-kill", 137, "oom-kill"),
        ("state=exited code=143 result=timeout", 143, "timeout"),
    ],
)
def test_the_carrier_ends_with_the_jobs_exit_code_and_systemds_word_for_its_end(
    tmp_path: Path, answer: str, code: int, word: str
) -> None:
    run = Carried(tmp_path)
    call = Calls(start=[(0, answer)])
    assert run.carry(call) == code and run.end() == word
    assert call.verbs() == ["start", "fetch", "clean"]  # what a failed job left is fetched too


def test_a_link_that_drops_mid_run_does_not_end_the_run_and_the_result_is_fetched_later(
    tmp_path: Path,
) -> None:
    """The job is a service of the other host, so it goes on; the carrier asks again until the link is back."""
    run = Carried(tmp_path)
    call = Calls(
        start=[RUNNING],
        status=[DOWN, DOWN, (124, ""), RUNNING, DOWN, ENDED],
        fetch=[DOWN, DOWN, (0, "")],
    )
    assert run.carry(call) == 0 and run.end() == "success"
    assert call.verbs() == ["start", *["status"] * 6, *["fetch"] * 3, "clean"]
    assert run.slept == [POLL_S] * 6 + [RETRY_S] * 2
    assert (run.folder / "out" / "result.txt").read_text() == "done"


def test_a_fetch_that_dropped_half_way_is_not_unpacked(tmp_path: Path) -> None:
    run = Carried(tmp_path)
    seen: list[set[str]] = []
    call = Calls(start=[ENDED], fetch=[DOWN, (0, "")])
    run.slept = _Spy(lambda: seen.append(run.files()))  # type: ignore[assignment]
    assert run.carry(call) == 0
    # Between the two fetches the half answer is a file put aside, and nothing of it is in the run folder.
    assert seen == [{JOB_FILE, "out", "result.tar"}]
    assert "out/result.txt" in run.files() and "result.tar" not in run.files()


class _Spy(list[float]):
    def __init__(self, look: object) -> None:
        super().__init__()
        self.look = look

    def append(self, value: float) -> None:
        self.look()  # type: ignore[operator]
        super().append(value)


def test_invariant_a_start_is_sent_again_after_a_dropped_link_with_the_same_run_id(
    tmp_path: Path,
) -> None:
    """The first start may have got through before the link dropped; the same id makes the second one a question, not a second run."""
    run = Carried(tmp_path)
    call = Calls(start=[DOWN, (124, ""), RUNNING], status=[ENDED])
    assert run.carry(call) == 0
    assert call.seen[:3] == [["start", RUN]] * 3
    assert call.sent == [b"the code"] * 3  # each time with the whole code
    assert run.slept[:2] == [RETRY_S] * 2


def test_a_host_that_never_answers_a_start_ends_the_run_as_unreachable(tmp_path: Path) -> None:
    run = Carried(tmp_path)
    call = Calls(start=[DOWN])
    assert run.carry(call) == 1 and run.end() == "unreachable"
    assert call.verbs() == ["start"] * START_TRIES and run.end() in carrier.HOST_LOST


def test_a_start_refused_for_what_was_sent_is_a_job_that_could_not_start(tmp_path: Path) -> None:
    """Exit 65: the code did not arrive whole or the job description is not one. That is about the commit, so the job is charged."""
    run = Carried(tmp_path)
    call = Calls(start=[(carrier.NOT_WHOLE, "")])
    assert run.carry(call) == 127 and run.end() == "refused"
    assert call.verbs() == ["start"] and run.end() not in carrier.HOST_LOST


@pytest.mark.parametrize("code", [70, 69, 64, 1, 126, 127])
def test_a_start_the_host_cannot_make_is_the_hosts_not_the_jobs(tmp_path: Path, code: int) -> None:
    """No limits or no slice there (70), a systemd that would not start it (69), a job runner that does not know the verb (64) or broke (anything else): the run ends as lost to the host, so the job is not charged for it."""
    run = Carried(tmp_path)
    call = Calls(start=[(code, "")])
    assert run.carry(call) == 1 and run.end() == "host-refused"
    assert call.verbs() == ["start"] and run.end() in carrier.HOST_LOST


@pytest.mark.parametrize(
    "word", ["timeout", "signal", "core-dump", "resources", "oom-kill", "none"]
)
def test_an_exit_0_that_systemd_does_not_call_a_success_is_not_one(
    tmp_path: Path, word: str
) -> None:
    """A wrapper can exit 0 after its worker was killed, or systemd can end the service at its time limit: the result, not the code alone, says whether the run is done."""
    run = Carried(tmp_path)
    call = Calls(start=[(0, f"state=exited code=0 result={word}")])
    assert run.carry(call) == 1 and run.end() == word
    assert call.verbs() == ["start", "fetch", "clean"]


@pytest.mark.parametrize("code", [1, 66])
def test_a_result_that_cannot_be_fetched_is_the_hosts_not_the_jobs(
    tmp_path: Path, code: int
) -> None:
    """The job ended, and the host then could not hand over its result (an error reading it there, its folder gone): the run ends as the host's, so the job is not charged for it and runs again, and the copy is still deleted. The same for an answer that is no tar stream."""
    run = Carried(tmp_path)
    call = Calls(start=[ENDED], fetch=[(code, "")])
    assert run.carry(call) == 1 and run.end() == "host-refused"
    assert call.verbs() == ["start", "fetch", "clean"]
    garbled = Carried(tmp_path / "garbled")
    call = Calls(result=b"not a tar stream", start=[ENDED])
    assert garbled.carry(call) == 1 and garbled.end() == "host-refused"
    assert call.verbs() == ["start", "fetch", "clean"] and "out/result.txt" not in garbled.files()


def test_a_failure_of_this_machine_is_not_the_jobs_and_deletes_nothing_there(
    tmp_path: Path,
) -> None:
    """A full disk here while the result is written, or while the code is packed, leaves the word for a run that may still be there, so the job is not charged and waits for the host's answer; no `clean` deletes a result that was ready."""
    run = Carried(tmp_path)
    (run.folder / "out").rmdir()
    (run.folder / "out").write_text("in the way")  # so the result cannot be written
    call = Calls(start=[ENDED])
    assert run.carry(call) == 1 and run.end() == "unreachable"
    assert call.verbs() == ["start", "fetch"]
    for broken in (OSError(28, "No space left"), subprocess.CalledProcessError(128, "git")):
        packing = Carried(tmp_path / type(broken).__name__)

        def pack(_sent: object, _tar: object, error: Exception = broken) -> None:
            raise error

        assert carrier.carry(packing.folder, call := Calls(), pack=pack) == 1
        assert packing.end() == "unreachable" and call.verbs() == []


@pytest.mark.parametrize("first", ["state=starting", "state=unknown"])
def test_the_carrier_waits_while_the_run_is_starting_or_its_state_cannot_be_read(
    tmp_path: Path, first: str
) -> None:
    """Neither answer says the run ended: taking one for an end would report a running job as lost and delete it."""
    run = Carried(tmp_path)
    states = [(0, "state=starting\n"), (0, "state=unknown\n"), RUNNING, ENDED]
    call = Calls(start=[(0, first + "\n")], status=states)
    assert run.carry(call) == 0 and run.end() == "success"
    assert call.verbs() == ["start", *["status"] * 4, "fetch", "clean"]


@pytest.mark.parametrize("state", ["state=lost", "state=none", "state=stopped", "state=exited"])
def test_a_run_that_is_gone_from_the_host_is_lost_and_what_is_left_is_deleted(
    tmp_path: Path, state: str
) -> None:
    """After a reboot of the other host its service is gone: there is no result to fetch, and the job is not to blame."""
    run = Carried(tmp_path)
    call = Calls(start=[RUNNING], status=[(0, state + "\n")])
    assert run.carry(call) == 1 and run.end() == "lost"
    assert call.verbs() == ["start", "status", "clean"] and run.end() in carrier.HOST_LOST


def _stop_at(count: int) -> object:
    slept: list[float] = []

    def sleep(seconds: float) -> None:
        slept.append(seconds)
        if len(slept) == count:
            raise Stopped

    return sleep


def test_a_stop_here_stops_the_run_there_and_deletes_its_copy(tmp_path: Path) -> None:
    run = Carried(tmp_path)
    call = Calls(start=[RUNNING], status=[RUNNING], stop=[(0, "state=stopped\n")])
    pack = lambda _sent, tar: None  # noqa: E731
    assert carrier.carry(run.folder, call, _stop_at(2), pack) == 143  # type: ignore[arg-type]
    assert call.verbs() == ["start", "status", "stop", "clean"] and run.end() == "stopped"


def test_a_stop_that_does_not_get_through_is_reported_as_an_unreachable_host(
    tmp_path: Path,
) -> None:
    """The run there ends at its own time limit, or when pastore next looks at what the host holds (remote.ready)."""
    run = Carried(tmp_path)
    call = Calls(start=[RUNNING], status=[RUNNING], stop=[DOWN])
    pack = lambda _sent, tar: None  # noqa: E731
    assert carrier.carry(run.folder, call, _stop_at(1), pack) == 143  # type: ignore[arg-type]
    assert call.verbs() == ["start", "stop"] and run.end() == "unreachable"


@pytest.mark.parametrize("code", [75, 1, 124])
def test_a_stop_the_host_answers_with_still_active_is_not_a_stop(tmp_path: Path, code: int) -> None:
    """Exit 75 from the job runner says its service is still going: the run is not reported stopped, and its folder there is left for the dispatcher's next sweep."""
    run = Carried(tmp_path)
    call = Calls(start=[RUNNING], status=[RUNNING], stop=[(code, "state=running\n")])
    pack = lambda _sent, tar: None  # noqa: E731
    assert carrier.carry(run.folder, call, _stop_at(1), pack) == 143  # type: ignore[arg-type]
    assert call.verbs() == ["start", "stop"] and run.end() == "unreachable"
    assert run.end() in carrier.HOST_LOST


def test_only_the_out_folder_and_the_two_logs_of_a_fetched_stream_are_written(
    tmp_path: Path,
) -> None:
    """Members under any other name, or with a path that is absolute or climbs, from inside `out/` included, are not written. The link cases are in the next test."""
    run = Carried(tmp_path)
    hostile = result_tar(
        {
            "out/result.txt": "done",
            "job-stdout.log": "said",
            JOB_FILE: "{}",
            END_FILE: "success",
            "stdout.log": "x",
            "src/evil": "x",
            "../escaped": "x",
            "/abs/escaped": "x",
            "out/../" + JOB_FILE: "{}",
            "out/../" + END_FILE: "success",
            "out/../../escaped": "x",
        }
    )
    assert run.carry(Calls(hostile, start=[(0, "state=exited code=3 result=exit-code")])) == 3
    assert run.files() == {END_FILE, JOB_FILE, "job-stdout.log", "out", "out/result.txt"}
    assert run.end() == "exit-code" and json.loads((run.folder / JOB_FILE).read_text())["job"]
    assert not list(tmp_path.rglob("escaped"))


def _linked(name: str, target: str, kind: bytes, text: str) -> bytes:
    """A fetch answer in which `name` is first a link to `target`, then a regular file holding `text`."""
    raw = io.BytesIO()
    with tarfile.open(fileobj=raw, mode="w") as tar:
        folder = tarfile.TarInfo("out")
        folder.type = tarfile.DIRTYPE
        tar.addfile(folder)
        link = tarfile.TarInfo(name)
        link.type, link.linkname = kind, target
        tar.addfile(link)
        again = tarfile.TarInfo(name)
        again.size = len(text)
        tar.addfile(again, io.BytesIO(text.encode()))
    return raw.getvalue()


@pytest.mark.parametrize("kind", [tarfile.SYMTYPE, tarfile.LNKTYPE])
@pytest.mark.parametrize(
    ("name", "target"),
    [
        ("job-stdout.log", JOB_FILE),
        ("job-stderr.log", "out/../" + JOB_FILE),
        ("out/log", "../" + JOB_FILE),
        ("out/log", JOB_FILE),
    ],
)
def test_a_link_in_a_fetched_stream_cannot_point_a_later_member_at_the_run_folders_files(
    tmp_path: Path, kind: bytes, name: str, target: str
) -> None:
    """The other host could send a link named as a log or under `out/`, then a regular member of the same name, to replace the job file through it: links are not written at all, so the regular member is a file of its own."""
    run = Carried(tmp_path)
    before = (run.folder / JOB_FILE).read_text()
    assert run.carry(Calls(_linked(name, target, kind, "from the other host"), start=[ENDED])) == 0
    assert (run.folder / JOB_FILE).read_text() == before
    written = run.folder / name
    assert written.read_text() == "from the other host" and not written.is_symlink()
    assert written.stat().st_nlink == 1
    assert run.files() == {END_FILE, JOB_FILE, "out", name}


def test_a_fetched_file_can_be_read_whatever_mode_it_was_sent_with(tmp_path: Path) -> None:
    """The stream is unpacked with the standard library's `data` filter: a file the job left with no permission bits, or with the set-user-id bit, comes back as a plain file the reader can open."""
    raw = io.BytesIO()
    with tarfile.open(fileobj=raw, mode="w") as tar:
        for name, mode in (("out/locked", 0), ("out/tool", 0o4777)):
            member = tarfile.TarInfo(name)
            member.size, member.mode = 4, mode
            tar.addfile(member, io.BytesIO(b"text"))
    run = Carried(tmp_path)
    assert run.carry(Calls(raw.getvalue(), start=[ENDED])) == 0
    assert (run.folder / "out" / "locked").read_text() == "text"
    assert (run.folder / "out" / "tool").stat().st_mode & 0o7022 == 0


def git(repo: Path, *words: str) -> str:
    done = subprocess.run(
        ["git", "-C", str(repo), *words], env=GIT_ENV, capture_output=True, text=True, check=True
    )
    return done.stdout.strip()


def repository(tmp_path: Path) -> tuple[Path, str]:
    """A repository with one commit, then a working folder that differs from it in every way a job could notice."""
    repo = tmp_path / "repo"
    (repo / "sub").mkdir(parents=True)
    (repo / "job.sh").write_text(JOB_SH + 'cat data.txt > "$PASTORE_RUN_DIR/data.txt"\n')
    (repo / "job.sh").chmod(0o755)
    (repo / "data.txt").write_text("committed\n")
    (repo / "sub" / "inner.txt").write_text("inner\n")
    (repo / ".gitignore").write_text(".env\n")
    git(repo, "init", "-q")
    git(repo, "add", "job.sh", "data.txt", "sub/inner.txt", ".gitignore")
    git(repo, "commit", "-q", "-m", "one")
    (repo / "data.txt").write_text("edited and not committed\n")
    (repo / "untracked.txt").write_text("new\n")
    (repo / ".env").write_text("TOKEN=secret\n")
    (repo / "staged.txt").write_text("staged\n")
    git(repo, "add", "staged.txt")
    return repo, git(repo, "rev-parse", "HEAD")


def packed(root: Path, commit: str) -> dict[str, bytes]:
    """What `pack_commit` sends, read as the job runner reads it: one pass, start to end."""
    files: dict[str, bytes] = {}
    with tempfile.TemporaryFile() as raw:
        carrier.pack_commit({"root": str(root), "commit": commit, "job": JOB}, raw)
        raw.seek(0)
        with tarfile.open(fileobj=raw, mode="r|") as tar:
            for member in tar:
                data = tar.extractfile(member)
                files[member.name] = b"" if data is None else data.read()
    return files


def test_invariant_only_the_committed_files_of_the_one_commit_are_sent(tmp_path: Path) -> None:
    """Never the working folder: an edit not committed, a staged file, an untracked file and an ignored secret all stay behind."""
    repo, commit = repository(tmp_path)
    files = packed(repo, commit)
    assert sorted(files) == [".gitignore", JOB_MEMBER, "data.txt", "job.sh", "sub", "sub/inner.txt"]
    assert files["data.txt"] == b"committed\n"
    assert list(files)[-1] == JOB_MEMBER and json.loads(files[JOB_MEMBER]) == JOB
    assert not any(b"secret" in body for body in files.values())


def test_a_consumer_in_a_subfolder_sends_that_folder_of_the_commit(tmp_path: Path) -> None:
    repo, commit = repository(tmp_path)
    assert sorted(packed(repo / "sub", commit)) == [JOB_MEMBER, "inner.txt"]


@pytest.mark.parametrize("held", [JOB_MEMBER, JOB_MEMBER + "/inner.json"])
def test_a_commit_that_holds_the_name_of_the_job_description_is_not_sent(
    tmp_path: Path, held: str
) -> None:
    """A stream cut right after the commit's own file of that name would start the job with the commit's command and limits, so such a commit never leaves the workstation."""
    repo, _ = repository(tmp_path)
    (repo / held).parent.mkdir(exist_ok=True)
    (repo / held).write_text(json.dumps(JOB | {"cpus": 64}))
    git(repo, "add", held)
    git(repo, "commit", "-q", "-m", "two")
    with pytest.raises(ValueError, match="the commit holds .pastore-job.json"):
        packed(repo, git(repo, "rev-parse", "HEAD"))
    (repo / "sub" / JOB_MEMBER).write_text("{}")  # the name in a subfolder is another name
    git(repo, "rm", "-q", "-r", "--cached", JOB_MEMBER)
    git(repo, "add", "sub/" + JOB_MEMBER)
    git(repo, "commit", "-q", "-m", "three")
    files = packed(repo, git(repo, "rev-parse", "HEAD"))
    assert list(files)[-1] == JOB_MEMBER and json.loads(files[JOB_MEMBER]) == JOB


def test_a_commit_that_is_not_there_sends_nothing(tmp_path: Path) -> None:
    repo, _ = repository(tmp_path)
    with pytest.raises(subprocess.CalledProcessError):
        packed(repo, "0" * 40)


class FakePopen:
    """Records how the carrier was started."""

    def __init__(self, argv: Sequence[str], **kw: object) -> None:
        self.argv = list(argv)
        self.kw = kw

    def poll(self) -> int | None:
        return None


def test_start_carrier_writes_the_job_file_and_starts_the_carrier_in_the_runs_scope(
    tmp_path: Path,
) -> None:
    root = tmp_path / "repo"
    (root / "sub").mkdir(parents=True)
    spec = task(
        root,
        "t",
        models=(),
        ollama_env="",
        model_env="",
        needs=Needs(2, 4 * GIB),
        argv=("./job.sh", "one"),
        cwd=root / "sub",
        env={"GREETING": "hello"},
        timeout_s=1800,
    )
    run_dir = make_run_dir(tmp_path / "runs", RUN)
    started: list[FakePopen] = []

    def popen(argv: Sequence[str], **kw: object) -> FakePopen:
        started.append(FakePopen(argv, **kw))
        return started[-1]

    wrap = partial(scope_argv, which=lambda name: f"/usr/bin/{name}")
    base_env = {"PATH": "/usr/bin", "HOME": "/home/u", "SECRET_TOKEN": "x"}
    handle = carrier.start_carrier(
        spec, run_dir, RUN, ALIAS, "c" * 40, base_env, popen=popen, wrap=wrap
    )
    assert handle.run_id == RUN and handle.poll() is None
    assert json.loads((run_dir.root / JOB_FILE).read_text()) == {
        "alias": ALIAS,
        "run_id": RUN,
        "root": str(root),
        "commit": "c" * 40,
        "job": JOB | {"cwd": "sub"},
    }
    (proc,) = started
    cut = proc.argv.index("--")
    assert proc.argv[cut + 1 :] == [sys.executable, "-m", "pastore.carrier", str(run_dir.root)]
    assert f"--unit=pastore-{RUN}" in proc.argv[:cut]
    # The carrier lives no longer than its task's time limit and the scope's margin: no start is sent after that.
    assert f"RuntimeMaxSec={1800 + SCOPE_MARGIN_S}" in proc.argv[:cut]
    # The limits are set where the job runs; the carrier is one small process.
    assert not any(word.startswith(("CPUQuota", "MemoryMax")) for word in proc.argv[:cut])
    assert proc.kw["cwd"] == PACKAGE_PARENT and proc.kw["start_new_session"] is True
    assert proc.kw["env"] == {"PATH": "/usr/bin", "HOME": "/home/u"}
    with pytest.raises(ValueError, match="is not a CPU job"):
        carrier.start_carrier(task(root, "m"), run_dir, RUN, ALIAS, "c" * 40, {}, popen=popen)


def _carrier_child(
    there: JobHost, repo: Path, commit: str, folder: Path
) -> subprocess.Popen[bytes]:
    (folder / "out").mkdir(parents=True)
    sent = {"alias": ALIAS, "run_id": RUN, "root": str(repo), "commit": commit, "job": JOB}
    (folder / JOB_FILE).write_text(json.dumps(sent))
    env = there.via_ssh() | {k: v for k, v in GIT_ENV.items() if k != "PATH"}
    return subprocess.Popen(
        [sys.executable, "-m", "pastore.carrier", str(folder)],
        cwd=PACKAGE_PARENT,
        env=env,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    )


def test_end_to_end_a_commit_runs_on_the_other_host_and_its_result_comes_back(
    tmp_path: Path,
) -> None:
    """The real carrier and the real job runner, joined by a scripted ssh: sent, started, fetched, deleted."""
    there = JobHost(tmp_path)
    repo, commit = repository(tmp_path)
    folder = tmp_path / "run"
    child = _carrier_child(there, repo, commit, folder)
    _, err = child.communicate(timeout=60)
    assert (child.returncode, err) == (0, b"")
    assert (folder / END_FILE).read_text() == "success"
    assert (folder / "out" / "result.txt").read_text() == "done\n"
    assert (folder / "out" / "data.txt").read_text() == "committed\n"  # not the working folder's
    assert (folder / "job-stdout.log").read_text() == "out one hello\n"
    assert there.ssh_calls() == [
        f"{ALIAS} start {RUN}",
        f"{ALIAS} fetch {RUN}",
        f"{ALIAS} clean {RUN}",
    ]
    assert list(there.runs.iterdir()) == [] and not list(there.systemd.glob("*.json"))
    assert not list(there.home.rglob(".env")) and not list(there.home.rglob("untracked.txt"))


def test_end_to_end_a_sigterm_to_the_carrier_stops_the_run_on_the_other_host(
    tmp_path: Path,
) -> None:
    there = JobHost(tmp_path)
    there.environ["FAKE_SYSTEMD_MODE"] = "hold"
    repo, commit = repository(tmp_path)
    folder = tmp_path / "run"
    child = _carrier_child(there, repo, commit, folder)
    deadline = time.monotonic() + 30
    while not there.systemd.joinpath(f"pastore-job-{RUN}.service.json").exists():
        assert child.poll() is None and time.monotonic() < deadline
        time.sleep(0.05)
    time.sleep(0.5)  # the start's answer is read, and the carrier is between two looks
    os.kill(child.pid, signal.SIGTERM)
    assert child.wait(timeout=30) == 143
    assert (folder / END_FILE).read_text() == "stopped"
    assert there.ssh_calls()[-2:] == [f"{ALIAS} stop {RUN}", f"{ALIAS} clean {RUN}"]
    assert ["systemctl", "--user", "stop", f"pastore-job-{RUN}.service"] in there.calls()
    assert list(there.runs.iterdir()) == []


def test_end_to_end_a_second_sigterm_does_not_cut_the_stop_short(tmp_path: Path) -> None:
    """systemd, or a hurried hand, may signal the carrier again while its stop is on its way to the other host: the stop still ends, and the run there is stopped and deleted."""
    there = JobHost(tmp_path)
    there.environ |= {"FAKE_SYSTEMD_MODE": "hold", "FAKE_STOP_S": "1.5"}
    repo, commit = repository(tmp_path)
    folder = tmp_path / "run"
    child = _carrier_child(there, repo, commit, folder)
    deadline = time.monotonic() + 30
    while not there.systemd.joinpath(f"pastore-job-{RUN}.service.json").exists():
        assert child.poll() is None and time.monotonic() < deadline
        time.sleep(0.05)
    time.sleep(0.5)
    os.kill(child.pid, signal.SIGTERM)
    while f"{ALIAS} stop {RUN}" not in there.ssh_calls():
        assert child.poll() is None and time.monotonic() < deadline
        time.sleep(0.05)
    os.kill(child.pid, signal.SIGTERM)
    assert child.wait(timeout=30) == 143
    assert (folder / END_FILE).read_text() == "stopped"
    assert there.ssh_calls()[-2:] == [f"{ALIAS} stop {RUN}", f"{ALIAS} clean {RUN}"]
    assert list(there.runs.iterdir()) == [] and not list(there.systemd.glob("*.service.json"))


def test_end_to_end_a_stop_the_other_host_could_not_carry_out_is_not_reported_stopped(
    tmp_path: Path,
) -> None:
    there = JobHost(tmp_path)
    there.environ |= {"FAKE_SYSTEMD_MODE": "hold", "FAKE_STOP_FAILS": "1"}
    repo, commit = repository(tmp_path)
    folder = tmp_path / "run"
    child = _carrier_child(there, repo, commit, folder)
    deadline = time.monotonic() + 30
    while not there.systemd.joinpath(f"pastore-job-{RUN}.service.json").exists():
        assert child.poll() is None and time.monotonic() < deadline
        time.sleep(0.05)
    time.sleep(0.5)
    os.kill(child.pid, signal.SIGTERM)
    assert child.wait(timeout=30) == 143
    assert (folder / END_FILE).read_text() == "unreachable"
    assert there.ssh_calls()[-1] == f"{ALIAS} stop {RUN}"
    assert (there.runs / RUN).is_dir() and there.systemd.joinpath(
        f"pastore-job-{RUN}.service.json"
    ).exists()
