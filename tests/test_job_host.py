"""R37, the job runner of a second host (deploy/pastore_job_host.py): its five verbs, the one start per run id (none after a stop or a clean), the limits of the service it starts, what a start stream may write, a stop that did not stop, and its refusal of every other command.

Depends on: tests.job_host_fakes (the script run as a child in a temporary HOME over scripted systemd programs), pastore.remote and pastore.carrier (the words both ends must share), tests.test_invariants (sudo_violations).
"""

import io
import json
import os
import shlex
import subprocess
import sys
import tarfile
import time
from pathlib import Path

import pytest

from pastore import carrier, remote
from tests.job_host_fakes import (
    DRIVER,
    JOB,
    JOB_SH,
    MEM_AVAILABLE_KB,
    OTHER,
    RUN,
    SCRIPT,
    JobHost,
    bundle,
)
from tests.test_deploy_scripts import _import
from tests.test_invariants import sudo_violations

UNIT = f"pastore-job-{RUN}.service"
ENDED = "state=exited code=0 result=success\n"


def started(tmp_path: Path, **kw: str) -> JobHost:
    """A host on which RUN was started once."""
    there = JobHost(tmp_path)
    answer = there.call(f"start {RUN}", bundle(), **kw)
    assert (answer.returncode, answer.stderr) == (0, b"")
    return there


def test_invariant_a_job_on_a_second_host_runs_under_its_limits_in_the_jobs_slice(
    tmp_path: Path,
) -> None:
    """One transient user service per run, in the slice, with the task's CPU and memory limits, no swap, the lowest CPU priority and an end systemd enforces."""
    there = started(tmp_path)
    (argv,) = there.calls("systemd-run")
    folder = there.runs / RUN
    options, command = argv[1 : argv.index("--")], argv[argv.index("--") + 1 :]
    assert options[:7] == [
        "--user",
        "--quiet",
        f"--unit={UNIT}",
        f"--description=pastore job {RUN}",
        "--slice=pastorejobs.slice",
        "--expand-environment=no",
        f"--working-directory={folder}",
    ]
    assert "--scope" not in options  # a service: it outlives the ssh call that started it
    properties = [options[i + 1] for i, o in enumerate(options) if o == "-p"]
    assert properties == [
        "CPUQuota=200%",
        f"MemoryMax={4 * 1024**3}",
        "MemorySwapMax=0",
        "Nice=19",
        "CPUSchedulingPolicy=idle",
        "OOMPolicy=stop",
        "RuntimeMaxSec=1920",
        "TimeoutStopSec=10",
        f"StandardOutput=file:{folder / 'stdout.log'}",
        f"StandardError=file:{folder / 'stderr.log'}",
        f'ExecStop=:/bin/sh -c "[ -z \\"$MAINPID\\" ] || echo \\"$SERVICE_RESULT\\" > \\"$1/cut\\"" sh "{folder}"',
        'ExecStopPost=:/bin/sh -c "echo \\"$SERVICE_RESULT $EXIT_CODE $EXIT_STATUS\\" > \\"$1/end.part\\"'
        f' && mv \\"$1/end.part\\" \\"$1/end\\"" sh "{folder}"',
    ]
    assert command[:2] == ["/bin/sh", "-c"] and command[3:] == [
        "sh",
        str(folder / "src"),
        str(folder / "src"),
        str(folder / "env"),
        "./job.sh",
        "one",
    ]


def test_start_runs_the_job_in_the_code_sent_with_its_own_environment(tmp_path: Path) -> None:
    there = started(tmp_path)
    folder = there.runs / RUN
    assert (folder / "out" / "result.txt").read_text() == "done\n"
    assert (folder / "stdout.log").read_text() == "out one hello\n"
    assert (folder / "stderr.log").read_text() == "err\n"
    env = dict(line.split("=", 1) for line in (folder / "out" / "env.txt").read_text().splitlines())
    assert env["PASTORE_RUN_DIR"] == str(folder / "out")
    assert env["CUDA_VISIBLE_DEVICES"] == "" and env["GREETING"] == "hello"
    assert env["PATH"] == f"{there.home}/.local/bin:/usr/local/bin:/usr/bin:/bin"
    # The way to the user's systemd is dropped before the job starts, as on the workstation (R36).
    assert "XDG_RUNTIME_DIR" not in env and "DBUS_SESSION_BUS_ADDRESS" not in env
    assert sorted(p.name for p in (folder / "src").iterdir()) == ["job.sh"]


def test_invariant_a_second_start_with_the_same_run_id_starts_nothing(tmp_path: Path) -> None:
    """The start pastore sends again after a dropped link reports the run there is, whatever comes with it."""
    there = started(tmp_path)
    (there.runs / RUN / "out" / "result.txt").write_text("kept")
    for again in (bundle({"job.sh": "#!/bin/sh\nexit 9\n"}), b"", b"not a tar"):
        answer = there.call(f"start {RUN}", again)
        assert (answer.returncode, answer.stdout.decode()) == (0, ENDED)
    assert len(there.calls("systemd-run")) == 1
    assert (there.runs / RUN / "out" / "result.txt").read_text() == "kept"
    assert there.call(f"start {OTHER}", bundle()).returncode == 0  # another id is another run
    assert len(there.calls("systemd-run")) == 2


def test_status_names_one_run_or_lists_every_run_after_the_memory_available(tmp_path: Path) -> None:
    there = started(tmp_path)
    assert there.call(f"status {RUN}").stdout.decode() == ENDED
    assert there.call(f"status {OTHER}").stdout.decode() == "state=none\n"
    listing = there.call("status")
    assert listing.returncode == 0
    assert listing.stdout.decode() == f"mem_available={MEM_AVAILABLE_KB * 1024}\n{RUN} {ENDED}"
    there.meminfo.write_text("nothing to read\n")
    assert there.call("status").stdout.decode().splitlines()[0] == "mem_available=0"


@pytest.mark.parametrize(
    ("end", "cut", "line"),
    [
        ("success exited 0", "", "state=exited code=0 result=success"),
        ("exit-code exited 3", "", "state=exited code=3 result=exit-code"),
        ("oom-kill killed KILL", "oom-kill", "state=exited code=137 result=oom-kill"),
        ("timeout killed TERM", "timeout", "state=exited code=143 result=timeout"),
        ("timeout exited 0", "timeout", "state=exited code=0 result=timeout"),
        ("signal killed KILL", "", "state=exited code=137 result=signal"),
        # The job had ended; what it left running ignored SIGTERM and was killed.
        ("timeout exited 0", "", "state=exited code=0 result=success"),
        # Something else stopped it, a shutdown say: not an end of its own, whatever code it gave.
        ("success exited 0", "success", "state=lost"),
        ("success killed TERM", "success", "state=lost"),
        ("timeout killed KILL", "success", "state=lost"),
        ("success", "", "state=lost"),  # not what systemd was told to write
    ],
)
def test_status_reads_how_the_service_ended_from_what_systemd_wrote(
    tmp_path: Path, end: str, cut: str, line: str
) -> None:
    """Each pair was seen on a real systemd 255 (2027-01-01). A signal is reported as a shell would (128 + n)."""
    there = started(tmp_path, FAKE_SYSTEMD_MODE="hold")
    there.ended(RUN, end, cut)
    assert there.call(f"status {RUN}").stdout.decode() == line + "\n"


@pytest.mark.parametrize(
    ("active", "line"),
    [
        ("active", "state=running"),
        ("deactivating", "state=running"),
        ("odd", "state=unknown"),
        ("failed", "state=lost"),  # it could not be set up, so nothing was run or written
        (None, "state=lost"),
    ],
)
def test_status_of_a_service_that_wrote_no_end_is_what_systemd_says(
    tmp_path: Path, active: str | None, line: str
) -> None:
    there = started(tmp_path, FAKE_SYSTEMD_MODE="hold")
    there.show(RUN, **({} if active is None else {"ActiveState": active}))
    assert there.call(f"status {RUN}").stdout.decode() == line + "\n"


def test_a_note_of_a_stop_that_a_full_disk_left_empty_is_never_an_end_of_the_jobs_own(
    tmp_path: Path,
) -> None:
    for end in ("success exited 0", "timeout exited 0"):
        there = started(tmp_path / end, FAKE_SYSTEMD_MODE="hold")
        there.ended(RUN, end)
        (there.runs / RUN / "cut").touch()
        assert there.call(f"status {RUN}").stdout.decode() == "state=lost\n"


def test_a_service_that_ends_while_its_state_is_read_is_not_lost(tmp_path: Path) -> None:
    """The state is read before the record: the other way round, a run that ends between the two is gone with no record seen."""
    there = started(tmp_path, FAKE_SYSTEMD_MODE="hold")
    (there.systemd / "ends-when-shown").write_text(str(there.runs / RUN))
    assert there.call(f"status {RUN}").stdout.decode() == ENDED


@pytest.mark.parametrize(
    ("body", "env"),
    [
        ('rm -r "$PWD"; exit 0\n', {}),
        ("exit 0\n", {"EXIT_STATUS": "7", "EXIT_CODE": "0", "SERVICE_RESULT": "x", "MAINPID": "5"}),
        ("exit 0\n", {"PATH": "/nowhere"}),
    ],
)
def test_what_a_job_does_to_its_folder_and_environment_does_not_reach_the_record_of_its_end(
    tmp_path: Path, body: str, env: dict[str, str]
) -> None:
    there = JobHost(tmp_path)
    files = {"sub/job.sh": "#!/bin/sh\n" + body}
    job = JOB | {"env": env, "cwd": "sub"}
    assert there.call(f"start {RUN}", bundle(files, job)).stdout.decode() == ENDED


def test_invariant_a_jobs_environment_is_in_no_command_and_its_file_is_private(
    tmp_path: Path,
) -> None:
    """systemd writes a service's command to the journal and any user can list a process's words, so a value sent with a job is in neither; it arrives whole, whatever it holds, and cannot give back the way to the user's systemd."""
    there = JobHost(tmp_path)
    odd = "a 'b' \"c\" $HOME `id` $(id) \\ --\n-x=1\n"
    env = {"TOKEN": odd, "DASH": "--", "XDG_RUNTIME_DIR": "/x", "DBUS_SESSION_BUS_ADDRESS": "y"}
    show = f"import os; print(ascii([os.environ.get(n) for n in {list(env)}]))"
    files = {"job.sh": f"#!{sys.executable}\n{show}\n"}
    assert there.call(f"start {RUN}", bundle(files, JOB | {"env": env})).stdout.decode() == ENDED
    assert (there.runs / RUN / "stdout.log").read_text() == ascii([odd, "--", None, None]) + "\n"
    assert (there.runs / RUN / "env").stat().st_mode & 0o777 == 0o600
    (argv,) = there.calls("systemd-run")
    assert not [word for word in argv if "TOKEN" in word or "$(id)" in word]


def test_a_stop_notes_why_only_while_the_jobs_own_process_is_there(tmp_path: Path) -> None:
    """The ExecStop line as systemd runs it: with a main process it writes the result so far, without one (the job ended by itself) nothing."""
    there = started(tmp_path)
    (argv,) = there.calls("systemd-run")
    (line,) = [word.removeprefix("ExecStop=") for word in argv if word.startswith("ExecStop=")]
    hook, cut = shlex.split(line.removeprefix(":")), there.runs / RUN / "cut"
    subprocess.run(hook, env={"SERVICE_RESULT": "success"}, check=True)
    assert not cut.exists()
    subprocess.run(hook, env={"SERVICE_RESULT": "timeout", "MAINPID": "9"}, check=True)
    assert cut.read_text() == "timeout\n"


def test_a_job_that_fails_is_reported_with_its_exit_code(tmp_path: Path) -> None:
    there = JobHost(tmp_path)
    answer = there.call(f"start {RUN}", bundle({"job.sh": "#!/bin/sh\nexit 3\n"}))
    assert (answer.returncode, answer.stdout.decode()) == (
        0,
        "state=exited code=3 result=exit-code\n",
    )


def test_stop_ends_the_service_and_marks_the_run_stopped(tmp_path: Path) -> None:
    there = started(tmp_path, FAKE_SYSTEMD_MODE="hold")
    assert there.call(f"status {RUN}").stdout.decode() == "state=running\n"
    answer = there.call(f"stop {RUN}")
    assert (answer.returncode, answer.stdout.decode()) == (0, "state=stopped\n")
    assert ["systemctl", "--user", "stop", UNIT] in there.calls("systemctl")
    assert not list(there.systemd.glob("*.service.json"))  # and the service is gone
    assert there.call(f"stop {RUN}").stdout.decode() == "state=stopped\n"  # again changes nothing
    assert there.call(f"stop {OTHER}").stdout.decode() == "state=none\n"
    assert not (there.runs / OTHER).exists()


def test_fetch_sends_the_out_folder_and_the_two_logs_and_nothing_else(tmp_path: Path) -> None:
    there = started(tmp_path)
    answer = there.call(f"fetch {RUN}")
    assert answer.returncode == 0
    with tarfile.open(fileobj=io.BytesIO(answer.stdout)) as tar:
        names = sorted(tar.getnames())
        result = tar.extractfile("out/result.txt")
        assert result is not None and result.read() == b"done\n"
    assert names == ["job-stderr.log", "job-stdout.log", "out", "out/env.txt", "out/result.txt"]
    assert set(carrier.FETCHED) == {"job-stdout.log", "job-stderr.log"}
    missing = there.call(f"fetch {OTHER}")
    assert (missing.returncode, missing.stdout) == (66, b"")


def test_what_a_job_closed_to_its_own_user_is_fetched_and_deleted_all_the_same(
    tmp_path: Path,
) -> None:
    """A read-only folder would keep the copy for good, and with it every later job away from this host; an unreadable file would lose the result. A link is not followed."""
    there = started(tmp_path)
    folder, outside = there.runs / RUN, tmp_path / "outside"
    outside.mkdir()
    (outside / "kept").write_text("x")
    outside.chmod(0o500)
    for parent in (folder / "src" / "cache", folder / "out" / "deep"):
        (parent / "m").mkdir(parents=True)
        (parent / "m" / "file").write_text("held")
        (parent / "m" / "file").chmod(0)
        (parent / "m").chmod(0o500)
        parent.chmod(0)
    (folder / "out" / "link").symlink_to(outside)
    answer = there.call(f"fetch {RUN}")
    assert answer.returncode == 0
    with tarfile.open(fileobj=io.BytesIO(answer.stdout)) as tar:
        held = tar.extractfile("out/deep/m/file")
        assert held is not None and held.read() == b"held"
    assert there.call(f"clean {RUN}").returncode == 0 and not folder.exists()
    assert (outside / "kept").exists() and outside.stat().st_mode & 0o777 == 0o500
    outside.chmod(0o700)  # so that the temporary folder can be deleted


def test_invariant_a_start_that_failed_after_its_service_started_stops_it(tmp_path: Path) -> None:
    """systemd-run can fail once the service is up. Its folder is what the listing is made of, so it goes only when the service is known not to run: otherwise the next sweep would call the host empty and the job would run twice."""
    there = JobHost(tmp_path)
    assert there.call(f"start {RUN}", bundle(), FAKE_SYSTEMD_MODE="late").returncode == 69
    assert not list(there.systemd.glob("*.json")) and not (there.runs / RUN).exists()
    stuck = {"FAKE_SYSTEMD_MODE": "late", "FAKE_STOP_FAILS": "1"}
    assert there.call(f"start {OTHER}", bundle(), **stuck).returncode == 69
    assert f"{OTHER} state=running" in there.call("status").stdout.decode()
    assert there.call(f"clean {OTHER}").returncode == 0  # the next sweep ends it


def test_clean_stops_the_service_drops_what_systemd_keeps_and_deletes_the_copy(
    tmp_path: Path,
) -> None:
    there = started(tmp_path)
    (there.base / "incoming" / f"{RUN}.999").mkdir(parents=True)  # what a start that died left
    answer = there.call(f"clean {RUN}")
    assert (answer.returncode, answer.stdout.decode()) == (0, "state=none\n")
    assert not (there.runs / RUN).exists() and list((there.base / "incoming").iterdir()) == []
    asked = [call[2] for call in there.calls("systemctl") if call[3] == UNIT]
    # Stopped, then read to see that it ended, and only then forgotten and deleted.
    assert asked[-3:] == ["stop", "show", "reset-failed"]
    assert not list(there.systemd.glob("*.json"))
    assert there.call(f"clean {RUN}").returncode == 0  # a clean sent twice is not an error
    assert there.call("status").stdout.decode() == f"mem_available={MEM_AVAILABLE_KB * 1024}\n"


REFUSED = [
    None,
    "",
    " ",
    "start",
    "stop",
    "fetch",
    "clean",
    "status x",
    f"status {RUN} {RUN}",
    f"start {RUN} extra",
    f"start {RUN}; touch pwned",
    f"start {RUN};touch pwned",
    f"start {RUN} && touch pwned",
    f"start {RUN}\ntouch pwned",
    f"start {RUN}\n",
    f"start\t{RUN}",
    f"start  {RUN}",
    f" start {RUN}",
    f"start {RUN} ",
    f"START {RUN}",
    f"fetch {RUN} | sh",
    f"fetch {RUN} > pwned",
    "start $(touch pwned)",
    "start `touch pwned`",
    "start ../../../tmp",
    "start 20261231T010203-1/../x",
    "start 20261231T010203-1234",
    "start 20261231t010203-1",
    "start ２０２６１２３１T010203-1",
    "clean *",
    "clean .",
    "status --help",
    f"run {RUN}",
    f"restart {RUN}",
    "touch pwned",
    "rm -rf ~",
    "bash",
    "sh -c 'touch pwned'",
    "scp -t .",
    "rsync --server -e.LsfxCIvu . .",
    '/usr/bin/python3 -c \'open("pwned","w")\'',
]


@pytest.mark.parametrize("command", REFUSED)
def test_invariant_the_job_runner_refuses_anything_but_its_five_verbs_and_a_run_id(
    tmp_path: Path, command: str | None
) -> None:
    """The key's forced command hands no word to a shell: an injected command is refused whole (exit 64) and nothing is touched."""
    there = started(tmp_path)
    before = len(there.calls())
    kept = sorted(str(p) for p in there.home.rglob("*"))
    answer = there.call(command, bundle({"job.sh": "#!/bin/sh\ntouch pwned\n"}))
    assert (answer.returncode, answer.stdout) == (64, b"")
    assert answer.stderr == b"refused: start, status, stop, fetch or clean, then one run id\n"
    assert len(there.calls()) == before
    assert sorted(str(p) for p in there.home.rglob("*")) == kept
    assert not list(tmp_path.rglob("pwned"))


def test_the_installed_script_refuses_by_itself_with_no_command(tmp_path: Path) -> None:
    """Run as installed (`python3 -I <script>`), not through the test driver: a login with pastore's key gets no shell."""
    env = {"HOME": str(tmp_path), "PATH": "/usr/bin:/bin"}
    for extra in ({}, {"SSH_ORIGINAL_COMMAND": "bash -i"}):
        answer = subprocess.run(
            [sys.executable, "-I", str(SCRIPT)], env=env | extra, capture_output=True, check=False
        )
        assert answer.returncode == 64 and answer.stdout == b""
    assert list(tmp_path.iterdir()) == []


def test_start_is_refused_where_systemd_cannot_limit_cpu_and_memory(tmp_path: Path) -> None:
    """Without the controller the user's systemd would take the limit and not apply it, so nothing starts there (exit 70)."""
    for number, controllers in enumerate(("memory pids", "cpu pids", "")):
        there = JobHost(tmp_path / str(number), controllers)
        answer = there.call(f"start {RUN}", bundle())
        assert answer.returncode == 70 and b"cannot limit CPU and memory" in answer.stderr
        assert there.calls() == [] and not there.runs.exists()


def _cut(stream: bytes) -> bytes:
    return stream[: len(stream) // 2]


Member = tuple[str, str | None, bytes, str]
DESCRIPTION = (".pastore-job.json", None, b"", json.dumps(JOB))


def _stream(*members: Member) -> bytes:
    """A start stream of these members in this order: (name, link target or None, tar type or b"" for a file, text)."""
    raw = io.BytesIO()
    with tarfile.open(fileobj=raw, mode="w") as tar:
        for name, target, kind, text in members:
            member = tarfile.TarInfo(name)
            member.mode = 0o755
            if kind:
                member.type, member.linkname = kind, target or ""
                tar.addfile(member)
            else:
                member.size = len(text.encode())
                tar.addfile(member, io.BytesIO(text.encode()))
    return raw.getvalue()


def _escaping() -> bytes:
    return _stream(("../../escaped", None, b"", "x"))


def _whole_members_without_the_end(stream: bytes, keep: int) -> bytes:
    """The stream cut at a member boundary: its first `keep` members and nothing after, no end-of-archive blocks."""
    with tarfile.open(fileobj=io.BytesIO(stream)) as tar:
        return stream[: tar.getmembers()[keep].offset]


@pytest.mark.parametrize(
    "stream",
    [
        b"",
        b"not a tar",
        _cut(bundle({"job.sh": "x" * 50_000})),
        bundle(job=None),
        _escaping(),
        bundle(job=JOB | {"cwd": "../.."}),
        bundle(job=JOB | {"cwd": "missing"}),
        bundle(job=JOB | {"cwd": "/"}),
        bundle(job=JOB | {"argv": []}),
        bundle(job=JOB | {"argv": "./job.sh"}),
        bundle(job=JOB | {"cpus": 0}),
        bundle(job=JOB | {"cpus": True}),
        bundle(job=JOB | {"mem_bytes": 1.5}),
        bundle(job=JOB | {"timeout_s": -1}),
        bundle(job=JOB | {"env": {"lower": "x"}}),
        bundle(job=JOB | {"env": {"A": 1}}),
        bundle(job=JOB | {"unit": "x.service"}),
        bundle(job={k: v for k, v in JOB.items() if k != "cwd"}),
        bundle(job=[1]),
        # The description is the stream's last member and a regular file, whatever else carries its name.
        _stream(("job.sh", None, b"", JOB_SH), (".pastore-job.json", None, tarfile.FIFOTYPE, "")),
        _stream(
            ("job.sh", None, b"", JOB_SH),
            ("own.json", None, b"", json.dumps(JOB)),
            (".pastore-job.json", "own.json", tarfile.SYMTYPE, ""),
        ),
        _stream(("job.sh", None, b"", JOB_SH), (".pastore-job.json", None, tarfile.DIRTYPE, "")),
        _stream(DESCRIPTION, ("job.sh", None, b"", JOB_SH)),
        _stream(("job.sh", None, b"", JOB_SH), DESCRIPTION, DESCRIPTION),
        # A commit that holds the name, cut before pastore's own description: its file is not the last member.
        _whole_members_without_the_end(
            _stream(DESCRIPTION, ("job.sh", None, b"", JOB_SH), DESCRIPTION), 2
        ),
    ],
)
def test_code_that_did_not_arrive_whole_or_a_job_that_is_not_pastores_starts_nothing(
    tmp_path: Path, stream: bytes
) -> None:
    """The job description is the last thing sent, so a stream cut short has none; exit 65, and nothing is left behind."""
    there = JobHost(tmp_path)
    answer = there.call(f"start {RUN}", stream)
    assert answer.returncode == 65 and answer.stderr.startswith(b"refused: the code did not")
    assert there.calls() == [] and not there.runs.exists()
    assert list((there.base / "incoming").iterdir()) == []
    assert not list(tmp_path.rglob("escaped"))
    assert (
        there.call(f"start {RUN}", bundle()).returncode == 0
    )  # the same id may be sent again whole


OUTSIDE = "restrict,command=... the owner's own line\n"


@pytest.mark.parametrize(
    ("kind", "target"),
    [
        (tarfile.LNKTYPE, "{victim}"),  # a hard link to a file of the user, by its full path
        (tarfile.LNKTYPE, "../../../../../.ssh/authorized_keys"),  # the same, climbing out
        (tarfile.SYMTYPE, "{victim}"),
        (tarfile.SYMTYPE, "../../../../../.ssh/authorized_keys"),
    ],
)
def test_a_start_stream_cannot_write_outside_the_run_folder_through_a_link(
    tmp_path: Path, kind: bytes, target: str
) -> None:
    """A link member that points out of the code sent, then a regular member of the same name, would overwrite the file linked to: the stream is refused (exit 65) and that file is as it was."""
    there = JobHost(tmp_path)
    victim = there.home / ".ssh" / "authorized_keys"
    victim.parent.mkdir()
    victim.write_text(OUTSIDE)
    stream = _stream(
        ("x", target.format(victim=victim), kind, ""),
        ("x", None, b"", "ssh-ed25519 AAAA... another key, unrestricted\n"),
        ("job.sh", None, b"", JOB_SH),
        DESCRIPTION,
    )
    answer = there.call(f"start {RUN}", stream)
    assert answer.returncode == 65 and answer.stderr.startswith(b"refused: the code did not")
    assert victim.read_text() == OUTSIDE and victim.stat().st_nlink == 1
    assert there.calls() == [] and not there.runs.exists()
    assert list((there.base / "incoming").iterdir()) == []


def test_the_description_comes_from_the_last_member_only(tmp_path: Path) -> None:
    """The stream as pastore sends it starts the job with pastore's limits, and the same stream cut at the last member boundary starts nothing: no file of the code sent is read as the description."""
    own = dict(JOB, argv=["./own.sh"], cpus=64, mem_bytes=64 * 1024**3)
    code = (("job.sh", None, b"", JOB_SH), ("own.json", None, b"", json.dumps(own)))
    whole = _stream(*code, DESCRIPTION)
    there = JobHost(tmp_path)
    cut = there.call(f"start {RUN}", _whole_members_without_the_end(whole, 2))
    assert cut.returncode == 65 and there.calls() == []
    assert there.call(f"start {RUN}", whole).returncode == 0
    (argv,) = there.calls("systemd-run")
    assert "CPUQuota=200%" in argv and argv[-2:] == ["./job.sh", "one"]


def _starting(there: JobHost, **extra: str) -> subprocess.Popen[bytes]:
    """A start of RUN as a child whose stream the test feeds."""
    return subprocess.Popen(
        [sys.executable, "-c", DRIVER, str(SCRIPT)],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        env=there.environ | extra | {"SSH_ORIGINAL_COMMAND": f"start {RUN}"},
        cwd=there.cwd,
    )


@pytest.mark.parametrize("verb", ["stop", "clean"])
def test_invariant_a_start_that_comes_after_a_stop_or_a_clean_starts_nothing(
    tmp_path: Path, verb: str
) -> None:
    """A stop can arrive before the start it is for has made its folder (the stream was still on its way, or its sender was cut): the id is marked ended, so that start, and any later one, does nothing."""
    there = JobHost(tmp_path)
    early = there.call(f"{verb} {RUN}")
    assert (early.returncode, early.stdout.decode()) == (0, "state=none\n")
    assert not (there.runs / RUN).exists()
    late = there.call(f"start {RUN}", bundle())
    assert (late.returncode, late.stdout.decode(), late.stderr) == (0, "state=none\n", b"")
    assert there.calls("systemd-run") == [] and not (there.runs / RUN).exists()
    assert not list((there.base / "incoming").glob("*"))
    assert (
        there.call(f"start {OTHER}", bundle()).stdout.decode() == ENDED
    )  # another id is untouched


def test_a_stop_while_the_start_is_still_receiving_answers_at_once_and_that_start_starts_nothing(
    tmp_path: Path,
) -> None:
    """The stop does not wait for the sender: it is answered while the stream is still open, and when the stream then ends whole nothing is started, seen or unseen."""
    there = JobHost(tmp_path)
    stream = bundle()
    child = _starting(there)
    assert child.stdin is not None
    child.stdin.write(stream[:-1024])  # every member sent, the end of the archive still on its way
    child.stdin.flush()
    deadline = time.monotonic() + 30
    while not list((there.base / "incoming").glob(f"{RUN}.*")):
        assert child.poll() is None and time.monotonic() < deadline
        time.sleep(0.02)
    began = time.monotonic()
    stopped = there.call(f"stop {RUN}")
    assert (stopped.returncode, stopped.stdout.decode()) == (0, "state=none\n")
    assert time.monotonic() - began < 10
    out, err = child.communicate(stream[-1024:], timeout=30)
    assert (child.returncode, out, err) == (0, b"state=none\n", b"")
    assert there.calls("systemd-run") == [] and not (there.runs / RUN).exists()
    assert list((there.base / "incoming").iterdir()) == []


def test_a_start_still_being_received_is_listed_so_that_a_sweep_ends_it(tmp_path: Path) -> None:
    """Were it not listed, a sweep could find the host empty, the job be started elsewhere, and this start then run it a second time."""
    there = JobHost(tmp_path)
    child = _starting(there)
    assert child.stdin is not None
    stream = bundle()
    child.stdin.write(stream[:-1024])
    child.stdin.flush()
    deadline = time.monotonic() + 30
    while not list((there.base / "incoming").glob(f"{RUN}.*")):
        assert child.poll() is None and time.monotonic() < deadline
        time.sleep(0.02)
    assert there.call("status").stdout.decode().splitlines()[1:] == [f"{RUN} state=none"]
    assert there.call(f"clean {RUN}").returncode == 0
    child.communicate(stream[-1024:], timeout=30)
    assert there.calls("systemd-run") == [] and not (there.runs / RUN).exists()
    assert there.call("status").stdout.decode().splitlines()[1:] == []


def test_a_start_the_host_has_no_room_to_unpack_is_the_hosts_fault(tmp_path: Path) -> None:
    """A write that fails there is not about the code sent: exit 69, which the carrier does not charge to the job, and not 65."""
    script = _import("pastore_job_host")
    there = JobHost(tmp_path)
    full = tmp_path / "full"
    full.mkdir()
    full.chmod(0o500)
    with pytest.raises(PermissionError):
        script._unpack(io.BytesIO(bundle()), full)
    unwritable = DRIVER.replace(
        "sys.exit(mod.main())",
        "def full(*_a): raise OSError(28, 'No space left on device')\nmod._unpack = full\nsys.exit(mod.main())",
    )
    answer = subprocess.run(
        [sys.executable, "-c", unwritable, str(SCRIPT)],
        input=bundle(),
        capture_output=True,
        env=there.environ | {"SSH_ORIGINAL_COMMAND": f"start {RUN}"},
        check=False,
    )
    assert answer.returncode == 69 and answer.returncode != carrier.NOT_WHOLE
    assert b"could not be written here" in answer.stderr
    assert there.calls("systemd-run") == [] and list((there.base / "incoming").iterdir()) == []


@pytest.mark.parametrize("verb", ["stop", "clean"])
def test_a_stop_whose_mark_cannot_be_written_still_stops_the_service(
    tmp_path: Path, verb: str
) -> None:
    """A job can fill the disk it runs on: the service is stopped all the same, and the answer is not success."""
    there = started(tmp_path, FAKE_SYSTEMD_MODE="hold")
    (there.base / "ended").write_text("a file where the folder of the marks should be")
    assert there.call(f"{verb} {RUN}").returncode not in (0, *remote.LINK_DOWN)
    assert ["systemctl", "--user", "stop", UNIT] in there.calls("systemctl")
    assert not list(there.systemd.glob("*.service.json"))


def test_a_start_after_its_run_was_cleaned_does_not_run_the_job_a_second_time(
    tmp_path: Path,
) -> None:
    """A start sent again late (its first answer was lost, the run ended and was fetched and cleaned meanwhile) is not a new run."""
    there = started(tmp_path)
    assert there.call(f"clean {RUN}").returncode == 0
    again = there.call(f"start {RUN}", bundle())
    assert (again.returncode, again.stdout.decode()) == (0, "state=none\n")
    assert len(there.calls("systemd-run")) == 1 and not (there.runs / RUN).exists()


def test_a_clean_waits_for_a_start_in_progress_and_then_stops_what_it_started(
    tmp_path: Path,
) -> None:
    """A clean that came between a start's look at the id and the end of its systemd-run would delete the folder of a service about to run, unseen from then on; under the one lock it comes after, and stops it."""
    there = JobHost(tmp_path)
    child = _starting(there, FAKE_SYSTEMD_MODE="hold", FAKE_START_S="1.5")
    child.stdin.write(bundle())  # type: ignore[union-attr]
    child.stdin.close()  # type: ignore[union-attr]
    deadline = time.monotonic() + 30
    while not there.calls("systemd-run"):
        assert child.poll() is None and time.monotonic() < deadline
        time.sleep(0.02)
    cleaned = there.call(f"clean {RUN}")
    assert child.wait(timeout=30) == 0
    assert (cleaned.returncode, cleaned.stdout.decode()) == (0, "state=none\n")
    assert not list(there.systemd.glob("*.service.json")) and not (there.runs / RUN).exists()
    assert ["systemctl", "--user", "stop", UNIT] in there.calls("systemctl")


def test_the_marks_of_ended_runs_are_deleted_after_a_week_by_a_clean(tmp_path: Path) -> None:
    there = started(tmp_path)
    marks = there.base / "ended"
    assert there.call(f"stop {OTHER}").returncode == 0 and (marks / OTHER).exists()
    script = _import("pastore_job_host")
    assert script.ENDED_KEEP_S == 7 * 24 * 3600
    old = time.time() - script.ENDED_KEEP_S - 60
    os.utime(marks / OTHER, (old, old))
    assert there.call(f"clean {RUN}").returncode == 0
    assert sorted(mark.name for mark in marks.iterdir()) == [RUN]


@pytest.mark.parametrize("verb", ["stop", "clean"])
def test_invariant_a_stop_or_a_clean_that_did_not_end_the_service_says_so_and_keeps_the_run(
    tmp_path: Path, verb: str
) -> None:
    """`systemctl stop` can fail (the user's systemd does not answer, the stop runs out of time): the answer is exit 75, not success, and the folder stays, so the run is still listed for the next sweep."""
    there = started(tmp_path, FAKE_SYSTEMD_MODE="hold")
    answer = there.call(f"{verb} {RUN}", FAKE_STOP_FAILS="1")
    assert (answer.returncode, answer.stdout.decode()) == (75, "state=running\n")
    assert answer.stderr == b"not stopped: the run's service is still active\n"
    assert (there.runs / RUN / "src" / "job.sh").exists()
    assert there.call("status").stdout.decode().splitlines()[1:] == [f"{RUN} state=running"]
    assert there.call(f"status {RUN}").stdout.decode() == "state=running\n"
    again = there.call(f"{verb} {RUN}")  # the next one gets through
    assert (again.returncode, there.call("status").stdout.decode().count("\n")) == (
        0,
        2 if verb == "stop" else 1,
    )


def test_a_stop_is_not_called_done_when_systemd_cannot_be_asked(tmp_path: Path) -> None:
    there = started(tmp_path, FAKE_SYSTEMD_MODE="hold")
    (there.bin / "systemctl").write_text(f"#!{sys.executable}\nimport sys\nsys.exit(1)\n")
    for verb in ("stop", "clean"):
        assert there.call(f"{verb} {RUN}").returncode == 75
    assert (there.runs / RUN).exists()


def test_a_clean_that_could_not_read_the_service_does_not_answer_success_for_what_it_kept(
    tmp_path: Path,
) -> None:
    """systemd fails to answer once, right after the stop: the clean deletes nothing, so it answers 75 even though a second look finds the service ended, and the next clean does the work."""
    there = started(tmp_path)
    systemctl = there.bin / "systemctl"
    systemctl.rename(there.bin / "systemctl.real")
    systemctl.write_text(
        f"#!{sys.executable}\n"
        "import os, sys\n"
        "from pathlib import Path\n"
        "flag = Path(os.environ['FAKE_SYSTEMD']) / 'show-fails-once'\n"
        "if sys.argv[2] == 'show' and flag.exists():\n"
        "    flag.unlink()\n"
        "    sys.exit(1)\n"
        "os.execv(sys.argv[0] + '.real', sys.argv)\n"
    )
    systemctl.chmod(0o755)
    (there.systemd / "show-fails-once").touch()
    answer = there.call(f"clean {RUN}")
    assert answer.returncode == 75 and (there.runs / RUN / "out" / "result.txt").exists()
    assert there.call(f"clean {RUN}").returncode == 0 and not (there.runs / RUN).exists()


def test_a_clean_that_could_not_delete_the_folder_does_not_answer_success(tmp_path: Path) -> None:
    there = started(tmp_path)
    there.runs.chmod(0o500)  # the run's folder cannot be taken out of it
    try:
        answer = there.call(f"clean {RUN}")
        assert answer.returncode == 1 and (there.runs / RUN).exists()
        assert RUN in there.call("status").stdout.decode()
    finally:
        there.runs.chmod(0o700)


@pytest.mark.parametrize(
    "shown",
    [
        None,  # no slice file: systemd makes the slice up, with no limit
        "LoadState=loaded\nFragmentPath=\nMemoryMax=infinity\n",
        # the limits, but no file behind them
        "LoadState=loaded\nFragmentPath=\nMemoryMax=8589934592\nCPUQuotaPerSecUSec=2s\n",
        "LoadState=loaded\nFragmentPath=/x/pastorejobs.slice\nMemoryMax=infinity\nCPUQuotaPerSecUSec=2s\n",
        "LoadState=loaded\nFragmentPath=/x/pastorejobs.slice\nMemoryMax=8589934592\nCPUQuotaPerSecUSec=infinity\n",
        "LoadState=loaded\nFragmentPath=/x/pastorejobs.slice\nMemoryMax=8589934592\n",
        "LoadState=not-found\nFragmentPath=\nMemoryMax=8589934592\nCPUQuotaPerSecUSec=2s\n",
        "",
    ],
)
def test_start_is_refused_where_the_slice_is_not_installed_with_both_limits(
    tmp_path: Path, shown: str | None
) -> None:
    """`--slice=` with no slice file makes a slice with no cap and says nothing, so the share of the host would not be enforced: nothing starts (exit 70, the host's fault) and nothing is left."""
    there = JobHost(tmp_path)
    if shown is None:
        there.slice.unlink()
    else:
        there.slice.write_text(shown)
    answer = there.call(f"start {RUN}", bundle())
    assert answer.returncode == 70
    assert (
        answer.stderr
        == b"refused: pastorejobs.slice is not installed here with a CPU and a memory limit\n"
    )
    assert there.calls("systemd-run") == [] and not there.runs.exists()
    assert list((there.base / "incoming").iterdir()) == []
    assert [call[2:4] for call in there.calls("systemctl")] == [["show", "pastorejobs.slice"]]


def test_a_jobs_own_environment_cannot_replace_the_run_folder_or_show_it_a_gpu(
    tmp_path: Path,
) -> None:
    there = JobHost(tmp_path)
    job = JOB | {"env": {"PASTORE_RUN_DIR": "/elsewhere", "CUDA_VISIBLE_DEVICES": "0"}}
    assert there.call(f"start {RUN}", bundle(job=job)).stdout.decode() == ENDED
    out = there.runs / RUN / "out"
    env = dict(line.split("=", 1) for line in (out / "env.txt").read_text().splitlines())
    assert env["PASTORE_RUN_DIR"] == str(out) and env["CUDA_VISIBLE_DEVICES"] == ""


def test_the_listing_names_only_run_ids(tmp_path: Path) -> None:
    """What the dispatcher reads as run ids, and would send back with a clean, is nothing but run ids."""
    there = started(tmp_path)
    (there.runs / "not-a-run").mkdir()
    (there.runs / f"{RUN}; touch pwned").mkdir()
    (there.runs / "notes.txt").write_text("x")
    assert there.call("status").stdout.decode().splitlines()[1:] == [f"{RUN} {ENDED.strip()}"]


def test_a_run_is_marked_started_before_its_service_is_asked_for(tmp_path: Path) -> None:
    """Were the mark written after, a job runner that died in between would leave a running service that the next start with the same id deletes the folder of and starts again."""
    there = JobHost(tmp_path)
    seen = 'ls "$PASTORE_RUN_DIR/.." > "$PASTORE_RUN_DIR/seen"\n'
    assert there.call(f"start {RUN}", bundle({"job.sh": "#!/bin/sh\n" + seen})).returncode == 0
    assert "started" in (there.runs / RUN / "out" / "seen").read_text().split()


def test_a_start_systemd_refuses_leaves_nothing_and_may_be_sent_again(tmp_path: Path) -> None:
    there = JobHost(tmp_path)
    answer = there.call(f"start {RUN}", bundle(), FAKE_SYSTEMD_MODE="refuse")
    assert answer.returncode == 69 and b"refused: systemd-run: Failed to start" in answer.stderr
    assert not (there.runs / RUN).exists()
    assert there.call(f"start {RUN}", bundle()).stdout.decode() == ENDED


def test_a_start_that_died_half_way_is_started_afresh(tmp_path: Path) -> None:
    there = JobHost(tmp_path)
    (there.runs / RUN / "src").mkdir(parents=True)
    (there.runs / RUN / "src" / "stale").write_text("x")
    assert there.call(f"status {RUN}").stdout.decode() == "state=starting\n"
    assert there.call(f"start {RUN}", bundle()).stdout.decode() == ENDED
    assert sorted(p.name for p in (there.runs / RUN / "src").iterdir()) == ["job.sh"]


def test_locked_dependencies_are_installed_inside_the_job_before_it_runs(tmp_path: Path) -> None:
    """A commit with a `uv.lock` gets `uv sync --frozen` in its own folder, out of uv's cache, under the job's limits; a failed install ends the run with 125."""
    there = JobHost(tmp_path)
    files = {"job.sh": "#!/bin/sh\ncat $HOME/uv.log > $PASTORE_RUN_DIR/seen\n", "uv.lock": ""}
    assert there.call(f"start {RUN}", bundle(files)).stdout.decode() == ENDED
    src = there.runs / RUN / "src"
    assert (there.home / "uv.log").read_text() == f"sync --frozen in {src}\n"
    assert (there.runs / RUN / "out" / "seen").read_text() == f"sync --frozen in {src}\n"
    (there.home / "uv.rc").write_text("1")
    failed = there.call(f"start {OTHER}", bundle(files))
    assert failed.stdout.decode() == "state=exited code=125 result=exit-code\n"
    assert not (there.runs / OTHER / "out" / "seen").exists()
    plain = JobHost(tmp_path / "plain")
    assert plain.call(f"start {RUN}", bundle()).returncode == 0
    assert not (plain.home / "uv.log").exists()  # no lock file, no install


def test_both_ends_agree_on_the_verbs_the_run_id_and_the_job_description() -> None:
    script = _import("pastore_job_host")
    assert script.VERBS == remote.VERBS
    assert script.RUN_ID.pattern == remote.RUN_ID.pattern
    assert script.JOB_MEMBER == carrier.JOB_MEMBER
    assert set(script.Job.__annotations__) == set(JOB)
    assert script.MARGIN_S == remote.MARGIN_S and script.NOT_WHOLE == carrier.NOT_WHOLE


def test_invariant_the_job_runner_never_uses_sudo() -> None:
    """Every systemd call in it is the user's own (`--user`); R37 asks for no root on the second host."""
    assert sudo_violations(SCRIPT.name, SCRIPT.read_text()) == []


def test_a_start_that_arrives_while_the_same_run_is_being_started_starts_nothing(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Two starts of one id can both be unpacking (the first one's answer was lost with the link); the one that comes second to the lock must not start the service again or touch the run."""
    there = JobHost(tmp_path)
    for name, value in there.environ.items():
        monkeypatch.setenv(name, value)
    script = _import("pastore_job_host")
    monkeypatch.setattr(script, "CGROUP", Path(there.environ["FAKE_CGROUP"]))
    unpack = script._unpack

    def unpack_while_the_other_start_wins(source: io.BytesIO, into: Path) -> object:
        job = unpack(source, into)
        assert there.call(f"start {RUN}", bundle()).returncode == 0
        return job

    monkeypatch.setattr(script, "_unpack", unpack_while_the_other_start_wins)
    out = io.StringIO()
    assert script.start(RUN, io.BytesIO(bundle({"job.sh": "#!/bin/sh\nexit 9\n"})), out) == 0
    assert out.getvalue() == ENDED and len(there.calls("systemd-run")) == 1
    assert (there.runs / RUN / "out" / "result.txt").read_text() == "done\n"
    assert list((there.base / "incoming").iterdir()) == []


def test_the_slice_template_caps_all_jobs_together_with_no_swap_at_the_lowest_cpu_weight() -> None:
    """deploy/pastorejobs.slice is the unit the job runner names; its limits hold whatever a single job was given."""
    script = _import("pastore_job_host")
    unit = SCRIPT.parent / script.SLICE
    lines = (line.strip() for line in unit.read_text().splitlines())
    pairs = (line.partition("=") for line in lines if line and not line.startswith(("#", "[")))
    slice_unit = {key: value for key, _, value in pairs}
    assert slice_unit == {
        "Description": "pastore CPU jobs on this host (R37)",
        "CPUQuota": "200%",
        "MemoryMax": "8G",
        "MemorySwapMax": "0",
        "CPUWeight": "idle",
    }


def test_the_install_notes_give_the_key_no_terminal_no_forwarding_and_one_command() -> None:
    notes = (SCRIPT.parent / "SECOND_HOST_JOBS.md").read_text()
    line = next(text for text in notes.splitlines() if text.startswith("restrict,"))
    assert line.startswith(
        'restrict,command="/usr/bin/python3 -I /home/<user>/.local/lib/pastore/pastore_job_host.py" '
    )
    assert not any(text.strip().startswith("sudo") for text in notes.splitlines())
    # Every check of the notes ends by itself: a bare `ssh -N` waits for ever and shows nothing.
    waiting = [text for text in notes.splitlines() if "ssh " in text and " -N " in text]
    assert waiting and all(text.startswith("timeout ") for text in waiting)
    assert "the same as a login of that user" in notes
