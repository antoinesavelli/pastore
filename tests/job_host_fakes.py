"""A second host on this machine, for tests (R37): deploy/pastore_job_host.py run as a child process in a temporary HOME, with a scripted `systemctl`, `systemd-run` and `uv` on its PATH, and a scripted `ssh` that hands a call to it.

Depends on: deploy/pastore_job_host.py (run, never edited), stdlib; no systemd, no ssh, no network. Tests import this, never edit it per test.
"""

import io
import json
import os
import subprocess
import sys
import tarfile
from collections.abc import Mapping
from pathlib import Path

SCRIPT = Path(__file__).resolve().parent.parent / "deploy" / "pastore_job_host.py"
RUN = "20261231T010203-1"
OTHER = "20261231T010203-2"
MEM_AVAILABLE_KB = 20 * 1024 * 1024
JOB = {
    "argv": ["./job.sh", "one"],
    "env": {"GREETING": "hello"},
    "cwd": ".",
    "cpus": 2,
    "mem_bytes": 4 * 1024**3,
    "timeout_s": 1800,
}
JOB_SH = (
    "#!/bin/sh\n"
    'echo "out $1 $GREETING"\n'
    "echo err >&2\n"
    'env | sort > "$PASTORE_RUN_DIR/env.txt"\n'
    'echo done > "$PASTORE_RUN_DIR/result.txt"\n'
)
# The script as it is installed, but with the two files it reads of the machine pointed at the test's own.
DRIVER = (
    "import importlib.util, os, sys\n"
    "from pathlib import Path\n"
    "spec = importlib.util.spec_from_file_location('pastore_job_host', sys.argv[1])\n"
    "mod = importlib.util.module_from_spec(spec)\n"
    "sys.modules['pastore_job_host'] = mod\n"
    "spec.loader.exec_module(mod)\n"
    "mod.CGROUP = Path(os.environ['FAKE_CGROUP'])\n"
    "mod.MEMINFO = Path(os.environ['FAKE_MEMINFO'])\n"
    "sys.exit(mod.main())\n"
)
FAKE_HEAD = (
    "import json, os, shlex, subprocess, sys, time\n"
    "from pathlib import Path\n"
    "state = Path(os.environ['FAKE_SYSTEMD'])\n"
    "args = sys.argv[1:]\n"
    "with (state / 'calls.log').open('a') as log:\n"
    "    log.write(json.dumps([Path(sys.argv[0]).name, *args]) + '\\n')\n"
)
# Runs the command at once, then the service's ExecStopPost, and keeps a service that failed, as systemd does (one
# that ended well is gone) and with the service's own environment over what it says of the end; FAKE_SYSTEMD_MODE=hold leaves it "running" and never runs it, =refuse fails as
# systemd-run would, =late fails so after the service started;
# FAKE_START_S makes it take that many seconds first, as a busy systemd would.
FAKE_SYSTEMD_RUN = FAKE_HEAD + (
    "cut = args.index('--')\n"
    "options, command = args[:cut], args[cut + 1:]\n"
    "unit = next(o.split('=', 1)[1] for o in options if o.startswith('--unit='))\n"
    "cwd = next(o.split('=', 1)[1] for o in options if o.startswith('--working-directory='))\n"
    "props = dict(options[i + 1].split('=', 1) for i, o in enumerate(options) if o == '-p')\n"
    "env = dict(o.removeprefix('--setenv=').split('=', 1) for o in options if o.startswith('--setenv='))\n"
    "env['HOME'] = os.environ['HOME']\n"
    "env['XDG_RUNTIME_DIR'] = '/run/user/fake'\n"
    "mode = os.environ.get('FAKE_SYSTEMD_MODE', 'run')\n"
    "if mode == 'refuse':\n"
    "    sys.exit('Failed to start transient service unit')\n"
    "time.sleep(float(os.environ.get('FAKE_START_S', '0')))\n"
    "kept = state / (unit + '.json')\n"
    "if mode != 'run':\n"
    "    kept.write_text(json.dumps({'ActiveState': 'active'}))\n"
    "if mode == 'late':\n"
    "    sys.exit('Connection reset by peer')\n"
    "if mode == 'run':\n"
    "    with open(props['StandardOutput'].removeprefix('file:'), 'wb') as out, open(props['StandardError'].removeprefix('file:'), 'wb') as err:\n"
    "        code = subprocess.run(command, cwd=cwd, env=env, stdin=subprocess.DEVNULL, stdout=out, stderr=err).returncode\n"
    "    env = {'SERVICE_RESULT': 'exit-code' if code else 'success', 'EXIT_CODE': 'exited', 'EXIT_STATUS': str(code)} | env\n"
    "    subprocess.run(shlex.split(props['ExecStopPost'].removeprefix(':')), cwd=cwd, env=env, check=True)\n"
    "    if code:\n"
    "        kept.write_text(json.dumps({'ActiveState': 'failed'}))\n"
)
# `show` prints the kept state, or what systemd says of a unit it does not have; `stop` ends an active
# one and `reset-failed` drops a failed one, as systemd does for a transient unit. The slice is shown
# from the file `slice`, or, without it, as the limitless one systemd makes up for a slice it has no file for.
# With a file `ends-when-shown` (a run's folder in it) the service ends, and writes so, as it is shown.
# FAKE_STOP_S makes a stop take that many seconds; FAKE_STOP_FAILS makes it fail and change nothing.
FAKE_SYSTEMCTL = FAKE_HEAD + (
    "assert args[0] == '--user', args\n"
    "verb, unit = args[1], args[2]\n"
    "if unit.endswith('.slice'):\n"
    "    made_up = 'LoadState=loaded\\nFragmentPath=\\nMemoryMax=infinity\\nCPUQuotaPerSecUSec=infinity\\n'\n"
    "    print((state / 'slice').read_text() if (state / 'slice').exists() else made_up, end='')\n"
    "    sys.exit(0)\n"
    "if verb == 'stop':\n"
    "    time.sleep(float(os.environ.get('FAKE_STOP_S', '0')))\n"
    "    if os.environ.get('FAKE_STOP_FAILS'):\n"
    "        sys.exit('Failed to stop unit: Connection timed out')\n"
    "kept = state / (unit + '.json')\n"
    "gone = {'ActiveState': 'inactive'}\n"
    "shown = json.loads(kept.read_text()) if kept.exists() else gone\n"
    "ending = state / 'ends-when-shown'\n"
    "if verb == 'show' and ending.exists():\n"
    "    Path(ending.read_text(), 'end').write_text('success exited 0\\n')\n"
    "    shown = gone\n"
    "if verb == 'show':\n"
    "    print(''.join(f'{k}={v}\\n' for k, v in shown.items()), end='')\n"
    "elif (verb, shown['ActiveState']) in (('stop', 'active'), ('reset-failed', 'failed')):\n"
    "    kept.unlink()\n"
)
FAKE_UV = (
    "import os, sys\n"
    "from pathlib import Path\n"
    "home = Path(os.environ['HOME'])\n"
    "with (home / 'uv.log').open('a') as log:\n"
    "    log.write(' '.join(sys.argv[1:]) + ' in ' + os.getcwd() + '\\n')\n"
    "sys.exit(int((home / 'uv.rc').read_text()) if (home / 'uv.rc').exists() else 0)\n"
)
# What pastore's key reaches: every option is dropped, the first plain word is the host alias, and the rest is
# the command the forced job runner reads, exactly as sshd would hand it over.
FAKE_SSH = (
    "import os, sys\n"
    "args = sys.argv[1:]\n"
    "while args and args[0].startswith('-'):\n"
    "    args = args[2:] if args[0] == '-o' else args[1:]\n"
    "with open(os.path.join(os.environ['FAKE_SYSTEMD'], 'ssh.log'), 'a') as log:\n"
    "    log.write(' '.join(args) + '\\n')\n"
    "if os.path.exists(os.path.join(os.environ['FAKE_SYSTEMD'], 'link-down')):\n"
    "    sys.exit(255)\n"
    "os.environ['SSH_ORIGINAL_COMMAND'] = ' '.join(args[1:])\n"
    "os.environ['HOME'] = os.environ['FAKE_REMOTE_HOME']\n"
    "os.execv(sys.executable, [sys.executable, '-c', os.environ['FAKE_DRIVER'], os.environ['FAKE_SCRIPT']])\n"
)


def bundle(files: Mapping[str, str] | None = None, job: object = JOB) -> bytes:
    """The stream pastore sends with a start: the files, each executable, then the job description last; `job=None` leaves it out."""
    files = {"job.sh": JOB_SH} if files is None else files
    raw = io.BytesIO()
    with tarfile.open(fileobj=raw, mode="w") as tar:
        members = dict(files) | ({} if job is None else {".pastore-job.json": json.dumps(job)})
        for name, text in members.items():
            body = text.encode()
            member = tarfile.TarInfo(name)
            member.size, member.mode = len(body), 0o755
            tar.addfile(member, io.BytesIO(body))
    return raw.getvalue()


class JobHost:
    """One temporary second host: its HOME, its scripted programs and the calls they saw."""

    def __init__(self, tmp_path: Path, controllers: str = "cpuset cpu io memory pids") -> None:
        self.home = tmp_path / "remote-home"
        self.bin = tmp_path / "remote-bin"
        self.systemd = tmp_path / "remote-systemd"
        self.cwd = tmp_path / "remote-cwd"
        self.meminfo = tmp_path / "meminfo"
        cgroup = tmp_path / "cgroup"
        uid = os.getuid()
        manager = cgroup / "user.slice" / f"user-{uid}.slice" / f"user@{uid}.service"
        for folder in (self.home / ".local" / "bin", self.bin, self.systemd, self.cwd, manager):
            folder.mkdir(parents=True)
        (manager / "cgroup.controllers").write_text(controllers + "\n")
        self.meminfo.write_text(
            f"MemTotal:       32000000 kB\nMemAvailable:   {MEM_AVAILABLE_KB} kB\n"
        )
        self.slice = self.systemd / "slice"
        installed = self.home / ".config" / "systemd" / "user" / "pastorejobs.slice"
        self.slice.write_text(
            f"LoadState=loaded\nFragmentPath={installed}\nMemoryMax={8 * 1024**3}\nCPUQuotaPerSecUSec=2s\n"
        )
        programs = {
            self.bin / "systemd-run": FAKE_SYSTEMD_RUN,
            self.bin / "systemctl": FAKE_SYSTEMCTL,
            self.bin / "ssh": FAKE_SSH,
            self.home / ".local" / "bin" / "uv": FAKE_UV,
        }
        for path, text in programs.items():
            path.write_text(f"#!{sys.executable}\n{text}")
            path.chmod(0o755)
        self.base = self.home / ".local" / "share" / "pastore-jobs"
        self.runs = self.base / "runs"
        self.environ = {
            "HOME": str(self.home),
            "PATH": f"{self.bin}:/usr/bin:/bin",
            "FAKE_SYSTEMD": str(self.systemd),
            "FAKE_CGROUP": str(cgroup),
            "FAKE_MEMINFO": str(self.meminfo),
        }

    def call(
        self, command: str | None, stdin: bytes = b"", **extra: str
    ) -> subprocess.CompletedProcess[bytes]:
        """Run the job runner as the forced command of one ssh call carrying `command` (None: no command at all)."""
        env = self.environ | extra | ({} if command is None else {"SSH_ORIGINAL_COMMAND": command})
        argv = [sys.executable, "-c", DRIVER, str(SCRIPT)]
        return subprocess.run(
            argv, input=stdin, capture_output=True, env=env, cwd=self.cwd, check=False, timeout=60
        )

    def via_ssh(self) -> dict[str, str]:
        """The environment in which `ssh` is the scripted one that reaches this host."""
        return self.environ | {
            "HOME": str(self.cwd),
            "FAKE_REMOTE_HOME": str(self.home),
            "FAKE_DRIVER": DRIVER,
            "FAKE_SCRIPT": str(SCRIPT),
        }

    def calls(self, program: str = "") -> list[list[str]]:
        """Every call the scripted systemd programs saw, oldest first; `program` keeps one program's."""
        log = self.systemd / "calls.log"
        seen = [json.loads(line) for line in log.read_text().splitlines()] if log.exists() else []
        return [call for call in seen if not program or call[0] == program]

    def ssh_calls(self) -> list[str]:
        """The alias and command of every call the scripted ssh saw, oldest first."""
        log = self.systemd / "ssh.log"
        return log.read_text().splitlines() if log.exists() else []

    def ended(self, run_id: str, end: str, cut: str = "") -> None:
        """Leave what systemd writes as the run's service ends, and drop the service: its result, how the job's process ended and its status; `cut`, the result at the moment it was told to stop."""
        (self.runs / run_id / "end").write_text(end + "\n")
        if cut:
            (self.runs / run_id / "cut").write_text(cut + "\n")
        (self.systemd / f"pastore-job-{run_id}.service.json").unlink(missing_ok=True)

    def show(self, run_id: str, **shown: str) -> None:
        """Set what systemd shows of the run's service; with nothing, systemd no longer has it."""
        kept = self.systemd / f"pastore-job-{run_id}.service.json"
        if shown:
            kept.write_text(json.dumps(shown))
        else:
            kept.unlink(missing_ok=True)
