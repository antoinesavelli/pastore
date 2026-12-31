"""Run directories and their retention pruning, the `systemd-run --user` scope, the job environment, stop, the memory squeeze, a scope's memory kill (the kernel log, systemd's own record), and leftover-scope recovery.

Depends on: pastore.spec (Needs, TaskSpec); every systemctl and journalctl call goes through an injected `run` callable.
"""

import os
import re
import shutil
import subprocess
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Protocol

from pastore.spec import BASE_ENV_KEYS, RUN_DIR_ENV, Needs, TaskSpec

_SCOPE_NAME = re.compile(r"^pastore-.+\.scope$")
_RUN_STAMP = re.compile(r"^(\d{8}T\d{6})-")
RUN_DIR_MAX_AGE = timedelta(days=30)
SCOPE_MARGIN_S = 120
SCOPE_GONE = 5  # systemctl stop's exit code for a unit it does not have loaded
NOT_ACTIVE = (3, 4)  # systemctl is-active's exit codes for a unit that is not active, and for none
HIDDEN_FROM_CPU_JOBS = ("XDG_RUNTIME_DIR", "DBUS_SESSION_BUS_ADDRESS")
Runner = Callable[[Sequence[str]], subprocess.CompletedProcess[str]]
Which = Callable[[str], str | None]


class PopenLike(Protocol):
    """The slice of subprocess.Popen the runner uses."""

    def poll(self) -> int | None: ...
    def wait(self, timeout: float | None = None) -> int: ...
    def kill(self) -> None: ...


@dataclass(frozen=True)
class RunDir:
    """One run's directory: `out` is PASTORE_RUN_DIR; the logs sit beside it."""

    root: Path
    out: Path
    stdout: Path
    stderr: Path


def new_run_id(now: datetime, seq: int) -> str:
    """`<UTC yyyymmddTHHMMSS>-<seq>`."""
    return now.astimezone(UTC).strftime("%Y%m%dT%H%M%S") + f"-{seq}"


def fresh_run_dir(runs_dir: Path, now: datetime, suffix: str = "") -> tuple[str, RunDir]:
    """The first free `<UTC stamp>-<seq><suffix>` run id and its new directory."""
    for seq in range(1, 1000):
        run_id = new_run_id(now, seq) + suffix
        try:
            return run_id, make_run_dir(runs_dir, run_id)
        except FileExistsError:
            continue
    raise RuntimeError(f"no free run id under {runs_dir} at {now.isoformat()}")


def make_run_dir(runs_dir: Path, run_id: str) -> RunDir:
    """Create `runs_dir/run_id/out`; an existing run directory is an error."""
    root = runs_dir / run_id
    root.mkdir(parents=True, exist_ok=False)
    out = root / "out"
    out.mkdir()
    return RunDir(root=root, out=out, stdout=root / "stdout.log", stderr=root / "stderr.log")


def prune_run_dirs(
    runs_dir: Path, keep: set[str], now: datetime, max_age: timedelta = RUN_DIR_MAX_AGE
) -> list[str]:
    """Delete run folders stamped more than `max_age` before `now` and not in `keep`; the sorted names deleted."""
    if not runs_dir.is_dir():
        return []
    deleted = []
    for child in runs_dir.iterdir():
        stamp = _RUN_STAMP.match(child.name)
        if stamp is None or child.name in keep or child.is_symlink() or not child.is_dir():
            continue
        try:
            started = datetime.strptime(stamp[1], "%Y%m%dT%H%M%S").replace(tzinfo=UTC)
        except ValueError:
            continue
        if now - started <= max_age:
            continue
        try:
            shutil.rmtree(child)
        except OSError:
            continue
        deleted.append(child.name)
    return sorted(deleted)


def job_env(
    spec: TaskSpec, run_dir: RunDir, ollama_url: str, model: str, base: Mapping[str, str]
) -> dict[str, str]:
    """The explicit job environment: base keys, manifest env, the run dir and, for a model job, the Ollama URL and the model; a CPU job is shown no GPU (R36)."""
    env = {key: base[key] for key in BASE_ENV_KEYS if key in base}
    env.update(spec.env)
    env[RUN_DIR_ENV] = str(run_dir.out)
    if spec.needs is None:
        env[spec.ollama_env] = ollama_url
        env[spec.model_env] = model
    else:
        env["CUDA_VISIBLE_DEVICES"] = ""
    return env


def scope_argv(
    run_id: str,
    argv: Sequence[str],
    timeout_s: int,
    needs: Needs | None = None,
    which: Which = shutil.which,
) -> list[str]:
    """Wrap argv in a transient user scope inside heavy-jobs.slice; the dispatcher stops it at timeout_s, and systemd does SCOPE_MARGIN_S later should pastore have died (D-067).

    systemd-run is resolved on pastore's own PATH, never the job's, so a manifest PATH cannot pick the wrapper.
    A CPU job's `needs` are hard limits on the scope: CPU time, memory, and no swap (R36). Its command starts
    through a shell that first unsets the two variables that lead to the user's systemd: systemd-run needs them,
    the job must not, as work it started through them would run outside the scope and its limits.
    """
    limits: list[str] = []
    if needs is not None:
        limits = [
            f"CPUQuota={needs.cpus * 100}%",
            f"MemoryMax={needs.mem_bytes}",
            "MemorySwapMax=0",
        ]
        unset = f'unset {" ".join(HIDDEN_FROM_CPU_JOBS)}; exec "$@"'
        argv = [_on_path("sh", which), "-c", unset, "sh", *argv]
    wrapped = [
        "systemd-run",
        "--user",
        "--scope",
        "--quiet",
        "--slice=heavy-jobs.slice",
        f"--unit=pastore-{run_id}",
        "-p",
        "CPUWeight=20",
        "-p",
        f"RuntimeMaxSec={timeout_s + SCOPE_MARGIN_S}",
        *(arg for limit in limits for arg in ("-p", limit)),
        "--",
        *argv,
    ]
    return [_on_path(wrapped[0], which), *wrapped[1:]]


def _on_path(name: str, which: Which) -> str:
    exe = which(name)
    if exe is None or not os.path.isabs(exe):
        raise FileNotFoundError(f"{name} is not on pastore's PATH as an absolute path")
    return exe


class RunHandle:
    """A started run: poll it, or stop its scope."""

    def __init__(self, proc: PopenLike, run_id: str) -> None:
        self.proc = proc
        self.run_id = run_id

    def poll(self) -> int | None:
        """The exit code, or None while running."""
        return self.proc.poll()

    def stop(self, run: Runner, wait_s: float = 30.0) -> int:
        """Stop the scope, wait for the process, kill it if it outlives `wait_s`."""
        stop_scope(run, self.run_id)
        try:
            return self.proc.wait(wait_s)
        except subprocess.TimeoutExpired:
            self.proc.kill()
            return self.proc.wait(None)


def kill_scope(run: Runner, run_id: str) -> None:
    """Kill outright every process left in the run's scope; one with none left is not an error."""
    run(["systemctl", "--user", "kill", "--signal=SIGKILL", f"pastore-{run_id}.scope"])


def stop_scope(run: Runner, run_id: str) -> None:
    """Stop the run's scope, and kill what is left when the stop fails or runs out of time."""
    code = run(["systemctl", "--user", "stop", f"pastore-{run_id}.scope"]).returncode
    if code not in (0, SCOPE_GONE):
        kill_scope(run, run_id)


def scope_active(run: Runner, run_id: str) -> bool:
    """False once systemd says the run's scope is not active (one it is stopping included); an answer that cannot be read counts as active."""
    unit = f"pastore-{run_id}.scope"
    return run(["systemctl", "--user", "is-active", "--quiet", unit]).returncode not in NOT_ACTIVE


def scope_result(run: Runner, run_id: str) -> str | None:
    """systemd's record of how the scope ended (`oom-kill` after a memory kill, `success` for one it no longer has), or None when it cannot be read."""
    unit = f"pastore-{run_id}.scope"
    result = run(["systemctl", "--user", "show", unit, "--property=Result", "--value"])
    return result.stdout.strip() if result.returncode == 0 else None


def squeeze_scope(run: Runner, run_id: str, mem_bytes: int) -> bool:
    """Lower a running scope's memory limit, so the kernel kills what no longer fits; whether systemd took it."""
    limit = f"MemoryMax={mem_bytes}"
    argv = ["systemctl", "--user", "set-property", "--runtime", f"pastore-{run_id}.scope", limit]
    return run(argv).returncode == 0


def forget_scope(run: Runner, run_id: str) -> None:
    """Drop the failed state systemd keeps for a scope that was killed; a scope that left none is not an error."""
    run(["systemctl", "--user", "reset-failed", f"pastore-{run_id}.scope"])


def scope_oom_killed(run: Runner, run_id: str, since: datetime) -> bool:
    """True when this boot's kernel log holds an OOM kill, at or after `since`, whose victim sat in the run's own scope."""
    result = run(
        ["journalctl", "-k", "-o", "cat", "--no-pager", f"--since=@{int(since.timestamp())}"]
    )
    if result.returncode != 0:
        return False
    scope = f"/pastore-{run_id}.scope"
    return any(
        field.startswith("task_memcg=") and field.endswith(scope)
        for line in result.stdout.splitlines()
        if line.startswith("oom-kill:")
        for field in line.split(",")
    )


def start_run(
    spec: TaskSpec,
    run_dir: RunDir,
    run_id: str,
    ollama_url: str,
    model: str,
    base_env: Mapping[str, str],
    *,
    popen: Callable[..., PopenLike] = subprocess.Popen,
    wrap: Callable[[str, Sequence[str], int, Needs | None], list[str]] = scope_argv,
) -> RunHandle:
    """Start the job in its own session with logs beside the run's out/ directory."""
    with run_dir.stdout.open("wb") as out_log, run_dir.stderr.open("wb") as err_log:
        proc = popen(
            wrap(run_id, spec.argv, spec.timeout_s, spec.needs),
            cwd=spec.cwd,
            env=job_env(spec, run_dir, ollama_url, model, base_env),
            stdout=out_log,
            stderr=err_log,
            stdin=subprocess.DEVNULL,
            start_new_session=True,
        )
    return RunHandle(proc, run_id)


def leftover_scopes(run: Runner) -> list[str]:
    """Names of pastore-*.scope units systemd still knows about."""
    result = run(
        ["systemctl", "--user", "list-units", "--type=scope", "--all", "--plain", "--no-legend"]
        + ["pastore-*"]
    )
    if result.returncode != 0:
        raise RuntimeError(f"systemctl list-units exited {result.returncode}: {result.stderr}")
    names = [line.split()[0] for line in result.stdout.splitlines() if line.strip()]
    return [name for name in names if _SCOPE_NAME.match(name)]


def stop_leftovers(run: Runner) -> list[str]:
    """Stop every leftover pastore scope by name and return the names."""
    names = leftover_scopes(run)
    for name in names:
        result = run(["systemctl", "--user", "stop", name])
        if result.returncode != 0:
            raise RuntimeError(f"systemctl stop {name} exited {result.returncode}")
    return names


def has_result(out: Path) -> bool:
    """True when out/ holds something and no file named FAILED."""
    entries = list(out.iterdir())
    return bool(entries) and not any(entry.name == "FAILED" for entry in entries)
