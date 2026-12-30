"""Pre-start host checks against scripted Host doubles; no real nvidia-smi, dpkg, /proc or Ollama.

Depends on: pastore.checks, tests.fakes (RecordingRunner).
"""

import socket
import subprocess
import sys
import threading
from collections.abc import Iterator, Sequence
from pathlib import Path

import pytest

from pastore import checks
from pastore.checks import (
    DRIVER_PACKAGE,
    GPU_ALLOWLIST,
    GPU_UNIT_ALLOWLIST,
    MEMINFO,
    MIN_AVAILABLE_BYTES,
    MODULE_VERSION_FILE,
    CheckError,
    Host,
    driver_ok,
    foreign_gpu_process,
    host_idle_reason,
    mem_available_bytes,
    ollama_ok,
    real_host,
    run_argv,
    stopped,
)
from tests.fakes import RecordingRunner

PKG_VERSION = "580.178.04-0ubuntu0.24.04.1"
GOOD_APPS = "1234, /usr/bin/cosmic-monitor\n5678, /usr/local/lib/ollama/llama-server\n"
MEM_OK = f"MemTotal: 65000000 kB\nMemAvailable: {MIN_AVAILABLE_BYTES // 1024} kB\n"
MEM_LOW = f"MemTotal: 65000000 kB\nMemAvailable: {MIN_AVAILABLE_BYTES // 1024 - 1} kB\n"


class Env:
    def __init__(
        self,
        module: str = "580.178.04\n",
        package: str = PKG_VERSION,
        smi_code: int = 0,
        apps: str = GOOD_APPS,
        meminfo: str = MEM_OK,
        http: int | OSError = 200,
        plain_smi_code: int | None = None,
        links: dict[str, str] | None = None,
        cgroups: dict[str, str] | None = None,
    ) -> None:
        """`links` is each pid's /proc/<pid>/exe text, `cgroups` its /proc/<pid>/cgroup; without `links` a name printed as a path is that process's executable."""
        rows = (line.split(", ", 1) for line in apps.splitlines() if ", " in line)
        self._links = {p: n for p, n in rows if "/" in n} if links is None else links
        self.http_calls: list[tuple[str, float]] = []
        self._http = http
        self.runner = RecordingRunner(
            {
                "dpkg-query": RecordingRunner.ok(package),
                "nvidia-smi": RecordingRunner.ok(apps, smi_code),
            }
        )
        self._plain_smi_code = plain_smi_code
        files = {MODULE_VERSION_FILE: module, MEMINFO: meminfo}
        files |= {Path(f"/proc/{pid}/cgroup"): text for pid, text in (cgroups or {}).items()}

        def read(path: Path) -> str:
            if path in files:
                return files[path]
            raise FileNotFoundError(path)

        self.host = Host(run=self._run, read_text=read, http_status=self._status)

    def _run(self, argv: Sequence[str]) -> subprocess.CompletedProcess[str]:
        """The runner, except for `readlink` (the pid's link) and a plain `nvidia-smi` call, which exits `plain_smi_code` when one is set."""
        if argv[0] == "readlink":
            self.runner.calls.append(list(argv))
            link = self._links.get(argv[-1].split("/")[2])
            return RecordingRunner.ok("", 1) if link is None else RecordingRunner.ok(link + "\n")
        if list(argv) == ["nvidia-smi"] and self._plain_smi_code is not None:
            self.runner.calls.append(list(argv))
            return RecordingRunner.ok("", self._plain_smi_code)
        return self.runner(argv)

    def _status(self, url: str, timeout_s: float) -> int:
        self.http_calls.append((url, timeout_s))
        if isinstance(self._http, OSError):
            raise self._http
        return self._http


def test_invariant_driver_mismatch_refuses_dispatch() -> None:
    stale = Env(module="580.178.04\n", package="580.159.03-0ubuntu0.24.04.1")
    assert host_idle_reason(stale.host) == "driver-mismatch"

    smi_down = Env(smi_code=1)
    assert host_idle_reason(smi_down.host) == "driver-mismatch"

    plain_smi_down = Env(plain_smi_code=1)
    assert host_idle_reason(plain_smi_down.host) == "driver-mismatch"
    assert not driver_ok(plain_smi_down.host)

    assert host_idle_reason(Env().host) is None


def test_driver_mismatch_short_circuits_every_later_check() -> None:
    env = Env(module="580.159.03\n", http=OSError("down"), meminfo=MEM_LOW)
    assert host_idle_reason(env.host) == "driver-mismatch"
    assert env.http_calls == []
    assert [c for c in env.runner.calls if c[0] == "nvidia-smi"] == []


def test_driver_ok_fails_closed_on_empty_output() -> None:
    assert not driver_ok(Env(package="").host)
    assert not driver_ok(Env(module="\n").host)
    assert driver_ok(Env(package="580.178.04").host)


def test_driver_ok_false_on_dpkg_failure_and_oserror() -> None:
    env = Env()
    env.runner.results["dpkg-query"] = RecordingRunner.ok("", 1)
    assert not driver_ok(env.host)

    def missing(argv: object) -> subprocess.CompletedProcess[str]:
        raise FileNotFoundError("nvidia-smi")

    broken = Host(run=missing, read_text=env.host.read_text, http_status=env.host.http_status)
    assert not driver_ok(broken)


def test_cosmic_monitor_and_llama_server_are_not_foreign() -> None:
    assert foreign_gpu_process(Env().host) is None
    assert GPU_ALLOWLIST >= {"/usr/bin/cosmic-monitor", "/usr/local/lib/ollama/llama-server"}


def test_every_process_is_judged_by_its_executable_link_not_its_printed_name() -> None:
    server = "/usr/local/lib/ollama/llama-server"
    env = Env(
        apps=f"6773, cosmic-monitor\n5678, {server}\n",
        links={"6773": "/usr/bin/cosmic-monitor", "5678": server},
    )
    assert foreign_gpu_process(env.host) is None
    assert [c for c in env.runner.calls if c[0] == "readlink"] == [
        ["readlink", "/proc/6773/exe"],
        ["readlink", "/proc/5678/exe"],
    ]


@pytest.mark.parametrize("name", ["cosmic-monitor", "/usr/bin/cosmic-monitor"])
def test_an_allowed_program_replaced_on_disk_while_it_runs_stays_allowed(name: str) -> None:
    link = "/usr/bin/cosmic-monitor (deleted)"
    assert foreign_gpu_process(Env(apps=f"42, {name}\n", links={"42": link}).host) is None
    other = Env(apps=f"42, {name}\n", links={"42": "/tmp/cosmic-monitor (deleted)"})
    assert foreign_gpu_process(other.host) == "/tmp/cosmic-monitor"


@pytest.mark.parametrize("name", ["cosmic-monitor", "/usr/bin/cosmic-monitor"])
def test_an_allowlisted_name_on_another_executable_is_foreign_by_its_path(name: str) -> None:
    env = Env(apps=f"42, {name}\n", links={"42": "/tmp/cosmic-monitor"})
    assert foreign_gpu_process(env.host) == "/tmp/cosmic-monitor"


@pytest.mark.parametrize("name", ["cosmic-monitor", "/usr/bin/cosmic-monitor"])
def test_a_process_whose_executable_cannot_be_read_is_foreign(name: str) -> None:
    assert foreign_gpu_process(Env(apps=f"42, {name}\n", links={}).host) == name
    garbled = Env(apps=f"n/a, {name}\n")
    assert foreign_gpu_process(garbled.host) == name
    assert [c for c in garbled.runner.calls if c[0] == "readlink"] == []


SUNSHINE_CGROUP = "0::/user.slice/user-1000.slice/user@1000.service/app.slice/app-dev.lizardbyte.app.Sunshine.service\n"
SUNSHINE = "/app/bin/sunshine"


def _in_unit(apps: str, cgroups: dict[str, str], link: str = SUNSHINE) -> Host:
    """The host where every listed pid runs `link` in its cgroup."""
    pids = [line.split(",")[0] for line in apps.splitlines()]
    return Env(apps=apps, links=dict.fromkeys(pids, link), cgroups=cgroups).host


def test_sunshine_in_its_own_unit_is_not_foreign() -> None:
    assert ("sunshine", "app-dev.lizardbyte.app.Sunshine.service", SUNSHINE) in GPU_UNIT_ALLOWLIST
    assert foreign_gpu_process(_in_unit("77, sunshine\n", {"77": SUNSHINE_CGROUP})) is None


def test_sunshine_elsewhere_or_a_game_in_its_unit_is_foreign() -> None:
    other = "0::/user.slice/user-1000.slice/user@1000.service/app.slice/app-other.service\n"
    assert foreign_gpu_process(_in_unit("77, sunshine\n", {"77": other})) == SUNSHINE
    assert foreign_gpu_process(_in_unit("78, game\n", {"78": SUNSHINE_CGROUP})) == SUNSHINE
    assert foreign_gpu_process(_in_unit("77, sunshine\n", {})) == SUNSHINE


def test_a_sunshine_named_process_in_its_unit_with_another_executable_is_foreign() -> None:
    cg = {"77": SUNSHINE_CGROUP}
    assert foreign_gpu_process(_in_unit("77, sunshine\n", cg, "/tmp/sunshine")) == "/tmp/sunshine"
    unreadable = Env(apps="77, sunshine\n", links={}, cgroups=cg)
    assert foreign_gpu_process(unreadable.host) == "sunshine"


@pytest.mark.parametrize("end", [" ", "\n", "\t (deleted)"])
def test_a_path_that_ends_in_a_space_is_another_file(end: str) -> None:
    cg = {"77": SUNSHINE_CGROUP}
    path = "/app/bin/sunshine" + end
    assert foreign_gpu_process(_in_unit("77, sunshine\n", cg, path)) == path.removesuffix(
        " (deleted)"
    )
    monitor = "/usr/bin/cosmic-monitor "
    assert foreign_gpu_process(Env(apps="42, x\n", links={"42": monitor}).host) == monitor


@pytest.mark.parametrize(
    "unit",
    [
        "app-dev.lizardbyte.app.Sunshine.service.evil",
        "evil-app-dev.lizardbyte.app.Sunshine.service",
        "app-dev.lizardbyte.app.Sunshine",
    ],
)
def test_the_sunshine_unit_must_match_its_name_exactly(unit: str) -> None:
    cgroup = f"0::/user.slice/user-1000.slice/user@1000.service/app.slice/{unit}\n"
    assert foreign_gpu_process(_in_unit("77, sunshine\n", {"77": cgroup})) == SUNSHINE


def test_foreign_gpu_process_is_an_idle_reason() -> None:
    apps = GOOD_APPS + "999, /some/path\n"
    assert host_idle_reason(Env(apps=apps).host) == "gpu-foreign:/some/path"


def test_foreign_gpu_query_failure_and_garbage_raise() -> None:
    with pytest.raises(CheckError):
        foreign_gpu_process(Env(smi_code=9).host)
    with pytest.raises(CheckError):
        foreign_gpu_process(Env(apps="no comma here\n").host)


def test_ollama_down_on_refusal_and_on_non_200() -> None:
    assert host_idle_reason(Env(http=OSError("refused")).host) == "ollama-down"
    assert host_idle_reason(Env(http=503).host) == "ollama-down"
    env = Env()
    assert ollama_ok(env.host, "http://x:1")
    assert env.http_calls == [("http://x:1/api/tags", 5.0)]


def test_memory_floor_is_exactly_15_gib() -> None:
    assert mem_available_bytes(Env().host) == MIN_AVAILABLE_BYTES
    assert host_idle_reason(Env(meminfo=MEM_LOW).host) == "low-memory"
    with pytest.raises(CheckError):
        mem_available_bytes(Env(meminfo="MemTotal: 1 kB\n").host)
    with pytest.raises(CheckError):
        mem_available_bytes(Env(meminfo="MemAvailable: lots kB\n").host)


def test_first_failing_check_wins_in_r12_order() -> None:
    env = Env(http=OSError("down"), apps="1, /some/path\n", meminfo=MEM_LOW)
    assert host_idle_reason(env.host) == "ollama-down"
    env = Env(apps="1, /some/path\n", meminfo=MEM_LOW)
    assert host_idle_reason(env.host) == "gpu-foreign:/some/path"


def test_stopped_is_file_existence(tmp_path: Path) -> None:
    stop_file = tmp_path / "STOP"
    assert not stopped(stop_file)
    stop_file.touch()
    assert stopped(stop_file)


def test_multiarch_package_lines_must_all_match_the_module() -> None:
    both = f"{PKG_VERSION}\n{PKG_VERSION}\n"
    assert host_idle_reason(Env(package=both).host) is None
    split = f"{PKG_VERSION}\n580.159.03-0ubuntu0.24.04.1\n"
    assert host_idle_reason(Env(package=split).host) == "driver-mismatch"


def test_unexpected_host_output_fails_closed_instead_of_raising() -> None:
    env = Env()

    def run(argv: Sequence[str]) -> subprocess.CompletedProcess[str]:
        if any(arg.startswith("--query-compute-apps") for arg in argv):
            return subprocess.CompletedProcess([], 9, "", "")
        return env.runner(argv)

    broken_smi = Host(run=run, read_text=env.host.read_text, http_status=env.host.http_status)
    assert host_idle_reason(broken_smi) == "driver-mismatch"
    assert host_idle_reason(Env(meminfo="garbage\n").host) == "low-memory"


def test_a_meminfo_that_cannot_be_read_is_low_memory_not_an_error() -> None:
    env = Env()

    def read_text(path: Path) -> str:
        if path == MEMINFO:
            raise PermissionError(path)
        return env.host.read_text(path)

    unreadable = Host(run=env.host.run, read_text=read_text, http_status=env.host.http_status)
    assert host_idle_reason(unreadable) == "low-memory"


def test_run_argv_turns_a_missing_binary_into_exit_127(tmp_path: Path) -> None:
    assert run_argv([str(tmp_path / "missing")]).returncode == 127


BAD_BYTES = (
    sys.executable,
    "-c",
    "import sys; sys.stdout.buffer.write(b'caf\\xe9'); sys.stderr.buffer.write(b'\\xff')",
)


def test_run_argv_never_raises_on_output_that_is_not_utf8() -> None:
    result = run_argv(BAD_BYTES)
    assert result.returncode == 0 and result.stdout.startswith("caf")
    assert result.stderr != ""


def test_run_argv_times_out_at_30_s_as_exit_124(monkeypatch: pytest.MonkeyPatch) -> None:
    seen: dict[str, object] = {}

    def fake_run(argv: list[str], **kw: object) -> subprocess.CompletedProcess[str]:
        seen.update(kw)
        raise subprocess.TimeoutExpired(argv, 30)

    monkeypatch.setattr(checks.subprocess, "run", fake_run)
    assert run_argv(["anything"]).returncode == 124
    assert seen["timeout"] == 30


def test_documented_check_numbers_are_the_literal_values() -> None:
    assert MIN_AVAILABLE_BYTES == 15 * 1024**3 == 16106127360
    assert DRIVER_PACKAGE == "libnvidia-compute-580"


@pytest.fixture
def garbage_server() -> Iterator[str]:
    """A local port that answers any request with a line that is not HTTP (as an ssh daemon would)."""
    server = socket.socket()
    server.bind(("127.0.0.1", 0))
    server.listen(8)
    port = server.getsockname()[1]
    assert port not in (11434, 11435, 11436)

    def serve() -> None:
        while True:
            try:
                conn, _ = server.accept()
            except OSError:
                return
            with conn:
                conn.recv(4096)
                conn.sendall(b"SSH-2.0-OpenSSH_9.6\r\n")

    thread = threading.Thread(target=serve, daemon=True)
    thread.start()
    yield f"http://127.0.0.1:{port}"
    server.close()
    thread.join(5)


def test_an_endpoint_that_answers_something_other_than_http_is_ollama_down(
    garbage_server: str,
) -> None:
    assert ollama_ok(real_host(), garbage_server) is False
    env = Env()
    mixed = Host(
        run=env.host.run, read_text=env.host.read_text, http_status=real_host().http_status
    )
    assert host_idle_reason(mixed, garbage_server) == "ollama-down"
