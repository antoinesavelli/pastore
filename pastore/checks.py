"""Pre-start host checks (driver, Ollama, foreign GPU processes, memory) mapped to closed-list idle reasons.

Depends on: pastore.spec (idle_reason); every host interaction goes through the injected `Host`.
"""

import http.client
import subprocess
import urllib.error
import urllib.request
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from pathlib import Path

from pastore.spec import idle_reason

DRIVER_PACKAGE = "libnvidia-compute-580"
MODULE_VERSION_FILE = Path("/sys/module/nvidia/version")
MEMINFO = Path("/proc/meminfo")
MIN_AVAILABLE_BYTES = 15 * 1024**3
GPU_ALLOWLIST = frozenset(
    {"/usr/bin/cosmic-monitor", "/usr/local/lib/ollama/llama-server", "/usr/local/bin/ollama"}
)
# (name, systemd user unit, /proc/<pid>/exe link text): a Flatpak app's link names a path inside its
# own mount namespace, so it does not resolve on the host (D-059).
GPU_UNIT_ALLOWLIST = frozenset(
    {("sunshine", "app-dev.lizardbyte.app.Sunshine.service", "/app/bin/sunshine")}
)
OLLAMA_URL = "http://127.0.0.1:11434"
_APPS_QUERY = ("nvidia-smi", "--query-compute-apps=pid,process_name", "--format=csv,noheader")


class CheckError(RuntimeError):
    """A host command or file gave output outside what the checks expect."""


@dataclass(frozen=True)
class Host:
    """The three host seams: run an argv, read a text file, get an HTTP status."""

    run: Callable[[Sequence[str]], subprocess.CompletedProcess[str]]
    read_text: Callable[[Path], str]
    http_status: Callable[[str, float], int]


def run_argv(argv: Sequence[str]) -> subprocess.CompletedProcess[str]:
    """Run an argv list with a 30 s timeout; a timeout is exit 124, a missing binary exit 127 and undecodable output replaced, never a raise."""
    try:
        return subprocess.run(
            list(argv), capture_output=True, text=True, errors="replace", timeout=30, check=False
        )
    except subprocess.TimeoutExpired:
        return subprocess.CompletedProcess(list(argv), 124, "", "timeout")
    except FileNotFoundError as exc:
        return subprocess.CompletedProcess(list(argv), 127, "", str(exc))


def _http_status(url: str, timeout_s: float) -> int:
    try:
        with urllib.request.urlopen(url, timeout=timeout_s) as response:
            return int(response.status)
    except urllib.error.HTTPError as err:
        return err.code
    except http.client.HTTPException as exc:
        raise OSError(f"{url}: {exc!r}") from exc


def real_host() -> Host:
    """The production Host: subprocess, Path.read_text and urllib."""
    return Host(run=run_argv, read_text=Path.read_text, http_status=_http_status)


def driver_ok(host: Host) -> bool:
    """True when the loaded module equals the installed package's upstream version and nvidia-smi works."""
    try:
        loaded = host.read_text(MODULE_VERSION_FILE).strip()
        pkg = host.run(["dpkg-query", "-W", "-f=${Version}\\n", DRIVER_PACKAGE])
        if pkg.returncode != 0:
            return False
        installed = {line.split("-", 1)[0] for line in pkg.stdout.split() if line}
        if not loaded or installed != {loaded}:
            return False
        return host.run(["nvidia-smi"]).returncode == 0
    except OSError:
        return False


def ollama_ok(host: Host, url: str) -> bool:
    """True when Ollama answers /api/tags with 200."""
    try:
        return host.http_status(url + "/api/tags", 5.0) == 200
    except OSError:
        return False


def foreign_gpu_process(host: Host) -> str | None:
    """The first GPU compute process whose executable path is not on the allowlist, else None."""
    result = host.run(_APPS_QUERY)
    if result.returncode != 0:
        raise CheckError(f"nvidia-smi compute-apps query exited {result.returncode}")
    for line in result.stdout.splitlines():
        if not line.strip():
            continue
        pid, sep, name = line.partition(",")
        if not sep:
            raise CheckError(f"unparseable compute-apps line: {line!r}")
        path = _exe_path(host, pid.strip(), name.strip())
        if path not in GPU_ALLOWLIST and not _allowed_in_unit(host, pid.strip(), path):
            return path
    return None


def _exe_path(host: Host, pid: str, name: str) -> str:
    """The path nvidia-smi gave, else /proc/<pid>/exe; a bare name that does not resolve stays bare (foreign)."""
    if "/" in name or not pid.isdigit():
        return name
    link = host.run(["readlink", "-e", f"/proc/{pid}/exe"])
    resolved = link.stdout.strip()
    return resolved if link.returncode == 0 and resolved.startswith("/") else name


def _allowed_in_unit(host: Host, pid: str, name: str) -> bool:
    """True when a bare `name` runs in the systemd unit GPU_UNIT_ALLOWLIST pairs it with (per
    /proc/<pid>/cgroup) and its /proc/<pid>/exe link reads exactly the paired text."""
    pairs = {(unit, link) for allowed, unit, link in GPU_UNIT_ALLOWLIST if allowed == name}
    if not pairs or not pid.isdigit():
        return False
    try:
        cgroup = host.read_text(Path(f"/proc/{pid}/cgroup"))
    except OSError:
        return False
    units = {line.rsplit("/", 1)[-1] for line in cgroup.splitlines() if line.startswith("0::")}
    if not any(unit in units for unit, _ in pairs):
        return False
    link = host.run(["readlink", f"/proc/{pid}/exe"])
    text = link.stdout.strip()
    return link.returncode == 0 and any(unit in units and text == want for unit, want in pairs)


def mem_available_bytes(host: Host) -> int:
    """MemAvailable from /proc/meminfo, in bytes."""
    for line in host.read_text(MEMINFO).splitlines():
        if line.startswith("MemAvailable:"):
            fields = line.split()
            if len(fields) != 3 or fields[2] != "kB" or not fields[1].isdigit():
                raise CheckError(f"unparseable MemAvailable line: {line!r}")
            return int(fields[1]) * 1024
    raise CheckError("no MemAvailable line in meminfo")


def stopped(stop_file: Path) -> bool:
    """True when the STOP file exists."""
    return stop_file.exists()


def host_idle_reason(host: Host, ollama_url: str = OLLAMA_URL) -> str | None:
    """The first failing host check as a closed-list idle reason, or None when all pass."""
    if not driver_ok(host):
        return idle_reason("driver-mismatch")
    if not ollama_ok(host, ollama_url):
        return idle_reason("ollama-down")
    try:
        foreign = foreign_gpu_process(host)
    except CheckError:
        return idle_reason("driver-mismatch")
    if foreign is not None:
        return idle_reason("gpu-foreign", foreign)
    try:
        enough = mem_available_bytes(host) >= MIN_AVAILABLE_BYTES
    except (CheckError, OSError):
        enough = False
    return None if enough else idle_reason("low-memory")
