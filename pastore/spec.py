"""Shared value types: tasks, hosts, source levels and rules, listed pairs, the watch section, and the closed idle-reason and event lists.

Depends on: nothing in pastore; manifest.py, policy.py and policy_watch.py build these, every other module only reads them.
"""

from collections.abc import Mapping
from dataclasses import dataclass
from enum import IntEnum
from pathlib import Path

IDLE_REASONS = (
    "no-ready-task",
    "no-fit",
    "driver-mismatch",
    "ollama-down",
    "executor-down",
    "gpu-foreign",
    "low-memory",
    "stopped",
)
TASK_EVENTS = ("refused", "reader-failed", "awaiting-review", "starved", "done", "failed")
WORKSTATION = "workstation"
GIB = 1024**3
BASE_ENV_KEYS = ("PATH", "HOME", "LANG", "XDG_RUNTIME_DIR", "DBUS_SESSION_BUS_ADDRESS")
RUN_DIR_ENV = "PASTORE_RUN_DIR"
# R37: an ssh Host alias as policy.yaml may name one and pastore puts on a command line; no leading '-', so never an option.
SSH_ALIAS = r"[A-Za-z0-9][A-Za-z0-9._-]{0,63}"
SOURCE_KINDS = ("cgroup", "peer", "ancestor", "under")
EXCLUDABLE_KINDS = ("cgroup", "peer")


class Level(IntEnum):
    """Request priority by source (D-026, R21): a lower value is served first; `policy.yaml` names it in lowercase."""

    REINS = 1
    WEBUI = 2
    CODING = 3
    CORSU = 4
    ROUTINE = 5
    BATCH = 6


UNKNOWN_LEVEL = Level.ROUTINE


@dataclass(frozen=True)
class Host:
    """One machine from `policy.yaml` `hosts:` (R23, R25): Ollama URL, VRAM, model cap, per-model parallelism, context.

    `context` is the host Ollama's default context length in tokens (D-041: KV cache per slot is counted at it).
    `vram_gib` is the host's usable VRAM in GiB (2**30 bytes each), as its Ollama reports it (D-050 (1)).
    """

    name: str
    url: str
    vram_gib: float
    max_models: int
    parallel: int
    context: int
    # R36: the whole CPUs and GiB of memory CPU jobs may use on this host together; 0 is none.
    job_cpus: int = 0
    job_mem_gib: int = 0
    # R37: the ssh Host alias pastore reaches a second host's job runner by; set with a share on any host but the workstation.
    job_ssh: str = ""


@dataclass(frozen=True)
class SourceRule:
    """One `policy.yaml` `sources:` row (R21, R22); rules are tried in order and the first match sets the level.

    `kind` is one of SOURCE_KINDS: `cgroup` globs the leaf unit of a loopback client's cgroup; `peer` holds the CIDRs a
    non-loopback peer address must fall in; `ancestor` holds `comm` names of the loopback client or any ancestor;
    `under` holds absolute directories the loopback client's exe or cwd must be at or below. `exclude` (globs or CIDRs,
    same form as `values`) is allowed only for EXCLUDABLE_KINDS. A request no rule matches gets UNKNOWN_LEVEL.
    """

    level: Level
    kind: str
    values: tuple[str, ...]
    exclude: tuple[str, ...] = ()


@dataclass(frozen=True)
class Pair:
    """One listed job (R29): a task `<consumer>/<id>`, the model it runs, and the evidence file the owner approved.

    A CPU job (R36) is listed by its task alone: no model (`""`), no evidence.
    """

    task: str
    model: str = ""
    evidence: Path | None = None
    sha256: str = ""


@dataclass(frozen=True)
class PatternSignal:
    """A watched signal read from one unit's log lines: a line matching `bad` (tested first) or `good` is a sample."""

    name: str
    unit: str
    good: str
    bad: str
    first_bad: bool = False


@dataclass(frozen=True)
class ValueSignal:
    """A watched signal read from one unit's log lines: the digits of `value`'s one group are good iff at most `limit`."""

    name: str
    unit: str
    value: str
    limit: int
    first_bad: bool = False


Signal = PatternSignal | ValueSignal


@dataclass(frozen=True)
class WatchConfig:
    """The optional `policy.yaml` `watch:` section: a foreign workload's signals and the one that sets armed or down."""

    status: str
    signals: tuple[Signal, ...]

    @property
    def units(self) -> tuple[str, ...]:
        """The watched units, each once, in the order the signals first name them."""
        return tuple(dict.fromkeys(signal.unit for signal in self.signals))


@dataclass(frozen=True)
class RunReader:
    """Machine reader: argv run against the finished run dir; non-zero means reader-failed."""

    argv: tuple[str, ...]


@dataclass(frozen=True)
class ValidateReader:
    """Validator argv, then the run waits in awaiting-review until the owner acks it."""

    argv: tuple[str, ...]
    review: str


@dataclass(frozen=True)
class Ready:
    """Recurring rule: run `check` at most every `every_s` seconds; exit 0 means ready."""

    every_s: int
    check: tuple[str, ...]


@dataclass(frozen=True)
class Needs:
    """What a CPU job may use (R36): whole CPUs and bytes of memory, both enforced on its scope."""

    cpus: int
    mem_bytes: int


@dataclass(frozen=True)
class TaskSpec:
    """One validated `gpu-tasks.yaml` entry, resolved against its consumer root."""

    consumer: str
    id: str
    kind: str
    argv: tuple[str, ...]
    cwd: Path
    env: Mapping[str, str]
    models: tuple[str, ...]
    timeout_s: int
    ok_exit: frozenset[int]
    ollama_env: str
    model_env: str
    reader: RunReader | ValidateReader
    ready: Ready | None
    root: Path
    fingerprint: str
    # Set for a CPU job, which has no model, `ollama_env` or `model_env` (R36).
    needs: Needs | None = None
    # R37: the only hosts a CPU job may run on, by policy name; empty means any host with a share.
    hosts: tuple[str, ...] = ()

    @property
    def ref(self) -> str:
        """The task's name everywhere in pastore: `<consumer>/<id>`."""
        return f"{self.consumer}/{self.id}"


def canonical_model(name: str) -> str:
    """Ollama's name for a model: `:latest` is implied when the part after the last `/` has no tag."""
    return name if ":" in name.rsplit("/", 1)[-1] else f"{name}:latest"


def idle_reason(reason: str, detail: str = "") -> str:
    """Format an idle reason, refusing anything outside the closed list."""
    if reason not in IDLE_REASONS:
        raise ValueError(f"not a closed-list idle reason: {reason!r}")
    if reason == "gpu-foreign":
        if not detail:
            raise ValueError("gpu-foreign needs the foreign process name")
        return f"gpu-foreign:{detail}"
    if detail:
        raise ValueError(f"{reason} takes no detail")
    return reason
