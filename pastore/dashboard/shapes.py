"""The dashboard's shared contract: a source's reading, the snapshot function's inputs, the collector's interface and the snapshot's fixed words.

Depends on: nothing in pastore (stdlib only), so the readers, the snapshot function and the server can each import it alone.
"""

from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from datetime import datetime, timedelta

SNAPSHOT_VERSION = 1
STALE_AFTER = timedelta(seconds=30)
DISPATCHER_SILENT_AFTER = timedelta(seconds=60)  # as `pastore status` judges it
UNSEEN = "unseen"  # a listed pair the dispatcher has not taken up, as `pastore status` words it
GIB = 1024**3

GPU, CPU, OUTSIDE = "gpu", "cpu", "outside"
BAND_TITLES: Mapping[str, str] = {
    GPU: "GPU, model work",
    CPU: "CPU and memory, tests and features",
    OUTSIDE: "Outside pastore (view only)",
}

CURRENT, STALE, UNREAD = "current", "stale", "unread"
SINGLE_CALLS = "not reported by the front door"
NOT_SEPARATE = "not measured separately"
NOT_MEASURED = "not measured"
NEEDS_SECOND = "needs a second reading"
SAMPLE_DATA = "sample data"
SESSIONS = "Claude coding sessions"


@dataclass(frozen=True)
class Reading[T]:
    """A source's last good value and when it was read, or no value and the reason it is unread."""

    value: T | None = None
    read_at: datetime | None = None
    reason: str = ""


@dataclass(frozen=True)
class HostCaps:
    """One policy host's limits: the card, the model slots, and the share CPU jobs may use (0 when none)."""

    name: str
    vram_bytes: int
    max_models: int
    job_cpus: int = 0
    job_mem_bytes: int = 0


@dataclass(frozen=True)
class Job:
    """One listed pair with its `jobs` row; `model` is empty and `cpus`/`mem_bytes` are set for a CPU job."""

    ref: str
    model: str
    status: str
    ready_since: datetime | None = None
    cpus: int | None = None
    mem_bytes: int | None = None


@dataclass(frozen=True)
class Run:
    """One row of `runs`; `ended_at` is None while it runs."""

    run_id: str
    ref: str
    model: str
    host: str
    status: str
    started_at: datetime
    ended_at: datetime | None = None


@dataclass(frozen=True)
class StateView:
    """What `state.db` and the policy say: every listed job, the running runs, the latest ended runs (newest first), the dispatcher's last heartbeat and idle reason."""

    jobs: tuple[Job, ...]
    running: tuple[Run, ...]
    recent: tuple[Run, ...] = ()
    beat: datetime | None = None
    idle: str = ""


@dataclass(frozen=True)
class CallQueue:
    """The front door's counts for one host: it names no call and no model."""

    slots: int
    in_flight: int
    queued: Mapping[str, int]
    oldest_wait_s: float | None = None


@dataclass(frozen=True)
class HostModels:
    """One host's model server: graphics memory per loaded model, each model's need as the dispatcher counts it (measured once loaded), and its estimate alone (None: unknown)."""

    loaded: Mapping[str, int]
    asks: Mapping[str, int | None]
    estimates: Mapping[str, int | None] = field(default_factory=dict)


@dataclass(frozen=True)
class HostUsage:
    """A whole machine's use; `cpus` is CPUs busy (1.0 is one full CPU) and None until a second reading."""

    cpus: float | None
    cpu_count: int
    mem_used_bytes: int
    mem_total_bytes: int
    vram_used_bytes: int | None = None
    vram_total_bytes: int | None = None
    gpu_load: float | None = None  # percent
    gpu_temp_c: float | None = None
    gpu_watts: float | None = None


@dataclass(frozen=True)
class GroupUsage:
    """One cgroup's use (a job's scope, or a group outside pastore); `cpus` is None until a second reading."""

    cpus: float | None
    mem_bytes: int | None
    active: bool = True


@dataclass(frozen=True)
class Group:
    """One named group outside pastore on one host."""

    name: str
    host: str
    usage: Reading[GroupUsage]


@dataclass(frozen=True)
class Inputs:
    """Everything the snapshot function reads; a host or run missing from a mapping is unread, and every model name is canonical."""

    hosts: tuple[HostCaps, ...]
    state: Reading[StateView]
    calls: Reading[Mapping[str, CallQueue]]
    models: Mapping[str, Reading[HostModels]] = field(default_factory=dict)
    usage: Mapping[str, Reading[HostUsage]] = field(default_factory=dict)
    job_usage: Mapping[str, Reading[GroupUsage]] = field(default_factory=dict)
    groups: tuple[Group, ...] = ()
    sample: bool = False


@dataclass(frozen=True)
class GroupRule:
    """One named group outside pastore: cgroup paths under the cgroup root, `*` allowed, summed when several match."""

    name: str
    cgroups: tuple[str, ...]


@dataclass(frozen=True)
class Limits:
    """When the page warns: a job ready for longer than this, or a real use more than this far above its ask."""

    waiting_minutes: int = 360
    over_ask_percent: int = 10


@dataclass(frozen=True)
class Settings:
    """The private `dashboard.yaml`: every field has a default, so the file may be absent."""

    gateway_url: str = "http://127.0.0.1:11434"
    names: tuple[str, ...] = ()
    groups: tuple[GroupRule, ...] = ()
    limits: Limits = Limits()


Collect = Callable[[datetime], Inputs]
Snapshot = dict[str, object]
Build = Callable[[Inputs, datetime], Snapshot]
