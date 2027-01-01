"""Reads the dashboard's live inputs, read-only: the state database, the front door's counts, each model server, this machine's use, the jobs', the coding sessions' and the outside groups' cgroups.

Depends on: pastore.dashboard.shapes, usage and sessions, pastore.hosts (the HTTP call, model facts), manifest (a CPU job's needs), placement (the memory ask), policy (PolicyCache), spec, state (open_state, read-only) and stdlib; every outside call is a field of `Seams`.
"""

import errno
import math
import re
import sqlite3
import subprocess
import sys
import threading
import urllib.error
from collections.abc import Callable, Iterable, Mapping, Sequence
from contextlib import closing
from dataclasses import dataclass
from datetime import datetime, timedelta
from functools import partial
from pathlib import Path
from typing import Any

from pastore.dashboard.sessions import coding_cgroups
from pastore.dashboard.shapes import (
    SESSIONS,
    UNSEEN,
    CallQueue,
    Collect,
    Group,
    GroupRule,
    GroupUsage,
    HostCaps,
    HostModels,
    HostUsage,
    Inputs,
    Job,
    Reading,
    Run,
    Settings,
    StateView,
)
from pastore.dashboard.usage import (
    NO_CARDS,
    RATE_SPAN,
    TICK_FIELDS,
    Cards,
    Ticks,
    busy_cpus,
    cards_of,
    ticks_of,
)
from pastore.hosts import (
    PROBE_TIMEOUT_S,
    HostError,
    HttpJson,
    KvShape,
    executor_reason,
    http_json,
    kv_shape,
    model_sizes,
    ps_sizes,
)
from pastore.manifest import ManifestError, load_manifest
from pastore.placement import ModelFacts, card_bytes, kv_bytes_per_slot, need_bytes
from pastore.policy import Policy, PolicyCache, PolicyError
from pastore.spec import GIB, WORKSTATION, Host, Level, Needs, Pair, SourceRule, canonical_model
from pastore.state import RunRow, State, StateError, default_paths, open_state

MODELS_EVERY = timedelta(seconds=15)  # each ask is a line in that machine's Ollama log
COMMAND_TIMEOUT_S = 5.0
RECENT_RUNS = 10
IDLE_MAX = 80
MEMINFO = Path("/proc/meminfo")
STAT = Path("/proc/stat")
OWN_CGROUP = Path("/proc/self/cgroup")
VRAM_QUERY = (
    "nvidia-smi",
    "--query-gpu=memory.used,memory.total,utilization.gpu,temperature.gpu,power.draw",
    "--format=csv,noheader,nounits",
)
JOBS_SLICE = Path("heavy.slice/heavy-jobs.slice")  # systemd nests a-b.slice inside a.slice
USER_MANAGER = re.compile(r"^0::/(.*?user@\d+\.service)(?:/|$)", re.MULTILINE)

RunCommand = Callable[[Sequence[str], float], subprocess.CompletedProcess[str]]


class Unread(Exception):
    """A source could not be read; the message is the short reason the page shows."""


REASONS: tuple[tuple[type[Exception], str], ...] = (
    (StateError, "state database missing or of another version"),
    (sqlite3.Error, "state database not readable"),
    (PolicyError, "policy not readable"),
    (HostError, "unexpected answer"),
    (TimeoutError, "timed out"),
    (ConnectionRefusedError, "connection refused"),
    (FileNotFoundError, "not found"),
    (PermissionError, "permission denied"),
    (OSError, "could not be read"),  # after its subclasses above
    (ValueError, "unexpected content"),
)


def _why(exc: Exception) -> str:
    """A failure as a short fixed reason: never the exception's own text, which can hold a path or a URL."""
    if isinstance(exc, Unread):
        return str(exc)
    if isinstance(exc, urllib.error.HTTPError):
        return f"answered HTTP {exc.code}"
    if isinstance(exc, urllib.error.URLError) and isinstance(exc.reason, Exception):
        return _why(exc.reason)
    return next((text for kind, text in REASONS if isinstance(exc, kind)), type(exc).__name__)


@dataclass(frozen=True)
class Seams:
    """Everything the collector touches outside its own logic, injected."""

    policy: Callable[[], Policy]
    open_state: Callable[[], State]
    http_json: HttpJson
    run: RunCommand
    read_text: Callable[[Path], str]
    glob_dirs: Callable[[Path, str], Iterable[Path]]
    coding_cgroups: Callable[[Sequence[SourceRule]], Iterable[str]]
    cgroup_root: Path


@dataclass(frozen=True)
class _Mark:
    """CPU microseconds used so far by each cgroup, and when that was read."""

    at: datetime
    used: Mapping[Path, int]


def _rate(last: _Mark | None, mark: _Mark, joined: bool = False) -> float | None:
    """CPUs busy between two readings at most RATE_SPAN apart; a cgroup started, or started again, since the last one counts from zero, unless a new one may have run before it `joined`."""
    if last is None or not timedelta(0) < mark.at - last.at <= RATE_SPAN:
        return None
    spent = 0
    for path, used in mark.used.items():
        before = last.used.get(path, used if joined else 0)
        spent += used - before if used >= before else used
    return spent / 1e6 / (mark.at - last.at).total_seconds()


def _model_name(model: str) -> str:
    """The canonical model name; a CPU job's empty one stays empty."""
    return canonical_model(model) if model else ""


def _aware(raw: str) -> datetime:
    at = datetime.fromisoformat(raw)
    if at.tzinfo is None:
        raise ValueError("a stored time has no time zone")
    return at


def _run_of(row: RunRow) -> Run:
    ended = None if row.ended_at is None else _aware(row.ended_at)
    model = _model_name(row.model)
    return Run(row.run_id, row.ref, model, row.host, row.status, _aware(row.started_at), ended)


def _job_of(state: State, pair: Pair, needs: Needs | None) -> Job:
    row = state.get_job(pair.task, pair.model)
    since = None if row is None or row.ready_since is None else _aware(row.ready_since)
    return Job(
        ref=pair.task,
        model=_model_name(pair.model),
        status=UNSEEN if row is None else row.status,
        ready_since=since,
        cpus=None if needs is None else needs.cpus,
        mem_bytes=None if needs is None else needs.mem_bytes,
    )


def _cpu_needs(policy: Policy) -> dict[str, Needs | None]:
    """What each listed CPU job declares in its consumer's manifest; None when the manifest does not say."""
    refs = [pair.task for pair in policy.jobs if not pair.model]
    needs: dict[str, Needs | None] = dict.fromkeys(refs)
    for consumer in {ref.split("/", 1)[0] for ref in refs}:
        try:
            specs = load_manifest(policy.consumers[consumer], consumer).values()
        except ManifestError:
            continue
        needs.update({spec.ref: spec.needs for spec in specs if spec.ref in needs})
    return needs


def _is_count(value: object) -> bool:
    return type(value) is int and value >= 0


def _is_wait(value: object) -> bool:
    return value is None or (
        isinstance(value, int | float)
        and not isinstance(value, bool)
        and math.isfinite(value)
        and value >= 0
    )


def _call_queue(raw: object) -> CallQueue:
    """One host entry of the front door's status page; Unread when any of the four counts has another shape."""
    entry = raw if isinstance(raw, dict) else {}
    queued = entry.get("queued")
    if (
        not _is_count(entry.get("slots"))
        or not _is_count(entry.get("in_flight"))
        or not isinstance(queued, dict)
        or not all(_is_count(count) for count in queued.values())
        or "oldest_wait_s" not in entry
        or not _is_wait(entry["oldest_wait_s"])
    ):
        raise Unread("unexpected answer")
    return CallQueue(entry["slots"], entry["in_flight"], dict(queued), entry["oldest_wait_s"])


def _memory(text: str) -> tuple[int, int]:
    """/proc/meminfo as (used bytes, total bytes); used is the total minus what is available."""
    found = dict(re.findall(r"^(MemTotal|MemAvailable):\s+(\d+) kB$", text, re.MULTILINE))
    if len(found) != 2:
        raise Unread("memory figures not readable")
    total = int(found["MemTotal"]) * 1024
    return total - int(found["MemAvailable"]) * 1024, total


def _cpu_ticks(text: str, now: datetime) -> Ticks:
    """/proc/stat as this machine's CPU counters."""
    rows = [line.split() for line in text.splitlines() if line.startswith("cpu")]
    whole = next((row[1 : TICK_FIELDS + 1] for row in rows if row[0] == "cpu"), [])
    if len(whole) != TICK_FIELDS or not all(tick.isdigit() for tick in whole):
        raise Unread("CPU figures not readable")
    return ticks_of([int(tick) for tick in whole], len(rows) - 1, now)


def _is_gone(exc: OSError) -> bool:
    """Whether a cgroup file is missing because its cgroup ended, before or during the read."""
    return exc.errno in (errno.ENOENT, errno.ENODEV)


class Collector:
    """Collects one `Inputs` per call; keeps each source's last good reading and the last CPU counters between calls."""

    def __init__(self, seams: Seams, settings: Settings) -> None:
        self._seams = seams
        self._settings = settings
        self._lock = threading.Lock()  # two callers at once must not both ask a model server
        self._good: dict[str, Reading[Any]] = {}
        self._asked: dict[str, tuple[datetime, Reading[HostModels]]] = {}
        self._kv: dict[tuple[str, str, int], KvShape | None] = {}
        self._loaded_seen: dict[tuple[str, str], int] = {}
        self._ticks: Ticks | None = None
        self._job_marks: dict[str, _Mark] = {}
        self._group_marks: dict[str | None, _Mark] = {}

    def collect(self, now: datetime) -> Inputs:
        """Read every source; one that fails gives its last good reading or a reason, and never stops the others."""
        with self._lock:
            # HTTP comes last: a cgroup's CPU rate divides by the time between two `now` values, so a slow answer
            # before its counters are read would falsify it
            groups = tuple(
                Group(
                    rule.name,
                    WORKSTATION,
                    self._read(f"group:{rule.name}", now, partial(self._group, rule, now)),
                )
                for rule in self._settings.groups
            )
            policy = self._policy()
            groups += self._session_line(policy, now)
            hosts = () if policy is None else tuple(policy.hosts.values())
            state = self._read("state", now, partial(self._state, policy))
            return Inputs(
                hosts=tuple(
                    HostCaps(h.name, card_bytes(h), h.max_models, h.job_cpus, h.job_mem_gib * GIB)
                    for h in hosts
                ),
                state=state,
                job_usage=self._job_usage(state.value, now),
                usage={WORKSTATION: self._read("usage", now, partial(self._usage, now))},
                calls=self._read("calls", now, self._calls),
                models={host.name: self._models(host, policy, now) for host in hosts},
                groups=groups,
            )

    def _session_line(self, policy: Policy | None, now: datetime) -> tuple[Group, ...]:
        """The coding sessions as one more group, when the policy says how to tell one."""
        if policy is None or all(rule.level is not Level.CODING for rule in policy.sources):
            return ()
        reading = self._read("sessions", now, partial(self._sessions, policy, now))
        return (Group(SESSIONS, WORKSTATION, reading),)

    def _read[T](self, source: str, now: datetime, read: Callable[[], T]) -> Reading[T]:
        """The source read now, else its last good reading unchanged, else no value and the reason."""
        try:
            reading = Reading(read(), now)
        except Exception as exc:  # noqa: BLE001 - one failing source must not stop the others
            return self._good.get(source) or Reading(reason=_why(exc))
        self._good[source] = reading
        return reading

    def _policy(self) -> Policy | None:
        try:
            return self._seams.policy()
        except PolicyError:
            return None

    def _state(self, policy: Policy | None) -> StateView:
        """Every listed job, the running runs, the latest ended ones and the dispatcher's signs of life, from one short read-only open."""
        if policy is None:
            raise Unread("policy not readable")
        needs = _cpu_needs(policy)
        with closing(self._seams.open_state()) as state:
            running = tuple(_run_of(row) for row in state.runs_with_status("running"))
            jobs = tuple(_job_of(state, pair, needs.get(pair.task)) for pair in policy.jobs)
            recent = tuple(_run_of(row) for row in state.ended_runs(RECENT_RUNS))
            beat, idle = state.last_heartbeat(), state.idle_reason() or ""
        return StateView(jobs, running, recent, beat, " ".join(idle.split())[:IDLE_MAX])

    def _calls(self) -> dict[str, CallQueue]:
        """The front door's status page as one CallQueue per host."""
        url = self._settings.gateway_url + "/pastore/status"
        answer = self._seams.http_json(url, None, PROBE_TIMEOUT_S)
        hosts = answer.get("hosts") if isinstance(answer, dict) else None
        if not isinstance(hosts, dict):
            raise Unread("unexpected answer")
        return {name: _call_queue(raw) for name, raw in hosts.items()}

    def _models(self, host: Host, policy: Policy | None, now: datetime) -> Reading[HostModels]:
        """The host's model reading, asked again only MODELS_EVERY after the last ask, whether that one worked or not."""
        asked = self._asked.get(host.name)
        if asked is None or abs(now - asked[0]) >= MODELS_EVERY:
            jobs = () if policy is None else policy.jobs
            listed = {canonical_model(pair.model) for pair in jobs if pair.model}
            read = partial(self._ask_host, host, listed)
            asked = (now, self._read(f"models:{host.name}", now, read))
            self._asked[host.name] = asked
        return asked[1]

    def _ask_host(self, host: Host, listed: set[str]) -> HostModels:
        """One round of requests to a host: what is loaded, and each listed or loaded model's need as the dispatcher counts it."""
        get = self._seams.http_json
        if host.name != WORKSTATION:
            if executor_reason(host, get) is not None:
                raise Unread("does not answer")
        sizes = model_sizes(host, get)
        resident, loaded, at_context = ps_sizes(host, get)
        wanted = sorted(listed | resident.keys())
        self._loaded_seen.update({(host.name, name): loaded[name] for name in at_context})
        self._learn_kv(host, {name: sizes[name] for name in wanted if name in sizes})
        estimates = {name: self._estimate(host, name, sizes) for name in wanted}
        asks: dict[str, int | None] = {}
        for name in wanted:
            # the dispatcher has no facts for a model the host no longer has, so a remembered size is not used for one
            seen = self._loaded_seen.get((host.name, name)) if name in sizes else None
            sized = loaded.get(name, seen)
            asks[name] = estimates[name] if sized is None else sized
        return HostModels(resident, asks, estimates)

    def _estimate(self, host: Host, name: str, sizes: Mapping[str, int]) -> int | None:
        """The dispatcher's estimate for a model before it is loaded; None when the host lacks it or its KV shape is unknown."""
        shape = self._kv.get((host.name, name, sizes[name])) if name in sizes else None
        if shape is None:
            return None
        per_slot = kv_bytes_per_slot(shape.layers, shape.kv_heads, shape.head_dim, host.context)
        return need_bytes(ModelFacts(sizes[name], per_slot, None), host.parallel)

    def _learn_kv(self, host: Host, sizes: Mapping[str, int]) -> None:
        """Ask once for the KV shape of each model at its present size; a bad answer leaves that model unknown, a lost host ends the round."""
        for name, size in sizes.items():
            if (host.name, name, size) in self._kv:
                continue
            try:
                self._kv[(host.name, name, size)] = kv_shape(host, name, self._seams.http_json)
            except (urllib.error.HTTPError, HostError, ValueError):
                continue
            except OSError:
                return

    def _usage(self, now: datetime) -> HostUsage:
        """This machine's use; its CPU figure needs a reading at most RATE_SPAN ago."""
        ticks = _cpu_ticks(self._seams.read_text(STAT), now)
        used, memory = _memory(self._seams.read_text(MEMINFO))
        last, self._ticks = self._ticks, ticks
        return HostUsage(busy_cpus(last, ticks), ticks.cpus, used, memory, *self._cards())

    def _cards(self) -> Cards:
        """The graphics cards' figures from nvidia-smi, all None when it fails."""
        try:
            done = self._seams.run(VRAM_QUERY, COMMAND_TIMEOUT_S)
        except (OSError, subprocess.SubprocessError):
            return NO_CARDS
        return cards_of(done.stdout.splitlines()) if done.returncode == 0 else NO_CARDS

    def _cgroup(self, path: Path) -> tuple[int, int | None] | None:
        """One cgroup's CPU microseconds and memory bytes (None: not counted there), or None when it is gone."""
        try:
            stat = self._seams.read_text(path / "cpu.stat")
        except OSError as exc:
            if _is_gone(exc):
                return None
            raise
        used = re.search(r"^usage_usec (\d+)$", stat, re.MULTILINE)
        if used is None:
            raise Unread("CPU figures not readable")
        try:
            return int(used[1]), int(self._seams.read_text(path / "memory.current"))
        except OSError as exc:
            if _is_gone(exc):
                return int(used[1]), None
            raise

    def _jobs_dir(self) -> Path | None:
        """The cgroup directory of the slice this user's jobs run in, from this process's own cgroup."""
        try:
            own = USER_MANAGER.search(self._seams.read_text(OWN_CGROUP))
        except (OSError, ValueError):
            return None
        return None if own is None else self._seams.cgroup_root / own[1] / JOBS_SLICE

    def _job_usage(self, view: StateView | None, now: datetime) -> dict[str, Reading[GroupUsage]]:
        """Each workstation run's own use from its scope; a scope that cannot be read is left out."""
        base = self._jobs_dir()
        if view is None or base is None:
            return {}
        last, self._job_marks = self._job_marks, {}
        usage: dict[str, Reading[GroupUsage]] = {}
        for run in view.running:
            if run.host != WORKSTATION:
                continue
            path = base / f"pastore-{run.run_id}.scope"
            try:
                found = self._cgroup(path)
            except (OSError, ValueError, Unread):
                continue
            if found is None or found[1] is None:
                continue
            mark = _Mark(now, {path: found[0]})
            self._job_marks[run.run_id] = mark
            usage[run.run_id] = Reading(
                GroupUsage(_rate(last.get(run.run_id), mark), found[1]), now
            )
        return usage

    def _group(self, rule: GroupRule, now: datetime) -> GroupUsage:
        """The summed use of every cgroup the rule matches."""
        root = self._seams.cgroup_root
        dirs = {path for pattern in rule.cgroups for path in self._seams.glob_dirs(root, pattern)}
        return self._sum(rule.name, dirs, now)

    def _sessions(self, policy: Policy, now: datetime) -> GroupUsage:
        """The summed use of every cgroup that holds a coding session; what a cgroup used before a session came to it is not counted."""
        root = self._seams.cgroup_root
        dirs = {root / path for path in self._seams.coding_cgroups(policy.sources)}
        return self._sum(None, dirs, now)

    def _sum(self, name: str | None, dirs: set[Path], now: datetime) -> GroupUsage:
        """The cgroups' use together, not active when none is left; `name` keeps its marks, None those of the coding sessions."""
        # a cgroup's figures already hold those of the cgroups under it
        outer = [path for path in dirs if dirs.isdisjoint(path.parents)]
        found = {path: use for path in outer if (use := self._cgroup(path)) is not None}
        if not found:
            self._group_marks.pop(name, None)
            return GroupUsage(None, None, active=False)
        mark = _Mark(now, {path: used for path, (used, _) in found.items()})
        cpus = _rate(self._group_marks.get(name), mark, joined=name is None)
        self._group_marks[name] = mark
        memory = [mem for _, mem in found.values() if mem is not None]
        return GroupUsage(cpus, sum(memory) if len(memory) == len(found) else None)


def _run_command(argv: Sequence[str], timeout_s: float) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        list(argv), capture_output=True, text=True, errors="replace", timeout=timeout_s, check=False
    )


def _glob_dirs(root: Path, pattern: str) -> list[Path]:
    return [path for path in root.glob(pattern) if path.is_dir()]


def _log(line: str) -> None:
    print(line, file=sys.stderr, flush=True)


def live_collector(policy_path: Path, settings: Settings, home: Path) -> Collect:
    """The collector bound to the real files, HTTP and nvidia-smi; raises PolicyError when the policy does not load now, and later keeps the last good one."""
    cache = PolicyCache(policy_path, _log)
    cache.current()
    seams = Seams(
        policy=cache.current,
        open_state=partial(open_state, default_paths(home), readonly=True),
        http_json=http_json,
        run=_run_command,
        read_text=Path.read_text,
        glob_dirs=_glob_dirs,
        coding_cgroups=coding_cgroups,
        cgroup_root=Path("/sys/fs/cgroup"),
    )
    return Collector(seams, settings).collect
