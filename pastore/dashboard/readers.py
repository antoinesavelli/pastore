"""Reads the dashboard's live inputs, read-only: the state database, the front door's counts, each model server, this machine's use, the jobs' and outside groups' cgroups; and parses `dashboard.yaml`.

Depends on: pastore.dashboard.shapes, hosts (the HTTP call, model facts), manifest (a CPU job's needs), placement (the memory ask), policy (PolicyCache, URL, gateway_name_ok), policy_fields, spec, state (open_state, read-only), PyYAML and stdlib; every outside call is a field of `Seams`.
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

import yaml

from pastore.dashboard.shapes import (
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
from pastore.policy import URL, Policy, PolicyCache, PolicyError, gateway_name_ok
from pastore.policy_fields import CRAFTED, NoAliasLoader, check_fields, matching
from pastore.spec import GIB, WORKSTATION, Host, Needs, Pair, canonical_model
from pastore.state import RunRow, State, StateError, default_paths, open_state

MODELS_EVERY = timedelta(seconds=15)  # each ask is a line in that machine's Ollama log
RATE_SPAN = timedelta(seconds=60)  # further apart, an old average would read as the use now
COMMAND_TIMEOUT_S = 5.0
RECENT_RUNS = 10
IDLE_MAX = 80
MIB = 1024**2
MEMINFO = Path("/proc/meminfo")
STAT = Path("/proc/stat")
OWN_CGROUP = Path("/proc/self/cgroup")
VRAM_QUERY = (
    "nvidia-smi",
    "--query-gpu=memory.used,memory.total",
    "--format=csv,noheader,nounits",
)
JOBS_SLICE = Path("heavy.slice/heavy-jobs.slice")  # systemd nests a-b.slice inside a.slice
USER_MANAGER = re.compile(r"^0::/(.*?user@\d+\.service)(?:/|$)", re.MULTILINE)
CGROUP_PART = re.compile(r"[A-Za-z0-9@:._*\\-]+")
GROUP_NAME = re.compile(r"[A-Za-z0-9][A-Za-z0-9 @:._+-]{0,63}")

RunCommand = Callable[[Sequence[str], float], subprocess.CompletedProcess[str]]


class SettingsError(ValueError):
    """`dashboard.yaml` is unreadable or invalid; the message lists every problem."""


class Unread(Exception):
    """A source could not be read; the message is the short reason the page shows."""


def _gateway_url(value: object) -> str:
    url = matching(URL, "http://<host>:<port> (no path or credentials)")(value)
    match = URL.fullmatch(url)
    if match is None or not 0 < int(match[2]) < 65536:
        raise ValueError(f"needs a port from 1 to 65535, got {value!r}")
    return url.rstrip("/")


def _names(value: object) -> tuple[str, ...]:
    if not isinstance(value, list):
        raise ValueError("must be a list of host names")
    bad = [name for name in value if not isinstance(name, str) or not gateway_name_ok(name)]
    if bad:
        raise ValueError(f"must be bare host names (no scheme, port, path or IP), got {bad!r}")
    return tuple(name.lower() for name in value)


def _cgroup_ok(value: object) -> bool:
    """A relative cgroup path of plain names; `*` within a name only, so no match walks the tree."""
    return isinstance(value, str) and all(
        CGROUP_PART.fullmatch(part) and part not in (".", "..") and "**" not in part
        for part in value.split("/")
    )


def _cgroups(value: object) -> tuple[str, ...]:
    if not isinstance(value, list) or not value:
        raise ValueError("must be a non-empty list of cgroup paths")
    bad = [path for path in value if not _cgroup_ok(path)]
    if bad:
        raise ValueError(
            f"must be paths under the cgroup root (relative, no '..', '*' but not '**'), got {bad!r}"
        )
    return tuple(value)


def _groups(value: object) -> tuple[GroupRule, ...]:
    if not isinstance(value, list):
        raise ValueError("must be a list of groups, each with name and cgroups")
    shape = {"name": matching(GROUP_NAME, "a short plain name"), "cgroups": _cgroups}
    problems: list[str] = []
    parsed = [check_fields(f"groups[{i}]", raw, shape, problems) for i, raw in enumerate(value)]
    rules = tuple(GroupRule(**fields) for fields in parsed if fields is not None)
    names = [rule.name for rule in rules]
    problems += [
        f"{name!r} is listed twice" for name in dict.fromkeys(names) if names.count(name) > 1
    ]
    if problems:
        raise ValueError("; ".join(problems))
    return rules


SETTINGS: Mapping[str, Callable[[object], Any]] = {
    "gateway_url": _gateway_url,
    "names": _names,
    "groups": _groups,
}


def _parse_settings(text: str) -> Settings:
    raw = yaml.load(text, Loader=NoAliasLoader)
    if raw is None:  # only comments
        return Settings()
    present = SETTINGS
    if isinstance(raw, dict):  # every key is optional
        present = {key: check for key, check in SETTINGS.items() if key in raw}
    problems: list[str] = []
    fields = check_fields("dashboard settings", raw, present, problems)
    if fields is None:
        raise SettingsError("; ".join(problems))
    return Settings(**fields)


def load_settings(path: Path | None) -> Settings:
    """Parse `dashboard.yaml`; no path or no file gives the defaults, an invalid file raises SettingsError naming every problem."""
    if path is None:
        return Settings()
    try:
        return _parse_settings(path.read_text(encoding="utf-8"))
    except FileNotFoundError:
        return Settings()
    except (OSError, UnicodeDecodeError) as exc:
        raise SettingsError(f"cannot read {path}: {exc}") from exc
    except yaml.YAMLError as exc:
        raise SettingsError(f"invalid YAML in {path}: {exc}") from exc
    except CRAFTED as exc:
        raise SettingsError(f"invalid {path}: {type(exc).__name__}: {exc}") from exc


REASONS: tuple[tuple[type[Exception], str], ...] = (
    (StateError, "state database missing or of another version"),
    (sqlite3.Error, "state database not readable"),
    (PolicyError, "policy not readable"),
    (HostError, "unexpected answer"),
    (TimeoutError, "timed out"),
    (ConnectionRefusedError, "connection refused"),
    (FileNotFoundError, "not found"),
    (PermissionError, "permission denied"),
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
    cgroup_root: Path


@dataclass(frozen=True)
class _Mark:
    """CPU microseconds used so far by each cgroup, and when that was read."""

    at: datetime
    used: Mapping[Path, int]


def _rate(last: _Mark | None, mark: _Mark) -> float | None:
    """CPUs busy between two readings at most RATE_SPAN apart; a cgroup that is new, or started again, since the last one counts from zero."""
    if last is None or not timedelta(0) < mark.at - last.at <= RATE_SPAN:
        return None
    spent = 0
    for path, used in mark.used.items():
        before = last.used.get(path, 0)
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


def _cpu_ticks(text: str) -> tuple[int, int, int]:
    """/proc/stat as (busy ticks, all ticks, CPUs); idle and I/O wait are not busy, guest time is already in user."""
    rows = [line.split() for line in text.splitlines() if line.startswith("cpu")]
    whole = next((row[1:9] for row in rows if row[0] == "cpu"), [])
    if len(whole) != 8 or not all(tick.isdigit() for tick in whole):
        raise Unread("CPU figures not readable")
    ticks = [int(tick) for tick in whole]
    return sum(ticks) - ticks[3] - ticks[4], sum(ticks), len(rows) - 1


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
        self._ticks: tuple[int, int, datetime] | None = None
        self._job_marks: dict[str, _Mark] = {}
        self._group_marks: dict[str, _Mark] = {}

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
            down = executor_reason(host, get)
            if down is not None:
                raise Unread(down)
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
        """This machine's use; `cpus` is the busy share of the ticks since a reading at most RATE_SPAN ago, times the CPUs."""
        busy, total, count = _cpu_ticks(self._seams.read_text(STAT))
        used, memory = _memory(self._seams.read_text(MEMINFO))
        last, self._ticks = self._ticks, (busy, total, now)
        cpus = None
        if last is not None and total > last[1] and timedelta(0) < now - last[2] <= RATE_SPAN:
            share = (busy - last[0]) / (total - last[1])
            cpus = min(max(share, 0.0), 1.0) * count  # the kernel's I/O wait counter can step back
        vram_used, vram_total = self._vram()
        return HostUsage(cpus, count, used, memory, vram_used, vram_total)

    def _vram(self) -> tuple[int | None, int | None]:
        """The cards' used and total bytes from nvidia-smi, or two None when it fails."""
        try:
            done = self._seams.run(VRAM_QUERY, COMMAND_TIMEOUT_S)
            rows = [[int(v) for v in line.split(",")] for line in done.stdout.splitlines()]
        except (OSError, subprocess.SubprocessError, ValueError):
            return None, None
        if done.returncode != 0 or not rows or any(len(row) != 2 for row in rows):
            return None, None
        return sum(row[0] for row in rows) * MIB, sum(row[1] for row in rows) * MIB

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
        """The summed use of every cgroup the rule matches; not active when none does."""
        root = self._seams.cgroup_root
        dirs = {path for pattern in rule.cgroups for path in self._seams.glob_dirs(root, pattern)}
        # a cgroup's figures already hold those of the cgroups under it
        outer = [path for path in dirs if dirs.isdisjoint(path.parents)]
        found = {path: use for path in outer if (use := self._cgroup(path)) is not None}
        if not found:
            self._group_marks.pop(rule.name, None)
            return GroupUsage(None, None, active=False)
        mark = _Mark(now, {path: used for path, (used, _) in found.items()})
        cpus = _rate(self._group_marks.get(rule.name), mark)
        self._group_marks[rule.name] = mark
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
        cgroup_root=Path("/sys/fs/cgroup"),
    )
    return Collector(seams, settings).collect
