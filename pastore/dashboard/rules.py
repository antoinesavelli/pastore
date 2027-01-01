"""What is wrong, from one snapshot: a pure function to the current warnings, the new ones marked, each holding names and numbers only (R42, R47).

Depends on: pastore.dashboard.shapes, pastore.spec (WORKSTATION); pure code, no I/O and no clock.
"""

import json
from collections.abc import Collection, Iterator, Mapping
from dataclasses import asdict, dataclass, replace
from datetime import datetime
from typing import Any

from pastore.dashboard.shapes import (
    CONNECTING,
    CPU,
    CURRENT,
    GPU,
    NOT_MEASURED,
    OUTSIDE,
    UNREAD,
    Limits,
    Snapshot,
)
from pastore.spec import WORKSTATION

SCHEDULER_DOWN = "scheduler-down"
UNREACHABLE = "host-unreachable"
SOURCE_STALE = "source-stale"
SOURCE_UNREAD = "source-unread"
GROUP_STALE = "group-stale"
GROUP_UNREAD = "group-unread"
JOB_OVER_ASK = "job-over-ask"
MODEL_OVER_ASK = "model-over-ask"
JOB_WAITING = "job-waiting"
CPUS, MEMORY, MINUTES = "CPUs", "GiB", "minutes"
NOT_WRONG = frozenset({NOT_MEASURED, CONNECTING})  # unread because nobody asked for it, or not yet


@dataclass(frozen=True)
class Alert:
    """One thing that is wrong: its kind, what it is about, and for a limit the value, the limit and their unit."""

    kind: str
    name: str = ""
    model: str = ""
    host: str = ""
    run_id: str = ""
    value: float | None = None
    limit: float | None = None
    unit: str = ""
    new: bool = True

    def about(self) -> tuple[str, ...]:
        """What makes it the same warning as one before; its figures may have changed since."""
        return (self.kind, self.name, self.model, self.host, self.run_id, self.unit)


def warnings(snapshot: Snapshot, limits: Limits, active: Collection[Alert]) -> tuple[Alert, ...]:
    """Everything wrong in this snapshot; `new` is true for what was not among the `active` ones."""
    before = {alert.about() for alert in active}
    bands = {band["id"]: band for band in _rows(snapshot, "bands")}
    found = (
        *_scheduler(snapshot),
        *_sources(snapshot),
        *_groups(bands[OUTSIDE]),
        *_jobs_over_ask(bands[CPU], limits),
        *_models_over_ask(bands[GPU], limits),
        *_waiting(snapshot, bands, limits),
    )
    return tuple(replace(alert, new=alert.about() not in before) for alert in found)


def log_line(alert: Alert) -> str:
    """The warning as one log line; JSON keeps a name that holds a line break on that line."""
    told = {key: value for key, value in asdict(alert).items() if value not in ("", None)}
    del told["new"]
    return f"warning {json.dumps(told)}"


def _rows(row: Mapping[str, Any], key: str) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = row[key]
    return rows


def _scheduler(snapshot: Mapping[str, Any]) -> Iterator[Alert]:
    # None: not known, which the job list's own warning says
    if snapshot["dispatcher"]["up"] is False:
        yield Alert(SCHEDULER_DOWN)


def _sources(snapshot: Snapshot) -> Iterator[Alert]:
    """One warning per source that is not current, or one for a second machine of which no source is."""
    rows = _rows(snapshot, "sources")
    asked = [row for row in rows if row["reason"] not in NOT_WRONG]
    lost = _lost(asked) - {_host(row) for row in rows if row["reason"] == CONNECTING}
    yield from (Alert(UNREACHABLE, host=host) for host in sorted(lost))
    for row in asked:
        if row["state"] != CURRENT and _host(row) not in lost:
            yield Alert(SOURCE_UNREAD if row["state"] == UNREAD else SOURCE_STALE, row["name"])


def _lost(asked: list[dict[str, Any]]) -> set[str]:
    """The machines other than the workstation of which no source is current; one still being connected to is not judged yet."""
    hosts = {_host(row) for row in asked} - {"", WORKSTATION}
    return hosts - {_host(row) for row in asked if row["state"] == CURRENT}


def _groups(band: Mapping[str, Any]) -> Iterator[Alert]:
    """The outside groups and the coding sessions' line: each is a source of its own, named by its group."""
    for host in _rows(band, "hosts"):
        for group in _rows(host, "groups"):
            if group["state"] != CURRENT and group["reason"] not in NOT_WRONG:
                kind = GROUP_UNREAD if group["state"] == UNREAD else GROUP_STALE
                yield Alert(kind, group["name"], host=host["host"])


def _host(source: Mapping[str, Any]) -> str:
    """The machine a source is about, empty for the job list and the front door."""
    return str(source["name"]).partition(":")[2]


def _over(real: float | None, ask: float | None, limits: Limits) -> bool:
    """Whether a known use is over a known ask by more than the margin; unknown is never over, and the callers pass only a use read just now."""
    return real is not None and ask is not None and real > ask * (1 + limits.over_ask_percent / 100)


def _jobs_over_ask(band: Mapping[str, Any], limits: Limits) -> Iterator[Alert]:
    """CPU jobs, each by its own scope's reading; a model job's use is its model's, warned of once as that model's."""
    for host in _rows(band, "hosts"):
        for run in _rows(host, "running"):
            for key, unit in (("cpus", CPUS), ("mem_gib", MEMORY)):
                real, ask = run["real"][key], run["ask"][key]
                if run["real"]["state"] == CURRENT and _over(real, ask, limits):
                    yield Alert(
                        JOB_OVER_ASK, run["ref"], "", host["host"], run["run_id"], real, ask, unit
                    )


def _models_over_ask(band: Mapping[str, Any], limits: Limits) -> Iterator[Alert]:
    """Loaded models against the smaller of their two asks: the counted one is the loaded size, so only the estimate can be wrong."""
    for host in _rows(band, "hosts"):
        for model in _rows(host, "models"):
            asks = [v for v in (model["estimate_gib"], model["ask_gib"]) if v is not None]
            real, ask = model["real_gib"], min(asks, default=None)
            if host["real"]["state"] == CURRENT and _over(real, ask, limits):
                yield Alert(MODEL_OVER_ASK, model["name"], "", host["host"], "", real, ask, MEMORY)


def _waiting(
    snapshot: Snapshot, bands: Mapping[str, Mapping[str, Any]], limits: Limits
) -> Iterator[Alert]:
    """Jobs ready for longer than the limit, by a job list read just now: an old list would name jobs that may have run since."""
    state = next(row for row in _rows(snapshot, "sources") if row["name"] == "state")
    if state["state"] != CURRENT:
        return
    now = datetime.fromisoformat(str(snapshot["at"]))
    for band in (bands[GPU], bands[CPU]):
        for job in _rows(band, "waiting"):
            waited = (now - datetime.fromisoformat(job["ready_since"])).total_seconds() / 60
            if waited > limits.waiting_minutes:
                yield Alert(
                    JOB_WAITING,
                    job["ref"],
                    job["model"],
                    value=float(int(waited)),
                    limit=float(limits.waiting_minutes),
                    unit=MINUTES,
                )
