"""Loads the dashboard fixture (a fixed time, the snapshot function's inputs, the snapshot they must give, its warnings) and derives its unread and stale variants.

Depends on: pastore.dashboard.shapes; tests/fixtures/dashboard/current.json.
"""

import json
from collections.abc import Callable, Mapping
from dataclasses import replace
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any

from pastore.dashboard.shapes import (
    CallQueue,
    Group,
    GroupUsage,
    HostCaps,
    HostModels,
    HostUsage,
    Inputs,
    Job,
    Reading,
    Run,
    StateView,
)

CURRENT_FILE = Path(__file__).parent / "fixtures" / "dashboard" / "current.json"
STALE_SOURCE = "models:workstation"
UNREAD_REASON = "connection refused"


def _at(raw: str | None) -> datetime | None:
    return None if raw is None else datetime.fromisoformat(raw)


def _reading[T](raw: Mapping[str, Any], parse: Callable[[Any], T]) -> Reading[T]:
    value = None if raw.get("value") is None else parse(raw["value"])
    return Reading(value, _at(raw.get("read_at")), raw.get("reason", ""))


def _job(raw: Mapping[str, Any]) -> Job:
    return Job(**{**raw, "ready_since": _at(raw.get("ready_since"))})


def _run(raw: Mapping[str, Any]) -> Run:
    times = {
        "started_at": datetime.fromisoformat(raw["started_at"]),
        "ended_at": _at(raw.get("ended_at")),
    }
    return Run(**{**raw, **times})


def _state(raw: Mapping[str, Any]) -> StateView:
    return StateView(
        tuple(_job(job) for job in raw["jobs"]),
        tuple(_run(run) for run in raw["running"]),
        tuple(_run(run) for run in raw.get("recent", [])),
        datetime.fromisoformat(raw["heartbeat"]) if raw.get("heartbeat") else None,
        raw.get("idle", ""),
    )


def _calls(raw: Mapping[str, Any]) -> dict[str, CallQueue]:
    return {host: CallQueue(**queue) for host, queue in raw.items()}


def parse_inputs(raw: Mapping[str, Any]) -> Inputs:
    """The `inputs` object of a fixture as the dataclasses of shapes.py."""
    return Inputs(
        hosts=tuple(HostCaps(**caps) for caps in raw["hosts"]),
        state=_reading(raw["state"], _state),
        calls=_reading(raw["calls"], _calls),
        models={h: _reading(r, lambda v: HostModels(**v)) for h, r in raw["models"].items()},
        usage={h: _reading(r, lambda v: HostUsage(**v)) for h, r in raw["usage"].items()},
        job_usage={
            run: _reading(r, lambda v: GroupUsage(**v)) for run, r in raw["job_usage"].items()
        },
        groups=tuple(
            Group(g["name"], g["host"], _reading(g["usage"], lambda v: GroupUsage(**v)))
            for g in raw["groups"]
        ),
        sample=raw.get("sample", False),
    )


def load() -> tuple[Inputs, datetime, dict[str, Any]]:
    """The recorded fixture as (inputs, its fixed time, the snapshot the pure function must give): every source current."""
    raw = json.loads(CURRENT_FILE.read_text(encoding="utf-8"))
    del raw["snapshot"]["warnings"]  # the entry point adds them
    return parse_inputs(raw["inputs"]), datetime.fromisoformat(raw["now"]), raw["snapshot"]


def recorded_warnings() -> list[dict[str, Any]]:
    """The warnings the recorded snapshot carries for the preview."""
    warnings: list[dict[str, Any]] = json.loads(CURRENT_FILE.read_text(encoding="utf-8"))[
        "snapshot"
    ]["warnings"]
    return warnings


def unread() -> tuple[Inputs, datetime]:
    """The fixture with the front door's counts unread and no job's own use read."""
    inputs, now, _ = load()
    return replace(inputs, calls=Reading(reason=UNREAD_REASON), job_usage={}), now


def stale() -> tuple[Inputs, datetime]:
    """The fixture with the workstation's models last read 45 s before its fixed time."""
    inputs, now, _ = load()
    host = STALE_SOURCE.partition(":")[2]
    old = replace(inputs.models[host], read_at=now - timedelta(seconds=45))
    return replace(inputs, models={**inputs.models, host: old}), now
