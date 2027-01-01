"""Builds the version-1 snapshot from the inputs: per band and host the capacity, the asks, the real use, the call counts and the jobs.

Depends on: pastore.dashboard.shapes; pure code, no I/O and no clock.
"""

from collections.abc import Iterable, Mapping
from datetime import datetime

from pastore.dashboard.shapes import (
    BAND_TITLES,
    CPU,
    CURRENT,
    DISPATCHER_SILENT_AFTER,
    GIB,
    GPU,
    NEEDS_SECOND,
    NOT_MEASURED,
    NOT_SEPARATE,
    OUTSIDE,
    SINGLE_CALLS,
    SNAPSHOT_VERSION,
    STALE,
    STALE_AFTER,
    UNREAD,
    CallQueue,
    GroupUsage,
    HostCaps,
    HostModels,
    HostUsage,
    Inputs,
    Job,
    Reading,
    Run,
    Snapshot,
    StateView,
)

EMPTY = StateView((), ())
NO_JOB = Job("", "", "")  # a job whose needs are not known
NO_USE = GroupUsage(None, None)  # a scope that was not read


def _gib(value: int | None) -> float | None:
    return None if value is None else round(value / GIB, 2)


def _cpus(value: float | None) -> float | None:
    return None if value is None else round(value, 2)


def _cpus_note(use: HostUsage | GroupUsage | None) -> str:
    """Why a read source shows no CPU figure yet: CPU use is the change between two readings; a group that is not running waits for none."""
    if use is None or use.cpus is not None or (isinstance(use, GroupUsage) and not use.active):
        return ""
    return NEEDS_SECOND


def _iso(at: datetime | None) -> str | None:
    return None if at is None else at.isoformat()


def _stamp[T](reading: Reading[T] | None, now: datetime) -> dict[str, object]:
    """Whether a reading is current, stale or unread, with its time or its reason; a missing one is unread."""
    if reading is None or reading.value is None or reading.read_at is None:
        reason = (reading.reason if reading else "") or NOT_MEASURED
        return {"state": UNREAD, "read_at": None, "reason": reason}
    # a reading dated after now by more than that is as wrong as an old one: the clock was set back
    state = STALE if abs(now - reading.read_at) > STALE_AFTER else CURRENT
    return {"state": state, "read_at": _iso(reading.read_at), "reason": ""}


def _total(values: Iterable[int | float | None]) -> int | float | None:
    """The sum, or None as soon as one part is unknown: a partial sum would read as the whole."""
    total: int | float = 0
    for value in values:
        if value is None:
            return None
        total += value
    return total


def _machine(inputs: Inputs, host: str, now: datetime) -> dict[str, object]:
    """The whole machine's use, pastore's work and everything else together."""
    reading = inputs.usage.get(host)
    use = reading.value if reading else None
    return {
        "cpus": _cpus(use.cpus) if use else None,
        "cpus_note": _cpus_note(use),
        "cpu_count": use.cpu_count if use else None,
        "mem_used_gib": _gib(use.mem_used_bytes) if use else None,
        "mem_total_gib": _gib(use.mem_total_bytes) if use else None,
        "vram_used_gib": _gib(use.vram_used_bytes) if use else None,
        "vram_total_gib": _gib(use.vram_total_bytes) if use else None,
        "gpu_load": use.gpu_load if use else None,
        "gpu_temp_c": use.gpu_temp_c if use else None,
        "gpu_watts": use.gpu_watts if use else None,
        **_stamp(reading, now),
    }


def _calls(
    reading: Reading[Mapping[str, CallQueue]], host: str, now: datetime
) -> dict[str, object]:
    """The front door's counts for one host; single calls are never named because it does not report them."""
    queue = reading.value.get(host) if reading.value is not None else None
    stamp = _stamp(reading, now)
    if queue is None:
        if stamp["state"] != UNREAD:
            stamp = {"state": UNREAD, "read_at": None, "reason": "host not reported"}
        return {"single_calls": SINGLE_CALLS, **stamp}
    return {
        "slots": queue.slots,
        "in_flight": queue.in_flight,
        "free": max(queue.slots - queue.in_flight, 0),
        "queued": dict(queue.queued),
        "oldest_wait_s": queue.oldest_wait_s,
        "single_calls": SINGLE_CALLS,
        **stamp,
    }


def _run_fields(run: Run) -> dict[str, object]:
    return {
        "run_id": run.run_id,
        "ref": run.ref,
        "model": run.model,
        "host": run.host,
        "status": run.status,
        "started_at": _iso(run.started_at),
        "ended_at": _iso(run.ended_at),
    }


def _gpu_host(
    caps: HostCaps, inputs: Inputs, view: StateView | None, now: datetime
) -> dict[str, object]:
    """One host of the GPU band: the card, the loaded models, the model jobs running there, the call counts."""
    reading = inputs.models.get(caps.name)
    models = reading.value if reading and reading.value else HostModels({}, {})
    runs = [run for run in (view or EMPTY).running if run.host == caps.name and run.model]
    held = dict.fromkeys([*models.loaded, *(run.model for run in runs)])
    known = reading is not None and reading.value is not None
    return {
        "host": caps.name,
        "capacity": {"vram_gib": _gib(caps.vram_bytes), "max_models": caps.max_models},
        "ask": {"vram_gib": _gib(_ask_sum(models, held)) if known and view else None},
        "real": {
            "vram_gib": _gib(sum(models.loaded.values())) if known else None,
            **_stamp(reading, now),
        },
        "machine": _machine(inputs, caps.name, now),
        "calls": _calls(inputs.calls, caps.name, now),
        "models": [
            {
                "name": name,
                "estimate_gib": _gib(models.estimates.get(name)),
                "ask_gib": _gib(models.asks.get(name)),
                "real_gib": _gib(size),
            }
            for name, size in models.loaded.items()
        ],
        "running": [
            {
                **_run_fields(run),
                "ask": {
                    "vram_gib": _gib(models.asks.get(run.model)),
                    "estimate_gib": _gib(models.estimates.get(run.model)),
                },
                "real": {"vram_gib": _gib(models.loaded.get(run.model))},
            }
            for run in runs
        ],
    }


def _ask_sum(models: HostModels, held: Iterable[str]) -> int | None:
    total = _total(models.asks.get(name) for name in held)
    return None if total is None else int(total)


def _job_real(reading: Reading[GroupUsage] | None, now: datetime) -> dict[str, object]:
    """One job's own use from its own scope, or `not measured separately` when that scope was not read."""
    use = reading.value if reading else None
    stamp = _stamp(reading, now)
    if use is None:
        stamp["reason"] = (reading.reason if reading else "") or NOT_SEPARATE
    return {
        "cpus": _cpus(use.cpus) if use else None,
        "cpus_note": _cpus_note(use),
        "mem_gib": _gib(use.mem_bytes) if use else None,
        **stamp,
    }


def _cpu_host(
    caps: HostCaps, inputs: Inputs, view: StateView | None, now: datetime
) -> dict[str, object]:
    """One host of the CPU band: the share for jobs, the CPU jobs running there with each one's own use; an unread job list makes the sums unknown, not 0."""
    known = view or EMPTY
    needs = {job.ref: job for job in known.jobs if not job.model}
    runs = [run for run in known.running if run.host == caps.name and not run.model]
    jobs = [needs.get(run.ref, NO_JOB) for run in runs]
    used = [inputs.job_usage.get(run.run_id) for run in runs]
    asked = [NO_JOB] if view is None else jobs
    uses = [NO_USE] if view is None else [_use(reading) for reading in used]
    return {
        "host": caps.name,
        "capacity": {"cpus": caps.job_cpus, "mem_gib": _gib(caps.job_mem_bytes)},
        **_cpu_sums(asked, uses),
        "machine": _machine(inputs, caps.name, now),
        "running": [
            {
                **_run_fields(run),
                "ask": {"cpus": job.cpus, "mem_gib": _gib(job.mem_bytes)},
                "real": _job_real(reading, now),
            }
            for run, job, reading in zip(runs, jobs, used, strict=True)
        ],
    }


def _cpu_sums(asked: list[Job], uses: list[GroupUsage]) -> dict[str, object]:
    """What the jobs ask together and use together; either sum is unknown when one part is."""
    return {
        "ask": {
            "cpus": _total(job.cpus for job in asked),
            "mem_gib": _gib_sum(job.mem_bytes for job in asked),
        },
        "real": {
            "cpus": _cpus(_total(use.cpus for use in uses)),
            "mem_gib": _gib_sum(use.mem_bytes for use in uses),
        },
    }


def _use(reading: Reading[GroupUsage] | None) -> GroupUsage:
    return (reading.value if reading else None) or NO_USE


def _gib_sum(values: Iterable[int | None]) -> float | None:
    total = _total(values)
    return None if total is None else _gib(int(total))


def _waiting(view: StateView, cpu: bool) -> list[Job]:
    """The ready jobs of one kind, waiting longest first; the dispatcher may start them in another order."""
    ready = [
        job
        for job in view.jobs
        if job.status == "pending" and job.ready_since is not None and (not job.model) == cpu
    ]
    return sorted(ready, key=lambda job: (job.ready_since, job.ref, job.model))


def _other(view: StateView, cpu: bool) -> list[dict[str, object]]:
    """The listed jobs of one kind that neither run nor wait ready, with the status that says why."""
    return [
        {"ref": job.ref, "model": job.model, "status": job.status}
        for job in view.jobs
        if (not job.model) == cpu
        and job.status != "running"
        and not (job.status == "pending" and job.ready_since is not None)
    ]


def _gpu_band(inputs: Inputs, view: StateView | None, now: datetime) -> dict[str, object]:
    asks = {
        name: reading.value.asks
        for name, reading in inputs.models.items()
        if reading.value is not None
    }
    return {
        "id": GPU,
        "title": BAND_TITLES[GPU],
        "hosts": [_gpu_host(caps, inputs, view, now) for caps in inputs.hosts],
        "waiting": [
            {
                "ref": job.ref,
                "model": job.model,
                "ready_since": _iso(job.ready_since),
                "ask": {
                    caps.name: {"vram_gib": _gib(asks.get(caps.name, {}).get(job.model))}
                    for caps in inputs.hosts
                },
            }
            for job in _waiting(view or EMPTY, cpu=False)
        ],
        "other": _other(view or EMPTY, cpu=False),
    }


def _cpu_band(inputs: Inputs, view: StateView | None, now: datetime) -> dict[str, object]:
    return {
        "id": CPU,
        "title": BAND_TITLES[CPU],
        "hosts": [_cpu_host(caps, inputs, view, now) for caps in inputs.hosts],
        "waiting": [
            {
                "ref": job.ref,
                "model": job.model,
                "ready_since": _iso(job.ready_since),
                "ask": {"cpus": job.cpus, "mem_gib": _gib(job.mem_bytes)},
            }
            for job in _waiting(view or EMPTY, cpu=True)
        ],
        "other": _other(view or EMPTY, cpu=True),
    }


def _outside_band(inputs: Inputs, now: datetime) -> dict[str, object]:
    return {
        "id": OUTSIDE,
        "title": BAND_TITLES[OUTSIDE],
        "hosts": [
            {
                "host": caps.name,
                "groups": [
                    {
                        "name": group.name,
                        "cpus": _cpus(group.usage.value.cpus) if group.usage.value else None,
                        "cpus_note": _cpus_note(group.usage.value),
                        "mem_gib": _gib(group.usage.value.mem_bytes) if group.usage.value else None,
                        "active": group.usage.value.active if group.usage.value else None,
                        **_stamp(group.usage, now),
                    }
                    for group in inputs.groups
                    if group.host == caps.name
                ],
            }
            for caps in inputs.hosts
        ],
    }


def _sources(inputs: Inputs, now: datetime) -> list[dict[str, object]]:
    """Every source's freshness by name, so the page can say which one is stale or unread."""
    rows: list[dict[str, object]] = [
        {"name": "state", **_stamp(inputs.state, now)},
        {"name": "calls", **_stamp(inputs.calls, now)},
    ]
    for caps in inputs.hosts:
        rows.append({"name": f"models:{caps.name}", **_stamp(inputs.models.get(caps.name), now)})
        rows.append({"name": f"usage:{caps.name}", **_stamp(inputs.usage.get(caps.name), now)})
    return rows


def _dispatcher(state: Reading[StateView]) -> dict[str, object]:
    """Whether the dispatcher showed life within DISPATCHER_SILENT_AFTER before the read; not known when the job list was not read."""
    view = state.value
    if view is None or state.read_at is None:
        return {"up": None, "heartbeat": None, "idle": ""}
    beat = view.beat
    up = beat is not None and state.read_at - beat <= DISPATCHER_SILENT_AFTER
    return {"up": up, "heartbeat": _iso(beat), "idle": view.idle}


def build_snapshot(inputs: Inputs, now: datetime) -> Snapshot:
    """The one JSON-ready document the page draws; it holds names and numbers only."""
    view = inputs.state.value
    return {
        "v": SNAPSHOT_VERSION,
        "at": _iso(now),
        "sample": inputs.sample,
        "hosts": [caps.name for caps in inputs.hosts],
        "dispatcher": _dispatcher(inputs.state),
        "bands": [
            _gpu_band(inputs, view, now),
            _cpu_band(inputs, view, now),
            _outside_band(inputs, now),
        ],
        "sources": _sources(inputs, now),
        "recent": [_run_fields(run) for run in (view or EMPTY).recent],
    }
