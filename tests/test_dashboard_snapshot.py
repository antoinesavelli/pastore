"""Snapshot tests: the fixture and its variants, staleness per source, the call counts that name no call, asks against a job's own reading only.

Depends on: pastore.dashboard.snapshot, pastore.dashboard.shapes, tests.dashboard_fixtures; plain values, no fakes.
"""

import dataclasses
import json
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from typing import Any

from pastore.dashboard import shapes
from pastore.dashboard.shapes import (
    CURRENT,
    GIB,
    NEEDS_SECOND,
    NOT_MEASURED,
    NOT_SEPARATE,
    SINGLE_CALLS,
    STALE,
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
    StateView,
)
from pastore.dashboard.snapshot import build_snapshot
from tests import dashboard_fixtures as fixtures

NOW = datetime(2026, 1, 15, 12, 0, tzinfo=UTC)
WS, EX = "workstation", "executor"
HOSTS = (HostCaps(WS, 24 * GIB, 1, 4, 8 * GIB), HostCaps(EX, 8 * GIB, 2))


def ago(seconds: float) -> datetime:
    return NOW - timedelta(seconds=seconds)


def inputs(**changes: Any) -> Inputs:
    base = Inputs(HOSTS, Reading(StateView((), ()), ago(1)), Reading({}, ago(1)))
    return replace(base, **changes)


def band(snapshot: dict[str, Any], band_id: str) -> dict[str, Any]:
    return next(b for b in snapshot["bands"] if b["id"] == band_id)


def host(snapshot: dict[str, Any], band_id: str, name: str) -> dict[str, Any]:
    return next(h for h in band(snapshot, band_id)["hosts"] if h["host"] == name)


def test_the_fixture_gives_its_recorded_snapshot_and_is_plain_json() -> None:
    given, now, expected = fixtures.load()
    snapshot = build_snapshot(given, now)
    assert snapshot == expected
    assert json.loads(json.dumps(snapshot)) == expected


def test_the_fixture_variants_differ_from_it_only_where_they_say() -> None:
    given, now, expected = fixtures.load()
    states = {row["name"]: row["state"] for row in expected["sources"]}
    stale_given, _ = fixtures.stale()
    unread_given, _ = fixtures.unread()
    stale_states = {r["name"]: r["state"] for r in build_snapshot(stale_given, now)["sources"]}
    unread_states = {r["name"]: r["state"] for r in build_snapshot(unread_given, now)["sources"]}
    assert stale_states == {**states, fixtures.STALE_SOURCE: STALE}
    assert unread_states == {**states, "calls": UNREAD}
    assert given != stale_given and given != unread_given


def test_a_source_silent_for_31_s_is_stale_with_its_time_and_the_others_stay_current() -> None:
    usage = HostUsage(2.0, 32, 4 * GIB, 60 * GIB)
    snapshot = build_snapshot(
        inputs(
            models={WS: Reading(HostModels({}, {}), ago(31))},
            usage={WS: Reading(usage, ago(30))},
        ),
        NOW,
    )
    sources = {row["name"]: row for row in snapshot["sources"]}
    assert sources["models:workstation"] == {
        "name": "models:workstation",
        "state": STALE,
        "read_at": ago(31).isoformat(),
        "reason": "",
    }
    assert sources["usage:workstation"]["state"] == CURRENT
    assert sources["state"]["state"] == CURRENT
    assert host(snapshot, "gpu", WS)["real"]["state"] == STALE


def test_a_host_never_read_is_unread_as_not_measured() -> None:
    snapshot = build_snapshot(inputs(), NOW)
    machine = host(snapshot, "cpu", EX)["machine"]
    assert (machine["state"], machine["reason"], machine["cpus"]) == (UNREAD, NOT_MEASURED, None)
    assert host(snapshot, "gpu", EX)["ask"] == {"vram_gib": None}


def test_model_calls_are_counts_and_no_single_call_is_named() -> None:
    queue = CallQueue(2, 1, {"coding": 3, "batch": 0}, 7.5)
    calls = host(build_snapshot(inputs(calls=Reading({WS: queue}, ago(2))), NOW), "gpu", WS)[
        "calls"
    ]
    assert calls == {
        "slots": 2,
        "in_flight": 1,
        "free": 1,
        "queued": {"coding": 3, "batch": 0},
        "oldest_wait_s": 7.5,
        "single_calls": SINGLE_CALLS,
        "state": CURRENT,
        "read_at": ago(2).isoformat(),
        "reason": "",
    }


def test_unread_call_counts_keep_the_reason_and_show_no_numbers() -> None:
    refused = Reading[dict[str, CallQueue]](reason="connection refused")
    snapshot = build_snapshot(inputs(calls=refused), NOW)
    assert host(snapshot, "gpu", WS)["calls"] == {
        "single_calls": SINGLE_CALLS,
        "state": UNREAD,
        "read_at": None,
        "reason": "connection refused",
    }
    missing = build_snapshot(inputs(calls=Reading({WS: CallQueue(1, 0, {})}, ago(1))), NOW)
    assert host(missing, "gpu", EX)["calls"]["reason"] == "host not reported"


def test_a_host_ask_is_unknown_when_one_held_model_ask_is_unknown() -> None:
    run = Run("r1", "demo/bench", "b:1", WS, "running", ago(60))
    models = HostModels({"a:1": 10 * GIB}, {"a:1": 11 * GIB, "b:1": None})
    snapshot = build_snapshot(
        inputs(
            state=Reading(StateView((), (run,)), ago(1)),
            models={WS: Reading(models, ago(1))},
        ),
        NOW,
    )
    gpu = host(snapshot, "gpu", WS)
    assert gpu["ask"] == {"vram_gib": None}
    assert gpu["real"]["vram_gib"] == 10.0
    assert gpu["running"][0]["ask"] == {"vram_gib": None}
    assert gpu["running"][0]["real"] == {"vram_gib": None}


def test_a_job_is_compared_with_its_own_scope_never_with_the_machine() -> None:
    job = Job("demo/tests", "", "running", ago(90), 2, 2 * GIB)
    runs = (
        Run("r1", "demo/tests", "", WS, "running", ago(60)),
        Run("r2", "demo/tests", "", WS, "running", ago(30)),
    )
    snapshot = build_snapshot(
        inputs(
            state=Reading(StateView((job,), runs), ago(1)),
            usage={WS: Reading(HostUsage(20.0, 32, 40 * GIB, 60 * GIB), ago(1))},
            job_usage={"r1": Reading(GroupUsage(0.5, GIB), ago(1))},
        ),
        NOW,
    )
    cpu = host(snapshot, "cpu", WS)
    first, second = cpu["running"]
    assert first["real"]["cpus"] == 0.5 and first["real"]["mem_gib"] == 1.0
    assert (second["real"]["cpus"], second["real"]["state"], second["real"]["reason"]) == (
        None,
        UNREAD,
        NOT_SEPARATE,
    )
    assert cpu["ask"] == {"cpus": 4, "mem_gib": 4.0}
    assert cpu["real"] == {"cpus": None, "mem_gib": None}
    assert cpu["machine"]["cpus"] == 20.0


def test_ready_jobs_wait_longest_first_and_the_rest_show_their_status() -> None:
    jobs = (
        Job("b/tests", "", "pending", ago(10), 1, GIB),
        Job("a/tests", "", "pending", ago(50), 1, GIB),
        Job("c/tests", "", "pending", None, 1, GIB),
        Job("d/tests", "", "failed", None, 1, GIB),
        Job("demo/bench", "m:1", "pending", ago(5)),
    )
    snapshot = build_snapshot(inputs(state=Reading(StateView(jobs, ()), ago(1))), NOW)
    cpu, gpu = band(snapshot, "cpu"), band(snapshot, "gpu")
    assert [job["ref"] for job in cpu["waiting"]] == ["a/tests", "b/tests"]
    assert cpu["other"] == [
        {"ref": "c/tests", "model": "", "status": "pending"},
        {"ref": "d/tests", "model": "", "status": "failed"},
    ]
    assert [job["ref"] for job in gpu["waiting"]] == ["demo/bench"]
    assert gpu["waiting"][0]["ask"] == {WS: {"vram_gib": None}, EX: {"vram_gib": None}}


def test_a_first_reading_has_no_cpu_figure_and_says_it_needs_a_second() -> None:
    first = HostUsage(None, 32, 4 * GIB, 60 * GIB)
    snapshot = build_snapshot(inputs(usage={WS: Reading(first, ago(1))}), NOW)
    machine = host(snapshot, "cpu", WS)["machine"]
    assert (machine["cpus"], machine["cpus_note"], machine["mem_used_gib"]) == (
        None,
        NEEDS_SECOND,
        4.0,
    )
    assert host(snapshot, "cpu", EX)["machine"]["cpus_note"] == ""


def test_unread_state_shows_no_job_and_says_so_in_the_sources() -> None:
    lost = Reading[StateView](reason="state.db: unable to open")
    snapshot = build_snapshot(inputs(state=lost), NOW)
    assert band(snapshot, "cpu")["waiting"] == [] and snapshot["recent"] == []
    assert snapshot["sources"][0] == {
        "name": "state",
        "state": UNREAD,
        "read_at": None,
        "reason": "state.db: unable to open",
    }


def test_invariant_the_snapshot_inputs_hold_names_and_numbers_only() -> None:
    forbidden = {"argv", "env", "cwd", "cmdline", "command", "path", "root", "evidence"}
    fields = {
        f.name
        for cls in vars(shapes).values()
        if dataclasses.is_dataclass(cls) and isinstance(cls, type)
        for f in dataclasses.fields(cls)
    }
    assert fields and not fields & forbidden
