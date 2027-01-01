"""The warning rules (R47): each kind and its limit, unknown is never over, one warning for a lost second machine, what makes a warning new, and names and numbers only.

Depends on: pastore.dashboard.rules, snapshot and shapes, tests.dashboard_fixtures; plain values, no fakes.
"""

import json
from dataclasses import asdict, replace
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest

from pastore.dashboard.rules import Alert, log_line, warnings
from pastore.dashboard.shapes import (
    CONNECTING,
    GIB,
    CallQueue,
    Group,
    GroupUsage,
    HostCaps,
    HostModels,
    HostUsage,
    Inputs,
    Job,
    Limits,
    Reading,
    Run,
    StateView,
)
from pastore.dashboard.snapshot import build_snapshot
from tests import dashboard_fixtures as fixtures

NOW = datetime(2026, 1, 15, 12, 0, tzinfo=UTC)
WS, EX = "workstation", "executor"
LIMITS = Limits(waiting_minutes=60, over_ask_percent=10)


def ago(seconds: float) -> datetime:
    return NOW - timedelta(seconds=seconds)


def view(*jobs: Job, running: tuple[Run, ...] = (), beat: float | None = 1) -> Reading[StateView]:
    return Reading(StateView(jobs, running, (), None if beat is None else ago(beat)), ago(0))


def models(loaded: float, ask: float | None, estimate: float | None) -> Reading[HostModels]:
    def size(gib: float | None) -> int | None:
        return None if gib is None else int(gib * GIB)

    return Reading(
        HostModels({"m:1": int(loaded * GIB)}, {"m:1": size(ask)}, {"m:1": size(estimate)}), ago(0)
    )


def fine(**changes: Any) -> Inputs:
    """Two machines with nothing wrong; the second one's use is not configured."""
    nothing = Reading(HostModels({}, {}), ago(0))
    base = Inputs(
        hosts=(HostCaps(WS, 24 * GIB, 1, 4, 8 * GIB), HostCaps(EX, 8 * GIB, 2)),
        state=view(),
        calls=Reading({WS: CallQueue(1, 0, {})}, ago(0)),
        models={WS: nothing, EX: nothing},
        usage={WS: Reading(HostUsage(1.0, 32, GIB, 60 * GIB), ago(0))},
    )
    return replace(base, **changes)


def found(active: tuple[Alert, ...] = (), limits: Limits = LIMITS, **changes: Any) -> list[Alert]:
    return list(warnings(build_snapshot(fine(**changes), NOW), limits, active))


def test_nothing_wrong_gives_no_warning_and_a_use_nobody_asked_for_is_not_wrong() -> None:
    assert found() == []
    waiting = {WS: fine().usage[WS], EX: Reading[HostUsage](reason=CONNECTING)}
    assert found(usage=waiting) == []


def test_a_silent_and_an_unread_source_are_named() -> None:
    changes: dict[str, Any] = {
        "calls": Reading(reason="connection refused"),
        "usage": {WS: replace(fine().usage[WS], read_at=ago(31))},
    }
    assert found(**changes) == [
        Alert("source-unread", "calls"),
        Alert("source-stale", f"usage:{WS}"),
    ]


def test_a_second_machine_of_which_nothing_is_current_is_one_warning() -> None:
    down = Reading[HostModels](reason="executor-down")
    good = fine()
    assert found(models={WS: good.models[WS], EX: down}) == [Alert("host-unreachable", host=EX)]
    old = {WS: good.usage[WS], EX: Reading(HostUsage(1.0, 4, 1, 2), ago(40))}
    assert found(models={WS: good.models[WS], EX: down}, usage=old) == [
        Alert("host-unreachable", host=EX)
    ]
    assert found(usage=old) == [Alert("source-stale", f"usage:{EX}")], "its model server answers"


def test_a_machine_still_being_connected_to_is_not_called_unreachable() -> None:
    """Its model server alone is down: that source is named, now and once the connection is up."""
    down = Reading[HostModels](reason="executor-down")
    good = fine()
    given = {WS: good.models[WS], EX: down}
    connecting = {WS: good.usage[WS], EX: Reading[HostUsage](reason=CONNECTING)}
    assert found(models=given, usage=connecting) == [Alert("source-unread", f"models:{EX}")]
    up = {WS: good.usage[WS], EX: Reading(HostUsage(1.0, 4, 1, 2), ago(0))}
    assert found(models=given, usage=up) == [Alert("source-unread", f"models:{EX}")]


def test_the_workstation_is_never_called_unreachable() -> None:
    gone = Reading[HostModels](reason="refused")
    alerts = found(models={WS: gone, EX: fine().models[EX]}, usage={})
    assert alerts == [Alert("source-unread", f"models:{WS}")]


def test_an_outside_group_that_cannot_be_read_or_went_old_is_named() -> None:
    def group(name: str, reading: Reading[GroupUsage]) -> Group:
        return Group(name, WS, reading)

    groups = (
        group("denied", Reading(reason="permission denied")),
        group("old", Reading(GroupUsage(1.0, GIB), ago(31))),
        group("fine", Reading(GroupUsage(1.0, GIB), ago(0))),
        group("not running", Reading(GroupUsage(None, None, active=False), ago(0))),
        group("never asked", Reading()),
    )
    assert found(groups=groups) == [
        Alert("group-unread", "denied", host=WS),
        Alert("group-stale", "old", host=WS),
    ]


def test_an_old_reading_gives_its_own_warning_and_no_figure_as_if_read_now() -> None:
    """Never an old figure shown as current: a limit is judged only by what was read just now."""
    late = Job("demo/bench", "m:1", "pending", ago(7200))
    old_list = replace(view(late), read_at=ago(3600))
    assert found(state=old_list) == [Alert("source-stale", "state")]
    assert [alert.kind for alert in found(state=view(late))] == ["job-waiting"]
    good = fine().models[EX]
    old_models = replace(models(18, 18, 16), read_at=ago(3600))
    assert found(models={WS: old_models, EX: good}) == [Alert("source-stale", f"models:{WS}")]
    run = Run("r1", "demo/tests", "", WS, "running", ago(60))
    job = Job("demo/tests", "", "running", ago(90), 2, 2 * GIB)
    old_use = {"r1": Reading(GroupUsage(9.0, 9 * GIB), ago(3600))}
    assert found(state=view(job, running=(run,)), job_usage=old_use) == []
    now_use = {"r1": replace(old_use["r1"], read_at=ago(0))}
    assert len(found(state=view(job, running=(run,)), job_usage=now_use)) == 2


@pytest.mark.parametrize(("beat", "count"), [(60, 0), (61, 1), (None, 1)])
def test_a_dispatcher_that_is_not_running_is_a_warning(beat: float | None, count: int) -> None:
    assert found(state=view(beat=beat)) == [Alert("scheduler-down")] * count


def test_a_dispatcher_whose_state_is_not_known_is_only_the_job_lists_warning() -> None:
    assert found(state=Reading(reason="not found")) == [Alert("source-unread", "state")]


def cpu_job(cpus: float | None, mem_gib: float | None, *active: Alert) -> list[Alert]:
    """One job that asked 2 CPUs and 2 GiB, beside a machine far over both."""
    run = Run("r1", "demo/tests", "", WS, "running", ago(60))
    use = GroupUsage(cpus, None if mem_gib is None else int(mem_gib * GIB))
    return found(
        active,
        state=view(Job("demo/tests", "", "running", ago(90), 2, 2 * GIB), running=(run,)),
        job_usage={"r1": Reading(use, ago(0))},
        usage={WS: Reading(HostUsage(30.0, 32, 59 * GIB, 60 * GIB), ago(0))},
    )


def test_a_job_over_its_own_ask_by_more_than_the_margin_is_a_warning_per_resource() -> None:
    assert cpu_job(2.2, 2.2) == [], "at the margin"
    over = Alert("job-over-ask", "demo/tests", "", WS, "r1", 2.21, 2, "CPUs")
    assert cpu_job(2.21, 1.0) == [over]
    assert cpu_job(2.21, 3.0) == [over, replace(over, value=3.0, limit=2.0, unit="GiB")]
    assert [alert.new for alert in cpu_job(2.21, 3.0, over)] == [False, True]


def test_an_unknown_use_or_ask_is_never_over_and_the_machines_total_is_not_used() -> None:
    assert cpu_job(None, None) == []
    run = Run("r1", "demo/gone", "", WS, "running", ago(60))
    use = {"r1": Reading(GroupUsage(9.0, 9 * GIB), ago(0))}
    assert found(state=view(running=(run,)), job_usage=use) == [], "its ask is not known"
    job = Job("demo/tests", "", "running", ago(90), 2, 2 * GIB)
    unread = view(job, running=(replace(run, ref="demo/tests"),))
    assert found(state=unread) == [], "its own scope was not read"


def test_a_model_is_compared_with_the_smaller_of_its_known_asks() -> None:
    """The counted ask of a loaded model is its loaded size, so the estimate is what it can be over."""
    good = fine().models[EX]
    over = Alert("model-over-ask", "m:1", "", WS, "", 18.0, 16.0, "GiB")
    assert found(models={WS: models(18, 18, 16), EX: good}) == [over]
    assert found(models={WS: models(18, 16, None), EX: good}) == [over]
    assert found(models={WS: models(18, 18, 17), EX: good}) == []
    assert found(models={WS: models(18, None, None), EX: good}) == []


def test_a_model_jobs_use_is_its_models_and_is_warned_of_once() -> None:
    run = Run("r1", "demo/bench", "m:1", WS, "running", ago(60))
    given = {WS: models(18, 18, 16), EX: fine().models[EX]}
    kinds = [alert.kind for alert in found(state=view(running=(run,)), models=given)]
    assert kinds == ["model-over-ask"]


def test_a_job_that_waits_longer_than_the_limit_is_a_warning() -> None:
    jobs = (
        Job("demo/tests", "", "pending", ago(3600), 1, GIB),
        Job("demo/bench", "m:1", "pending", ago(3661)),
        Job("demo/bench", "m:2", "running", ago(9999)),
    )
    late = Alert("job-waiting", "demo/bench", "m:1", value=61.0, limit=60.0, unit="minutes")
    assert found(state=view(*jobs)) == [late]
    assert found(state=view(*jobs), limits=Limits()) == []


def test_a_warning_is_new_once_even_as_its_figures_change_and_again_after_it_ended() -> None:
    def waiting(seconds: float, *active: Alert) -> list[Alert]:
        jobs = [Job("demo/bench", model, "pending", ago(seconds)) for model in ("a:1", "b:1")]
        return found(tuple(active), state=view(*jobs))

    first = waiting(4000)
    assert [alert.new for alert in first] == [True, True], "one per pair, not per task"
    later = waiting(5000, *first)
    assert [(alert.value, alert.new) for alert in later] == [(83.0, False)] * 2
    assert [alert.new for alert in waiting(5000, first[0])] == [False, True]
    assert waiting(10, *later) == []
    assert [alert.new for alert in waiting(4000)] == [True, True]


def test_the_recorded_fixture_carries_the_warnings_of_its_own_snapshot() -> None:
    given, now, _ = fixtures.load()
    snapshot = build_snapshot(given, now)
    seen = warnings(snapshot, Limits(), warnings(snapshot, Limits(), ()))
    assert [asdict(alert) for alert in seen] == fixtures.recorded_warnings()
    assert {alert.kind for alert in seen} == {"model-over-ask", "job-waiting"}


def test_a_warnings_log_line_is_one_line_of_names_and_numbers() -> None:
    hostile = Alert("model-over-ask", "a\nb\x1b[2J", host=WS, value=2.5, limit=2.0, unit="GiB")
    text = log_line(hostile)
    assert text.isprintable() and text.startswith("warning {")
    assert json.loads(text.removeprefix("warning ")) == {
        "kind": "model-over-ask",
        "name": "a\nb\x1b[2J",
        "host": WS,
        "value": 2.5,
        "limit": 2.0,
        "unit": "GiB",
    }
    assert log_line(Alert("scheduler-down")) == 'warning {"kind": "scheduler-down"}'


def test_invariant_a_warning_holds_no_reason_text_and_no_path() -> None:
    """The failure's own words stay in the snapshot's sources; a warning names the source only (R42)."""
    lost = Reading[StateView](reason="REASON-TEXT")
    texts = [log_line(alert) for alert in found(state=lost, calls=Reading(reason="REASON-TEXT"))]
    assert len(texts) == 2 and not [text for text in texts if "REASON-TEXT" in text]
