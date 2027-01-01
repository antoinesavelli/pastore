"""The fleet dispatcher: each tick heartbeats, honours stop and run-now requests, reads the watched workload (recording a disruption that overlaps an executor run, R35, and stopping and holding the runs on other hosts while it is in trouble, R37), watches every running job and places the ready ones, never a CPU job whose last run may still be on another host (R37); a tick is bounded at 60 s (D-050 (6)).

Depends on: policy (PolicyCache), manifest, state (State, rows, lock), checks (Host), hosts (read_host), placement (place, cpu_wait, job_hosts, nowhere), remote (ready), runner, run_end (Active, NoHandle, UNCONFIRMED, away, charge_crash, charge_failure, ended_itself, gone_by, host_lost, in_doubt, oom_killed, outage_reason, overdue, poll_run, sent_time_limit, settled), tick_bound, contract (Started), spec, workload_watch.
"""

import math
import os
import re
import signal
import sys
from collections.abc import Callable, Mapping, Sequence
from contextlib import closing
from dataclasses import dataclass, replace
from datetime import UTC, datetime, timedelta
from pathlib import Path
from subprocess import CompletedProcess
from types import FrameType

from pastore import remote, workload_watch
from pastore.checks import (
    MIN_AVAILABLE_BYTES,
    CheckError,
    Host,
    host_idle_reason,
    mem_available_bytes,
    stopped,
)
from pastore.contract import Started
from pastore.hosts import HostState, HttpJson, read_host
from pastore.manifest import ManifestError
from pastore.placement import (
    HostLoad,
    ModelFacts,
    cpu_wait,
    job_hosts,
    kv_bytes_per_slot,
    nowhere,
    place,
)
from pastore.policy import Policy, PolicyCache
from pastore.run_end import (
    UNCONFIRMED,
    Active,
    NoHandle,
    away,
    charge_crash,
    charge_failure,
    ended_itself,
    gone_by,
    host_lost,
    in_doubt,
    oom_killed,
    outage_reason,
    overdue,
    poll_run,
    sent_time_limit,
    settled,
)
from pastore.runner import (
    RunDir,
    forget_scope,
    fresh_run_dir,
    kill_scope,
    prune_run_dirs,
    stop_leftovers,
)
from pastore.spec import (
    BASE_ENV_KEYS,
    RUN_DIR_ENV,
    WORKSTATION,
    Needs,
    RunReader,
    TaskSpec,
    canonical_model,
    idle_reason,
)
from pastore.spec import Host as PolicyHost
from pastore.state import DispatcherLock, JobRow, RunRow, State, StatePaths, open_state
from pastore.tick_bound import (
    TICK_BOUND_S,
    WATCH_BOUND_S,
    CriticalSections,
    TickOverrun,
    bounded,
)

STARVED_AFTER = timedelta(hours=24)
TICK_S = 30.0
PRUNE_EVERY = timedelta(days=1)
# R37: how long another host gets no new CPU job after a run there ended `executor-down`.
HOST_OUT = timedelta(minutes=15)

RunIn = Callable[[Sequence[str], Path, Mapping[str, str]], CompletedProcess[str]]
LoadManifest = Callable[[Path, str], dict[str, TaskSpec]]
StartRun = Callable[[TaskSpec, RunDir, str, str, str, Mapping[str, str]], Started]
# R37: the task, its run folder and id, the ssh alias of the other host's job runner, the commit to send, the base env.
StartAway = Callable[[TaskSpec, RunDir, str, str, str, Mapping[str, str]], Started]
Unit = tuple[TaskSpec, str]
COMMIT = re.compile(r"[0-9a-f]{40,64}")


@dataclass(frozen=True)
class Deps:
    """Everything the dispatcher touches outside its own logic, injected."""

    paths: StatePaths
    load_manifest: LoadManifest
    host: Host
    run_in: RunIn
    start: StartRun
    start_away: StartAway
    base_env: Mapping[str, str]
    ollama_url: str
    http_json: HttpJson


@dataclass
class Room:
    """One host's room for CPU jobs in this tick: its share, the needs of the jobs running there, the memory available and the floor to leave."""

    host: PolicyHost
    running: list[Needs]
    available: int
    floor: int


def iso(now: datetime) -> str:
    """UTC ISO-8601 text, the timestamp form stored in state."""
    return now.astimezone(UTC).isoformat()


class Dispatcher(CriticalSections):
    """One dispatcher; `serve` holds the lock and owns the loop and the clock."""

    def __init__(self, deps: Deps, state: State, policy: PolicyCache) -> None:
        self.deps = deps
        self.state = state
        self.policy = policy
        self.active: dict[str, Active] = {}
        self.loaded_seen: dict[tuple[str, str], int] = {}
        self.draining = False
        self.terminated = False
        self._refused: set[tuple[str, str]] = set()
        self._pruned_at: datetime | None = None
        # R37: set by the watch each tick; while True nothing starts on a host other than the workstation.
        self._held = False
        self._troubled = False
        # The other hosts that answered a sweep since this dispatcher started and since a run there last ended in
        # doubt (none yet, so after a restart each must answer once), and what each one asked in this tick answered.
        self._swept: set[str] = set()
        self._asked: dict[str, int | None] = {}

    def recover(self, now: datetime) -> None:
        """Stop leftover scopes, return running rows to pending, charge only a second consecutive crash."""
        stop_leftovers(self.deps.host.run)
        crashed: set[tuple[str, str]] = set()
        with self.state.transaction():
            for run in self.state.runs_with_status("running"):
                crashed.add((run.ref, run.model))
                self.state.update_run(replace(run, status="crashed", ended_at=iso(now)))
                job = self.state.get_job(run.ref, run.model)
                if job is not None:
                    self._charge(now, charge_crash(job))
            for job in self.state.jobs_with_status("running"):
                if (job.ref, job.model) not in crashed:
                    self.state.upsert_job(replace(job, status="pending"))
            self.state.reset_crash_streaks(crashed)
            detail = ",".join(f"{ref} {model}" for ref, model in sorted(crashed))
            self.state.record_event(now, "recover", detail=detail)

    def tick(self, now: datetime) -> bool:
        """Run one decision step; False means the dispatcher should exit."""
        self._late = None
        self._asked = {}
        self.state.heartbeat(now)
        policy = self.policy.current()
        if not self._handle_stop_request(now, policy):
            return False
        self._watch_workload(now, policy)
        self._watch_all(now, policy)
        if self.draining:
            if not self.active:
                return False
        else:
            self._dispatch(now, policy)
        self._prune(now)
        return True

    def _watch_workload(self, now: datetime, policy: Policy) -> None:
        """R35, R37: read the watched units' lines in this machine's journal, record a new overlap with an executor run, and while the workload is in trouble stop the runs on every other host and hold those hosts; unreadable signals hold them too."""
        self._held = False
        if policy.watch is None:
            self.state.clear_workload_trouble()
            self.state.set_workload_watch("off")
            return
        spans = [
            workload_watch.Span(
                row.run_id,
                row.ref,
                datetime.fromisoformat(row.started_at),
                None if row.ended_at is None else datetime.fromisoformat(row.ended_at),
            )
            for row in self.state.executor_runs(now - workload_watch.KEEP_AFTER_END)
        ]
        # What the last read left is kept in state.db, so a restart does not forget it; with nothing kept (a first
        # start, a watch just added) nothing is known of the workload, which counts as a trouble seen now.
        kept = self.state.workload_trouble()
        trouble, bad = (now, frozenset()) if kept is None else kept
        reader = workload_watch.journal_reader(self.deps.host.run)
        try:
            with bounded(WATCH_BOUND_S):
                found = workload_watch.watch(policy.watch, now, spans, reader, bad, trouble)
        except TickOverrun:
            found = workload_watch.Watch(f"unreadable: over {WATCH_BOUND_S:g} s", ())
        # A read that failed says nothing, so it changes nothing of what is kept.
        if not found.unreadable:
            self.state.set_workload_trouble(found.trouble, found.bad)
        until = found.held_until(now)
        self._held = found.unreadable or until is not None
        held = "" if until is None else f", other hosts held until {workload_watch.stamp(until)}"
        self.state.set_workload_watch(found.status + held)
        for overlap in found.overlaps:
            if not self.state.has_event("workload-overlap", overlap.key()):
                self.state.record_event(
                    now,
                    "workload-overlap",
                    overlap.span.ref,
                    f"{overlap.key()} {overlap.detail()}",
                )
                print(f"<4>pastore: workload-overlap {overlap.detail()}", file=sys.stderr)
        if until is not None:
            self._stop_away(now, until, policy)
        self._troubled = until is not None

    def _stop_away(self, now: datetime, until: datetime, policy: Policy) -> None:
        """R37: the watched workload is in trouble, so every run still going on another host is stopped and its job returned to pending with no attempt counted; a run whose process had ended is left to its usual end."""
        with self._critical():
            going = [
                a for a in self.active.values() if a.host != WORKSTATION and a.handle.poll() is None
            ]
            for active in going:
                code = active.handle.stop(self.deps.host.run)
                self._stopped(active, now, code, "workload-hold")
            if going or not self._troubled:
                stopped = ",".join(a.run_id for a in going) or "none"
                text = f"workload-hold until {workload_watch.stamp(until)} stopped={stopped}"
                print(f"<4>pastore: {text}", file=sys.stderr)
        # A stop may not have got through, and a start sent before it may get through after it, so on every tick
        # of the trouble each other host with a share is asked to stop and delete what it holds.
        for host in job_hosts(policy.hosts):
            if host.name != WORKSTATION:
                self._sweep(host)

    def _sweep(self, host: PolicyHost) -> int | None:
        """R37: ask another host, once a tick and within WATCH_BOUND_S, to stop and delete every run it holds that pastore no longer has; the memory available there, or None when it did not answer."""
        if host.name not in self._asked:
            try:
                with bounded(WATCH_BOUND_S):
                    there = remote.ready(self.deps.host.run, host.job_ssh, self.active.keys())
            except TickOverrun:
                there = None
            self._asked[host.name] = there
            if there is not None:
                self._swept.add(host.name)
        return self._asked[host.name]

    def _left_there(self, now: datetime, policy: Policy, spec: TaskSpec) -> bool:
        """R37: whether the CPU job's last run may still be on another host, so that it must not start again: that run ended in doubt, the host has not answered a sweep since, and its time there is not certainly over."""
        last = self.state.last_run(spec.ref, "")
        if last is None or not in_doubt(last.host, last.status, last.detail):
            return False
        # The run's own time limit, as it was sent (the manifest may say another since); where the run's job file
        # does not say, only the host's answer frees the job.
        limit = sent_time_limit(self.deps.paths.runs_dir / last.run_id)
        if limit and now >= gone_by(datetime.fromisoformat(last.started_at), limit):
            return False
        host = policy.hosts.get(last.host)
        if last.host not in self._swept and host is not None and host.job_ssh:
            self._sweep(host)
        return last.host not in self._swept

    def _prune(self, now: datetime) -> None:
        """D-050 (7), D-052 (5): once a day, delete run folders over 30 days old except each pair's latest and every run awaiting review; stamped first, so a failure repeats daily."""
        if self._pruned_at is not None and now - self._pruned_at < PRUNE_EVERY:
            return
        self._pruned_at = now
        keep = self.state.latest_run_ids()
        keep |= {run.run_id for run in self.state.runs_with_status("awaiting-review")}
        gone = prune_run_dirs(self.deps.paths.runs_dir, keep, now)
        if gone:
            self.state.record_event(now, "runs-pruned", detail=f"{len(gone)} {gone[0]} {gone[-1]}")

    def _handle_stop_request(self, now: datetime, policy: Policy) -> bool:
        mode = "sigterm" if self.terminated else self.state.stop_requested()
        if mode is None:
            return True
        with self._critical():
            # Logged first: on shutdown, systemd may SIGKILL us while the jobs are being stopped.
            self.state.record_event(now, "dispatcher-stop", detail=mode)
            if mode != "graceful":
                self._stop_all(now, policy)
            self.draining = True
            self.state.clear_stop()
        return bool(self.active)

    def _stop_all(self, now: datetime, policy: Policy) -> None:
        """Stop the runs still going first; then a run that had already ended ok is ended as at any tick (reader, done; R36 for a CPU job), and any other end is `stopped`, uncharged."""
        ended = []
        for active in list(self.active.values()):
            code = active.handle.poll()
            if code is not None and code in active.spec.ok_exit:
                ended.append((active, code))
                continue
            # A non-ok end seen during a stop may be systemd stopping the scope beside us (logout, shutdown).
            self._stopped(
                active, now, code if code is not None else active.handle.stop(self.deps.host.run)
            )
        for active, code in ended:
            try:
                self._end(active, now, policy, code, False)
            except Exception as exc:  # noqa: BLE001 - a stop must finish; the error is recorded
                self._run_error(now, active, exc)
                self._stopped(active, now, code)
            self.active.pop(active.run_id, None)

    def _stopped(self, active: Active, now: datetime, code: int, detail: str = "") -> None:
        if away(active) and not settled(active):  # R37: nothing says the stop got through
            detail = f"{detail} {UNCONFIRMED}".strip()
        if active.spec.needs is not None:
            kill_scope(self.deps.host.run, active.run_id)
            forget_scope(self.deps.host.run, active.run_id)
        with self.state.transaction():
            self._end_run(active, now, "stopped", code, detail)
            self.state.upsert_job(replace(self._job(active.spec, active.model), status="pending"))
        del self.active[active.run_id]

    def _watch_all(self, now: datetime, policy: Policy) -> None:
        """Poll every run and end the ones that ended; an error ending one is recorded, and that run stays active to be retried next tick."""
        for run_id, active in list(self.active.items()):
            try:
                with self._critical():
                    outcome = poll_run(active, now, self.deps.host.run)
                    if outcome is None:
                        continue
                    self._end(active, now, policy, *outcome)
                    del self.active[run_id]
            except TickOverrun:
                raise
            except Exception as exc:  # noqa: BLE001 - one run's error must not stop the others
                self._run_error(now, active, exc)
                self.raise_late()  # an overrun deferred inside that run's end still ends the tick

    def _run_error(self, now: datetime, active: Active, exc: Exception) -> None:
        message = f"{active.run_id}: {type(exc).__name__}: {exc}"
        print(f"tick-error: {message}", file=sys.stderr)
        self.state.record_event(now, "tick-error", active.spec.ref, message)

    def _end(
        self, active: Active, now: datetime, policy: Policy, code: int, timed_out: bool
    ) -> None:
        """End one run whose process ended, by how it ended."""
        # R34 order (D-052 (3)): the OOM kill is read first, once; an outage is looked for only if there was none.
        failed = timed_out or code not in active.spec.ok_exit
        cpu = active.spec.needs is not None
        # R36: a CPU job's memory kill is read after an ok exit too, as a wrapper can outlive the killed worker.
        oom = (failed or cpu) and not timed_out and oom_killed(self.deps.host.run, active)
        # What the job left running would use the share now counted free, and could still write its result.
        if cpu:
            kill_scope(self.deps.host.run, active.run_id)
        lost = None
        # A CPU job uses neither the gateway nor the executor's Ollama, so no outage of those explains its end (R36);
        # one that ran on another host ends as lost when its carrier says the host, not the job, ended it (R37).
        if away(active):
            lost = host_lost(active, timed_out)
        elif failed and not oom and not cpu:
            lost = outage_reason(
                active, policy, self.deps.http_json, self.deps.ollama_url, self.deps.host.run
            )
        if lost is None:
            self._finish(active, now, code, timed_out, oom)
        else:
            self._release(active, now, code, lost)
        if cpu:
            forget_scope(self.deps.host.run, active.run_id)

    def _release(self, active: Active, now: datetime, code: int, reason: str) -> None:
        """D-052 (1): end a run an outage cut short as stopped; the first such end in a row charges nothing, a second charges an attempt as a second crash does."""
        with self.state.transaction():
            self._end_run(active, now, "stopped", code, reason)
            self._charge(now, charge_crash(self._job(active.spec, active.model)))

    def _charge(self, now: datetime, job: JobRow) -> None:
        """Store the job a non-ok end left; one that reached MAX_ATTEMPTS is `failed` and logs the event."""
        self.state.upsert_job(job)
        if job.status == "failed":
            detail = f"{job.model}: {job.attempts} attempts"
            self.state.record_event(now, "failed", job.ref, detail)

    def _finish(
        self, active: Active, now: datetime, code: int, timed_out: bool, oom: bool = False
    ) -> None:
        spec = active.spec
        job = replace(self._job(spec, active.model), crash_streak=0)
        if not timed_out and not oom and code in spec.ok_exit and ended_itself(active):
            self._read(active, now, job, code)
            return
        # R37: a carrier that ended with no word may have left its run on the other host.
        doubt = UNCONFIRMED if away(active) and not settled(active) else ""
        with self.state.transaction():
            self._end_run(
                active, now, "timeout" if timed_out else "failed", code, "oom" if oom else doubt
            )
            self._charge(now, charge_failure(job))

    def _read(self, active: Active, now: datetime, job: JobRow, code: int) -> None:
        spec = active.spec
        env = {**self._env(spec), RUN_DIR_ENV: str(active.run_dir.out)}
        if (
            spec.model_env
        ):  # D-060: the reader checks one (task, model) pair's run, so it needs the model
            env[spec.model_env] = active.model
        reader_rc = self.deps.run_in(spec.reader.argv, spec.cwd, env).returncode
        with self.state.transaction():
            self._read_end(active, now, job, code, reader_rc)

    def _read_end(
        self, active: Active, now: datetime, job: JobRow, code: int, reader_rc: int
    ) -> None:
        spec = active.spec
        if reader_rc != 0 or not isinstance(spec.reader, RunReader):
            status = "reader-failed" if reader_rc != 0 else "awaiting-review"
            self._end_run(active, now, status, code)
            self.state.upsert_job(replace(job, attempts=0, status="blocked"))
            detail = f"{active.model}: reader exit {reader_rc}" if reader_rc != 0 else active.run_id
            self.state.record_event(now, status, spec.ref, detail)
            return
        self._end_run(active, now, "done", code)
        self.state.upsert_job(
            replace(
                job,
                attempts=0,
                status="done" if spec.ready is None else "pending",
                ready_since=None,
                last_success_at=iso(now),
                starved_flagged=0,
            )
        )
        self.state.record_event(now, "done", spec.ref, active.run_id)

    def _end_run(
        self, active: Active, now: datetime, status: str, code: int | None, detail: str = ""
    ) -> None:
        run = self.state.get_run(active.run_id)
        if run is None:
            raise RuntimeError(f"run {active.run_id} has no state row")
        ended = replace(run, status=status, ended_at=iso(now), exit_code=code, detail=detail)
        self.state.update_run(ended)
        if active.spec.needs is not None and in_doubt(active.host, status, detail):
            # R37: the run may still be there, so only what that host answers from now on counts.
            self._swept.discard(active.host)
        text = f"{active.run_id} {status} {code}" + (f" {detail}" if detail else "")
        self.state.record_event(now, "run-end", active.spec.ref, text)

    def _env(self, spec: TaskSpec) -> dict[str, str]:
        base = {k: self.deps.base_env[k] for k in BASE_ENV_KEYS if k in self.deps.base_env}
        return {**base, **spec.env}

    def _dispatch(self, now: datetime, policy: Policy) -> None:
        units = self._not_running(self._listed(now, policy))
        forced = self._run_now(now, units)
        ready = [] if forced is None else [forced]
        ready += [u for u in units if u is not forced and self._is_ready(now, *u)]
        reason = self._gate(ready)
        placed = 0
        if reason is None:
            placed, reason = self._place_ready(now, policy, ready, forced)
        elif forced is not None:
            self._refuse_run_now(now, forced[0].ref, forced[1], reason)
        if placed or self.active:
            self.state.clear_idle_reason()
        else:
            self.state.set_idle_reason(now, reason)

    def _not_running(self, units: list[Unit]) -> list[Unit]:
        """Drop the pairs with a run in flight, so they are never ready-checked, run-now'd or started twice."""
        running = {(a.spec.ref, a.model) for a in self.active.values()}
        return [u for u in units if (u[0].ref, u[1]) not in running]

    def _run_now(self, now: datetime, units: list[Unit]) -> Unit | None:
        """The requested pair if it is listed and pending; the request stays until it is acted on, so an overrun cannot lose it."""
        key = self.state.run_now_requested()
        if key is None:
            return None
        match = [u for u in units if (u[0].ref, u[1]) == key and self._job(*u).status == "pending"]
        if not match:
            self._refuse_run_now(
                now, *key, "not listed, no contract pass, or not pending (use rerun first)"
            )
        return match[0] if match else None

    def _refuse_run_now(self, now: datetime, ref: str, model: str, reason: str) -> None:
        with self._critical():
            self.state.record_event(now, "refused", ref, f"{model}: run-now: {reason}")
            self.state.clear_run_now((ref, model))

    def _gate(self, ready: list[Unit]) -> str | None:
        """The idle reason that keeps every ready unit waiting, or None when placement may go on."""
        if stopped(self.deps.paths.stop_file):
            return idle_reason("stopped")
        return None if ready else idle_reason("no-ready-task")

    def _place_ready(
        self, now: datetime, policy: Policy, ready: list[Unit], forced: Unit | None
    ) -> tuple[int, str]:
        """Start the ready CPU jobs, then the model jobs, which alone wait on the GPU and Ollama checks (R36); the starts attempted and why a unit left waiting waits.

        CPU jobs go first whatever `run-now` asked for: placed after the model jobs they would wait on the
        host reads, which can overrun the tick.
        """
        cpu = [(unit, needs) for unit in ready if (needs := unit[0].needs) is not None]
        models = [unit for unit in ready if unit[0].needs is None]
        started, reason = self._place_cpu(now, policy, cpu, forced)
        placed, held = self._place_models(now, policy, models, forced)
        return placed + started, reason if held is None else held

    def _place_models(
        self, now: datetime, policy: Policy, models: list[Unit], forced: Unit | None
    ) -> tuple[int, str | None]:
        """Start each ready model job where it fits, once the GPU and Ollama checks pass; the starts attempted and why a unit left waiting waits (None with no model job ready)."""
        if not models:
            return 0, None
        held = host_idle_reason(self.deps.host, self.deps.ollama_url)
        if held is None:
            states = self._read_hosts(policy, models)
            held = _unplaced_reason(states)
            return self._place_all(now, self._loads(states), models, forced, held), held
        if forced is not None and forced[0].needs is None:
            self._refuse_run_now(now, forced[0].ref, forced[1], held)
        return 0, held

    def _place_cpu(
        self, now: datetime, policy: Policy, units: list[tuple[Unit, Needs]], forced: Unit | None
    ) -> tuple[int, str]:
        """Start each ready CPU job on the first host whose share for jobs it fits, another host before the workstation (R37); the starts attempted and why the last one left waiting waits."""
        if not units:
            return 0, idle_reason("no-fit")
        # R37: a job whose last run may still be on another host starts nowhere, or it could run twice at once.
        waiting, units = self._left_waiting(now, policy, units)
        rooms, reason = self._rooms(now, policy, [unit[0] for unit, _ in units])
        if waiting:
            reason = idle_reason("executor-down")
            if forced is not None and forced in waiting:
                self._refuse_run_now(now, forced[0].ref, forced[1], reason)
        attempted = 0
        for unit, needs in units:
            room, commit, wait = self._room_for(unit[0], needs, rooms)
            if room is None:
                reason = wait or reason
                if unit is forced:
                    self._refuse_run_now(now, unit[0].ref, unit[1], reason)
                continue
            attempted += 1
            way = (room.host.job_ssh, commit) if commit else None
            if self._start_placed(now, unit, room.host.name, forced, way):
                room.running.append(needs)
        return attempted, reason

    def _left_waiting(
        self, now: datetime, policy: Policy, units: list[tuple[Unit, Needs]]
    ) -> tuple[list[Unit], list[tuple[Unit, Needs]]]:
        """The ready CPU jobs whose last run may still be on another host, and the rest (R37)."""
        waiting = [unit for unit, _ in units if self._left_there(now, policy, unit[0])]
        return waiting, [(unit, needs) for unit, needs in units if unit not in waiting]

    def _hosts_out(self, now: datetime) -> set[str]:
        """The hosts a run ended `executor-down` on in the last HOST_OUT."""
        return {
            run.host
            for run in self.state.executor_runs(now - HOST_OUT)
            if run.ended_at is not None and idle_reason("executor-down") in run.detail.split()
        }

    def _workstation_memory(self) -> int:
        """The workstation's available memory in bytes, 0 when it cannot be read (so nothing fits)."""
        try:
            return mem_available_bytes(self.deps.host)
        except (CheckError, OSError):
            return 0

    def _running_needs(self, host: str) -> list[Needs]:
        """The needs of the CPU jobs now running on the host."""
        return [
            a.spec.needs
            for a in self.active.values()
            if a.spec.needs is not None and a.host == host
        ]

    def _rooms(
        self, now: datetime, policy: Policy, specs: list[TaskSpec]
    ) -> tuple[list[Room], str]:
        """The hosts that can take a CPU job in this tick, first choice first, and why a job with none of them waits."""
        # Another host is asked (one ssh call, R37) only when a ready job could go there and the watch does not
        # hold it; it is left out when it cannot be asked, still holds a run pastore no longer has, or a run there
        # ended `executor-down` in the last HOST_OUT.
        down = self._hosts_out(now)
        rooms, reason = [], idle_reason("no-fit")
        for host in job_hosts(policy.hosts):
            if host.name == WORKSTATION:
                available, floor = self._workstation_memory(), MIN_AVAILABLE_BYTES
            elif self._held or not any(_may_send(spec, host) for spec in specs):
                continue
            else:
                there = None if host.name in down else self._sweep(host)
                if there is None:
                    reason = idle_reason("executor-down")
                    continue
                available, floor = there, remote.MIN_AVAILABLE_BYTES
            rooms.append(Room(host, self._running_needs(host.name), available, floor))
        return rooms, reason

    def _room_for(
        self, spec: TaskSpec, needs: Needs, rooms: list[Room]
    ) -> tuple[Room | None, str, str | None]:
        """The first room the job may use and fits now, with the commit to send there ("" on the workstation); or no room, and why it waits on the last one it may use."""
        wait = None
        for room in rooms:
            commit = self._commit_for(spec, room.host)
            if commit is None:
                continue
            wait = cpu_wait(room.host, room.running, needs, room.available, room.floor)
            if wait is None:
                return room, commit, None
        return None, "", wait

    def _commit_for(self, spec: TaskSpec, host: PolicyHost) -> str | None:
        """None when a CPU job may not or cannot run on the host; else "" on the workstation, where it runs in its working folder, and on another host the commit whose files it gets: HEAD of its consumer's folder."""
        if spec.hosts and host.name not in spec.hosts:
            return None
        if host.name == WORKSTATION:
            return ""
        if not _may_send(spec, host):
            return None
        head = ["git", "-C", str(spec.root), "rev-parse", "--verify", "--quiet", "HEAD^{commit}"]
        answer = self.deps.host.run(head)
        commit = answer.stdout.strip()
        return commit if answer.returncode == 0 and COMMIT.fullmatch(commit) else None

    def _start_placed(
        self,
        now: datetime,
        unit: Unit,
        host: str,
        forced: Unit | None,
        way: tuple[str, str] | None = None,
    ) -> bool:
        """Start the unit on the host and drop its run-now request, in one critical section; whether it started."""
        with self._critical():
            started = self._start(now, *unit, host, way)
            if unit is forced:
                self.state.clear_run_now((unit[0].ref, unit[1]))
        return started

    def _read_hosts(self, policy: Policy, ready: list[Unit]) -> list[HostState]:
        """Every policy host's facts for the ready units' models and the held ones; `loaded_seen` keeps the size of a model loaded at the host's own context."""
        wanted = [model for _, model in ready]
        wanted += [a.model for a in self.active.values()]
        states = [read_host(host, self.deps.http_json, wanted) for host in policy.hosts.values()]
        for state in states:
            for model in state.at_context:
                self.loaded_seen[(state.host.name, model)] = state.loaded[model]
        return states

    def _loads(self, states: list[HostState]) -> list[HostLoad]:
        """The healthy hosts as placement sees them, one `held` entry per run active there."""
        return [
            HostLoad(
                state.host,
                {
                    model: ModelFacts(
                        size,
                        _kv_per_slot(state, model),
                        state.loaded.get(model, self.loaded_seen.get((state.host.name, model))),
                    )
                    for model, size in state.sizes.items()
                },
                state.resident,
                tuple(
                    canonical_model(a.model)
                    for a in self.active.values()
                    if a.host == state.host.name and a.spec.needs is None
                ),
            )
            for state in states
            if state.reason is None and not (self._held and state.host.name != WORKSTATION)
        ]

    def _place_all(
        self,
        now: datetime,
        loads: list[HostLoad],
        ready: list[Unit],
        forced: Unit | None,
        reason: str,
    ) -> int:
        """Start each ready unit where it fits, in order; the number of starts attempted."""
        attempted = 0
        for unit in ready:
            model = canonical_model(unit[1])
            host = place(model, loads)
            if host is None:
                if unit is forced:
                    self._refuse_run_now(now, unit[0].ref, unit[1], reason)
                continue
            attempted += 1
            if self._start_placed(now, unit, host, forced):
                _hold(loads, host, model)
        return attempted

    def _listed(self, now: datetime, policy: Policy) -> list[Unit]:
        units = []
        manifests: dict[str, dict[str, TaskSpec]] = {}
        for pair in policy.jobs:
            consumer, task_id = pair.task.split("/", 1)
            try:
                if consumer not in manifests:
                    path = policy.consumers[consumer]
                    manifests[consumer] = self.deps.load_manifest(path, consumer)
                spec = manifests[consumer][task_id]
            except (ManifestError, OSError, KeyError) as exc:
                self._refuse(now, pair.task, f"manifest: {exc}")
                continue
            problem = _listing_problem(policy, spec, pair.model)
            if problem is None and not self.state.has_contract_pass(pair.task, spec.fingerprint):
                problem = f"no contract pass for fingerprint {spec.fingerprint[:12]}"
            if problem is not None:
                self._refuse(now, pair.task, problem)
                continue
            units.append((spec, pair.model))
        return units

    def _refuse(self, now: datetime, ref: str, detail: str) -> None:
        if (ref, detail) not in self._refused:
            self.state.record_event(now, "refused", ref, detail)
            self._refused.add((ref, detail))

    def _job(self, spec: TaskSpec, model: str) -> JobRow:
        job = self.state.get_job(spec.ref, model)
        if job is None or job.fingerprint != spec.fingerprint:
            job = JobRow(spec.ref, model, spec.fingerprint, "pending")
            self.state.upsert_job(job)
        if spec.ready is not None and job.status == "done":
            job = replace(job, status="pending", ready_since=None)
            self.state.upsert_job(job)
        return job

    def _is_ready(self, now: datetime, spec: TaskSpec, model: str) -> bool:
        job = self._job(spec, model)
        if job.status != "pending":
            return False
        if job.ready_since is None:
            job = self._mark_ready(job, now) if spec.ready is None else self._check(job, now, spec)
        self._flag_starved(job, now)
        return job.ready_since is not None

    def _mark_ready(self, job: JobRow, now: datetime) -> JobRow:
        job = replace(job, ready_since=iso(now))
        self.state.upsert_job(job)
        return job

    def _check(self, job: JobRow, now: datetime, spec: TaskSpec) -> JobRow:
        if spec.ready is None:
            raise RuntimeError(f"{spec.ref} has no ready check")
        every = timedelta(seconds=spec.ready.every_s)
        if (
            job.last_check_at is not None
            and now - datetime.fromisoformat(job.last_check_at) < every
        ):
            return job
        try:
            rc = self.deps.run_in(spec.ready.check, spec.cwd, self._env(spec)).returncode
            problem = None if rc in (0, 1) else f"ready-check-exit:{rc}"
        except TickOverrun:
            raise
        except Exception as exc:  # noqa: BLE001 - one pair's check must not stop the others being placed
            rc, problem = 1, f"ready-check-error:{type(exc).__name__}: {exc}"
        job = replace(job, last_check_at=iso(now), ready_since=iso(now) if rc == 0 else None)
        if problem is not None:
            self._refuse(now, spec.ref, problem)
        self.state.upsert_job(job)
        return job

    def _flag_starved(self, job: JobRow, now: datetime) -> None:
        if job.ready_since is None or job.starved_flagged:
            return
        if now - datetime.fromisoformat(job.ready_since) > STARVED_AFTER:
            detail = f"{job.model}: ready since {job.ready_since}"
            self.state.record_event(now, "starved", job.ref, detail)
            self.state.upsert_job(replace(job, starved_flagged=1))

    def _start(
        self,
        now: datetime,
        spec: TaskSpec,
        model: str,
        host: str,
        way: tuple[str, str] | None = None,
    ) -> bool:
        """Record the run and start it: its own process in a scope here, or (`way`: ssh alias and commit) its carrier for a CPU job on another host (R37)."""
        with self._critical():
            run_id, run_dir = fresh_run_dir(self.deps.paths.runs_dir, now)
            run = RunRow(run_id, spec.ref, model, host, spec.fingerprint, "running", iso(now))
            self.state.insert_run(run)
            self.state.upsert_job(replace(self._job(spec, model), status="running"))
            self.state.record_event(now, "run-start", spec.ref, f"{run_id} {model} {host}")
            try:
                if way is not None:
                    handle = self.deps.start_away(spec, run_dir, run_id, *way, self.deps.base_env)
                else:
                    handle = self.deps.start(
                        spec, run_dir, run_id, self.deps.ollama_url, model, self.deps.base_env
                    )
            except Exception as exc:  # noqa: BLE001 - every start failure is the counted could-not-start end
                failed = Active(spec, model, host, run_id, run_dir, now, NoHandle())
                self._finish(failed, now, 127, False)
                detail = f"{model}: could not start: {exc}"
                self.state.record_event(now, "refused", spec.ref, detail)
                return False
            self.active[run_id] = Active(spec, model, host, run_id, run_dir, now, handle)
            return True


def _listing_problem(policy: Policy, spec: TaskSpec, model: str) -> str | None:
    """Why a pair cannot run as it is listed (its listing against its kind, R29, R36; a CPU job's needs against the share), or None."""
    if spec.needs is None:
        return None if model in spec.models else f"model {model!r} is not in the manifest's models"
    if model:
        return "a task with needs is listed without a model"
    where = nowhere(policy.hosts, spec.needs, spec.hosts)
    return None if where is None else f"its needs are over the share for jobs on {where}"


def _may_send(spec: TaskSpec, host: PolicyHost) -> bool:
    """Whether a CPU job may go to this other host at all: its `hosts` allow it, and its program is a relative path that stays inside its consumer's folder (a bare name or any other path is a program of the workstation, R5), so it travels with the commit."""
    program = os.path.normpath(os.path.join(os.path.relpath(spec.cwd, spec.root), spec.argv[0]))
    inside = "/" in spec.argv[0] and not os.path.isabs(program) and program.split("/")[0] != ".."
    return (not spec.hosts or host.name in spec.hosts) and inside


def _kv_per_slot(state: HostState, model: str) -> int | None:
    shape = state.kv.get(model)
    if shape is None:
        return None
    return kv_bytes_per_slot(shape.layers, shape.kv_heads, shape.head_dim, state.host.context)


def _unplaced_reason(states: list[HostState]) -> str:
    """Why a unit that fits nowhere waits: the first unreadable host's reason, else no-fit."""
    return next((s.reason for s in states if s.reason is not None), idle_reason("no-fit"))


def _hold(loads: list[HostLoad], host: str, model: str) -> None:
    """Count a run just started on `host` as held there, for the units placed after it this tick."""
    index = next(i for i, load in enumerate(loads) if load.host.name == host)
    loads[index] = replace(loads[index], held=(*loads[index].held, model))


def serve(
    deps: Deps,
    policy_path: Path,
    *,
    clock: Callable[[], datetime],
    sleep: Callable[[float], None],
    tick_s: float = TICK_S,
    tick_bound_s: float = TICK_BOUND_S,
) -> int:
    """Hold the lock, recover, and tick until a stop request, each tick bounded by a SIGALRM timer; the only loop in pastore."""
    with DispatcherLock(deps.paths.lock), closing(open_state(deps.paths)) as state:

        def log(message: str) -> None:
            print(message, file=sys.stderr)
            state.record_event(clock(), "policy-error", detail=message)

        dispatcher = Dispatcher(deps, state, PolicyCache(policy_path, log))
        dispatcher.policy.current()

        def on_sigterm(_signum: int, _frame: FrameType | None) -> None:
            dispatcher.terminated = True  # `_nap` wakes within 1 s; a handler must not touch sqlite

        def on_sigalrm(_signum: int, _frame: FrameType | None) -> None:
            dispatcher.overrun(tick_bound_s)

        previous = signal.signal(signal.SIGTERM, on_sigterm)
        previous_alarm = signal.signal(signal.SIGALRM, on_sigalrm)
        try:
            stale = [state.stop_requested(), state.run_now_requested()]
            state.clear_stop()
            state.clear_run_now()
            dispatcher.recover(clock())
            dropped = [r for r in stale if r is not None]
            detail = f"dropped stale {dropped}" if dropped else ""
            state.record_event(clock(), "dispatcher-start", detail=detail)
            while _guarded_tick(dispatcher, state, clock, tick_bound_s):
                _nap(dispatcher, sleep, tick_s, clock)
        finally:
            signal.signal(signal.SIGTERM, previous)
            signal.signal(signal.SIGALRM, previous_alarm)
    return 0


def _nap(
    dispatcher: Dispatcher,
    sleep: Callable[[float], None],
    tick_s: float,
    clock: Callable[[], datetime],
) -> None:
    """Sleep one tick in 1 s steps, so a SIGTERM is acted on before a shutdown's SIGKILL and a run past its time limit within about 1 s (D-067)."""
    if dispatcher.terminated:
        # A tick after SIGTERM failed (a clean one would have ended the loop): retry once a second, never spin.
        sleep(1.0)
        return
    for _ in range(math.ceil(tick_s)):
        if dispatcher.terminated:
            return
        sleep(1.0)
        if any(overdue(active, clock()) for active in dispatcher.active.values()):
            return


def _guarded_tick(
    dispatcher: Dispatcher, state: State, clock: Callable[[], datetime], tick_bound_s: float = 0.0
) -> bool:
    """One tick under a one-shot SIGALRM timer (0 arms none); an error or a TickOverrun is logged as a tick-error event and the loop goes on."""
    try:
        with bounded(tick_bound_s):
            return dispatcher.tick(clock())
    except Exception as exc:  # noqa: BLE001 - the night must not end on one bad tick; the error is recorded
        message = f"{type(exc).__name__}: {exc}"
        print(f"tick-error: {message}", file=sys.stderr)
        try:
            state.record_event(clock(), "tick-error", detail=message)
        except Exception as inner:  # noqa: BLE001 - state itself failing must still not kill the loop
            print(f"tick-error not recorded: {inner}", file=sys.stderr)
        return True
