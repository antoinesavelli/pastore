"""R35 foreign-workload watch: log lines of watched units in this machine's journal against executor run spans, and the last moment the watched workload was in trouble; it reads and reports, the dispatcher acts (R37).

Depends on: pastore.runner (Runner), pastore.spec (WatchConfig, Signal) and stdlib; the journal is read on the workstation through an injected runner.
"""

import json
import re
from collections.abc import Callable, Collection, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import NamedTuple

from pastore.runner import Runner
from pastore.spec import Signal, ValueSignal, WatchConfig

AFTER_RUN = timedelta(minutes=10)
KEEP_AFTER_END = timedelta(minutes=30)
LOOKBACK = timedelta(minutes=15)
STATUS_WINDOW = timedelta(minutes=30)
CLEAN_FOR = timedelta(minutes=15)
MAX_DIGITS = 9

_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)


class JournalError(Exception):
    """The journal could not be read or did not have the shape journalctl promises."""


@dataclass(frozen=True)
class Line:
    """One journal line of a watched unit."""

    at: datetime
    unit: str
    message: str


@dataclass(frozen=True)
class Span:
    """A pastore run on the executor; `end` is None while it runs."""

    run_id: str
    ref: str
    start: datetime
    end: datetime | None


@dataclass(frozen=True)
class Disruption:
    """A disruption of the watched workload; `end` is None while it lasts."""

    signal: str
    start: datetime
    end: datetime | None


def stamp(at: datetime) -> str:
    """UTC to the second with a Z, the form the watch prints."""
    return at.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


@dataclass(frozen=True)
class Overlap:
    """A disruption that started while a run was on the executor, or within AFTER_RUN after it."""

    span: Span
    disruption: Disruption

    def key(self) -> str:
        """The dedupe key: the same overlap re-read on a later tick has the same key."""
        return f"{self.span.run_id} {self.disruption.signal} {stamp(self.disruption.start)}"

    def detail(self) -> str:
        """One line naming both time spans; only our own fields, never journal text."""
        s, d = self.span, self.disruption
        run_end = "running" if s.end is None else stamp(s.end)
        gone = "ongoing" if d.end is None else stamp(d.end)
        return (
            f"run={s.run_id} {s.ref} run={stamp(s.start)}..{run_end} "
            f"signal={d.signal} disruption={stamp(d.start)}..{gone}"
        )


@dataclass(frozen=True)
class Watch:
    """The watch result: "armed", "down", "no-signal" or "unreadable: <reason>", the overlaps found, the last moment of trouble in what was read or remembered (None when there was none), and the signals left bad; the dispatcher keeps the last two for the next read."""

    status: str
    overlaps: tuple[Overlap, ...]
    trouble: datetime | None = None
    bad: frozenset[str] = frozenset()

    def held_until(self, now: datetime) -> datetime | None:
        """Until when nothing may run on another host (R37): CLEAN_FOR after the last trouble; None once that is past, or with no trouble."""
        until = None if self.trouble is None else self.trouble + CLEAN_FOR
        return until if until is not None and now < until else None

    @property
    def unreadable(self) -> bool:
        """True when the signals could not be read, so nothing new may start on another host (R37)."""
        return self.status.startswith("unreadable")


JournalReader = Callable[[str, datetime], list[Line]]


def _parse_line(unit: str, raw: str) -> Line | None:
    try:
        obj = json.loads(raw)
    except (ValueError, RecursionError):
        raise JournalError("journalctl output is not JSON") from None
    if not isinstance(obj, dict):
        raise JournalError("journalctl line is not a JSON object")
    stamp = obj.get("__REALTIME_TIMESTAMP")
    if not isinstance(stamp, str) or not (stamp.isascii() and stamp.isdigit()):
        raise JournalError("journalctl line has no usable timestamp")
    message = obj.get("MESSAGE")
    if not isinstance(message, str):
        return None
    try:
        at = _EPOCH + timedelta(microseconds=int(stamp))
    except (OverflowError, ValueError):
        raise JournalError("journalctl timestamp out of range") from None
    return Line(at, unit, message)


def journal_reader(run: Runner) -> JournalReader:
    """A reader of `journalctl -u <unit>` (system units, read only) through `run`; it raises JournalError."""

    def read(unit: str, since: datetime) -> list[Line]:
        argv = [
            "journalctl",
            "-u",
            unit,
            f"--since=@{int(since.timestamp())}",
            "-o",
            "json",
            "--output-fields=MESSAGE",
            "--no-pager",
        ]
        proc = run(argv)
        if proc.returncode != 0:
            raise JournalError(f"journalctl exit {proc.returncode}")
        parsed = (_parse_line(unit, raw) for raw in proc.stdout.split("\n") if raw.strip())
        return sorted((line for line in parsed if line is not None), key=lambda line: line.at)

    return read


class _Sample(NamedTuple):
    at: datetime
    signal: str
    good: bool


def _judge(signal: Signal, message: str) -> bool | None:
    """Whether the message is a good sample of the signal, a bad one, or none; a number that is not digits is none."""
    if isinstance(signal, ValueSignal):
        hit = re.search(signal.value, message)
        digits = hit.group(1) if hit else None
        if not digits or not digits.isdecimal():
            return None
        digits = digits.lstrip("0") or "0"
        return len(digits) <= MAX_DIGITS and int(digits) <= signal.limit
    if re.search(signal.bad, message):
        return False
    return True if re.search(signal.good, message) else None


def _samples(config: WatchConfig, lines: Sequence[Line]) -> list[_Sample]:
    found: list[_Sample] = []
    for line in lines:
        for signal in config.signals:
            good = _judge(signal, line.message) if signal.unit == line.unit else None
            if good is not None:
                found.append(_Sample(line.at, signal.name, good))
    return sorted(found, key=lambda s: s.at)


def disruptions(config: WatchConfig, lines: Sequence[Line]) -> list[Disruption]:
    """Good-to-bad transitions per signal; a first bad sample counts only for a signal marked `first_bad`."""
    first_bad = {signal.name for signal in config.signals if signal.first_bad}
    previous: dict[str, bool] = {}
    open_at: dict[str, datetime] = {}
    found: list[Disruption] = []
    for at, signal, good in _samples(config, lines):
        before = previous.get(signal)
        if good and signal in open_at:
            found.append(Disruption(signal, open_at.pop(signal), at))
        elif not good and (before is True or (before is None and signal in first_bad)):
            open_at[signal] = at
        previous[signal] = good
    found += [Disruption(signal, at, None) for signal, at in open_at.items()]
    return sorted(found, key=lambda d: (d.start, d.signal))


def overlaps(spans: Sequence[Span], found: Sequence[Disruption]) -> list[Overlap]:
    """Each disruption that started during a span or within AFTER_RUN after it, per span."""
    hits = [
        Overlap(span, d)
        for span in spans
        for d in found
        if span.start <= d.start and (span.end is None or d.start <= span.end + AFTER_RUN)
    ]
    return sorted(hits, key=lambda o: (o.disruption.start, o.span.run_id, o.disruption.signal))


def last_trouble(
    config: WatchConfig, lines: Sequence[Line], now: datetime, bad: Collection[str] = ()
) -> tuple[datetime | None, frozenset[str]]:
    """The last moment the watched workload was in trouble (R37; None when it was not) and the signals left bad: `now` while the latest sample of a signal is bad, else the latest return to good."""
    # `bad` names the signals an earlier read left bad: one with no newer sample is still bad, however old its
    # line and whatever the status. The `status` signal counts when it turns bad only: its staying bad says the
    # workload is not running.
    moments = [d.start for d in disruptions(config, lines) if d.signal == config.status]
    names = {signal.name for signal in config.signals} - {config.status}
    state = dict.fromkeys(names & set(bad), False)
    for at, signal, good in _samples(config, lines):
        if signal in names:
            if good and state.get(signal) is False:
                moments.append(at)
            state[signal] = good
    left = frozenset(name for name, good in state.items() if not good)
    return (now if left else max(moments, default=None)), left


def read_since(now: datetime, spans: Sequence[Span]) -> datetime:
    """How far back to read: the status window, or LOOKBACK before the earliest span, whichever is earlier."""
    return min([now - STATUS_WINDOW, *(s.start - LOOKBACK for s in spans)])


def watch(
    config: WatchConfig,
    now: datetime,
    spans: Sequence[Span],
    read: JournalReader,
    bad: Collection[str] = (),
    trouble: datetime | None = None,
) -> Watch:
    """Read the watched units and report the status, any overlap with the spans and the trouble; it never acts. `bad` and `trouble` are what the last read left: the trouble is never earlier than the one remembered, and a signal left bad is dropped only by a newer good line of it, by leaving the watch, or by a read whose every status sample is bad (the workload is not running)."""
    since = read_since(now, spans)
    try:
        lines = [line for unit in config.units for line in read(unit, since)]
    except JournalError as exc:
        return Watch(f"unreadable: {exc}", ())
    recent = [
        s
        for s in _samples(config, lines)
        if s.signal == config.status and s.at >= now - STATUS_WINDOW
    ]
    status = "no-signal" if not recent else "armed" if recent[-1].good else "down"
    found = tuple(overlaps(spans, disruptions(config, lines)))
    stopped = bool(recent) and not any(s.good for s in recent)
    last, left = last_trouble(config, lines, now, () if stopped else bad)
    return Watch(status, found, max(filter(None, (trouble, last)), default=None), left)
