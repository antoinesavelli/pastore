"""The arithmetic of a machine's use, shared by the two machines' readers: CPUs busy between two readings, and the graphics cards' figures in nvidia-smi's lines.

Depends on: stdlib only; pure code, no I/O and no clock.
"""

import re
from collections.abc import Iterable, Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta

RATE_SPAN = timedelta(seconds=60)  # further apart, an old average would read as the use now
MIB = 1024**2
TICK_FIELDS = 8  # user nice system idle iowait irq softirq steal; guest time is already in user
NUMBER = re.compile(r"[0-9]{1,12}(?:\.[0-9]{1,6})?")
CARD_FIELDS = 5  # memory used and total (MiB), load (%), temperature (C), power (W)


@dataclass(frozen=True)
class Ticks:
    """A machine's CPU counters at one moment: the busy and all ticks since it started, and how many CPUs it has."""

    at: datetime
    busy: int
    total: int
    cpus: int


def ticks_of(fields: Sequence[int], cpus: int, at: datetime) -> Ticks:
    """The counters from the first TICK_FIELDS of /proc/stat's `cpu` line; idle and I/O wait are not busy."""
    return Ticks(at, sum(fields) - fields[3] - fields[4], sum(fields), cpus)


def busy_cpus(last: Ticks | None, now: Ticks) -> float | None:
    """The busy share of the ticks between two readings at most RATE_SPAN apart, times the CPUs; else None."""
    if last is None or now.total <= last.total or not timedelta(0) < now.at - last.at <= RATE_SPAN:
        return None
    share = (now.busy - last.busy) / (now.total - last.total)
    return min(max(share, 0.0), 1.0) * now.cpus  # the kernel's I/O wait counter can step back


Cards = tuple[int | None, int | None, float | None, float | None, float | None]
NO_CARDS: Cards = (None, None, None, None, None)


def cards_of(lines: Iterable[str]) -> Cards:
    """All cards' used and total bytes, highest load and temperature, and summed watts; a figure one card lacks is None."""
    rows = [[cell.strip() for cell in line.split(",")] for line in lines]
    if not rows or any(len(row) != CARD_FIELDS for row in rows):
        return NO_CARDS
    used, total, load, temp, watts = (
        [float(cell) for cell in cells] if all(map(NUMBER.fullmatch, cells)) else None
        for cells in zip(*rows, strict=True)
    )
    both = used is not None and total is not None
    return (
        int(sum(used) * MIB) if both and used else None,
        int(sum(total) * MIB) if both and total else None,
        max(load) if load else None,
        max(temp) if temp else None,
        sum(watts) if watts else None,
    )
