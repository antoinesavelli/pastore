"""The arithmetic of a machine's use, shared by the two machines' readers: CPUs busy between two readings, and the graphics memory in nvidia-smi's lines.

Depends on: stdlib only; pure code, no I/O and no clock.
"""

import re
from collections.abc import Iterable, Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta

RATE_SPAN = timedelta(seconds=60)  # further apart, an old average would read as the use now
MIB = 1024**2
TICK_FIELDS = 8  # user nice system idle iowait irq softirq steal; guest time is already in user
CARD = re.compile(r"\s*([0-9]{1,12})\s*,\s*([0-9]{1,12})\s*")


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


def card_memory(lines: Iterable[str]) -> tuple[int | None, int | None]:
    """All cards' used and total bytes from `used, total` lines in MiB, or two None when a line says anything else."""
    rows = [CARD.fullmatch(line) for line in lines]
    found = [row for row in rows if row is not None]
    if not found or len(found) != len(rows):
        return None, None
    return sum(int(row[1]) for row in found) * MIB, sum(int(row[2]) for row in found) * MIB
