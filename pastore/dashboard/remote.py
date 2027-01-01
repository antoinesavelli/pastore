"""Reads the second machine's use over one ssh connection that lives only while someone looks at the page: a fixed script there prints numbers, one JSON line per 5 s.

Depends on: pastore.dashboard.shapes and .usage, pastore.spec (WORKSTATION), stdlib; the process, the clock, the waiting and the thread are fields of `LinkSeams`.
"""

import contextlib
import json
import os
import select
import subprocess
import threading
import time
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass, replace
from datetime import datetime, timedelta
from typing import Protocol

from pastore.dashboard.shapes import CONNECTING, Collect, HostUsage, Inputs, Reading
from pastore.dashboard.usage import TICK_FIELDS, Ticks, busy_cpus, card_memory, ticks_of
from pastore.spec import WORKSTATION

IDLE_AFTER = timedelta(seconds=120)
SILENT_AFTER = timedelta(seconds=20)  # four lines missed: a cut network ends no connection
STEADY_AFTER = timedelta(seconds=60)  # a connection that lasted this long was a working one
READ_S = 1.0
FIRST_WAIT_S = 1.0
MAX_WAIT_S = 60.0
STOP_WAIT_S = 2.0
MAX_LINE = 4096
MAX_COUNT = 2**53

# Ask for nothing; share no connection, so ending ours ends no other session's; carry nothing the alias forwards.
OPTIONS = (
    "-oBatchMode=yes",
    "-oControlMaster=no",
    "-oControlPath=none",
    "-oClearAllForwardings=yes",
    "-oForwardAgent=no",
    "-oForwardX11=no",
)

NOT_STARTED = "could not start ssh"
ENDED = "connection ended"
SILENT = "no answer"
UNEXPECTED = "unexpected answer"

# Shell built-ins, apart from renice, timeout, nvidia-smi and sleep. It writes nothing there, and takes no value from
# here. The card query is ended after 5 s: a hung one would keep the loop from ever seeing that the connection closed.
SCRIPT = """\
renice -n 19 -p $$ >/dev/null 2>&1
while :; do
  read -r load rest </proc/loadavg
  total= available= ticks= cpus=0
  while read -r key value rest; do
    case $key in
      MemTotal:) total=$value ;;
      MemAvailable:) available=$value ;;
    esac
  done </proc/meminfo
  while read -r key rest; do
    case $key in
      cpu) ticks=$rest ;;
      cpu[0-9]*) cpus=$((cpus + 1)) ;;
    esac
  done </proc/stat
  set -- $ticks
  cards=$(
    timeout -k 1 5 nvidia-smi --query-gpu=memory.used,memory.total --format=csv,noheader,nounits </dev/null 2>/dev/null |
      while read -r line; do printf '"%s",' "$line"; done
  )
  printf '{"load":%s,"mem_total_kb":%s,"mem_available_kb":%s,"cpus":%s,"ticks":[%s],"cards":[%s]}\\n' \\
    "$load" "$total" "$available" "$cpus" "$1,$2,$3,$4,$5,$6,$7,$8" "${cards%,}" || exit
  sleep 5
done
"""


class Child(Protocol):
    """A started connection."""

    def read(self, timeout_s: float) -> bytes:
        """What it printed since the last read, empty once it ended; TimeoutError when nothing came in time."""

    def stop(self) -> None:
        """End it and wait until it is gone."""


@dataclass(frozen=True)
class LinkSeams:
    """Everything the link touches outside its own logic, injected."""

    clock: Callable[[], datetime]
    spawn: Callable[[Sequence[str], str], Child]
    wait: Callable[[float], None]
    start: Callable[[Callable[[], None]], None]


def ssh_argv(alias: str) -> list[str]:
    """The one ssh command pastore builds (D-077); the alias was checked when `dashboard.yaml` was read."""
    return ["ssh", *OPTIONS, alias, "sh", "-s"]


def _count(value: object) -> int:
    if type(value) is not int or not 0 <= value <= MAX_COUNT:
        raise ValueError("not a count")
    return value


def _ticks(raw: Mapping[str, object], at: datetime) -> Ticks:
    fields = raw.get("ticks")
    if not isinstance(fields, list) or len(fields) != TICK_FIELDS:
        raise ValueError("ticks is not the kernel's list")
    return ticks_of([_count(field) for field in fields], _count(raw.get("cpus")), at)


def parse_line(line: bytes, at: datetime) -> tuple[Ticks, HostUsage]:
    """One line of the script as the CPU counters and the use without its CPU figure; ValueError unless every part is the number it should be."""
    try:
        raw = json.loads(line)
    except RecursionError as exc:
        raise ValueError("nested too deep") from exc
    if not isinstance(raw, dict):
        raise ValueError("not an object")
    load = raw.get("load")
    if isinstance(load, bool) or not isinstance(load, int | float) or not 0 <= load <= MAX_COUNT:
        raise ValueError("load is not a number")
    total, available = _count(raw.get("mem_total_kb")), _count(raw.get("mem_available_kb"))
    ticks = _ticks(raw, at)
    if not 0 < total >= available or ticks.cpus == 0:
        raise ValueError("figures that no machine has")
    cards = raw.get("cards")
    if not isinstance(cards, list) or not all(isinstance(card, str) for card in cards):
        raise ValueError("cards is not a list of lines")
    used = (total - available) * 1024
    return ticks, HostUsage(None, ticks.cpus, used, total * 1024, *card_memory(cards))


class Link:
    """The second machine's last good reading, kept current by a background thread that runs only while readings are asked for."""

    def __init__(self, alias: str, seams: LinkSeams) -> None:
        self._argv = ssh_argv(alias)
        self._seams = seams
        self._lock = threading.Lock()
        self._running = False
        self._asked: datetime
        self._reading: Reading[HostUsage] = Reading(reason=CONNECTING)
        self._last: Ticks | None = None

    def read(self, now: datetime) -> Reading[HostUsage]:
        """The last good reading or why there is none; the first call, and the first after a pause, starts the connection."""
        with self._lock:
            self._asked = now
            starting = not self._running
            if starting:
                self._running = True
                self._reading, self._last = Reading(reason=CONNECTING), None
            reading = self._reading
        if starting:
            try:
                self._seams.start(self._run)
            except (OSError, RuntimeError):
                # no thread to be had: say so, and let the next request try again
                with self._lock:
                    self._running = False
                    self._reading = reading = Reading(reason=NOT_STARTED)
        return reading

    def _run(self) -> None:
        try:
            self._follow()
        except Exception:
            with self._lock:
                self._running = False  # the next request starts it again
            raise

    def _follow(self) -> None:
        """Connect, and again after each end with a wait that doubles to MAX_WAIT_S, until nobody asks; only a connection that lasted starts the wait over."""
        wait_s = FIRST_WAIT_S
        while self._wanted():
            began = self._seams.clock()
            if self._connection() and self._past(began, STEADY_AFTER):
                wait_s = FIRST_WAIT_S
            if not self._idle():
                self._seams.wait(wait_s)
                wait_s = min(wait_s * 2, MAX_WAIT_S)

    def _wanted(self) -> bool:
        """False once nobody asks; the thread is then over, as one step with that decision, so the next request starts another."""
        with self._lock:
            self._running = not self._idle()
            return self._running

    def _idle(self) -> bool:
        return self._past(self._asked, IDLE_AFTER)

    def _past(self, since: datetime, limit: timedelta) -> bool:
        """Whether the limit has passed; a clock set back counts as passed, or the wait would last until it caught up."""
        return not timedelta(0) <= self._seams.clock() - since < limit

    def _connection(self) -> bool:
        """One connection from start to end; whether it gave a good line."""
        try:
            child = self._seams.spawn(self._argv, SCRIPT)
        except OSError:
            self._failed(NOT_STARTED)
            return False
        try:
            return self._lines(child)
        finally:
            child.stop()

    def _lines(self, child: Child) -> bool:
        """Take its lines until it ends, falls silent or nobody asks."""
        good, pending, heard = False, b"", self._seams.clock()
        while not self._idle():
            try:
                data = child.read(READ_S)
            except TimeoutError:
                data = None
            except OSError:
                data = b""
            if data == b"":
                self._failed(ENDED)
                return good
            *lines, pending = (pending + (data or b"")).split(b"\n")
            for line in lines:
                heard = self._seams.clock()
                good = self._take(line, heard) or good
            if self._past(heard, SILENT_AFTER) or len(pending) > MAX_LINE:
                self._failed(SILENT if len(pending) <= MAX_LINE else UNEXPECTED)
                return good
        return good

    def _take(self, line: bytes, at: datetime) -> bool:
        """Keep one line's reading; a malformed line is dropped as a failed one, its text kept nowhere."""
        try:
            ticks, use = parse_line(line, at)
        except ValueError:
            self._failed(UNEXPECTED)
            return False
        with self._lock:
            cpus = busy_cpus(self._last, ticks)
            self._last, self._reading = ticks, Reading(replace(use, cpus=cpus), at)
        return True

    def _failed(self, reason: str) -> None:
        """A failure never replaces a good reading, which ages into `stale` by itself."""
        with self._lock:
            if self._reading.value is None:
                self._reading = Reading(reason=reason)


def with_executor(collect: Collect, read: Callable[[datetime], Reading[HostUsage]]) -> Collect:
    """The collector with the second machine's use added under the name the policy gives that machine; nothing is read while the policy names no such machine, or more than one."""

    def both(now: datetime) -> Inputs:
        inputs = collect(now)
        others = [caps.name for caps in inputs.hosts if caps.name != WORKSTATION]
        if len(others) != 1:
            return inputs
        return replace(inputs, usage={**inputs.usage, others[0]: read(now)})

    return both


class _Process:
    """A real child process, its output read without blocking longer than asked and its error text dropped."""

    def __init__(self, argv: Sequence[str], script: str) -> None:
        self._child = subprocess.Popen(
            list(argv),
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.DEVNULL,
            text=True,
        )
        # The one thing the dashboard sends anywhere: the fixed script, to the child's input. One that has
        # already ended refuses it; the first read then says so.
        with contextlib.suppress(BrokenPipeError), self._child.stdin as stdin:  # type: ignore[union-attr]
            print(script, file=stdin)

    def read(self, timeout_s: float) -> bytes:
        out = self._child.stdout
        assert out is not None
        if not select.select([out], [], [], timeout_s)[0]:
            raise TimeoutError
        return os.read(out.fileno(), MAX_LINE)

    def stop(self) -> None:
        self._child.terminate()
        try:
            self._child.wait(STOP_WAIT_S)
        except subprocess.TimeoutExpired:
            self._child.kill()
            self._child.wait()
        if self._child.stdout is not None:
            self._child.stdout.close()


def _thread(run: Callable[[], None]) -> None:
    threading.Thread(target=run, name="executor-link", daemon=True).start()


def live_link(alias: str, clock: Callable[[], datetime]) -> Link:
    """The link bound to a real ssh process, real waiting and a thread of its own."""
    return Link(alias, LinkSeams(clock, _Process, time.sleep, _thread))
