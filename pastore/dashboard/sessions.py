"""Finds the control groups that hold a coding session on this machine, by the gateway's own test for its `coding` level (R21, R22).

Depends on: pastore.gateway.attribution (Attributor, its facts and its rule match), pastore.spec (Level, SourceRule); reads /proc under an injected root.
"""

import math
import os
from collections.abc import Sequence
from pathlib import Path

from pastore.gateway.attribution import Attributor, _match, _Unknown
from pastore.spec import Level, SourceRule


class _Finder(Attributor):
    """The gateway's attribution asked about every process of this user instead of about one connection."""

    def cgroups(self) -> set[str]:
        """The cgroup path, relative to the cgroup root, of each process whose first matching rule is of the coding level."""
        found = set()
        for pid in self._candidates(()):
            try:
                if os.stat(self._proc / str(pid)).st_uid == self._uid and self._is_coding(pid):
                    found.add(self._cgroup(pid))
            except (OSError, _Unknown):  # it ended while it was looked at
                continue
        return found - {""}

    def _is_coding(self, pid: int) -> bool:
        facts = self._facts(pid, math.inf)
        level = next((rule.level for rule in self._rules if _match(rule, facts)), None)
        return level is Level.CODING

    def _cgroup(self, pid: int) -> str:
        lines = self._read(pid, "cgroup").splitlines()
        return next((line[4:] for line in lines if line.startswith("0::/")), "")


def coding_cgroups(rules: Sequence[SourceRule], proc: Path = Path("/proc")) -> set[str]:
    """Where the coding sessions run now; a job's own scope is not among them, since the batch rule comes first."""
    return _Finder(rules, lambda: 0.0, proc=proc).cgroups()  # no deadline here, so no clock
