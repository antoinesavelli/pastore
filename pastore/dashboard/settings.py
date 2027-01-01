"""Parses the private `dashboard.yaml`: the front door's address, the page's own names, the outside groups, the second machine's ssh alias and the warning limits.

Depends on: pastore.dashboard.shapes, pastore.policy (URL, gateway_name_ok), pastore.policy_fields, PyYAML and stdlib; reads the one file it is given.
"""

import re
from collections.abc import Callable, Mapping
from pathlib import Path
from typing import Any

import yaml

from pastore.dashboard.shapes import SESSIONS, GroupRule, Limits, Settings
from pastore.policy import URL, gateway_name_ok
from pastore.policy_fields import CRAFTED, NoAliasLoader, check_fields, matching, positive

CGROUP_PART = re.compile(r"[A-Za-z0-9@:._*\\-]+")
GROUP_NAME = re.compile(r"[A-Za-z0-9][A-Za-z0-9 @:._+-]{0,63}")
SSH_ALIAS = re.compile(r"[A-Za-z0-9_][A-Za-z0-9_.-]{0,63}")
MAX_PERCENT = 1000


class SettingsError(ValueError):
    """`dashboard.yaml` is unreadable or invalid; the message lists every problem."""


def _gateway_url(value: object) -> str:
    url = matching(URL, "http://<host>:<port> (no path or credentials)")(value)
    match = URL.fullmatch(url)
    if match is None or not 0 < int(match[2]) < 65536:
        raise ValueError(f"needs a port from 1 to 65535, got {value!r}")
    return url.rstrip("/")


def _names(value: object) -> tuple[str, ...]:
    if not isinstance(value, list):
        raise ValueError("must be a list of host names")
    bad = [name for name in value if not isinstance(name, str) or not gateway_name_ok(name)]
    if bad:
        raise ValueError(f"must be bare host names (no scheme, port, path or IP), got {bad!r}")
    return tuple(name.lower() for name in value)


def _cgroup_ok(value: object) -> bool:
    """A relative cgroup path of plain names; `*` within a name only, so no match walks the tree."""
    return isinstance(value, str) and all(
        CGROUP_PART.fullmatch(part) and part not in (".", "..") and "**" not in part
        for part in value.split("/")
    )


def _cgroups(value: object) -> tuple[str, ...]:
    if not isinstance(value, list) or not value:
        raise ValueError("must be a non-empty list of cgroup paths")
    bad = [path for path in value if not _cgroup_ok(path)]
    if bad:
        raise ValueError(
            f"must be paths under the cgroup root (relative, no '..', '*' but not '**'), got {bad!r}"
        )
    return tuple(value)


def _groups(value: object) -> tuple[GroupRule, ...]:
    if not isinstance(value, list):
        raise ValueError("must be a list of groups, each with name and cgroups")
    shape = {"name": matching(GROUP_NAME, "a short plain name"), "cgroups": _cgroups}
    problems: list[str] = []
    parsed = [check_fields(f"groups[{i}]", raw, shape, problems) for i, raw in enumerate(value)]
    rules = tuple(GroupRule(**fields) for fields in parsed if fields is not None)
    names = [rule.name for rule in rules]
    problems += [
        f"{name!r} is listed twice" for name in dict.fromkeys(names) if names.count(name) > 1
    ]
    if SESSIONS in names:
        problems.append(f"{SESSIONS!r} is the page's own line, not a name for a group")
    if problems:
        raise ValueError("; ".join(problems))
    return rules


def _percent(value: object) -> int:
    if type(value) is not int or not 0 <= value <= MAX_PERCENT:
        raise ValueError(f"must be a whole number from 0 to {MAX_PERCENT}, got {value!r}")
    return value


LIMITS: Mapping[str, Callable[[object], Any]] = {
    "waiting_minutes": positive,
    "over_ask_percent": _percent,
}


def _optional(
    where: str, raw: object, shape: Mapping[str, Callable[[object], Any]], problems: list[str]
) -> dict[str, Any] | None:
    """`check_fields` with every key optional."""
    present = shape
    if isinstance(raw, dict):
        present = {key: check for key, check in shape.items() if key in raw}
    return check_fields(where, raw, present, problems)


def _limits(value: object) -> Limits:
    problems: list[str] = []
    fields = _optional("limits", value, LIMITS, problems)
    if fields is None:
        raise ValueError("; ".join(problems))
    return Limits(**fields)


SETTINGS: Mapping[str, Callable[[object], Any]] = {
    "gateway_url": _gateway_url,
    "names": _names,
    "groups": _groups,
    "executor_ssh": matching(
        SSH_ALIAS, "an ssh alias: letters, digits, '.', '_', '-', not '-' first"
    ),
    "limits": _limits,
}


def _parse_settings(text: str) -> Settings:
    raw = yaml.load(text, Loader=NoAliasLoader)
    if raw is None:  # only comments
        return Settings()
    problems: list[str] = []
    fields = _optional("dashboard settings", raw, SETTINGS, problems)
    if fields is None:
        raise SettingsError("; ".join(problems))
    return Settings(**fields)


def load_settings(path: Path | None) -> Settings:
    """Parse `dashboard.yaml`; no path or no file gives the defaults, an invalid file raises SettingsError naming every problem."""
    if path is None:
        return Settings()
    try:
        return _parse_settings(path.read_text(encoding="utf-8"))
    except FileNotFoundError:
        return Settings()
    except (OSError, UnicodeDecodeError) as exc:
        raise SettingsError(f"cannot read {path}: {exc}") from exc
    except yaml.YAMLError as exc:
        raise SettingsError(f"invalid YAML in {path}: {exc}") from exc
    except CRAFTED as exc:
        raise SettingsError(f"invalid {path}: {type(exc).__name__}: {exc}") from exc
