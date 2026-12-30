"""The user unit templates kept in deploy/ (dispatcher, gateway, executor link): the directives a rebuilt host needs.

Depends on: deploy/pastore.service, deploy/pastore-gateway.service, deploy/pastore-executor-link.service.
"""

import shlex
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
UNIT = ROOT / "deploy" / "pastore.service"
GATEWAY_UNIT = ROOT / "deploy" / "pastore-gateway.service"
LINK_UNIT = ROOT / "deploy" / "pastore-executor-link.service"


def _directives(unit: Path = UNIT) -> dict[str, str]:
    """Every `key=value` line of the unit, the last one winning."""
    lines = (line.strip() for line in unit.read_text().splitlines())
    pairs = (line.partition("=") for line in lines if line and not line.startswith(("#", "[")))
    return {key.strip(): value.strip() for key, _, value in pairs}


def test_dispatcher_unit_runs_the_repo_venv_in_the_repo() -> None:
    """The dispatcher starts from the repo's own .venv, which `uv sync` keeps, in the repo directory (%h/pastore)."""
    unit = _directives()
    assert unit["ExecStart"] == "%h/pastore/.venv/bin/python -m pastore start"
    assert unit["WorkingDirectory"] == "%h/pastore"


def test_dispatcher_unit_restarts_on_failure_only_and_gives_up() -> None:
    """A crash restarts after 60 s, a graceful stop stays stopped, five failures an hour give up (the template names no OnFailure= hook)."""
    unit = _directives()
    assert unit["Restart"] == "on-failure"
    assert unit["RestartSec"] == "60"
    assert unit["StartLimitBurst"] == "5"
    assert unit["StartLimitIntervalSec"] == "1h"
    assert "OnFailure" not in unit


def test_dispatcher_unit_is_capped_at_2g_and_outlives_a_child_killed_for_memory() -> None:
    """D-069: readers and ready checks share the unit's memory; one that is OOM-killed must not stop the dispatcher."""
    unit = _directives()
    assert unit["MemoryMax"] == "2G"
    assert unit["MemorySwapMax"] == "0"
    assert unit["OOMPolicy"] == "continue"


def test_dispatcher_unit_is_a_user_unit_without_sudo() -> None:
    """It installs under default.target, names no User=, and nothing in it escalates privileges."""
    unit = _directives()
    assert unit["WantedBy"] == "default.target"
    assert "User" not in unit
    assert "sudo" not in UNIT.read_text()


def test_gateway_unit_always_restarts_within_a_second_under_a_2g_cap() -> None:
    """The front door restarts 1 s after any exit, gives up after 10 starts a minute, and is capped at 2G with no swap."""
    unit = _directives(GATEWAY_UNIT)
    assert unit["Restart"] == "always"
    assert unit["RestartSec"] == "1"
    assert unit["StartLimitIntervalSec"] == "60"
    assert unit["StartLimitBurst"] == "10"
    assert unit["MemoryMax"] == "2G"
    assert unit["MemorySwapMax"] == "0"


def test_gateway_unit_binds_every_address_on_11434() -> None:
    """The gateway takes Ollama's port on every address (R20, R33)."""
    argv = shlex.split(_directives(GATEWAY_UNIT)["ExecStart"])
    assert argv[-4:] == ["--host", "0.0.0.0", "--port", "11434"]


def test_link_unit_forwards_loopback_only_and_fails_on_a_lost_forward() -> None:
    """R26: the one forward is 127.0.0.1:11436 to the second host's own loopback 11434, never bound on the LAN, and ssh exits when it cannot set it up."""
    argv = shlex.split(_directives(LINK_UNIT)["ExecStart"])
    assert argv[0] == "/usr/bin/ssh"
    assert [argv[i + 1] for i, arg in enumerate(argv) if arg == "-L"] == [
        "127.0.0.1:11436:127.0.0.1:11434"
    ]
    assert not {"-R", "-D", "-g"} & set(argv)
    options = [argv[i + 1] for i, arg in enumerate(argv) if arg == "-o"]
    assert "ExitOnForwardFailure=yes" in options
    assert "BatchMode=yes" in options


def test_link_unit_never_gives_up_restarting() -> None:
    """R26, R27, D-071: the link restarts 10 s after an exit, up to 60 s in a long outage, with no start limit."""
    unit = _directives(LINK_UNIT)
    assert unit["Restart"] == "always"
    assert unit["RestartSec"] == "10"
    assert unit["RestartSteps"] == "5"
    assert unit["RestartMaxDelaySec"] == "60"
    assert unit["StartLimitIntervalSec"] == "0"
    assert unit["MemoryMax"] == "64M"
    assert unit["MemorySwapMax"] == "0"
